package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/traffic"
)

// This file is the auto-mode harness. It reuses the world of world_test.go
// (shared clock, event log, fake engines and databases, and the single-writer
// check on every Synapse and database change) and adds a fake Patroni per data
// node and one fake etcd. Data nodes are built here rather than with addNode,
// because auto mode needs the Patroni and etcd dependencies and no peer API
// listener.

// The three members every auto-mode test node lists.
var autoMembers = []config.Member{
	{NodeID: "a", Address: "10.0.0.1", Role: config.RoleData},
	{NodeID: "b", Address: "10.0.0.2", Role: config.RoleData},
	{NodeID: "w", Address: "10.0.0.3", Role: config.RoleWitness},
}

type autoWorld struct {
	*world
	etcd *fakeEtcd

	mu      sync.Mutex
	patroni map[string]*fakePatroni
	// hangHealth makes a node's Synapse health check wait for its context.
	hangHealth map[string]*atomic.Bool
	// healthDelay is how long a failing health check takes on the world
	// clock, as the HTTP client's timeout does when Synapse does not answer.
	healthDelay atomic.Int64
	// bootID is the machines' boot ID (one for all nodes; a test changes it
	// for a reboot), and bootAt when that boot began on the world clock.
	bootID string
	bootAt time.Time
	// dcs is Patroni's dynamic configuration in the store, and patches the
	// changes the agents wrote.
	dcs     patroni.DynamicConfig
	patches []string
	// peers, by node, answer that node's agent for its peer; otherwise the
	// peer is unreachable.
	peers map[string]PeerClient

	// wallStep, by node, is how far that node's wall clock was stepped
	// (stepWall); its monotonic and boot clocks were not.
	wallMu   sync.Mutex
	wallStep map[string]time.Duration
}

func (aw *autoWorld) newPeer(id string) func(string, string) PeerClient {
	return func(string, string) PeerClient {
		aw.mu.Lock()
		defer aw.mu.Unlock()
		if p := aw.peers[id]; p != nil {
			return p
		}
		return &scriptPeer{err: unreachable}
	}
}

// setPeer makes id's peer client p; it takes effect when id's agent starts.
func (aw *autoWorld) setPeer(id string, p PeerClient) {
	aw.mu.Lock()
	defer aw.mu.Unlock()
	if aw.peers == nil {
		aw.peers = map[string]PeerClient{}
	}
	aw.peers[id] = p
}

func newAutoWorld(t *testing.T) *autoWorld {
	t.Helper()
	aw := &autoWorld{world: newWorld(t), patroni: map[string]*fakePatroni{}, hangHealth: map[string]*atomic.Bool{},
		dcs: patroni.DynamicConfig{TTL: 30, LoopWait: 10, RetryTimeout: 10, MaximumLagOnFailover: 16 << 20, CheckTimeline: true}}
	aw.etcd = newFakeEtcd(aw)
	aw.bootID, aw.bootAt = "boot-1", aw.clock.now().Add(-time.Hour)
	aw.wallStep = map[string]time.Duration{}
	return aw
}

// nowOf is node id's clock: the world clock, with the node's wall-clock step
// (stepWall) on its wall reading only.
func (aw *autoWorld) nowOf(id string) func() time.Time {
	return func() time.Time {
		now := aw.clock.now()
		aw.wallMu.Lock()
		d := aw.wallStep[id]
		aw.wallMu.Unlock()
		if d == 0 {
			return now
		}
		return withWallStep(now, d)
	}
}

// stepWall steps node id's wall clock by d, as an NTP correction or a
// `date -s` does; its monotonic and boot clocks go on as before. Only a world
// whose clock has a monotonic reading (monoClock) can tell that from time
// passing on every clock.
func (aw *autoWorld) stepWall(id string, d time.Duration) {
	aw.wallMu.Lock()
	aw.wallStep[id] += d
	aw.wallMu.Unlock()
}

// bootClock is the agents' boot clock on the world clock.
func (aw *autoWorld) bootClock() (string, time.Duration, error) {
	aw.mu.Lock()
	id, at := aw.bootID, aw.bootAt
	aw.mu.Unlock()
	return id, aw.clock.now().Sub(at), nil
}

// reboot gives the machines a new boot: the boot clock starts again.
func (aw *autoWorld) reboot() {
	aw.mu.Lock()
	defer aw.mu.Unlock()
	aw.bootID, aw.bootAt = aw.bootID+"'", aw.clock.now()
}

// autoConfig makes cfg an auto-mode (or witness) node of the test cluster.
func autoConfig(cfg *config.Config, mode string) {
	cfg.Mode = mode
	cfg.Auto.Cluster = "synha"
	cfg.Auto.Members = append([]config.Member(nil), autoMembers...)
	cfg.Auto.Patroni.PollInterval = time.Second
	cfg.Auto.Patroni.HandoverAfterRestarts = 0
	cfg.Synapse.StopTimeout = 10 * time.Millisecond
	// The tests count ticks against this lease: a stop budget of 3s (the
	// stop timeout rounds up to 1s) leaves 12s, and a claim's wait is 17s.
	cfg.Auto.ServeLease = 15 * time.Second
}

type autoOpts struct {
	// leader makes the node's Patroni report it the lock-holding running
	// primary, and its database a running primary; otherwise it is a
	// streaming replica.
	leader         bool
	synapseRunning bool
	configure      func(*config.Config)
	// manual seeds a manual-mode state file (a migrated node).
	manual *leadership.State
	peer   *PeerInfo
	token  string
	// load replaces the injected Patroni and etcd with a loader.
	load func() (PatroniClient, EtcdClient, error)
	// rescue turns the rescue window on (D42), in a sync root of its own.
	rescue bool
	// startBackoff turns the gate's start back-off on (D54).
	startBackoff func(int) time.Duration
}

func (aw *autoWorld) addData(id string, o autoOpts) *node {
	aw.t.Helper()
	dir := aw.t.TempDir()
	cfg := config.Default()
	cfg.NodeID = id
	cfg.StateDir = filepath.Join(dir, "state")
	cfg.ClusterTokenFile = filepath.Join(dir, "etc", "cluster-token")
	cfg.Postgres.ReplicationPasswordFile = filepath.Join(dir, "etc", "replication-password")
	cfg.Listen.Peer = "127.0.0.1:0"
	cfg.Listen.Control = filepath.Join(dir, "control.sock")
	cfg.Postgres.AdvertiseAddress = "pg-" + id + ":5432"
	cfg.Sync.AdvertiseAddress = "sync-" + id + ":2222"
	cfg.Synapse.StartTokenDir = filepath.Join(dir, "synapse-start")
	cfg.Synapse.LeaseDir = filepath.Join(dir, "synha-lease")
	autoConfig(&cfg, config.ModeAuto)
	if o.configure != nil {
		o.configure(&cfg)
	}

	n := &node{w: aw.world, id: id, cfg: cfg, logs: &syncBuffer{}, startBackoff: o.startBackoff}
	n.fake = enginetest.New(engine.KindDocker)
	// Synapse runs synha's start gate (D33), which watches the serving
	// lease (D39).
	n.fake.Add(engine.Container{Name: "synapse", Running: o.synapseRunning,
		Entrypoint: []string{"/bin/sh", "/synha/" + startGateScript},
		Mounts: []engine.Mount{{Type: "volume", Name: "synapse-start", Destination: cfg.Synapse.StartTokenDir},
			{Type: "volume", Name: "synha-lease", Destination: cfg.Synapse.LeaseDir}},
		Env: []string{leaseEnv + "=" + filepath.Join(cfg.Synapse.LeaseDir, leaseFileName)}})
	// The Patroni image reserves timeline numbers (D45).
	n.fake.Add(engine.Container{Name: "synapse-postgres", Running: true, RestartPolicy: "unless-stopped",
		Labels: map[string]string{auto.TimelineLabel: "1"}})
	n.eng = &recEngine{Fake: n.fake, n: n}
	n.pg = &fakePG{w: aw.world, id: id, eng: n.eng, addr: cfg.Postgres.AdvertiseAddress, running: true, primary: o.leader,
		slots: map[string]bool{}, timeline: 1, control: "in production"}
	// The Postgres container under Patroni: a kill ends the database at
	// once; a start brings Patroni back, which follows the store's lock.
	n.eng.hook = func(cid, verb string) {
		if cid == "synapse" && verb == "start" {
			// The start gate: without a token whose time has not passed on
			// the (world's) wall clock, the container exits before Synapse.
			if !n.startTokenValid(aw.clock.now()) {
				n.fake.SetRunning("synapse", false)
				aw.record(id, "synapse.gate-refused")
			}
			return
		}
		if cid != "synapse-postgres" {
			return
		}
		switch verb {
		case "kill", "stop":
			n.pg.set(func(p *fakePG) { p.running, p.primary = false, false })
		case "start":
			// A Patroni that cannot reach the store starts no Postgres.
			aw.etcd.mu.Lock()
			cut := aw.etcd.patroniCut[id]
			aw.etcd.mu.Unlock()
			lead := !cut && aw.etcd.lockHolderNow() == id
			if p := aw.pat(id); p != nil {
				p.set(func(p *fakePatroni) {
					p.hang, p.err = false, nil
					p.pgStarted = aw.clock.now()
					switch {
					case cut:
						p.holds, p.role, p.state = false, "replica", "stopped"
					case !lead:
						p.holds, p.role, p.state = false, "replica", "streaming"
					}
				})
			}
			n.pg.set(func(p *fakePG) { p.running, p.primary = !cut, lead })
		}
	}
	n.sync = &fakeSyncer{n: n}
	n.cred = &fakeCreds{n: n}
	n.recvDir = mkRecvDir(aw.t, dir)
	if o.rescue {
		if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
			aw.t.Fatal(err)
		}
		n.rescueDir = filepath.Join(dir, "data", filesync.RescueDirName)
	}
	if o.manual != nil {
		st := *o.manual
		st.NodeID = id
		if err := leadership.NewStore(cfg.StateDir).Save(st); err != nil {
			aw.t.Fatal(err)
		}
	}
	if o.peer != nil {
		if err := NewPeerRegistry(cfg.StateDir).Save(*o.peer); err != nil {
			aw.t.Fatal(err)
		}
	}
	if o.token != "" {
		if err := writeSecret(cfg.ClusterTokenFile, o.token); err != nil {
			aw.t.Fatal(err)
		}
	}
	p := &fakePatroni{aw: aw, node: id, role: "replica", state: "streaming"}
	if o.leader {
		p.holds, p.role, p.state = true, "primary", "running"
	}

	aw.world.mu.Lock()
	aw.nodes[id] = n
	aw.order = append(aw.order, id)
	aw.world.mu.Unlock()
	aw.mu.Lock()
	aw.patroni[id] = p
	aw.hangHealth[id] = &atomic.Bool{}
	aw.mu.Unlock()

	aw.startAuto(n, o.load)
	return n
}

// startTokenValid is the start gate's test (D33): a token exists in n's
// token directory and its time is after now.
func (n *node) startTokenValid(now time.Time) bool {
	data, err := os.ReadFile(filepath.Join(n.cfg.Synapse.StartTokenDir, startTokenFile))
	if err != nil {
		return false
	}
	var tok startToken
	if json.Unmarshal(data, &tok) != nil {
		return false
	}
	id, up, err := n.agent().boot()
	return err == nil && tok.BootID == id && up.Seconds() >= tok.BootWritten && up.Seconds() < tok.BootUntil &&
		float64(now.UnixNano())/1e9 < tok.NotAfter
}

// startAuto builds a fresh agent process for n from its durable state.
func (aw *autoWorld) startAuto(n *node, load func() (PatroniClient, EtcdClient, error)) {
	aw.t.Helper()
	log := slog.New(slog.NewTextHandler(n.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	n.lead = &recLead{Manual: leadership.NewManual(leadership.NewStore(n.cfg.StateDir), n.cfg.NodeID), n: n}
	aw.mu.Lock()
	hang := aw.hangHealth[n.id]
	aw.mu.Unlock()
	n.gate = synapse.NewGate(n.eng, healthFunc(func(ctx context.Context) error {
		if hang.Load() {
			<-ctx.Done()
			return ctx.Err()
		}
		if n.fake.Running("synapse") && !n.unhealthy.Load() {
			return nil
		}
		aw.clock.advance(time.Duration(aw.healthDelay.Load()))
		return errors.New("synapse is not answering")
	}), synapse.Options{
		Ref:            engine.Ref{Name: "synapse"},
		StopTimeout:    10 * time.Millisecond,
		HealthInterval: time.Second,
		HealthFailures: 3,
		VerifyTimeout:  20 * time.Millisecond,
		StartBackoff:   n.startBackoff,
		Logger:         log,
		Now:            aw.nowOf(n.id),
	})
	gate := n.gate
	n.traffic = &recTraffic{Proxy: traffic.NewProxy(routableFunc(gate)), n: n}
	d := Deps{
		Config:      n.cfg,
		Logger:      log,
		Now:         aw.nowOf(n.id),
		BootClock:   aw.bootClock,
		Leadership:  n.lead,
		Engine:      n.eng,
		Gate:        n.gate,
		Postgres:    &strictPG{fakePG: n.pg, t: aw.t, aw: aw},
		Traffic:     n.traffic,
		NewPeer:     aw.newPeer(n.id),
		NewSyncer:   func(PeerInfo) (Syncer, error) { return n.sync, nil },
		Credentials: n.cred,
		ReceiveDir:  n.recvDir,
		RescueDir:   n.rescueDir,
	}
	if load != nil {
		d.LoadAuto = load
	} else {
		d.Patroni, d.Etcd = aw.pat(n.id), aw.etcd.client(n.id)
	}
	// The process before this one, if any, has written its state file and
	// writes no more: two writers must not share the file.
	if old := n.agentP.Load(); old != nil {
		old.autoStateClose(true)
	}
	a, err := NewWithDeps(d)
	if err != nil {
		aw.t.Fatal(err)
	}
	if a.am != nil && a.am.leaseW != nil {
		aw.t.Cleanup(a.am.leaseW.close)
	}
	aw.t.Cleanup(func() { a.autoStateClose(false) })
	n.agentP.Store(a)
}

func (aw *autoWorld) pat(id string) *fakePatroni {
	aw.mu.Lock()
	defer aw.mu.Unlock()
	return aw.patroni[id]
}

// restartAuto is the agent process starting again; containers and databases
// are as they were.
func (aw *autoWorld) restartAuto(n *node) {
	aw.world.mu.Lock()
	delete(aw.crashed, n.id)
	aw.world.mu.Unlock()
	aw.startAuto(n, nil)
}

// makeReplica makes Patroni on id give up the lock and its database a
// replica, as Patroni demoting it would.
func (aw *autoWorld) makeReplica(id string) {
	aw.pat(id).set(func(p *fakePatroni) { p.holds, p.role, p.state = false, "replica", "streaming" })
	aw.node(id).pg.set(func(p *fakePG) { p.primary = false })
}

// makeLeader gives id the lock and makes its database the primary. A
// promotion of a node that is not the primary already takes a timeline above
// every one the world's members report, as Postgres does.
func (aw *autoWorld) makeLeader(id string) {
	var top int64 = 1
	for _, m := range []string{"a", "b"} {
		if q := aw.pat(m); q != nil {
			q.mu.Lock()
			top = max(top, q.timeline)
			q.mu.Unlock()
		}
	}
	aw.node(id).pg.set(func(p *fakePG) { p.primary, p.running = true, true })
	aw.pat(id).set(func(p *fakePatroni) {
		if !p.holds || (p.role != "primary" && p.role != "master") {
			p.timeline = top + 1
		}
		p.holds, p.role, p.state = true, "primary", "running"
	})
}

// lockHolder is the member whose Patroni holds the lock, as the store has it.
func (aw *autoWorld) lockHolder() string {
	aw.mu.Lock()
	ps := make([]*fakePatroni, 0, len(aw.patroni))
	for _, p := range aw.patroni {
		ps = append(ps, p)
	}
	aw.mu.Unlock()
	for _, p := range ps {
		p.mu.Lock()
		h := p.holds
		p.mu.Unlock()
		if h {
			return p.node
		}
	}
	return ""
}

func autoTick(t *testing.T, n *node) error {
	t.Helper()
	return n.agent().AutoOnce(context.Background())
}

// stateOnDisk waits until n's agent has written every change to its state
// file (auto_state_writer.go).
func stateOnDisk(t *testing.T, n *node) {
	t.Helper()
	a := n.agent()
	a.am.mu.Lock()
	seq := a.am.sw.want
	a.am.mu.Unlock()
	if err := a.autoFlush(seq, 5*time.Second); err != nil {
		t.Fatal(err)
	}
}

func mustAutoTick(t *testing.T, n *node) {
	t.Helper()
	if err := autoTick(t, n); err != nil {
		t.Fatalf("%s: auto tick: %v", n.id, err)
	}
}

// ticks runs k ticks on n, advancing the clock by step before each.
func (aw *autoWorld) ticks(t *testing.T, n *node, k int, step time.Duration) {
	t.Helper()
	for i := 0; i < k; i++ {
		aw.clock.advance(step)
		_ = autoTick(t, n)
	}
}

// --- strict Postgres -------------------------------------------------------------

// strictPG is the database as the auto loop may use it: it may ask, never
// change. Any changing call fails the test.
type strictPG struct {
	*fakePG
	t  *testing.T
	aw *autoWorld
}

// Status is the fake's, with a replica's walreceiver as its node's Patroni
// shows it: streaming on Patroni's timeline with a message just received
// while Patroni reports the member streaming, none otherwise; and a
// primary's replicas as Patroni names them, each other node whose Patroni
// reports it a streaming replica, answering and caught up. walrcv, when set
// on the node's Patroni, changes either.
func (p *strictPG) Status(ctx context.Context) (postgres.Status, error) {
	st, err := p.fakePG.Status(ctx)
	if err != nil || !st.Running {
		return st, err
	}
	if !st.InRecovery {
		st.WALTimeline = st.Timeline
		st.Replicas = nil
		for _, id := range []string{"a", "b"} {
			q := p.aw.pat(id)
			if id == p.id || q == nil {
				continue
			}
			q.mu.Lock()
			if q.role != "primary" && q.role != "master" && q.state == "streaming" {
				st.Replicas = append(st.Replicas, postgres.Replica{Name: id, State: "streaming", SyncState: "async",
					FlushLSN: st.CurrentLSN, ReplyAge: time.Second})
			}
			q.mu.Unlock()
		}
		if q := p.aw.pat(p.id); q != nil {
			q.mu.Lock()
			walrcv := q.walrcv
			q.mu.Unlock()
			if walrcv != nil {
				st = walrcv(st)
			}
		}
		return st, nil
	}
	st.Streaming, st.WalReceiver, st.ReceiverTimeout = false, postgres.WalReceiver{LastMsgAge: -1}, time.Minute
	var walrcv func(postgres.Status) postgres.Status
	if q := p.aw.pat(p.id); q != nil {
		q.mu.Lock()
		if q.role != "primary" && q.role != "master" && q.state == "streaming" {
			now := p.aw.clock.now()
			st.Streaming = true
			// The walreceiver started with the postmaster (or, for a
			// node that never started one here, at the world's start), and
			// connected to the other data node, as Patroni wrote it into
			// primary_conninfo.
			other := "a"
			if p.id == "a" {
				other = "b"
			}
			st.WalReceiver = postgres.WalReceiver{PID: 100, Status: "streaming", ReceivedTLI: int(max(q.timeline, 1)), LastMsg: now,
				LastMsgAge: 0, ProcPID: 100, ProcStart: q.pgStarted, SenderHost: fakePGHost(other), SenderPort: 5432}
		}
		walrcv = q.walrcv
		st.StartTime = q.pgStarted
		q.mu.Unlock()
	}
	if walrcv != nil {
		st = walrcv(st)
	}
	return st, nil
}

// fakePGHost is a data node's Postgres host in the fake cluster view and
// in its replica's primary_conninfo.
func fakePGHost(id string) string { return "site-" + id + ".e2e" }

var errForbidden = errors.New("auto mode must not change Postgres")

func (p *strictPG) forbid(op string) error {
	p.t.Errorf("auto mode called Postgres %s on %s", op, p.id)
	p.w.record(p.id, "PG-MUTATION:"+op)
	return errForbidden
}

func (p *strictPG) Start(context.Context) error { return p.forbid("Start") }
func (p *strictPG) Stop(context.Context) error  { return p.forbid("Stop") }
func (p *strictPG) Promote(context.Context) error {
	return p.forbid("Promote")
}
func (p *strictPG) BaseBackup(context.Context, postgres.Primary, string, bool) error {
	return p.forbid("BaseBackup")
}
func (p *strictPG) Follow(context.Context, postgres.Primary, string) error {
	return p.forbid("Follow")
}
func (p *strictPG) Rejoin(context.Context, postgres.Primary, string) (postgres.RejoinMethod, error) {
	return "", p.forbid("Rejoin")
}
func (p *strictPG) EnsureSlot(context.Context, string) error { return p.forbid("EnsureSlot") }
func (p *strictPG) SetSynchronous(context.Context, string) error {
	return p.forbid("SetSynchronous")
}
func (p *strictPG) ApplyPrereqs(context.Context, postgres.Prereqs) (bool, error) {
	return false, p.forbid("ApplyPrereqs")
}
func (p *strictPG) EnsureReplicationRole(context.Context) error {
	return p.forbid("EnsureReplicationRole")
}

// Hold and Resume are postgres.Manager's: queries fail while held.
func (p *strictPG) Hold(why string) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if p.held != why {
		p.holds = append(p.holds, "hold:"+why)
	}
	p.held = why
}

func (p *strictPG) Resume() {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if p.held != "" {
		p.holds = append(p.holds, "resume")
	}
	p.held = ""
}

func (p *strictPG) isHeld() error {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if p.held != "" {
		return &postgres.HeldError{Why: p.held}
	}
	return nil
}

func (p *strictPG) InRecovery(ctx context.Context) (bool, error) {
	if err := p.isHeld(); err != nil {
		return false, err
	}
	return p.fakePG.InRecovery(ctx)
}

func (p *strictPG) WALPositions(ctx context.Context) (postgres.WALPositions, error) {
	if err := p.isHeld(); err != nil {
		return postgres.WALPositions{}, err
	}
	return p.fakePG.WALPositions(ctx)
}

func (p *strictPG) Writable(ctx context.Context) (bool, error) {
	if err := p.isHeld(); err != nil {
		return false, err
	}
	return p.fakePG.Writable(ctx)
}

// --- fake Patroni ----------------------------------------------------------------

// fakePatroni is one data node's Patroni; the test sets its answers.
type fakePatroni struct {
	aw   *autoWorld
	node string

	mu    sync.Mutex
	holds bool
	role  string
	state string
	// name and scope override what Patroni reports itself as.
	name, scope string
	// err makes every call fail; statusErr and lockErr only those.
	err, statusErr, lockErr error
	// cfgErr makes only GET /config fail.
	cfgErr error
	// hang makes every call wait for its context.
	hang bool
	// askDelay is how long GET /leader takes on the world clock.
	askDelay time.Duration
	// lag is how far behind this member is when it is a replica.
	lag int64
	// timeline is the timeline it reports (0: 1).
	timeline int64
	// walrcv, when set, changes what the node's Postgres status says of
	// its walreceiver (strictPG.Status).
	walrcv func(postgres.Status) postgres.Status
	// pgStarted is when the node's postmaster last started: a start of
	// the container, or a reinitialization.
	pgStarted time.Time
	// absent leaves the member out of every cluster view.
	absent     bool
	clusterErr error
	paused     bool

	switchovers   []string
	switchoverErr error
	onSwitchover  func(leader, candidate string)
	calls         int

	watchdogFailed bool
	failovers      []string
	failoverErr    error
	onFailover     func(candidate string)
	reinits        int
	onReinit       func()
	// reinitRefusal, when set, is the answer to a reinitialize without
	// force (a task in progress), and reinitForced records each request's
	// force.
	reinitRefusal error
	reinitForced  []bool
}

var _ PatroniClient = (*fakePatroni)(nil)

func (p *fakePatroni) set(f func(*fakePatroni)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	f(p)
}

func (p *fakePatroni) enter(ctx context.Context, which error) error {
	p.mu.Lock()
	p.calls++
	hang, err := p.hang, p.err
	if err == nil {
		err = which
	}
	p.mu.Unlock()
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

// Leader is GET /leader: statusErr and lockErr make it fail as a transport
// error would.
func (p *fakePatroni) Leader(ctx context.Context) (patroni.LeaderAnswer, error) {
	p.mu.Lock()
	which := p.statusErr
	if which == nil {
		which = p.lockErr
	}
	delay := p.askDelay
	p.mu.Unlock()
	p.aw.clock.advance(delay)
	if err := p.enter(ctx, which); err != nil {
		return patroni.LeaderAnswer{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// state is the member's state in the cluster view; a streaming replica's
	// own Postgres state, as /leader reports it, is "running".
	state := p.state
	if state == "streaming" {
		state = "running"
	}
	return patroni.LeaderAnswer{Holds: p.holds, Status: patroni.NodeStatus{Name: orDefault(p.name, p.node), Scope: orDefault(p.scope, "synha"),
		Role: p.role, State: state, Timeline: max(p.timeline, 1), Paused: p.paused, WatchdogFailed: p.watchdogFailed}}, nil
}

// Config is the store's dynamic configuration, shared by both fakes.
func (p *fakePatroni) Config(ctx context.Context) (patroni.DynamicConfig, error) {
	p.mu.Lock()
	cfgErr := p.cfgErr
	p.mu.Unlock()
	if err := p.enter(ctx, cfgErr); err != nil {
		return patroni.DynamicConfig{}, err
	}
	p.aw.mu.Lock()
	defer p.aw.mu.Unlock()
	return p.aw.dcs, nil
}

func (p *fakePatroni) PatchConfig(ctx context.Context, patch map[string]any) error {
	if err := p.enter(ctx, nil); err != nil {
		return err
	}
	p.aw.mu.Lock()
	defer p.aw.mu.Unlock()
	for k, v := range patch {
		switch k {
		case "ttl":
			p.aw.dcs.TTL = v.(int)
		case "loop_wait":
			p.aw.dcs.LoopWait = v.(int)
		case "retry_timeout":
			p.aw.dcs.RetryTimeout = v.(int)
		case "maximum_lag_on_failover":
			p.aw.dcs.MaximumLagOnFailover = v.(int64)
		case "synchronous_mode":
			p.aw.dcs.SynchronousMode = v.(bool)
		case "check_timeline":
			p.aw.dcs.CheckTimeline = v.(bool)
			p.aw.dcs.Missing = slices.DeleteFunc(slices.Clone(p.aw.dcs.Missing), func(m string) bool { return m == k })
		}
	}
	p.aw.patches = append(p.aw.patches, p.node+":"+fmt.Sprint(patch))
	return nil
}

func (p *fakePatroni) Reinitialize(ctx context.Context, force bool) error {
	if err := p.enter(ctx, nil); err != nil {
		return err
	}
	p.mu.Lock()
	p.reinitForced = append(p.reinitForced, force)
	if refusal := p.reinitRefusal; refusal != nil && !force {
		p.mu.Unlock()
		return refusal
	}
	p.reinits++
	hook := p.onReinit
	p.pgStarted = p.aw.clock.now()
	p.mu.Unlock()
	p.aw.record(p.node, "patroni.reinitialize")
	if hook != nil {
		hook()
	}
	return nil
}

// Cluster is built from every data node's fake.
func (p *fakePatroni) Cluster(ctx context.Context) (patroni.Cluster, error) {
	p.mu.Lock()
	which := p.clusterErr
	p.mu.Unlock()
	if err := p.enter(ctx, which); err != nil {
		return patroni.Cluster{}, err
	}
	var out patroni.Cluster
	for _, id := range []string{"a", "b"} {
		q := p.aw.pat(id)
		if q == nil {
			continue
		}
		q.mu.Lock()
		m := patroni.Member{Name: id, Timeline: max(q.timeline, 1), LagBytes: q.lag, Host: fakePGHost(id), Port: 5432}
		switch {
		case q.holds && (q.role == "primary" || q.role == "master"):
			m.Role, m.State, m.LagBytes = "leader", q.state, 0
		default:
			m.Role, m.State = "replica", q.state
		}
		absent, paused := q.absent, q.paused
		q.mu.Unlock()
		if paused {
			out.Paused = true
		}
		if absent {
			continue
		}
		if m.Role == "leader" && out.Leader == "" {
			out.Leader = id
		}
		out.Members = append(out.Members, m)
	}
	return out, nil
}

func (p *fakePatroni) Switchover(_ context.Context, leader, candidate string) error {
	p.mu.Lock()
	p.switchovers = append(p.switchovers, leader+"->"+candidate)
	err, hook := p.switchoverErr, p.onSwitchover
	p.mu.Unlock()
	p.aw.record(p.node, "patroni.switchover:"+leader+"->"+candidate)
	if hook != nil {
		// What Patroni does, also when its answer is then lost (err).
		hook(leader, candidate)
	}
	return err
}

func (p *fakePatroni) Failover(_ context.Context, candidate string) error {
	p.mu.Lock()
	p.failovers = append(p.failovers, candidate)
	err, hook := p.failoverErr, p.onFailover
	p.mu.Unlock()
	p.aw.record(p.node, "patroni.failover:"+candidate)
	if err != nil {
		return err
	}
	if hook != nil {
		hook(candidate)
	}
	return nil
}

func (p *fakePatroni) switchoverCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.switchovers)
}

// --- fake etcd -------------------------------------------------------------------

type fakeKV struct {
	val []byte
	mod int64
}

// fakeEtcd is the coordination store: revisions, compare-and-swap, and
// injectable failures per node.
type fakeEtcd struct {
	aw *autoWorld

	mu  sync.Mutex
	rev int64
	kv  map[string]fakeKV
	// clientDown: the node's agent cannot reach the store at all.
	clientDown map[string]bool
	// putFaults are consumed one per write by the node: "condfail" (the
	// compare fails), "unknown-applied" (written, but the answer is lost),
	// "unknown-lost" (not written, answer lost), "unknown-held" (not
	// written yet, answer lost: the write is kept in held, and landHeld
	// applies it later, compares and all), "down" (not sent).
	putFaults map[string][]string
	held      []heldTxn
	// noSpace: etcd's NOSPACE alarm is on, and every write is refused (not
	// applied); writesTried counts the writes asked for, refused or not.
	noSpace     bool
	writesTried int
	// memberDown: that member's etcd does not answer status.
	memberDown map[string]bool
	// beforePut runs before every write, and beforeGet before every read,
	// outside the store's lock.
	beforePut func(node string)
	beforeGet func(node string)
	// afterGet runs after a read has taken its values and before it
	// returns them: a read in flight.
	afterGet func(node string)
	puts     []string
	// The Patroni lock as the store holds it. Without an override it follows
	// the Patroni fakes, with lockTTL left; with one, it names lockHolder
	// until lockExpiry on the world clock (zero: no expiry).
	lockOverride bool
	lockHolderOv string
	lockExpiry   time.Time
	lockTTL      time.Duration
	// lockLeaseOv and lockModOv are the key's lease and mod revision (0:
	// fakeLockLease and 1); lockDeletes counts deletes of the key (D36).
	lockLeaseOv, lockModOv int64
	lockDeletes            []string
	// ttlDown makes lease time-to-live requests fail.
	ttlDown map[string]bool
	// patroniCut: the node's Patroni cannot reach the store (clientDown is
	// the agent's own access).
	patroniCut map[string]bool
	// clusterID is the etcd cluster's ID; memberCluster overrides it for a
	// member's status, and answers for the cluster that answers a node's
	// requests (a member of another cluster). expect is what each node's
	// client was told to accept (SetCluster).
	clusterID     uint64
	memberCluster map[string]uint64
	answers       map[string]uint64
	expect        map[string]uint64
	// certs is the NotAfter of each member's server certificate as a new
	// connection shows it; absent: not known.
	certs map[string]time.Time
}

// recreate is etcd coming back empty as a new cluster with ID id.
func (e *fakeEtcd) recreate(id uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.kv, e.clusterID = map[string]fakeKV{}, id
}

// answering is the cluster that answers node, and mismatch the error of a
// client told to expect another one. e.mu is held.
func (e *fakeEtcd) mismatchLocked(node string) (uint64, error) {
	got := e.clusterID
	if id, ok := e.answers[node]; ok {
		got = id
	}
	if want := e.expect[node]; want != 0 && want != got {
		return got, &etcdgw.ClusterMismatchError{Endpoint: "https://10.0.0.3:2379", Want: want, Got: got}
	}
	return got, nil
}

// setLock makes the store's Patroni lock name holder ("" for none) until
// expiry, whatever the Patroni fakes say.
func (e *fakeEtcd) setLock(holder string, expiry time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lockOverride, e.lockHolderOv, e.lockExpiry = true, holder, expiry
}

// setLockLease is setLock with the key's lease and mod revision.
func (e *fakeEtcd) setLockLease(holder string, lease, mod int64, expiry time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lockOverride, e.lockHolderOv, e.lockExpiry, e.lockLeaseOv, e.lockModOv = true, holder, expiry, lease, mod
}

func (e *fakeEtcd) lockLeaseLocked() int64 {
	if e.lockLeaseOv != 0 {
		return e.lockLeaseOv
	}
	return fakeLockLease
}

func (e *fakeEtcd) lockModLocked() int64 {
	if e.lockModOv != 0 {
		return e.lockModOv
	}
	return 1
}

// followPatroni makes the store's lock follow the Patroni fakes again.
func (e *fakeEtcd) followPatroni() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.lockOverride = false
}

// lock returns the lock holder and its remaining time. e.mu is held.
func (e *fakeEtcd) lockLocked() (string, time.Duration) {
	if !e.lockOverride {
		return e.aw.lockHolder(), e.lockTTL
	}
	if e.lockHolderOv == "" {
		return "", 0
	}
	if e.lockExpiry.IsZero() {
		return e.lockHolderOv, e.lockTTL
	}
	left := e.lockExpiry.Sub(e.aw.clock.now())
	if left <= 0 {
		return "", 0
	}
	return e.lockHolderOv, left
}

func newFakeEtcd(aw *autoWorld) *fakeEtcd {
	return &fakeEtcd{aw: aw, kv: map[string]fakeKV{}, clientDown: map[string]bool{},
		putFaults: map[string][]string{}, memberDown: map[string]bool{}, lockTTL: 25 * time.Second, ttlDown: map[string]bool{},
		patroniCut: map[string]bool{}, clusterID: 7001, memberCluster: map[string]uint64{}, answers: map[string]uint64{},
		expect: map[string]uint64{}}
}

func (e *fakeEtcd) client(node string) EtcdClient { return etcdFor{e: e, node: node} }

func (e *fakeEtcd) setDown(node string, down bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.clientDown[node] = down
}

func (e *fakeEtcd) setMemberDown(node string, down bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.memberDown[node] = down
}

// setNoSpace turns etcd's NOSPACE alarm on or off.
func (e *fakeEtcd) setNoSpace(on bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.noSpace = on
}

func (e *fakeEtcd) triedWrites() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.writesTried
}

func (e *fakeEtcd) fault(node string, faults ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.putFaults[node] = append(e.putFaults[node], faults...)
}

// lockHolderNow is the store's lock holder.
func (e *fakeEtcd) lockHolderNow() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	h, _ := e.lockLocked()
	return h
}

// put writes key directly, as another writer would.
func (e *fakeEtcd) put(key string, val []byte) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.rev++
	e.kv[key] = fakeKV{val: val, mod: e.rev}
}

func (e *fakeEtcd) wipe() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.kv = map[string]fakeKV{}
}

// record returns the leader record without its nonce, or a zero one.
func (e *fakeEtcd) record() leaderRecord {
	r := e.recordNonce()
	r.Nonce = ""
	return r
}

// recordNonce returns the leader record, or a zero one.
func (e *fakeEtcd) recordNonce() leaderRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	var r leaderRecord
	if kv, ok := e.kv[leaderKey("synha")]; ok {
		_ = json.Unmarshal(kv.val, &r)
	}
	return r
}

func (e *fakeEtcd) putCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.puts)
}

type etcdFor struct {
	e    *fakeEtcd
	node string
}

var errStoreDown = errors.New("etcd /v3/kv/range: all 3 endpoints failed: connection refused")

func (c etcdFor) Get(ctx context.Context, key string) ([]byte, int64, bool, error) {
	kvs, _, err := c.GetKeysAt(ctx, key)
	if err != nil {
		return nil, 0, false, err
	}
	kv, ok := kvs[key]
	return kv.Value, kv.ModRevision, ok, nil
}

// lockLease is the lease ID the fake lock carries.
const fakeLockLease = 4242

func (c etcdFor) SetCluster(id uint64) {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	c.e.expect[c.node] = id
}

func (c etcdFor) GetKeysAt(ctx context.Context, keys ...string) (map[string]etcdgw.KV, etcdgw.Header, error) {
	if hook := c.e.beforeGet; hook != nil {
		hook(c.node)
	}
	out, h, err := c.getKeys(keys)
	if hook := c.e.afterGet; hook != nil && err == nil {
		hook(c.node)
	}
	return out, h, err
}

func (c etcdFor) getKeys(keys []string) (map[string]etcdgw.KV, etcdgw.Header, error) {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if c.e.clientDown[c.node] {
		return nil, etcdgw.Header{}, errStoreDown
	}
	id, err := c.e.mismatchLocked(c.node)
	if err != nil {
		return nil, etcdgw.Header{}, err
	}
	out := map[string]etcdgw.KV{}
	for _, key := range keys {
		if key == patroniLeaderKey("synha") {
			if h, _ := c.e.lockLocked(); h != "" {
				out[key] = etcdgw.KV{Value: []byte(h), ModRevision: c.e.lockModLocked(), Lease: c.e.lockLeaseLocked()}
			}
			continue
		}
		if kv, ok := c.e.kv[key]; ok {
			out[key] = etcdgw.KV{Value: append([]byte(nil), kv.val...), ModRevision: kv.mod}
		}
	}
	return out, etcdgw.Header{ClusterID: id, Revision: c.e.rev}, nil
}

func (c etcdFor) LeaseTimeToLive(_ context.Context, id int64) (int64, error) {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if c.e.clientDown[c.node] || c.e.ttlDown[c.node] {
		return 0, errStoreDown
	}
	if _, err := c.e.mismatchLocked(c.node); err != nil {
		return 0, err
	}
	h, left := c.e.lockLocked()
	if id != c.e.lockLeaseLocked() || h == "" {
		return -1, nil
	}
	return int64(left / time.Second), nil
}

// DeleteIf deletes Patroni's leader key only (the agent deletes nothing
// else): the lock then has no holder until a test sets one.
func (c etcdFor) DeleteIf(_ context.Context, key string, compares ...etcdgw.Compare) (bool, error) {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if c.e.clientDown[c.node] {
		return false, errStoreDown
	}
	if key != patroniLeaderKey("synha") {
		return false, fmt.Errorf("fake etcd: unexpected delete of %s", key)
	}
	h, _ := c.e.lockLocked()
	for _, cmp := range compares {
		switch {
		case cmp.ModRevision != nil && (h == "" || *cmp.ModRevision != c.e.lockModLocked()):
			return false, nil
		case cmp.Value != nil && h != string(cmp.Value):
			return false, nil
		}
	}
	if h == "" {
		return false, nil
	}
	c.e.lockOverride, c.e.lockHolderOv = true, ""
	c.e.lockDeletes = append(c.e.lockDeletes, c.node+":"+h)
	c.e.aw.record(c.node, "delete-lock:"+h)
	return true, nil
}

func (c etcdFor) PutIfRevision(ctx context.Context, key string, value []byte, modRevision int64) (bool, error) {
	return c.PutIf(ctx, key, value, etcdgw.ModIs(key, modRevision))
}

func (c etcdFor) PutIf(ctx context.Context, key string, value []byte, compares ...etcdgw.Compare) (bool, error) {
	ok, _, err := c.PutIfAt(ctx, key, value, compares...)
	return ok, err
}

func (c etcdFor) PutIfAt(_ context.Context, key string, value []byte, compares ...etcdgw.Compare) (bool, etcdgw.Header, error) {
	ok, err := c.putIf(key, value, compares...)
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	return ok, etcdgw.Header{ClusterID: c.e.clusterID, Revision: c.e.rev}, err
}

func (c etcdFor) putIf(key string, value []byte, compares ...etcdgw.Compare) (bool, error) {
	if hook := c.e.beforePut; hook != nil {
		hook(c.node)
	}
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if c.e.clientDown[c.node] {
		return false, errors.New("etcd /v3/kv/txn: all 3 endpoints failed: connection refused")
	}
	if _, err := c.e.mismatchLocked(c.node); err != nil {
		return false, fmt.Errorf("etcd /v3/kv/txn: %w; the write may have been applied in that cluster", err)
	}
	c.e.writesTried++
	if c.e.noSpace {
		return false, etcdgw.MarkNotApplied(errors.New("etcd /v3/kv/txn via https://10.0.0.1:2379: etcd returned HTTP 429: etcdserver: mvcc: database space exceeded"))
	}
	var fault string
	if q := c.e.putFaults[c.node]; len(q) > 0 {
		fault, c.e.putFaults[c.node] = q[0], q[1:]
	}
	switch fault {
	case "down":
		return false, errors.New("etcd /v3/kv/txn: all 3 endpoints failed: connection refused")
	case "condfail":
		return false, nil
	case "unknown-lost":
		return false, errors.New("etcd /v3/kv/txn via https://10.0.0.1:2379: outcome unknown, the write may or may not have been applied (re-read the key): EOF")
	case "unknown-held":
		c.e.held = append(c.e.held, heldTxn{node: c.node, key: key, value: append([]byte(nil), value...),
			compares: slices.Clone(compares)})
		return false, errors.New("etcd /v3/kv/txn via https://10.0.0.1:2379: outcome unknown, the write may or may not have been applied (re-read the key): EOF")
	}
	if !c.e.txnLocked(c.node, key, value, compares...) {
		return false, nil
	}
	if fault == "unknown-applied" {
		return false, errors.New("etcd /v3/kv/txn via https://10.0.0.1:2379: outcome unknown, the write may or may not have been applied (re-read the key): EOF")
	}
	return true, nil
}

// heldTxn is a write whose answer was lost and that has not landed yet: a
// stray write (the model's write-stray).
type heldTxn struct {
	node     string
	key      string
	value    []byte
	compares []etcdgw.Compare
}

// heldWrites is the stray writes not landed yet.
func (e *fakeEtcd) heldWrites() []heldTxn {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.held)
}

// landHeld applies node's oldest stray write now, with the compares it was
// sent with, and reports whether they held.
func (e *fakeEtcd) landHeld(node string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for i, h := range e.held {
		if h.node == node {
			e.held = slices.Delete(e.held, i, i+1)
			return e.txnLocked(h.node, h.key, h.value, h.compares...)
		}
	}
	panic("no held write of " + node)
}

// txnLocked applies one compare-and-swap: the put happens when every compare
// holds. e.mu is held.
func (e *fakeEtcd) txnLocked(node, key string, value []byte, compares ...etcdgw.Compare) bool {
	c := etcdFor{e: e, node: node}
	for _, cmp := range compares {
		switch {
		case cmp.Key == patroniLeaderKey("synha") && cmp.Value != nil:
			if h, _ := c.e.lockLocked(); h == "" || h != string(cmp.Value) {
				return false
			}
		case cmp.ModRevision != nil:
			if c.e.kv[cmp.Key].mod != *cmp.ModRevision {
				return false
			}
		case cmp.Value != nil:
			if kv, ok := c.e.kv[cmp.Key]; !ok || string(kv.val) != string(cmp.Value) {
				return false
			}
		}
	}
	c.e.rev++
	c.e.kv[key] = fakeKV{val: append([]byte(nil), value...), mod: c.e.rev}
	c.e.puts = append(c.e.puts, c.node+":"+string(value))
	if key == leaderKey("synha") {
		var r leaderRecord
		_ = json.Unmarshal(value, &r)
		if r.Released {
			c.e.aw.record(c.node, fmt.Sprintf("released@%d", r.Epoch))
		} else {
			c.e.aw.record(c.node, fmt.Sprintf("epoch@%d", r.Epoch))
		}
	}
	return true
}

// ServerCerts reports the members' certificates (fakeEtcd.certs).
func (c etcdFor) ServerCerts(context.Context) []etcdgw.ServerCert {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	var out []etcdgw.ServerCert
	for _, m := range autoMembers {
		sc := etcdgw.ServerCert{Endpoint: "https://" + m.Address + ":2379"}
		if na, ok := c.e.certs[m.NodeID]; ok && !c.e.memberDown[m.NodeID] {
			sc.NotAfter = na
		} else {
			sc.Err = "not known"
		}
		out = append(out, sc)
	}
	return out
}

// Status reports every member's endpoint; members that are down do not
// answer, and the others know a leader only while a majority answers.
func (c etcdFor) Status(context.Context) []etcdgw.EndpointStatus {
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	up := 0
	for _, m := range autoMembers {
		if !c.e.memberDown[m.NodeID] {
			up++
		}
	}
	leader := "0"
	if up >= 2 {
		for i, m := range autoMembers {
			if !c.e.memberDown[m.NodeID] {
				leader = strconv.Itoa(i + 1)
				break
			}
		}
	}
	var out []etcdgw.EndpointStatus
	for i, m := range autoMembers {
		ep := etcdgw.EndpointStatus{Endpoint: "https://" + m.Address + ":2379"}
		if c.e.memberDown[m.NodeID] {
			ep.Err = "dial tcp " + m.Address + ":2379: connect: connection refused"
		} else {
			id := strconv.Itoa(i + 1)
			ep.Reachable, ep.MemberID, ep.LeaderID, ep.Version = true, id, leader, "3.6.0"
			ep.ClusterID = c.e.clusterID
			if cid, ok := c.e.memberCluster[m.NodeID]; ok {
				ep.ClusterID = cid
			}
			ep.IsLeader = id == leader
		}
		out = append(out, ep)
	}
	return out
}

// --- assertions -------------------------------------------------------------------

func indexOf(events []string, want string) int {
	for i, e := range events {
		if e == want {
			return i
		}
	}
	return -1
}

func countEvent(events []string, want string) int {
	n := 0
	for _, e := range events {
		if e == want {
			n++
		}
	}
	return n
}
