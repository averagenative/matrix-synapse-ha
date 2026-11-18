package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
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
}

func newAutoWorld(t *testing.T) *autoWorld {
	t.Helper()
	aw := &autoWorld{world: newWorld(t), patroni: map[string]*fakePatroni{}, hangHealth: map[string]*atomic.Bool{}}
	aw.etcd = newFakeEtcd(aw)
	return aw
}

// autoConfig makes cfg an auto-mode (or witness) node of the test cluster.
func autoConfig(cfg *config.Config, mode string) {
	cfg.Mode = mode
	cfg.Auto.Cluster = "synha"
	cfg.Auto.Members = append([]config.Member(nil), autoMembers...)
	cfg.Auto.Patroni.PollInterval = time.Second
	cfg.Auto.Patroni.HandoverAfterRestarts = 0
	cfg.Synapse.StopTimeout = 10 * time.Millisecond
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
	autoConfig(&cfg, config.ModeAuto)
	if o.configure != nil {
		o.configure(&cfg)
	}

	n := &node{w: aw.world, id: id, cfg: cfg, logs: &syncBuffer{}}
	n.fake = enginetest.New(engine.KindDocker)
	n.fake.Add(engine.Container{Name: "synapse", Running: o.synapseRunning})
	n.fake.Add(engine.Container{Name: "synapse-postgres", Running: true, RestartPolicy: "unless-stopped"})
	n.eng = &recEngine{Fake: n.fake, n: n}
	n.pg = &fakePG{w: aw.world, id: id, addr: cfg.Postgres.AdvertiseAddress, running: true, primary: o.leader,
		slots: map[string]bool{}, timeline: 1, control: "in production"}
	n.sync = &fakeSyncer{n: n}
	n.cred = &fakeCreds{n: n}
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
		return errors.New("synapse is not answering")
	}), synapse.Options{
		Ref:            engine.Ref{Name: "synapse"},
		StopTimeout:    10 * time.Millisecond,
		HealthInterval: time.Second,
		HealthFailures: 3,
		VerifyTimeout:  20 * time.Millisecond,
		Logger:         log,
		Now:            aw.clock.now,
	})
	gate := n.gate
	n.traffic = &recTraffic{Proxy: traffic.NewProxy(func() bool {
		st := gate.Status()
		return st.Running && st.Healthy
	}), n: n}
	d := Deps{
		Config:      n.cfg,
		Logger:      log,
		Now:         aw.clock.now,
		Leadership:  n.lead,
		Engine:      n.eng,
		Gate:        n.gate,
		Postgres:    &strictPG{fakePG: n.pg, t: aw.t},
		Traffic:     n.traffic,
		NewPeer:     func(string, string) PeerClient { return &scriptPeer{err: unreachable} },
		NewSyncer:   func(PeerInfo) (Syncer, error) { return n.sync, nil },
		Credentials: n.cred,
	}
	if load != nil {
		d.LoadAuto = load
	} else {
		d.Patroni, d.Etcd = aw.pat(n.id), aw.etcd.client(n.id)
	}
	a, err := NewWithDeps(d)
	if err != nil {
		aw.t.Fatal(err)
	}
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

// makeLeader gives id the lock and makes its database the primary.
func (aw *autoWorld) makeLeader(id string) {
	aw.node(id).pg.set(func(p *fakePG) { p.primary, p.running = true, true })
	aw.pat(id).set(func(p *fakePatroni) { p.holds, p.role, p.state = true, "primary", "running" })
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
	t *testing.T
}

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
	// hang makes every call wait for its context.
	hang bool
	// lag is how far behind this member is when it is a replica.
	lag int64
	// absent leaves the member out of every cluster view.
	absent     bool
	clusterErr error
	paused     bool

	switchovers   []string
	switchoverErr error
	onSwitchover  func(leader, candidate string)
	calls         int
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

func (p *fakePatroni) Status(ctx context.Context) (patroni.NodeStatus, error) {
	p.mu.Lock()
	which := p.statusErr
	p.mu.Unlock()
	if err := p.enter(ctx, which); err != nil {
		return patroni.NodeStatus{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return patroni.NodeStatus{Name: orDefault(p.name, p.node), Scope: orDefault(p.scope, "synha"),
		Role: p.role, State: p.state, Timeline: 1, Paused: p.paused}, nil
}

func (p *fakePatroni) HoldsLeaderLock(ctx context.Context) (bool, error) {
	p.mu.Lock()
	which := p.lockErr
	p.mu.Unlock()
	if err := p.enter(ctx, which); err != nil {
		return false, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.holds, nil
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
		m := patroni.Member{Name: id, Timeline: 1, LagBytes: q.lag}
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
	if err != nil {
		return err
	}
	if hook != nil {
		hook(leader, candidate)
	}
	return nil
}

func (p *fakePatroni) Failover(context.Context, string) error {
	return errors.New("the fake Patroni does not fail over")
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
	// "unknown-lost" (not written, answer lost), "down" (not sent).
	putFaults map[string][]string
	// memberDown: that member's etcd does not answer status.
	memberDown map[string]bool
	// beforePut runs before every write, outside the store's lock.
	beforePut func(node string)
	puts      []string
}

func newFakeEtcd(aw *autoWorld) *fakeEtcd {
	return &fakeEtcd{aw: aw, kv: map[string]fakeKV{}, clientDown: map[string]bool{},
		putFaults: map[string][]string{}, memberDown: map[string]bool{}}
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

func (e *fakeEtcd) fault(node string, faults ...string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.putFaults[node] = append(e.putFaults[node], faults...)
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

// record returns the leader record, or a zero one.
func (e *fakeEtcd) record() leaderRecord {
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

func (c etcdFor) Get(_ context.Context, key string) ([]byte, int64, bool, error) {
	if key == patroniLeaderKey("synha") {
		// Patroni's lock, as the fakes hold it.
		c.e.mu.Lock()
		down := c.e.clientDown[c.node]
		c.e.mu.Unlock()
		if down {
			return nil, 0, false, errStoreDown
		}
		if h := c.e.aw.lockHolder(); h != "" {
			return []byte(h), 1, true, nil
		}
		return nil, 0, false, nil
	}
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if c.e.clientDown[c.node] {
		return nil, 0, false, errStoreDown
	}
	kv, ok := c.e.kv[key]
	if !ok {
		return nil, 0, false, nil
	}
	return append([]byte(nil), kv.val...), kv.mod, true, nil
}

func (c etcdFor) PutIfRevision(_ context.Context, key string, value []byte, modRevision int64) (bool, error) {
	if hook := c.e.beforePut; hook != nil {
		hook(c.node)
	}
	c.e.mu.Lock()
	defer c.e.mu.Unlock()
	if c.e.clientDown[c.node] {
		return false, errors.New("etcd /v3/kv/txn: all 3 endpoints failed: connection refused")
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
	}
	if cur := c.e.kv[key]; cur.mod != modRevision {
		return false, nil
	}
	c.e.rev++
	c.e.kv[key] = fakeKV{val: append([]byte(nil), value...), mod: c.e.rev}
	c.e.puts = append(c.e.puts, c.node+":"+string(value))
	if key == leaderKey("synha") {
		var r leaderRecord
		_ = json.Unmarshal(value, &r)
		c.e.aw.record(c.node, fmt.Sprintf("epoch@%d", r.Epoch))
	}
	if fault == "unknown-applied" {
		return false, errors.New("etcd /v3/kv/txn via https://10.0.0.1:2379: outcome unknown, the write may or may not have been applied (re-read the key): EOF")
	}
	return true, nil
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
