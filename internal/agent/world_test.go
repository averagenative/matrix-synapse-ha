package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/traffic"
)

// This file is the test harness: a world of nodes whose containers,
// databases and file sync are fakes sharing one lock, one event log and one
// clock. Every change to a Synapse container or a database's writability is
// checked against the single-writer invariant at the moment it happens.

var (
	errInjected = errors.New("injected failure")
	errCrashed  = errors.New("agent process crashed")
)

// fault is an injected failure on one operation of one node.
type fault struct {
	// crash makes the node's agent behave as dead from this point: every
	// later call it makes fails without effect, as if the process exited.
	crash bool
	// sticky keeps the fault in place: the operation fails every time.
	sticky bool
}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type world struct {
	t     *testing.T
	clock *clock

	mu          sync.Mutex
	events      []string
	nodes       map[string]*node
	order       []string
	partitioned bool
	// declareDown is the agents' declare-down window; zero disables the
	// retry, which waits in real time.
	declareDown time.Duration
	crashed     map[string]bool
	dead        map[string]bool
	faults      map[string]fault
	violations  []string
	// allowDual suspends the invariant, for the forced-promotion partition
	// scenario where two writers are the documented consequence.
	allowDual bool
	nextTx    int
	files     map[string]map[string]string
}

func newWorld(t *testing.T) *world {
	t.Helper()
	w := &world{
		t:       t,
		clock:   &clock{t: time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)},
		nodes:   map[string]*node{},
		crashed: map[string]bool{},
		dead:    map[string]bool{},
		faults:  map[string]fault{},
		files:   map[string]map[string]string{},
	}
	t.Cleanup(func() {
		w.mu.Lock()
		nodes := append([]string(nil), w.order...)
		w.mu.Unlock()
		for _, id := range nodes {
			n := w.node(id)
			n.closeServer()
			if t.Failed() {
				t.Logf("--- log of node %s ---\n%s", id, n.logs.String())
			}
		}
		if t.Failed() {
			t.Logf("--- events ---\n%s", strings.Join(w.eventsCopy(), "\n"))
		}
	})
	return w
}

func (w *world) node(id string) *node {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.nodes[id]
}

// recordLocked appends an event and checks the invariant. w.mu is held.
func (w *world) recordLocked(id, ev string) {
	w.events = append(w.events, id+":"+ev)
	w.checkLocked(id + ":" + ev)
}

func (w *world) record(id, ev string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.recordLocked(id, ev)
}

// checkLocked asserts at most one Synapse runs and at most one database is
// writable, across all nodes, right now.
func (w *world) checkLocked(after string) {
	if w.allowDual {
		return
	}
	var serving, writable []string
	for _, id := range w.order {
		n := w.nodes[id]
		if n.fake.Running("synapse") {
			serving = append(serving, id)
		}
		if n.pg.running && n.pg.primary {
			writable = append(writable, id)
		}
	}
	if len(serving) > 1 {
		w.violations = append(w.violations, fmt.Sprintf("after %s: Synapse runs on %v", after, serving))
	}
	if len(writable) > 1 {
		w.violations = append(w.violations, fmt.Sprintf("after %s: Postgres is writable on %v", after, writable))
	}
}

// faultLocked returns the injected failure for op on node id, if any.
func (w *world) faultLocked(id, op string) error {
	if w.crashed[id] {
		return errCrashed
	}
	f, ok := w.faults[id+":"+op]
	if !ok {
		return nil
	}
	if !f.sticky {
		delete(w.faults, id+":"+op)
	}
	w.events = append(w.events, id+":FAULT "+op)
	if f.crash {
		w.crashed[id] = true
		return errCrashed
	}
	return fmt.Errorf("%s on %s: %w", op, id, errInjected)
}

func (w *world) fault(id, op string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.faultLocked(id, op)
}

func (w *world) inject(id, op string, crash bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.faults[id+":"+op] = fault{crash: crash}
}

// injectSticky makes op fail on the node every time, not once.
func (w *world) injectSticky(id, op string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.faults[id+":"+op] = fault{sticky: true}
}

func (w *world) downWindow() time.Duration {
	if w.declareDown > 0 {
		return w.declareDown
	}
	return -1
}

func (w *world) setPartitioned(v bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.partitioned = v
}

func (w *world) eventsCopy() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.events...)
}

func (w *world) mark() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.events)
}

func (w *world) eventsSince(mark int) []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.events[mark:]...)
}

func (w *world) assertNoViolations(t *testing.T) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.violations) > 0 {
		t.Fatalf("single-writer invariant violated:\n%s", strings.Join(w.violations, "\n"))
	}
}

// write commits a transaction through every node where Synapse runs on a
// writable database, as client traffic would, and returns those nodes.
func (w *world) write() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.nextTx++
	var took []string
	for _, id := range w.order {
		n := w.nodes[id]
		if n.fake.Running("synapse") && n.pg.running && n.pg.primary {
			n.pg.writes = append(n.pg.writes, w.nextTx)
			took = append(took, id)
		}
	}
	return took
}

// upload adds a media file on the node.
func (w *world) upload(id, name string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.files[id] == nil {
		w.files[id] = map[string]string{}
	}
	w.files[id][name] = name
}

// --- node ----------------------------------------------------------------------

// mkRecvDir makes the directory a node's agent keeps the receive marker in.
func mkRecvDir(t *testing.T, dir string) string {
	t.Helper()
	d := filepath.Join(dir, "synha-sshd")
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	return d
}

type node struct {
	w    *world
	id   string
	cfg  config.Config
	fake *enginetest.Fake
	eng  *recEngine
	pg   *fakePG
	sync *fakeSyncer
	cred *fakeCreds
	logs *syncBuffer
	// recvDir is where the agent keeps the receive marker (D40), as the
	// sidecar's /etc/synha-sshd.
	recvDir string
	// rescueDir is the rescue dir (D42) when nodeOpts.rescue is set.
	rescueDir string

	// unhealthy makes the Synapse health check fail.
	unhealthy atomic.Bool
	// newPeer overrides the real API peer client.
	newPeer func(address, token string) PeerClient
	// startBackoff is the gate's start back-off (D54); nil, the default
	// here, turns it off.
	startBackoff func(int) time.Duration

	lead    *recLead
	gate    *synapse.Gate
	traffic *recTraffic
	agentP  atomic.Pointer[Agent]

	ln  net.Listener
	srv *http.Server
}

type nodeOpts struct {
	// running Synapse and Postgres, and Postgres as a primary with data.
	synapseRunning bool
	pgRunning      bool
	pgPrimary      bool
	pgEmpty        bool
	restartPolicy  string
	// pgRestartPolicy is the Postgres container's restart policy.
	pgRestartPolicy string
	configure       func(*config.Config)
	newPeer         func(address, token string) PeerClient
	// state, peer and token seed the node's durable files before its
	// agent first starts.
	state *leadership.State
	peer  *PeerInfo
	token string
	// rescue turns the rescue window on (D42), in a sync root of its own.
	rescue bool
	// startBackoff turns the gate's start back-off on (D54).
	startBackoff func(int) time.Duration
}

// existingServer is a working single-node deployment: Synapse and a primary
// Postgres running.
var existingServer = nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true}

// emptyServer is a second machine with the same stack and empty volumes.
var emptyServer = nodeOpts{pgEmpty: true}

func (w *world) addNode(id string, o nodeOpts) *node {
	w.t.Helper()
	dir := w.t.TempDir()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		w.t.Fatal(err)
	}
	cfg := config.Default()
	cfg.NodeID = id
	cfg.StateDir = filepath.Join(dir, "state")
	cfg.ClusterTokenFile = filepath.Join(dir, "etc", "cluster-token")
	cfg.Postgres.ReplicationPasswordFile = filepath.Join(dir, "etc", "replication-password")
	cfg.Listen.Peer = ln.Addr().String()
	cfg.Listen.Control = filepath.Join(dir, "control.sock")
	cfg.Postgres.AdvertiseAddress = "pg-" + id + ":5432"
	cfg.Sync.AdvertiseAddress = "sync-" + id + ":2222"
	cfg.Synapse.StartTokenDir = filepath.Join(dir, "synapse-start")
	cfg.Synapse.LeaseDir = filepath.Join(dir, "synha-lease")
	cfg.Fencing.PollInterval = 5 * time.Second
	if o.configure != nil {
		o.configure(&cfg)
	}

	n := &node{w: w, id: id, cfg: cfg, logs: &syncBuffer{}, ln: ln, newPeer: o.newPeer, recvDir: mkRecvDir(w.t, dir),
		startBackoff: o.startBackoff}
	if o.rescue {
		if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
			w.t.Fatal(err)
		}
		n.rescueDir = filepath.Join(dir, "data", filesync.RescueDirName)
	}
	n.fake = enginetest.New(engine.KindDocker)
	n.fake.Add(engine.Container{Name: "synapse", Running: o.synapseRunning, RestartPolicy: o.restartPolicy})
	n.fake.Add(engine.Container{Name: "synapse-postgres", Running: o.pgRunning, RestartPolicy: o.pgRestartPolicy})
	n.eng = &recEngine{Fake: n.fake, n: n}
	n.pg = &fakePG{w: w, id: id, eng: n.eng, addr: cfg.Postgres.AdvertiseAddress, running: o.pgRunning, primary: o.pgPrimary,
		empty: o.pgEmpty, slots: map[string]bool{}, timeline: 1, control: "shut down",
		prereqs: postgres.Prereqs{Checks: []postgres.Check{{Name: "wal_level", OK: true}}}}
	if o.pgPrimary && !o.pgEmpty {
		w.nextTx++
		n.pg.writes = []int{w.nextTx}
	}
	n.sync = &fakeSyncer{n: n}
	n.cred = &fakeCreds{n: n}
	if o.state != nil {
		st := *o.state
		st.NodeID = id
		if err := leadership.NewStore(cfg.StateDir).Save(st); err != nil {
			w.t.Fatal(err)
		}
	}
	if o.peer != nil {
		if err := NewPeerRegistry(cfg.StateDir).Save(*o.peer); err != nil {
			w.t.Fatal(err)
		}
	}
	if o.token != "" {
		if err := writeSecret(cfg.ClusterTokenFile, o.token); err != nil {
			w.t.Fatal(err)
		}
	}

	w.mu.Lock()
	w.nodes[id] = n
	w.order = append(w.order, id)
	w.mu.Unlock()

	n.startAgent()
	n.srv = &http.Server{Handler: http.HandlerFunc(n.servePeer), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = n.srv.Serve(ln) }()
	return n
}

func (n *node) agent() *Agent { return n.agentP.Load() }

// addr is where the node's peer API really listens; cfg.Listen.Peer may be
// a wildcard in tests of what the agent advertises.
func (n *node) addr() string { return n.ln.Addr().String() }

// startAgent builds a fresh agent process from the node's durable state.
func (n *node) startAgent() {
	n.w.t.Helper()
	log := slog.New(slog.NewTextHandler(n.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	man := leadership.NewManual(leadership.NewStore(n.cfg.StateDir), n.cfg.NodeID)
	n.lead = &recLead{Manual: man, n: n}
	n.gate = synapse.NewGate(n.eng, healthFunc(func(context.Context) error {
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
		StartBackoff:   n.startBackoff,
		Logger:         log,
		Now:            n.w.clock.now,
	})
	gate := n.gate
	n.traffic = &recTraffic{Proxy: traffic.NewProxy(routableFunc(gate)), n: n}
	newPeer := n.newPeer
	if newPeer == nil {
		newPeer = func(address, token string) PeerClient {
			return &faultPeer{PeerClient: NewAPIPeer(address, token, 2*time.Second, 10*time.Second), n: n}
		}
	}
	a, err := NewWithDeps(Deps{
		Config:            n.cfg,
		Logger:            log,
		Now:               n.w.clock.now,
		DeclareDownWindow: n.w.downWindow(),
		Leadership:        n.lead,
		Engine:            n.eng,
		Gate:              n.gate,
		Postgres:          n.pg,
		Traffic:           n.traffic,
		NewPeer:           newPeer,
		NewSyncer:         func(PeerInfo) (Syncer, error) { return n.sync, nil },
		Credentials:       n.cred,
		ReceiveDir:        n.recvDir,
		RescueDir:         n.rescueDir,
	})
	if err != nil {
		n.w.t.Fatal(err)
	}
	n.agentP.Store(a)
}

// restart simulates the agent process starting again after a crash: the
// containers and databases are as the crash left them.
func (n *node) restart() {
	n.w.mu.Lock()
	delete(n.w.crashed, n.id)
	n.w.mu.Unlock()
	n.startAgent()
}

// kill simulates the machine going down: the agent stops answering, and
// Synapse and Postgres stop without a clean shutdown.
func (n *node) kill() {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	n.w.dead[n.id] = true
	n.w.crashed[n.id] = true
	n.fake.SetRunning("synapse", false)
	if n.pg.running {
		n.pg.running = false
		n.pg.control = "in production"
		if !n.pg.primary {
			n.pg.control = "in archive recovery"
		}
	}
	n.w.events = append(n.w.events, n.id+":KILLED")
}

// revive brings the machine back with containers stopped and a new agent.
func (n *node) revive() {
	n.w.mu.Lock()
	delete(n.w.dead, n.id)
	n.w.events = append(n.w.events, n.id+":REVIVED")
	n.w.mu.Unlock()
	n.restart()
}

func (n *node) closeServer() {
	if n.srv != nil {
		_ = n.srv.Close()
	}
}

// servePeer is the node's peer API on loopback TCP. A dead, crashed or
// partitioned node drops the connection instead of answering.
func (n *node) servePeer(w http.ResponseWriter, r *http.Request) {
	if n.unreachable() {
		panic(http.ErrAbortHandler)
	}
	rec := httptest.NewRecorder()
	n.agent().PeerHandler().ServeHTTP(rec, r)
	if n.unreachable() || n.w.fault(n.id, "respond:"+r.URL.Path) != nil {
		panic(http.ErrAbortHandler)
	}
	for k, v := range rec.Header() {
		w.Header()[k] = v
	}
	w.WriteHeader(rec.Code)
	_, _ = w.Write(rec.Body.Bytes())
}

func (n *node) unreachable() bool {
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	return n.w.partitioned || n.w.dead[n.id] || n.w.crashed[n.id]
}

func (n *node) tick(t *testing.T) error {
	t.Helper()
	return n.agent().ReconcileOnce(context.Background())
}

func (n *node) mustTick(t *testing.T) {
	t.Helper()
	if err := n.tick(t); err != nil {
		t.Fatalf("%s: reconcile: %v", n.id, err)
	}
}

func (n *node) state() leadership.State { return n.lead.Current() }

func (n *node) synapseRunning() bool { return n.fake.Running("synapse") }

func (n *node) token(t *testing.T) string {
	t.Helper()
	tok, err := readSecret(n.cfg.ClusterTokenFile)
	if err != nil || tok == "" {
		t.Fatalf("token of %s: %q, %v", n.id, tok, err)
	}
	return tok
}

type healthFunc func(context.Context) error

func (f healthFunc) Check(ctx context.Context) error { return f(ctx) }

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// --- recording wrappers ------------------------------------------------------------

// recEngine records Synapse lifecycle calls and lets them fail.
type recEngine struct {
	*enginetest.Fake
	n *node
	// hook runs after a successful lifecycle call, before it is recorded;
	// pre before every lifecycle call, before its fault.
	hook func(id, verb string)
	pre  func(id, verb string)
	// onFind, when set, runs at the start of every Find with the name looked
	// for: something that happens while a caller looks.
	onFind atomic.Pointer[func(name string)]
	// hang holds the verbs ("find", "inspect", "stop", "kill") whose calls
	// block until their context ends, as an engine that does not answer
	// (D39); "stop-done" and "kill-done" carry the stop or the kill out
	// first and then block.
	hang sync.Map
	// ctxStrict: an inspection whose context has ended fails, as with the
	// engine's client.
	ctxStrict atomic.Bool
}

// hangs blocks until ctx ends when verb hangs, and returns ctx's error.
func (e *recEngine) hangs(ctx context.Context, verb string) error {
	if _, ok := e.hang.Load(verb); !ok {
		return nil
	}
	<-ctx.Done()
	return fmt.Errorf("engine: %s: %w", verb, ctx.Err())
}

func (e *recEngine) Find(ctx context.Context, ref engine.Ref) (engine.Container, error) {
	if h := e.onFind.Load(); h != nil {
		(*h)(ref.Name)
	}
	if err := e.hangs(ctx, "find"); err != nil {
		return engine.Container{}, err
	}
	if err := e.n.w.fault(e.n.id, "engine.find"); err != nil {
		return engine.Container{}, err
	}
	return e.Fake.Find(ctx, ref)
}

func (e *recEngine) Inspect(ctx context.Context, id string) (engine.Container, error) {
	if err := e.hangs(ctx, "inspect"); err != nil {
		return engine.Container{}, err
	}
	// As the engine's client: a request whose time is up is not sent.
	if err := ctx.Err(); err != nil && e.ctxStrict.Load() {
		return engine.Container{}, fmt.Errorf("engine: inspect: %w", err)
	}
	if e.n.w.crashedNode(e.n.id) {
		return engine.Container{}, errCrashed
	}
	return e.Fake.Inspect(ctx, id)
}

func (e *recEngine) Start(ctx context.Context, id string) error {
	return e.lifecycle(id, "start", func() error { return e.Fake.Start(ctx, id) })
}

func (e *recEngine) Stop(ctx context.Context, id string, d time.Duration) error {
	if err := e.hangs(ctx, "stop"); err != nil {
		return err
	}
	return e.lifecycle(id, "stop", func() error {
		if err := e.Fake.Stop(ctx, id, d); err != nil {
			return err
		}
		return e.hangs(ctx, "stop-done")
	})
}

func (e *recEngine) Kill(ctx context.Context, id string) error {
	if err := e.hangs(ctx, "kill"); err != nil {
		return err
	}
	return e.lifecycle(id, "kill", func() error {
		if err := e.Fake.Kill(ctx, id); err != nil {
			return err
		}
		return e.hangs(ctx, "kill-done")
	})
}

func (e *recEngine) lifecycle(id, verb string, f func() error) error {
	op := id + "." + verb
	if e.pre != nil {
		e.pre(id, verb)
	}
	if err := e.n.w.fault(e.n.id, op); err != nil {
		return err
	}
	err := f()
	if err == nil && e.hook != nil {
		e.hook(id, verb)
	}
	e.n.w.record(e.n.id, op)
	return err
}

func (w *world) crashedNode(id string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.crashed[id]
}

// recLead records every persisted role change and lets transitions fail.
type recLead struct {
	*leadership.Manual
	n *node
}

func (l *recLead) do(op string, f func() (leadership.State, error)) (leadership.State, error) {
	if err := l.n.w.fault(l.n.id, op); err != nil {
		return l.Current(), err
	}
	before := l.Current()
	st, err := f()
	if err == nil && (st.Role != before.Role || st.Epoch != before.Epoch) {
		l.n.w.mu.Lock()
		if st.Epoch < before.Epoch {
			l.n.w.violations = append(l.n.w.violations, fmt.Sprintf("%s: epoch decreased from %d to %d", l.n.id, before.Epoch, st.Epoch))
		}
		l.n.w.recordLocked(l.n.id, fmt.Sprintf("state.%s@%d", st.Role, st.Epoch))
		l.n.w.mu.Unlock()
	}
	return st, err
}

func (l *recLead) Init() (leadership.State, error) { return l.do("state.init", l.Manual.Init) }
func (l *recLead) Join(e uint64) (leadership.State, error) {
	return l.do("state.join", func() (leadership.State, error) { return l.Manual.Join(e) })
}
func (l *recLead) Promote(e uint64) (leadership.State, error) {
	return l.do("state.promote", func() (leadership.State, error) { return l.Manual.Promote(e) })
}
func (l *recLead) BeginDemote() (leadership.State, error) {
	return l.do("state.demote", l.Manual.BeginDemote)
}
func (l *recLead) BecomeStandby(e uint64) (leadership.State, error) {
	return l.do("state.standby", func() (leadership.State, error) { return l.Manual.BecomeStandby(e) })
}
func (l *recLead) Observe(e uint64) (leadership.State, bool, error) {
	var sup bool
	st, err := l.do("state.observe", func() (leadership.State, error) {
		st, s, err := l.Manual.Observe(e)
		sup = s
		return st, err
	})
	return st, sup, err
}

// recTraffic records announcement changes.
type recTraffic struct {
	*traffic.Proxy
	n *node

	mu        sync.Mutex
	announced bool
}

func (r *recTraffic) Announce(ctx context.Context, l traffic.Leader) error {
	if err := r.n.w.fault(r.n.id, "announce"); err != nil {
		return err
	}
	r.mu.Lock()
	was := r.announced
	r.announced = true
	r.mu.Unlock()
	err := r.Proxy.Announce(ctx, l)
	if !was {
		r.n.w.record(r.n.id, fmt.Sprintf("announce@%d", l.Epoch))
	}
	return err
}

func (r *recTraffic) Withdraw(ctx context.Context) error {
	if err := r.n.w.fault(r.n.id, "withdraw"); err != nil {
		return err
	}
	r.mu.Lock()
	was := r.announced
	r.announced = false
	r.mu.Unlock()
	err := r.Proxy.Withdraw(ctx)
	if was {
		r.n.w.record(r.n.id, "withdraw")
	}
	return err
}

func (r *recTraffic) isAnnounced() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.announced
}

// faultPeer lets calls from a node to its peer fail, and makes a crashed
// node's calls fail.
type faultPeer struct {
	PeerClient
	n *node
}

func (p *faultPeer) State(ctx context.Context) (api.NodeState, error) {
	if err := p.n.w.fault(p.n.id, "peer.state"); err != nil {
		return api.NodeState{}, &api.TransportError{Err: err}
	}
	return p.PeerClient.State(ctx)
}

func (p *faultPeer) Demote(ctx context.Context, req api.DemoteRequest) (api.NodeState, error) {
	if err := p.n.w.fault(p.n.id, "peer.demote"); err != nil {
		return api.NodeState{}, &api.TransportError{Err: err}
	}
	return p.PeerClient.Demote(ctx, req)
}

func (p *faultPeer) Join(ctx context.Context, req api.JoinRequest) (api.JoinResponse, error) {
	if err := p.n.w.fault(p.n.id, "peer.join"); err != nil {
		return api.JoinResponse{}, &api.TransportError{Err: err}
	}
	return p.PeerClient.Join(ctx, req)
}

func (p *faultPeer) SwitchoverPromote(ctx context.Context, req api.SwitchoverPromoteRequest) (api.NodeState, error) {
	if err := p.n.w.fault(p.n.id, "peer.switchover"); err != nil {
		return api.NodeState{}, &api.TransportError{Err: err}
	}
	return p.PeerClient.SwitchoverPromote(ctx, req)
}

// --- fake Postgres -----------------------------------------------------------------

// fakePG models one node's database as the list of transactions it holds.
// A replica that streams from a running primary holds what the primary
// holds, as long as its history is a prefix of the primary's.
type fakePG struct {
	w    *world
	id   string
	addr string
	// eng is the node's engine: as postgres.Manager, every call looks the
	// container up through it first, so while the engine does not answer
	// that lookup, Postgres does not answer either.
	eng *recEngine

	// Guarded by w.mu.
	running   bool
	primary   bool
	empty     bool
	writes    []int
	upstream  string
	slots     map[string]bool
	syncNames string
	control   string
	timeline  int
	// hold stops a replica from catching up while it still reports
	// streaming, to model lag.
	hold        bool
	prereqs     postgres.Prereqs
	rewindFails bool
	// probes counts one-shot probes; probeState, when set, is what they find.
	probes     int
	probeState postgres.Recovery
	// ctxStrict: a session query on a done ctx fails, as a real one does.
	ctxStrict bool
	// held is the reason queries are held (auto mode's Hold), "" when not.
	held  string
	holds []string
	// disk, when set, is what a look at the data volume finds (D37);
	// otherwise a half-empty 100 GiB volume.
	disk    *postgres.Disk
	diskErr error
	// wal, when set, answers WALPositions (D37); otherwise they cannot be
	// read.
	wal func() (postgres.WALPositions, error)
	// cut, when set, is what CutShutdown finds (D50).
	cut postgres.ShutdownCut
	// known, when set, is the highest timeline the database knows
	// (KnownTimeline, auto mode's strictPG); otherwise its timeline.
	known int64
}

var _ Postgres = (*fakePG)(nil)

var _ DiskProber = (*fakePG)(nil)

var _ WALPositioner = (*fakePG)(nil)

var _ ShutdownCutter = (*fakePG)(nil)

// CutShutdown records "pg.cut" and finds cut, or CutSent when it is not set:
// a sent cut ends the server, as SIGQUIT ends the postmaster (D50).
func (p *fakePG) CutShutdown(ctx context.Context) (postgres.ShutdownCut, string, error) {
	if err := p.enter(ctx, "pg.cut"); err != nil {
		return "", "", err
	}
	defer p.leave()
	p.w.recordLocked(p.id, "pg.cut")
	res := p.cut
	if res == "" {
		res = postgres.CutSent
	}
	if !p.running {
		res = postgres.CutNotStopping
	}
	if res == postgres.CutSent {
		p.running, p.primary = false, false
	}
	return res, "set by the test", nil
}

// WALPositions answers from wal and records "pg.wal".
func (p *fakePG) WALPositions(ctx context.Context) (postgres.WALPositions, error) {
	if err := p.enter(ctx, "pg.wal"); err != nil {
		return postgres.WALPositions{}, err
	}
	f, running := p.wal, p.running
	p.w.recordLocked(p.id, "pg.wal")
	p.leave()
	switch {
	case !running:
		return postgres.WALPositions{}, postgres.ErrNotRunning
	case f == nil:
		return postgres.WALPositions{}, errors.New("fake: no WAL positions")
	}
	return f()
}

func (p *fakePG) Disk(ctx context.Context) (postgres.Disk, error) {
	if err := p.located(ctx); err != nil {
		return postgres.Disk{}, err
	}
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if p.diskErr != nil {
		return postgres.Disk{}, p.diskErr
	}
	if p.disk != nil {
		return *p.disk, nil
	}
	return postgres.Disk{SizeBytes: 100 << 30, AvailBytes: 50 << 30, Probed: true}, nil
}

// enter looks the container up, then takes the world's lock; it fails
// instead when a fault is injected for op.
func (p *fakePG) enter(ctx context.Context, op string) error {
	if err := p.located(ctx); err != nil {
		return err
	}
	p.w.mu.Lock()
	if err := p.w.faultLocked(p.id, op); err != nil {
		p.w.mu.Unlock()
		return err
	}
	return nil
}

func (p *fakePG) leave() { p.w.mu.Unlock() }

// located is postgres.Manager's lookup of its container (container ->
// engine.Find): it blocks while the engine does not answer the lookup, until
// ctx ends.
func (p *fakePG) located(ctx context.Context) error {
	if err := p.eng.hangs(ctx, "find"); err != nil {
		return fmt.Errorf("locate Postgres container: %w", err)
	}
	return nil
}

func (p *fakePG) byAddr(addr string) *fakePG {
	for _, n := range p.w.nodes {
		if n.pg.addr == addr {
			return n.pg
		}
	}
	return nil
}

func isPrefix(a, b []int) bool {
	if len(a) > len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// upstreamPG returns the primary this replica streams from, or nil.
func (p *fakePG) upstreamPG() *fakePG {
	if !p.running || p.primary || p.upstream == "" || p.w.partitioned {
		return nil
	}
	up := p.w.nodes[p.upstream].pg
	if !up.running || !up.primary || p.w.dead[up.id] || !up.slots[postgres.SlotName(p.id)] || !isPrefix(p.writes, up.writes) {
		return nil
	}
	return up
}

func (p *fakePG) catchUp() {
	if up := p.upstreamPG(); up != nil && !p.hold {
		p.writes = append([]int(nil), up.writes...)
	}
}

func lsnOf(w []int) postgres.LSN { return postgres.LSN(uint64(len(w)) * 0x100) }

func (p *fakePG) Running(ctx context.Context) (bool, error) {
	if err := p.enter(ctx, "pg.running"); err != nil {
		return false, err
	}
	defer p.leave()
	return p.running, nil
}

func (p *fakePG) Start(ctx context.Context) error {
	if err := p.enter(ctx, "pg.start"); err != nil {
		return err
	}
	defer p.leave()
	if p.empty {
		return errors.New("the data directory is empty")
	}
	if !p.running {
		p.running = true
		p.w.recordLocked(p.id, "pg.start")
	}
	return nil
}

func (p *fakePG) Stop(ctx context.Context) error {
	if err := p.enter(ctx, "pg.stop"); err != nil {
		return err
	}
	defer p.leave()
	if p.running {
		p.catchUpReplicas()
		p.running = false
		p.control = "shut down"
		if !p.primary {
			p.control = "shut down in recovery"
		}
		p.w.recordLocked(p.id, "pg.stop")
	}
	return nil
}

// catchUpReplicas models a clean shutdown sending all WAL to replicas.
func (p *fakePG) catchUpReplicas() {
	for _, n := range p.w.nodes {
		if n.pg != p {
			n.pg.catchUp()
		}
	}
}

func (p *fakePG) Status(ctx context.Context) (postgres.Status, error) {
	if err := p.enter(ctx, "pg.status"); err != nil {
		return postgres.Status{}, err
	}
	defer p.leave()
	if !p.running {
		return postgres.Status{}, nil
	}
	if !p.primary {
		p.catchUp()
		up := p.upstreamPG()
		return postgres.Status{Running: true, InRecovery: true, Timeline: p.timeline,
			ReceiveLSN: lsnOf(p.writes), ReplayLSN: lsnOf(p.writes), Streaming: up != nil, ReplayAge: 3 * time.Second}, nil
	}
	st := postgres.Status{Running: true, Timeline: p.timeline, CurrentLSN: lsnOf(p.writes), SynchronousNames: p.syncNames}
	for _, id := range p.w.order {
		q := p.w.nodes[id].pg
		if q == p {
			continue
		}
		q.catchUp()
		if q.upstreamPG() == p {
			sync := "async"
			if p.syncNames == `"`+postgres.SlotName(id)+`"` {
				sync = "sync"
			}
			st.Replicas = append(st.Replicas, postgres.Replica{Name: postgres.SlotName(id), State: "streaming",
				SyncState: sync, LagBytes: int64(lsnOf(p.writes) - lsnOf(q.writes))})
		}
	}
	for _, id := range p.w.order {
		slot := postgres.SlotName(id)
		if p.slots[slot] {
			_, active := st.Replica(slot)
			st.Slots = append(st.Slots, postgres.Slot{Name: slot, Active: active, WALStatus: "reserved", SafeBytes: -1})
		}
	}
	return st, nil
}

func (p *fakePG) Writable(ctx context.Context) (bool, error) {
	if err := p.enter(ctx, "pg.writable"); err != nil {
		return false, err
	}
	defer p.leave()
	return p.running && p.primary, nil
}

func (p *fakePG) ProbeRecovery(ctx context.Context) (postgres.Recovery, string, error) {
	if err := p.enter(ctx, "pg.probe"); err != nil {
		return postgres.RecoveryUnknown, "", err
	}
	defer p.leave()
	p.probes++
	switch {
	case p.probeState != "":
		return p.probeState, "set by the test", nil
	case !p.running:
		return postgres.RecoveryNoServer, "no server", nil
	case p.primary:
		return postgres.RecoveryPrimary, "pg_is_in_recovery() is false", nil
	}
	return postgres.RecoveryReplica, "pg_is_in_recovery() is true", nil
}

func (p *fakePG) InRecovery(ctx context.Context) (bool, error) {
	if err := p.enter(ctx, "pg.inrecovery"); err != nil {
		return false, err
	}
	defer p.leave()
	if p.ctxStrict && ctx.Err() != nil {
		return false, fmt.Errorf("postgres: %w", ctx.Err())
	}
	if !p.running {
		return false, postgres.ErrNotRunning
	}
	return !p.primary, nil
}

func (p *fakePG) Promote(ctx context.Context) error {
	if err := p.enter(ctx, "pg.promote"); err != nil {
		return err
	}
	defer p.leave()
	if !p.running {
		return postgres.ErrNotRunning
	}
	if !p.primary {
		p.catchUp()
		p.primary, p.upstream = true, ""
		p.timeline++
		p.w.recordLocked(p.id, "pg.promote")
	}
	return nil
}

func (p *fakePG) WaitReplayed(ctx context.Context, target postgres.LSN) error {
	if err := p.enter(ctx, "pg.waitreplayed"); err != nil {
		return err
	}
	defer p.leave()
	p.catchUp()
	if got := lsnOf(p.writes); got < target {
		return fmt.Errorf("replica replayed up to %s, short of %s", got, target)
	}
	return nil
}

func (p *fakePG) WaitStreaming(ctx context.Context) error {
	if err := p.enter(ctx, "pg.waitstreaming"); err != nil {
		return err
	}
	defer p.leave()
	p.catchUp()
	if p.upstreamPG() == nil {
		return errors.New("replica is not streaming from its primary")
	}
	return nil
}

func (p *fakePG) ControlData(ctx context.Context) (postgres.ControlData, error) {
	if err := p.enter(ctx, "pg.control"); err != nil {
		return postgres.ControlData{}, err
	}
	defer p.leave()
	if p.running {
		return postgres.ControlData{}, errors.New("reading the control file requires Postgres to be stopped")
	}
	return postgres.ControlData{State: p.control, Checkpoint: lsnOf(p.writes), Timeline: p.timeline}, nil
}

func (p *fakePG) DataDirEmpty(ctx context.Context) (bool, error) {
	if err := p.enter(ctx, "pg.datadirempty"); err != nil {
		return false, err
	}
	defer p.leave()
	return p.empty, nil
}

// replicate makes p a replica of the primary at addr holding its data.
func (p *fakePG) replicate(addr, slot string) error {
	up := p.byAddr(addr)
	switch {
	case up == nil:
		return fmt.Errorf("no database at %s", addr)
	case p.w.partitioned || p.w.dead[up.id] || !up.running || !up.primary:
		return fmt.Errorf("cannot connect to the primary at %s", addr)
	case !up.slots[slot]:
		return fmt.Errorf("replication slot %q does not exist on the primary", slot)
	}
	p.writes = append([]int(nil), up.writes...)
	p.primary, p.upstream, p.empty, p.timeline = false, up.id, false, up.timeline
	return nil
}

func (p *fakePG) BaseBackup(ctx context.Context, primary postgres.Primary, slot string, overwrite bool) error {
	if err := p.enter(ctx, "pg.basebackup"); err != nil {
		return err
	}
	defer p.leave()
	if p.running {
		return errors.New("a base backup requires Postgres to be stopped")
	}
	if !p.empty && !overwrite {
		return postgres.ErrDataDirNotEmpty
	}
	if err := p.replicate(fmt.Sprintf("%s:%d", primary.Host, primary.Port), slot); err != nil {
		return err
	}
	p.control = "in archive recovery"
	p.w.recordLocked(p.id, "pg.basebackup")
	return nil
}

func (p *fakePG) Follow(ctx context.Context, primary postgres.Primary, _ string) error {
	if err := p.enter(ctx, "pg.follow"); err != nil {
		return err
	}
	defer p.leave()
	if p.running {
		return errors.New("reconfiguring as a replica requires Postgres to be stopped")
	}
	up := p.byAddr(fmt.Sprintf("%s:%d", primary.Host, primary.Port))
	if up == nil {
		return errors.New("unknown primary")
	}
	p.primary, p.upstream, p.running = false, up.id, true
	p.w.recordLocked(p.id, "pg.follow")
	return nil
}

func (p *fakePG) Rejoin(ctx context.Context, primary postgres.Primary, slot string) (postgres.RejoinMethod, error) {
	if err := p.enter(ctx, "pg.rejoin"); err != nil {
		return "", err
	}
	defer p.leave()
	if p.running {
		p.running = false
		p.w.recordLocked(p.id, "pg.stop")
	}
	if err := p.replicate(fmt.Sprintf("%s:%d", primary.Host, primary.Port), slot); err != nil {
		return "", err
	}
	p.running = true
	method := postgres.RejoinRewind
	if p.rewindFails {
		method = postgres.RejoinBaseBackup
	}
	p.w.recordLocked(p.id, "pg.rejoin")
	return method, nil
}

func (p *fakePG) EnsureSlot(ctx context.Context, slot string) error {
	if err := p.enter(ctx, "pg.slot"); err != nil {
		return err
	}
	defer p.leave()
	if !p.running || !p.primary {
		return errors.New("cannot create a slot on a database that is not a running primary")
	}
	if !p.slots[slot] {
		p.slots[slot] = true
		p.w.recordLocked(p.id, "pg.slot:"+slot)
	}
	return nil
}

// LogSequences records "pg.sequences" on a running primary (D38).
func (p *fakePG) LogSequences(ctx context.Context) (int, int, error) {
	if err := p.enter(ctx, "pg.sequences"); err != nil {
		return 0, 0, err
	}
	defer p.leave()
	if !p.running || !p.primary {
		return 0, 0, errors.New("cannot execute setval() in a read-only transaction")
	}
	p.w.recordLocked(p.id, "pg.sequences")
	return 22, 24, nil
}

func (p *fakePG) SetSynchronous(ctx context.Context, standby string) error {
	if err := p.enter(ctx, "pg.sync"); err != nil {
		return err
	}
	defer p.leave()
	if !p.running || !p.primary {
		return errors.New("the database is not a running primary")
	}
	v := ""
	if standby != "" {
		v = `"` + standby + `"`
	}
	if v != p.syncNames {
		p.syncNames = v
		p.w.recordLocked(p.id, "pg.synchronous:"+standby)
	}
	return nil
}

func (p *fakePG) CheckPrereqs(ctx context.Context, _ postgres.CheckOptions) (postgres.Prereqs, error) {
	if err := p.enter(ctx, "pg.checkprereqs"); err != nil {
		return postgres.Prereqs{}, err
	}
	defer p.leave()
	return p.prereqs, nil
}

func (p *fakePG) ApplyPrereqs(ctx context.Context, pre postgres.Prereqs) (bool, error) {
	if err := p.enter(ctx, "pg.applyprereqs"); err != nil {
		return false, err
	}
	defer p.leave()
	restart := pre.NeedsRestart()
	for i := range p.prereqs.Checks {
		if p.prereqs.Checks[i].Fix != postgres.FixNone {
			p.prereqs.Checks[i].OK = true
		}
	}
	p.w.recordLocked(p.id, "pg.applyprereqs")
	return restart, nil
}

func (p *fakePG) EnsureReplicationRole(ctx context.Context) error {
	if err := p.enter(ctx, "pg.role"); err != nil {
		return err
	}
	defer p.leave()
	p.w.recordLocked(p.id, "pg.role")
	return nil
}

// snapshot returns the database's state for assertions.
func (p *fakePG) snapshot() (running, primary bool, writes []int) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	if !p.primary {
		p.catchUp()
	}
	return p.running, p.primary, append([]int(nil), p.writes...)
}

func (p *fakePG) set(f func(p *fakePG)) {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	f(p)
	p.w.checkLocked(p.id + ":test setup")
}

// --- fake sync and credentials ------------------------------------------------------

type fakeSyncer struct {
	n *node

	// Guarded by w.mu.
	status filesync.Status
	// failWith are errors the next cycles return, one each, in order,
	// recorded as "sync.failed".
	failWith []error

	// hold, when set, makes a cycle wait for it to close, or for its
	// context, before it does anything; entered is told when it waits.
	hold    atomic.Pointer[chan struct{}]
	entered chan struct{}
}

func (s *fakeSyncer) Cycle(ctx context.Context) error {
	w := s.n.w
	if h := s.hold.Load(); h != nil {
		if s.entered != nil {
			s.entered <- struct{}{}
		}
		select {
		case <-*h:
		case <-ctx.Done():
			w.record(s.n.id, "sync.cancelled")
			return ctx.Err()
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(s.failWith) > 0 {
		err := s.failWith[0]
		s.failWith = s.failWith[1:]
		s.status.LastError, s.status.LastErrorAt = err.Error(), w.clock.now()
		w.recordLocked(s.n.id, "sync.failed")
		return err
	}
	if err := w.faultLocked(s.n.id, "sync"); err != nil {
		s.status.LastError, s.status.LastErrorAt = err.Error(), w.clock.now()
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var peer string
	for _, id := range w.order {
		if id != s.n.id {
			peer = id
		}
	}
	if w.partitioned || w.dead[peer] {
		err := errors.New("ssh: connect to the peer: connection refused")
		s.status.LastError, s.status.LastErrorAt = err.Error(), w.clock.now()
		return err
	}
	cp := map[string]string{}
	for k, v := range w.files[s.n.id] {
		cp[k] = v
	}
	w.files[peer] = cp
	now := w.clock.now()
	s.status.LastConfigSuccess, s.status.LastMediaSuccess, s.status.LastError = now, now, ""
	w.recordLocked(s.n.id, "sync")
	return nil
}

func (s *fakeSyncer) Status() filesync.Status {
	s.n.w.mu.Lock()
	defer s.n.w.mu.Unlock()
	st := s.status
	if st.Since.IsZero() {
		// A syncer just made, unless the test says when it was made.
		st.Since = s.n.w.clock.now()
	}
	return st
}

type fakeCreds struct {
	n *node
}

func (c *fakeCreds) EnsureKeyPair() (string, error) {
	if err := c.n.w.fault(c.n.id, "creds.keypair"); err != nil {
		return "", err
	}
	return "ssh-ed25519 AAAAkey" + c.n.id + " synha-sync", nil
}

func (c *fakeCreds) HostKey() (string, error) {
	return "ssh-ed25519 AAAAhost" + c.n.id, nil
}

func (c *fakeCreds) InstallPeer(_ context.Context, p PeerInfo) error {
	if err := c.n.w.fault(c.n.id, "creds.install"); err != nil {
		return err
	}
	c.n.w.record(c.n.id, "creds.install:"+p.NodeID)
	return nil
}

func (c *fakeCreds) EnsureSentinel() error { return nil }

// --- assertions ---------------------------------------------------------------------

// assertOrder checks that want occurs in events in this relative order.
func assertOrder(t *testing.T, events []string, want ...string) {
	t.Helper()
	i := 0
	for _, e := range events {
		if i < len(want) && e == want[i] {
			i++
		}
	}
	if i < len(want) {
		t.Fatalf("events out of order or missing: want subsequence\n  %s\ngot\n  %s",
			strings.Join(want, "\n  "), strings.Join(events, "\n  "))
	}
}

func assertNoEvent(t *testing.T, events []string, unwanted ...string) {
	t.Helper()
	for _, e := range events {
		for _, u := range unwanted {
			if e == u {
				t.Fatalf("unexpected event %q in\n  %s", u, strings.Join(events, "\n  "))
			}
		}
	}
}

func hasEvent(events []string, want string) bool {
	for _, e := range events {
		if e == want {
			return true
		}
	}
	return false
}

// writeFile is a test helper for files the agent reads.
func writeFile(t *testing.T, path, data string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
}

// The takeover's retry of the old leader's state waits in real time; the
// tests that make it fail need not wait a minute.
func init() {
	oldLeaderStateWait = 60 * time.Millisecond
	oldLeaderStateRetry = 10 * time.Millisecond
}
