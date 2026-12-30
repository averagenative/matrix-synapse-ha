// Package agent is the long-running synha process on one node.
//
// The agent owns the node: it is the only thing that starts Synapse, changes
// the node's role, or reconfigures its Postgres. A reconcile loop converges
// the node to what its role requires (D13), operator commands arrive over a
// local control socket (D15, D16), and the peer agent reaches it over the
// inter-agent API. One semaphore serialises reconcile ticks and operations,
// so two things never change the node at once and an operation in progress
// suspends reconciliation.
package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/fencing"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/traffic"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// DefaultTickInterval is how often the reconcile loop runs when nothing
// changes.
const DefaultTickInterval = 2 * time.Second

// DefaultDeclareDownWindow is how long promote keeps trying to reach a
// silent peer before accepting that it is down, and declareDownEvery how
// often it tries. One failed contact is not evidence: the peer may be busy
// or the link may have dropped a connection, and the operator's
// confirmation would then promote this node beside a healthy leader.
const (
	DefaultDeclareDownWindow = 15 * time.Second
	declareDownEvery         = 2 * time.Second
)

// Deps are everything an Agent works through. New builds the real ones from
// the configuration; tests inject fakes with NewWithDeps.
type Deps struct {
	Config config.Config
	Logger *slog.Logger
	// Now is the clock; nil means time.Now.
	Now func() time.Time
	// BootClock reads the machine's boot ID and its boot clock, which every
	// process of one boot shares (auto mode keeps a claim's wait across agent
	// restarts with it); nil reads them from /proc.
	BootClock func() (bootID string, uptime time.Duration, err error)
	// TickInterval is the reconcile period; zero means DefaultTickInterval.
	TickInterval time.Duration
	// DeclareDownWindow is how long promote keeps trying to reach a peer
	// that does not answer before it accepts the operator's word that the
	// peer is down. Zero means DefaultDeclareDownWindow; negative means no
	// retry.
	DeclareDownWindow time.Duration

	Leadership Leadership
	Engine     engine.Engine
	Gate       Gate
	Postgres   Postgres
	// NewPostgres rebuilds the Postgres controller once the replication
	// password is known (init generates it, join receives it). Nil keeps
	// Postgres as it is.
	NewPostgres func(replicationPassword string) Postgres
	Traffic     traffic.Backend
	// NewPeer returns a client for the peer API at address.
	NewPeer func(address, token string) PeerClient
	// NewSyncer builds the file syncer once the peer is known.
	NewSyncer   func(PeerInfo) (Syncer, error)
	Credentials Credentials
	// ReceiveDir is where the agent keeps the marker that lets the other
	// node push files to this one (D40): the directory the sidecar sees as
	// /etc/synha-sshd. Empty: no marker is kept (the witness, and tests that
	// do not look at it).
	ReceiveDir string
	// RescueDir is where pushes keep what they delete during a rescue
	// window (D42): .synha-rescue under the sync root. Empty: no rescue
	// (the witness, and tests that do not look at it).
	RescueDir string
	// LingerWarning is shown in status when the engine is rootless Podman
	// without lingering.
	LingerWarning string

	// Patroni and Etcd are the local Patroni and the coordination store, in
	// auto and witness modes only (a witness has no Patroni). When they are
	// nil, LoadAuto builds them from the cluster material, at start and again
	// on later ticks until it succeeds.
	Patroni  PatroniClient
	Etcd     EtcdClient
	LoadAuto func() (PatroniClient, EtcdClient, error)
}

// Agent runs one node.
type Agent struct {
	cfg  config.Config
	log  *slog.Logger
	now  func() time.Time
	boot func() (string, time.Duration, error)
	tick time.Duration
	// downWindow: see Deps.DeclareDownWindow.
	downWindow time.Duration

	lead        Leadership
	eng         engine.Engine
	gate        Gate
	traffic     traffic.Backend
	creds       Credentials
	newPG       func(string) Postgres
	newPeer     func(address, token string) PeerClient
	newSyncer   func(PeerInfo) (Syncer, error)
	registry    *PeerRegistry
	synapseRef  engine.Ref
	postgresRef engine.Ref
	warn        *warnings
	// recvDir and recv: the receive marker (D40, receive.go).
	recvDir string
	recv    receiveState
	// rescueDir and rescue: the rescue window (D42, rescue.go).
	rescueDir string
	rescue    rescueState
	// guardWait, when set (tests), is how long the lease guard waits for
	// the engine in one look; guardWaitFor otherwise. fenceWait, when set
	// (tests), bounds one check of the watchdog; fenceBudget otherwise.
	guardWait, fenceWait time.Duration
	// am is automatic mode's state; nil in manual mode.
	am *autoMode

	// sem serialises reconcile ticks and operations.
	sem chan struct{}
	// opsWaiting counts operations waiting for sem; the reconcile loop
	// yields to them.
	opsWaiting atomic.Int32
	// placeMu is held while a move of etcd's leadership is sent (D43);
	// operations wait for it once they hold the node.
	placeMu sync.Mutex

	peerSrv atomic.Pointer[api.Server]

	// housekeepSoon asks the etcd housekeeping loop for a round at its next
	// tick (within housekeepingUnsealed) instead of at its interval: set when
	// this node claims the leader record, so that a spent restore
	// designation is removed seconds after the designated node leads.
	housekeepSoon atomic.Bool
	// nodeRec is what the housekeeping loop last put in the node record
	// that the auto loop cannot know (its start, the hook state), for a
	// publish outside the loop (publishNodeRecord).
	nodeRec struct {
		sync.Mutex
		started time.Time
		hook    string
	}

	// cycleMu is held while a sync cycle runs.
	cycleMu sync.Mutex

	mu sync.Mutex // guards everything below; never held across I/O
	pg Postgres
	// token is the cluster token; empty before init or join.
	token string
	// peerInfo is the registered peer; nil before a standby joins.
	peerInfo    *PeerInfo
	peerLoadErr error
	peer        PeerClient
	syncer      Syncer
	syncErr     error
	syncPaused  bool
	syncCancel  context.CancelFunc
	fence       fenceState
	// confirmedEpoch is the epoch at which this process has confirmed its
	// leadership (start check passed, or the operator made it leader). A
	// leader confirmed in the current epoch applies the running check even
	// while Synapse is down, so that a Synapse or Postgres restart does not
	// fall back to waiting for confirmation.
	confirmedEpoch uint64
	lastState      leadership.State
	contact        contactRecord
	pgSnap         pgSnapshot
	announced      bool
	op             string
	forceStart     bool
	// pgHold is why a standby's stopped Postgres is not being started.
	pgHold string
	// pushSince is when this node, as leader, was first seen to owe the
	// peer pushes (syncWarnings); zero while it does not.
	pushSince time.Time
	// lastSyncTarget is the target the current syncer was built for.
	lastSyncTarget string

	// disk is the Postgres data volume (D37); it has its own lock.
	disk diskWatch
}

// fenceState is the cached result of looking for a higher epoch.
type fenceState struct {
	obs      observation
	valid    bool
	decision fencing.Decision
	at       time.Time
	forced   bool
	// passed is whether the last check allowed serving.
	passed bool
	// checked says which check produced decision: "start", "running" or
	// "none" (no peer has ever joined).
	checked string
}

// observation is what the peer and the leader record said.
type observation struct {
	at        time.Time
	peerKnown bool
	peer      fencing.Peer
	peerState api.NodeState
	// peerErr is why the peer could not be asked, when it could not.
	peerErr error
	// peerAnswered is true when the peer sent an HTTP response, even an
	// error: it is up.
	peerAnswered bool
	record       fencing.Record
	recordErr    error
}

// contactRecord is the last successful exchange with the peer.
type contactRecord struct {
	at    time.Time
	state api.NodeState
	// lagBytes is how far this node's replay position was behind the
	// peer's WAL position at that time, or -1 when unknown.
	lagBytes int64
}

// pgSnapshot is the most recent Postgres status.
type pgSnapshot struct {
	at     time.Time
	status postgres.Status
	err    error
}

// New builds an Agent with the real engine, Postgres, gate, traffic backend
// and peer client from cfg.
func New(ctx context.Context, cfg config.Config, log *slog.Logger) (*Agent, error) {
	if log == nil {
		log = slog.Default()
	}
	if cfg.Mode == config.ModeWitness {
		// No engine, Synapse, Postgres or traffic backend on a witness.
		return newWitness(cfg, log)
	}
	eng, err := engine.Discover(ctx, cfg.Runtime.Engine, cfg.Runtime.Socket)
	if err != nil {
		return nil, err
	}
	// The agent and the gate see the engine through a watch that reports
	// one that does not answer (D39). Postgres keeps the engine itself: its
	// sessions stream, and its queries are not lifecycle calls.
	weng := newEngineWatch(nil).wrap(eng)
	gate := synapse.NewGate(weng, synapse.HTTPHealth{URL: cfg.Synapse.HealthURL}, synapse.Options{
		Ref:            ref(cfg.Synapse.ContainerRef),
		StopTimeout:    cfg.Synapse.StopTimeout,
		HealthInterval: cfg.Synapse.HealthInterval,
		HealthFailures: cfg.Synapse.HealthFailures,
		StartupGrace:   cfg.Synapse.StartupGrace,
		// D54: starts that keep failing are spaced out, 5 s doubling to 60 s.
		StartBackoff: synapse.StartBackoff,
		Logger:       log,
	})
	newPG := func(pw string) Postgres {
		return postgres.New(eng, postgres.Options{
			Ref:                 ref(cfg.Postgres.ContainerRef),
			DataDir:             cfg.Postgres.DataDir,
			Database:            cfg.Postgres.Database,
			Superuser:           cfg.Postgres.Superuser,
			ReplicationUser:     cfg.Postgres.ReplicationUser,
			ReplicationPassword: pw,
			Logger:              log,
		})
	}
	pw, err := readSecret(cfg.Postgres.ReplicationPasswordFile)
	if err != nil {
		return nil, err
	}
	backend, err := traffic.New(cfg.Traffic.Backend, traffic.Deps{Healthy: routableFunc(gate)})
	if err != nil {
		return nil, err
	}
	stateDir := cfg.StateDir
	creds := &FileCredentials{
		KeyFile:            cfg.Sync.KeyFile,
		HostKeyFile:        cfg.Sync.HostKeyFile,
		AuthorizedKeysFile: orDefault(cfg.Sync.AuthorizedKeysFile, stateDir+"/sync_authorized_keys"),
		KnownHostsFile:     knownHostsFile(cfg),
		Root:               cfg.Sync.Root,
	}
	var loadAuto func() (PatroniClient, EtcdClient, error)
	if cfg.Mode == config.ModeAuto {
		loadAuto = autoLoader(cfg)
	}
	return NewWithDeps(Deps{
		Config:      cfg,
		Logger:      log,
		LoadAuto:    loadAuto,
		Leadership:  leadership.NewManual(leadership.NewStore(stateDir), cfg.NodeID),
		Engine:      weng,
		Gate:        gate,
		Postgres:    newPG(pw),
		NewPostgres: newPG,
		Traffic:     backend,
		NewPeer: func(address, token string) PeerClient {
			return NewAPIPeer(address, token, cfg.Peer.Timeout, cfg.Peer.OperationTimeout)
		},
		NewSyncer: func(p PeerInfo) (Syncer, error) {
			target := orDefault(cfg.Sync.Target, p.SyncTarget)
			if target == "" {
				return nil, errors.New("the peer has no sync target; set sync.advertise_address on the peer and join again, or set sync.target here")
			}
			return filesync.New(filesync.Options{
				Root:           cfg.Sync.Root,
				ConfigPaths:    cfg.Sync.ConfigPaths,
				MediaPath:      cfg.Sync.MediaPath,
				Target:         target,
				KeyFile:        cfg.Sync.KeyFile,
				KnownHostsFile: knownHostsFile(cfg),
				MaxDelete:      cfg.Sync.MaxDelete,
				Logger:         log.With("component", "filesync"),
			})
		},
		Credentials:   creds,
		ReceiveDir:    receiveDir(cfg, creds.AuthorizedKeysFile),
		RescueDir:     rescueDir(cfg),
		LingerWarning: engine.LingerWarning(eng.Info()),
	})
}

// receiveDir is where the receive marker is kept (D40): beside the
// authorized_keys file the agent writes for the sidecar, which mounts that
// directory at /etc/synha-sshd. The witness takes no pushes.
func receiveDir(cfg config.Config, authorizedKeysFile string) string {
	if cfg.Mode == config.ModeWitness {
		return ""
	}
	return filepath.Dir(authorizedKeysFile)
}

// rescueDir is where pushes keep what they delete during a rescue window
// (D42). The witness takes no pushes.
func rescueDir(cfg config.Config) string {
	if cfg.Mode == config.ModeWitness {
		return ""
	}
	return filepath.Join(cfg.Sync.Root, filesync.RescueDirName)
}

func knownHostsFile(cfg config.Config) string {
	return orDefault(cfg.Sync.KnownHostsFile, cfg.StateDir+"/sync_known_hosts")
}

func ref(r config.ContainerRef) engine.Ref { return engine.Ref{Name: r.Container, Label: r.Label} }

func orDefault(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

// NewWithDeps builds an Agent from injected dependencies.
func NewWithDeps(d Deps) (*Agent, error) {
	var am *autoMode
	if isAutoMode(d.Config.Mode) {
		// Replaces the manual leadership with a read-only view of auto
		// mode's, and fills in what a witness does not have.
		d, am = prepareAuto(d)
	}
	switch {
	case d.Leadership == nil:
		return nil, errors.New("agent: Leadership is required")
	case d.Engine == nil:
		return nil, errors.New("agent: Engine is required")
	case d.Gate == nil:
		return nil, errors.New("agent: Gate is required")
	case d.Postgres == nil:
		return nil, errors.New("agent: Postgres is required")
	case d.Traffic == nil:
		return nil, errors.New("agent: Traffic is required")
	case d.NewPeer == nil:
		return nil, errors.New("agent: NewPeer is required")
	case d.Credentials == nil:
		return nil, errors.New("agent: Credentials is required")
	}
	log := d.Logger
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	now := d.Now
	if now == nil {
		now = time.Now
	}
	boot := d.BootClock
	if boot == nil {
		boot = procBootClock
	}
	tick := d.TickInterval
	if tick <= 0 {
		tick = DefaultTickInterval
	}
	downWindow := d.DeclareDownWindow
	if downWindow == 0 {
		downWindow = DefaultDeclareDownWindow
	}
	a := &Agent{
		cfg:         d.Config,
		log:         log.With("node", d.Config.NodeID),
		now:         now,
		boot:        boot,
		tick:        tick,
		downWindow:  downWindow,
		lead:        d.Leadership,
		eng:         d.Engine,
		gate:        d.Gate,
		traffic:     d.Traffic,
		creds:       d.Credentials,
		newPG:       d.NewPostgres,
		newPeer:     d.NewPeer,
		newSyncer:   d.NewSyncer,
		registry:    NewPeerRegistry(d.Config.StateDir),
		synapseRef:  ref(d.Config.Synapse.ContainerRef),
		postgresRef: ref(d.Config.Postgres.ContainerRef),
		warn:        newWarnings(now),
		recvDir:     d.ReceiveDir,
		rescueDir:   d.RescueDir,
		rescue:      rescueState{kick: make(chan struct{}, 1)},
		sem:         make(chan struct{}, 1),
		pg:          d.Postgres,
		am:          am,
	}
	// D42: the rescue window's record, read now rather than by a tick.
	a.rescueLoad()
	// D39: a container engine that does not answer is shown in status.
	if d.Engine != nil {
		we, ok := d.Engine.(*watchedEngine)
		if !ok {
			we = newEngineWatch(now).wrap(d.Engine)
		}
		a.eng = we
		we.w.setReport(func(msg string) { a.warn.set(wEngine, msg) })
	}
	if ms, ok := d.Traffic.(interface{ SetMayServe(func() bool) }); ok && am != nil && !am.witness {
		// D39: /leader answers 200 only while the serving lease lets
		// Synapse run, whatever the tick and the guard are waiting for.
		ms.SetMayServe(func() bool { return a.serveState().MayRun(a.queryClock()) })
	}
	a.warn.set(wLinger, d.LingerWarning)
	if (am == nil || !am.witness) && config.IsWildcardHost(d.Config.Listen.Peer) && d.Config.Listen.Advertise == "" {
		a.warn.set(wAdvertise, fmt.Sprintf("listen.peer %s binds every interface and listen.advertise is not set, "+
			"so the peer reaches this node at whatever address its connections appear to come from, which is wrong "+
			"behind container port publishing; set listen.advertise to this node's private address and port", d.Config.Listen.Peer))
	}

	tok, err := readSecret(d.Config.ClusterTokenFile)
	if err != nil {
		a.log.Error("cluster token unusable; the peer API rejects every request until it is fixed", "error", err)
		a.warn.set(wPeer, "cluster token unusable: "+err.Error())
	}
	info, err := a.registry.Load()
	if err != nil {
		a.log.Error("peer registry unusable", "error", err)
	}
	a.mu.Lock()
	a.peerLoadErr = err
	a.mu.Unlock()
	a.setCluster(tok, info)
	if am != nil && !am.witness && d.Config.Synapse.LeaseDir != "" {
		am.leaseW = newLeaseWriter(d.Config.Synapse.LeaseDir, func(msg string) { a.warn.set(wLeaseFile, msg) })
	}
	if am != nil {
		a.autoStart()
	} else if a.lead.Current().Role != leadership.RoleUninitialized {
		// D33: no start token outlives the process that wrote it.
		a.dropStartToken("the agent starts")
	}
	return a, nil
}

// setCluster installs the token and the peer and rebuilds what depends on
// them: the peer API handler, the peer client and the syncer.
func (a *Agent) setCluster(token string, info *PeerInfo) {
	var srv *api.Server
	if a.am != nil {
		// Auto and witness modes serve none of manual mode's peer
		// operations.
		srv = a.autoPeerHandler(token)
	} else {
		srv = api.NewPeerHandler(token, a)
		srv.Handle("POST /v1/join", http.HandlerFunc(a.serveJoin))
		srv.Handle("POST /v1/switchover/promote", http.HandlerFunc(a.serveSwitchoverPromote))
	}
	a.peerSrv.Store(srv)

	a.mu.Lock()
	defer a.mu.Unlock()
	a.token = token
	if info == nil {
		a.peerInfo, a.peer = nil, nil
		return
	}
	cp := *info
	a.peerInfo = &cp
	a.peerLoadErr = nil
	a.peer = a.newPeer(info.APIAddress, token)
	a.fence.valid = false
	if a.newSyncer != nil {
		s, err := a.newSyncer(cp)
		a.syncer, a.syncErr = s, err
		a.lastSyncTarget = cp.SyncTarget
	}
}

// postgres returns the current Postgres controller.
func (a *Agent) postgres() Postgres {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pg
}

// setReplicationPassword rebuilds the Postgres controller with pw.
func (a *Agent) setReplicationPassword(pw string) Postgres {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.newPG != nil {
		closePostgres(a.pg) // release its persistent psql session
		a.pg = a.newPG(pw)
	}
	return a.pg
}

// closePostgres ends a controller's persistent database sessions, when it
// keeps any.
func closePostgres(pg Postgres) {
	if c, ok := pg.(interface{ Close() }); ok {
		c.Close()
	}
}

// peerClient returns the peer client and registration, or nils.
func (a *Agent) peerClient() (PeerClient, *PeerInfo) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.peerInfo == nil {
		return nil, nil
	}
	cp := *a.peerInfo
	return a.peer, &cp
}

// PeerHandler serves the authenticated inter-agent API.
func (a *Agent) PeerHandler() http.Handler {
	// peerHandler also offers enrolment over TLS on a data node in
	// automatic mode (api.TLSSplitter, see enroll.go).
	return peerHandler{a}
}

// acquire takes the node for a reconcile tick or an operation, waiting at
// most until ctx ends.
func (a *Agent) acquire(ctx context.Context, op string) error {
	if op != "" {
		a.opsWaiting.Add(1)
		defer a.opsWaiting.Add(-1)
	}
	select {
	case a.sem <- struct{}{}:
	case <-ctx.Done():
		a.mu.Lock()
		cur := a.op
		a.mu.Unlock()
		if cur != "" {
			return &api.Error{Status: http.StatusServiceUnavailable,
				Message: fmt.Sprintf("the node is busy with %s; try again when it has finished", cur)}
		}
		return ctx.Err()
	}
	if op != "" {
		a.mu.Lock()
		a.op = op
		a.mu.Unlock()
		// No move of etcd's leadership starts now (placeGate sees the
		// operation); one in flight ends within placeMoveTimeout.
		a.waitPlacement()
	}
	return nil
}

func (a *Agent) release() {
	a.mu.Lock()
	a.op = ""
	a.mu.Unlock()
	<-a.sem
}

// Run serves the peer API, the control socket and the traffic endpoint, and
// runs the reconcile and sync loops, until ctx is cancelled. Stopping the
// agent leaves every container as it is: a healthy leader keeps serving.
func (a *Agent) Run(ctx context.Context) error {
	if a.am != nil {
		// Auto and witness modes run their own loop (D11, D17), and next to
		// it the etcd housekeeping (etcd_record.go).
		hctx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); a.etcdHousekeeping(hctx) }()
		defer func() { stop(); <-done }()
		return a.runAuto(ctx)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	a.log.Info("agent starting", "version", version.Version, "role", a.lead.Current().Role,
		"epoch", a.lead.Current().Epoch, "engine", a.eng.Info().Kind)

	var wg sync.WaitGroup
	errc := make(chan error, 3)
	serve := func(name string, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil && ctx.Err() == nil {
				errc <- fmt.Errorf("%s: %w", name, err)
			}
		}()
	}
	serve("peer API", func() error { return api.Serve(ctx, a.cfg.Listen.Peer, a.PeerHandler()) })
	serve("control socket", func() error { return api.ServeUnix(ctx, a.cfg.Listen.Control, a.ControlHandler()) })
	if s, ok := a.traffic.(interface {
		Serve(context.Context, string) error
	}); ok && a.cfg.Traffic.Backend == config.TrafficProxy {
		serve("traffic endpoint", func() error { return s.Serve(ctx, a.cfg.Traffic.Proxy.Listen) })
	}

	wg.Add(4)
	go func() { defer wg.Done(); a.reconcileLoop(ctx) }()
	go func() { defer wg.Done(); a.syncLoop(ctx) }()
	go func() { defer wg.Done(); a.diskLoop(ctx) }()
	go func() { defer wg.Done(); a.rescueLoop(ctx) }()

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
		a.log.Error("agent stopping", "error", err)
	}
	cancel()
	wg.Wait()
	closePostgres(a.postgres())
	a.log.Info("agent stopped; containers left as they are")
	return err
}

func (a *Agent) reconcileLoop(ctx context.Context) {
	states, stop := a.lead.Watch()
	defer stop()
	t := time.NewTicker(a.tick)
	defer t.Stop()
	for {
		// An operation that is waiting for the node goes first. A tick can
		// take seconds when the peer does not answer, and ticks that kept
		// winning the semaphore would hold up a promote or a takeover.
		if a.opsWaiting.Load() == 0 {
			if err := a.ReconcileOnce(ctx); err != nil && ctx.Err() == nil {
				a.log.Warn("reconcile", "error", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-states:
		}
	}
}

// --- sync --------------------------------------------------------------------

func (a *Agent) syncLoop(ctx context.Context) {
	interval := a.cfg.Sync.Interval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		a.SyncOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// SyncOnce runs one sync cycle if the node may push now: it is leader, the
// fence has passed, no operation has paused sync, a peer is known, and the
// peer last reported itself a standby (so an old leader's files are not
// overwritten before it rejoins).
func (a *Agent) SyncOnce(ctx context.Context) {
	a.cycleMu.Lock()
	defer a.cycleMu.Unlock()

	a.mu.Lock()
	s, why := a.syncer, a.mayPushLocked()
	if why != "" || s == nil {
		a.mu.Unlock()
		return
	}
	cctx, cancel := context.WithCancel(ctx)
	a.syncCancel = cancel
	a.mu.Unlock()

	err := s.Cycle(cctx)

	a.mu.Lock()
	a.syncCancel = nil
	a.mu.Unlock()
	cancel()
	switch {
	case err == nil:
		a.log.Debug("sync cycle complete")
	case errors.Is(err, context.Canceled):
		a.log.Info("sync cycle stopped")
	default:
		a.log.Warn("sync cycle failed", "error", err)
	}
}

// mayPushLocked returns "" when sync may push, else why not.
func (a *Agent) mayPushLocked() string {
	if a.am != nil {
		return a.autoMayPushLocked()
	}
	st := a.lead.Current()
	switch {
	case st.Role != leadership.RoleLeader:
		return "node is not leader"
	case !a.fence.passed:
		return "fencing has not confirmed leadership"
	case a.syncPaused:
		return "paused by an operation"
	case a.peerInfo == nil:
		return "no standby has joined"
	case a.syncer == nil:
		if a.syncErr != nil {
			return "not configured: " + a.syncErr.Error()
		}
		return "not configured"
	case a.contact.state.Role != string(leadership.RoleStandby):
		return "the peer has not reported itself a standby"
	}
	return ""
}

// pauseSync stops the sync loop from starting cycles, cancels one in
// progress, and waits for it to end.
func (a *Agent) pauseSync() {
	a.mu.Lock()
	a.syncPaused = true
	if a.syncCancel != nil {
		a.syncCancel()
	}
	a.mu.Unlock()
	a.cycleMu.Lock()
	//nolint:staticcheck // an empty critical section waits for the running cycle
	a.cycleMu.Unlock()
}

func (a *Agent) resumeSync() {
	a.mu.Lock()
	a.syncPaused = false
	a.mu.Unlock()
}

// cancelSync cancels a cycle in progress without pausing future ones.
func (a *Agent) cancelSync() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.syncCancel != nil {
		a.syncCancel()
	}
}

// --- helpers -----------------------------------------------------------------

// advertiseAPI is where the peer reaches this node's API: listen.advertise,
// else listen.peer. A wildcard host (listen.peer 0.0.0.0:7480 without
// listen.advertise) is sent as is, and the leader fills in the address the
// request came from.
func (a *Agent) advertiseAPI() string {
	return orDefault(a.cfg.Listen.Advertise, a.cfg.Listen.Peer)
}

// advertiseSync is where the peer reaches this node's sync sidecar.
func (a *Agent) advertiseSync() string {
	if a.cfg.Sync.AdvertiseAddress != "" {
		return a.cfg.Sync.AdvertiseAddress
	}
	host, _, err := net.SplitHostPort(a.advertiseAPI())
	if err != nil {
		return ""
	}
	return net.JoinHostPort(host, "2222")
}

// primaryAt parses a Postgres host:port.
func primaryAt(addr string) (postgres.Primary, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return postgres.Primary{}, fmt.Errorf("postgres address %q is not host:port", addr)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return postgres.Primary{}, fmt.Errorf("postgres address %q has an invalid port", addr)
	}
	return postgres.Primary{Host: host, Port: n}, nil
}

// withdraw stops presenting this node as leader. It is idempotent.
func (a *Agent) withdraw(ctx context.Context) {
	if err := a.traffic.Withdraw(ctx); err != nil {
		a.log.Warn("withdraw from traffic backend", "error", err)
		a.warn.set(wTraffic, "could not withdraw from the traffic backend: "+err.Error())
		return
	}
	a.mu.Lock()
	was := a.announced
	a.announced = false
	a.mu.Unlock()
	if was {
		a.log.Info("withdrawn from traffic backend")
	}
}

func (a *Agent) announce(ctx context.Context, st leadership.State) {
	if err := a.traffic.Announce(ctx, traffic.Leader{NodeID: st.NodeID, Epoch: st.Epoch}); err != nil {
		a.log.Warn("announce to traffic backend", "error", err)
		a.warn.set(wTraffic, "could not announce to the traffic backend: "+err.Error())
		return
	}
	a.warn.clear(wTraffic)
	a.mu.Lock()
	was := a.announced
	a.announced = true
	a.mu.Unlock()
	if !was {
		a.log.Info("announced as leader", "epoch", st.Epoch)
	}
}

// routableFunc is what the traffic backend asks on every request whether the
// local Synapse may receive traffic: the gate's Routable, not its Healthy
// (D48). Tests build their backends with it too.
func routableFunc(g *synapse.Gate) func() bool {
	return func() bool { return g.Status().Routable }
}
