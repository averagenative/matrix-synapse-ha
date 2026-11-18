package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// leaderRecord is the value of the leader key (D14, D20).
type leaderRecord struct {
	Node  string `json:"node"`
	Epoch uint64 `json:"epoch"`
	// Released is set by the node the record names, by compare-and-swap,
	// once its Synapse is confirmed stopped and no earlier holder's lease can
	// still be running: no Synapse runs under this record or any before it,
	// and none will until a new claim. A released epoch is over; its node
	// serves again only under a new claim.
	Released bool `json:"released,omitempty"`
}

// leaderKey is the key of the leader record.
func leaderKey(cluster string) string { return "/synha/" + cluster + "/leader" }

// patroniLeaderKey is Patroni's leader lock (default namespace /service),
// whose value is the name of the member holding it.
func patroniLeaderKey(cluster string) string { return "/service/" + cluster + "/leader" }

var errBadRecord = errors.New("the leader record is not valid")

// readLeaderRecord reads the leader record. A value that is not a valid
// record is found, with its revision, and errBadRecord.
func readLeaderRecord(ctx context.Context, ec EtcdClient, key string) (leaderRecord, int64, bool, error) {
	v, rev, found, err := ec.Get(ctx, key)
	if err != nil {
		return leaderRecord{}, 0, false, err
	}
	if !found {
		return leaderRecord{}, 0, false, nil
	}
	rec, err := parseLeaderRecord(v)
	return rec, rev, true, err
}

// parseLeaderRecord decodes a record; a value that is not one is errBadRecord.
func parseLeaderRecord(v []byte) (leaderRecord, error) {
	var rec leaderRecord
	if err := json.Unmarshal(v, &rec); err != nil || rec.Node == "" || rec.Epoch == 0 {
		s := string(v)
		if len(s) > 80 {
			s = s[:80] + "..."
		}
		return leaderRecord{}, fmt.Errorf("%w: %q", errBadRecord, s)
	}
	return rec, nil
}

func describeRecord(rec leaderRecord, found bool) string {
	if !found || rec.Node == "" {
		return "no record"
	}
	if rec.Released {
		return fmt.Sprintf("%s at epoch %d, released", rec.Node, rec.Epoch)
	}
	return fmt.Sprintf("%s at epoch %d", rec.Node, rec.Epoch)
}

// autoStateDisk is auto-state.json.
type autoStateDisk struct {
	Version int    `json:"version"`
	NodeID  string `json:"node_id"`
	// Role is the role at the last change.
	Role string `json:"role,omitempty"`
	// Epoch is the last epoch this node confirmed as leader.
	Epoch uint64 `json:"epoch"`
	// Highest is the highest epoch this node has seen in the store or tried
	// to write. With Epoch it is the floor for the next claim, so that a
	// wiped store cannot make the epoch go backwards.
	Highest uint64 `json:"highest_epoch"`
	// PostgresRestartPending is set while the watchdog (D21) has killed the
	// Postgres container and not yet started it again: an engine kill
	// disables the container's restart policy, so the agent starts it, also
	// after an agent restart.
	PostgresRestartPending bool      `json:"postgres_restart_pending,omitempty"`
	UpdatedAt              time.Time `json:"updated_at"`
}

func loadAutoState(path, nodeID string) (autoStateDisk, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- path in the configured state directory
	if errors.Is(err, fs.ErrNotExist) {
		return autoStateDisk{}, nil
	}
	if err != nil {
		return autoStateDisk{}, fmt.Errorf("read %s: %w", path, err)
	}
	var s autoStateDisk
	if err := json.Unmarshal(data, &s); err != nil {
		return autoStateDisk{}, fmt.Errorf("%s is corrupt: %w", path, err)
	}
	switch {
	case s.Version > autoStateSchemaVersion:
		return autoStateDisk{}, fmt.Errorf("%s has schema version %d, newer than this build supports (%d)", path, s.Version, autoStateSchemaVersion)
	case s.NodeID != "" && s.NodeID != nodeID:
		return autoStateDisk{}, fmt.Errorf("%s belongs to node %q, not %q", path, s.NodeID, nodeID)
	}
	return s, nil
}

// autoMode is the agent's state in auto and witness modes.
type autoMode struct {
	witness bool
	load    func() (PatroniClient, EtcdClient, error)
	path    string
	// manualEpoch is the epoch of the manual-mode state file, if any: a
	// floor for the auto-mode epoch (a migrated cluster continues above it).
	manualEpoch uint64

	mu      sync.Mutex // never held across I/O; taken after Agent.mu, never before
	patroni PatroniClient
	etcd    EtcdClient
	loadErr error
	disk    autoStateDisk
	diskErr error
	role    string
	// why says why this node is not leader.
	why        string
	view       patroniView
	term       autoTerm
	cluster    patroni.Cluster
	clusterErr error
	clusterAt  time.Time
	handover   handoverState
	peerAt     time.Time

	// procStart is when this agent process started (monotonic): a claim or a
	// wait of an earlier process ended before procStart + lease + 2 s.
	procStart time.Time
	// store is the last read of the leader record and Patroni's lock.
	store storeView
	// lastYes is when the last explicit yes from Patroni was asked, and
	// writableYes when Postgres last answered that it accepts writes.
	lastYes, writableYes time.Time
	lease                serveLease
	// claims are the epochs this process wrote or adopted, with the time
	// before which Synapse must not start under them.
	claims map[uint64]time.Time
	// pendingClaim is a claim whose outcome is unknown.
	pendingClaim *pendingClaim
	// released is the last epoch this process marked released.
	released uint64
	fence    pgFenceState
	pcfg     patroniConfigState
	// kick wakes the guard goroutine.
	kick chan struct{}
	// startMu is held across an engine start of Synapse, and taken by the
	// guard before it stops Synapse at the end of a lease, so that a start
	// in flight has returned before the stop.
	startMu sync.Mutex
	// fenceMu serialises the watchdog's checks and kills.
	fenceMu sync.Mutex
}

type pendingClaim struct {
	epoch    uint64
	needWait bool
}

// autoTerm is one stretch of ticks in which Patroni reported this node the
// lock-holding running primary.
type autoTerm struct {
	active bool
	since  time.Time
	// confirmed is set once the store holds this node's epoch in this term.
	confirmed  bool
	epoch      uint64
	verifiedAt time.Time
	// why says why the epoch is not confirmed.
	why string
	// restartBase is the gate's restart count when Synapse was last healthy
	// (or the term began): restarts since then are failed restarts.
	restartBase int
}

type handoverState struct {
	lastAttempt  time.Time
	pendingUntil time.Time
}

// patroniView is one round of answers from the local Patroni.
type patroniView struct {
	at        time.Time
	asked     bool
	err       error
	status    patroni.NodeStatus
	holdsLock bool
	// leader is an explicit yes: this node holds the lock as the running
	// primary. no is an explicit no. Neither, with err set, is unknown: no
	// answer about the lock (D23).
	leader bool
	no     bool
	role   string
	why    string
}

// floorLocked is the lowest epoch this node may claim above.
func (am *autoMode) floorLocked() uint64 {
	return max(am.disk.Epoch, am.disk.Highest, am.manualEpoch)
}

// epochLocked is the epoch status shows: the confirmed one while serving,
// else the highest this node knows.
func (am *autoMode) epochLocked() uint64 {
	if am.term.confirmed {
		return am.term.epoch
	}
	return max(am.disk.Epoch, am.disk.Highest)
}

// autoLeadView is the Leadership the agent sees in auto and witness modes: it
// reports the auto loop's role and epoch, and refuses every manual-mode
// transition, so that no manual code path can change the node.
type autoLeadView struct {
	am     *autoMode
	nodeID string
}

var errAutoLeadership = errors.New("in auto mode Patroni decides leadership; the manual-mode leadership state is not changed")

func (v autoLeadView) Current() leadership.State {
	v.am.mu.Lock()
	defer v.am.mu.Unlock()
	return leadership.State{Version: leadership.StateSchemaVersion, NodeID: v.nodeID,
		Role: leadership.Role(v.am.role), Epoch: v.am.epochLocked(), UpdatedAt: v.am.disk.UpdatedAt}
}

func (v autoLeadView) Watch() (<-chan leadership.State, func()) {
	return make(chan leadership.State), func() {}
}

func (v autoLeadView) LoadError() error { return nil }
func (v autoLeadView) Init() (leadership.State, error) {
	return v.Current(), errAutoLeadership
}
func (v autoLeadView) Join(uint64) (leadership.State, error) { return v.Current(), errAutoLeadership }
func (v autoLeadView) Promote(uint64) (leadership.State, error) {
	return v.Current(), errAutoLeadership
}
func (v autoLeadView) BeginDemote() (leadership.State, error) {
	return v.Current(), errAutoLeadership
}
func (v autoLeadView) BecomeStandby(uint64) (leadership.State, error) {
	return v.Current(), errAutoLeadership
}
func (v autoLeadView) Observe(uint64) (leadership.State, bool, error) {
	return v.Current(), false, errAutoLeadership
}

// autoLoader builds the Patroni and etcd clients from the cluster material.
func autoLoader(cfg config.Config) func() (PatroniClient, EtcdClient, error) {
	witness := cfg.Mode == config.ModeWitness
	return func() (PatroniClient, EtcdClient, error) {
		rt, err := auto.LoadRuntime(cfg.Auto.Dir)
		if err != nil {
			return nil, nil, err
		}
		ec := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, etcdRequestTimeout)
		if witness {
			return nil, ec, nil
		}
		return &patroni.Client{BaseURL: cfg.PatroniURL(),
			Username: rt.Secrets.PatroniRESTUser, Password: rt.Secrets.PatroniRESTPassword}, ec, nil
	}
}

// prepareAuto sets up auto mode's state and replaces the manual leadership
// with a read-only view of it. On a witness it fills in what it does not have.
func prepareAuto(d Deps) (Deps, *autoMode) {
	cfg := d.Config
	am := &autoMode{
		witness: cfg.Mode == config.ModeWitness,
		load:    d.LoadAuto,
		path:    filepath.Join(cfg.StateDir, AutoStateFileName),
		patroni: d.Patroni,
		etcd:    d.Etcd,
		role:    autoRoleUnknown,
		why:     "Patroni has not been asked yet",
		claims:  map[uint64]time.Time{},
		kick:    make(chan struct{}, 1),
	}
	if am.witness {
		am.role, am.why = autoRoleWitness, ""
	}
	if d.Leadership != nil && d.Leadership.LoadError() == nil {
		am.manualEpoch = d.Leadership.Current().Epoch
	}
	am.disk, am.diskErr = loadAutoState(am.path, cfg.NodeID)
	d.Leadership = autoLeadView{am: am, nodeID: cfg.NodeID}
	if am.witness {
		d = witnessDeps(d)
	}
	return d, am
}

// autoStart runs at the end of NewWithDeps.
func (a *Agent) autoStart() {
	a.am.procStart = a.now()
	if err := a.am.diskErr; err != nil {
		a.log.Error("auto-mode state file unusable", "error", err)
		a.warn.set(wAutoState, "the auto-mode state file is unusable, so the epoch floor it held is not known: "+err.Error())
	}
	if _, _, err := a.autoClients(); err != nil {
		a.log.Error("cluster material not usable; retrying on every tick", "error", err)
	}
}

// autoClients returns the Patroni and etcd clients, loading the cluster
// material if they are not built yet.
func (a *Agent) autoClients() (PatroniClient, EtcdClient, error) {
	am := a.am
	am.mu.Lock()
	pc, ec, load := am.patroni, am.etcd, am.load
	am.mu.Unlock()
	if ec != nil && (pc != nil || am.witness) {
		return pc, ec, nil
	}
	var err error
	if load == nil {
		err = errors.New("no coordination store client is configured")
	} else {
		var np PatroniClient
		var ne EtcdClient
		np, ne, err = load()
		if err == nil {
			if pc == nil {
				pc = np
			}
			if ec == nil {
				ec = ne
			}
			if ec == nil || (pc == nil && !am.witness) {
				err = errors.New("the cluster material produced no client")
			}
		}
	}
	am.mu.Lock()
	prev := am.loadErr
	if err == nil {
		am.patroni, am.etcd, am.loadErr = pc, ec, nil
	} else {
		am.loadErr = err
	}
	am.mu.Unlock()
	if err != nil {
		what := "Synapse is kept down until it is in place"
		if am.witness {
			what = "this witness cannot reach the coordination store until it is in place"
		}
		a.warn.set(wAutoMaterial, fmt.Sprintf("the cluster material is not usable (%v); %s", err, what))
		return nil, nil, err
	}
	if prev != nil {
		a.log.Info("cluster material loaded")
	}
	a.warn.clear(wAutoMaterial)
	return pc, ec, nil
}

// autoSave applies change to the state file and writes it if it changed.
func (a *Agent) autoSave(change func(*autoStateDisk)) error {
	am := a.am
	am.mu.Lock()
	next := am.disk
	am.mu.Unlock()
	before := next
	change(&next)
	if next == before {
		return nil
	}
	next.Version, next.NodeID, next.UpdatedAt = autoStateSchemaVersion, a.cfg.NodeID, a.now().UTC()
	data, err := json.MarshalIndent(next, "", "  ")
	if err == nil {
		err = writeFileAtomic(am.path, append(data, '\n'), 0o600)
	}
	if err != nil {
		a.warn.set(wAutoState, "cannot write the auto-mode state file: "+err.Error())
		return err
	}
	am.mu.Lock()
	am.disk = next
	am.diskErr = nil
	am.mu.Unlock()
	a.warn.clear(wAutoState)
	return nil
}

// autoNoteHighest raises the recorded highest epoch to e.
func (a *Agent) autoNoteHighest(e uint64) {
	_ = a.autoSave(func(s *autoStateDisk) { s.Highest = max(s.Highest, e) })
}
