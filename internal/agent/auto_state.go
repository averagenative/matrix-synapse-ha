package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// leaderRecord is the value of the leader key (D14, D20, D32): node, epoch,
// released, and the nonce of the process and claim that wrote it.
type leaderRecord = serve.Record

// leaderKey is the key of the leader record.
func leaderKey(cluster string) string { return "/synha/" + cluster + "/leader" }

// patroniLeaderKey is Patroni's leader lock (default namespace /service),
// whose value is the name of the member holding it.
func patroniLeaderKey(cluster string) string { return "/service/" + cluster + "/leader" }

// patroniFailoverKey is Patroni's failover key: a switchover or failover
// asked for and not yet done (D50).
func patroniFailoverKey(cluster string) string { return "/service/" + cluster + "/failover" }

// patroniFailoverPending reports whether a value of Patroni's failover key
// names a switchover or failover, as Patroni reads it (Failover.from_node and
// its len in patroni/dcs/__init__.py): a JSON object with a leader or a
// member, or a value that is not JSON, read as "leader:member". "{}", which
// Patroni writes when it is done, names none.
func patroniFailoverPending(v []byte) bool {
	if len(v) == 0 {
		return false
	}
	var data any
	if err := json.Unmarshal(v, &data); err != nil {
		leader, member, _ := strings.Cut(string(v), ":")
		member, _, _ = strings.Cut(member, ":")
		return strings.TrimSpace(leader) != "" || strings.TrimSpace(member) != ""
	}
	m, ok := data.(map[string]any)
	if !ok {
		return false
	}
	return jsonTruthy(m["leader"]) || jsonTruthy(m["member"])
}

// jsonTruthy is Python's truth value of a decoded JSON value.
func jsonTruthy(v any) bool {
	switch x := v.(type) {
	case nil:
		return false
	case bool:
		return x
	case float64:
		return x != 0
	case string:
		return x != ""
	case []any:
		return len(x) > 0
	case map[string]any:
		return len(x) > 0
	}
	return true
}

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

// autoStateDisk is auto-state.json.
type autoStateDisk struct {
	Version int    `json:"version"`
	NodeID  string `json:"node_id"`
	// Role is the role at the last change.
	Role string `json:"role,omitempty"`
	// Serve is the serving machine's state (internal/serve, D32).
	Serve serve.Persisted `json:"serve,omitzero"`
	// Epoch and Highest are version 1's floor, read into Serve.Highest.
	Epoch   uint64 `json:"epoch,omitempty"`
	Highest uint64 `json:"highest_epoch,omitempty"`
	// Seen is the highest epoch this node knows to exist in the store it
	// confirmed (auto_store.go): a store that then holds no record, or an
	// older one, lost its data or was restored from an older backup. An
	// operator's acknowledgement of a restored store starts it again.
	Seen uint64 `json:"seen_epoch,omitempty"`
	// SeenRev is the highest revision of the leader record this node has
	// read in the store it confirmed (auto_store.go, D34): a read begun
	// after that read ended that shows a lower one means the store went
	// back (restored from a backup, or it lost writes it had acknowledged),
	// and compare-and-swaps on the revisions it reuses could land over
	// records they were not decided on. An operator's acknowledgement
	// starts it again.
	SeenRev int64 `json:"seen_revision,omitempty"`
	// EtcdCluster is the ID of the etcd cluster this node confirmed: learnt
	// from its first successful read, or set by an operator's
	// acknowledgement after a restore.
	EtcdCluster string `json:"etcd_cluster_id,omitempty"`
	// PostgresHeldDown: the agent stopped the Postgres container because
	// the store was lost; it does not start it again by itself.
	PostgresHeldDown bool `json:"postgres_held_down,omitempty"`
	// PostgresRestartPending is set while the watchdog (D21) has killed the
	// Postgres container and not yet started it again: an engine kill
	// disables the container's restart policy, so the agent starts it, also
	// after an agent restart.
	PostgresRestartPending bool `json:"postgres_restart_pending,omitempty"`
	// LockDeadline is the watchdog's last deadline of this node's leader
	// lock, for an agent restart beside a Patroni that does not answer (P4).
	LockDeadline serve.Stamp `json:"lock_deadline,omitzero"`
	// LockLease is the lease of the tenure LockDeadline belongs to, and
	// LeaderTimeline the timeline Patroni last reported while this node
	// led: what an agent that starts after the deadline needs to judge a
	// lapse (D36).
	LockLease      int64 `json:"lock_lease,omitempty"`
	LeaderTimeline int64 `json:"leader_timeline,omitempty"`
	// Lapse is this node's lapsed tenure while it is not resolved (D36,
	// auto_lapse.go): an agent restart keeps holding Postgres down.
	Lapse *lapseDisk `json:"lapse,omitempty"`
	// DiskHold is the Postgres container killed for a full data volume and
	// kept stopped (D37, disk_stepdown.go), so that an agent restart keeps
	// it stopped.
	DiskHold *diskHoldDisk `json:"disk_hold,omitempty"`
	// DiskGaveUp is a handover for a full data volume that the other node
	// took (D37): status names it until a test write works again here.
	DiskGaveUp *diskGaveUpDisk `json:"disk_gave_up,omitempty"`
	// Led is the timeline this node last led on (D45, auto_tlhold.go),
	// kept until a `synha rejoin` completes; TimelineCounterRev the highest
	// revision of the timeline reservation the agent has looked at.
	Led                *auto.TimelineLed `json:"led,omitempty"`
	TimelineCounterRev int64             `json:"timeline_counter_revision,omitempty"`
	// TimelineHold keeps the Postgres container stopped after Patroni made
	// this node a replica on the very timeline it led on (D45); Rejoining
	// is when a `synha rejoin` began, and RejoinReinit when Patroni
	// accepted its reinitialization, until it completes (status reports
	// it stalled tlRejoinBound after RejoinReinit).
	TimelineHold *auto.TimelineHold `json:"timeline_hold,omitempty"`
	Rejoining    time.Time          `json:"rejoining,omitzero"`
	RejoinReinit time.Time          `json:"rejoin_reinitialized,omitzero"`
	// PromoteAccepted is the operator's one-shot acceptance of a promotion
	// over another node's newer timeline reservation (D49,
	// auto_promote_accept.go), published in the node record until the
	// reservation changes or it expires.
	PromoteAccepted *auto.PromoteAcceptance `json:"promote_accepted,omitempty"`
	UpdatedAt       time.Time               `json:"updated_at"`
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
	if s.Serve.Version == 0 {
		// Version 1: only the epoch floor carries over.
		s.Serve.Highest = max(s.Serve.Highest, s.Epoch, s.Highest)
		s.Serve.Known = s.Serve.Highest > 0
	}
	s.Epoch, s.Highest = 0, 0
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

	// reads: how long the reads of the store took lately (auto_budget.go).
	reads storeLatency
	// lockLease is the lease of Patroni's lock as the last read showed it
	// held by this node, for the next read's time-to-live lookup.
	lockLease atomic.Int64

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
	cluster    patroni.Cluster
	clusterErr error
	clusterAt  time.Time
	handover   handoverState
	peerAt     time.Time

	// procStart is when this agent process started: the serving machine's
	// monotonic clock counts from it.
	procStart time.Time
	// sm is the serving machine (internal/serve, D32): the one record of
	// whether this node may run Synapse. Stepped under mu only.
	sm serve.State
	// leaseW writes the lease sm grants to Synapse's lease watcher (D39);
	// nil on a witness.
	leaseW *leaseWriter
	// rec mirrors the machine's newest read of the leader record with its
	// exact value, and wcmp is the value the write in flight compares (D34,
	// auto_serve.go). Changed under mu only, with sm.
	rec  recMirror
	wcmp writeCompare
	// store is the last read of the leader record and Patroni's lock.
	store storeView
	fence pgFenceState
	// lapse is this node's lapsed tenure while it is not resolved (D36);
	// nil otherwise.
	lapse *lapseState
	// diskHold is the Postgres container killed for a full data volume and
	// kept stopped (D37); nil otherwise. diskStuckSince is when Patroni
	// began reporting this node's Postgres stopping on a full volume (the
	// backstop), zero when it does not.
	diskHold       *diskHoldState
	diskStuckSince time.Time
	// startingSince is when the loop's first answer of the run in which
	// Patroni reports this node's Postgres starting came; zero when the last
	// answer said something else or did not come (replicaNotStreaming).
	startingSince time.Time
	pcfg          patroniConfigState
	// kick wakes the lease guard.
	kick chan struct{}
	// startCancel ends the start of Synapse in flight.
	startCancel context.CancelFunc
	// guardTry is when the lease guard last tried to stop Synapse.
	guardTry time.Time
	// withdrawing is set while the lease guard's withdrawal runs.
	withdrawing atomic.Bool
	// bg counts the lease guard's withdrawals, which run on their own.
	bg sync.WaitGroup
	// fenceMu serialises the watchdog's checks and kills.
	fenceMu sync.Mutex
	// fenceRestartPending is the watchdog's pending restart in memory, for
	// when the state file cannot be written.
	fenceRestartPending bool
	// pgStoppedNext: when postgresStoppedNote looks at the Postgres
	// container next.
	pgStoppedNext time.Time
	// saveMu serialises changes to disk, in memory only; sw writes them to
	// the state file (auto_state_writer.go).
	saveMu sync.Mutex
	sw     stateWriter
	// accepting is set while AcceptStore reads the store it acknowledges.
	accepting bool
	// seenRevAt is when the read that showed disk.SeenRev ended; zero after
	// a restart (every read since began after it).
	seenRevAt time.Time
	// place keeps etcd's leadership where losing a member costs the least
	// (D43); nil on a witness and while auto.etcd.place_leader is false.
	place *placer
	// handingOver is set while a handover (D6, D37) runs.
	handingOver atomic.Bool
	// tlWatch is the timeline backstop's run of observations (D45,
	// auto_tlhold.go); tlRejoinLogged the reinitialization whose stalled
	// rejoin the log reported.
	tlWatch        tlWatch
	tlRejoinLogged time.Time
	// walrcv is the hung walreceiver watchdog's memory, replicas the
	// leader's view of each other data node's stream (auto_walrcv.go).
	walrcv   walrcvWatch
	replicas replicaWatch
	// standoff is the watch for the WAL position standoff (D53,
	// auto_standoff.go).
	standoff standoffWatch
	// probes is how status's last probes of the etcd members and the peer
	// ended (D56, auto_status_probes.go).
	probes probeMemory
}

type handoverState struct {
	lastAttempt time.Time
	// restartBase is the gate's restart count when Synapse was last
	// healthy: restarts since then are failed restarts.
	restartBase int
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

// epochLocked is the epoch status shows: that of this node's record while it
// holds one, else the highest it knows.
func (am *autoMode) epochLocked() uint64 {
	st := am.sm.Status(serve.Clock{})
	if st.Epoch != 0 {
		return st.Epoch
	}
	return max(am.sm.Floor(), am.disk.Serve.Highest)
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
		// Each attempt on one member may take the whole read budget; reads
		// overlap their attempts (etcdgw), so a dead member costs a quarter.
		ec := etcdgw.New(cfg.EtcdEndpoints(), rt.TLS, cfg.StoreReadBudget())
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
	if !a.am.witness {
		a.serveStart()
		a.fenceRestoreDeadline()
		a.lapseRestore()
		a.lapseAtStart()
		a.diskHoldRestore()
		if !a.cfg.Auto.FencePostgres {
			a.warn.set(wAutoFenceOff, FenceOffWarning)
		}
	}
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

// autoNoteSeen records an epoch read in the store's leader record.
func (a *Agent) autoNoteSeen(e uint64) {
	a.autoNote(func(s *autoStateDisk) { s.Seen = max(s.Seen, e) })
}
