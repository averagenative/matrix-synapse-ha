package agent

import (
	"sort"
	"strings"
	"sync"
	"time"
)

// Warning is one active operator-facing problem.
type Warning struct {
	Key     string    `json:"key"`
	Message string    `json:"message"`
	Since   time.Time `json:"since"`
}

// Warning keys. A key names one source of warnings; setting it replaces
// that source's previous message.
const (
	wState         = "state"
	wPeerRegistry  = "peer.registry"
	wFence         = "fence"
	wOverride      = "fence.override"
	wSynapse       = "synapse"
	wMisconfigured = "synapse.misconfigured"
	// wStartGate: the Synapse container does not run the start gate (D33);
	// wStartToken and wStartTokenDel: the start token could not be written,
	// or deleted.
	wStartGate     = "synapse.start_gate"
	wStartToken    = "synapse.start_token"
	wStartTokenDel = "synapse.start_token_delete"
	// wSequences: Synapse's sequences could not be written to the WAL
	// before a start (D38).
	wSequences = "synapse.sequences"
	// wStartBackoff: starts of Synapse failed in a row, and the gate spaces
	// out the next ones (D54).
	wStartBackoff = "synapse.start_backoff"
	// wLeaseFile: the serving lease file is slow to write or cannot be
	// written; wLeaseWatcher: the Synapse container has no lease watcher
	// (D39).
	wLeaseFile    = "synapse.lease_file"
	wLeaseWatcher = "synapse.lease_watcher"
	// wReceive: a start could not make sure that no file push from the
	// other node runs into this node; wReceiveOpen: the marker that lets the
	// other node push could not be written; wReceiveFound: the marker was
	// found, and removed, while the node may run Synapse (D40).
	wReceive      = "sync.receive"
	wReceiveOpen  = "sync.receive.open"
	wReceiveFound = "sync.receive.found"
	// The rescue window (D42): wRescued, what the rescue dir holds;
	// wRescueSave, its record could not be saved; wRescueDir, the dir is
	// not usable; wRescueScan, it could not be pruned or counted;
	// wRescueCap, the window ended early at sync.rescue_max.
	wRescued    = "sync.rescued"
	wRescueSave = "sync.rescue.save"
	wRescueDir  = "sync.rescue.dir"
	wRescueScan = "sync.rescue.scan"
	wRescueCap  = "sync.rescue.cap"
	wPostgres   = "postgres"
	// wPostgresStopped: the Postgres container is stopped and nothing on
	// record says synha stopped it (postgresStoppedNote).
	wPostgresStopped = "postgres.stopped"
	wPGMisconfigured = "postgres.misconfigured"
	wAnomaly         = "postgres.anomaly"
	wReplication     = "replication"
	wSlot            = "replication.slot"
	wSync            = "sync"
	wLinger          = "engine.linger"
	// wEngine: the container engine does not answer (D39).
	wEngine      = "engine.unresponsive"
	wPeer        = "peer"
	wPeerVersion = "peer.version"
	wTraffic     = "traffic"
	wAdvertise   = "listen.advertise"

	// Automatic and witness modes.
	wAutoMaterial  = "auto.material"
	wAutoState     = "auto.state"
	wAutoPatroni   = "auto.patroni"
	wAutoPaused    = "auto.paused"
	wAutoEpoch     = "auto.epoch"
	wAutoQuorum    = "auto.quorum"
	wAutoLock      = "auto.lock"
	wAutoHandover  = "auto.handover"
	wAutoPeer      = "auto.peer"
	wAutoPGAccepts = "auto.postgres"
	wAutoWait      = "auto.wait"
	wAutoLease     = "auto.lease"
	wAutoFence     = "auto.fence"
	wAutoReplica   = "auto.replica"
	// wAutoTimeline: timeline numbers (D45): a promotion that reserved none,
	// an unreadable reservation, a data node without the hook.
	wAutoTimeline  = "auto.timeline"
	wAutoStoreLost = "auto.store_lost"
	wAutoLapse     = "auto.lapse"
	// wAutoFenceOff: auto.fence_postgres is false (D21, D36).
	wAutoFenceOff = "auto.fence_off"
	// The Postgres data volume (D37).
	wDiskFull         = "postgres.disk_full"
	wDiskLow          = "postgres.disk_low"
	wAutoDiskHandover = "auto.disk_handover"
	// wAutoDiskHold: the Postgres container was killed for a full data
	// volume and is kept stopped (disk_stepdown.go).
	wAutoDiskHold = "auto.disk_hold"
	// wAutoStoreOther: a member answers for another etcd cluster.
	wAutoStoreOther = "auto.store_other"
	// wAutoStoreSlow: reads of the store take half their budget or more.
	wAutoStoreSlow = "auto.store_slow"
	// wAutoEtcdLeader: etcd's leadership has been away from where the
	// serving node keeps it for a while (D43).
	wAutoEtcdLeader = "auto.etcd_leader"
	// wAutoWalReceiver: the agent stopped this node's hung walreceiver;
	// wAutoReplicaStream: on the leader, another data node does not stream
	// from it (D45, auto_walrcv.go).
	wAutoWalReceiver   = "auto.walreceiver"
	wAutoReplicaStream = "auto.replica_stream"
	// wAutoStandoff: the agent asked Patroni for a failover to this node,
	// which reserved the newest timeline, in the WAL position standoff (D53,
	// auto_standoff.go).
	wAutoStandoff = "auto.standoff"
)

// warnings is the registry that feeds status.
type warnings struct {
	now func() time.Time

	mu sync.Mutex
	m  map[string]Warning
}

func newWarnings(now func() time.Time) *warnings {
	return &warnings{now: now, m: map[string]Warning{}}
}

// set records msg under key. An empty msg clears the key. Since is kept
// while the message stays the same.
func (w *warnings) set(key, msg string) {
	if msg == "" {
		w.clear(key)
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if old, ok := w.m[key]; ok && old.Message == msg {
		return
	}
	since := w.now()
	if old, ok := w.m[key]; ok {
		since = old.Since
	}
	w.m[key] = Warning{Key: key, Message: msg, Since: since}
}

// setAll records msgs joined under key; none clears it.
func (w *warnings) setAll(key string, msgs []string) {
	w.set(key, strings.Join(msgs, "; "))
}

func (w *warnings) clear(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.m, key)
}

// clearIf clears the warning under key only while its message is msg.
func (w *warnings) clearIf(key, msg string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if v, ok := w.m[key]; ok && v.Message == msg {
		delete(w.m, key)
	}
}

// replaceIf replaces the warning under key with msg only while its message
// is old, and keeps its since.
func (w *warnings) replaceIf(key, old, msg string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if v, ok := w.m[key]; ok && v.Message == old {
		w.m[key] = Warning{Key: key, Message: msg, Since: v.Since}
	}
}

// list returns the active warnings sorted by key.
func (w *warnings) list() []Warning {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]Warning, 0, len(w.m))
	for _, v := range w.m {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func (w *warnings) messages() []string {
	l := w.list()
	out := make([]string, len(l))
	for i, v := range l {
		out[i] = v.Message
	}
	return out
}
