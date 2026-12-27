package agent

import (
	"context"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// StatusReport is everything `synha status` shows.
type StatusReport struct {
	Time time.Time `json:"time"`
	// Healthy is false when the node is not doing what its role requires.
	Healthy bool `json:"healthy"`
	// Problems say why the node is unhealthy.
	Problems []string `json:"problems,omitempty"`
	// Operation is the operation in progress, if any.
	Operation string      `json:"operation,omitempty"`
	Node      NodeStatus  `json:"node"`
	Peer      *PeerStatus `json:"peer,omitempty"`
	Warnings  []Warning   `json:"warnings,omitempty"`
	// Auto is present in auto and witness modes only.
	Auto *AutoStatus `json:"auto,omitempty"`
}

// NodeStatus is the local node.
type NodeStatus struct {
	NodeID string `json:"node_id"`
	Role   string `json:"role"`
	Epoch  uint64 `json:"epoch"`
	// StateError says why the state file could not be used.
	StateError string         `json:"state_error,omitempty"`
	Version    string         `json:"version"`
	Fence      FenceStatus    `json:"fence"`
	Synapse    SynapseStatus  `json:"synapse"`
	Postgres   PostgresStatus `json:"postgres"`
	Sync       SyncStatus     `json:"sync"`
	Traffic    TrafficStatus  `json:"traffic"`
	Engine     EngineStatus   `json:"engine"`
}

// FenceStatus is the last fencing decision.
type FenceStatus struct {
	// Check is "start", "running", "none" (no standby has joined), or
	// empty when the node is not leader.
	Check       string    `json:"check,omitempty"`
	Decision    string    `json:"decision,omitempty"`
	Reason      string    `json:"reason,omitempty"`
	Passed      bool      `json:"passed"`
	Unconfirmed bool      `json:"unconfirmed,omitempty"`
	Conflict    bool      `json:"conflict,omitempty"`
	Forced      bool      `json:"forced,omitempty"`
	At          time.Time `json:"at,omitzero"`
}

// SynapseStatus is the Synapse container as the gate last saw it.
type SynapseStatus struct {
	Found   bool `json:"found"`
	Running bool `json:"running"`
	Healthy bool `json:"healthy"`
	// Routable is true while the traffic backend may still send requests
	// here: healthy, or a Synapse that answered since its start and has
	// failed fewer than FailureLimit probes since (D48).
	Routable bool `json:"routable,omitempty"`
	// FailedProbes counts the failed probes since the last pass.
	FailedProbes int `json:"failed_probes,omitempty"`
	// FailureLimit is how many failures end routability and restart Synapse.
	FailureLimit        int       `json:"failure_limit,omitempty"`
	Misconfigured       string    `json:"misconfigured,omitempty"`
	Reason              string    `json:"reason,omitempty"`
	LastError           string    `json:"last_error,omitempty"`
	ConsecutiveFailures int       `json:"consecutive_failures,omitempty"`
	Restarts            int       `json:"restarts,omitempty"`
	LastStart           time.Time `json:"last_start,omitzero"`
	// StartFailures counts the starts that failed in a row, and StartFailure
	// says why the last one failed; NextStart, when set, is when the agent
	// starts Synapse again: until then the back-off holds its start (D54).
	StartFailures int       `json:"start_failures,omitempty"`
	StartFailure  string    `json:"start_failure,omitempty"`
	NextStart     time.Time `json:"next_start,omitzero"`
}

// synapseStatusOf is the gate's status as status reports it.
func synapseStatusOf(gs synapse.Status) SynapseStatus {
	return SynapseStatus{
		Found: gs.Found, Running: gs.Running, Healthy: gs.Running && gs.Healthy, Misconfigured: gs.Misconfigured,
		Reason: gs.Reason, LastError: gs.LastError, ConsecutiveFailures: gs.ConsecutiveFailures,
		Restarts: gs.Restarts, LastStart: gs.LastStart,
		Routable: gs.Routable, FailedProbes: gs.FailedSincePass, FailureLimit: gs.FailureLimit,
		StartFailures: gs.StartFailures, StartFailure: gs.StartFailure, NextStart: gs.NextStart,
	}
}

// PostgresStatus is the local database and replication.
type PostgresStatus struct {
	Running    bool   `json:"running"`
	Writable   bool   `json:"writable"`
	InRecovery bool   `json:"in_recovery"`
	Timeline   int    `json:"timeline,omitempty"`
	Error      string `json:"error,omitempty"`
	// Primary side.
	CurrentLSN string `json:"current_lsn,omitempty"`
	// Mode is "async" or "sync (<names>)" on a primary.
	Mode     string        `json:"mode,omitempty"`
	Replicas []ReplicaInfo `json:"replicas,omitempty"`
	Slots    []SlotInfo    `json:"slots,omitempty"`
	// Replica side.
	ReceiveLSN string `json:"receive_lsn,omitempty"`
	ReplayLSN  string `json:"replay_lsn,omitempty"`
	Streaming  bool   `json:"streaming,omitempty"`
	// StreamingNote is postgres.Status.StreamingNote: a walreceiver that
	// says streaming without hearing from the primary, or Streaming on the
	// flag alone.
	StreamingNote string `json:"streaming_note,omitempty"`
	ReplayAge     string `json:"replay_age,omitempty"`
	// Disk is the data volume as the agent last saw it (D37). Writable
	// keeps its meaning, a primary that is not read-only: a primary on a
	// full volume still accepts some writes, and fencing relies on that.
	Disk *api.DataVolume `json:"disk,omitempty"`
}

// ReplicaInfo is a standby connected to this primary.
type ReplicaInfo struct {
	Name      string `json:"name"`
	State     string `json:"state"`
	SyncState string `json:"sync_state"`
	LagBytes  int64  `json:"lag_bytes"`
	ReplayLag string `json:"replay_lag,omitempty"`
}

// SlotInfo is a replication slot on this primary.
type SlotInfo struct {
	Name          string `json:"name"`
	Active        bool   `json:"active"`
	WALStatus     string `json:"wal_status,omitempty"`
	RetainedBytes int64  `json:"retained_bytes"`
}

// SyncStatus is file sync.
type SyncStatus struct {
	// Active is whether this node may push now; Inactive says why not.
	Active            bool      `json:"active"`
	Inactive          string    `json:"inactive,omitempty"`
	Target            string    `json:"target,omitempty"`
	Running           bool      `json:"running,omitempty"`
	LastConfigSuccess time.Time `json:"last_config_success,omitzero"`
	LastMediaSuccess  time.Time `json:"last_media_success,omitzero"`
	LastError         string    `json:"last_error,omitempty"`
	LastErrorAt       time.Time `json:"last_error_at,omitzero"`
}

// TrafficStatus is the traffic backend.
type TrafficStatus struct {
	Backend     string `json:"backend"`
	Announced   bool   `json:"announced"`
	Independent bool   `json:"independent"`
}

// EngineStatus is the container engine.
type EngineStatus struct {
	Kind     string `json:"kind"`
	Version  string `json:"version"`
	Socket   string `json:"socket"`
	Rootless bool   `json:"rootless"`
}

// PeerStatus is the peer, live when reachable.
type PeerStatus struct {
	NodeID      string    `json:"node_id"`
	Address     string    `json:"address"`
	Reachable   bool      `json:"reachable"`
	LastContact time.Time `json:"last_contact,omitzero"`
	Error       string    `json:"error,omitempty"`
	// State is what the peer reported; it is the last known state when
	// the peer is unreachable.
	State *api.NodeState `json:"state,omitempty"`
	// NoAnswerWithin is set, in automatic mode, when status stopped waiting
	// for the peer's answer before the call ended: how long it waited
	// (D56). Reachable is then false, Error says so, and the peer did not
	// answer the previous status either.
	NoAnswerWithin string `json:"no_answer_within,omitempty"`
}

// Status reports the node and its peer. It does not wait for an operation
// in progress, and completes when the peer is unreachable.
func (a *Agent) Status(ctx context.Context) StatusReport {
	if a.am != nil {
		return a.autoStatus(ctx)
	}
	st := a.lead.Current()
	gs := a.gate.Status()
	var snap pgSnapshot
	if st.Role != leadership.RoleUninitialized {
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		snap = a.refreshPG(qctx)
		cancel()
	}

	a.mu.Lock()
	f := a.fence
	op := a.op
	announced := a.announced
	syncer, why := a.syncer, a.mayPushLocked()
	info := a.peerInfo
	contact := a.contact
	a.mu.Unlock()

	r := StatusReport{Time: a.now().UTC(), Operation: op}
	n := &r.Node
	n.NodeID, n.Role, n.Epoch, n.Version = a.cfg.NodeID, string(st.Role), st.Epoch, version.Version
	if err := a.lead.LoadError(); err != nil {
		n.StateError = err.Error()
	}
	if st.Role == leadership.RoleLeader && f.checked != "" {
		n.Fence = FenceStatus{
			Check: f.checked, Decision: f.decision.Action.String(), Reason: f.decision.Reason,
			Passed: f.passed, Unconfirmed: f.decision.Unconfirmed, Conflict: f.decision.Conflict,
			Forced: f.forced, At: f.at.UTC(),
		}
	}
	n.Synapse = synapseStatusOf(gs)
	n.Postgres = postgresStatus(snap)
	n.Postgres.Disk = a.diskReport()
	n.Sync = SyncStatus{Active: why == "" && syncer != nil, Inactive: why}
	if info != nil {
		n.Sync.Target = orDefault(a.cfg.Sync.Target, info.SyncTarget)
	}
	if syncer != nil {
		ss := syncer.Status()
		n.Sync.Running = ss.Running
		n.Sync.LastConfigSuccess, n.Sync.LastMediaSuccess = ss.LastConfigSuccess, ss.LastMediaSuccess
		n.Sync.LastError, n.Sync.LastErrorAt = ss.LastError, ss.LastErrorAt
	}
	n.Traffic = TrafficStatus{Backend: a.traffic.Name(), Announced: announced, Independent: a.traffic.Independent()}
	ei := a.eng.Info()
	n.Engine = EngineStatus{Kind: ei.Kind, Version: ei.Version, Socket: ei.Socket, Rootless: ei.Rootless}

	if peer, pi := a.peerClient(); peer != nil {
		ps := &PeerStatus{NodeID: pi.NodeID, Address: pi.APIAddress}
		pst, err := peer.State(ctx)
		if err == nil {
			ps.Reachable, ps.State = true, &pst
			a.mu.Lock()
			a.contact = contactRecord{at: a.now(), state: pst, lagBytes: lagBytes(pst, a.pgSnap)}
			contact = a.contact
			a.mu.Unlock()
			a.warn.clear(wPeer)
		} else {
			ps.Error = err.Error()
			if !contact.at.IsZero() {
				last := contact.state
				ps.State = &last
			}
		}
		lc := contact.at
		if p := peer.LastContact(); p.After(lc) {
			lc = p
		}
		if !lc.IsZero() {
			ps.LastContact = lc.UTC()
		}
		r.Peer = ps
	}

	r.Warnings = a.warn.list()
	r.Problems = a.problems(st, gs.Running, gs.Running && gs.Healthy, snap.status)
	if snap.err != nil {
		r.Problems = append(r.Problems, "cannot read Postgres status: "+snap.err.Error())
	}
	r.Healthy = len(r.Problems) == 0
	return r
}

// problems lists how the node falls short of what its role requires.
func (a *Agent) problems(st leadership.State, synRunning, synHealthy bool, ps postgres.Status) []string {
	if a.am != nil {
		// The peer API's health, from what the last auto tick saw.
		return autoProblems(a.autoCachedFacts())
	}
	var out []string
	add := func(s string) { out = append(out, s) }
	a.mu.Lock()
	f := a.fence
	announced := a.announced
	a.mu.Unlock()
	switch st.Role {
	case leadership.RoleUninitialized:
		if err := a.lead.LoadError(); err != nil {
			add("the state file is unusable: " + err.Error())
		}
	case leadership.RoleLeader:
		if !f.passed {
			add("fencing has not confirmed leadership")
		}
		if !ps.Running || ps.InRecovery {
			add("Postgres is not a writable primary")
		}
		switch {
		case !synRunning:
			add("Synapse is not running" + startBackoffNote(a.gate.Status()))
		case !synHealthy:
			add(unhealthyText(a.gate.Status(), announced))
		}
		if synRunning && synHealthy && !announced {
			add("not announced to the traffic backend")
		}
	case leadership.RoleStandby:
		if synRunning {
			add("Synapse is running on a standby")
		}
		switch {
		case !ps.Running:
			add("Postgres is not running")
		case !ps.InRecovery:
			add("Postgres is a writable primary on a standby")
		case !ps.Streaming:
			add("Postgres is not streaming from the leader" + prefixedWith(": ", ps.StreamingNote()))
		}
	case leadership.RoleDemoting:
		add("the node is demoting and needs `synha rejoin` or `synha promote`")
		if synRunning {
			add("Synapse is running on a demoting node")
		}
	}
	if p := a.diskProblem(); p != "" {
		add(p)
	}
	return out
}

func postgresStatus(snap pgSnapshot) PostgresStatus {
	s := snap.status
	p := PostgresStatus{Running: s.Running, Writable: s.Running && !s.InRecovery, InRecovery: s.Running && s.InRecovery, Timeline: s.Timeline}
	if snap.err != nil {
		p.Error = snap.err.Error()
	}
	if !s.Running {
		return p
	}
	if s.InRecovery {
		p.ReceiveLSN, p.ReplayLSN, p.Streaming = s.ReceiveLSN.String(), s.ReplayLSN.String(), s.Streaming
		p.StreamingNote = s.StreamingNote()
		if s.ReplayAge >= 0 {
			p.ReplayAge = s.ReplayAge.Round(time.Second).String()
		}
		return p
	}
	p.CurrentLSN = s.CurrentLSN.String()
	p.Mode = "async"
	if s.SynchronousNames != "" {
		p.Mode = "sync (" + s.SynchronousNames + ")"
	}
	for _, r := range s.Replicas {
		ri := ReplicaInfo{Name: r.Name, State: r.State, SyncState: r.SyncState, LagBytes: r.LagBytes}
		if r.ReplayLag >= 0 {
			ri.ReplayLag = r.ReplayLag.String()
		}
		p.Replicas = append(p.Replicas, ri)
	}
	for _, sl := range s.Slots {
		p.Slots = append(p.Slots, SlotInfo{Name: sl.Name, Active: sl.Active, WALStatus: sl.WALStatus, RetainedBytes: sl.RetainedBytes})
	}
	return p
}

// unhealthyText is the problem for a running Synapse whose last health probe
// failed. While the gate still counts it routable (D48) it says so, and says
// that it stays announced, rather than look healthy or look withdrawn.
func unhealthyText(gs synapse.Status, announced bool) string {
	if !gs.Running || !gs.Routable {
		return "Synapse is not healthy"
	}
	s := fmt.Sprintf("Synapse failed its last health probe (%d of %d before it is restarted)", gs.FailedSincePass, gs.FailureLimit)
	if announced {
		s += "; it is still announced to the traffic backend"
	}
	return s
}

// probeText is unhealthyText for a Synapse that is running, unhealthy and
// still routable; empty for any other state.
func probeText(gs synapse.Status, announced bool) string {
	if !gs.Running || gs.Healthy || !gs.Routable {
		return ""
	}
	return unhealthyText(gs, announced)
}
