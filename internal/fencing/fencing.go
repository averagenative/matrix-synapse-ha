// Package fencing decides whether a node may act as leader.
//
// It holds the rules behind the single-writer invariant in manual mode, as
// pure functions of what the node knows: its own durable state, what the
// peer says, and what the traffic backend's leader record says. Keeping the
// rules free of I/O makes every case testable.
//
// The rules never grant leadership. They only confirm, withhold or revoke
// the leadership the node's own state already claims.
package fencing

import (
	"fmt"

	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// Policy is what a leader does at start when nothing can confirm it.
type Policy string

const (
	// PolicyStayDown keeps Synapse down until something confirms leadership.
	PolicyStayDown Policy = "stay-down"
	// PolicyStart starts anyway, trading safety for availability.
	PolicyStart Policy = "start"
)

// Peer is what the other data node reported, if it could be asked.
type Peer struct {
	Reachable bool
	NodeID    string
	Role      leadership.Role
	Epoch     uint64
}

// Record is the traffic backend's leader record, if it could be read.
type Record struct {
	// Readable is false when the backend has no record or it could not be
	// read just now.
	Readable bool
	// Independent is whether the record is stored outside both nodes. A
	// record that only relays the peer's own claim adds nothing to asking
	// the peer.
	Independent bool
	NodeID      string
	Epoch       uint64
}

// Action is what the node must do.
type Action int

const (
	// Serve: the node may run Synapse.
	Serve Action = iota
	// Wait: the node must not run Synapse yet and should check again.
	Wait
	// Demote: the node has been superseded and must give up leadership.
	Demote
)

func (a Action) String() string {
	switch a {
	case Serve:
		return "serve"
	case Wait:
		return "wait"
	case Demote:
		return "demote"
	}
	return fmt.Sprintf("Action(%d)", int(a))
}

// Decision is the outcome of a fencing check.
type Decision struct {
	Action Action
	// Epoch is the higher epoch observed, when Action is Demote.
	Epoch uint64
	// Unconfirmed is true when Action is Serve only because policy allows
	// starting without confirmation.
	Unconfirmed bool
	// Conflict is true when another node claims leadership in the same
	// epoch. That cannot arise from synha's own commands and needs an
	// operator.
	Conflict bool
	Reason   string
}

// highest returns the highest epoch any readable source reports.
func highest(peer Peer, rec Record) uint64 {
	var e uint64
	if peer.Reachable {
		e = peer.Epoch
	}
	if rec.Readable && rec.Epoch > e {
		e = rec.Epoch
	}
	return e
}

// CheckStart decides whether a node whose state says leader may start
// Synapse. It is used at agent start and whenever Synapse is not yet
// running on a leader.
func CheckStart(self leadership.State, peer Peer, rec Record, policy Policy) Decision {
	if self.Role != leadership.RoleLeader {
		return Decision{Action: Wait, Reason: fmt.Sprintf("node is %s, not leader", self.Role)}
	}

	// A higher epoch anywhere means this node was superseded.
	if e := highest(peer, rec); e > self.Epoch {
		return Decision{Action: Demote, Epoch: e,
			Reason: fmt.Sprintf("a higher epoch (%d) exists; this node's leadership at epoch %d is stale", e, self.Epoch)}
	}

	// Two leaders in one epoch: refuse to add a second writer.
	if peer.Reachable && peer.Role == leadership.RoleLeader && peer.Epoch == self.Epoch {
		return Decision{Action: Wait, Conflict: true,
			Reason: fmt.Sprintf("peer %s also claims leader at epoch %d; refusing to start until an operator resolves this", peer.NodeID, peer.Epoch)}
	}
	if rec.Readable && rec.Epoch == self.Epoch && rec.NodeID != "" && rec.NodeID != self.NodeID {
		return Decision{Action: Wait, Conflict: true,
			Reason: fmt.Sprintf("the leader record names %s at epoch %d; refusing to start until an operator resolves this", rec.NodeID, rec.Epoch)}
	}

	// The peer answered and is not ahead: confirmed.
	if peer.Reachable {
		return Decision{Action: Serve, Reason: "peer confirms no higher epoch"}
	}

	// The peer is silent. An independent record that names this node at
	// its own epoch is as good: anyone superseding this node would have had
	// to write a higher epoch there.
	if rec.Readable && rec.Independent && rec.NodeID == self.NodeID && rec.Epoch == self.Epoch {
		return Decision{Action: Serve, Reason: "the independent leader record names this node at its current epoch"}
	}

	// Nothing confirms. A record that is readable but older than this
	// node's epoch does not count: it shows only that this node's own
	// announcement never landed.
	if policy == PolicyStart {
		return Decision{Action: Serve, Unconfirmed: true,
			Reason: "leadership could not be confirmed; starting because fencing.on_unconfirmed_start is \"start\""}
	}
	return Decision{Action: Wait,
		Reason: "waiting for confirmation: the peer is unreachable and no independent leader record confirms this node"}
}

// CheckRunning decides whether a leader that is already serving may keep
// serving. Losing contact is not a reason to stop: a standby going offline
// must not take the service down. Only evidence of a higher epoch is.
func CheckRunning(self leadership.State, peer Peer, rec Record) Decision {
	if self.Role != leadership.RoleLeader {
		return Decision{Action: Wait, Reason: fmt.Sprintf("node is %s, not leader", self.Role)}
	}
	if e := highest(peer, rec); e > self.Epoch {
		return Decision{Action: Demote, Epoch: e,
			Reason: fmt.Sprintf("a higher epoch (%d) exists; this node's leadership at epoch %d is stale", e, self.Epoch)}
	}
	d := Decision{Action: Serve}
	if peer.Reachable && peer.Role == leadership.RoleLeader && peer.Epoch == self.Epoch {
		// Stopping here would risk both nodes stopping. Keep serving and
		// make the conflict loud.
		d.Conflict = true
		d.Reason = fmt.Sprintf("peer %s also claims leader at epoch %d; operator action is required", peer.NodeID, peer.Epoch)
	}
	return d
}

// PromoteAction is what `promote` must do before making this node leader.
type PromoteAction int

const (
	// PromoteProceed: nothing stands in the way.
	PromoteProceed PromoteAction = iota
	// PromoteDemotePeer: the old leader is reachable and must be demoted,
	// with Synapse confirmed stopped, before this node starts.
	PromoteDemotePeer
	// PromoteNeedConfirmation: the old leader cannot be reached; the
	// operator must confirm it is down.
	PromoteNeedConfirmation
	// PromoteRefuse: promotion makes no sense in this state.
	PromoteRefuse
)

// PromoteDecision is the outcome of CheckPromote.
type PromoteDecision struct {
	Action PromoteAction
	// ClusterEpoch is the highest epoch known; the new leader's epoch must
	// exceed it.
	ClusterEpoch uint64
	Reason       string
}

// CheckPromote decides how a standby may be promoted. confirmedDown is the
// operator's explicit statement that the old leader is not running.
//
// In manual mode nothing but the operator can tell a dead leader from an
// unreachable one, so when the peer does not answer the operator's word is
// required. The start and running checks limit the damage if it is wrong.
func CheckPromote(self leadership.State, peer Peer, rec Record, confirmedDown bool) PromoteDecision {
	d := PromoteDecision{ClusterEpoch: max(self.Epoch, highest(peer, rec))}

	switch self.Role {
	case leadership.RoleLeader:
		d.Action, d.Reason = PromoteRefuse, "this node is already leader"
		return d
	case leadership.RoleUninitialized:
		d.Action, d.Reason = PromoteRefuse, "this node is not part of a cluster; run `synha join` first"
		return d
	}

	switch {
	case peer.Reachable && peer.Role == leadership.RoleLeader:
		d.Action = PromoteDemotePeer
		d.Reason = fmt.Sprintf("the current leader %s is reachable and will be demoted first", peer.NodeID)
	case peer.Reachable:
		d.Action = PromoteProceed
		d.Reason = fmt.Sprintf("peer %s is reachable and is not leader", peer.NodeID)
	case confirmedDown:
		d.Action = PromoteProceed
		d.Reason = "the old leader is unreachable and the operator confirmed it is down"
	default:
		d.Action = PromoteNeedConfirmation
		d.Reason = "the old leader cannot be reached, so synha cannot tell whether it is down or only cut off; " +
			"confirm that it is not running before promoting"
	}
	return d
}
