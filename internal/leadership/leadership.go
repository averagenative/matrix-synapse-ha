// Package leadership records which node is the leader and in which epoch.
//
// It is the only source the rest of the agent consults to decide whether
// this node may run Synapse. Postgres roles, the peer's claims and traffic
// records are inputs to leadership decisions, never substitutes for them.
package leadership

import "time"

// Role is a node's place in the cluster.
type Role string

const (
	// RoleUninitialized is a node with no usable cluster state. It never
	// runs Synapse.
	RoleUninitialized Role = "uninitialized"
	// RoleLeader is the one node allowed to run Synapse.
	RoleLeader Role = "leader"
	// RoleStandby is a node replicating from the leader.
	RoleStandby Role = "standby"
	// RoleDemoting is a node that has given up, or been stripped of,
	// leadership and has not finished becoming a standby. It is never
	// leader: a node that crashes while demoting comes back not serving.
	RoleDemoting Role = "demoting"
)

// Valid reports whether r is a known role.
func (r Role) Valid() bool {
	switch r {
	case RoleUninitialized, RoleLeader, RoleStandby, RoleDemoting:
		return true
	}
	return false
}

// State is a node's durable leadership state.
type State struct {
	// Version is the on-disk schema version.
	Version int `json:"version"`
	// NodeID names the node this state belongs to.
	NodeID string `json:"node_id"`
	Role   Role   `json:"role"`
	// Epoch increases by one on every leadership change in the cluster and
	// never decreases. The highest epoch claiming leader is legitimate.
	Epoch     uint64    `json:"epoch"`
	UpdatedAt time.Time `json:"updated_at"`
}

// IsLeader reports whether the state permits running Synapse, subject to
// fencing.
func (s State) IsLeader() bool { return s.Role == RoleLeader }

// Provider is how the agent learns the node's role and epoch.
type Provider interface {
	// Current returns the node's present state.
	Current() State
	// Watch returns a channel that receives the state after every change.
	// Slow receivers miss intermediate states but always get the latest.
	// The cancel function releases the subscription.
	Watch() (states <-chan State, cancel func())
}
