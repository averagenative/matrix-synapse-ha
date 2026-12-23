package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"
)

// ProtocolVersion is bumped when the peer API changes incompatibly.
const ProtocolVersion = 1

// NodeState is what a node reports about itself.
type NodeState struct {
	NodeID           string `json:"node_id"`
	Role             string `json:"role"`
	Epoch            uint64 `json:"epoch"`
	SynapseRunning   bool   `json:"synapse_running"`
	PostgresWritable bool   `json:"postgres_writable"`
	Version          string `json:"version"`
	ProtocolVersion  int    `json:"protocol_version"`

	// SynapseHealthy is whether Synapse passed its last health check.
	SynapseHealthy bool `json:"synapse_healthy,omitempty"`
	// PostgresRunning is whether the Postgres container is running.
	PostgresRunning bool `json:"postgres_running,omitempty"`
	// PostgresInRecovery is whether Postgres runs as a replica.
	PostgresInRecovery bool `json:"postgres_in_recovery,omitempty"`
	// Streaming is whether a replica's WAL receiver is connected.
	Streaming bool `json:"streaming,omitempty"`
	// WALPosition is the current WAL position on a primary, or the replay
	// position on a replica, in Postgres's textual LSN form.
	WALPosition string `json:"wal_position,omitempty"`
	// PostgresAddress is where the peer reaches this node's Postgres.
	PostgresAddress string `json:"postgres_address,omitempty"`
	// LastConfigSync and LastMediaSync are this node's last successful
	// pushes of each file set to its peer, when it has pushed any.
	LastConfigSync time.Time `json:"last_config_sync,omitzero"`
	LastMediaSync  time.Time `json:"last_media_sync,omitzero"`
	// Healthy is whether the node is doing what its role requires.
	Healthy bool `json:"healthy,omitempty"`
	// Warnings are the node's active operator-facing warnings.
	Warnings []string `json:"warnings,omitempty"`
	// DataVolume is the node's last look at its Postgres data volume.
	DataVolume *DataVolume `json:"data_volume,omitempty"`
}

// DataVolume is what a data node last saw of its Postgres data volume.
type DataVolume struct {
	SizeBytes  int64 `json:"size_bytes"`
	AvailBytes int64 `json:"avail_bytes"`
	// WriteError is why the last test write of one block failed.
	WriteError string `json:"write_error,omitempty"`
	// NoSpace is set when it failed for lack of space.
	NoSpace bool `json:"no_space,omitempty"`
	// Probed is set when a test write was tried (only once the directory
	// holds a database).
	Probed bool `json:"probed,omitempty"`
	// AgeSeconds is how long ago the look was.
	AgeSeconds float64 `json:"age_seconds"`
}

// JoinRequest registers a new standby with the leader.
type JoinRequest struct {
	NodeID string `json:"node_id"`
	// APIAddress is where the leader reaches the standby's peer API. An
	// address without a host, or with an unspecified one, is completed with
	// the address the request came from.
	APIAddress string `json:"api_address"`
	// PostgresAddress is where the standby's Postgres can be reached, for
	// when it becomes leader. Completed like APIAddress.
	PostgresAddress string `json:"postgres_address"`
	// SyncTarget is the standby's sync sidecar, host:port. Completed like
	// APIAddress.
	SyncTarget string `json:"sync_target,omitempty"`
	// SyncPublicKey is the standby's sync key, authorized_keys form, so it
	// can push to the leader after a switchover.
	SyncPublicKey string `json:"sync_public_key,omitempty"`
	// SyncHostKey is the public host key of the standby's sync sidecar.
	SyncHostKey     string `json:"sync_host_key,omitempty"`
	ProtocolVersion int    `json:"protocol_version"`
}

// JoinResponse is the leader's answer to a JoinRequest.
type JoinResponse struct {
	NodeID              string `json:"node_id"`
	Epoch               uint64 `json:"epoch"`
	APIAddress          string `json:"api_address,omitempty"`
	PostgresAddress     string `json:"postgres_address"`
	ReplicationPassword string `json:"replication_password"`
	SyncTarget          string `json:"sync_target,omitempty"`
	SyncPublicKey       string `json:"sync_public_key,omitempty"`
	SyncHostKey         string `json:"sync_host_key,omitempty"`
	ProtocolVersion     int    `json:"protocol_version"`
}

// SwitchoverPromoteRequest asks the standby to take over in a planned
// switchover. The sender has already given up leadership and stopped its
// Postgres cleanly at LSN.
type SwitchoverPromoteRequest struct {
	// FromNodeID is the old leader.
	FromNodeID string `json:"from_node_id"`
	// Epoch is the cluster epoch the old leader led; the new leader takes
	// Epoch+1.
	Epoch uint64 `json:"epoch"`
	// LSN is the old leader's final WAL position; the standby must have
	// replayed up to it before promoting.
	LSN string `json:"lsn"`
}

// DemoteRequest asks a node to give up leadership.
type DemoteRequest struct {
	Epoch  uint64 `json:"epoch"`
	Reason string `json:"reason"`
}

// Node is implemented by the agent.
type Node interface {
	State(ctx context.Context) (NodeState, error)
	// Demote makes this node give up leadership because a leader exists at
	// req.Epoch. It returns the state afterwards.
	Demote(ctx context.Context, req DemoteRequest) (NodeState, error)
}

// Error is a non-2xx response. Handlers may return one to choose the
// status; the client returns one for every non-2xx response.
// CodeTakeoverRefused marks a switchover takeover that the standby refused
// before it changed anything: it did not promote and remains a standby. The
// old leader may resume on this answer, and on no other failure.
const CodeTakeoverRefused = "takeover_refused"

type Error struct {
	Status  int
	Message string
	// Code, when the server set one, names the kind of error for programs;
	// Message stays the text for people.
	Code string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("http %d %s", e.Status, http.StatusText(e.Status))
	}
	return fmt.Sprintf("http %d: %s", e.Status, e.Message)
}

// errorBody is the JSON shape of every error response.
type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code,omitempty"`
}

// statusOf picks the response status for an error returned by a Node.
func statusOf(err error) int {
	var he *Error
	if errors.As(err, &he) && he.Status >= 400 && he.Status < 600 {
		return he.Status
	}
	return http.StatusInternalServerError
}
