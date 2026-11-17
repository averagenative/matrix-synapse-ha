package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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
type Error struct {
	Status  int
	Message string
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
}

// statusOf picks the response status for an error returned by a Node.
func statusOf(err error) int {
	var he *Error
	if errors.As(err, &he) && he.Status >= 400 && he.Status < 600 {
		return he.Status
	}
	return http.StatusInternalServerError
}
