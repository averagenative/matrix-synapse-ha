package api

import (
	"context"
	"encoding/json"
	"net/http"
)

// RouteEnroll is the peer API route on which the first data node of an
// automatic-mode cluster enrolls the other members.
const RouteEnroll = "/v1/auto/enroll"

// EnrollRequest asks the issuing node for cluster material. A data member
// sends the same sync details a manual-mode join carries; a witness sends
// only its node ID.
type EnrollRequest struct {
	NodeID string `json:"node_id"`
	// APIAddress is where the issuing node reaches the member's peer API.
	// An address without a host, or with an unspecified one, is completed
	// with the address the request came from. Data members only.
	APIAddress string `json:"api_address,omitempty"`
	// PostgresAddress is where the member's Postgres can be reached.
	PostgresAddress string `json:"postgres_address,omitempty"`
	// SyncTarget is the member's sync sidecar, host:port.
	SyncTarget string `json:"sync_target,omitempty"`
	// SyncPublicKey is the member's sync key, authorized_keys form.
	SyncPublicKey string `json:"sync_public_key,omitempty"`
	// SyncHostKey is the public host key of the member's sync sidecar.
	SyncHostKey     string `json:"sync_host_key,omitempty"`
	ProtocolVersion int    `json:"protocol_version"`
}

// EnrollResponse is the issuing node's answer.
type EnrollResponse struct {
	NodeID string `json:"node_id"`
	// Role is the enrolled member's role: data or witness.
	Role string `json:"role"`
	// Bundle is the member's cluster material (the auto package's Bundle,
	// as JSON): certificates, and for a data member the secrets.
	Bundle json.RawMessage `json:"bundle"`
	// The issuing node's own details, for a data member only.
	APIAddress      string `json:"api_address,omitempty"`
	PostgresAddress string `json:"postgres_address,omitempty"`
	SyncTarget      string `json:"sync_target,omitempty"`
	SyncPublicKey   string `json:"sync_public_key,omitempty"`
	SyncHostKey     string `json:"sync_host_key,omitempty"`
	ProtocolVersion int    `json:"protocol_version"`
}

// Enroll asks the issuing node to enroll this node as a cluster member.
func (c *PeerClient) Enroll(ctx context.Context, req EnrollRequest) (EnrollResponse, error) {
	var resp EnrollResponse
	err := c.Do(ctx, http.MethodPost, RouteEnroll, req, &resp)
	return resp, err
}
