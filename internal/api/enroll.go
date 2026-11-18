package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

// Enrolment in automatic mode runs over TLS on the issuing node's peer API
// port (see TLSSplitter). The joining node pins the cluster CA by the hash
// `synha auto init` prints, so it knows it talks to the issuing node before
// it sends its join token, and the bundle with the member's private key and,
// for a data node, the passwords, travels encrypted.

// Routes served over TLS by the issuing node.
const (
	// RouteHello tells the joining node who answers and, to a caller with a
	// pending join token, with which cluster settings.
	RouteHello = "/v1/auto/hello"
	// RouteEnroll needs the member's join token as bearer token.
	RouteEnroll = "/v1/auto/enroll"
)

// Hello is the issuing node's answer on RouteHello.
type Hello struct {
	ProtocolVersion int    `json:"protocol_version"`
	NodeID          string `json:"node_id"`
	Cluster         string `json:"cluster"`
	Version         string `json:"version"`
	// Issuer is true on the node that holds the CA key.
	Issuer bool `json:"issuer"`
	// Settings are the issuing node's cluster-wide settings (the auto
	// package's ClusterSettings).
	Settings map[string]string `json:"settings"`
}

// EnrollRequest asks the issuing node for cluster material. A data member
// sends the same sync details a manual-mode join carries; a witness sends
// only its node ID and settings.
type EnrollRequest struct {
	NodeID string `json:"node_id"`
	// Settings are the joining node's cluster-wide settings; the issuing
	// node refuses when they differ from its own.
	Settings map[string]string `json:"settings,omitempty"`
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

// EnrolClient talks to the issuing node over TLS, trusting only a server
// whose certificate chain leads to the pinned CA.
type EnrolClient struct {
	// enrol sends the join token on every request.
	enrol *Client
}

// NewEnrolClient returns a client for the issuing node at address
// ("host:port") that accepts only a certificate valid for host under the CA
// with the given pin. token is the join token, sent only on RouteEnroll.
func NewEnrolClient(address, pin, token string, timeout time.Duration) (*EnrolClient, error) {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("the issuing node's address %q must be host:port: %w", address, err)
	}
	if strings.Contains(address, "://") {
		return nil, fmt.Errorf("give the issuing node's address as host:port, not %q", address)
	}
	cfg, err := pki.PinnedClientTLS(pin, host)
	if err != nil {
		return nil, err
	}
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}}
	return &EnrolClient{enrol: &Client{base: "https://" + address, token: token, hc: hc, timeout: timeout}}, nil
}

// Hello asks who the issuing node is and for its cluster settings. It sends
// the join token: the TLS handshake has already checked the server against
// the pinned CA, and the issuing node shows its settings only to a caller
// with a pending token.
func (e *EnrolClient) Hello(ctx context.Context) (Hello, error) {
	var h Hello
	err := e.enrol.Do(ctx, http.MethodGet, RouteHello, nil, &h)
	return h, err
}

// Enroll asks the issuing node to enroll this node as a cluster member.
func (e *EnrolClient) Enroll(ctx context.Context, req EnrollRequest) (EnrollResponse, error) {
	var resp EnrollResponse
	err := e.enrol.Do(ctx, http.MethodPost, RouteEnroll, req, &resp)
	return resp, err
}
