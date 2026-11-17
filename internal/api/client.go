package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// TransportError means no HTTP response was received: the peer could not be
// reached, or did not answer in time.
type TransportError struct{ Err error }

func (e *TransportError) Error() string { return "peer unreachable: " + e.Err.Error() }
func (e *TransportError) Unwrap() error { return e.Err }

// IsUnreachable reports whether err means the peer did not answer at all
// (dial failure, timeout, connection dropped). An HTTP error response is
// not unreachable: the peer is up and said no.
func IsUnreachable(err error) bool {
	var he *Error
	if err == nil || errors.As(err, &he) {
		return false
	}
	var te *TransportError
	if errors.As(err, &te) {
		return true
	}
	var ne net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &ne)
}

// Client makes JSON calls to an agent, over TCP or the control socket.
type Client struct {
	base    string
	token   string
	hc      *http.Client
	timeout time.Duration

	mu          sync.Mutex
	lastContact time.Time
	lastErr     error
}

// PeerClient talks to the other node's agent.
type PeerClient struct{ *Client }

// NewPeerClient returns a client for the peer at address ("host:port" or a
// full http URL). Every call is bounded by timeout.
func NewPeerClient(address, token string, timeout time.Duration) *PeerClient {
	base := address
	if !strings.Contains(base, "://") {
		base = "http://" + base
	}
	return &PeerClient{&Client{
		base:    strings.TrimRight(base, "/"),
		token:   token,
		hc:      &http.Client{Transport: &http.Transport{DisableKeepAlives: true}},
		timeout: timeout,
	}}
}

// NewUnixClient returns a client for the local control socket. It sends no
// token; the socket's file mode is the access control.
func NewUnixClient(path string) *Client {
	return &Client{
		base: "http://unix",
		hc: &http.Client{Transport: &http.Transport{
			DisableKeepAlives: true,
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", path)
			},
		}},
		timeout: 30 * time.Second,
	}
}

// NewUnixClientTimeout is NewUnixClient with a different bound on each
// call. Operator commands that wait for a long operation, such as a base
// backup, need more than the default.
func NewUnixClientTimeout(path string, timeout time.Duration) *Client {
	c := NewUnixClient(path)
	c.timeout = timeout
	return c
}

// State fetches the peer's state.
func (c *PeerClient) State(ctx context.Context) (NodeState, error) {
	var st NodeState
	err := c.Do(ctx, http.MethodGet, "/v1/state", nil, &st)
	return st, err
}

// Demote asks the peer to give up leadership.
func (c *PeerClient) Demote(ctx context.Context, req DemoteRequest) (NodeState, error) {
	var st NodeState
	err := c.Do(ctx, http.MethodPost, "/v1/demote", req, &st)
	return st, err
}

// Join registers this node with the leader as its standby.
func (c *PeerClient) Join(ctx context.Context, req JoinRequest) (JoinResponse, error) {
	var resp JoinResponse
	err := c.Do(ctx, http.MethodPost, "/v1/join", req, &resp)
	return resp, err
}

// SwitchoverPromote asks the standby to take over leadership in a planned
// switchover. It returns the standby's state afterwards.
func (c *PeerClient) SwitchoverPromote(ctx context.Context, req SwitchoverPromoteRequest) (NodeState, error) {
	var st NodeState
	err := c.Do(ctx, http.MethodPost, "/v1/switchover/promote", req, &st)
	return st, err
}

// LastContact is the time of the last response of any kind, including HTTP
// error responses, which prove the peer is up. It is zero before the first.
func (c *Client) LastContact() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastContact
}

// LastError is the outcome of the most recent call: nil if it succeeded.
func (c *Client) LastError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lastErr
}

// Do sends in as JSON (when non-nil) and decodes a 2xx response into out
// (when non-nil). Non-2xx responses become *Error; failures to get a
// response become *TransportError.
func (c *Client) Do(ctx context.Context, method, path string, in, out any) error {
	err := c.do(ctx, method, path, in, out)
	c.mu.Lock()
	c.lastErr = err
	c.mu.Unlock()
	return err
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.hc.Do(req)
	if err != nil {
		return &TransportError{Err: err}
	}
	defer resp.Body.Close()
	c.mu.Lock()
	c.lastContact = time.Now()
	c.mu.Unlock()

	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return &TransportError{Err: err}
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		var eb errorBody
		msg, code := strings.TrimSpace(string(data)), ""
		if json.Unmarshal(data, &eb) == nil && eb.Error != "" {
			msg, code = eb.Error, eb.Code
		}
		return &Error{Status: resp.StatusCode, Message: msg, Code: code}
	}
	if out == nil || len(bytes.TrimSpace(data)) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}
