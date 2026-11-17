// Package patroni talks to the REST API of a Patroni node and renders the patroni.yml that
// synha hands to the Patroni container.
//
// It was written against Patroni 4.1.5 (REST API as documented for 4.x). Older spellings that
// Patroni used before 4.0 ("master" for the primary role) are accepted.
package patroni

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const defaultTimeout = 5 * time.Second

// maxBody bounds how much of a response we read; Patroni documents are small.
const maxBody = 1 << 20

// Client talks to one Patroni node's REST API.
type Client struct {
	BaseURL  string       // e.g. "http://synapse-postgres:8008"
	Username string       // for the unsafe (POST) endpoints; "" means none
	Password string       //
	HTTP     *http.Client // nil means a client with a 5 second timeout
}

// APIError is returned when Patroni answers with an unexpected status code.
type APIError struct {
	Method  string
	Path    string
	Status  int
	Message string // Patroni's response body, trimmed
}

func (e *APIError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("patroni %s %s: HTTP %d", e.Method, e.Path, e.Status)
	}
	return fmt.Sprintf("patroni %s %s: HTTP %d: %s", e.Method, e.Path, e.Status, e.Message)
}

// NodeStatus is GET /patroni on this node.
type NodeStatus struct {
	Name     string
	Scope    string
	Role     string // as Patroni reports it: "primary" (older: "master"), "replica", "standby_leader", "uninitialized", ...
	State    string // "running", "stopped", "starting", "start failed", ...
	Timeline int64
	// WAL positions in bytes, -1 when Patroni does not report them.
	WALLocation, ReceivedLocation, ReplayedLocation int64
	Paused                                          bool
	PendingRestart                                  bool
	DCSLastSeen                                     int64 // unix seconds; 0 when not reported
	ServerVersion                                   int64
}

// IsPrimary reports whether Role means primary on any supported Patroni version.
func (s NodeStatus) IsPrimary() bool {
	return s.Role == "primary" || s.Role == "master"
}

// Member is one member in GET /cluster.
type Member struct {
	Name     string
	Role     string // "leader", "replica", "sync_standby", ...
	State    string
	Host     string
	Port     int
	APIURL   string
	Timeline int64
	LagBytes int64 // -1 when unknown or not a number (Patroni reports "unknown" as a string)
}

// Cluster is GET /cluster.
type Cluster struct {
	Members []Member
	Leader  string // name of the member whose role is leader, "" if none
	Paused  bool
}

func (c *Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: defaultTimeout}
}

func (c *Client) do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	var rdr io.Reader
	if body != nil {
		rdr = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, rdr)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// Credentials protect the unsafe endpoints only; never send them with reads.
	if method == http.MethodPost && c.Username != "" {
		req.SetBasicAuth(c.Username, c.Password)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, data, nil
}

func apiError(method, path string, status int, body []byte) *APIError {
	return &APIError{Method: method, Path: path, Status: status, Message: strings.TrimSpace(string(body))}
}

// Status returns GET /patroni.
func (c *Client) Status(ctx context.Context) (NodeStatus, error) {
	const path = "/patroni"
	status, body, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return NodeStatus{}, err
	}
	if status != http.StatusOK {
		return NodeStatus{}, apiError(http.MethodGet, path, status, body)
	}
	var raw struct {
		State          string `json:"state"`
		Role           string `json:"role"`
		ServerVersion  int64  `json:"server_version"`
		Timeline       int64  `json:"timeline"`
		Pause          bool   `json:"pause"`
		PendingRestart bool   `json:"pending_restart"`
		DCSLastSeen    int64  `json:"dcs_last_seen"`
		Xlog           struct {
			Location         *int64 `json:"location"`
			ReceivedLocation *int64 `json:"received_location"`
			ReplayedLocation *int64 `json:"replayed_location"`
		} `json:"xlog"`
		Patroni struct {
			Name  string `json:"name"`
			Scope string `json:"scope"`
		} `json:"patroni"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return NodeStatus{}, fmt.Errorf("patroni GET %s: bad JSON: %w", path, err)
	}
	return NodeStatus{
		Name:             raw.Patroni.Name,
		Scope:            raw.Patroni.Scope,
		Role:             raw.Role,
		State:            raw.State,
		Timeline:         raw.Timeline,
		WALLocation:      orMinusOne(raw.Xlog.Location),
		ReceivedLocation: orMinusOne(raw.Xlog.ReceivedLocation),
		ReplayedLocation: orMinusOne(raw.Xlog.ReplayedLocation),
		Paused:           raw.Pause,
		PendingRestart:   raw.PendingRestart,
		DCSLastSeen:      raw.DCSLastSeen,
		ServerVersion:    raw.ServerVersion,
	}, nil
}

func orMinusOne(p *int64) int64 {
	if p == nil {
		return -1
	}
	return *p
}

// HoldsLeaderLock reports whether this node currently holds the leader lock in the DCS:
// GET /leader answers 200 only then. A non-200 answer is (false, nil); only a failure to get
// any answer is an error.
func (c *Client) HoldsLeaderLock(ctx context.Context) (bool, error) {
	status, _, err := c.do(ctx, http.MethodGet, "/leader", nil)
	if err != nil {
		return false, err
	}
	return status == http.StatusOK, nil
}

// Cluster returns GET /cluster.
func (c *Client) Cluster(ctx context.Context) (Cluster, error) {
	const path = "/cluster"
	status, body, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return Cluster{}, err
	}
	if status != http.StatusOK {
		return Cluster{}, apiError(http.MethodGet, path, status, body)
	}
	var raw struct {
		Members []struct {
			Name     string          `json:"name"`
			Role     string          `json:"role"`
			State    string          `json:"state"`
			Host     string          `json:"host"`
			Port     int             `json:"port"`
			APIURL   string          `json:"api_url"`
			Timeline int64           `json:"timeline"`
			Lag      json.RawMessage `json:"lag"`
		} `json:"members"`
		Pause bool `json:"pause"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return Cluster{}, fmt.Errorf("patroni GET %s: bad JSON: %w", path, err)
	}
	out := Cluster{Paused: raw.Pause}
	for _, m := range raw.Members {
		mem := Member{
			Name: m.Name, Role: m.Role, State: m.State, Host: m.Host, Port: m.Port,
			APIURL: m.APIURL, Timeline: m.Timeline, LagBytes: parseLag(m.Lag),
		}
		if m.Role == "leader" && out.Leader == "" {
			out.Leader = m.Name
		}
		out.Members = append(out.Members, mem)
	}
	return out, nil
}

// parseLag turns Patroni's "lag" value into bytes: a JSON number is taken as is, anything
// else (the string "unknown", null, absent) is -1.
func parseLag(raw json.RawMessage) int64 {
	if len(raw) == 0 {
		return -1
	}
	var n json.Number
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&n); err != nil {
		return -1
	}
	v, err := strconv.ParseInt(n.String(), 10, 64)
	if err != nil || v < 0 {
		return -1
	}
	return v
}

// Switchover asks Patroni for a planned switchover from leader to candidate (POST /switchover).
func (c *Client) Switchover(ctx context.Context, leader, candidate string) error {
	if leader == "" {
		return errors.New("patroni switchover: leader is required")
	}
	req := map[string]string{"leader": leader}
	if candidate != "" {
		req["candidate"] = candidate
	}
	return c.post(ctx, "/switchover", req)
}

// Failover asks for a failover to candidate when there is no healthy leader (POST /failover).
func (c *Client) Failover(ctx context.Context, candidate string) error {
	if candidate == "" {
		return errors.New("patroni failover: candidate is required")
	}
	return c.post(ctx, "/failover", map[string]string{"candidate": candidate})
}

func (c *Client) post(ctx context.Context, path string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	status, resp, err := c.do(ctx, http.MethodPost, path, body)
	if err != nil {
		return err
	}
	if status >= 200 && status < 300 {
		return nil
	}
	return apiError(http.MethodPost, path, status, resp)
}
