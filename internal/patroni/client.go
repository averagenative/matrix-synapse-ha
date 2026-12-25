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

// defaultTimeout bounds a request whose context has no deadline. The HTTP client itself has
// no overall timeout: a switchover blocks for up to 2 x max(10 s, loop_wait) in Patroni, so
// the caller's context is what bounds a request.
const defaultTimeout = 5 * time.Second

// maxBody bounds how much of a response we read; Patroni documents are small.
const maxBody = 1 << 20

// Client talks to one Patroni node's REST API.
type Client struct {
	BaseURL  string       // e.g. "http://synapse-postgres:8008"
	Username string       // for the unsafe (POST) endpoints; "" means none
	Password string       //
	HTTP     *http.Client // nil means http.DefaultClient's transport; requests are bounded by their context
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
	// WatchdogFailed is Patroni's report that its watchdog device is unhealthy.
	WatchdogFailed bool
	// ClusterUnlocked is set when Patroni's last view of the store had no member holding the
	// leader lock.
	ClusterUnlocked bool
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

var defaultHTTP = &http.Client{}

func (c *Client) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return defaultHTTP
}

func (c *Client) do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
		defer cancel()
	}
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
	if method != http.MethodGet && c.Username != "" {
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
	return parseNodeStatus(path, body)
}

// parseNodeStatus reads the status document that GET /patroni, /leader and the other health
// endpoints return.
func parseNodeStatus(path string, body []byte) (NodeStatus, error) {
	var raw struct {
		State          string `json:"state"`
		Role           string `json:"role"`
		ServerVersion  int64  `json:"server_version"`
		Timeline       int64  `json:"timeline"`
		Pause          bool   `json:"pause"`
		PendingRestart bool   `json:"pending_restart"`
		DCSLastSeen    int64  `json:"dcs_last_seen"`
		WatchdogFailed bool   `json:"watchdog_failed"`
		Unlocked       bool   `json:"cluster_unlocked"`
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
		WatchdogFailed:   raw.WatchdogFailed,
		ClusterUnlocked:  raw.Unlocked,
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

// LeaderAnswer is one GET /leader: whether Patroni answers that this node holds the leader
// lock (HTTP 200) and the node's status, which Patroni sends with either answer.
type LeaderAnswer struct {
	Holds  bool
	Status NodeStatus
}

// Leader asks GET /leader. Patroni answers 200 when this node holds the leader lock and 503
// otherwise, with the node's status document in both cases, so one request carries the lock
// answer and the role and state it goes with. Any other answer, or a body that is not a
// status document, is an error: it is no answer about the lock.
func (c *Client) Leader(ctx context.Context) (LeaderAnswer, error) {
	const path = "/leader"
	status, body, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return LeaderAnswer{}, err
	}
	if status != http.StatusOK && status != http.StatusServiceUnavailable {
		return LeaderAnswer{}, apiError(http.MethodGet, path, status, body)
	}
	st, err := parseNodeStatus(path, body)
	if err != nil {
		return LeaderAnswer{}, err
	}
	if st.Name == "" || st.State == "" {
		return LeaderAnswer{}, fmt.Errorf("patroni GET %s: HTTP %d without a status document: %s", path, status, trimBody(body))
	}
	return LeaderAnswer{Holds: status == http.StatusOK, Status: st}, nil
}

func trimBody(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 200 {
		s = s[:200] + "..."
	}
	return s
}

// DynamicConfig is the part of Patroni's dynamic configuration (GET /config) that synha
// sets and checks. Fields Patroni does not report are left at their zero value and listed
// in Missing.
type DynamicConfig struct {
	TTL, LoopWait, RetryTimeout int // seconds
	MaximumLagOnFailover        int64
	SynchronousMode             bool
	// CheckTimeline is check_timeline: a replica behind the cluster's timeline does not
	// take the lock in a leader race (design D49).
	CheckTimeline bool
	Paused        bool
	// Missing names the fields above that the document did not have.
	Missing []string
	// Parameters is postgresql.parameters, each value as its text: a JSON string as it is,
	// a number or a boolean as written. Nil when the document has none.
	Parameters map[string]string
	// ParametersErr says why postgresql.parameters could not be read; the other fields are
	// read all the same.
	ParametersErr error
}

// parameters reads postgresql.parameters from a /config document.
func parameters(raw map[string]json.RawMessage) (map[string]string, error) {
	pg, ok := raw["postgresql"]
	if !ok || string(pg) == "null" {
		return nil, nil
	}
	var section map[string]json.RawMessage
	if err := json.Unmarshal(pg, &section); err != nil {
		return nil, fmt.Errorf("postgresql is not an object: %w", err)
	}
	ps, ok := section["parameters"]
	if !ok || string(ps) == "null" {
		return nil, nil
	}
	var vals map[string]json.RawMessage
	if err := json.Unmarshal(ps, &vals); err != nil {
		return nil, fmt.Errorf("postgresql.parameters is not an object: %w", err)
	}
	out := make(map[string]string, len(vals))
	for k, v := range vals {
		v = bytes.TrimSpace(v)
		switch {
		case string(v) == "null":
			continue
		case len(v) > 0 && v[0] == '"':
			var s string
			if err := json.Unmarshal(v, &s); err != nil {
				return nil, fmt.Errorf("postgresql.parameters.%s: %w", k, err)
			}
			out[k] = s
		default:
			out[k] = string(v)
		}
	}
	return out, nil
}

// Config returns Patroni's dynamic configuration as stored in the DCS (GET /config).
func (c *Client) Config(ctx context.Context) (DynamicConfig, error) {
	const path = "/config"
	status, body, err := c.do(ctx, http.MethodGet, path, nil)
	if err != nil {
		return DynamicConfig{}, err
	}
	if status != http.StatusOK {
		return DynamicConfig{}, apiError(http.MethodGet, path, status, body)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return DynamicConfig{}, fmt.Errorf("patroni GET %s: bad JSON: %w", path, err)
	}
	var out DynamicConfig
	num := func(k string) int64 {
		v, ok := raw[k]
		if !ok {
			out.Missing = append(out.Missing, k)
			return 0
		}
		// Patroni accepts and keeps numbers given as strings.
		var n json.Number
		dec := json.NewDecoder(bytes.NewReader(bytes.Trim(v, `"`)))
		dec.UseNumber()
		if dec.Decode(&n) != nil {
			out.Missing = append(out.Missing, k)
			return 0
		}
		i, err := n.Int64()
		if err != nil {
			f, ferr := n.Float64()
			if ferr != nil {
				out.Missing = append(out.Missing, k)
				return 0
			}
			i = int64(f)
		}
		return i
	}
	flag := func(k string, required bool) bool {
		v, ok := raw[k]
		if !ok {
			if required {
				out.Missing = append(out.Missing, k)
			}
			return false
		}
		var b bool
		if json.Unmarshal(v, &b) == nil {
			return b
		}
		var s string
		if json.Unmarshal(v, &s) == nil {
			switch strings.ToLower(s) {
			case "true", "on", "yes", "1":
				return true
			}
		}
		return false
	}
	out.TTL, out.LoopWait, out.RetryTimeout = int(num("ttl")), int(num("loop_wait")), int(num("retry_timeout"))
	out.MaximumLagOnFailover = num("maximum_lag_on_failover")
	out.SynchronousMode = flag("synchronous_mode", true)
	out.CheckTimeline = flag("check_timeline", true)
	out.Paused = flag("pause", false)
	out.Parameters, out.ParametersErr = parameters(raw)
	return out, nil
}

// PatchConfig changes Patroni's dynamic configuration (PATCH /config); patch holds only the
// keys to change.
func (c *Client) PatchConfig(ctx context.Context, patch map[string]any) error {
	body, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	status, resp, err := c.do(ctx, http.MethodPatch, "/config", body)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return apiError(http.MethodPatch, "/config", status, resp)
	}
	return nil
}

// Reinitialize asks this node's Patroni to rebuild its replica from the leader
// (POST /reinitialize). force cancels a task Patroni is already running.
func (c *Client) Reinitialize(ctx context.Context, force bool) error {
	return c.post(ctx, "/reinitialize", map[string]bool{"force": force})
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
