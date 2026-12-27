package etcdgw

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// StatusDetail is one endpoint's full maintenance status, with what the
// health checks need beyond EndpointStatus.
type StatusDetail struct {
	EndpointStatus
	ClusterID   string        // header.cluster_id, decimal string; "" if unknown
	DBSize      int64         // dbSize: bytes of the backend database file
	DBSizeInUse int64         // dbSizeInUse: bytes in use (etcd 3.4+), 0 if absent
	Errors      []string      // the "errors" field (active alarms reported by this member, e.g. "NOSPACE")
	Date        time.Time     // the HTTP Date header of the reply, zero if absent or unparsable
	SentAt      time.Time     // local wall-clock time just before the request was sent
	RTT         time.Duration // time from sending to receiving the reply headers
	// RaftIndex is the member's committed raft index, RaftAppliedIndex the
	// index it has applied to its store; the gap shows a member that is
	// behind. IsLearner is true for a non-voting member.
	RaftIndex        uint64
	RaftAppliedIndex uint64
	IsLearner        bool
}

// StatusDetails asks every endpoint, in parallel, for its status. It never
// returns an error: an endpoint that does not answer has Reachable false and
// Err set. The result is in endpoint order.
func (c *Client) StatusDetails(ctx context.Context) []StatusDetail {
	out := make([]StatusDetail, len(c.endpoints))
	var wg sync.WaitGroup
	for i, ep := range c.endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = c.statusDetail(ctx, ep)
		}()
	}
	wg.Wait()
	return out
}

func (c *Client) statusDetail(ctx context.Context, ep string) StatusDetail {
	d := StatusDetail{EndpointStatus: EndpointStatus{Endpoint: ep}}
	rctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, ep+"/v3/maintenance/status", bytes.NewReader([]byte("{}")))
	if err != nil {
		d.Err = err.Error()
		return d
	}
	req.Header.Set("Content-Type", "application/json")
	d.SentAt = time.Now()
	res, err := c.hc.Do(req)
	d.RTT = time.Since(d.SentAt)
	if err != nil {
		d.Err = err.Error()
		return d
	}
	defer func() { _ = res.Body.Close() }()
	if t, err := http.ParseTime(res.Header.Get("Date")); err == nil {
		d.Date = t
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBody))
	if err != nil {
		d.Err = fmt.Sprintf("reading response: %v", err)
		return d
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		d.Err = (&apiError{res.StatusCode, describeBody(data)}).Error()
		return d
	}
	var r struct {
		Header struct {
			ClusterID juint `json:"cluster_id"`
			MemberID  juint `json:"member_id"`
			RaftTerm  juint `json:"raft_term"`
			RaftTerm2 juint `json:"raftTerm"`
		} `json:"header"`
		Version     string   `json:"version"`
		DBSize      jint     `json:"dbSize"`
		DBSizeInUse jint     `json:"dbSizeInUse"`
		Leader      juint    `json:"leader"`
		RaftTerm    juint    `json:"raftTerm"`
		RaftTerm2   juint    `json:"raft_term"`
		Errors      []string `json:"errors"`
		// The gateway uses camelCase; the snake_case spellings are accepted
		// too, as for raft_term.
		RaftIndex         juint `json:"raftIndex"`
		RaftIndex2        juint `json:"raft_index"`
		RaftAppliedIndex  juint `json:"raftAppliedIndex"`
		RaftAppliedIndex2 juint `json:"raft_applied_index"`
		IsLearner         bool  `json:"isLearner"`
		IsLearner2        bool  `json:"is_learner"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		d.Err = fmt.Sprintf("bad status response: %v", err)
		return d
	}
	d.Reachable = true
	d.MemberID = strconv.FormatUint(uint64(r.Header.MemberID), 10)
	d.LeaderID = strconv.FormatUint(uint64(r.Leader), 10)
	d.RaftTerm = uint64(max(r.RaftTerm, r.RaftTerm2, r.Header.RaftTerm, r.Header.RaftTerm2))
	d.Version = r.Version
	d.IsLeader = r.Leader != 0 && r.Leader == r.Header.MemberID
	if r.Header.ClusterID != 0 {
		d.ClusterID = strconv.FormatUint(uint64(r.Header.ClusterID), 10)
	}
	d.DBSize = int64(r.DBSize)
	d.DBSizeInUse = int64(r.DBSizeInUse)
	d.Errors = r.Errors
	d.RaftIndex = uint64(max(r.RaftIndex, r.RaftIndex2))
	d.RaftAppliedIndex = uint64(max(r.RaftAppliedIndex, r.RaftAppliedIndex2))
	d.IsLearner = r.IsLearner || r.IsLearner2
	return d
}

// VersionInfo is what one endpoint's GET /version says. The cluster version
// is what the etcd leader decided from the server versions it could read from
// every member; it stays at 3.0.0 when the leader cannot reach a member to ask
// it, even when that member runs 3.5 and the cluster has quorum. Patroni
// refuses to start on a cluster version below 3.1.
type VersionInfo struct {
	Endpoint string
	// Server is this member's own version ("3.5.37"), Cluster the cluster
	// version it reports ("3.0.0"). Both are empty when Err is set.
	Server, Cluster string
	Err             string
}

// ClusterVersions asks every endpoint, in parallel, for GET /version. It never
// returns an error: an endpoint that does not answer has Err set. The result
// is in endpoint order. The answer is the plain JSON that etcd serves outside
// the v3 gateway, {"etcdserver":"3.5.37","etcdcluster":"3.5.0"}.
func (c *Client) ClusterVersions(ctx context.Context) []VersionInfo {
	out := make([]VersionInfo, len(c.endpoints))
	var wg sync.WaitGroup
	for i, ep := range c.endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = c.versionInfo(ctx, ep)
		}()
	}
	wg.Wait()
	return out
}

func (c *Client) versionInfo(ctx context.Context, ep string) VersionInfo {
	v := VersionInfo{Endpoint: ep}
	rctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, ep+"/version", nil)
	if err != nil {
		v.Err = err.Error()
		return v
	}
	res, err := c.hc.Do(req)
	if err != nil {
		v.Err = err.Error()
		return v
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBody))
	if err != nil {
		v.Err = fmt.Sprintf("reading response: %v", err)
		return v
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		v.Err = (&apiError{res.StatusCode, describeBody(data)}).Error()
		return v
	}
	var r struct {
		Server   string `json:"etcdserver"`
		Cluster  string `json:"etcdcluster"`
		Cluster2 string `json:"cluster"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		v.Err = fmt.Sprintf("bad version response: %v", err)
		return v
	}
	v.Server = r.Server
	v.Cluster = r.Cluster
	if v.Cluster == "" {
		v.Cluster = r.Cluster2
	}
	return v
}

// The errors etcd gives for a refused or failed leader transfer. MoveLeader
// wraps them so a caller can tell them apart with errors.Is.
var (
	// ErrNotLeader means the member asked is not the leader.
	ErrNotLeader = errors.New("etcd member is not the leader")
	// ErrBadTransferee means the target member is unknown or a learner.
	ErrBadTransferee = errors.New("etcd leader transferee is unknown or a learner")
	// ErrTransferTimedOut means the transfer took too long and was given up.
	ErrTransferTimedOut = errors.New("etcd leader transfer timed out")
)

// MoveLeader asks the member at endpoint to hand its leadership to the member
// with ID targetID. It must be sent to the leader's own client URL, which the
// caller finds from StatusDetails (the endpoint whose MemberID equals its
// LeaderID): etcd answers only on the current leader and every other member
// refuses it, so MoveLeader never tries another endpoint. etcd returns once
// the target leads or the transfer timed out; raft aborts a transfer the
// target has not completed within one election timeout. A refusal or failure
// that etcd names is returned wrapping ErrNotLeader, ErrBadTransferee or
// ErrTransferTimedOut.
//
// The call is bounded by the time left until ctx's deadline, or by the
// client's timeout when ctx has none.
func (c *Client) MoveLeader(ctx context.Context, endpoint string, targetID uint64) error {
	return c.moveLeaderVia(ctx, c.hc, strings.TrimRight(endpoint, "/"), targetID)
}

// moveLeaderVia is MoveLeader over the HTTP client hc.
func (c *Client) moveLeaderVia(ctx context.Context, hc *http.Client, endpoint string, targetID uint64) error {
	timeout := c.timeout
	if dl, ok := ctx.Deadline(); ok {
		timeout = time.Until(dl)
	}
	body := []byte(`{"targetID":"` + strconv.FormatUint(targetID, 10) + `"}`)
	_, _, _, err := postVia(ctx, hc, timeout, 0, endpoint, "/v3/maintenance/transfer-leadership", body)
	if err == nil {
		return nil
	}
	// Match on the message so a gateway prefix does not matter.
	var ae *apiError
	if errors.As(err, &ae) {
		switch {
		case strings.Contains(ae.msg, "etcdserver: not leader"):
			return fmt.Errorf("etcd %s: %w (%s)", endpoint, ErrNotLeader, ae.msg)
		case strings.Contains(ae.msg, "etcdserver: bad leader transferee"):
			return fmt.Errorf("etcd %s: %w (%s)", endpoint, ErrBadTransferee, ae.msg)
		case strings.Contains(ae.msg, "etcdserver: request timed out, leader transfer took too long"):
			return fmt.Errorf("etcd %s: %w (%s)", endpoint, ErrTransferTimedOut, ae.msg)
		}
	}
	return fmt.Errorf("etcd %s: moving leader to %d: %w", endpoint, targetID, err)
}

// Alarm is one active etcd alarm.
type Alarm struct {
	MemberID string // decimal string
	Type     string // "NOSPACE", "CORRUPT", ...
}

// Alarms lists the cluster's active alarms (POST /v3/maintenance/alarm with action GET).
func (c *Client) Alarms(ctx context.Context) ([]Alarm, error) {
	data, err := c.do(ctx, "/v3/maintenance/alarm", []byte(`{"action":"GET"}`), true)
	if err != nil {
		return nil, err
	}
	var r struct {
		Alarms []struct {
			MemberID  juint           `json:"memberID"`
			MemberID2 juint           `json:"member_id"`
			Alarm     json.RawMessage `json:"alarm"`
		} `json:"alarms"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("etcd alarm list: bad response: %w", err)
	}
	var out []Alarm
	for _, a := range r.Alarms {
		id := a.MemberID
		if id == 0 {
			id = a.MemberID2
		}
		out = append(out, Alarm{MemberID: strconv.FormatUint(uint64(id), 10), Type: alarmType(a.Alarm)})
	}
	return out, nil
}

// alarmType turns the alarm field, a name or an enum number, into a name.
func alarmType(raw json.RawMessage) string {
	s := strings.TrimSpace(string(raw))
	if strings.HasPrefix(s, `"`) {
		var name string
		if json.Unmarshal(raw, &name) == nil {
			if n, err := strconv.Atoi(name); err == nil {
				return alarmName(n)
			}
			return name
		}
	}
	if n, err := strconv.Atoi(s); err == nil {
		return alarmName(n)
	}
	return s
}

func alarmName(n int) string {
	switch n {
	case 0:
		return "NONE"
	case 1:
		return "NOSPACE"
	case 2:
		return "CORRUPT"
	}
	return "UNKNOWN(" + strconv.Itoa(n) + ")"
}

// PrefixKV is one key with its value, as GetPrefix returns it. (The name KV is
// already taken in this package by the value type GetKeys returns.)
type PrefixKV struct {
	Key         string
	Value       []byte
	ModRevision int64
}

// prefixEnd returns the range end that covers every key starting with prefix,
// like etcd's clientv3.GetPrefixRangeEnd.
func prefixEnd(prefix string) string {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return string(end[:i+1])
		}
	}
	return "\x00"
}

// GetPrefix reads every key that starts with prefix (linearizable), sorted by key.
func (c *Client) GetPrefix(ctx context.Context, prefix string) ([]PrefixKV, error) {
	reqBody, err := json.Marshal(map[string]any{
		"key":       b64([]byte(prefix)),
		"range_end": b64([]byte(prefixEnd(prefix))),
	})
	if err != nil {
		return nil, err
	}
	data, err := c.do(ctx, "/v3/kv/range", reqBody, true)
	if err != nil {
		return nil, err
	}
	var r struct {
		KVs []wireKV `json:"kvs"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("etcd range: bad response: %w", err)
	}
	out := make([]PrefixKV, 0, len(r.KVs))
	for _, w := range r.KVs {
		k, kv, err := w.decode()
		if err != nil {
			return nil, fmt.Errorf("etcd range: %w", err)
		}
		out = append(out, PrefixKV{Key: k, Value: kv.Value, ModRevision: kv.ModRevision})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

// Put writes key=value unconditionally. Not retried on another endpoint once it may have been sent (like PutIfRevision).
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	reqBody, err := json.Marshal(map[string]any{"key": b64([]byte(key)), "value": b64(value)})
	if err != nil {
		return err
	}
	_, err = c.do(ctx, "/v3/kv/put", reqBody, false)
	return err
}

// PutIfAbsent writes key=value in one transaction only if key and every key in mustNotExist
// do not exist (compare CREATE revision == 0 for each). ok is false when a compare failed.
func (c *Client) PutIfAbsent(ctx context.Context, key string, value []byte, mustNotExist ...string) (ok bool, err error) {
	keys := append([]string{key}, mustNotExist...)
	cmps := make([]any, 0, len(keys))
	for _, k := range keys {
		cmps = append(cmps, map[string]any{
			"key": b64([]byte(k)), "result": "EQUAL", "target": "CREATE", "create_revision": "0",
		})
	}
	reqBody, err := json.Marshal(map[string]any{
		"compare": cmps,
		"success": []any{map[string]any{
			"request_put": map[string]any{"key": b64([]byte(key)), "value": b64(value)},
		}},
	})
	if err != nil {
		return false, err
	}
	data, err := c.do(ctx, "/v3/kv/txn", reqBody, false)
	if err != nil {
		return false, err
	}
	var r struct {
		Succeeded bool `json:"succeeded"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return false, fmt.Errorf("etcd txn: bad response, outcome unknown (re-read the key): %w", err)
	}
	return r.Succeeded, nil
}

// PutIfModRevisions writes key=value in one transaction only if every key in
// revs still has the given mod revision; 0 means the key must not exist (etcd
// compares an absent key's revision as 0). ok is false when a compare failed.
// Like PutIfRevision it is not retried on another endpoint once it may have
// been sent.
func (c *Client) PutIfModRevisions(ctx context.Context, key string, value []byte, revs map[string]int64) (ok bool, err error) {
	keys := make([]string, 0, len(revs))
	for k := range revs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	cmps := make([]any, 0, len(keys))
	for _, k := range keys {
		cmps = append(cmps, map[string]any{
			"key": b64([]byte(k)), "result": "EQUAL", "target": "MOD", "mod_revision": strconv.FormatInt(revs[k], 10),
		})
	}
	reqBody, err := json.Marshal(map[string]any{
		"compare": cmps,
		"success": []any{map[string]any{
			"request_put": map[string]any{"key": b64([]byte(key)), "value": b64(value)},
		}},
	})
	if err != nil {
		return false, err
	}
	data, err := c.do(ctx, "/v3/kv/txn", reqBody, false)
	if err != nil {
		return false, err
	}
	var r struct {
		Succeeded bool `json:"succeeded"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return false, fmt.Errorf("etcd txn: bad response, outcome unknown (re-read the key): %w", err)
	}
	return r.Succeeded, nil
}

// DeleteIfModRevisions removes key in one transaction only if every key in
// revs still has the given mod revision (0: absent). ok is false when a
// compare failed.
func (c *Client) DeleteIfModRevisions(ctx context.Context, key string, revs map[string]int64) (ok bool, err error) {
	keys := make([]string, 0, len(revs))
	for k := range revs {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	cmps := make([]any, 0, len(keys))
	for _, k := range keys {
		cmps = append(cmps, map[string]any{
			"key": b64([]byte(k)), "result": "EQUAL", "target": "MOD", "mod_revision": strconv.FormatInt(revs[k], 10),
		})
	}
	reqBody, err := json.Marshal(map[string]any{
		"compare": cmps,
		"success": []any{map[string]any{"request_delete_range": map[string]any{"key": b64([]byte(key))}}},
	})
	if err != nil {
		return false, err
	}
	data, err := c.do(ctx, "/v3/kv/txn", reqBody, false)
	if err != nil {
		return false, err
	}
	var r struct {
		Succeeded bool `json:"succeeded"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return false, fmt.Errorf("etcd txn: bad response, outcome unknown (re-read the key): %w", err)
	}
	return r.Succeeded, nil
}

// Delete removes key. deleted reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (deleted bool, err error) {
	reqBody, err := json.Marshal(map[string]any{"key": b64([]byte(key))})
	if err != nil {
		return false, err
	}
	data, err := c.do(ctx, "/v3/kv/deleterange", reqBody, false)
	if err != nil {
		return false, err
	}
	var r struct {
		Deleted jint `json:"deleted"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return false, fmt.Errorf("etcd deleterange: bad response, outcome unknown (re-read the key): %w", err)
	}
	return r.Deleted > 0, nil
}

// wireMember is a member as the gateway renders it, in either spelling.
type wireMember struct {
	ID          string   `json:"ID"`
	Name        string   `json:"name"`
	PeerURLs    []string `json:"peerURLs"`
	ClientURLs  []string `json:"clientURLs"`
	PeerURLs2   []string `json:"peer_urls"`
	ClientURLs2 []string `json:"client_urls"`
}

func (m wireMember) member() Member {
	mm := Member{ID: m.ID, Name: m.Name, PeerURLs: m.PeerURLs, ClientURLs: m.ClientURLs}
	if mm.PeerURLs == nil {
		mm.PeerURLs = m.PeerURLs2
	}
	if mm.ClientURLs == nil {
		mm.ClientURLs = m.ClientURLs2
	}
	return mm
}

func parseMembers(ms []wireMember) []Member {
	out := make([]Member, 0, len(ms))
	for _, m := range ms {
		out = append(out, m.member())
	}
	return out
}

// MemberAdd adds a member with the given peer URLs. It returns the new member
// (Name is empty until it starts) and the cluster's member list afterwards.
func (c *Client) MemberAdd(ctx context.Context, peerURLs []string) (Member, []Member, error) {
	if peerURLs == nil {
		peerURLs = []string{}
	}
	reqBody, err := json.Marshal(map[string]any{"peerURLs": peerURLs})
	if err != nil {
		return Member{}, nil, err
	}
	data, err := c.do(ctx, "/v3/cluster/member/add", reqBody, false)
	if err != nil {
		return Member{}, nil, err
	}
	var r struct {
		Member  wireMember   `json:"member"`
		Members []wireMember `json:"members"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return Member{}, nil, fmt.Errorf("etcd member add: bad response, outcome unknown (list the members): %w", err)
	}
	return r.Member.member(), parseMembers(r.Members), nil
}

// unhealthyCluster is etcd's ErrUnhealthy.
const unhealthyCluster = "etcdserver: unhealthy cluster"

// UnhealthyCluster reports whether err is etcd's refusal "etcdserver:
// unhealthy cluster" (gRPC Unavailable, HTTP 503 from the gateway). etcd 3.5
// gives it to a member add when the member that took the request has not
// been connected for HealthInterval (5 s) to a quorum of the voting members
// counted with the new one (mayAddMember, the strict reconfiguration
// check), before it proposes the change: such an add was not applied, and
// the same request succeeds once those connections have lasted 5 s. The
// check is the member's own: another member whose connections have lasted
// may accept the same add at once. (It gives it to a member removal that
// would leave too few connected members too, also before proposing.) The
// client reports this answer as NotApplied and does not send the request to
// another endpoint by itself.
func UnhealthyCluster(err error) bool {
	var ae *apiError
	return errors.As(err, &ae) && ae.status == http.StatusServiceUnavailable && ae.msg == unhealthyCluster
}

// MemberRemove removes the member with the given ID (decimal string, as Members returns it)
// and returns the member list afterwards.
func (c *Client) MemberRemove(ctx context.Context, id string) ([]Member, error) {
	reqBody, err := json.Marshal(map[string]any{"ID": id})
	if err != nil {
		return nil, err
	}
	data, err := c.do(ctx, "/v3/cluster/member/remove", reqBody, false)
	if err != nil {
		return nil, err
	}
	var r struct {
		Members []wireMember `json:"members"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("etcd member remove: bad response, outcome unknown (list the members): %w", err)
	}
	return parseMembers(r.Members), nil
}
