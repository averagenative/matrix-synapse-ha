package etcdgw

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func enc(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// fake is an httptest server that records the paths and bodies it receives.
type fake struct {
	*httptest.Server
	mu     sync.Mutex
	hits   []string
	bodies []string
}

func newFake(t *testing.T, h func(w http.ResponseWriter, path string, body []byte)) *fake {
	t.Helper()
	f := &fake{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.hits = append(f.hits, r.URL.Path)
		f.bodies = append(f.bodies, string(b))
		f.mu.Unlock()
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		h(w, r.URL.Path, b)
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *fake) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.hits)
}

func (f *fake) lastBody() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bodies[len(f.bodies)-1]
}

func fixed(status int, body string) func(http.ResponseWriter, string, []byte) {
	return func(w http.ResponseWriter, _ string, _ []byte) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// deadURL returns a URL nothing listens on.
func deadURL(t *testing.T) string {
	t.Helper()
	s := httptest.NewServer(http.NotFoundHandler())
	u := s.URL
	s.Close()
	return u
}

func TestGetFound(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{"revision":"9"},"kvs":[{"key":"`+enc("a/b")+`","create_revision":"3","mod_revision":"7","version":"2","value":"`+enc("hello\x00world")+`"}],"count":"1"}`))
	c := New([]string{f.URL}, nil, time.Second)
	v, rev, found, err := c.Get(context.Background(), "a/b")
	if err != nil || !found || rev != 7 || string(v) != "hello\x00world" {
		t.Fatalf("Get = %q %d %v %v", v, rev, found, err)
	}
	var req map[string]any
	if err := json.Unmarshal([]byte(f.lastBody()), &req); err != nil {
		t.Fatal(err)
	}
	if req["key"] != enc("a/b") {
		t.Errorf("key = %v", req["key"])
	}
	if _, ok := req["serializable"]; ok {
		t.Error("read must be linearizable, serializable must not be set")
	}
	if f.hits[0] != "/v3/kv/range" {
		t.Errorf("path = %s", f.hits[0])
	}
}

func TestGetNotFound(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{"revision":"9"}}`))
	c := New([]string{f.URL}, nil, time.Second)
	v, rev, found, err := c.Get(context.Background(), "nope")
	if err != nil || found || rev != 0 || v != nil {
		t.Fatalf("Get = %q %d %v %v", v, rev, found, err)
	}
}

func TestGetEmptyValue(t *testing.T) {
	// etcd omits "value" for an empty value.
	f := newFake(t, fixed(200, `{"kvs":[{"key":"`+enc("k")+`","mod_revision":"12"}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	v, rev, found, err := c.Get(context.Background(), "k")
	if err != nil || !found || rev != 12 || len(v) != 0 {
		t.Fatalf("Get = %q %d %v %v", v, rev, found, err)
	}
}

func TestPutIfRevisionShape(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{"revision":"10"},"succeeded":true,"responses":[{"response_put":{}}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	ok, err := c.PutIfRevision(context.Background(), "lock", []byte("me"), 42)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if f.hits[0] != "/v3/kv/txn" {
		t.Errorf("path = %s", f.hits[0])
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(f.lastBody()), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"compare": []any{map[string]any{"key": enc("lock"), "result": "EQUAL", "target": "MOD", "mod_revision": "42"}},
		"success": []any{map[string]any{"request_put": map[string]any{"key": enc("lock"), "value": enc("me")}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("txn body\n got %v\nwant %v", got, want)
	}
}

func TestPutIfRevisionCreateUsesZero(t *testing.T) {
	f := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{f.URL}, nil, time.Second)
	if ok, err := c.PutIfRevision(context.Background(), "k", nil, 0); err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if !strings.Contains(f.lastBody(), `"mod_revision":"0"`) {
		t.Errorf("body = %s", f.lastBody())
	}
}

func TestPutIfRevisionConditionNotHeld(t *testing.T) {
	// etcd omits "succeeded" when it is false.
	f := newFake(t, fixed(200, `{"header":{"revision":"10"}}`))
	c := New([]string{f.URL}, nil, time.Second)
	ok, err := c.PutIfRevision(context.Background(), "k", []byte("v"), 5)
	if err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestFailoverOrderAndStickiness(t *testing.T) {
	bad := newFake(t, fixed(503, `{"error":"etcdserver: no leader","code":14,"message":"etcdserver: no leader"}`))
	good := newFake(t, fixed(200, `{"kvs":[{"mod_revision":"1","value":"`+enc("x")+`"}]}`))
	c := New([]string{deadURL(t), bad.URL, good.URL}, nil, time.Second)
	ctx := context.Background()
	if _, _, found, err := c.Get(ctx, "k"); err != nil || !found {
		t.Fatalf("first Get: %v %v", found, err)
	}
	if bad.count() != 1 || good.count() != 1 {
		t.Fatalf("hits bad=%d good=%d", bad.count(), good.count())
	}
	// Sticky: the next call goes straight to the endpoint that worked.
	if _, _, _, err := c.Get(ctx, "k"); err != nil {
		t.Fatal(err)
	}
	if bad.count() != 1 || good.count() != 2 {
		t.Fatalf("after second Get bad=%d good=%d", bad.count(), good.count())
	}
}

func TestAllFailNamesEveryEndpoint(t *testing.T) {
	a := deadURL(t)
	b := newFake(t, fixed(500, `{"message":"boom"}`))
	c := New([]string{a, b.URL}, nil, time.Second)
	_, _, _, err := c.Get(context.Background(), "k")
	if err == nil {
		t.Fatal("want error")
	}
	for _, s := range []string{a, b.URL, "boom"} {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("error %q does not mention %q", err, s)
		}
	}
}

func Test4xxIsNotRetried(t *testing.T) {
	first := newFake(t, fixed(400, `{"error":"etcdserver: key is not provided","code":3,"message":"etcdserver: key is not provided"}`))
	second := newFake(t, fixed(200, `{}`))
	c := New([]string{first.URL, second.URL}, nil, time.Second)
	_, _, _, err := c.Get(context.Background(), "k")
	if err == nil || !strings.Contains(err.Error(), "key is not provided") {
		t.Fatalf("err = %v", err)
	}
	if second.count() != 0 {
		t.Error("4xx was retried on another endpoint")
	}
}

func TestPutDialFailureFailsOver(t *testing.T) {
	good := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{deadURL(t), good.URL}, nil, time.Second)
	ok, err := c.PutIfRevision(context.Background(), "k", []byte("v"), 0)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestPutUnknownOutcomeIsNotRetried(t *testing.T) {
	// The server accepts the request and then drops the connection.
	drop := newFake(t, func(w http.ResponseWriter, _ string, _ []byte) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("no hijacker")
			return
		}
		conn, _, _ := hj.Hijack()
		_ = conn.Close()
	})
	second := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{drop.URL, second.URL}, nil, time.Second)
	ok, err := c.PutIfRevision(context.Background(), "k", []byte("v"), 3)
	if ok || err == nil || !strings.Contains(err.Error(), "outcome unknown") {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	if second.count() != 0 {
		t.Error("write was retried on another endpoint")
	}
}

func TestPut5xxIsUnknownOutcome(t *testing.T) {
	first := newFake(t, fixed(503, `{"message":"etcdserver: request timed out"}`))
	second := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{first.URL, second.URL}, nil, time.Second)
	_, err := c.PutIfRevision(context.Background(), "k", []byte("v"), 3)
	if err == nil || !strings.Contains(err.Error(), "outcome unknown") {
		t.Fatalf("err = %v", err)
	}
	if second.count() != 0 {
		t.Error("write was retried on another endpoint")
	}
}

func TestPutTimeoutIsUnknownOutcome(t *testing.T) {
	slow := newFake(t, func(w http.ResponseWriter, _ string, _ []byte) {
		time.Sleep(300 * time.Millisecond)
		_, _ = io.WriteString(w, `{"succeeded":true}`)
	})
	c := New([]string{slow.URL}, nil, 50*time.Millisecond)
	_, err := c.PutIfRevision(context.Background(), "k", []byte("v"), 0)
	if err == nil || !strings.Contains(err.Error(), "outcome unknown") {
		t.Fatalf("err = %v", err)
	}
}

func TestContextCancelled(t *testing.T) {
	f := newFake(t, fixed(200, `{}`))
	c := New([]string{f.URL}, nil, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, _, err := c.Get(ctx, "k"); err == nil {
		t.Fatal("want error")
	}
	if f.count() != 0 {
		t.Error("request sent with cancelled context")
	}
}

func TestMembers(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{},"members":[
		{"ID":"11111111111111111111","name":"a","peerURLs":["https://10.0.0.1:2380"],"clientURLs":["https://10.0.0.1:2379"]},
		{"ID":"22","name":"b","peerURLs":["https://10.0.0.2:2380"]}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	ms, err := c.Members(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []Member{
		{ID: "11111111111111111111", Name: "a", PeerURLs: []string{"https://10.0.0.1:2380"}, ClientURLs: []string{"https://10.0.0.1:2379"}},
		{ID: "22", Name: "b", PeerURLs: []string{"https://10.0.0.2:2380"}},
	}
	if !reflect.DeepEqual(ms, want) {
		t.Errorf("members\n got %+v\nwant %+v", ms, want)
	}
	if f.hits[0] != "/v3/cluster/member/list" {
		t.Errorf("path = %s", f.hits[0])
	}
}

const statusBody = `{"header":{"cluster_id":"1","member_id":"%s","revision":"5","raft_term":"4"},"version":"3.5.21","dbSize":"20480","leader":"%s","raftIndex":"10","raftTerm":"4"}`

func statusFake(t *testing.T, member, leader string) *fake {
	b := strings.Replace(strings.Replace(statusBody, "%s", member, 1), "%s", leader, 1)
	return newFake(t, fixed(200, b))
}

func TestStatusOneDown(t *testing.T) {
	a := statusFake(t, "100", "100")
	b := statusFake(t, "200", "100")
	dead := deadURL(t)
	c := New([]string{a.URL, dead, b.URL}, nil, time.Second)
	st := c.Status(context.Background())
	if len(st) != 3 {
		t.Fatalf("len = %d", len(st))
	}
	if !st[0].Reachable || !st[0].IsLeader || st[0].MemberID != "100" || st[0].LeaderID != "100" || st[0].RaftTerm != 4 || st[0].Version != "3.5.21" {
		t.Errorf("st[0] = %+v", st[0])
	}
	if st[1].Reachable || st[1].Err == "" || st[1].Endpoint != dead {
		t.Errorf("st[1] = %+v", st[1])
	}
	if !st[2].Reachable || st[2].IsLeader || st[2].MemberID != "200" {
		t.Errorf("st[2] = %+v", st[2])
	}
	q := Summarise(st)
	if q.Total != 3 || q.Healthy != 2 || !q.HasQuorum || q.Tolerates != 0 {
		t.Errorf("quorum = %+v", q)
	}
}

// A member on a slow link answers a status probe after the client's request
// timeout: it is reachable, not down.
func TestStatusOutlastsTheRequestTimeout(t *testing.T) {
	b := strings.Replace(strings.Replace(statusBody, "%s", "100", 1), "%s", "100", 1)
	slow := newFake(t, func(w http.ResponseWriter, _ string, _ []byte) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(200)
		_, _ = io.WriteString(w, b)
	})
	c := New([]string{slow.URL}, nil, 100*time.Millisecond)
	if st := c.Status(context.Background()); !st[0].Reachable {
		t.Fatalf("a member that answers after 300ms is reported unreachable: %+v", st[0])
	}
	// The caller's deadline still bounds it.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if st := c.Status(ctx); st[0].Reachable {
		t.Fatalf("the probe outlived its caller's deadline: %+v", st[0])
	}
	// Other requests keep the client's timeout.
	if _, _, _, err := c.Get(context.Background(), "k"); err == nil {
		t.Fatal("a read outlived the client's request timeout")
	}
}

func TestSummarise(t *testing.T) {
	ok := func(leader string) EndpointStatus { return EndpointStatus{Reachable: true, LeaderID: leader} }
	down := EndpointStatus{}
	tests := []struct {
		name string
		in   []EndpointStatus
		want Quorum
	}{
		{"3 of 3", []EndpointStatus{ok("1"), ok("1"), ok("1")}, Quorum{3, 3, true, 1}},
		{"2 of 3", []EndpointStatus{ok("1"), ok("1"), down}, Quorum{3, 2, true, 0}},
		{"1 of 3", []EndpointStatus{ok("1"), down, down}, Quorum{3, 1, false, 0}},
		{"0 of 3", []EndpointStatus{down, down, down}, Quorum{3, 0, false, 0}},
		{"disagree 2 vs 1", []EndpointStatus{ok("1"), ok("1"), ok("2")}, Quorum{3, 2, true, 0}},
		{"all disagree", []EndpointStatus{ok("1"), ok("2"), ok("3")}, Quorum{3, 1, false, 0}},
		{"no leader known", []EndpointStatus{ok("0"), ok(""), ok("1")}, Quorum{3, 1, false, 0}},
		{"empty", nil, Quorum{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Summarise(tt.in); got != tt.want {
				t.Errorf("got %+v want %+v", got, tt.want)
			}
		})
	}
}

func TestPutIfSeveralCompares(t *testing.T) {
	f := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{f.URL}, nil, time.Second)
	ok, err := c.PutIf(context.Background(), "rec", []byte("v"), ModIs("rec", 7), ValueIs("/service/c/leader", []byte("a")))
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	var got map[string]any
	if err := json.Unmarshal([]byte(f.lastBody()), &got); err != nil {
		t.Fatal(err)
	}
	want := []any{
		map[string]any{"key": enc("rec"), "result": "EQUAL", "target": "MOD", "mod_revision": "7"},
		map[string]any{"key": enc("/service/c/leader"), "result": "EQUAL", "target": "VALUE", "value": enc("a")},
	}
	if !reflect.DeepEqual(got["compare"], want) {
		t.Errorf("compare\n got %v\nwant %v", got["compare"], want)
	}
	if _, err := c.PutIf(context.Background(), "k", nil, Compare{Key: "k"}); err == nil {
		t.Error("a compare without a target must be refused")
	}
}

func TestPutIfNotRetriedAfterMaybeSent(t *testing.T) {
	first := newFake(t, fixed(503, `{"message":"etcdserver: request timed out"}`))
	second := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{first.URL, second.URL}, nil, time.Second)
	_, err := c.PutIf(context.Background(), "k", []byte("v"), ModIs("k", 0))
	if err == nil || !strings.Contains(err.Error(), "outcome unknown") || second.count() != 0 {
		t.Fatalf("err = %v, second endpoint hit %d times", err, second.count())
	}
}

func TestGetKeys(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{"revision":"20"},"succeeded":true,"responses":[`+
		`{"response_range":{"header":{},"kvs":[{"key":"`+enc("/synha/c/leader")+`","mod_revision":"11","value":"`+enc(`{"node":"a"}`)+`"}],"count":"1"}},`+
		`{"response_range":{"header":{},"kvs":[{"key":"`+enc("/service/c/leader")+`","mod_revision":"19","lease":"7587869","value":"`+enc("a")+`"}],"count":"1"}},`+
		`{"response_range":{"header":{}}}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	got, err := c.GetKeys(context.Background(), "/synha/c/leader", "/service/c/leader", "/missing")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || string(got["/synha/c/leader"].Value) != `{"node":"a"}` || got["/synha/c/leader"].ModRevision != 11 {
		t.Fatalf("got %+v", got)
	}
	if kv := got["/service/c/leader"]; string(kv.Value) != "a" || kv.Lease != 7587869 || kv.ModRevision != 19 {
		t.Fatalf("lock = %+v", kv)
	}
	var req struct {
		Compare []any `json:"compare"`
		Success []map[string]map[string]any
	}
	if err := json.Unmarshal([]byte(f.lastBody()), &req); err != nil {
		t.Fatal(err)
	}
	if len(req.Compare) != 0 || len(req.Success) != 3 || req.Success[1]["request_range"]["key"] != enc("/service/c/leader") {
		t.Fatalf("request = %s", f.lastBody())
	}
	if _, ok := req.Success[0]["request_range"]["serializable"]; ok {
		t.Error("the read must be linearizable")
	}
}

func TestGetKeysRetriesElsewhere(t *testing.T) {
	bad := newFake(t, fixed(503, `{"message":"etcdserver: no leader"}`))
	good := newFake(t, fixed(200, `{"succeeded":true,"responses":[{"response_range":{}}]}`))
	c := New([]string{bad.URL, good.URL}, nil, time.Second)
	got, err := c.GetKeys(context.Background(), "k")
	if err != nil || len(got) != 0 || good.count() != 1 {
		t.Fatalf("got %v err %v", got, err)
	}
}

func TestLeaseTimeToLive(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{},"ID":"7587869","TTL":"23","grantedTTL":"30"}`))
	c := New([]string{f.URL}, nil, time.Second)
	ttl, err := c.LeaseTimeToLive(context.Background(), 7587869)
	if err != nil || ttl != 23 {
		t.Fatalf("ttl %d err %v", ttl, err)
	}
	if f.hits[0] != "/v3/lease/timetolive" || !strings.Contains(f.lastBody(), `"ID":"7587869"`) {
		t.Fatalf("request %s %s", f.hits[0], f.lastBody())
	}
	for _, body := range []string{`{"ID":"1","TTL":"-1"}`} {
		f := newFake(t, fixed(200, body))
		if ttl, err := New([]string{f.URL}, nil, time.Second).LeaseTimeToLive(context.Background(), 1); err != nil || ttl != -1 {
			t.Fatalf("%s: ttl %d err %v", body, ttl, err)
		}
	}
	gone := newFake(t, fixed(404, `{"error":"etcdserver: requested lease not found","code":5,"message":"etcdserver: requested lease not found"}`))
	if ttl, err := New([]string{gone.URL}, nil, time.Second).LeaseTimeToLive(context.Background(), 1); err != nil || ttl != -1 {
		t.Fatalf("not found: ttl %d err %v", ttl, err)
	}
}

// A client told its cluster takes no answer from another: a read tries the
// next endpoint and fails with ClusterMismatchError when only other clusters
// answer; a write fails at once. The header and every status carry the ID.
func TestClusterID(t *testing.T) {
	txn := func(id string) func(http.ResponseWriter, string, []byte) {
		return fixed(200, `{"header":{"cluster_id":"`+id+`","member_id":"5","revision":"9"},"succeeded":true,"responses":[{"response_range":{"kvs":[]}}]}`)
	}
	other, mine := newFake(t, txn("222")), newFake(t, txn("111"))
	c := New([]string{other.URL, mine.URL}, nil, time.Second)
	ctx := context.Background()
	if _, h, err := c.GetKeysAt(ctx, "k"); err != nil || h.ClusterID != 222 || h.MemberID != 5 || h.Revision != 9 {
		t.Fatalf("header %+v, err %v", h, err)
	}
	if id, err := c.ClusterID(ctx); err != nil || id != 222 {
		t.Fatalf("ClusterID = %d, %v", id, err)
	}
	c.SetCluster(111)
	if _, h, err := c.GetKeysAt(ctx, "k"); err != nil || h.ClusterID != 111 {
		t.Fatalf("read did not move to the endpoint of cluster 111: %+v, %v", h, err)
	}
	c2 := New([]string{other.URL}, nil, time.Second)
	c2.SetCluster(111)
	var mm *ClusterMismatchError
	if _, _, err := c2.GetKeysAt(ctx, "k"); !errors.As(err, &mm) || mm.Got != 222 || mm.Want != 111 {
		t.Fatalf("read from another cluster only: %v", err)
	}
	if _, _, err := c2.PutIfAt(ctx, "k", []byte("v")); !errors.As(err, &mm) || !strings.Contains(err.Error(), "may have been applied") {
		t.Fatalf("write answered by another cluster: %v", err)
	}
	st := newFake(t, fixed(200, `{"header":{"cluster_id":"333","member_id":"7"},"leader":"7","version":"3.5.21"}`))
	if s := New([]string{st.URL}, nil, time.Second).Status(ctx); s[0].ClusterID != 333 {
		t.Fatalf("status %+v", s[0])
	}
}

// F4 of the third review (R5): a 1 s read with one hung member and one
// healthy member succeeds when each attempt gets half of it.
func TestShortReadTriesTwoMembers(t *testing.T) {
	hung := newFake(t, func(w http.ResponseWriter, _ string, _ []byte) { time.Sleep(3 * time.Second) })
	good := newFake(t, fixed(200, `{"succeeded":true,"responses":[{"response_range":{"kvs":[]}},{"response_range":{"kvs":[]}}]}`))
	c := New([]string{hung.URL, good.URL}, nil, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	if _, err := c.GetKeys(WithAttemptTimeout(ctx, 450*time.Millisecond), "/synha/synha/leader", "/service/synha/leader"); err != nil {
		t.Fatalf("a 1 s read with one hung member failed after %s: %v (healthy member hits: %d)",
			time.Since(start).Round(10*time.Millisecond), err, good.count())
	}
}
