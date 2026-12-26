package etcdgw

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func decodeBody(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatalf("bad request body %q: %v", s, err)
	}
	return m
}

func TestStatusDetails(t *testing.T) {
	f := newFake(t, func(w http.ResponseWriter, _ string, _ []byte) {
		w.Header().Set("Date", "Mon, 02 Jan 2006 15:04:05 GMT")
		_, _ = w.Write([]byte(`{"header":{"cluster_id":"111","member_id":"7","raft_term":"4"},"version":"3.5.21","dbSize":"20480","leader":"7","raftTerm":"4","errors":["NOSPACE"],"dbSizeInUse":16384,"raftIndex":"90","raftAppliedIndex":"88","isLearner":true}`))
	})
	dead := deadURL(t)
	c := New([]string{f.URL, dead}, nil, time.Second)
	got := c.StatusDetails(context.Background())
	if len(got) != 2 {
		t.Fatalf("len = %d", len(got))
	}
	d := got[0]
	if !d.Reachable || d.Endpoint != f.URL || d.ClusterID != "111" || d.MemberID != "7" || !d.IsLeader ||
		d.RaftTerm != 4 || d.Version != "3.5.21" || d.DBSize != 20480 || d.DBSizeInUse != 16384 ||
		d.RaftIndex != 90 || d.RaftAppliedIndex != 88 || !d.IsLearner ||
		!reflect.DeepEqual(d.Errors, []string{"NOSPACE"}) {
		t.Errorf("detail = %+v", d)
	}
	if want := time.Date(2006, 1, 2, 15, 4, 5, 0, time.UTC); !d.Date.Equal(want) {
		t.Errorf("Date = %v", d.Date)
	}
	if d.SentAt.IsZero() || d.RTT <= 0 {
		t.Errorf("SentAt=%v RTT=%v", d.SentAt, d.RTT)
	}
	if got[1].Reachable || got[1].Err == "" || got[1].Endpoint != dead {
		t.Errorf("dead = %+v", got[1])
	}
}

func TestStatusDetailsSnakeCase(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{"member_id":"7"},"leader":"7","raft_index":"123","raft_applied_index":"120","is_learner":true}`))
	d := New([]string{f.URL}, nil, time.Second).StatusDetails(context.Background())[0]
	if !d.Reachable || d.RaftIndex != 123 || d.RaftAppliedIndex != 120 || !d.IsLearner {
		t.Errorf("detail = %+v", d)
	}
}

func TestMoveLeaderRequest(t *testing.T) {
	f := newFake(t, func(w http.ResponseWriter, _ string, _ []byte) { _, _ = w.Write([]byte(`{"header":{}}`)) })
	c := New([]string{f.URL}, nil, time.Second)
	// A trailing slash is trimmed; the ID is above 2^53 to prove it stays exact.
	if err := c.MoveLeader(context.Background(), f.URL+"/", 18446744073709551615); err != nil {
		t.Fatal(err)
	}
	if f.count() != 1 || f.hits[0] != "/v3/maintenance/transfer-leadership" {
		t.Errorf("hits = %v", f.hits)
	}
	// The fake fails the test on any method but POST.
	if got := decodeBody(t, f.lastBody()); len(got) != 1 || got["targetID"] != "18446744073709551615" {
		t.Errorf("body = %s", f.lastBody())
	}
}

func TestMoveLeaderSentinels(t *testing.T) {
	sentinels := []error{ErrNotLeader, ErrBadTransferee, ErrTransferTimedOut}
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
	}{
		{"not leader", 400, `{"error":"etcdserver: not leader","code":9,"message":"etcdserver: not leader"}`, ErrNotLeader},
		{"bad transferee", 400, `{"error":"etcdserver: bad leader transferee","code":9,"message":"etcdserver: bad leader transferee"}`, ErrBadTransferee},
		{"timed out", 503, `{"error":"etcdserver: request timed out, leader transfer took too long","code":14,"message":"etcdserver: request timed out, leader transfer took too long"}`, ErrTransferTimedOut},
		{"gateway prefix", 400, `{"code":9,"message":"rpc error: code = FailedPrecondition desc = etcdserver: not leader"}`, ErrNotLeader},
		{"other 500", 500, `{"error":"boom","code":2,"message":"boom"}`, nil},
		{"other 400", 400, `{"error":"etcdserver: some other failure","code":9,"message":"etcdserver: some other failure"}`, nil},
		{"not json", 502, `bad gateway`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(t, fixed(tc.status, tc.body))
			err := New([]string{f.URL}, nil, time.Second).MoveLeader(context.Background(), f.URL, 5)
			if err == nil {
				t.Fatal("no error")
			}
			if !strings.Contains(err.Error(), f.URL) {
				t.Errorf("error %q lacks the endpoint", err)
			}
			for _, s := range sentinels {
				if got, want := errors.Is(err, s), tc.want != nil && errors.Is(tc.want, s); got != want {
					t.Errorf("errors.Is(%q, %v) = %v, want %v", err, s, got, want)
				}
			}
		})
	}
}

func TestMoveLeaderDeadline(t *testing.T) {
	release := make(chan struct{})
	f := newFake(t, func(w http.ResponseWriter, _ string, _ []byte) {
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
	})
	// Runs before the server's Close (cleanups are last in, first out), so
	// the sleeping handler does not hold Close up.
	t.Cleanup(func() { close(release) })
	// The client's own timeout is long; only the context's deadline is short.
	c := New([]string{f.URL}, nil, 30*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := c.MoveLeader(ctx, f.URL, 5)
	if err == nil {
		t.Fatal("no error")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("took %v, want about the 200ms deadline", took)
	}
}

func TestMoveLeaderOnlyGivenEndpoint(t *testing.T) {
	a := newFake(t, fixed(200, `{"header":{}}`))
	b := newFake(t, fixed(200, `{"header":{}}`))
	c := New([]string{a.URL, b.URL}, nil, time.Second)
	// Neither a success nor a failure on the given endpoint may touch the other.
	if err := c.MoveLeader(context.Background(), b.URL, 5); err != nil {
		t.Fatal(err)
	}
	if a.count() != 0 || b.count() != 1 {
		t.Errorf("hits: a=%d b=%d, want 0 and 1", a.count(), b.count())
	}
	bad := newFake(t, fixed(500, `{"message":"boom"}`))
	c = New([]string{bad.URL, b.URL}, nil, time.Second)
	if err := c.MoveLeader(context.Background(), bad.URL, 5); err == nil {
		t.Fatal("no error")
	}
	if bad.count() != 1 || b.count() != 1 {
		t.Errorf("hits: bad=%d b=%d, want 1 and 1", bad.count(), b.count())
	}
}

func TestAlarms(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{},"alarms":[{"memberID":"12","alarm":"NOSPACE"},{"memberID":"13","alarm":2},{"memberID":"14","alarm":"1"}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	got, err := c.Alarms(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []Alarm{{"12", "NOSPACE"}, {"13", "CORRUPT"}, {"14", "NOSPACE"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("alarms = %+v", got)
	}
	if f.hits[0] != "/v3/maintenance/alarm" || decodeBody(t, f.lastBody())["action"] != "GET" {
		t.Errorf("request %s %s", f.hits[0], f.lastBody())
	}
}

func TestAlarmsNone(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{"cluster_id":"1"}}`))
	c := New([]string{f.URL}, nil, time.Second)
	got, err := c.Alarms(context.Background())
	if err != nil || len(got) != 0 {
		t.Fatalf("got %+v err %v", got, err)
	}
}

func TestPrefixEnd(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"a/b/", "a/b0"},
		{"a\xff", "b"},
		{"a\xff\xff", "b"},
		{"\xff\xff", "\x00"},
		{"", "\x00"},
	} {
		if got := prefixEnd(tc.in); got != tc.want {
			t.Errorf("prefixEnd(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestGetPrefix(t *testing.T) {
	f := newFake(t, fixed(200, `{"kvs":[{"key":"`+enc("p/b")+`","value":"`+enc("two")+`","mod_revision":"5"},{"key":"`+enc("p/a")+`","value":"`+enc("one\x00")+`","mod_revision":"3"}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	got, err := c.GetPrefix(context.Background(), "p/")
	if err != nil {
		t.Fatal(err)
	}
	want := []PrefixKV{{"p/a", []byte("one\x00"), 3}, {"p/b", []byte("two"), 5}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v", got)
	}
	req := decodeBody(t, f.lastBody())
	if req["key"] != enc("p/") || req["range_end"] != enc("p0") {
		t.Errorf("request = %v", req)
	}
	if _, ok := req["serializable"]; ok {
		t.Error("must be linearizable")
	}

	if _, err := c.GetPrefix(context.Background(), "a\xff"); err != nil {
		t.Fatal(err)
	}
	if req := decodeBody(t, f.lastBody()); req["range_end"] != enc("b") {
		t.Errorf("0xff request = %v", req)
	}
}

func TestPut(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{}}`))
	c := New([]string{f.URL}, nil, time.Second)
	if err := c.Put(context.Background(), "k", []byte("v")); err != nil {
		t.Fatal(err)
	}
	req := decodeBody(t, f.lastBody())
	if f.hits[0] != "/v3/kv/put" || req["key"] != enc("k") || req["value"] != enc("v") {
		t.Errorf("%s %v", f.hits[0], req)
	}
}

func TestPutNotRetriedAfterSend(t *testing.T) {
	bad := newFake(t, fixed(500, `{"message":"boom"}`))
	good := newFake(t, fixed(200, `{}`))
	c := New([]string{bad.URL, good.URL}, nil, time.Second)
	if err := c.Put(context.Background(), "k", nil); err == nil {
		t.Fatal("want error")
	}
	if good.count() != 0 {
		t.Error("write was retried on another endpoint")
	}
}

func TestPutIfAbsent(t *testing.T) {
	f := newFake(t, fixed(200, `{"succeeded":true}`))
	c := New([]string{f.URL}, nil, time.Second)
	ok, err := c.PutIfAbsent(context.Background(), "a", []byte("v"), "b", "c")
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	req := decodeBody(t, f.lastBody())
	cmps, _ := req["compare"].([]any)
	if len(cmps) != 3 {
		t.Fatalf("compares = %v", cmps)
	}
	for i, k := range []string{"a", "b", "c"} {
		m := cmps[i].(map[string]any)
		if m["key"] != enc(k) || m["target"] != "CREATE" || m["result"] != "EQUAL" || m["create_revision"] != "0" {
			t.Errorf("compare %d = %v", i, m)
		}
	}
	put := req["success"].([]any)[0].(map[string]any)["request_put"].(map[string]any)
	if put["key"] != enc("a") || put["value"] != enc("v") {
		t.Errorf("put = %v", put)
	}
}

func TestPutIfAbsentFailed(t *testing.T) {
	f := newFake(t, fixed(200, `{"header":{"revision":"3"}}`))
	c := New([]string{f.URL}, nil, time.Second)
	ok, err := c.PutIfAbsent(context.Background(), "a", nil)
	if err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestDelete(t *testing.T) {
	for _, tc := range []struct {
		body string
		want bool
	}{{`{"deleted":"1"}`, true}, {`{"deleted":2}`, true}, {`{"header":{}}`, false}} {
		f := newFake(t, fixed(200, tc.body))
		c := New([]string{f.URL}, nil, time.Second)
		got, err := c.Delete(context.Background(), "k")
		if err != nil || got != tc.want {
			t.Errorf("%s: got %v %v", tc.body, got, err)
		}
		if req := decodeBody(t, f.lastBody()); f.hits[0] != "/v3/kv/deleterange" || req["key"] != enc("k") {
			t.Errorf("request %s %v", f.hits[0], req)
		}
	}
}

func TestMemberAdd(t *testing.T) {
	f := newFake(t, fixed(200, `{"member":{"ID":"99","peerURLs":["http://n3:2380"]},"members":[{"ID":"1","name":"n1","peerURLs":["http://n1:2380"],"clientURLs":["http://n1:2379"]},{"ID":"99","peer_urls":["http://n3:2380"]}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	m, all, err := c.MemberAdd(context.Background(), []string{"http://n3:2380"})
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != "99" || m.Name != "" || !reflect.DeepEqual(m.PeerURLs, []string{"http://n3:2380"}) {
		t.Errorf("member = %+v", m)
	}
	if len(all) != 2 || all[0].Name != "n1" || !reflect.DeepEqual(all[1].PeerURLs, []string{"http://n3:2380"}) {
		t.Errorf("members = %+v", all)
	}
	req := decodeBody(t, f.lastBody())
	if f.hits[0] != "/v3/cluster/member/add" || !reflect.DeepEqual(req["peerURLs"], []any{"http://n3:2380"}) {
		t.Errorf("request %s %v", f.hits[0], req)
	}
}

// etcd's strict reconfiguration check refuses a member add with
// "unhealthy cluster" before it proposes it; only that answer is reported as
// such. Other 503s (no leader, a leader change during the proposal) and
// other refusals are not.
func TestMemberAddUnhealthyCluster(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		want   bool
	}{
		{503, `{"error":"etcdserver: unhealthy cluster","code":14,"message":"etcdserver: unhealthy cluster"}`, true},
		{503, `{"error":"etcdserver: leader changed","code":14,"message":"etcdserver: leader changed"}`, false},
		{503, `{"error":"etcdserver: request timed out","code":14,"message":"etcdserver: request timed out"}`, false},
		{400, `{"error":"etcdserver: re-configuration failed due to not enough started members","code":9,` +
			`"message":"etcdserver: re-configuration failed due to not enough started members"}`, false},
		{400, `{"error":"etcdserver: unhealthy cluster","code":9,"message":"etcdserver: unhealthy cluster"}`, false},
	} {
		f := newFake(t, fixed(tc.status, tc.body))
		c := New([]string{f.URL}, nil, time.Second)
		_, _, err := c.MemberAdd(context.Background(), []string{"http://n3:2380"})
		if err == nil {
			t.Fatalf("%d %s: no error", tc.status, tc.body)
		}
		if got := UnhealthyCluster(err); got != tc.want {
			t.Errorf("%d %s: UnhealthyCluster(%v) = %v, want %v", tc.status, tc.body, err, got, tc.want)
		}
	}
	if UnhealthyCluster(nil) || UnhealthyCluster(errors.New("etcdserver: unhealthy cluster")) {
		t.Error("UnhealthyCluster matched an error that etcd did not return")
	}
}

func TestMemberRemove(t *testing.T) {
	f := newFake(t, fixed(200, `{"members":[{"ID":"1","name":"n1","peerURLs":["http://n1:2380"]}]}`))
	c := New([]string{f.URL}, nil, time.Second)
	all, err := c.MemberRemove(context.Background(), "99")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].ID != "1" {
		t.Errorf("members = %+v", all)
	}
	if req := decodeBody(t, f.lastBody()); f.hits[0] != "/v3/cluster/member/remove" || req["ID"] != "99" {
		t.Errorf("request %s %v", f.hits[0], req)
	}
}

func TestClusterVersions(t *testing.T) {
	var method, path string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path = r.Method, r.URL.Path
		_, _ = w.Write([]byte(`{"etcdserver":"3.5.37","etcdcluster":"3.0.0"}`))
	}))
	t.Cleanup(srv.Close)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "nope", 500) }))
	t.Cleanup(bad.Close)
	dead := deadURL(t)
	got := New([]string{srv.URL, bad.URL, dead}, nil, time.Second).ClusterVersions(context.Background())
	if len(got) != 3 {
		t.Fatalf("len = %d", len(got))
	}
	if method != http.MethodGet || path != "/version" {
		t.Errorf("request = %s %s", method, path)
	}
	if got[0].Server != "3.5.37" || got[0].Cluster != "3.0.0" || got[0].Err != "" || got[0].Endpoint != srv.URL {
		t.Errorf("first = %+v", got[0])
	}
	if got[1].Err == "" || got[2].Err == "" || got[1].Cluster != "" {
		t.Errorf("failures = %+v %+v", got[1], got[2])
	}
}
