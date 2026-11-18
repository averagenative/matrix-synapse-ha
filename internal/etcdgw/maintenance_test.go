package etcdgw

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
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
		_, _ = w.Write([]byte(`{"header":{"cluster_id":"111","member_id":"7","raft_term":"4"},"version":"3.5.21","dbSize":"20480","leader":"7","raftTerm":"4","errors":["NOSPACE"],"dbSizeInUse":16384}`))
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
