package patroni

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Bodies follow the examples in the Patroni 4.x REST API documentation.
const primaryBody = `{"state":"running","postmaster_start_time":"2024-08-28 19:39:26.352526+00:00","role":"primary",
"server_version":160004,"xlog":{"location":67395656},"timeline":1,"replication":[{"usename":"replicator",
"application_name":"patroni2","client_addr":"10.89.0.6","state":"streaming","sync_state":"async","sync_priority":0}],
"dcs_last_seen":1692356718,"tags":{"clonefrom":true},"database_system_identifier":"7268616322854375442",
"patroni":{"version":"4.0.0","scope":"demo","name":"patroni1"}}`

const replicaBody = `{"state":"running","role":"replica","server_version":160004,
"xlog":{"received_location":67419744,"replayed_location":67419700,"replayed_timestamp":null,"paused":false},
"timeline":1,"cluster_unlocked":true,"pending_restart":true,"dcs_last_seen":1692356928,
"patroni":{"version":"4.0.0","scope":"demo","name":"patroni2"}}`

func newClient(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &Client{BaseURL: srv.URL}
}

func TestStatusPrimary(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/patroni" || r.Method != http.MethodGet {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(primaryBody))
	})
	s, err := c.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := NodeStatus{
		Name: "patroni1", Scope: "demo", Role: "primary", State: "running", Timeline: 1,
		WALLocation: 67395656, ReceivedLocation: -1, ReplayedLocation: -1,
		DCSLastSeen: 1692356718, ServerVersion: 160004,
	}
	if s != want {
		t.Fatalf("got %+v\nwant %+v", s, want)
	}
	if !s.IsPrimary() {
		t.Error("IsPrimary = false")
	}
}

func TestStatusReplica(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(replicaBody)) })
	s, err := c.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if s.IsPrimary() || s.Role != "replica" {
		t.Errorf("role %q IsPrimary %v", s.Role, s.IsPrimary())
	}
	if s.WALLocation != -1 || s.ReceivedLocation != 67419744 || s.ReplayedLocation != 67419700 {
		t.Errorf("WAL positions: %+v", s)
	}
	if !s.PendingRestart {
		t.Error("PendingRestart not set")
	}
}

func TestStatusOldMasterSpellingAndPause(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"state":"running","role":"master","pause":true,"timeline":3,"patroni":{"name":"a","scope":"s"}}`))
	})
	s, err := c.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !s.IsPrimary() || !s.Paused || s.Timeline != 3 {
		t.Errorf("%+v", s)
	}
}

func TestIsPrimaryRoles(t *testing.T) {
	for role, want := range map[string]bool{
		"primary": true, "master": true, "replica": false, "standby_leader": false, "uninitialized": false, "": false,
	} {
		if got := (NodeStatus{Role: role}).IsPrimary(); got != want {
			t.Errorf("IsPrimary(%q) = %v", role, got)
		}
	}
}

func TestStatusErrors(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "boom", 500) })
	_, err := c.Status(context.Background())
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 500 || ae.Message != "boom" {
		t.Fatalf("err = %v", err)
	}
	c = newClient(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("not json")) })
	if _, err := c.Status(context.Background()); err == nil {
		t.Fatal("want error for bad JSON")
	}
	dead := &Client{BaseURL: "http://127.0.0.1:1"}
	if _, err := dead.Status(context.Background()); err == nil {
		t.Fatal("want error for refused connection")
	}
}

func TestHoldsLeaderLock(t *testing.T) {
	for code, want := range map[int]bool{200: true, 503: false, 404: false} {
		c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/leader" {
				t.Errorf("path %s", r.URL.Path)
			}
			w.WriteHeader(code)
			_, _ = w.Write([]byte(primaryBody))
		})
		got, err := c.HoldsLeaderLock(context.Background())
		if err != nil || got != want {
			t.Errorf("code %d: got %v, %v", code, got, err)
		}
	}
	dead := &Client{BaseURL: "http://127.0.0.1:1"}
	if got, err := dead.HoldsLeaderLock(context.Background()); err == nil || got {
		t.Errorf("no answer: got %v, %v", got, err)
	}
}

const clusterBody = `{"members":[
{"name":"patroni1","role":"leader","state":"running","api_url":"http://10.89.0.4:8008/patroni","host":"10.89.0.4","port":5432,"timeline":5},
{"name":"patroni2","role":"replica","state":"streaming","api_url":"http://10.89.0.6:8008/patroni","host":"10.89.0.6","port":5433,"timeline":5,"lag":1024,"lsn":"0/4000060"},
{"name":"patroni3","role":"replica","state":"running","host":"10.89.0.7","port":5432,"timeline":4,"lag":"unknown"}
],"scope":"demo"}`

func TestCluster(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(clusterBody)) })
	cl, err := c.Cluster(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if cl.Leader != "patroni1" || cl.Paused || len(cl.Members) != 3 {
		t.Fatalf("%+v", cl)
	}
	m := cl.Members
	if m[1].LagBytes != 1024 || m[1].State != "streaming" || m[1].Port != 5433 || m[1].APIURL != "http://10.89.0.6:8008/patroni" || m[1].Timeline != 5 {
		t.Errorf("member 1: %+v", m[1])
	}
	if m[2].LagBytes != -1 {
		t.Errorf("lag \"unknown\" = %d, want -1", m[2].LagBytes)
	}
	if m[0].LagBytes != -1 {
		t.Errorf("leader without lag = %d, want -1", m[0].LagBytes)
	}
}

func TestClusterPausedNoLeader(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"members":[{"name":"a","role":"replica","state":"running","host":"h","port":1,"timeline":1}],"pause":true,"scope":"s"}`))
	})
	cl, err := c.Cluster(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !cl.Paused || cl.Leader != "" {
		t.Errorf("%+v", cl)
	}
}

func TestSwitchoverAndFailover(t *testing.T) {
	var path, body string
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		buf := make([]byte, 512)
		n, _ := r.Body.Read(buf)
		body = string(buf[:n])
		if r.Method != http.MethodPost {
			t.Errorf("method %s", r.Method)
		}
		_, _ = w.Write([]byte(`Successfully switched over to "b"`))
	})
	if err := c.Switchover(context.Background(), "a", "b"); err != nil {
		t.Fatal(err)
	}
	if path != "/switchover" || body != `{"candidate":"b","leader":"a"}` {
		t.Errorf("%s %s", path, body)
	}
	if err := c.Failover(context.Background(), "b"); err != nil {
		t.Fatal(err)
	}
	if path != "/failover" || body != `{"candidate":"b"}` {
		t.Errorf("%s %s", path, body)
	}
	if err := c.Switchover(context.Background(), "", "b"); err == nil {
		t.Error("empty leader accepted")
	}
	if err := c.Failover(context.Background(), ""); err == nil {
		t.Error("empty candidate accepted")
	}
}

func TestSwitchoverErrorBodies(t *testing.T) {
	cases := []struct {
		code int
		body string
	}{
		{412, "switchover is not possible: no good candidates have been found"},
		{412, "candidate name does not match with sync_standby"},
		{503, "Switchover failed"},
		{400, "Cluster has no leader, can't switchover"},
	}
	for _, tc := range cases {
		c := newClient(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, tc.body, tc.code) })
		err := c.Switchover(context.Background(), "a", "b")
		var ae *APIError
		if !errors.As(err, &ae) || ae.Status != tc.code || ae.Message != tc.body {
			t.Errorf("code %d: %v", tc.code, err)
			continue
		}
		if got := err.Error(); got == "" || !contains(got, tc.body) {
			t.Errorf("error text %q lacks Patroni message", got)
		}
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestBasicAuthOnlyWhenConfigured(t *testing.T) {
	var gotUser, gotPass string
	var hasAuth bool
	h := func(w http.ResponseWriter, r *http.Request) {
		gotUser, gotPass, hasAuth = r.BasicAuth()
		_, _ = w.Write([]byte(primaryBody))
	}
	c := newClient(t, h)
	_ = c.Switchover(context.Background(), "a", "b")
	if hasAuth {
		t.Error("Authorization sent without credentials configured")
	}
	c.Username, c.Password = "admin", "p:ss"
	_ = c.Switchover(context.Background(), "a", "b")
	if !hasAuth || gotUser != "admin" || gotPass != "p:ss" {
		t.Errorf("POST auth: %v %q %q", hasAuth, gotUser, gotPass)
	}
	if _, err := c.Status(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasAuth {
		t.Error("credentials leaked onto a GET")
	}
}

func TestContextCancelAndDefaultTimeout(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.Status(ctx); err == nil {
		t.Fatal("want error on cancelled context")
	}
	if c.httpClient().Timeout != defaultTimeout {
		t.Errorf("default timeout %v", c.httpClient().Timeout)
	}
}
