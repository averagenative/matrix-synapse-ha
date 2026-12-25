package patroni

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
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
	// No overall client timeout: a POST /switchover takes up to 2 x max(10 s, loop_wait), and
	// the caller's context bounds it.
	if c.httpClient().Timeout != 0 {
		t.Errorf("the HTTP client caps every request at %v", c.httpClient().Timeout)
	}
}

func TestLeaderCarriesStatusWithEitherAnswer(t *testing.T) {
	code, body := http.StatusOK, primaryBody
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/leader" || r.Method != http.MethodGet {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	})
	ctx := context.Background()
	a, err := c.Leader(ctx)
	if err != nil || !a.Holds || !a.Status.IsPrimary() || a.Status.Name != "patroni1" || a.Status.State != "running" {
		t.Fatalf("200: %+v %v", a, err)
	}
	code, body = http.StatusServiceUnavailable, replicaBody
	a, err = c.Leader(ctx)
	if err != nil || a.Holds || a.Status.Role != "replica" || !a.Status.ClusterUnlocked {
		t.Fatalf("503: %+v %v", a, err)
	}
	code, body = http.StatusServiceUnavailable, `{"state":"stopped","role":"demoted","watchdog_failed":true,"patroni":{"name":"p","scope":"s"}}`
	a, err = c.Leader(ctx)
	if err != nil || a.Holds || a.Status.State != "stopped" || !a.Status.WatchdogFailed {
		t.Fatalf("503 stopped: %+v %v", a, err)
	}
	for _, tc := range []struct {
		code int
		body string
	}{
		{http.StatusServiceUnavailable, "<html>proxy error</html>"},
		{http.StatusServiceUnavailable, `{}`},
		{http.StatusInternalServerError, primaryBody},
		{http.StatusUnauthorized, `{"state":"running","patroni":{"name":"p"}}`},
	} {
		code, body = tc.code, tc.body
		if a, err := c.Leader(ctx); err == nil {
			t.Errorf("HTTP %d %q: no error, %+v", tc.code, tc.body, a)
		}
	}
}

func TestDynamicConfig(t *testing.T) {
	var patched []byte
	var patchAuth bool
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/config":
			_, _ = w.Write([]byte(`{"ttl":30,"loop_wait":"10","retry_timeout":10,"maximum_lag_on_failover":16777216,` +
				`"synchronous_mode":"on","check_timeline":true,"pause":true,"postgresql":{"use_pg_rewind":true}}`))
		case r.Method == http.MethodPatch && r.URL.Path == "/config":
			_, patchAuth, _ = func() (string, bool, string) { u, p, ok := r.BasicAuth(); return u, ok, p }()
			b := make([]byte, 1024)
			n, _ := r.Body.Read(b)
			patched = b[:n]
			_, _ = w.Write([]byte(`{}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	dc, err := c.Config(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := DynamicConfig{TTL: 30, LoopWait: 10, RetryTimeout: 10, MaximumLagOnFailover: 16777216, SynchronousMode: true, Paused: true}
	if dc.TTL != want.TTL || dc.LoopWait != want.LoopWait || dc.RetryTimeout != want.RetryTimeout ||
		dc.MaximumLagOnFailover != want.MaximumLagOnFailover || !dc.SynchronousMode || !dc.CheckTimeline || !dc.Paused ||
		len(dc.Missing) != 0 {
		t.Fatalf("got %+v", dc)
	}
	c.Username, c.Password = "u", "p"
	if err := c.PatchConfig(context.Background(), map[string]any{"ttl": 45}); err != nil {
		t.Fatal(err)
	}
	if string(patched) != `{"ttl":45}` || !patchAuth {
		t.Fatalf("patch body %q auth %v", patched, patchAuth)
	}
}

// check_timeline (design D49) is read like synchronous_mode: a missing key is
// reported, so that the agent writes it on a cluster created before it.
func TestDynamicConfigCheckTimeline(t *testing.T) {
	for _, c := range []struct {
		body    string
		want    bool
		missing bool
	}{
		{`{"check_timeline":true}`, true, false},
		{`{"check_timeline":"on"}`, true, false},
		{`{"check_timeline":false}`, false, false},
		{`{"check_timeline":"off"}`, false, false},
		{`{"ttl":30}`, false, true},
	} {
		cl := newClient(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(c.body)) })
		dc, err := cl.Config(context.Background())
		if err != nil {
			t.Fatalf("%s: %v", c.body, err)
		}
		if dc.CheckTimeline != c.want || slices.Contains(dc.Missing, "check_timeline") != c.missing {
			t.Errorf("%s: check_timeline %v, missing %v", c.body, dc.CheckTimeline, dc.Missing)
		}
	}
}

func TestDynamicConfigParameters(t *testing.T) {
	read := func(body string) DynamicConfig {
		t.Helper()
		c := newClient(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(body)) })
		dc, err := c.Config(context.Background())
		if err != nil {
			t.Fatalf("%s: %v", body, err)
		}
		return dc
	}
	dc := read(`{"ttl":30,"postgresql":{"use_slots":true,"parameters":{"wal_keep_size":"1GB","wal_keep_segments":64,` +
		`"max_connections":"200","hot_standby":true,"gone":null,"work_mem":" 8MB"}}}`)
	want := map[string]string{"wal_keep_size": "1GB", "wal_keep_segments": "64", "max_connections": "200", "hot_standby": "true",
		"work_mem": " 8MB"}
	if dc.ParametersErr != nil || len(dc.Parameters) != len(want) || dc.TTL != 30 {
		t.Fatalf("got %+v", dc)
	}
	for k, v := range want {
		if dc.Parameters[k] != v {
			t.Errorf("parameter %s = %q, want %q", k, dc.Parameters[k], v)
		}
	}
	for _, body := range []string{`{"ttl":30}`, `{"ttl":30,"postgresql":null}`, `{"ttl":30,"postgresql":{"use_pg_rewind":true}}`,
		`{"ttl":30,"postgresql":{"parameters":null}}`} {
		if dc := read(body); dc.Parameters != nil || dc.ParametersErr != nil {
			t.Errorf("%s: parameters %v, error %v; want none and no error", body, dc.Parameters, dc.ParametersErr)
		}
	}
	// A broken postgresql section is reported, and the rest is still read.
	for _, body := range []string{`{"ttl":30,"postgresql":"x"}`, `{"ttl":30,"postgresql":{"parameters":[1]}}`} {
		if dc := read(body); dc.ParametersErr == nil || dc.TTL != 30 {
			t.Errorf("%s: error %v, ttl %d; want an error and ttl 30", body, dc.ParametersErr, dc.TTL)
		}
	}
}

func TestDynamicConfigMissingFields(t *testing.T) {
	c := newClient(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"ttl":30}`)) })
	dc, err := c.Config(context.Background())
	if err != nil || len(dc.Missing) != 5 || dc.Paused {
		t.Fatalf("got %+v %v", dc, err)
	}
	c = newClient(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	if _, err := c.Config(context.Background()); err == nil {
		t.Fatal("502 must be an error")
	}
}

func TestReinitialize(t *testing.T) {
	var got string
	c := newClient(t, func(w http.ResponseWriter, r *http.Request) {
		b := make([]byte, 256)
		n, _ := r.Body.Read(b)
		got = r.Method + " " + r.URL.Path + " " + string(b[:n])
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("I am the leader, can not reinitialize"))
	})
	err := c.Reinitialize(context.Background(), true)
	var ae *APIError
	if !errors.As(err, &ae) || ae.Status != 503 || got != `POST /reinitialize {"force":true}` {
		t.Fatalf("err %v, request %q", err, got)
	}
}
