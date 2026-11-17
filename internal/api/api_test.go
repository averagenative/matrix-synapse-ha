package api

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const testToken = "s3cret-token-value"

type fakeNode struct {
	mu      sync.Mutex
	state   NodeState
	demoted []DemoteRequest
	err     error
}

func (f *fakeNode) State(context.Context) (NodeState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state, f.err
}

func (f *fakeNode) Demote(_ context.Context, r DemoteRequest) (NodeState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return NodeState{}, f.err
	}
	f.demoted = append(f.demoted, r)
	f.state.Role = "standby"
	return f.state, nil
}

func newNode() *fakeNode {
	return &fakeNode{state: NodeState{NodeID: "n1", Role: "leader", Epoch: 4, SynapseRunning: true, PostgresWritable: true, Version: "t", ProtocolVersion: ProtocolVersion}}
}

func do(t *testing.T, h http.Handler, method, path, auth, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestAuth(t *testing.T) {
	h := NewPeerHandler(testToken, newNode())
	tests := []struct {
		name, auth string
		want       int
	}{
		{"missing", "", 401},
		{"wrong", "Bearer nope", 401},
		{"wrong scheme", "Basic " + testToken, 401},
		{"prefix only", "Bearer ", 401},
		{"right", "Bearer " + testToken, 200},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := do(t, h, "GET", "/v1/state", tc.auth, "")
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
			if strings.Contains(rec.Body.String(), testToken) {
				t.Fatal("response echoes the token")
			}
			if tc.want == 401 && !strings.Contains(rec.Body.String(), `"error"`) {
				t.Fatalf("401 body not JSON error: %s", rec.Body)
			}
		})
	}
}

func TestEmptyServerTokenRejectsEverything(t *testing.T) {
	h := NewPeerHandler("", newNode())
	if rec := do(t, h, "GET", "/v1/state", "Bearer ", ""); rec.Code != 401 {
		t.Fatalf("status = %d", rec.Code)
	}
}

func TestUnauthenticatedUnknownPathIs401(t *testing.T) {
	h := NewPeerHandler(testToken, newNode())
	if rec := do(t, h, "GET", "/v1/nothing", "", ""); rec.Code != 401 {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/nothing", "Bearer "+testToken, ""); rec.Code != 404 {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	h := NewPeerHandler(testToken, newNode())
	auth := "Bearer " + testToken
	for _, tc := range []struct{ method, path string }{
		{"POST", "/v1/state"}, {"DELETE", "/v1/state"}, {"GET", "/v1/demote"}, {"PUT", "/v1/demote"},
	} {
		rec := do(t, h, tc.method, tc.path, auth, "{}")
		if rec.Code != 405 {
			t.Errorf("%s %s = %d, want 405", tc.method, tc.path, rec.Code)
		}
		if rec.Header().Get("Allow") == "" || !strings.Contains(rec.Body.String(), `"error"`) {
			t.Errorf("%s %s: missing Allow or JSON body", tc.method, tc.path)
		}
	}
}

func TestDemote(t *testing.T) {
	n := newNode()
	h := NewPeerHandler(testToken, n)
	rec := do(t, h, "POST", "/v1/demote", "Bearer "+testToken, `{"epoch":9,"reason":"peer promoted"}`)
	if rec.Code != 200 {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	if len(n.demoted) != 1 || n.demoted[0] != (DemoteRequest{9, "peer promoted"}) {
		t.Fatalf("demoted = %+v", n.demoted)
	}
	if !strings.Contains(rec.Body.String(), `"role":"standby"`) {
		t.Fatalf("body = %s", rec.Body)
	}
}

func TestBodyValidation(t *testing.T) {
	h := NewPeerHandler(testToken, newNode())
	auth := "Bearer " + testToken
	big := `{"epoch":1,"reason":"` + strings.Repeat("a", maxBody) + `"}`
	tests := []struct {
		name, body string
		want       int
	}{
		{"unknown field", `{"epoch":1,"reason":"x","extra":true}`, 400},
		{"malformed", `{"epoch":`, 400},
		{"empty", ``, 400},
		{"wrong type", `{"epoch":"one"}`, 400},
		{"trailing data", `{"epoch":1} {"epoch":2}`, 400},
		{"oversized", big, 413},
		{"ok", `{"epoch":1,"reason":"x"}`, 200},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rec := do(t, h, "POST", "/v1/demote", auth, tc.body)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d: %.200s", rec.Code, tc.want, rec.Body)
			}
		})
	}
}

func TestNodeErrorMapping(t *testing.T) {
	n := newNode()
	h := NewPeerHandler(testToken, n)
	auth := "Bearer " + testToken

	n.err = errors.New("boom")
	if rec := do(t, h, "GET", "/v1/state", auth, ""); rec.Code != 500 || !strings.Contains(rec.Body.String(), "boom") {
		t.Fatalf("plain error: %d %s", rec.Code, rec.Body)
	}
	n.err = &Error{Status: http.StatusConflict, Message: "stale epoch"}
	rec := do(t, h, "POST", "/v1/demote", auth, `{"epoch":1}`)
	if rec.Code != 409 || !strings.Contains(rec.Body.String(), "stale epoch") {
		t.Fatalf("typed error: %d %s", rec.Code, rec.Body)
	}
}

func TestHandleAddsAuthenticatedRoutes(t *testing.T) {
	s := NewPeerHandler(testToken, newNode())
	s.Handle("POST /v1/switchover/prepare", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var v struct{ X int }
		if DecodeJSON(w, r, &v) {
			WriteJSON(w, 200, v)
		}
	}))
	if rec := do(t, s, "POST", "/v1/switchover/prepare", "", `{}`); rec.Code != 401 {
		t.Fatalf("unauthenticated = %d", rec.Code)
	}
	if rec := do(t, s, "POST", "/v1/switchover/prepare", "Bearer "+testToken, `{"X":3}`); rec.Code != 200 {
		t.Fatalf("authenticated = %d", rec.Code)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("duplicate route should panic")
			}
		}()
		s.Handle("POST /v1/switchover/prepare", http.NotFoundHandler())
	}()
}

func startPeer(t *testing.T, node Node) string {
	t.Helper()
	ts := httptest.NewServer(NewPeerHandler(testToken, node))
	t.Cleanup(ts.Close)
	return ts.Listener.Addr().String()
}

func TestClientRoundTrip(t *testing.T) {
	n := newNode()
	c := NewPeerClient(startPeer(t, n), testToken, 2*time.Second)
	if !c.LastContact().IsZero() {
		t.Fatal("LastContact should start zero")
	}
	st, err := c.State(context.Background())
	if err != nil || st.NodeID != "n1" || st.Epoch != 4 {
		t.Fatalf("State = %+v, %v", st, err)
	}
	if c.LastContact().IsZero() || c.LastError() != nil {
		t.Fatalf("after success: contact %v err %v", c.LastContact(), c.LastError())
	}
	st, err = c.Demote(context.Background(), DemoteRequest{Epoch: 5, Reason: "r"})
	if err != nil || st.Role != "standby" {
		t.Fatalf("Demote = %+v, %v", st, err)
	}
}

func TestClientErrorResponse(t *testing.T) {
	addr := startPeer(t, newNode())
	c := NewPeerClient(addr, "wrong-token", 2*time.Second)
	_, err := c.State(context.Background())
	var he *Error
	if !errors.As(err, &he) || he.Status != 401 || he.Message == "" {
		t.Fatalf("err = %#v", err)
	}
	if IsUnreachable(err) {
		t.Fatal("HTTP error response must not count as unreachable")
	}
	if c.LastContact().IsZero() {
		t.Fatal("HTTP error response should update LastContact")
	}
	if c.LastError() == nil {
		t.Fatal("LastError should report the failure")
	}
	if strings.Contains(err.Error(), "wrong-token") {
		t.Fatal("error leaks token")
	}
}

func TestClientDoGeneric(t *testing.T) {
	s := NewPeerHandler(testToken, newNode())
	s.Handle("POST /v1/echo", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var v map[string]any
		_ = DecodeJSON(w, r, &v)
		WriteJSON(w, 200, v)
	}))
	ts := httptest.NewServer(s)
	defer ts.Close()
	c := NewPeerClient(ts.URL, testToken, time.Second)
	var out map[string]any
	if err := c.Do(context.Background(), "POST", "/v1/echo", map[string]any{"a": "b"}, &out); err != nil || out["a"] != "b" {
		t.Fatalf("out = %v, err = %v", out, err)
	}
}

func TestClientTimeout(t *testing.T) {
	release := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer ts.Close()
	defer close(release)

	c := NewPeerClient(ts.URL, testToken, 100*time.Millisecond)
	err := c.Do(context.Background(), "GET", "/", nil, nil)
	if err == nil || !IsUnreachable(err) {
		t.Fatalf("err = %v, want unreachable", err)
	}
	if !c.LastContact().IsZero() {
		t.Fatal("a timeout must not update LastContact")
	}
	if c.LastError() == nil {
		t.Fatal("LastError should be set")
	}
}

func TestClientUnreachable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	c := NewPeerClient(addr, testToken, time.Second)
	_, err = c.State(context.Background())
	if !IsUnreachable(err) {
		t.Fatalf("err = %v, want unreachable", err)
	}
	if !c.LastContact().IsZero() {
		t.Fatal("LastContact set for unreachable peer")
	}
}

func TestIsUnreachableNil(t *testing.T) {
	if IsUnreachable(nil) || IsUnreachable(errors.New("decode")) {
		t.Fatal("nil and plain errors are not unreachable")
	}
	if !IsUnreachable(context.DeadlineExceeded) {
		t.Fatal("deadline should be unreachable")
	}
}

// Tokens.

func TestGenerateToken(t *testing.T) {
	a, err := GenerateToken()
	if err != nil || len(a) != 64 {
		t.Fatalf("token %q, %v", a, err)
	}
	b, _ := GenerateToken()
	if a == b {
		t.Fatal("tokens must differ")
	}
}

func TestTokenFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "token")
	if err := WriteToken(path, "abc"); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", fi.Mode().Perm())
	}
	if got, err := LoadToken(path); err != nil || got != "abc" {
		t.Fatalf("LoadToken = %q, %v", got, err)
	}

	// Whitespace is trimmed.
	_ = os.WriteFile(path, []byte("  xyz \n\n"), 0o600)
	if got, _ := LoadToken(path); got != "xyz" {
		t.Fatalf("got %q", got)
	}

	// Empty is an error.
	_ = os.WriteFile(path, []byte(" \n"), 0o600)
	if _, err := LoadToken(path); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("err = %v", err)
	}

	// Group/world readable is an error, and the message does not leak the token.
	for _, mode := range []os.FileMode{0o640, 0o604, 0o644, 0o660} {
		_ = os.WriteFile(path, []byte("topsecret"), 0o600)
		_ = os.Chmod(path, mode)
		_, err := LoadToken(path)
		if err == nil || strings.Contains(err.Error(), "topsecret") {
			t.Fatalf("mode %v: err = %v", mode, err)
		}
	}

	// WriteToken tightens a loose existing file.
	_ = os.Chmod(path, 0o644)
	if err := WriteToken(path, "fresh"); err != nil {
		t.Fatal(err)
	}
	if got, err := LoadToken(path); err != nil || got != "fresh" {
		t.Fatalf("LoadToken = %q, %v", got, err)
	}

	if _, err := LoadToken(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("want error for missing file")
	}
}

func TestTokenEqual(t *testing.T) {
	if !tokenEqual("a", "a") || tokenEqual("a", "b") || tokenEqual("a", "ab") || tokenEqual("", "a") {
		t.Fatal("tokenEqual wrong")
	}
}

// Serving.

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func stopped(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serve returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return after cancel")
	}
}

func TestServeTCP(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	_ = ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, addr, NewPeerHandler(testToken, newNode())) }()

	c := NewPeerClient(addr, testToken, time.Second)
	waitFor(t, "server", func() bool { _, err := c.State(ctx); return err == nil })
	cancel()
	stopped(t, done)
	if _, err := c.State(context.Background()); !IsUnreachable(err) {
		t.Fatalf("err = %v, want unreachable after shutdown", err)
	}
}

func TestServeBadAddr(t *testing.T) {
	if err := Serve(context.Background(), "256.0.0.1:x", http.NotFoundHandler()); err == nil {
		t.Fatal("want error")
	}
}

// shortDir returns a directory with a path short enough for a Unix socket.
func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "synha")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestServeUnix(t *testing.T) {
	sock := filepath.Join(shortDir(t), "run", "sub", "ctl.sock")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ServeUnix(ctx, sock, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			WriteJSON(w, 200, map[string]string{"path": r.URL.Path})
		}))
	}()

	c := NewUnixClient(sock)
	var out map[string]string
	waitFor(t, "socket", func() bool { return c.Do(ctx, "GET", "/ping", nil, &out) == nil })
	if out["path"] != "/ping" {
		t.Fatalf("out = %v", out)
	}
	fi, err := os.Stat(sock)
	if err != nil || fi.Mode().Perm() != 0o600 || fi.Mode()&os.ModeSocket == 0 {
		t.Fatalf("socket stat = %v, %v", fi, err)
	}
	di, _ := os.Stat(filepath.Dir(filepath.Dir(sock)))
	if di.Mode().Perm() != 0o700 {
		t.Fatalf("created dir mode = %v", di.Mode().Perm())
	}
	cancel()
	stopped(t, done)
	if _, err := os.Lstat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket not removed: %v", err)
	}
}

func TestServeUnixStaleSocket(t *testing.T) {
	sock := filepath.Join(shortDir(t), "ctl.sock")
	// Leave a socket file behind with nothing listening: close without unlink.
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = ln.Close()
	if _, err := os.Lstat(sock); err != nil {
		t.Fatalf("stale socket missing: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ServeUnix(ctx, sock, http.NotFoundHandler()) }()
	c := NewUnixClient(sock)
	waitFor(t, "socket", func() bool {
		err := c.Do(ctx, "GET", "/", nil, nil)
		var he *Error
		return errors.As(err, &he)
	})
	cancel()
	stopped(t, done)
}

func TestServeUnixRefusesLiveSocket(t *testing.T) {
	sock := filepath.Join(shortDir(t), "ctl.sock")
	live, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	err = ServeUnix(context.Background(), sock, http.NotFoundHandler())
	if err == nil || !strings.Contains(err.Error(), "already listening") {
		t.Fatalf("err = %v", err)
	}
	if _, err := os.Lstat(sock); err != nil {
		t.Fatal("live socket must not be removed")
	}
}

func TestServeUnixRefusesRegularFile(t *testing.T) {
	path := filepath.Join(shortDir(t), "ctl.sock")
	if err := os.WriteFile(path, []byte("precious"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ServeUnix(context.Background(), path, http.NotFoundHandler()); err == nil {
		t.Fatal("want error")
	}
	if b, _ := os.ReadFile(path); !bytes.Equal(b, []byte("precious")) {
		t.Fatal("regular file was modified")
	}
}

func TestPeerClientJoinAndSwitchoverPromote(t *testing.T) {
	s := NewPeerHandler(testToken, newNode())
	s.Handle("POST /v1/join", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req JoinRequest
		if DecodeJSON(w, r, &req) {
			WriteJSON(w, 200, JoinResponse{NodeID: "n1", Epoch: 4, PostgresAddress: "10.0.0.1:5432",
				ReplicationPassword: "pw", ProtocolVersion: req.ProtocolVersion})
		}
	}))
	s.Handle("POST /v1/switchover/promote", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req SwitchoverPromoteRequest
		if DecodeJSON(w, r, &req) {
			WriteJSON(w, 200, NodeState{NodeID: "n1", Role: "leader", Epoch: req.Epoch + 1, WALPosition: req.LSN})
		}
	}))
	ts := httptest.NewServer(s)
	defer ts.Close()
	c := NewPeerClient(ts.URL, testToken, time.Second)
	jr, err := c.Join(context.Background(), JoinRequest{NodeID: "n2", APIAddress: ":7480", PostgresAddress: ":5432", ProtocolVersion: ProtocolVersion})
	if err != nil || jr.Epoch != 4 || jr.ReplicationPassword != "pw" || jr.ProtocolVersion != ProtocolVersion {
		t.Fatalf("Join = %+v, %v", jr, err)
	}
	st, err := c.SwitchoverPromote(context.Background(), SwitchoverPromoteRequest{FromNodeID: "n2", Epoch: 4, LSN: "0/3000060"})
	if err != nil || st.Epoch != 5 || st.WALPosition != "0/3000060" {
		t.Fatalf("SwitchoverPromote = %+v, %v", st, err)
	}
}

func TestNewUnixClientTimeout(t *testing.T) {
	sock := filepath.Join(shortDir(t), "ctl.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	ts.Listener = ln
	ts.Start()
	defer ts.Close()
	defer close(release)
	err = NewUnixClientTimeout(sock, 50*time.Millisecond).Do(context.Background(), "GET", "/", nil, nil)
	if !IsUnreachable(err) {
		t.Fatalf("err = %v, want a timeout", err)
	}
}

func TestErrorCodeRoundTrip(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/coded" {
			WriteErrorCode(w, 428, "confirm_old_leader_down", "say it is down")
			return
		}
		WriteError(w, 409, "plain")
	}))
	defer ts.Close()
	c := NewPeerClient(ts.URL, testToken, time.Second)
	var he *Error
	if err := c.Do(context.Background(), "GET", "/coded", nil, nil); !errors.As(err, &he) ||
		he.Status != 428 || he.Code != "confirm_old_leader_down" || he.Message != "say it is down" {
		t.Fatalf("coded: %#v", err)
	}
	if err := c.Do(context.Background(), "GET", "/plain", nil, nil); !errors.As(err, &he) || he.Code != "" || he.Message != "plain" {
		t.Fatalf("plain: %#v", err)
	}
}
