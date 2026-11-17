package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
)

func TestConfirmer(t *testing.T) {
	t.Run("non-interactive without the flag fails", func(t *testing.T) {
		var out bytes.Buffer
		err := Confirmer{In: strings.NewReader("yes\n"), Out: &out, Interactive: false}.Confirm("Data will be discarded.", "--yes")
		if err == nil || !strings.Contains(err.Error(), "--yes") || !strings.Contains(err.Error(), "nothing was changed") {
			t.Fatalf("err = %v", err)
		}
		if !strings.Contains(err.Error(), "Data will be discarded.") {
			t.Fatal("the error should still say what would have happened")
		}
		if out.Len() != 0 {
			t.Fatal("prompted although nobody can answer")
		}
	})
	for _, tt := range []struct {
		answer string
		ok     bool
	}{{"yes\n", true}, {"y\n", true}, {"YES\n", true}, {"no\n", false}, {"\n", false}, {"", false}, {"yess\n", false}} {
		t.Run("interactive "+strings.TrimSpace(tt.answer), func(t *testing.T) {
			var out bytes.Buffer
			err := Confirmer{In: strings.NewReader(tt.answer), Out: &out, Interactive: true}.Confirm("Data will be discarded.", "--yes")
			if (err == nil) != tt.ok {
				t.Fatalf("answer %q: err = %v", tt.answer, err)
			}
			if !tt.ok && !errors.Is(err, ErrNotConfirmed) {
				t.Fatalf("err = %v", err)
			}
			if !strings.Contains(out.String(), "Data will be discarded.") {
				t.Fatal("the prompt was not shown")
			}
		})
	}
}

func TestIsTerminal(t *testing.T) {
	if isTerminal(strings.NewReader("")) {
		t.Fatal("a reader is not a terminal")
	}
	f, err := os.CreateTemp(t.TempDir(), "x")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if isTerminal(f) {
		t.Fatal("a regular file is not a terminal")
	}
}

// coded is an error answer naming the request field that confirms.
type coded struct{ field, msg string }

// fakeAgent is a control socket whose answers the test sets.
type fakeAgent struct {
	t    *testing.T
	sock string

	mu       sync.Mutex
	requests []string // route + body
	handle   func(route string, body map[string]any) (int, any)
}

func newFakeAgent(t *testing.T, handle func(route string, body map[string]any) (int, any)) *fakeAgent {
	t.Helper()
	dir, err := os.MkdirTemp("", "synha-cli")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	f := &fakeAgent{t: t, sock: filepath.Join(dir, "ctl.sock"), handle: handle}
	ln, err := net.Listen("unix", f.sock)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		body := map[string]any{}
		_ = json.Unmarshal(data, &body)
		f.mu.Lock()
		f.requests = append(f.requests, r.Method+" "+r.URL.Path+" "+strings.TrimSpace(string(data)))
		f.mu.Unlock()
		code, v := f.handle(r.URL.Path, body)
		if c, ok := v.(coded); ok {
			api.WriteErrorCode(w, code, c.field, c.msg)
			return
		}
		if code >= 300 {
			api.WriteError(w, code, v.(string))
			return
		}
		api.WriteJSON(w, code, v)
	}))
	ts.Listener = ln
	ts.Start()
	t.Cleanup(ts.Close)
	return f
}

func (f *fakeAgent) seen() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.requests...)
}

func run(t *testing.T, interactive bool, stdin string, args ...string) (string, string, error) {
	t.Helper()
	root := newRoot(options{interactive: func(io.Reader) bool { return interactive }})
	var out, errOut bytes.Buffer
	root.SetIn(strings.NewReader(stdin))
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(args)
	err := root.Execute()
	return out.String(), errOut.String(), err
}

// confirmingRejoin answers 428 until the request confirms.
func confirmingRejoin(route string, body map[string]any) (int, any) {
	if route != agent.RouteRejoin {
		return 404, "no such route"
	}
	if body["confirm"] != true {
		return agent.StatusConfirmationRequired, "Local changes will be discarded."
	}
	return 200, agent.RejoinResult{Method: "rewind", Leader: "b", Epoch: 4, Streaming: true}
}

func TestRejoinNonInteractiveWithoutFlagChangesNothing(t *testing.T) {
	f := newFakeAgent(t, confirmingRejoin)
	_, _, err := run(t, false, "yes\n", "--socket", f.sock, "rejoin")
	if err == nil || !strings.Contains(err.Error(), "--yes") || !strings.Contains(err.Error(), "Local changes will be discarded.") {
		t.Fatalf("err = %v", err)
	}
	if seen := f.seen(); len(seen) != 1 || !strings.Contains(seen[0], `"confirm":false`) {
		t.Fatalf("requests = %v; want exactly one unconfirmed request", seen)
	}
}

func TestRejoinConfirmations(t *testing.T) {
	t.Run("interactive yes", func(t *testing.T) {
		f := newFakeAgent(t, confirmingRejoin)
		out, prompt, err := run(t, true, "yes\n", "--socket", f.sock, "rejoin")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(prompt, "Local changes will be discarded.") || !strings.Contains(out, "method: rewind") {
			t.Fatalf("prompt %q out %q", prompt, out)
		}
		if seen := f.seen(); len(seen) != 2 || !strings.Contains(seen[1], `"confirm":true`) {
			t.Fatalf("requests = %v", seen)
		}
	})
	t.Run("interactive no", func(t *testing.T) {
		f := newFakeAgent(t, confirmingRejoin)
		if _, _, err := run(t, true, "no\n", "--socket", f.sock, "rejoin"); !errors.Is(err, ErrNotConfirmed) {
			t.Fatalf("err = %v", err)
		}
		if len(f.seen()) != 1 {
			t.Fatal("retried after the operator said no")
		}
	})
	t.Run("flag", func(t *testing.T) {
		f := newFakeAgent(t, confirmingRejoin)
		if _, _, err := run(t, false, "", "--socket", f.sock, "rejoin", "--yes"); err != nil {
			t.Fatal(err)
		}
		if seen := f.seen(); len(seen) != 1 || !strings.Contains(seen[0], `"confirm":true`) {
			t.Fatalf("requests = %v", seen)
		}
	})
}

// promoteAgent answers like the agent: with the old leader unreachable it
// needs confirm_old_leader_down (which also confirms); with it reachable it
// needs confirm.
func promoteAgent(leaderReachable bool) func(string, map[string]any) (int, any) {
	return func(_ string, body map[string]any) (int, any) {
		switch {
		case !leaderReachable && body["confirm_old_leader_down"] != true:
			return agent.StatusConfirmationRequired, coded{"confirm_old_leader_down",
				"The old leader cannot be reached. Lag at last contact: 42 bytes."}
		case leaderReachable && body["confirm"] != true:
			return agent.StatusConfirmationRequired, coded{"confirm",
				"The healthy leader a will be stopped. This node is 0 bytes of WAL behind it."}
		}
		return 200, agent.PromoteResult{NodeID: "b", Epoch: 4, OldLeader: "declared down by the operator", LagBytesAtLastContact: 42}
	}
}

func TestPromoteConfirmation(t *testing.T) {
	t.Run("old leader down, non-interactive", func(t *testing.T) {
		f := newFakeAgent(t, promoteAgent(false))
		_, _, err := run(t, false, "", "--socket", f.sock, "promote", "--yes")
		if err == nil || !strings.Contains(err.Error(), "Lag at last contact: 42 bytes") || !strings.Contains(err.Error(), "--confirm-old-leader-down") {
			t.Fatalf("--yes must not declare the old leader down: %v", err)
		}
		out, _, err := run(t, false, "", "--socket", f.sock, "promote", "--confirm-old-leader-down")
		if err != nil || !strings.Contains(out, "leader at epoch 4") || !strings.Contains(out, "42 bytes") {
			t.Fatalf("out %q err %v", out, err)
		}
	})
	t.Run("old leader down, interactive: one prompt", func(t *testing.T) {
		f := newFakeAgent(t, promoteAgent(false))
		_, prompt, err := run(t, true, "yes\n", "--socket", f.sock, "promote")
		if err != nil {
			t.Fatal(err)
		}
		if strings.Count(prompt, "Type \"yes\"") != 1 || !strings.Contains(prompt, "42 bytes") {
			t.Fatalf("prompt = %q", prompt)
		}
		seen := f.seen()
		if len(seen) != 2 || !strings.Contains(seen[1], `"confirm_old_leader_down":true`) || !strings.Contains(seen[1], `"confirm":false`) {
			t.Fatalf("requests = %v", seen)
		}
	})
	t.Run("leader reachable, non-interactive", func(t *testing.T) {
		f := newFakeAgent(t, promoteAgent(true))
		_, _, err := run(t, false, "", "--socket", f.sock, "promote", "--confirm-old-leader-down")
		if err == nil || !strings.Contains(err.Error(), "--yes") || !strings.Contains(err.Error(), "will be stopped") {
			t.Fatalf("err = %v", err)
		}
		if _, _, err := run(t, false, "", "--socket", f.sock, "promote", "--yes"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("leader reachable, interactive", func(t *testing.T) {
		f := newFakeAgent(t, promoteAgent(true))
		if _, _, err := run(t, true, "yes\n", "--socket", f.sock, "promote"); err != nil {
			t.Fatal(err)
		}
		if seen := f.seen(); len(seen) != 2 || !strings.Contains(seen[1], `"confirm":true`) || !strings.Contains(seen[1], `"confirm_old_leader_down":false`) {
			t.Fatalf("requests = %v", seen)
		}
	})
	t.Run("a confirmation the command cannot give", func(t *testing.T) {
		f := newFakeAgent(t, func(string, map[string]any) (int, any) {
			return agent.StatusConfirmationRequired, coded{"something_new", "?"}
		})
		if _, _, err := run(t, true, "yes\n", "--socket", f.sock, "promote"); err == nil || !strings.Contains(err.Error(), "cannot give") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestAgentErrorsAreShownPlainly(t *testing.T) {
	f := newFakeAgent(t, func(string, map[string]any) (int, any) {
		return http.StatusConflict, "preflight: the standby is not streaming"
	})
	_, _, err := run(t, false, "", "--socket", f.sock, "switchover")
	if err == nil || err.Error() != "preflight: the standby is not streaming" {
		t.Fatalf("err = %v", err)
	}
}

func statusAgent(rep agent.StatusReport) func(string, map[string]any) (int, any) {
	return func(route string, _ map[string]any) (int, any) {
		if route != agent.RouteStatus {
			return 404, "no such route"
		}
		return 200, rep
	}
}

func sampleReport(healthy bool) agent.StatusReport {
	last := time.Date(2026, 11, 17, 11, 58, 0, 0, time.UTC)
	r := agent.StatusReport{
		Time:    time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC),
		Healthy: healthy,
		Node: agent.NodeStatus{
			NodeID: "a", Role: "leader", Epoch: 3,
			Fence:    agent.FenceStatus{Check: "running", Decision: "serve", Passed: true},
			Synapse:  agent.SynapseStatus{Found: true, Running: true, Healthy: true},
			Postgres: agent.PostgresStatus{Running: true, Writable: true, CurrentLSN: "0/3000000", Mode: "async"},
			Traffic:  agent.TrafficStatus{Backend: "proxy", Announced: true},
			Engine:   agent.EngineStatus{Kind: "podman", Version: "5.2", Socket: "/run/podman/podman.sock"},
		},
		Peer: &agent.PeerStatus{NodeID: "b", Address: "10.0.0.2:7480", Reachable: false, LastContact: last,
			Error: "peer unreachable: connection refused", State: &api.NodeState{Role: "standby", Epoch: 3}},
		Warnings: []agent.Warning{{Key: "peer", Message: "peer b is unreachable", Since: last}},
	}
	if !healthy {
		r.Problems = []string{"Synapse is not running"}
	}
	return r
}

func TestStatusExitCodes(t *testing.T) {
	t.Run("healthy", func(t *testing.T) {
		f := newFakeAgent(t, statusAgent(sampleReport(true)))
		out, _, err := run(t, false, "", "--socket", f.sock, "status")
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		for _, want := range []string{"leader", "epoch 3", "UNREACHABLE (last contact 2026-11-17T11:58:00Z)", "peer b is unreachable"} {
			if !strings.Contains(out, want) {
				t.Errorf("output lacks %q:\n%s", want, out)
			}
		}
	})
	t.Run("unhealthy", func(t *testing.T) {
		f := newFakeAgent(t, statusAgent(sampleReport(false)))
		out, _, err := run(t, false, "", "--socket", f.sock, "status")
		var ee *ExitError
		if !errors.As(err, &ee) || ee.Code != exitUnhealthy || ee.Err != nil {
			t.Fatalf("err = %#v", err)
		}
		if !strings.Contains(out, "UNHEALTHY") || !strings.Contains(out, "Synapse is not running") {
			t.Fatalf("output:\n%s", out)
		}
	})
	t.Run("agent unreachable", func(t *testing.T) {
		_, _, err := run(t, false, "", "--socket", filepath.Join(t.TempDir(), "nope.sock"), "status")
		var ee *ExitError
		if !errors.As(err, &ee) || ee.Code != exitNoStatus || !strings.Contains(err.Error(), "synha agent") {
			t.Fatalf("err = %v", err)
		}
	})
}

func TestStatusJSONIsOneDocument(t *testing.T) {
	f := newFakeAgent(t, statusAgent(sampleReport(false)))
	out, _, err := run(t, false, "", "--socket", f.sock, "status", "--json")
	var ee *ExitError
	if !errors.As(err, &ee) || ee.Code != exitUnhealthy {
		t.Fatalf("err = %v", err)
	}
	dec := json.NewDecoder(strings.NewReader(out))
	var rep agent.StatusReport
	if err := dec.Decode(&rep); err != nil {
		t.Fatalf("decode: %v\n%s", err, out)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		t.Fatalf("more than one JSON document: %v", err)
	}
	if rep.Node.NodeID != "a" || rep.Peer == nil || rep.Peer.Reachable || rep.Peer.LastContact.IsZero() {
		t.Fatalf("report = %+v", rep)
	}
}

func TestReadToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tok")
	if err := os.WriteFile(path, []byte("  abc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := readToken("@" + path); err != nil || got != "abc" {
		t.Fatalf("@file: %q %v", got, err)
	}
	if got, err := readToken("xyz"); err != nil || got != "xyz" {
		t.Fatalf("literal: %q %v", got, err)
	}
	if _, err := readToken(""); err == nil {
		t.Fatal("empty token accepted")
	}
}

func TestVersion(t *testing.T) {
	out, _, err := run(t, false, "", "version")
	if err != nil || !strings.HasPrefix(out, "synha ") {
		t.Fatalf("out %q err %v", out, err)
	}
}
