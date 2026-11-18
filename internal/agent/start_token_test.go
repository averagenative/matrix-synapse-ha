package agent

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// startGateProblem: the gate's entrypoint and a read-only mount of the token
// directory at the agent's path.
func TestStartGateProblem(t *testing.T) {
	gated := engine.Container{Entrypoint: []string{"/bin/sh", "/synha/synapse-start.sh"},
		Mounts: []engine.Mount{{Type: "volume", Destination: "/synha-start/"}}}
	for _, tc := range []struct {
		name string
		ct   engine.Container
		ok   bool
	}{
		{"gated", gated, true},
		{"image entrypoint", engine.Container{Entrypoint: []string{"/start.py"}, Mounts: gated.Mounts}, false},
		{"no mount", engine.Container{Entrypoint: gated.Entrypoint}, false},
		{"read-write mount", engine.Container{Entrypoint: gated.Entrypoint, Mounts: []engine.Mount{{Destination: "/synha-start", RW: true}}}, false},
		{"mount elsewhere", engine.Container{Entrypoint: gated.Entrypoint, Mounts: []engine.Mount{{Destination: "/data"}}}, false},
	} {
		if got := startGateProblem(tc.ct, "/synha-start"); (got == "") != tc.ok {
			t.Errorf("%s: problem %q", tc.name, got)
		}
	}
}

// Writes and deletes are durable, a delete of nothing succeeds, and the
// token's time reads back.
func TestStartTokenFile(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{})
	ag := a.agent()
	if err := ag.deleteStartToken(); err != nil {
		t.Fatalf("delete without a directory: %v", err)
	}
	at := time.Date(2026, 11, 18, 12, 0, 0, 500_000_000, time.UTC)
	id, up, err := ag.boot()
	if err != nil {
		t.Skipf("no boot clock: %v", err)
	}
	deadline := serve.Boot{ID: id, Up: up + 10*time.Second}
	if err := ag.writeStartToken(at, deadline, 7, "n.1"); err != nil {
		t.Fatal(err)
	}
	if err := ag.writeStartToken(at, serve.Boot{ID: "another boot", Up: up}, 7, "n.1"); err == nil {
		t.Fatal("a token for another boot was written")
	}
	if fi, err := os.Stat(ag.startTokenPath()); err != nil || fi.Mode().Perm() != 0o644 {
		t.Fatalf("token %v %v", fi, err)
	}
	if got, ok := ag.startTokenBoot(); !ok || got.ID != id || (got.Up-deadline.Up).Abs() > time.Millisecond {
		t.Fatalf("token boot deadline %+v %v, want %+v", got, ok, deadline)
	}
	if err := ag.deleteStartToken(); err != nil {
		t.Fatal(err)
	}
	if _, ok := ag.startTokenBoot(); ok {
		t.Fatal("the token is still there")
	}
	if err := ag.deleteStartToken(); err != nil {
		t.Fatalf("a second delete: %v", err)
	}
}

// Manual mode: the leader writes a token right before it starts a gated
// Synapse, a standby deletes it, and a start that fails deletes it. A
// Synapse container without the gate is started without one (an existing
// installation keeps working), with a warning.
func TestManualStartToken(t *testing.T) {
	gate := func(n *node) {
		n.fake.Add(engine.Container{Name: "synapse", Entrypoint: []string{"/bin/sh", "/synha/" + startGateScript},
			Mounts: []engine.Mount{{Type: "volume", Destination: n.cfg.Synapse.StartTokenDir}}})
	}
	tokenAt := func(n *node) bool {
		_, err := os.Stat(filepath.Join(n.cfg.Synapse.StartTokenDir, startTokenFile))
		return err == nil
	}
	t.Run("leader and standby", func(t *testing.T) {
		w := newWorld(t)
		a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
		gate(a)
		seen := false
		a.eng.pre = func(cid, verb string) {
			if cid == "synapse" && verb == "start" {
				seen = tokenAt(a)
			}
		}
		a.mustTick(t)
		a.mustTick(t)
		if !seen || !a.synapseRunning() || hasWarning(a, wStartGate) {
			t.Fatalf("token at the start %v, running %v, gate warning %q", seen, a.synapseRunning(), warningText(a, wStartGate))
		}
		b := w.addNode("b", nodeOpts{pgRunning: true, state: &leadership.State{Role: leadership.RoleStandby, Epoch: 1}})
		id, up, err := b.agent().boot()
		if err != nil {
			t.Skipf("no boot clock: %v", err)
		}
		if err := b.agent().writeStartToken(time.Now().Add(time.Minute), serve.Boot{ID: id, Up: up + time.Minute}, 1, ""); err != nil {
			t.Fatal(err)
		}
		b.mustTick(t)
		if tokenAt(b) {
			t.Fatal("a standby keeps a start token")
		}
	})
	t.Run("failed start", func(t *testing.T) {
		w := newWorld(t)
		a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
		gate(a)
		w.inject("a", "synapse.start", false)
		_ = a.tick(t)
		if a.synapseRunning() || tokenAt(a) {
			t.Fatalf("running %v, token left %v after a failed start", a.synapseRunning(), tokenAt(a))
		}
	})
	t.Run("ungated container", func(t *testing.T) {
		w := newWorld(t)
		a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
		a.mustTick(t)
		a.mustTick(t)
		if !a.synapseRunning() || !hasWarning(a, wStartGate) {
			t.Fatalf("running %v, gate warning %q", a.synapseRunning(), warningText(a, wStartGate))
		}
	})
}
