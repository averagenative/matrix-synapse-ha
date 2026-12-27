package agent

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
)

// The start back-off (design D54) as the agent uses it: a Synapse that
// crashes at every start is started again at growing intervals, status and a
// warning say so, and nothing that stops Synapse or releases the record
// waits for it.

// crashAtStart makes n's Synapse container exit right after every start
// while on is set, as a Synapse that cannot read its configuration does.
func crashAtStart(n *node, on *atomic.Bool) {
	prev := n.eng.hook
	n.eng.hook = func(cid, verb string) {
		if prev != nil {
			prev(cid, verb)
		}
		if cid == "synapse" && verb == "start" && on.Load() {
			n.fake.SetRunning("synapse", false)
		}
	}
}

// autoStartsFor ticks n once a second for d and returns the times of the
// ticks that started Synapse.
func autoStartsFor(t *testing.T, aw *autoWorld, n *node, d time.Duration) []time.Time {
	t.Helper()
	var at []time.Time
	for end := aw.clock.now().Add(d); aw.clock.now().Before(end); aw.clock.advance(time.Second) {
		mark := aw.mark()
		_ = autoTick(t, n)
		if hasEvent(aw.eventsSince(mark), n.id+":synapse.start") {
			at = append(at, aw.clock.now())
		}
	}
	return at
}

func TestAutoStartBackoff(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true, startBackoff: synapse.StartBackoff})
	var crash atomic.Bool
	crash.Store(true)
	crashAtStart(a, &crash)

	at := autoStartsFor(t, aw, a, 42*time.Second)
	if len(at) != 4 {
		t.Fatalf("%d starts in 42 s at %v, want 4 (5, 10 and 20 s apart)\n%s", len(at), at, strings.Join(aw.eventsCopy(), "\n"))
	}
	for i, want := range []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second} {
		if got := at[i+1].Sub(at[i]); got != want {
			t.Errorf("start %d came %v after the one before, want %v", i+2, got, want)
		}
	}
	// It still serves: the record is its own, confirmed, and not released.
	if st := a.agent().serveStatus(); !st.Serving || aw.etcd.recordNonce().Released {
		t.Fatalf("the back-off changed the serving machine: %+v, record %+v", st, aw.etcd.recordNonce())
	}
	next := at[3].Add(40 * time.Second)
	r := a.agent().Status(context.Background())
	if s := r.Node.Synapse; s.Running || s.StartFailures != 4 || !s.NextStart.Equal(next) ||
		!strings.Contains(s.StartFailure, "before Synapse passed a health check") {
		t.Fatalf("status %+v", s)
	}
	wantProblem := "this node holds the leader lock but Synapse is not running (4 failed starts in a row; the next start is at " +
		next.UTC().Format(time.RFC3339) + ")"
	if !strings.Contains(strings.Join(r.Problems, "\n"), wantProblem) {
		t.Fatalf("problems %q, want %q", r.Problems, wantProblem)
	}
	w := warningText(a, wStartBackoff)
	if !strings.Contains(w, "Synapse failed to start 4 times in a row (the last time: the container stopped") ||
		!strings.Contains(w, "the agent starts it again at "+next.UTC().Format(time.RFC3339)) {
		t.Fatalf("warning %q", w)
	}
	if hasWarning(a, wSynapse) {
		t.Fatalf("a held start is not an error: %q", warningText(a, wSynapse))
	}

	// Fixed: the next start, when the back-off allows it, brings Synapse up;
	// its first passed health check ends the count and the warning.
	crash.Store(false)
	at = autoStartsFor(t, aw, a, next.Sub(aw.clock.now())+time.Second)
	if len(at) != 1 || !at[0].Equal(next) || !a.synapseRunning() {
		t.Fatalf("starts %v, want one at %v; running %v", at, next, a.synapseRunning())
	}
	aw.ticks(t, a, 1, time.Second)
	if s := a.agent().gate.Status(); !s.Healthy || s.StartFailures != 0 || !a.traffic.isAnnounced() || hasWarning(a, wStartBackoff) {
		t.Fatalf("status %+v, announced %v, warning %q", s, a.traffic.isAnnounced(), warningText(a, wStartBackoff))
	}
}

// Neither stopping Synapse nor releasing the record waits for the back-off:
// Patroni's no stops a Synapse that runs again after failed starts in the
// same tick, and the record is released as soon as without failed starts.
func TestAutoStartBackoffNeverHoldsAStopOrTheRelease(t *testing.T) {
	for _, tc := range []struct {
		name string
		// running: the third start succeeded and Synapse runs, not yet
		// healthy; otherwise the third start is held.
		running bool
	}{
		{"start held", false},
		{"running again, not yet healthy", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true, startBackoff: synapse.StartBackoff})
			var crash atomic.Bool
			crash.Store(true)
			crashAtStart(a, &crash)
			if at := autoStartsFor(t, aw, a, 8*time.Second); len(at) != 2 {
				t.Fatalf("setup: %d starts", len(at))
			}
			if tc.running {
				crash.Store(false)
				a.unhealthy.Store(true)
				if at := autoStartsFor(t, aw, a, 10*time.Second); len(at) != 1 || !a.synapseRunning() {
					t.Fatalf("setup: starts %v, running %v", at, a.synapseRunning())
				}
			}
			gs := a.agent().gate.Status()
			if gs.StartFailures != 2 || gs.Running != tc.running || gs.NextStart.IsZero() == !tc.running {
				t.Fatalf("setup: gate %+v", gs)
			}

			aw.pat("a").set(func(p *fakePatroni) { p.state = "restarting" })
			aw.clock.advance(time.Second)
			mark := aw.mark()
			_ = autoTick(t, a)
			if a.synapseRunning() {
				t.Fatal("Synapse runs after Patroni's no")
			}
			if tc.running && !hasEvent(aw.eventsSince(mark), "a:synapse.stop") {
				t.Fatalf("no stop in the tick that saw Patroni's no:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
			}
			aw.ticks(t, a, 1, time.Second)
			if r := aw.etcd.recordNonce(); !r.Released {
				t.Fatalf("not released two ticks after Patroni's no: %+v", r)
			}
			if gs := a.agent().gate.Status(); gs.StartFailures != 0 || !gs.NextStart.IsZero() || hasWarning(a, wStartBackoff) {
				t.Fatalf("the back-off shows on a node that may not run Synapse: %+v, warning %q", gs, warningText(a, wStartBackoff))
			}
		})
	}
}

// Manual mode uses the same gate: the leader's starts are spaced out, and
// status says why Synapse is not running.
func TestStartBackoffManualMode(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1},
		startBackoff: synapse.StartBackoff})
	var crash atomic.Bool
	crash.Store(true)
	crashAtStart(a, &crash)
	starts := 0
	for range 14 {
		mark := w.mark()
		_ = a.tick(t)
		if hasEvent(w.eventsSince(mark), "a:synapse.start") {
			starts++
		}
		w.clock.advance(time.Second)
	}
	if starts != 2 {
		t.Fatalf("%d starts in 14 s, want 2 (5 s apart)\n%s", starts, strings.Join(w.eventsCopy(), "\n"))
	}
	r := a.agent().Status(context.Background())
	if s := r.Node.Synapse; s.StartFailures != 2 || s.NextStart.IsZero() {
		t.Fatalf("status %+v", s)
	}
	if p := strings.Join(r.Problems, "\n"); !strings.Contains(p, "Synapse is not running (2 failed starts in a row; the next start is at ") {
		t.Fatalf("problems %q", r.Problems)
	}
	if !hasWarning(a, wStartBackoff) {
		t.Fatal("no warning")
	}
}
