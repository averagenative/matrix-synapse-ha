package agent

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// startsAfterSequences checks that every start of Synapse in events comes
// after a write of the sequences that no earlier start used, and returns
// how many starts there were.
func startsAfterSequences(t *testing.T, id string, events []string) int {
	t.Helper()
	starts, fresh := 0, false
	for _, e := range events {
		switch e {
		case id + ":pg.sequences":
			fresh = true
		case id + ":synapse.start":
			if !fresh {
				t.Fatalf("start %d of Synapse without a write of the sequences before it:\n%s", starts+1, strings.Join(events, "\n"))
			}
			starts++
			fresh = false
		}
	}
	return starts
}

// clearFault removes a fault injected with injectSticky.
func (w *world) clearFault(id, op string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.faults, id+":"+op)
}

// D38, manual mode: the sequences are written to the WAL before every start,
// also when Synapse is started again on the same leader.
func TestManualSequencesWrittenBeforeEveryStart(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	mark := w.mark()
	a.mustTick(t)
	a.mustTick(t)
	if !a.synapseRunning() {
		t.Fatal("Synapse not started")
	}
	a.fake.SetRunning("synapse", false)
	a.mustTick(t)
	a.mustTick(t)
	if !a.synapseRunning() {
		t.Fatal("Synapse not started again")
	}
	if n := startsAfterSequences(t, "a", w.eventsSince(mark)); n != 2 {
		t.Fatalf("%d starts, want 2:\n%s", n, strings.Join(w.eventsSince(mark), "\n"))
	}
	if hasWarning(a, wSequences) {
		t.Fatalf("warning after successful writes: %q", warningText(a, wSequences))
	}
}

// D38, manual mode: when the sequences cannot be written, Synapse is not
// started, status says why, and every tick tries again; the warning goes
// when Synapse may not run on the node, and once a write succeeds.
func TestManualSequencesFailureRefusesTheStart(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	w.injectSticky("a", "pg.sequences")
	mark := w.mark()
	for range 3 {
		_ = a.tick(t)
	}
	ev := w.eventsSince(mark)
	if a.synapseRunning() || hasEvent(ev, "a:synapse.start") {
		t.Fatalf("Synapse started although the sequences could not be written:\n%s", strings.Join(ev, "\n"))
	}
	if tries := countEvents(ev, "a:FAULT pg.sequences"); tries < 2 {
		t.Fatalf("the write was tried %d times in 3 ticks, want every tick", tries)
	}
	if msg := warningText(a, wSequences); !strings.Contains(msg, "Synapse is not started") || !strings.Contains(msg, "WAL") {
		t.Fatalf("warning %q", msg)
	}
	if st := a.agent().Status(ctx); !slices.ContainsFunc(st.Warnings, func(w Warning) bool { return w.Key == wSequences }) {
		t.Fatalf("status does not say why Synapse is not started: %+v", st.Warnings)
	}

	// The database turns read-only: Synapse may not run, the warning goes.
	w.mu.Lock()
	a.pg.primary = false
	w.mu.Unlock()
	w.injectSticky("a", "pg.promote")
	_ = a.tick(t)
	if a.synapseRunning() || hasWarning(a, wSequences) {
		t.Fatalf("read-only: running %v, warning %q", a.synapseRunning(), warningText(a, wSequences))
	}

	w.clearFault("a", "pg.promote")
	w.clearFault("a", "pg.sequences")
	a.mustTick(t)
	a.mustTick(t)
	if !a.synapseRunning() || hasWarning(a, wSequences) {
		t.Fatalf("after the faults: running %v, warning %q", a.synapseRunning(), warningText(a, wSequences))
	}
	if n := startsAfterSequences(t, "a", w.eventsSince(mark)); n != 1 {
		t.Fatalf("%d starts, want 1", n)
	}
}

// D38, automatic mode: the sequences are written before every start, as a
// pre-start step of the start guard.
func TestAutoSequencesWrittenBeforeEveryStart(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	mark := aw.mark()
	serving(t, aw, a)
	a.fake.SetRunning("synapse", false)
	servingWithin(t, aw, a, 5)
	if n := startsAfterSequences(t, "a", aw.eventsSince(mark)); n != 2 {
		t.Fatalf("%d starts, want 2:\n%s", n, strings.Join(aw.eventsSince(mark), "\n"))
	}
}

// D38, automatic mode: a failed write refuses the start with a warning, is
// tried again at the next start attempt, and the start follows once it
// succeeds.
func TestAutoSequencesFailureRefusesTheStart(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.injectSticky("a", "pg.sequences")
	mark := aw.mark()
	aw.ticks(t, a, 4, time.Second)
	ev := aw.eventsSince(mark)
	if a.synapseRunning() || hasEvent(ev, "a:synapse.start") {
		t.Fatalf("Synapse started although the sequences could not be written:\n%s", strings.Join(ev, "\n"))
	}
	if tries := countEvents(ev, "a:FAULT pg.sequences"); tries < 2 {
		t.Fatalf("the write was tried %d times, want at every start attempt:\n%s", tries, strings.Join(ev, "\n"))
	}
	if msg := warningText(a, wSequences); !strings.Contains(msg, "Synapse is not started") {
		t.Fatalf("warning %q", msg)
	}
	aw.clearFault("a", "pg.sequences")
	servingWithin(t, aw, a, 3)
	if hasWarning(a, wSequences) {
		t.Fatal("the warning stays")
	}
	if n := startsAfterSequences(t, "a", aw.eventsSince(mark)); n != 1 {
		t.Fatalf("%d starts, want 1", n)
	}
}

func countEvents(events []string, want string) int {
	n := 0
	for _, e := range events {
		if e == want {
			n++
		}
	}
	return n
}
