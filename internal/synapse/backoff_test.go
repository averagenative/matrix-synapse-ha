package synapse

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// The start back-off (design D54).

func TestStartBackoffSchedule(t *testing.T) {
	for _, c := range []struct {
		n    int
		want time.Duration
	}{
		{-1, 0}, {0, 0},
		{1, 5 * time.Second}, {2, 10 * time.Second}, {3, 20 * time.Second}, {4, 40 * time.Second},
		{5, time.Minute}, {6, time.Minute}, {100, time.Minute},
	} {
		if got := StartBackoff(c.n); got != c.want {
			t.Errorf("StartBackoff(%d) = %v, want %v", c.n, got, c.want)
		}
	}
}

func TestFailedStarts(t *testing.T) {
	for n, want := range map[int]string{1: "1 failed start", 2: "2 failed starts in a row", 7: "7 failed starts in a row"} {
		if got := FailedStarts(n); got != want {
			t.Errorf("FailedStarts(%d) = %q, want %q", n, got, want)
		}
	}
}

// newBackoffFixture is newFixture with the back-off on.
func newBackoffFixture(t *testing.T, ct engine.Container) *fixture {
	t.Helper()
	f := newFixture(t, ct)
	f.gate.opts.StartBackoff = StartBackoff
	return f
}

// starts counts the engine's start calls since the last ResetCalls.
func (f *fixture) starts() int {
	n := 0
	for _, c := range f.eng.Calls() {
		if strings.HasPrefix(c, "start:") {
			n++
		}
	}
	return n
}

// crashLoop drives a Synapse whose container exits right after every start
// (a crash at boot), reconciling once a second for d, and returns the times
// of the starts.
func (f *fixture) crashLoop(t *testing.T, c Conditions, d time.Duration) []time.Time {
	t.Helper()
	var at []time.Time
	for end := f.clock.t.Add(d); f.clock.t.Before(end); f.clock.advance(time.Second) {
		f.eng.ResetCalls()
		f.reconcile(t, c)
		if f.starts() > 0 {
			at = append(at, f.clock.t)
			f.eng.SetRunning("synapse", false) // exits before its first health check
		}
	}
	return at
}

// A Synapse that crashes at every start is started again 5, 10, 20, 40 and
// then every 60 seconds after the start before, not at every reconcile; the
// status says how many starts failed and when the next comes.
func TestStartBackoffSpacesCrashLoop(t *testing.T) {
	f := newBackoffFixture(t, engine.Container{})
	t0 := f.clock.t
	at := f.crashLoop(t, allowed, 4*time.Minute)
	want := []time.Duration{0, 5 * time.Second, 15 * time.Second, 35 * time.Second, 75 * time.Second, 135 * time.Second, 195 * time.Second}
	if len(at) != len(want) {
		t.Fatalf("%d starts in 4 minutes at %v, want %d", len(at), at, len(want))
	}
	for i, w := range want {
		if got := at[i].Sub(t0); got != w {
			t.Errorf("start %d at +%v, want +%v", i, got, w)
		}
	}
	// The crash after the last start is counted, and the next start held.
	st := f.reconcile(t, allowed)
	if st.StartFailures != len(want) || st.Running || !st.NextStart.Equal(at[len(at)-1].Add(time.Minute)) {
		t.Fatalf("status %+v", st)
	}
	if !strings.Contains(st.StartFailure, "stopped (exit code 0) before Synapse passed a health check") ||
		!strings.Contains(st.Reason, "7 failed starts in a row; the next start waits until") ||
		!strings.HasPrefix(st.LastError, "the last start failed: ") {
		t.Fatalf("status texts %+v", st)
	}
	if got := f.gate.Status(); got.NextStart != st.NextStart || got.StartFailures != st.StartFailures {
		t.Fatalf("Status() differs from what Reconcile returned: %+v", got)
	}
}

// Without StartBackoff the gate starts a crashed Synapse at every reconcile,
// as before, and counts nothing.
func TestNoStartBackoffWithoutTheOption(t *testing.T) {
	f := newFixture(t, engine.Container{})
	at := f.crashLoop(t, allowed, 10*time.Second)
	if len(at) != 10 {
		t.Fatalf("%d starts in 10 reconciles, want 10", len(at))
	}
	if st := f.gate.Status(); st.StartFailures != 0 || !st.NextStart.IsZero() {
		t.Fatalf("status %+v", st)
	}
}

// A start that the engine refuses counts, and the next reconciles hold the
// start without an error until the back-off allows it.
func TestStartBackoffAfterEngineError(t *testing.T) {
	f := newBackoffFixture(t, engine.Container{})
	f.eng.StartErr = errors.New("port already allocated")
	t0 := f.clock.t
	st, err := f.gate.Reconcile(context.Background(), allowed)
	if err == nil || st.StartFailures != 1 || !st.NextStart.Equal(t0.Add(5*time.Second)) ||
		!strings.Contains(st.StartFailure, "port already allocated") {
		t.Fatalf("err %v, status %+v", err, st)
	}
	for i := 1; i < 5; i++ {
		f.clock.advance(time.Second)
		f.eng.ResetCalls()
		st, err = f.gate.Reconcile(context.Background(), allowed)
		if err != nil || f.starts() != 0 || st.NextStart.IsZero() || st.Running {
			t.Fatalf("+%ds: err %v, starts %d, status %+v", i, err, f.starts(), st)
		}
	}
	f.clock.advance(time.Second) // +5s
	f.eng.ResetCalls()
	st, err = f.gate.Reconcile(context.Background(), allowed)
	if err == nil || f.starts() != 1 || st.StartFailures != 2 || !st.NextStart.Equal(t0.Add(15*time.Second)) {
		t.Fatalf("+5s: err %v, starts %d, status %+v", err, f.starts(), st)
	}
	f.eng.StartErr = nil
	f.clock.t = t0.Add(15 * time.Second)
	if st := f.reconcile(t, allowed); !st.Running || st.StartFailures != 2 || !st.NextStart.IsZero() {
		t.Fatalf("+15s: status %+v", st)
	}
}

// A refusal of the start guard is not a failed start: the next reconcile
// asks the guard again.
func TestStartBackoffIgnoresRefusals(t *testing.T) {
	f := newBackoffFixture(t, engine.Container{})
	calls := 0
	c := allowed
	c.StartGuard = func(context.Context) (context.Context, func(error), error) {
		calls++
		return nil, nil, errors.New("the lease ends too soon")
	}
	for range 3 {
		st, err := f.gate.Reconcile(context.Background(), c)
		if !errors.Is(err, ErrStartRefused) || st.StartFailures != 0 || !st.NextStart.IsZero() {
			t.Fatalf("err %v, status %+v", err, st)
		}
		f.clock.advance(time.Second)
	}
	if calls != 3 {
		t.Fatalf("guard asked %d times in 3 reconciles", calls)
	}
}

// The count starts again from zero when Synapse passes a health check, when
// the conditions do not allow it for a while, and when the term changes; a
// stop that something else made (MarkStopped) is no failed start.
func TestStartBackoffResets(t *testing.T) {
	failFourTimes := func(t *testing.T, f *fixture, c Conditions) {
		t.Helper()
		at := f.crashLoop(t, c, 40*time.Second) // starts at +0, +5, +15, +35
		if len(at) != 4 {
			t.Fatalf("setup: %d starts", len(at))
		}
		f.clock.advance(time.Second)
		if st := f.reconcile(t, c); st.StartFailures != 4 || st.NextStart.IsZero() {
			t.Fatalf("setup: status %+v", st)
		}
	}
	term := func(n uint64) Conditions { c := allowed; c.Term = n; return c }
	for _, tc := range []struct {
		name string
		// reset does what should end the count; then must is the conditions
		// under which the next reconcile starts Synapse at once.
		reset func(t *testing.T, f *fixture)
		must  Conditions
	}{
		{"health check passed", func(t *testing.T, f *fixture) {
			// Up for good this time: it passes its first check.
			f.clock.advance(time.Minute)
			if st := f.reconcile(t, term(1)); !st.Running {
				t.Fatalf("not started after the back-off: %+v", st)
			}
			f.clock.advance(10 * time.Second)
			if st := f.reconcile(t, term(1)); !st.Healthy || st.StartFailures != 0 || st.StartFailure != "" {
				t.Fatalf("after a passed check: %+v", st)
			}
			f.eng.SetRunning("synapse", false) // a crash after it came up
		}, term(1)},
		{"not allowed in between", func(t *testing.T, f *fixture) {
			if st := f.reconcile(t, Conditions{}); st.StartFailures != 0 || !st.NextStart.IsZero() {
				t.Fatalf("not allowed: %+v", st)
			}
		}, term(1)},
		{"new term", func(*testing.T, *fixture) {}, term(2)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBackoffFixture(t, engine.Container{})
			failFourTimes(t, f, term(1))
			tc.reset(t, f)
			f.eng.ResetCalls()
			st := f.reconcile(t, tc.must)
			if f.starts() != 1 || !st.Running || st.StartFailures != 0 {
				t.Fatalf("starts %d, status %+v", f.starts(), st)
			}
			// The next crash counts from one: a 5 s wait.
			f.eng.SetRunning("synapse", false)
			start := f.clock.t
			f.clock.advance(time.Second)
			if st := f.reconcile(t, tc.must); st.StartFailures != 1 || !st.NextStart.Equal(start.Add(5*time.Second)) {
				t.Fatalf("after the next crash: %+v", st)
			}
		})
	}
	t.Run("stopped by something else", func(t *testing.T) {
		f := newBackoffFixture(t, engine.Container{})
		f.reconcile(t, allowed)
		f.eng.SetRunning("synapse", false)
		f.gate.MarkStopped("stopped by the serving lease")
		f.clock.advance(time.Second)
		f.eng.ResetCalls()
		if st := f.reconcile(t, allowed); f.starts() != 1 || st.StartFailures != 0 {
			t.Fatalf("starts %d, status %+v", f.starts(), st)
		}
	})
}

// The back-off never holds a stop: while a start is held, conditions that do
// not allow Synapse stop a container that something else started, a stop is
// issued anyway when asked, and Stop works, each at once; the back-off then
// shows nothing.
func TestStartBackoffNeverDelaysStop(t *testing.T) {
	for _, tc := range []struct {
		name    string
		running bool
		stop    func(f *fixture) (Status, error)
	}{
		{"not allowed, running", true, func(f *fixture) (Status, error) {
			return f.gate.Reconcile(context.Background(), Conditions{Why: "the serving lease has ended"})
		}},
		{"not leader, running", true, func(f *fixture) (Status, error) {
			return f.gate.Reconcile(context.Background(), Conditions{FencePassed: true, PostgresWritable: true})
		}},
		{"stop anyway, not running", false, func(f *fixture) (Status, error) {
			return f.gate.Reconcile(context.Background(), Conditions{StopAnyway: true})
		}},
		{"Stop, running", true, func(f *fixture) (Status, error) {
			err := f.gate.Stop(context.Background())
			return f.gate.Status(), err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBackoffFixture(t, engine.Container{})
			f.crashLoop(t, allowed, 20*time.Second) // starts at +0, +5, +15
			f.clock.advance(time.Second)
			if st := f.reconcile(t, allowed); st.NextStart.IsZero() {
				t.Fatalf("setup: no start held: %+v", st)
			}
			f.eng.SetRunning("synapse", tc.running) // an operator's start, say
			f.eng.ResetCalls()
			st, err := tc.stop(f)
			if err != nil || f.eng.Running("synapse") || !strings.Contains(strings.Join(f.eng.Calls(), " "), "stop:synapse") {
				t.Fatalf("err %v, running %v, calls %v", err, f.eng.Running("synapse"), f.eng.Calls())
			}
			if st.StartFailures != 0 || !st.NextStart.IsZero() || st.Running {
				t.Fatalf("status %+v", st)
			}
		})
	}
}

// A restart for failed health checks of a Synapse that never passed one is
// a failed start too: when the back-off does not allow the restart's start
// yet, Synapse is stopped at once and started when it does. With the default
// settings the startup grace is longer than any wait, so this needs a grace
// of zero.
func TestStartBackoffHoldsRestartOfANeverHealthySynapse(t *testing.T) {
	f := newBackoffFixture(t, engine.Container{})
	f.gate.opts.StartupGrace, f.gate.opts.HealthFailures = 0, 1
	f.health.err = errors.New("connection refused")
	t0 := f.clock.t
	f.reconcile(t, allowed) // start at +0
	for i, want := range []struct {
		restarts, failures int
		running            bool
		next               time.Duration // 0: none held
	}{
		{1, 1, true, 0},                 // +10s: due 5s after +0
		{2, 2, true, 0},                 // +20s: due 10s after +10s
		{3, 3, false, 40 * time.Second}, // +30s: 20s after +20s is +40s: stopped and held
	} {
		f.clock.advance(10 * time.Second)
		f.eng.ResetCalls()
		st := f.reconcile(t, allowed)
		var next time.Duration
		if !st.NextStart.IsZero() {
			next = st.NextStart.Sub(t0)
		}
		if st.Restarts != want.restarts || st.StartFailures != want.failures || st.Running != want.running || next != want.next ||
			f.eng.Running("synapse") != want.running {
			t.Fatalf("restart %d: status %+v (next +%v), calls %v", i+1, st, next, f.eng.Calls())
		}
	}
	f.clock.t = t0.Add(39 * time.Second)
	f.eng.ResetCalls()
	if st := f.reconcile(t, allowed); f.starts() != 0 || st.Running || st.StartFailures != 3 {
		t.Fatalf("+39s: starts %d, status %+v", f.starts(), st)
	}
	f.clock.t = t0.Add(40 * time.Second)
	if st := f.reconcile(t, allowed); !st.Running || st.Restarts != 3 || st.StartFailures != 3 || !st.NextStart.IsZero() {
		t.Fatalf("+40s: status %+v", st)
	}
}
