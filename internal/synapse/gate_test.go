package synapse

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
)

var allowed = Conditions{Leader: true, FencePassed: true, PostgresWritable: true}

type fakeHealth struct{ err error }

func (h *fakeHealth) Check(context.Context) error { return h.err }

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

type fixture struct {
	eng    *enginetest.Fake
	health *fakeHealth
	clock  *clock
	gate   *Gate
}

func newFixture(t *testing.T, ct engine.Container) *fixture {
	t.Helper()
	if ct.Name == "" {
		ct.Name = "synapse"
	}
	f := &fixture{
		eng:    enginetest.New(engine.KindPodman),
		health: &fakeHealth{},
		clock:  &clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
	}
	f.eng.Add(ct)
	f.gate = NewGate(f.eng, f.health, Options{
		Ref:            engine.Ref{Name: "synapse"},
		StopTimeout:    time.Second,
		HealthInterval: 10 * time.Second,
		HealthFailures: 3,
		StartupGrace:   time.Minute,
		VerifyTimeout:  300 * time.Millisecond,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:            f.clock.now,
	})
	return f
}

func (f *fixture) reconcile(t *testing.T, c Conditions) Status {
	t.Helper()
	st, err := f.gate.Reconcile(context.Background(), c)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	return st
}

func TestStartsOnlyWhenEveryConditionHolds(t *testing.T) {
	tests := []struct {
		name string
		cond Conditions
		want bool
	}{
		{"all hold", allowed, true},
		{"not leader", Conditions{FencePassed: true, PostgresWritable: true}, false},
		{"fence not passed", Conditions{Leader: true, PostgresWritable: true}, false},
		{"leader with read-only database", Conditions{Leader: true, FencePassed: true}, false},
		{"nothing holds", Conditions{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t, engine.Container{})
			st := f.reconcile(t, tt.cond)
			if f.eng.Running("synapse") != tt.want {
				t.Errorf("running = %v, want %v", f.eng.Running("synapse"), tt.want)
			}
			if st.Running != tt.want {
				t.Errorf("status.Running = %v, want %v", st.Running, tt.want)
			}
			if !tt.want && st.Reason == "" {
				t.Error("status should say why Synapse is not running")
			}
		})
	}
}

func TestStopsSynapseStartedByAnythingElse(t *testing.T) {
	// A standby: Synapse must be stopped, and stopped again if something
	// starts it behind the agent's back.
	f := newFixture(t, engine.Container{Running: true})
	standby := Conditions{}

	f.reconcile(t, standby)
	if f.eng.Running("synapse") {
		t.Fatal("Synapse left running on a node that is not leader")
	}

	f.eng.SetRunning("synapse", true) // operator runs `docker start synapse`
	f.reconcile(t, standby)
	if f.eng.Running("synapse") {
		t.Fatal("Synapse must be stopped again on the next reconcile")
	}
}

func TestStopsWhenLeadershipIsLost(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.reconcile(t, allowed)
	if !f.eng.Running("synapse") {
		t.Fatal("expected Synapse to start")
	}
	for _, lost := range []Conditions{
		{FencePassed: true, PostgresWritable: true},
		{Leader: true, PostgresWritable: true},
		{Leader: true, FencePassed: true},
	} {
		f.eng.SetRunning("synapse", true)
		f.reconcile(t, lost)
		if f.eng.Running("synapse") {
			t.Errorf("Synapse still running with conditions %+v", lost)
		}
	}
}

func TestStopKillsWhenStopIsIgnored(t *testing.T) {
	f := newFixture(t, engine.Container{Running: true})
	f.eng.StopIgnored["synapse"] = true

	f.reconcile(t, Conditions{})
	if f.eng.Running("synapse") {
		t.Fatal("container survived")
	}
	calls := strings.Join(f.eng.Calls(), " ")
	if !strings.Contains(calls, "stop:synapse") || !strings.Contains(calls, "kill:synapse") {
		t.Errorf("expected a stop followed by a kill, got %q", calls)
	}
}

func TestStopReportsFailureWhenContainerCannotBeBroughtDown(t *testing.T) {
	f := newFixture(t, engine.Container{Running: true})
	f.eng.StopIgnored["synapse"] = true
	f.eng.KillIgnored["synapse"] = true

	st, err := f.gate.Reconcile(context.Background(), Conditions{})
	if !errors.Is(err, ErrStillRunning) {
		t.Fatalf("err = %v, want ErrStillRunning", err)
	}
	if !st.Running {
		t.Error("status must not claim Synapse is stopped when it is not")
	}
}

func TestStopCompletesEvenWhenCallerContextIsCancelled(t *testing.T) {
	f := newFixture(t, engine.Container{Running: true})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Find uses the cancelled context in a real engine; the fake ignores
	// it, which lets this test reach the stop path.
	if _, err := f.gate.Reconcile(ctx, Conditions{}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if f.eng.Running("synapse") {
		t.Fatal("an agent shutting down must still stop Synapse")
	}
}

func TestRefusesToStartMisconfiguredContainer(t *testing.T) {
	for _, policy := range []string{"always", "unless-stopped", "on-failure"} {
		t.Run(policy, func(t *testing.T) {
			f := newFixture(t, engine.Container{RestartPolicy: policy})
			st, err := f.gate.Reconcile(context.Background(), allowed)
			if err == nil {
				t.Fatal("expected a refusal")
			}
			if f.eng.Running("synapse") {
				t.Fatal("a container with an automatic restart policy must not be started")
			}
			if !strings.Contains(st.Misconfigured, policy) {
				t.Errorf("Misconfigured = %q, should name the policy", st.Misconfigured)
			}
		})
	}
}

func TestRefusesSystemdManagedContainer(t *testing.T) {
	f := newFixture(t, engine.Container{Labels: map[string]string{"PODMAN_SYSTEMD_UNIT": "synapse.service"}})
	if _, err := f.gate.Reconcile(context.Background(), allowed); err == nil {
		t.Fatal("expected a refusal for a systemd-managed container")
	}
	if f.eng.Running("synapse") {
		t.Fatal("must not start")
	}
}

func TestMisconfiguredContainerIsStillStoppedOnStandby(t *testing.T) {
	f := newFixture(t, engine.Container{RestartPolicy: "always", Running: true})
	f.reconcile(t, Conditions{})
	if f.eng.Running("synapse") {
		t.Fatal("misconfiguration must never prevent stopping Synapse on a non-leader")
	}
}

func TestContainerNotFound(t *testing.T) {
	f := newFixture(t, engine.Container{Name: "something-else"})
	st, err := f.gate.Reconcile(context.Background(), allowed)
	if !errors.Is(err, engine.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if st.Found || st.Running {
		t.Errorf("status = %+v", st)
	}
	if !strings.Contains(err.Error(), "something-else") {
		t.Errorf("error should list visible containers: %v", err)
	}
}

func TestHealthRestartInPlace(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.reconcile(t, allowed) // start
	f.clock.advance(2 * time.Minute)
	f.reconcile(t, allowed) // first health check passes
	if st := f.gate.Status(); !st.Healthy {
		t.Fatalf("expected healthy, got %+v", st)
	}

	f.health.err = errors.New("connection refused")
	f.eng.ResetCalls()
	for i := 1; i <= 2; i++ {
		f.clock.advance(10 * time.Second)
		st := f.reconcile(t, allowed)
		if st.ConsecutiveFailures != i || st.Restarts != 0 {
			t.Fatalf("after %d failures: %+v", i, st)
		}
	}
	f.clock.advance(10 * time.Second)
	st := f.reconcile(t, allowed)
	if st.Restarts != 1 || !st.Running || st.ConsecutiveFailures != 0 {
		t.Fatalf("after the third failure expected one restart, got %+v", st)
	}
	if got := strings.Join(f.eng.Calls(), " "); got != "stop:synapse start:synapse" {
		t.Errorf("restart should be stop then start on the same node, got %q", got)
	}
}

func TestHealthFailuresDuringStartupGraceAreNotCounted(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.health.err = errors.New("not ready")
	f.reconcile(t, allowed) // start
	for range 5 {
		f.clock.advance(10 * time.Second) // 50s in total, inside the 1m grace
		if st := f.reconcile(t, allowed); st.ConsecutiveFailures != 0 || st.Restarts != 0 {
			t.Fatalf("failures counted during startup grace: %+v", st)
		}
	}
}

func TestHealthChecksAreRateLimited(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.reconcile(t, allowed)
	f.clock.advance(2 * time.Minute)
	f.health.err = errors.New("down")
	f.reconcile(t, allowed)
	// Many reconciles within one interval count as a single failure.
	for range 10 {
		f.clock.advance(100 * time.Millisecond)
		f.reconcile(t, allowed)
	}
	if st := f.gate.Status(); st.ConsecutiveFailures != 1 {
		t.Errorf("ConsecutiveFailures = %d, want 1", st.ConsecutiveFailures)
	}
}

func TestCrashedSynapseIsStartedAgain(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.reconcile(t, allowed)
	f.eng.SetRunning("synapse", false) // Synapse exits unexpectedly
	f.reconcile(t, allowed)
	if !f.eng.Running("synapse") {
		t.Fatal("a crashed Synapse on the leader must be started again")
	}
}

func TestStartFailureIsReported(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.eng.StartErr = errors.New("port already allocated")
	st, err := f.gate.Reconcile(context.Background(), allowed)
	if err == nil || !strings.Contains(err.Error(), "port already allocated") {
		t.Fatalf("err = %v", err)
	}
	if st.Running || st.LastError == "" {
		t.Errorf("status = %+v", st)
	}
}

// A start that returned an error may still be carried out by the engine:
// with StopAnyway, a Reconcile that must keep Synapse down stops it although
// the engine does not report it running, and the outcome reaches the start
// guard.
func TestStopAnyway(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.eng.StartErr = errors.New("context canceled")
	var outcome error
	c := allowed
	c.StartGuard = func(ctx context.Context) (context.Context, func(error), error) {
		return ctx, func(err error) { outcome = err }, nil
	}
	if _, err := f.gate.Reconcile(context.Background(), c); err == nil || outcome == nil {
		t.Fatalf("err %v, outcome %v", err, outcome)
	}
	f.eng.StartErr = nil
	f.eng.ResetCalls()
	f.reconcile(t, Conditions{StopAnyway: true})
	if got := strings.Join(f.eng.Calls(), " "); !strings.Contains(got, "stop:synapse") {
		t.Fatalf("calls %q: no stop", got)
	}
	f.eng.ResetCalls()
	f.reconcile(t, Conditions{})
	if got := strings.Join(f.eng.Calls(), " "); strings.Contains(got, "stop:synapse") {
		t.Fatalf("calls %q: a stop of a container that is not running", got)
	}
}

type blockingHealth struct {
	entered chan struct{}
	release chan struct{}
}

func (h *blockingHealth) Check(ctx context.Context) error {
	close(h.entered)
	select {
	case <-h.release:
	case <-ctx.Done():
	}
	return nil
}

// Status answers while a Reconcile is blocked in a health check.
func TestStatusDoesNotWaitForReconcile(t *testing.T) {
	f := newFixture(t, engine.Container{Running: true})
	h := &blockingHealth{entered: make(chan struct{}), release: make(chan struct{})}
	f.gate.health = h
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = f.gate.Reconcile(context.Background(), allowed)
	}()
	<-h.entered
	got := make(chan Status, 1)
	go func() { got <- f.gate.Status() }()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("Status waited for the Reconcile in progress")
	}
	close(h.release)
	<-done
}

func TestStartGuard(t *testing.T) {
	t.Run("refusal keeps Synapse down", func(t *testing.T) {
		f := newFixture(t, engine.Container{})
		c := allowed
		c.StartGuard = func(context.Context) (context.Context, func(error), error) {
			return nil, nil, errors.New("the lease ends too soon")
		}
		st, err := f.gate.Reconcile(context.Background(), c)
		if !errors.Is(err, ErrStartRefused) || f.eng.Running("synapse") || st.Running || st.Reason != "start refused" {
			t.Fatalf("err %v, running %v, status %+v", err, f.eng.Running("synapse"), st)
		}
	})
	t.Run("start runs under the guard", func(t *testing.T) {
		f := newFixture(t, engine.Container{})
		var released bool
		c := allowed
		c.StartGuard = func(ctx context.Context) (context.Context, func(error), error) {
			return ctx, func(error) { released = true }, nil
		}
		if st := f.reconcile(t, c); !st.Running || !f.eng.Running("synapse") || !released {
			t.Fatalf("status %+v, released %v", st, released)
		}
	})
	t.Run("a restart is guarded too", func(t *testing.T) {
		f := newFixture(t, engine.Container{Running: true})
		f.health.err = errors.New("down")
		f.clock.advance(2 * time.Minute)
		calls := 0
		c := allowed
		c.StartGuard = func(context.Context) (context.Context, func(error), error) {
			calls++
			return nil, nil, errors.New("not any more")
		}
		for i := 0; i < 3; i++ {
			f.clock.advance(11 * time.Second)
			_, _ = f.gate.Reconcile(context.Background(), c)
		}
		if calls != 1 || f.eng.Running("synapse") {
			t.Fatalf("guard calls %d, running %v", calls, f.eng.Running("synapse"))
		}
	})
}

func TestMarkStopped(t *testing.T) {
	f := newFixture(t, engine.Container{Running: true})
	f.reconcile(t, allowed)
	f.gate.MarkStopped("stopped by the serving lease")
	if st := f.gate.Status(); st.Running || st.Healthy || st.Reason != "stopped by the serving lease" {
		t.Fatalf("status %+v", st)
	}
}

// Routable (D48) is what the announcement follows: a Synapse that has passed
// a health check since its last start stays routable through
// HealthFailures-1 failed checks and is not at the HealthFailures-th, which
// is also when the gate restarts it.
func TestRoutableThroughFewerThanHealthFailuresFailures(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.reconcile(t, allowed) // start
	if st := f.gate.Status(); st.Routable {
		t.Fatalf("routable before any check passed: %+v", st)
	}
	f.clock.advance(2 * time.Minute)
	if st := f.reconcile(t, allowed); !st.Healthy || !st.Routable || st.FailureLimit != 3 {
		t.Fatalf("after a pass: %+v", st)
	}
	f.health.err = errors.New("timeout")
	for i := 1; i <= 2; i++ {
		f.clock.advance(10 * time.Second)
		st := f.reconcile(t, allowed)
		if st.Healthy || !st.Routable || st.FailedSincePass != i {
			t.Fatalf("after %d failed checks: %+v", i, st)
		}
		if got := f.gate.Status(); got.Routable != st.Routable || got.FailedSincePass != i {
			t.Fatalf("Status() differs from what Reconcile returned: %+v", got)
		}
	}
	// A pass resets the count.
	f.health.err = nil
	f.clock.advance(10 * time.Second)
	if st := f.reconcile(t, allowed); !st.Healthy || !st.Routable || st.FailedSincePass != 0 {
		t.Fatalf("after the pass: %+v", st)
	}
	f.health.err = errors.New("timeout")
	for range 2 {
		f.clock.advance(10 * time.Second)
		if st := f.reconcile(t, allowed); !st.Routable {
			t.Fatalf("not routable after two failures following the reset: %+v", st)
		}
	}
	// The third failure restarts Synapse, which is not routable until a
	// check passes again.
	f.clock.advance(10 * time.Second)
	st := f.reconcile(t, allowed)
	if st.Restarts != 1 || st.Routable || st.Passed || st.FailedSincePass != 0 {
		t.Fatalf("after the third failure: %+v", st)
	}
}

func TestNeverPassedIsNotRoutable(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.health.err = errors.New("not ready")
	f.reconcile(t, allowed) // start
	for range 3 {
		f.clock.advance(10 * time.Second) // inside the startup grace
		if st := f.reconcile(t, allowed); st.Routable || st.Healthy {
			t.Fatalf("a Synapse that never answered is routable: %+v", st)
		}
	}
}

// Failures inside StartupGrace are not counted for the restart
// (ConsecutiveFailures), but they end routability after a pass, so a hung
// Synapse is not announced for the whole grace.
func TestRoutableEndsInsideStartupGrace(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.reconcile(t, allowed) // start
	f.clock.advance(10 * time.Second)
	if st := f.reconcile(t, allowed); !st.Routable {
		t.Fatalf("passed but not routable: %+v", st)
	}
	f.health.err = errors.New("hung")
	var st Status
	for i := 1; i <= 3; i++ {
		f.clock.advance(10 * time.Second) // 40 s in all, inside the 1 m grace
		st = f.reconcile(t, allowed)
		if st.ConsecutiveFailures != 0 || st.Restarts != 0 {
			t.Fatalf("failures counted for the restart inside the grace: %+v", st)
		}
		if want := i < 3; st.Routable != want {
			t.Fatalf("after %d failures inside the grace routable = %v, want %v: %+v", i, st.Routable, want, st)
		}
	}
}

// A start resets what an earlier run passed, and a container that is not
// running is never routable, whatever the last check said.
func TestRoutableResetByStartAndStop(t *testing.T) {
	f := newFixture(t, engine.Container{})
	f.reconcile(t, allowed)
	f.clock.advance(2 * time.Minute)
	f.reconcile(t, allowed)
	if st := f.reconcile(t, Conditions{}); st.Running || st.Routable {
		t.Fatalf("stopped by the gate: %+v", st)
	}
	st := f.reconcile(t, allowed) // started again
	if !st.Running || st.Routable || st.Passed {
		t.Fatalf("after the new start: %+v", st)
	}
	f.clock.advance(2 * time.Minute)
	f.reconcile(t, allowed)
	f.gate.MarkStopped("stopped by the lease watcher")
	if st := f.gate.Status(); st.Routable || st.Passed {
		t.Fatalf("MarkStopped: %+v", st)
	}
}
