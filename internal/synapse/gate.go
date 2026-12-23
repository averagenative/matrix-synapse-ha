// Package synapse supervises the Synapse container.
//
// The Gate is the only thing that starts Synapse. It starts it when, and
// only when, this node is the confirmed leader with a writable database,
// and it stops it the moment that stops being true.
package synapse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// Conditions are the facts that must all hold for Synapse to run.
type Conditions struct {
	// Leader is whether the leadership provider reports this node as leader.
	Leader bool
	// FencePassed is whether the fencing checks allow serving.
	FencePassed bool
	// PostgresWritable is whether the local Postgres is a writable primary.
	PostgresWritable bool
	// StartGuard, when set, is called right before the engine is asked to
	// start (or restart) Synapse, so that facts checked earlier in a tick are
	// checked again at the last moment. It returns the context the start runs
	// under, which may be shorter than the caller's, and a function to call
	// with the start request's outcome once it has returned; or an error,
	// which refuses the start.
	StartGuard func(ctx context.Context) (context.Context, func(error), error)
	// Why, when set, says why Synapse must not run when the conditions do
	// not allow it, in the caller's words; the log and the status give it
	// instead of the generic reason.
	Why string
	// StopAnyway, when the conditions do not allow Synapse, issues a stop
	// even when the engine reports it not running: a start whose request
	// returned an error may still be carried out, and the engine orders the
	// stop after it.
	StopAnyway bool
}

// Allowed reports whether Synapse may run.
func (c Conditions) Allowed() bool {
	return c.Leader && c.FencePassed && c.PostgresWritable
}

func (c Conditions) reason() string {
	if c.Why != "" && !c.Allowed() {
		return c.Why
	}
	switch {
	case !c.Leader:
		return "node is not leader"
	case !c.FencePassed:
		return "fencing has not confirmed leadership"
	case !c.PostgresWritable:
		return "local Postgres is not a writable primary"
	}
	return ""
}

// Status is what the gate last observed and did.
type Status struct {
	// Found is false when the Synapse container could not be located.
	Found   bool
	Running bool
	// Healthy is whether the last health check passed. It is meaningful
	// only while Running.
	Healthy bool
	// Misconfigured is non-empty when the container would be started by
	// something other than the agent. The gate does not start it then.
	Misconfigured string
	// Reason says why Synapse is not running, when it is not.
	Reason string
	// Routable is whether the traffic backend may keep sending requests to
	// this Synapse: it is running and either healthy, or it has passed a
	// health check since its last start and fewer than HealthFailures checks
	// have failed since that pass. The announcement follows it, not Healthy
	// (D48): one failed probe of a Synapse that answers requests must not
	// withdraw the leader, while a Synapse that never answered, or whose
	// restart is due, is withdrawn.
	Routable bool
	// Passed is whether a health check has passed since the last start.
	Passed bool
	// FailedSincePass counts failed health checks since the last pass, also
	// inside StartupGrace (ConsecutiveFailures does not count there). It is
	// zero until a check has passed since the last start.
	FailedSincePass int
	// FailureLimit is Options.HealthFailures, for status texts.
	FailureLimit int
	// ConsecutiveFailures counts failed health checks since the last pass.
	ConsecutiveFailures int
	// Restarts counts in-place restarts after health failures.
	Restarts  int
	LastStart time.Time
	LastError string
}

// HealthChecker probes Synapse.
type HealthChecker interface {
	Check(ctx context.Context) error
}

// HTTPHealth checks Synapse's /health endpoint.
type HTTPHealth struct {
	URL    string
	Client *http.Client
}

// Check implements HealthChecker.
func (h HTTPHealth) Check(ctx context.Context) error {
	client := h.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.URL, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health endpoint returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// Options configure a Gate.
type Options struct {
	Ref engine.Ref
	// StopTimeout is how long a graceful stop may take before a kill.
	StopTimeout time.Duration
	// HealthInterval is the minimum time between health checks.
	HealthInterval time.Duration
	// HealthFailures is how many consecutive failures trigger a restart.
	HealthFailures int
	// StartupGrace is how long after a start failures are not counted.
	StartupGrace time.Duration
	// VerifyTimeout bounds waiting for a killed container to disappear.
	// Zero means 10 seconds.
	VerifyTimeout time.Duration

	Logger *slog.Logger
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// Gate starts and stops the Synapse container according to Conditions.
type Gate struct {
	eng    engine.Engine
	health HealthChecker
	opts   Options
	log    *slog.Logger
	now    func() time.Time

	// mu serialises Reconcile calls; they hold it across engine calls.
	mu        sync.Mutex
	lastCheck time.Time

	// smu guards status alone, so that Status never waits for a Reconcile
	// in progress.
	smu    sync.Mutex
	status Status
}

// NewGate returns a Gate. It does nothing until Reconcile is called.
func NewGate(eng engine.Engine, health HealthChecker, opts Options) *Gate {
	if opts.VerifyTimeout <= 0 {
		opts.VerifyTimeout = 10 * time.Second
	}
	if opts.HealthFailures < 1 {
		opts.HealthFailures = 1
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Gate{eng: eng, health: health, opts: opts, log: log.With("component", "synapse-gate"), now: now}
}

// Status returns the most recent status. It does not wait for a Reconcile in
// progress.
func (g *Gate) Status() Status {
	g.smu.Lock()
	defer g.smu.Unlock()
	return g.status
}

func (g *Gate) publish(st Status) {
	st = g.fill(st)
	g.smu.Lock()
	g.status = st
	g.smu.Unlock()
}

// fill derives the fields that follow from the others.
func (g *Gate) fill(st Status) Status {
	st.FailureLimit = g.opts.HealthFailures
	st.Routable = st.Running && (st.Healthy || (st.Passed && st.FailedSincePass < g.opts.HealthFailures))
	return st
}

// MarkStopped records that something other than the gate stopped Synapse, so
// that Status does not report it running until the next Reconcile looks.
func (g *Gate) MarkStopped(reason string) {
	g.smu.Lock()
	defer g.smu.Unlock()
	g.status.Running, g.status.Healthy, g.status.ConsecutiveFailures = false, false, 0
	g.status.Passed, g.status.FailedSincePass = false, 0
	g.status.Reason = reason
	g.status = g.fill(g.status)
}

// start asks the engine to start the container, under cond's start guard,
// and tells the guard the outcome.
func (g *Gate) start(ctx context.Context, cond Conditions, id string) error {
	done := func(error) {}
	if cond.StartGuard != nil {
		sctx, d, err := cond.StartGuard(ctx)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrStartRefused, err)
		}
		done, ctx = d, sctx
	}
	err := g.eng.Start(ctx, id)
	done(err)
	return err
}

// ErrStartRefused reports that the start guard refused a start.
var ErrStartRefused = errors.New("start refused at the last check")

// Reconcile brings the Synapse container in line with cond. It is safe and
// cheap to call on every agent tick, and it must be: it is what catches a
// Synapse that something else started on a node that is not leader.
//
// When cond does not allow Synapse, Reconcile returns only after the
// container is confirmed not running, or with an error if that could not be
// achieved.
func (g *Gate) Reconcile(ctx context.Context, cond Conditions) (Status, error) {
	st, err := g.reconcile(ctx, cond)
	return g.fill(st), err
}

func (g *Gate) reconcile(ctx context.Context, cond Conditions) (Status, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	st := g.Status()
	st.LastError = ""
	st.Reason = ""
	defer func() { g.publish(st) }()

	fail := func(err error) (Status, error) {
		st.LastError = err.Error()
		return st, err
	}

	ct, err := g.eng.Find(ctx, g.opts.Ref)
	if err != nil {
		st.Found, st.Running, st.Healthy = false, false, false
		st.Reason = "Synapse container not found"
		return fail(fmt.Errorf("locate Synapse container: %w", err))
	}
	st.Found = true
	st.Running = ct.Running

	auto, why := g.eng.AutoStart(ct)
	st.Misconfigured = ""
	if auto {
		st.Misconfigured = why
	}

	// Not allowed: make sure it is down, whatever started it.
	if !cond.Allowed() {
		st.Reason = cond.reason()
		st.Healthy = false
		st.ConsecutiveFailures = 0
		if !ct.Running && cond.StopAnyway {
			// A start that failed may still be carried out: stop it anyway
			// (the engine orders the stop after a start it is running).
			g.log.Info("stopping Synapse although it is not running: a start that failed may still be carried out",
				"reason", st.Reason)
			if err := g.stop(ctx, ct.ID); err != nil {
				st.Running = true
				return fail(err)
			}
			return st, nil
		}
		if !ct.Running {
			return st, nil
		}
		g.log.Warn("stopping Synapse: it must not run on this node", "reason", st.Reason)
		// Not healthy from here on, whatever the stop's outcome.
		g.publish(st)
		if err := g.stop(ctx, ct.ID); err != nil {
			st.Running = true
			return fail(err)
		}
		st.Running = false
		return st, nil
	}

	// Allowed, but something else would start this container. Never start
	// it ourselves; leave a running one alone, since this node is the
	// legitimate leader, and report the problem.
	if auto {
		if !ct.Running {
			st.Reason = "container is misconfigured: " + why
			return fail(fmt.Errorf("refusing to start Synapse: %s", why))
		}
		g.log.Error("Synapse container is misconfigured", "problem", why)
	}

	if !ct.Running {
		g.log.Info("starting Synapse")
		if err := g.start(ctx, cond, ct.ID); err != nil {
			st.Reason = "start failed"
			if errors.Is(err, ErrStartRefused) {
				st.Reason = "start refused"
			}
			return fail(fmt.Errorf("start Synapse: %w", err))
		}
		st.Running = true
		st.Healthy = false
		st.Passed, st.FailedSincePass = false, 0
		st.ConsecutiveFailures = 0
		st.LastStart = g.now()
		g.lastCheck = time.Time{}
		return st, nil
	}

	if st.LastStart.IsZero() {
		// Already running when the agent first looked (for example after an
		// agent restart). Use the engine's start time for the grace period.
		st.LastStart = ct.StartedAt
	}

	// Health supervision, rate limited to the configured interval.
	if g.health == nil || g.now().Sub(g.lastCheck) < g.opts.HealthInterval {
		return st, nil
	}
	g.lastCheck = g.now()

	if err := g.health.Check(ctx); err == nil {
		if !st.Healthy {
			g.log.Info("Synapse is healthy")
		}
		st.Healthy = true
		st.Passed, st.FailedSincePass = true, 0
		st.ConsecutiveFailures = 0
		return st, nil
	} else if ctx.Err() != nil {
		return st, ctx.Err()
	} else {
		st.Healthy = false
		if st.Passed {
			st.FailedSincePass++
		}
		st.LastError = "health check: " + err.Error()
	}

	if g.now().Sub(st.LastStart) < g.opts.StartupGrace {
		// Still starting up; do not count this against it.
		return st, nil
	}
	st.ConsecutiveFailures++
	if st.ConsecutiveFailures < g.opts.HealthFailures {
		return st, nil
	}

	// A health failure never changes the node's role. Restart in place.
	g.log.Warn("restarting Synapse after failed health checks", "failures", st.ConsecutiveFailures)
	g.publish(st)
	if err := g.stop(ctx, ct.ID); err != nil {
		return fail(err)
	}
	st.Running = false
	g.publish(st)
	if err := g.start(ctx, cond, ct.ID); err != nil {
		st.Reason = "restart failed"
		return fail(fmt.Errorf("restart Synapse: %w", err))
	}
	st.Running = true
	st.Passed, st.FailedSincePass = false, 0
	st.Restarts++
	st.ConsecutiveFailures = 0
	st.LastStart = g.now()
	return st, nil
}

// Stop stops Synapse and confirms it is not running. It is used by
// operations such as switchover that need Synapse down before continuing.
func (g *Gate) Stop(ctx context.Context) error {
	_, err := g.Reconcile(ctx, Conditions{})
	return err
}

// ErrStillRunning reports that the container could not be brought down.
var ErrStillRunning = errors.New("the Synapse container is still running")

// stop asks the container to exit, kills it if it has not exited within the
// stop timeout, and verifies it is gone. The caller's context may already
// be near its deadline or cancelled; stopping must still complete, so the
// work runs on its own deadline.
func (g *Gate) stop(ctx context.Context, id string) error {
	budget := g.opts.StopTimeout + g.opts.VerifyTimeout + 10*time.Second
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()

	// The engine sends SIGTERM, then SIGKILL after the timeout.
	stopErr := g.eng.Stop(ctx, id, g.opts.StopTimeout)

	running, err := g.isRunning(ctx, id)
	if err == nil && !running {
		return nil
	}

	g.log.Warn("Synapse did not stop; killing it", "stop_error", stopErr, "inspect_error", err)
	killErr := g.eng.Kill(ctx, id)

	// Wall-clock time: this bounds a real wait, independent of the
	// injectable clock used for health-check scheduling.
	deadline := time.Now().Add(g.opts.VerifyTimeout)
	for {
		running, err = g.isRunning(ctx, id)
		if err == nil && !running {
			return nil
		}
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
	return fmt.Errorf("%w after stop and kill: %w", ErrStillRunning,
		errors.Join(wrapNonNil("stop", stopErr), wrapNonNil("kill", killErr), wrapNonNil("inspect", err)))
}

func wrapNonNil(what string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", what, err)
}

func (g *Gate) isRunning(ctx context.Context, id string) (bool, error) {
	ct, err := g.eng.Inspect(ctx, id)
	if errors.Is(err, engine.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	return ct.Running, nil
}
