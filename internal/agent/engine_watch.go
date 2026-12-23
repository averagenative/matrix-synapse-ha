package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// engineSlow is how long a call to the container engine may go unanswered
// before status says that the engine does not answer (D39).
const engineSlow = 5 * time.Second

// engineWatch reports a container engine that does not answer (D39): a
// lookup, inspection, start, stop or kill that has waited engineSlow or
// longer, or that ended without an answer from the engine (a timeout or a
// broken connection; an HTTP error, "no such container" and a caller's
// cancel are not counted). The warning lasts while such a call waits, and
// after a call without an answer until a later call is answered.
type engineWatch struct {
	now  func() time.Time
	slow time.Duration

	mu       sync.Mutex
	report   func(msg string) // "" clears; nil until the agent is built
	next     uint64
	inflight map[uint64]engineCall
	failed   string
	shown    string
}

type engineCall struct {
	op string
	// since is when the call began on the agent's clock, for the message;
	// started on this process's monotonic clock, for how long it waits.
	since, started time.Time
	// late: it has waited slow or longer.
	late bool
}

func newEngineWatch(now func() time.Time) *engineWatch {
	if now == nil {
		now = time.Now
	}
	return &engineWatch{now: now, slow: engineSlow, inflight: map[uint64]engineCall{}}
}

// setReport installs where the warning goes and shows the current one.
func (w *engineWatch) setReport(report func(string)) {
	w.mu.Lock()
	w.report, w.shown = report, ""
	w.mu.Unlock()
	w.update()
}

// begin records a call to the engine; done records its answer.
func (w *engineWatch) begin(op string) (done func(error)) {
	w.mu.Lock()
	w.next++
	id := w.next
	w.inflight[id] = engineCall{op: op, since: w.now(), started: time.Now()}
	slow := w.slow
	w.mu.Unlock()
	t := time.AfterFunc(slow, func() {
		w.mu.Lock()
		c, ok := w.inflight[id]
		if ok {
			c.late = true
			w.inflight[id] = c
		}
		w.mu.Unlock()
		w.update()
	})
	return func(err error) {
		t.Stop()
		w.mu.Lock()
		delete(w.inflight, id)
		var api *engine.APIError
		switch {
		case err == nil || errors.Is(err, engine.ErrNotFound) || errors.As(err, &api):
			// An answer, if not the one wanted.
			w.failed = ""
		case errors.Is(err, context.Canceled):
			// The caller gave up; the engine has not said anything.
		default:
			w.failed = fmt.Sprintf("%s failed at %s: %v", op, w.now().UTC().Format("15:04:05"), err)
		}
		w.mu.Unlock()
		w.update()
	}
}

// update shows what is true now.
func (w *engineWatch) update() {
	w.mu.Lock()
	var oldest *engineCall
	for _, c := range w.inflight {
		if c.late && (oldest == nil || c.started.Before(oldest.started)) {
			cc := c
			oldest = &cc
		}
	}
	msg := ""
	switch {
	case oldest != nil:
		// The wait as it was when the call became late, so that the message
		// does not change while it lasts.
		msg = fmt.Sprintf("the container engine does not answer: %s has waited %s or longer (since %s UTC)", oldest.op,
			w.slow.Round(time.Second), oldest.since.UTC().Format("15:04:05"))
	case w.failed != "":
		msg = "the container engine does not answer: " + w.failed
	}
	if msg != "" {
		msg += "; synha cannot start, stop or kill containers through it meanwhile. In automatic mode Synapse's lease " +
			"watcher still stops Synapse when its serving lease ends (D39); check the engine (`podman info` or `docker info`)"
	}
	report := w.report
	changed := msg != w.shown && report != nil
	if changed {
		w.shown = msg
	}
	w.mu.Unlock()
	if changed {
		report(msg)
	}
}

// watchedEngine is the engine with its lookups and lifecycle calls watched.
type watchedEngine struct {
	engine.Engine
	w *engineWatch
}

func (w *engineWatch) wrap(e engine.Engine) *watchedEngine { return &watchedEngine{Engine: e, w: w} }

func (e *watchedEngine) Find(ctx context.Context, ref engine.Ref) (engine.Container, error) {
	done := e.w.begin("looking up container " + ref.Name + ref.Label)
	ct, err := e.Engine.Find(ctx, ref)
	done(err)
	return ct, err
}

func (e *watchedEngine) Inspect(ctx context.Context, id string) (engine.Container, error) {
	done := e.w.begin("inspecting container " + shortID(id))
	ct, err := e.Engine.Inspect(ctx, id)
	done(err)
	return ct, err
}

func (e *watchedEngine) Start(ctx context.Context, id string) error {
	done := e.w.begin("starting container " + shortID(id))
	err := e.Engine.Start(ctx, id)
	done(err)
	return err
}

func (e *watchedEngine) Stop(ctx context.Context, id string, timeout time.Duration) error {
	done := e.w.begin("stopping container " + shortID(id))
	err := e.Engine.Stop(ctx, id, timeout)
	done(err)
	return err
}

func (e *watchedEngine) Kill(ctx context.Context, id string) error {
	done := e.w.begin("killing container " + shortID(id))
	err := e.Engine.Kill(ctx, id)
	done(err)
	return err
}

func shortID(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
