package agent

// The lease guard (design D20, D32).
//
// Whether Synapse may run is the serving machine's to say (internal/serve):
// MayRun is true only under a record this node wrote in this process (or
// kept at the agent's start under rule 5), with its wait over and its lease
// running on the monotonic, the wall and the boot clock (which counts
// suspend and is never stepped). The lease ends at
//
//	confirmed + L - (ceil(stop_timeout) + 2 s)
//
// where confirmed is the start of the last read or write that showed the
// record. The lease guard is a goroutine of its own that asks the machine
// (NeedStop) and stops Synapse through the engine when it must not run and
// is not confirmed down, or a start is in flight or in doubt. It never steps
// the machine, takes no lock held across I/O (not the semaphore, the gate's
// or the watchdog's), and makes no engine call but Synapse's Find, Stop,
// Kill and Inspect, so neither a stuck tick, a long gate call nor the
// watchdog's checks hold it up. What it stopped, the tick and the commands
// tell the machine when they next look (an observation counts as "down"
// only when no start was granted, no start's result came in and no start
// token ended since it began). It also cancels a start
// in flight under a lease that has ended; the start's own context ends at
// the lease's stop.
//
// Why two Synapses never overlap, and why a release is safe: see
// internal/serve. A start that the engine carries out late, or one that
// anything else makes, runs Synapse only while the start token allows it
// (D33, start_token.go): every Synapse that exists was started while this
// node's lease allowed a start, so the lease bounds it whatever the engine
// does. What this does not cover: an agent process that is frozen or dead
// stops nothing (Patroni still fences the database); and D33's case of a
// token whose delete failed while the host's wall clock is stepped back
// past its time.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

const (
	// guardPoll is the longest the guards sleep between two looks. It also
	// lets an injected test clock be noticed.
	guardPoll = 250 * time.Millisecond
	// startMargin is how much of the lease must be left, before the stop
	// would begin, for a start to be allowed.
	startMargin = time.Second
)

// stopBudget is how long before the deadline the stop begins.
func (a *Agent) stopBudget() time.Duration { return a.cfg.SynapseStopBudget() }

func (a *Agent) kickGuard() {
	select {
	case a.am.kick <- struct{}{}:
	default:
	}
}

// autoGuard runs until ctx ends: the lease guard and the database watchdog's
// guard, each in its own goroutine, whatever the tick is doing.
func (a *Agent) autoGuard(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); a.guardLoop(ctx, a.am.kick, a.leaseGuardOnce) }()
	go func() { defer wg.Done(); a.guardLoop(ctx, nil, a.fenceGuardOnce) }()
	wg.Wait()
	a.am.bg.Wait()
}

func (a *Agent) guardLoop(ctx context.Context, kick <-chan struct{}, once func(context.Context) time.Duration) {
	for {
		next := once(ctx)
		t := time.NewTimer(min(max(next, 10*time.Millisecond), guardPoll))
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-kick:
			t.Stop()
		case <-t.C:
		}
	}
}

// guardOnce is one look of both guards, one after the other, waiting for a
// withdrawal the lease guard began (for tests).
func (a *Agent) guardOnce(ctx context.Context) time.Duration {
	d := a.leaseGuardOnce(ctx)
	a.am.bg.Wait()
	return min(d, a.fenceGuardOnce(ctx))
}

// leaseGuardOnce looks once and returns how long until it needs to look
// again. When the machine says Synapse is to be stopped, it stops it (at
// most once a second), whatever the tick is doing.
func (a *Agent) leaseGuardOnce(ctx context.Context) time.Duration {
	am := a.am
	now := a.serveClock()
	am.mu.Lock()
	s, cancelStart, last := am.sm, am.startCancel, am.guardTry
	am.mu.Unlock()
	if !s.NeedStop(now) {
		return min(guardPoll, s.Next(now))
	}
	// A sync cycle in flight ends here, not at the tick (D40): a cycle asks
	// whether it may push only when it begins, and pushes from a node that
	// no longer serves overwrite the files of the one that does next. The
	// receiving node refuses them as well, whatever this node does.
	a.cancelSync()
	if s.Starting() && cancelStart != nil {
		// A start in flight under a lease that has ended returns first.
		cancelStart()
	}
	wall := a.now()
	if d := wall.Sub(last); d < time.Second {
		return time.Second - d
	}
	am.mu.Lock()
	am.guardTry = wall
	am.mu.Unlock()
	why := s.WhyNot(now)
	// D39: out of the traffic first, without the engine; a start granted
	// meanwhile is announced again by the tick.
	a.withdrawAsync(ctx)
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.guardWaitFor())
	defer cancel()
	ct, err := a.eng.Find(sctx, a.synapseRef)
	if err != nil {
		a.log.Error("Synapse must not run, but its container cannot be looked up; trying again", "reason", why, "error", err)
		if !errNotFound(err) {
			a.warn.set(wAutoLease, "Synapse must not run here ("+why+"), but the container engine did not answer the lookup of "+
				"its container ("+err.Error()+"), so whether it runs is not known; its lease watcher stops it when the serving "+
				"lease ends (D39), and synha keeps trying")
		}
		return guardPoll
	}
	// Asked again after the engine's answer: a start granted meanwhile (a new
	// lease) is not stopped (m4).
	now = a.serveClock()
	if s = a.serveState(); !s.NeedStop(now) {
		return guardPoll
	}
	doubt := s.InDoubt(now)
	if !ct.Running && !doubt {
		// Down; the tick tells the machine when it next looks.
		a.warn.clear(wAutoLease)
		return guardPoll
	}
	if ct.Running {
		a.log.Error("Synapse must not run here; stopping it now", "reason", why)
	} else {
		a.log.Debug("stopping Synapse although it is not running: a start may still be carried out", "reason", why)
	}
	// A start granted meanwhile (a new lease) is not killed: the stop's
	// kill fallback asks the machine again first (m4).
	stillDue := func() bool { return a.serveState().NeedStop(a.serveClock()) }
	if err := a.stopContainerIf(sctx, ct.ID, a.cfg.Synapse.StopTimeout, stillDue); err != nil {
		var running *stillRunningError
		if errors.As(err, &running) {
			a.log.Error("could not stop Synapse; trying again", "error", err)
			a.warn.set(wAutoLease, "Synapse could not be stopped although it must not run here: "+err.Error())
		} else {
			// The engine did not say: Synapse may well be down already.
			a.log.Error("the container engine did not answer the stop of Synapse; trying again", "error", err)
			a.warn.set(wAutoLease, "Synapse must not run here ("+why+"), but the container engine did not answer its stop ("+
				err.Error()+"), so whether it is stopped is not known; its lease watcher stops it when the serving lease "+
				"ends (D39), and synha keeps trying")
		}
		return guardPoll
	}
	if ct.Running {
		if g, ok := a.gate.(interface{ MarkStopped(string) }); ok {
			g.MarkStopped(why)
		}
		a.log.Warn("Synapse stopped: it must not run here", "reason", why)
	}
	a.warn.clear(wAutoLease)
	return guardPoll
}

// withdrawAsync withdraws from the traffic backend without waiting, one
// withdrawal at a time.
func (a *Agent) withdrawAsync(ctx context.Context) {
	am := a.am
	if !am.withdrawing.CompareAndSwap(false, true) {
		return
	}
	am.bg.Add(1)
	go func() {
		defer am.bg.Done()
		defer am.withdrawing.Store(false)
		a.autoWithdraw(context.WithoutCancel(ctx))
	}()
}

// stopContainer stops a container within timeout, kills it if it is still
// running, and confirms it is down.
func (a *Agent) stopContainer(ctx context.Context, id string, timeout time.Duration) error {
	return a.stopContainerIf(ctx, id, timeout, nil)
}

// stopContainerIf is stopContainer whose kill fallback happens only while
// due (nil: always) still says so.
//
// It returns a *stillRunningError only when the engine answered that the
// container still runs after the stop and the kill; any other error means
// the engine did not answer, and the container may be down or not.
//
// The looks after the stop and after the kill get at least stopLook of
// their own, as fenceKill's: a stop or a kill without an answer may have
// used up ctx, and the engine may answer again. The stop and the kill
// themselves are sent only within ctx.
func (a *Agent) stopContainerIf(ctx context.Context, id string, timeout time.Duration, due func() bool) error {
	stopErr := a.eng.Stop(ctx, id, timeout)
	lctx, lcancel := lookContext(ctx, stopLook)
	ct, err := a.eng.Inspect(lctx, id)
	lcancel()
	if err == nil && !ct.Running {
		return nil
	}
	if due != nil && !due() {
		return nil
	}
	killErr := a.eng.Kill(ctx, id)
	deadline := time.Now().Add(10 * time.Second)
	lctx, lcancel = lookContext(ctx, stopLook)
	defer lcancel()
	for {
		ct, err := a.eng.Inspect(lctx, id)
		if err == nil && !ct.Running {
			return nil
		}
		if errNotFound(err) {
			return nil
		}
		if !time.Now().Before(deadline) || lctx.Err() != nil {
			if err == nil {
				return &stillRunningError{err: errors.Join(stopErr, killErr)}
			}
			return fmt.Errorf("no answer from the container engine after the stop and the kill: %w", errors.Join(stopErr, killErr, err))
		}
		select {
		case <-lctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// stopLook is the least time a look at a container after a stop or a kill
// gets (stopContainerIf).
const stopLook = 5 * time.Second

// lookContext is ctx when it has at least d left, and otherwise a context
// of its own that ends d from now.
func lookContext(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) >= d {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(context.WithoutCancel(ctx), d)
}

// guardWaitFor is how long the guard waits for the engine in one look: the
// stop with its kill, and 15 s more.
func (a *Agent) guardWaitFor() time.Duration {
	if a.guardWait > 0 {
		return a.guardWait
	}
	return a.stopBudget() + 15*time.Second
}

func errNotFound(err error) bool { return err != nil && errors.Is(err, engine.ErrNotFound) }

// stillRunningError: the engine answered that the container still runs
// after a stop and a kill.
type stillRunningError struct{ err error }

func (e *stillRunningError) Error() string {
	if e.err == nil {
		return "still running after stop and kill"
	}
	return "still running after stop and kill: " + e.err.Error()
}

func (e *stillRunningError) Unwrap() error { return e.err }

// waitWarning shows the claim's wait in status.
func (a *Agent) waitWarning(left time.Duration) {
	if left <= 0 {
		a.warn.clear(wAutoWait)
		return
	}
	a.warn.set(wAutoWait, fmt.Sprintf("this node took over the leader record from a leader that did not release it, and waits "+
		"%s more (auto.serve_lease %s + %s in all) before it starts Synapse, so that the old leader's Synapse has certainly stopped",
		left.Round(time.Second), a.cfg.Auto.ServeLease, config.ServeLeaseSlack))
}
