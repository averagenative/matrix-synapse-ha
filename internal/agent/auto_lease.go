package agent

// The serving lease (design D20).
//
// A leader may run Synapse only until its lease deadline: the start of the
// last read of the store that found the leader record naming this node at its
// epoch, plus auto.serve_lease (L), on the monotonic clock. Stopping takes up
// to the stop timeout (rounded up as the engine applies it) plus a little for
// the engine, so the guard goroutine begins the stop at
//
//	stopAt = deadline - (ceil(stop_timeout) + 2 s)
//
// independently of the tick, with a context the tick cannot cancel. A start
// is refused unless at least a second of that remains.
//
// Why two Synapses never overlap: another node replaces the record only with
// a compare-and-swap, and when the record it replaced named a node that had
// not released it, it waits L + 2 s from the acknowledgement of its own write
// before it starts Synapse. A read by the old leader that still saw its own
// record was linearized before that write, so it began before the
// acknowledgement, and the old leader's deadline is earlier than the
// acknowledgement plus L. The old leader's Synapse is therefore stopped
// before the new one can start, whatever Patroni does, whatever the wall
// clock does, and however long the old leader's tick is stuck. The two
// seconds cover the difference in clock rates over one lease and the
// engine's latency.
//
// What it does not cover: an agent process that is itself frozen or dead
// cannot stop anything. Patroni still fences the database (and the watchdog
// of auto_fence.go runs in the same process, so it does not help there).

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

const (
	// guardPoll is the longest the guard sleeps between two looks. It also
	// lets an injected test clock be noticed.
	guardPoll = 250 * time.Millisecond
	// startMargin is how much of the lease must be left, before the stop
	// would begin, for a start to be allowed.
	startMargin = time.Second
	// leaseRecheck is how long after it stopped Synapse at the end of a lease
	// the guard looks again, for a start that raced with the stop.
	leaseRecheck = 5 * time.Second
)

// serveLease is the leader's serving lease. Guarded by autoMode.mu.
type serveLease struct {
	// epoch is the term epoch the lease belongs to; 0 when there is none.
	epoch uint64
	// deadline: Synapse must be stopped by then.
	deadline time.Time
	// confirmedAt is the start of the last read (or write) that confirmed
	// the record.
	confirmedAt time.Time
	// waitUntil: Synapse is not started before then (a claim over a record
	// that was not released).
	waitUntil time.Time
	// revoked says why the lease was ended early; "" while it runs.
	revoked string
	// enforced is set once the guard has seen Synapse stopped after the
	// lease ended, and enforcedAt when.
	enforced   bool
	enforcedAt time.Time
	// lastTry is when the guard last tried to stop Synapse.
	lastTry time.Time
}

// stopBudget is how long before the deadline the stop begins.
func (a *Agent) stopBudget() time.Duration { return a.cfg.SynapseStopBudget() }

func (l serveLease) stopAt(budget time.Duration) time.Time {
	if l.deadline.IsZero() {
		return time.Time{}
	}
	return l.deadline.Add(-budget)
}

// over reports whether Synapse must not run under the lease at now.
func (l serveLease) over(now time.Time, budget time.Duration) (bool, string) {
	switch {
	case l.revoked != "":
		return true, l.revoked
	case l.epoch == 0:
		return false, ""
	case !now.Before(l.stopAt(budget)):
		return true, fmt.Sprintf("the leader record was last confirmed in the store %s ago, and the serving lease is %s",
			now.Sub(l.confirmedAt).Round(100*time.Millisecond), l.deadline.Sub(l.confirmedAt))
	case !now.Round(0).Before(l.stopAt(budget).Round(0)):
		// The monotonic clock does not advance while the machine is suspended
		// or the virtual machine is paused, so after a thaw it says the lease
		// still runs when, for every other node, it ended long ago. The wall
		// clock usually has jumped by then. Either clock ending the lease ends
		// it: a wall clock stepped forward costs a restart, never an overlap.
		return true, fmt.Sprintf("the wall clock is %s past the last confirmation of the leader record (the machine was suspended, or its clock was stepped), and the serving lease is %s",
			now.Round(0).Sub(l.confirmedAt.Round(0)).Round(100*time.Millisecond), l.deadline.Sub(l.confirmedAt))
	}
	return false, ""
}

func (l serveLease) waitLeft(now time.Time) time.Duration {
	if l.waitUntil.IsZero() || !now.Before(l.waitUntil) {
		return 0
	}
	return l.waitUntil.Sub(now)
}

// leaseStart begins the lease of a newly confirmed epoch.
func (a *Agent) leaseStart(epoch uint64, begin, waitUntil time.Time) {
	am := a.am
	am.mu.Lock()
	am.lease = serveLease{epoch: epoch, deadline: begin.Add(a.cfg.Auto.ServeLease), confirmedAt: begin, waitUntil: waitUntil}
	am.mu.Unlock()
	a.kickGuard()
}

// leaseRenew extends the lease of epoch to a read that began at begin and
// found the record naming this node at epoch. It never shortens it.
func (a *Agent) leaseRenew(epoch uint64, begin time.Time) {
	am := a.am
	am.mu.Lock()
	defer am.mu.Unlock()
	l := &am.lease
	if l.epoch != epoch || l.revoked != "" {
		return
	}
	if d := begin.Add(a.cfg.Auto.ServeLease); d.After(l.deadline) {
		l.deadline, l.confirmedAt = d, begin
	}
	if now := a.now(); now.Before(l.stopAt(a.stopBudget())) {
		l.enforced = false
	}
}

// leaseRevoke ends the lease now and wakes the guard, which stops Synapse
// without waiting for the tick. The term's confirmation ends with it: this
// node serves again only under a new lease, from a read (or a claim) that
// confirms its record again.
func (a *Agent) leaseRevoke(why string) {
	am := a.am
	am.mu.Lock()
	changed := am.lease.revoked == ""
	if changed {
		am.lease.revoked = why
		am.lease.enforced = false
	}
	am.term.confirmed = false
	am.mu.Unlock()
	if changed {
		a.kickGuard()
	}
}

// leaseValid reports whether Synapse may run now under the lease.
func (a *Agent) leaseValid() bool {
	am := a.am
	am.mu.Lock()
	l := am.lease
	am.mu.Unlock()
	over, _ := l.over(a.now(), a.stopBudget())
	return l.epoch != 0 && !over
}

func (a *Agent) kickGuard() {
	select {
	case a.am.kick <- struct{}{}:
	default:
	}
}

// autoStartGuard is the gate's start guard (P2): right before the engine is
// asked to start Synapse it checks again that this node's epoch is confirmed,
// the claim's wait is over, the lease leaves time, and Patroni's yes and
// Postgres's "accepts writes" are fresh. It holds startMu until the start
// request returns, and bounds that request by the start of the lease's stop.
func (a *Agent) autoStartGuard(ctx context.Context) (context.Context, func(), error) {
	am := a.am
	am.startMu.Lock()
	now := a.now()
	am.mu.Lock()
	l, t, yes, wy := am.lease, am.term, am.lastYes, am.writableYes
	am.mu.Unlock()
	budget := a.stopBudget()
	var err error
	over, why := l.over(now, budget)
	switch {
	case !t.active || !t.confirmed:
		err = fmt.Errorf("this node's epoch is not confirmed")
	case l.epoch != t.epoch:
		err = fmt.Errorf("no serving lease for epoch %d", t.epoch)
	case over:
		err = fmt.Errorf("the serving lease has ended: %s", why)
	case l.waitLeft(now) > 0:
		err = fmt.Errorf("waiting %s more for the previous leader's serving lease to end", l.waitLeft(now).Round(100*time.Millisecond))
	case l.stopAt(budget).Sub(now) < startMargin:
		err = fmt.Errorf("the serving lease would end within %s", l.stopAt(budget).Sub(now).Round(100*time.Millisecond))
	case yes.IsZero() || now.Sub(yes) > autoYesFresh:
		err = fmt.Errorf("the last answer from Patroni that this node leads is %s old", now.Sub(yes).Round(100*time.Millisecond))
	case wy.IsZero() || now.Sub(wy) > autoYesFresh:
		err = fmt.Errorf("Postgres last answered that it accepts writes %s ago", now.Sub(wy).Round(100*time.Millisecond))
	}
	if err != nil {
		am.startMu.Unlock()
		return nil, nil, err
	}
	sctx, cancel := context.WithTimeout(ctx, l.stopAt(budget).Sub(now))
	return sctx, func() { cancel(); am.startMu.Unlock() }, nil
}

// autoGuard runs until ctx ends: it stops Synapse when the serving lease ends
// and runs the database watchdog when the lock's deadline nears, whatever the
// tick is doing.
func (a *Agent) autoGuard(ctx context.Context) {
	for {
		next := a.guardOnce(ctx)
		t := time.NewTimer(min(max(next, 10*time.Millisecond), guardPoll))
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-a.am.kick:
			t.Stop()
		case <-t.C:
		}
	}
}

// guardOnce looks once and returns how long until it needs to look again.
func (a *Agent) guardOnce(ctx context.Context) time.Duration {
	now := a.now()
	budget := a.stopBudget()
	am := a.am
	am.mu.Lock()
	l := am.lease
	am.mu.Unlock()
	next := guardPoll
	over, why := l.over(now, budget)
	switch {
	case over && (!l.enforced || now.Sub(l.enforcedAt) < leaseRecheck) && now.Sub(l.lastTry) >= time.Second:
		a.leaseEnforce(ctx, l.epoch, why)
	case !over && l.epoch != 0:
		next = min(next, l.stopAt(budget).Sub(now))
	}
	if d := a.fenceGuard(ctx, now); d > 0 {
		next = min(next, d)
	}
	return next
}

// leaseEnforce stops Synapse because its lease ended. It goes to the engine
// directly, not through the gate, which a tick may hold for seconds; the
// stop's context does not end with the tick or with ctx.
func (a *Agent) leaseEnforce(ctx context.Context, epoch uint64, why string) {
	am := a.am
	// A start in flight returns first: its context ends at the stop time.
	am.startMu.Lock()
	am.mu.Lock()
	am.lease.lastTry = a.now()
	am.mu.Unlock()
	am.startMu.Unlock()

	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.stopBudget()+15*time.Second)
	defer cancel()
	ct, err := a.eng.Find(sctx, a.synapseRef)
	if err != nil {
		a.log.Error("the serving lease ended but the Synapse container cannot be found; trying again", "error", err)
		return
	}
	if ct.Running {
		a.log.Error("the serving lease ended; stopping Synapse now", "epoch", epoch, "reason", why)
		done := make(chan struct{})
		go func() { defer close(done); a.autoWithdraw(sctx) }()
		err = a.stopContainer(sctx, ct.ID, a.cfg.Synapse.StopTimeout)
		<-done
		if err != nil {
			a.log.Error("could not stop Synapse at the end of the serving lease; trying again", "error", err)
			a.warn.set(wAutoLease, "Synapse could not be stopped at the end of the serving lease: "+err.Error())
			return
		}
		if g, ok := a.gate.(interface{ MarkStopped(string) }); ok {
			g.MarkStopped("the serving lease ended: " + why)
		}
		a.log.Warn("Synapse stopped at the end of the serving lease", "epoch", epoch)
	}
	a.warn.clear(wAutoLease)
	am.mu.Lock()
	if !am.lease.enforced {
		am.lease.enforced, am.lease.enforcedAt = true, a.now()
	}
	am.mu.Unlock()
}

// stopContainer stops a container within timeout, kills it if it is still
// running, and confirms it is down.
func (a *Agent) stopContainer(ctx context.Context, id string, timeout time.Duration) error {
	stopErr := a.eng.Stop(ctx, id, timeout)
	if ct, err := a.eng.Inspect(ctx, id); err == nil && !ct.Running {
		return nil
	}
	killErr := a.eng.Kill(ctx, id)
	deadline := time.Now().Add(10 * time.Second)
	for {
		ct, err := a.eng.Inspect(ctx, id)
		if err == nil && !ct.Running {
			return nil
		}
		if errNotFound(err) {
			return nil
		}
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			return fmt.Errorf("still running after stop and kill: %w", errors.Join(stopErr, killErr, err))
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func errNotFound(err error) bool { return err != nil && errors.Is(err, engine.ErrNotFound) }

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
