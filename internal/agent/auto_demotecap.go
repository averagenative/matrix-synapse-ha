package agent

// The demote cap (design D50).
//
// A Patroni that cannot reach the store demotes its primary ("demoting self
// because DCS is not accessible and I was a leader", ha.py
// _handle_dcs_error, mode "offline"): it stops Postgres with a fast shutdown
// and no time limit (primary_stop_timeout applies only in synchronous mode),
// and its HA loop, which alone renews the leader lock, waits for that stop.
// Postgres's fast shutdown writes its shutdown checkpoint and then waits for
// every WAL sender to send the rest of the WAL and for the standby to confirm
// it, with no time limit either. Over a slow link that took 15 to 35 s, while
// the lock (ttl 30 s) has about 7 s left when the demote begins (23.2 s after
// the last renewal, D35): the lock lapsed, the standby, still behind, took
// it, and what it had not received was lost.
//
// So when all of these hold, the agent turns the shutdown into an immediate
// one (SIGQUIT to the postmaster, as `pg_ctl stop -m immediate` sends):
//   - auto.fence_postgres is on and auto.patroni.demote_stop_margin is not 0;
//   - Patroni, answering now, reports this node's Postgres a primary in state
//     "stopping" (Patroni sets "stopping" for its own stops only, and a
//     restart reports "restarting"; Patroni shutting down closes its REST API
//     first);
//   - this tick's read of the store shows the lock held by this node with at
//     most the margin left, or held by nobody;
//   - the same read shows no switchover or failover pending in Patroni's
//     failover key, and no handover of the agent's own runs: a switchover's
//     graceful demote must send the old primary's last WAL to the candidate,
//     which Patroni checks before it promotes, and keeps the lock renewed
//     meanwhile;
//   - in the container, postmaster.pid says "stopping" and the control file
//     says "shut down": the shutdown checkpoint is written, so the next start
//     needs no crash recovery (postgres.CutShutdown).
//
// The postmaster then ends at once, Patroni's stop returns, and Patroni
// starts Postgres again as a replica with all of its WAL. Its next HA cycle
// follows at once: while it still holds the lock it promotes again ("promoted
// self to leader because I had the session lock"), and nothing is lost. If
// the lock lapses anyway, this node is a replica whose WAL is ahead of the
// standby's, which Patroni's leader race takes into account, instead of a
// member whose stop hides its position. What the WAL senders had not sent is
// not lost by the cut: it is in this node's pg_wal.
//
// The cut runs beside the rest of the tick (it begins right after the poll,
// so a Synapse stop on Patroni's "stopping" does not delay it) and the tick
// waits for it before the watchdog. It is tried at most once a second. It
// does nothing in a tick that does not run, such as one held up by an
// operation; the shutdown then takes as long as before.

import (
	"context"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// ShutdownCutter is a Postgres that can end a shutdown that is past its
// shutdown checkpoint (D50).
type ShutdownCutter interface {
	CutShutdown(ctx context.Context) (postgres.ShutdownCut, string, error)
}

const (
	// demoteCutTimeout bounds one try: the container lookup and the exec.
	demoteCutTimeout = 3 * time.Second
	// demoteCutEvery is the least time between two tries.
	demoteCutEvery = time.Second
)

// demoteCutWhy says why this node's Postgres shutdown is to be cut short now
// (D50), or "" when it is not. v is a fresh answer from Patroni, sv this
// tick's read of the store.
func (a *Agent) demoteCutWhy(v patroniView, sv storeView, now time.Time) string {
	margin := a.cfg.Auto.Patroni.DemoteStopMargin
	self := a.cfg.NodeID
	if !a.cfg.Auto.FencePostgres || margin <= 0 || a.am.witness {
		return ""
	}
	if !v.asked || v.err != nil || v.status.Name != self || v.status.State != "stopping" || !v.status.IsPrimary() {
		return ""
	}
	if !sv.ok() || sv.failoverPending || a.am.handingOver.Load() {
		return ""
	}
	var lock string
	switch {
	case !sv.lockFound:
		lock = "the store shows no member holding the leader lock"
	case sv.lockHolder != self || !sv.ttlKnown:
		return ""
	default:
		left := sv.at.Add(max(sv.ttl, 0)).Sub(now)
		if left > margin {
			return ""
		}
		if left > 0 {
			lock = fmt.Sprintf("the leader lock this node holds ends in %s", left.Round(100*time.Millisecond))
		} else {
			lock = "the leader lock this node holds has ended"
		}
	}
	return fmt.Sprintf("Patroni is stopping this primary and does not renew the leader lock meanwhile; %s "+
		"(auto.patroni.demote_stop_margin %s) and no switchover is pending", lock, margin)
}

// demoteCapStart begins the cut when it is due, beside the rest of the tick,
// and returns the wait for it.
func (a *Agent) demoteCapStart(ctx context.Context, v patroniView, sv storeView) (wait func()) {
	now := a.now()
	why := a.demoteCutWhy(v, sv, now)
	if why == "" {
		return func() {}
	}
	pg, ok := a.postgres().(ShutdownCutter)
	if !ok {
		return func() {}
	}
	am := a.am
	am.mu.Lock()
	if !am.fence.cutTry.IsZero() && now.Sub(am.fence.cutTry) < demoteCutEvery {
		am.mu.Unlock()
		return func() {}
	}
	am.fence.cutTry = now
	am.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.demoteCut(ctx, pg, why)
	}()
	return func() { <-done }
}

// demoteCut is one try of the cut.
func (a *Agent) demoteCut(ctx context.Context, pg ShutdownCutter, why string) {
	cctx, cancel := context.WithTimeout(ctx, demoteCutTimeout)
	defer cancel()
	res, detail, err := pg.CutShutdown(cctx)
	am := a.am
	am.mu.Lock()
	seen := am.fence.cutSeen
	am.fence.cutSeen = string(res)
	if res == postgres.CutSent {
		am.fence.cuts++
		am.fence.lastCut, am.fence.lastCutWhy = a.now(), why
	}
	am.mu.Unlock()
	switch {
	case err != nil:
		a.log.Warn("could not cut Patroni's shutdown of this primary short", "why", why, "err", err)
	case res == postgres.CutSent:
		a.log.Warn("cut Patroni's shutdown of this primary short: immediate shutdown after the shutdown checkpoint, "+
			"so that Patroni starts it again before the leader lock lapses", "why", why, "detail", detail)
	case res == postgres.CutFailed:
		a.log.Warn("could not cut Patroni's shutdown of this primary short", "why", why, "detail", detail)
	case string(res) != seen:
		// Waiting for the shutdown checkpoint, or no shutdown any more: said
		// once, not every second.
		a.log.Info("Patroni's shutdown of this primary is not cut short", "why", why, "found", res, "detail", detail)
	}
}
