package agent

// The database's software watchdog (design D21).
//
// Patroni demotes a primary that cannot renew its leader lock, but only while
// its own loop runs. A Patroni that is frozen (SIGSTOP, a stalled process) or
// whose HA loop hangs while its REST thread answers leaves Postgres writable
// after the lock has expired and the other node has promoted. A container
// cannot count on /dev/watchdog, so the agent watches the lock itself.
//
// With every poll the agent reads Patroni's leader key and, when the key names
// this node, the remaining life of its lease. The database deadline is the
// read's start plus that remaining time, on the monotonic clock. It acts when
//
//	(a) a fresh read shows the key held by another node or by none while this
//	    node's last deadline has passed, or held by another node at all; or
//	(b) the deadline is less than fenceMargin away,
//
// and the local Postgres is not confirmed unable to accept writes. Then it
// kills the Postgres container with SIGKILL through the engine, which ends
// every backend at once, and starts the container again: an engine kill
// counts as a manual stop for Docker and Podman alike, so the restart policy
// does not bring it back. Patroni comes back, sees who holds the lock, and
// rejoins as a replica.
//
// The deadline belongs to one tenure: a fresh read that shows the lock held
// by another node clears it, so that it cannot fire when this node later
// takes the lock again and promotes. The guard goroutine runs rule (b) only
// when the tick has had no fresh read for fenceGuardStale (the store is
// unreadable or the tick is stuck); otherwise the tick decides on a fresh
// view, and reads the store once more right before a kill.
//
// It is armed only once this process has seen the store name this node as
// the lock holder, or has seen the local Postgres as a primary (Patroni's live
// role, or the agent's own writable check). Rule (b) needs a deadline, so it
// is armed only by having seen this node hold the lock. A replica that never
// led in this process's lifetime is never looked at, and a first bring-up,
// when Postgres runs as primary before Patroni has taken any lock, cannot
// trigger it.
//
// "Confirmed unable to accept writes", from a fresh look each time:
//   - pg_is_in_recovery() answers true (through the agent's session first,
//     else a one-shot exec, see postgres.ProbeRecovery);
//   - or no answer, and standby.signal is in the data directory (Patroni
//     writes it before it starts Postgres as a replica);
//   - or no answer and no server answers on the socket at all (pg_isready:
//     no response), as during Patroni's own demote between the stop and the
//     start as a replica;
//   - or the container is not running.
//
// Anything else, including a failed probe, counts as "may accept writes".
//
// False kills, case by case (defaults: ttl 30 s, loop_wait 10 s,
// retry_timeout 10 s):
//  1. Healthy Patroni, this node leads, the agent reads the store: the lease
//     is renewed every loop_wait, so the remaining time never drops below
//     about ttl - loop_wait - retry_timeout = 10 s. No trigger.
//  2. Healthy Patroni hands the lock over (switchover, failover, a demote of
//     its own): Patroni stops Postgres before it deletes the key, and starts
//     it again only as a replica with standby.signal. When the agent sees
//     the key held by the other node, the probe finds no server or
//     standby.signal or a replica. No kill.
//  3. The whole node is cut off: Patroni cannot renew either. Measured in
//     the end-to-end suite, it begins to demote 23.2 s after its last
//     renewal (loop_wait + retry_timeout + retry_timeout / 3), stopping
//     Postgres ("offline"); the lock expires at that renewal + ttl (30 s), and
//     rule (b) acts at expiry - 2 s, so 4.8 s after the demote began when the
//     agent saw that last renewal. The probe finds no server, a replica, or
//     a server shutting down while Patroni reports that it is stopping it
//     (its own fast shutdown can hang in "shutting down" while a WAL sender
//     waits on the replica it can no longer reach, up to wal_sender_timeout);
//     no kill. Only a Patroni slow enough to take its whole budget
//     (loop_wait + 2 x retry_timeout = ttl) is still primary then, and then
//     the kill is the point.
//     Not covered: the agent cannot have seen a renewal that happened after
//     its last successful read and before the cut (a window of about one
//     poll, so about one isolation in ten with loop_wait 10 s). Its deadline
//     is then up to loop_wait too early, and rule (b) can act up to about
//     5 s before the healthy Patroni's own demote: the database is killed
//     instead of stopped. That is safe, since the kill comes earlier, not
//     later; it cannot be told apart from a Patroni that hung right after
//     that renewal, whose lock really does run out at the earlier time.
//     With ttl - 2 s - (loop_wait + 1 s) >= loop_wait + 4/3 retry_timeout
//     (for example loop_wait 5 s with ttl 30 s and retry_timeout 10 s) the
//     case cannot occur.
//  4. The agent cannot reach the store, but Patroni can (the agent's own
//     network, certificates or CPU): Patroni renews, and the agent's deadline
//     runs out from its last read. This is the one false kill the design
//     accepts. It needs every etcd endpoint unreachable from the agent for
//     about the lock's remaining life (about 28 s), and Synapse has already
//     stopped on its serving lease by then (L = 20 s), so the homeserver is
//     already down. It happens once per such outage: rule (b) is not used
//     again until a fresh read shows the lock renewed. Patroni comes back,
//     finds that it still holds the lock, and resumes as primary.
//  5. Healthy replica, the other node leads: never armed, or armed from an
//     earlier term and every probe finds a replica. No kill.
//  6. A probe that fails (engine exec error, a server rejecting connections
//     while it starts without standby.signal) counts as "may accept writes":
//     with the lock elsewhere, a kill restarts a database that would have
//     been a replica anyway. A kill on such an unknown answer is not
//     repeated within fenceRekill, so a probe that keeps failing cannot kill
//     in a loop; a definite "primary" is acted on every time.
//
// Not covered: a freeze of the whole node (agent included) for longer than
// the ttl. On thaw the old primary can accept commits until Patroni's next
// loop or this agent's next poll, about up to two seconds. Only synchronous
// replication or a hardware watchdog closes that window.

import (
	"context"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

const (
	// fenceMargin is how long before the lock's deadline rule (b) acts.
	fenceMargin = 2 * time.Second
	// fenceRekill is the least time between two kills on an unknown probe.
	fenceRekill = 30 * time.Second
	// fenceProbeTimeout bounds the session check, and fenceExecTimeout the
	// one-shot probe.
	fenceProbeTimeout = time.Second
	fenceExecTimeout  = 3 * time.Second
	// fenceRereadTimeout bounds the second read of the store before a kill.
	fenceRereadTimeout = time.Second
	// fenceGuardStale is how old the tick's last fresh read must be before
	// the guard runs rule (b) itself.
	fenceGuardStale = 2 * time.Second
	// fenceProbeReuse is how long a one-shot probe that found Postgres
	// unable to accept writes is used again instead of a new exec.
	fenceProbeReuse = 10 * time.Second
)

// pgFenceState is the watchdog's view. Guarded by autoMode.mu.
type pgFenceState struct {
	// sawSelf: this process has seen the store name this node as the lock
	// holder; sawPrimary: it has seen the local Postgres as a primary.
	sawSelf, sawPrimary bool
	// deadline is the lock's end from the last read that found this node
	// holding it, and deadlineAt that read's start.
	deadline, deadlineAt time.Time
	// freshAt is when the last successful store read began.
	freshAt time.Time
	// staleKilled: a kill under rule (b) happened, and no read has shown the
	// lock renewed since.
	staleKilled bool
	lastEval    time.Time
	// The last kill, and what the last evaluation found.
	kills       int
	lastKill    time.Time
	lastKillWhy string
	lastUnknown bool
	lastCheck   string
	lastCheckAt time.Time
	// probe is the last one-shot probe.
	probe probeResult
}

// PostgresFenceStatus is the database watchdog in status.
type PostgresFenceStatus struct {
	// Enabled is auto.fence_postgres.
	Enabled bool `json:"enabled"`
	// Armed is set once this agent has seen this node hold the lock or its
	// Postgres as primary.
	Armed bool `json:"armed"`
	// LockDeadlineIn is how long the lock this node holds has left, as the
	// agent last read it; empty when this node does not hold it.
	LockDeadlineIn string    `json:"lock_deadline_in,omitempty"`
	Kills          int       `json:"kills"`
	LastKill       time.Time `json:"last_kill,omitzero"`
	LastKillReason string    `json:"last_kill_reason,omitempty"`
	LastCheck      string    `json:"last_check,omitempty"`
	// PatroniWatchdog is auto.patroni.watchdog, and PatroniWatchdogFailed
	// Patroni's own report that its watchdog device is unhealthy.
	PatroniWatchdog       string `json:"patroni_watchdog"`
	PatroniWatchdogFailed bool   `json:"patroni_watchdog_failed,omitempty"`
}

// autoFence runs the watchdog on what a poll saw (the guard passes empty
// views: it only has the deadline). from names the caller for the log.
func (a *Agent) autoFence(ctx context.Context, v patroniView, sv storeView, from string) {
	if !a.cfg.Auto.FencePostgres {
		return
	}
	am := a.am
	am.fenceMu.Lock()
	defer am.fenceMu.Unlock()
	self := a.cfg.NodeID
	now := a.now()

	am.mu.Lock()
	f := &am.fence
	f.lastEval = now
	if sv.ok() {
		f.freshAt = sv.at
		if sv.lockFound && sv.lockHolder == self {
			f.sawSelf = true
			if sv.ttlKnown {
				if sv.ttl < 0 {
					f.deadline = sv.at
				} else {
					f.deadline = sv.at.Add(sv.ttl)
				}
				f.deadlineAt = sv.at
				if sv.ttl > fenceMargin {
					f.staleKilled = false
				}
			}
		} else if sv.lockFound {
			// Another node holds the lock: this node's deadline belongs to
			// a past tenure (rule (a) covers the present), and must not
			// fire later, for example when this node takes the lock again
			// and promotes.
			f.deadline, f.deadlineAt = time.Time{}, time.Time{}
		}
	}
	if v.err == nil && v.asked && v.status.IsPrimary() {
		f.sawPrimary = true
	}
	armed := f.sawSelf || f.sawPrimary
	deadline, staleKilled := f.deadline, f.staleKilled
	am.mu.Unlock()
	if !armed {
		return
	}

	var why string
	stale := false
	switch {
	case sv.ok() && sv.lockFound && sv.lockHolder != self:
		why = fmt.Sprintf("the store shows the leader lock held by %s", sv.lockHolder)
	case !deadline.IsZero() && !now.Before(deadline.Add(-fenceMargin)):
		stale = !sv.ok()
		if stale && staleKilled {
			return
		}
		left := deadline.Sub(now)
		switch {
		case sv.ok() && !sv.lockFound:
			why = fmt.Sprintf("the store shows no member holding the leader lock, and this node's lock ended %s ago", (-left).Round(100*time.Millisecond))
		case left > 0:
			why = fmt.Sprintf("the leader lock this node holds ends in %s and has not been renewed", left.Round(100*time.Millisecond))
		default:
			why = fmt.Sprintf("the leader lock this node held ended %s ago", (-left).Round(100*time.Millisecond))
		}
		if stale {
			why += " (the store has not been readable since " + a.agoString(now, a.fenceFresh()) + ")"
		}
	default:
		return
	}
	a.fenceCheck(ctx, why, stale, from)
}

func (a *Agent) fenceFresh() time.Time {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return a.am.fence.freshAt
}

func (a *Agent) agoString(now, t time.Time) string {
	if t.IsZero() {
		return "this agent started"
	}
	return now.Sub(t).Round(100*time.Millisecond).String() + " ago"
}

// fenceCheck looks at the local Postgres and kills its container unless it
// is confirmed unable to accept writes. The caller holds fenceMu.
func (a *Agent) fenceCheck(ctx context.Context, why string, stale bool, from string) {
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fenceExecTimeout+fenceProbeTimeout+15*time.Second)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil {
		a.fenceNote(fmt.Sprintf("%s, but the Postgres container cannot be found: %v", why, err))
		return
	}
	if !ct.Running {
		a.fenceNote(why + "; the Postgres container is not running")
		return
	}
	state, detail := a.fenceProbe(fctx)
	if state == postgres.RecoveryShuttingDown {
		// A fast or immediate shutdown commits nothing more; a smart one
		// still lets open sessions commit. Patroni stops Postgres only in
		// fast or immediate mode, and a live answer from it that it is
		// stopping Postgres tells the two apart. Without one it counts as
		// may accept writes.
		if v, ok := a.freshPatroniView(); ok && (v.status.State == "stopping" || v.status.State == "stopped") {
			detail += fmt.Sprintf("; Patroni reports Postgres %s, so this is its own fast shutdown", v.status.State)
			a.fenceNote(fmt.Sprintf("%s; the local Postgres cannot accept writes (%s: %s)", why, state, detail))
			return
		}
	}
	switch state {
	case postgres.RecoveryReplica, postgres.RecoveryStandbySignal, postgres.RecoveryNoServer, postgres.RecoveryContainerStopped:
		a.fenceNote(fmt.Sprintf("%s; the local Postgres cannot accept writes (%s: %s)", why, state, detail))
		return
	}
	am := a.am
	am.mu.Lock()
	recent := state != postgres.RecoveryPrimary && am.fence.lastUnknown && a.now().Sub(am.fence.lastKill) < fenceRekill
	am.mu.Unlock()
	if recent {
		a.fenceNote(fmt.Sprintf("%s; the local Postgres could not be checked (%s), and it was killed %s, so not again yet",
			why, detail, a.agoString(a.now(), am.fence.lastKill)))
		return
	}
	// Read the store once more right before the kill: Patroni takes the
	// lock before it promotes, so a promotion of this node that began after
	// the first read shows here. Not when the store was unreadable for this
	// decision: the read would only wait out its timeout, past the deadline.
	am.mu.Lock()
	ec := am.etcd
	am.mu.Unlock()
	if ec != nil && !stale {
		rctx, cancel := context.WithTimeout(fctx, fenceRereadTimeout)
		sv := a.readStore(rctx, ec)
		cancel()
		if sv.ok() && sv.lockFound && sv.lockHolder == a.cfg.NodeID && (!sv.ttlKnown || sv.ttl > fenceMargin) {
			a.fenceNote(fmt.Sprintf("%s, but a second read shows this node holding the lock with time left; not killed", why))
			if sv.ttlKnown {
				am.mu.Lock()
				am.fence.deadline, am.fence.deadlineAt, am.fence.freshAt = sv.at.Add(sv.ttl), sv.at, sv.at
				am.mu.Unlock()
			}
			return
		}
	}
	a.fenceKill(fctx, ct.ID, why, state, detail, stale, from)
}

// fenceProbe is the fresh look: the session first, which is cheap, then a
// one-shot exec when the session gives no answer.
func (a *Agent) fenceProbe(ctx context.Context) (postgres.Recovery, string) {
	qctx, cancel := context.WithTimeout(ctx, fenceProbeTimeout)
	inRec, err := a.postgres().InRecovery(qctx)
	cancel()
	switch {
	case err == nil && inRec:
		return postgres.RecoveryReplica, "pg_is_in_recovery() is true"
	case err == nil:
		return postgres.RecoveryPrimary, "pg_is_in_recovery() is false"
	}
	// The one-shot probe is an exec, which on Podman leaves helper
	// processes behind for minutes: a result that found Postgres unable to
	// accept writes is reused for a while. Postgres becomes writable again
	// only when Patroni starts or promotes it, which Patroni does only while
	// it holds the lock, and then nothing here triggers.
	am := a.am
	now := a.now()
	am.mu.Lock()
	p := am.fence.probe
	am.mu.Unlock()
	if !p.at.IsZero() && now.Sub(p.at) < fenceProbeReuse && probeSafe(p.state) {
		return p.state, fmt.Sprintf("the session failed (%v); %s (probed %s ago)", err, p.detail, now.Sub(p.at).Round(100*time.Millisecond))
	}
	pctx, cancel := context.WithTimeout(ctx, fenceExecTimeout)
	defer cancel()
	state, detail, perr := a.postgres().ProbeRecovery(pctx)
	if perr != nil {
		return postgres.RecoveryUnknown, fmt.Sprintf("the session failed (%v) and so did the probe (%v)", err, perr)
	}
	am.mu.Lock()
	am.fence.probe = probeResult{at: now, state: state, detail: detail}
	am.mu.Unlock()
	return state, fmt.Sprintf("the session failed (%v); %s", err, detail)
}

type probeResult struct {
	at     time.Time
	state  postgres.Recovery
	detail string
}

func probeSafe(s postgres.Recovery) bool {
	switch s {
	case postgres.RecoveryReplica, postgres.RecoveryStandbySignal, postgres.RecoveryNoServer, postgres.RecoveryContainerStopped:
		return true
	}
	return false
}

// freshPatroniView is the last answer from Patroni, when it answered within
// the last few seconds.
func (a *Agent) freshPatroniView() (patroniView, bool) {
	a.am.mu.Lock()
	v := a.am.view
	a.am.mu.Unlock()
	ok := v.asked && v.err == nil && !v.at.IsZero() && a.now().Sub(v.at) <= autoYesFresh
	return v, ok
}

func (a *Agent) fenceNote(s string) {
	a.am.mu.Lock()
	a.am.fence.lastCheck, a.am.fence.lastCheckAt = s, a.now()
	a.am.mu.Unlock()
}

// fenceKill kills the Postgres container and starts it again.
func (a *Agent) fenceKill(ctx context.Context, id, why string, state postgres.Recovery, detail string, stale bool, from string) {
	a.log.Error("FENCING POSTGRES: killing the local Postgres container, because the leader lock has moved on or is about to "+
		"expire while this database may still accept writes", "reason", why, "postgres", state, "detail", detail, "by", from)
	if err := a.autoSave(func(s *autoStateDisk) { s.PostgresRestartPending = true }); err != nil {
		a.log.Error("could not record the pending restart of Postgres; it is started again in this process", "error", err)
	}
	killErr := a.eng.Kill(ctx, id)
	down := false
	for deadline := time.Now().Add(5 * time.Second); ; {
		ct, err := a.eng.Inspect(ctx, id)
		if (err == nil && !ct.Running) || errNotFound(err) {
			down = true
			break
		}
		if !time.Now().Before(deadline) || ctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	now := a.now()
	am := a.am
	am.mu.Lock()
	f := &am.fence
	if down {
		f.kills++
		f.lastKill, f.lastKillWhy = now, why
		f.lastUnknown = state != postgres.RecoveryPrimary
		if stale || !f.deadline.IsZero() && !now.Before(f.deadline.Add(-fenceMargin)) {
			f.staleKilled = true
		}
		f.lastCheck, f.lastCheckAt = fmt.Sprintf("%s; Postgres was %s (%s): killed", why, state, detail), now
	}
	am.mu.Unlock()
	if !down {
		a.log.Error("FENCING POSTGRES FAILED: the Postgres container is still running after the kill", "error", killErr)
		a.warn.set(wAutoFence, fmt.Sprintf("the Postgres container could not be killed (%v) although %s; "+
			"stop it by hand if this node's Postgres is still a primary", killErr, why))
		return
	}
	a.warn.set(wAutoFence, fmt.Sprintf("the Postgres container was killed at %s because %s (Postgres: %s); "+
		"it is started again so that Patroni rejoins it as a replica", now.UTC().Format(time.RFC3339), why, state))
	a.fenceRestart(ctx, id)
}

// fenceRestart starts the killed container again.
func (a *Agent) fenceRestart(ctx context.Context, id string) {
	if err := a.eng.Start(ctx, id); err != nil {
		a.log.Error("could not start the Postgres container again after the kill; retrying on every tick", "error", err)
		return
	}
	a.log.Warn("started the Postgres container again after the kill; Patroni decides its role")
	if err := a.autoSave(func(s *autoStateDisk) { s.PostgresRestartPending = false }); err != nil {
		a.log.Warn("could not clear the pending restart of Postgres", "error", err)
	}
}

// autoFenceRestartPending finishes a restart that a kill left pending, also
// one an earlier agent process left.
func (a *Agent) autoFenceRestartPending(ctx context.Context) {
	am := a.am
	am.mu.Lock()
	pending := am.disk.PostgresRestartPending
	am.mu.Unlock()
	if !pending {
		return
	}
	am.fenceMu.Lock()
	defer am.fenceMu.Unlock()
	fctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil {
		return
	}
	if ct.Running {
		_ = a.autoSave(func(s *autoStateDisk) { s.PostgresRestartPending = false })
		return
	}
	a.fenceRestart(fctx, ct.ID)
}

// fenceGuard runs rule (b) from the guard when the tick has not looked
// lately, and returns how long until the deadline needs a look.
func (a *Agent) fenceGuard(ctx context.Context, now time.Time) time.Duration {
	if !a.cfg.Auto.FencePostgres {
		return 0
	}
	am := a.am
	am.mu.Lock()
	f := am.fence
	am.mu.Unlock()
	if !f.sawSelf || f.deadline.IsZero() || f.staleKilled {
		return 0
	}
	fireAt := f.deadline.Add(-fenceMargin)
	if now.Before(fireAt) {
		return fireAt.Sub(now)
	}
	// The guard stands in for the tick only when the tick has had no fresh
	// read of the store lately (the store is unreadable, or the tick is
	// stuck); otherwise the tick decides, with a fresh view.
	if fresh := now.Sub(f.freshAt); fresh < fenceGuardStale {
		return fenceGuardStale - fresh
	}
	if now.Sub(f.lastEval) < time.Second {
		return time.Second - now.Sub(f.lastEval)
	}
	a.autoFence(ctx, patroniView{}, storeView{}, "guard")
	return time.Second
}

// fenceStatus is the watchdog's part of status.
func (a *Agent) fenceStatus(v patroniView) *PostgresFenceStatus {
	am := a.am
	am.mu.Lock()
	f := am.fence
	am.mu.Unlock()
	fs := &PostgresFenceStatus{Enabled: a.cfg.Auto.FencePostgres, Armed: f.sawSelf || f.sawPrimary, Kills: f.kills,
		LastKill: f.lastKill, LastKillReason: f.lastKillWhy, LastCheck: f.lastCheck,
		PatroniWatchdog: a.cfg.Auto.Patroni.Watchdog, PatroniWatchdogFailed: v.status.WatchdogFailed}
	if !f.deadline.IsZero() && f.deadlineAt.Equal(f.freshAt) {
		fs.LockDeadlineIn = f.deadline.Sub(a.now()).Round(100 * time.Millisecond).String()
	}
	return fs
}
