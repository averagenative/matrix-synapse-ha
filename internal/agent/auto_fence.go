package agent

// The database's software watchdog (design D21, D24).
//
// Patroni demotes a primary that cannot renew its leader lock, but only while
// its own loop runs. A Patroni that is frozen (SIGSTOP, a stalled process) or
// whose HA loop hangs while its REST thread answers leaves Postgres writable
// after the lock has expired and the other node has promoted. A container
// cannot count on /dev/watchdog, so the agent watches the lock itself.
//
// With every poll the agent reads Patroni's leader key and, when the key names
// this node, the remaining life of its lease. The database deadline is the
// read's start plus that remaining time; it is reached on the monotonic or
// on the wall clock, whichever is first (a machine that was paused has a
// monotonic clock that stood still). It is kept in the state file, so that
// an agent restarted in the same boot beside a Patroni that does not answer
// and a store it cannot read still watches it. It acts when
//
//	(a) a fresh read shows the key held by another node; or
//	(b) this node's deadline is less than fenceMargin away or past, and no
//	    fresh read shows the lock renewed (it shows the lock about to run
//	    out, or no holder, or the store cannot be read),
//
// and the local Postgres is not confirmed unable to accept writes. Then it
// kills the Postgres container with SIGKILL through the engine, which ends
// every backend at once, and starts the container again: an engine kill
// counts as a manual stop for Docker and Podman alike, so the restart policy
// does not bring it back. Patroni comes back, sees who holds the lock, and
// rejoins as a replica.
//
// The deadline belongs to one tenure: a fresh read that shows the lock held
// by another node clears it, and so does a check under rule (b) on a fresh
// read that shows no holder while the local Postgres is confirmed unable to
// accept writes, so that it cannot fire when this node later takes the lock
// again and promotes.
//
// The tick decides on its own fresh reads, and reads the store once more
// right before a kill. The watchdog's guard, a goroutine of its own (the
// lease guard never waits for it), stands in when the tick has had no fresh
// read for fenceGuardStale (the store is unreadable, or the tick is held up
// by an operation or a slow step): from the read budget (storeBudget) before
// rule (b) would act it reads the store itself, at most once a second, each
// read ending by rule (b)'s time (at least fenceGuardRead), and decides on
// that read, and again when rule (b)'s time comes (a decision on a read that
// failed just before that time could not act yet). The client overlaps each
// read's attempts (etcdgw), so within any of these reads all three members
// are asked, a hung member is not taken for an unreadable store, and a slow
// one is not cut short. Only when its own read fails does the guard act on the
// deadline it last saw, so a stuck tick is never taken for an unreadable
// store. It does not wait for a check the tick is running.
//
// Arming. Rule (b) needs a deadline, so it acts only once this process has
// seen the store name this node as the lock holder, or has taken the
// deadline an earlier process of the same boot persisted. Rule (a) acts on
// what this process has seen: once it has seen this node hold the lock (or
// taken that persisted deadline) or its Postgres as a primary (armed),
// anything short of "confirmed unable to accept writes" counts as may accept
// writes; before that (an agent that has just started, and a Patroni that
// does not answer), only a definite
// pg_is_in_recovery() = false through the agent's session counts, never a
// one-shot exec. Rule (a) unarmed cannot fire in a first bring-up or a
// migration, because there the key is never held by another node while the
// local Postgres is a primary:
//   - First bring-up: the node Patroni bootstraps runs Postgres as a primary
//     before it takes the key, while the key has no holder; the other data
//     node has no database until it clones one as a replica.
//   - Migration (D18): the old leader L converts first; its Patroni adopts
//     L's data and takes the key, so L holds it. The standby S runs a
//     manual-mode replica (in recovery) until it converts, and its Patroni
//     then waits in the guard or starts Postgres as a replica.
//   - A Patroni switchover or failover: the old primary's Patroni stops
//     Postgres before it lets the key go, and starts it again only as a
//     replica.
//
// A local primary while another node holds the key is otherwise exactly the
// case the watchdog is for: a Patroni whose loop died or hangs (as PID 1 of
// its container it is only a reaper, and the postmaster outlives its loop), a
// paused Patroni after a manual failover, or a manual-mode primary that was
// left running.
//
// "Confirmed unable to accept writes", from a fresh look each time (except
// that a one-shot probe that found it unable to accept writes is used again
// for fenceProbeReuse, 10 s, while the session gives no answer: each exec
// leaves helper processes behind on Podman; Postgres becomes writable again
// only when Patroni starts or promotes it, which it does only while it holds
// the lock):
//   - pg_is_in_recovery() answers true (through the agent's session first,
//     else a one-shot exec, see postgres.ProbeRecovery);
//   - or no answer, and standby.signal is in the data directory (Patroni
//     writes it before it starts Postgres as a replica);
//   - or no answer and no server answers on the socket at all (pg_isready:
//     no response), as during Patroni's own demote between the stop and the
//     start as a replica;
//   - or a server that is shutting down while Patroni, answering within the
//     last few seconds or asked at that moment, reports Postgres stopping or
//     stopped (its own fast shutdown);
//   - or the container is not running.
//
// Anything else, including a failed probe, counts as "may accept writes" on
// an armed node.
//
// False kills, case by case (defaults: ttl 30 s, loop_wait 10 s,
// retry_timeout 10 s):
//  1. Healthy Patroni, this node leads, the agent reads the store: the lease
//     is renewed every loop_wait, so the remaining time never drops below
//     about ttl - loop_wait - retry_timeout = 10 s. No trigger. The same when
//     the tick is held up (an operation, a slow step): the guard's own read
//     sees the renewal.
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
//     agent saw that last renewal (the guard's own read begins a second
//     earlier and fails by then). The probe finds no server, a replica, or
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
//     finds that it still holds the lock, and resumes as primary. A
//     `synha promote` of this node less than a ttl after it lost the lock,
//     followed by such an outage, is the same case.
//  5. Healthy replica, the other node leads: every probe finds a replica.
//     No kill.
//  6. A probe that fails (engine exec error, a server rejecting connections
//     while it starts without standby.signal) counts as "may accept writes"
//     on an armed node: with the lock elsewhere, a kill restarts a database
//     that would have been a replica anyway. A kill on such an unknown
//     answer is not repeated within fenceRekill, and under rule (a) not
//     repeated within the same tenure of the other node (its holder and
//     lease), so a probe that keeps failing cannot kill in a loop, nor keep
//     a replica that Patroni rebuilds from finishing; a definite "primary" is
//     acted on every time.
//  7. A promotion of this node that races with a read showing the other
//     node: the second read before the kill shows this node holding the
//     lock. Only when that read fails too is the new primary killed, and
//     Patroni, which holds the lock, starts it again as primary.
//
// Not covered: a freeze of the whole node (agent included) for longer than
// the ttl. On thaw the old primary can accept commits until Patroni's next
// loop or this agent's next poll, about up to two seconds. Only synchronous
// replication or a hardware watchdog closes that window. That the thawed
// node does not get the lock back on its old timeline is D36
// (auto_lapse.go).

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

const (
	// fenceMargin is how long before the lock's deadline rule (b) acts.
	fenceMargin = 2 * time.Second
	// lockDeadlinePersist is how far the lock deadline moves before it is
	// written to the state file again.
	lockDeadlinePersist = 5 * time.Second
	// fenceRekill is the least time between two kills on an unknown probe.
	fenceRekill = 30 * time.Second
	// fenceKillLook bounds the look at the Postgres container after a kill.
	fenceKillLook = 5 * time.Second
	// fenceProbeTimeout bounds the session check, and fenceExecTimeout the
	// one-shot probe.
	fenceProbeTimeout = time.Second
	fenceExecTimeout  = 3 * time.Second
	// fenceRereadTimeout bounds the second read of the store before a kill
	// under rule (b), where the deadline presses (it must end within
	// fenceMargin); fenceRereadOther under rule (a), which has no deadline
	// but should not wait long either: another node holds the lock.
	fenceRereadTimeout = time.Second
	fenceRereadOther   = 2 * time.Second
	// fenceGuardStale is how old the tick's last fresh read must be before
	// the guard looks at the deadline itself.
	fenceGuardStale = 2 * time.Second
	// fenceGuardRead is the least time the guard's own read of the store
	// gets, and the least time between two of them. Its first read begins
	// the read budget (storeBudget) before rule (b) would act, and each ends
	// by that time or after fenceGuardRead, whichever is later, so that a
	// read that fails still leaves the kill on time.
	fenceGuardRead = time.Second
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
	// holding it, deadlineAt that read's start, and deadlineLease the
	// lease the lock was on (D36).
	deadline, deadlineAt time.Time
	deadlineLease        int64
	// heldTimeline is the timeline Patroni last reported while this node
	// was the lock-holding primary (D36).
	heldTimeline int64
	// freshAt is when the last successful store read began (any reader),
	// and tickAt when the tick's last one began.
	freshAt, tickAt time.Time
	// persisted is the deadline last written to the state file, with the
	// lease and the timeline as leader written with it (D36).
	persisted                   time.Time
	persistedLease, persistedTL int64
	// guardRead is the guard's own last read of the store, and guardEnd
	// when it returned.
	guardRead storeView
	guardEnd  time.Time
	// unknownTenure is the other node's lock tenure (holder and lease) in
	// which a kill on an unknown probe already happened: not repeated within
	// it (P5).
	unknownTenure string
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
	// notKnown is auto.fence's message while it says that a kill was
	// wanted and that whether Postgres is down is not known (the engine did
	// not answer the lookup or the kill). It goes when the fence next
	// completes: a kill confirmed, a look that finds nothing to kill, or a
	// fresh read that shows this node holding the lock with time left.
	notKnown string
	// held is auto.fence's message while it says that the killed container
	// is kept stopped for a lapse (D36): fenceHeldEnded rewrites it when the
	// container runs again.
	held string
	// The demote cap (D50): when it last tried, what that try found, and the
	// cuts it made.
	cutTry     time.Time
	cutSeen    string
	cuts       int
	lastCut    time.Time
	lastCutWhy string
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
	// ShutdownCuts counts the demote cap's cuts of Patroni's shutdown of
	// this primary (D50), with the last one and why it was made.
	ShutdownCuts          int       `json:"shutdown_cuts,omitempty"`
	LastShutdownCut       time.Time `json:"last_shutdown_cut,omitzero"`
	LastShutdownCutReason string    `json:"last_shutdown_cut_reason,omitempty"`
}

// fenceDecision is what the watchdog acts on.
type fenceDecision struct {
	why string
	// stale: the store could not be read for this decision.
	stale bool
	// otherHolds: rule (a), a fresh read shows the lock held by another
	// node; tenure names that node's tenure (holder and lease).
	otherHolds bool
	tenure     string
	// noHolder: rule (b) on a fresh read that shows no holder.
	noHolder bool
	// definite: the watchdog is not armed (this process never saw this node
	// lead), so only a definite pg_is_in_recovery() = false through the
	// agent's session counts (P3).
	definite bool
	// lapse: this node's lock lapsed while it was gone (D36): no second
	// read spares the database.
	lapse bool
}

// fenceResult is what a check found.
type fenceResult int

const (
	fenceSkipped fenceResult = iota // not checked, or not acted on
	fenceSafe                       // the local Postgres cannot accept writes
	fenceKilled
)

// autoFence runs the watchdog on what a poll saw (the guard passes its own
// read, or an empty view when it has none). from names the caller for the
// log; the guard does not wait for a check the tick is running.
func (a *Agent) autoFence(ctx context.Context, v patroniView, sv storeView, from string) {
	if !a.cfg.Auto.FencePostgres {
		return
	}
	am := a.am
	if from == "guard" {
		if !am.fenceMu.TryLock() {
			return
		}
	} else {
		am.fenceMu.Lock()
	}
	defer am.fenceMu.Unlock()
	self := a.cfg.NodeID
	now := a.now()

	am.mu.Lock()
	lapsed := a.lapseNoticeLocked(now)
	f := &am.fence
	f.lastEval = now
	if sv.ok() {
		f.freshAt = sv.at
		if from == "poll" {
			f.tickAt = sv.at
		}
		if sv.lockFound && sv.lockHolder == self {
			f.sawSelf = true
			if sv.ttlKnown {
				if sv.ttl < 0 {
					f.deadline = sv.at
				} else {
					f.deadline = sv.at.Add(sv.ttl)
				}
				f.deadlineAt, f.deadlineLease = sv.at, sv.lockLease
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
	// This node holds the lock with time left: there is nothing to kill.
	held := sv.ok() && sv.lockFound && sv.lockHolder == self && sv.ttlKnown && sv.ttl > fenceMargin
	am.mu.Unlock()
	if held {
		a.fenceKnown()
	}
	if sv.ok() {
		a.fencePersistDeadline(deadline)
	}
	a.lapseBegan(lapsed)
	if a.lapseStep(ctx, sv, from) {
		return
	}

	var d fenceDecision
	switch {
	case sv.ok() && sv.lockFound && sv.lockHolder != self:
		d = fenceDecision{why: fmt.Sprintf("the store shows the leader lock held by %s", sv.lockHolder), otherHolds: true,
			tenure: fmt.Sprintf("%s/%x", sv.lockHolder, sv.lockLease), definite: !armed}
	case !armed:
		return
	case !deadline.IsZero() && reached(now, deadline.Add(-fenceMargin)):
		d.stale = !sv.ok()
		if d.stale && staleKilled {
			return
		}
		left := deadline.Sub(now)
		switch {
		case sv.ok() && !sv.lockFound:
			d.noHolder = true
			d.why = fmt.Sprintf("the store shows no member holding the leader lock, and this node's lock ended %s ago", (-left).Round(100*time.Millisecond))
		case left > 0:
			d.why = fmt.Sprintf("the leader lock this node holds ends in %s and has not been renewed", left.Round(100*time.Millisecond))
		default:
			d.why = fmt.Sprintf("the leader lock this node held ended %s ago", (-left).Round(100*time.Millisecond))
		}
		if d.stale {
			d.why += " (the store has not been readable since " + a.agoString(now, a.fenceFresh()) + ")"
		}
	default:
		return
	}
	if res := a.fenceCheck(ctx, d, from); res == fenceSafe && d.noHolder {
		// The lock has no holder and this database cannot accept writes:
		// this node's tenure is over. Its deadline must not fire later, when
		// Patroni promotes this node again (C5).
		am.mu.Lock()
		if am.fence.deadline.Equal(deadline) {
			am.fence.deadline, am.fence.deadlineAt = time.Time{}, time.Time{}
		}
		am.mu.Unlock()
	}
}

// reached reports whether t has come on the monotonic or on the wall clock
// (P3 of the third review): after a pause of the whole machine the
// monotonic clock has not moved.
func reached(now, t time.Time) bool {
	return !now.Before(t) || !now.Round(0).Before(t.Round(0))
}

// fencePersistDeadline keeps this node's lock deadline in the state file,
// for an agent restart beside a Patroni that does not answer and a store it
// cannot read (P4 of the third review); a zero deadline clears it. It is
// written when it moved by more than lockDeadlinePersist.
func (a *Agent) fencePersistDeadline(d time.Time) {
	am := a.am
	am.mu.Lock()
	f := &am.fence
	last := f.persisted
	lease, tl := f.deadlineLease, f.heldTimeline
	if d.IsZero() {
		lease = 0
	}
	moved := d.IsZero() != last.IsZero() || d.Sub(last) > lockDeadlinePersist || last.Sub(d) > lockDeadlinePersist ||
		lease != f.persistedLease || tl != f.persistedTL
	if moved {
		f.persisted, f.persistedLease, f.persistedTL = d, lease, tl
	}
	am.mu.Unlock()
	if !moved {
		return
	}
	var st serve.Stamp
	if !d.IsZero() {
		st = serve.Stamp{Wall: d.Round(0)}
		if id, up, err := a.boot(); err == nil {
			st.Boot = serve.Boot{ID: id, Up: up + d.Sub(a.now())}
		}
	}
	a.autoNote(func(s *autoStateDisk) { s.LockDeadline, s.LockLease, s.LeaderTimeline = st, lease, tl })
}

// fenceRestoreDeadline takes a lock deadline an earlier process persisted,
// in the same boot, as this process's: rule (b) then watches it although no
// read has shown this node holding the lock yet.
func (a *Agent) fenceRestoreDeadline() {
	am := a.am
	am.mu.Lock()
	st, lease, tl := am.disk.LockDeadline, am.disk.LockLease, am.disk.LeaderTimeline
	am.mu.Unlock()
	id, up, err := a.boot()
	if st.Wall.IsZero() || err != nil || st.Boot.ID == "" || st.Boot.ID != id {
		return
	}
	now := a.now()
	d := now.Add(st.Boot.Up - up)
	if w := now.Add(st.Wall.Sub(now.Round(0))); w.Before(d) {
		d = w
	}
	am.mu.Lock()
	f := &am.fence
	f.sawSelf, f.deadline, f.persisted = true, d, d
	f.deadlineLease, f.heldTimeline, f.persistedLease, f.persistedTL = lease, tl, lease, tl
	am.mu.Unlock()
	a.log.Info("the watchdog takes the leader lock's deadline from the earlier agent process", "in", d.Sub(now).Round(100*time.Millisecond))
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
// is confirmed unable to accept writes. The caller holds fenceMu. A look
// that finds nothing to kill completes the fence: an auto.fence that said
// whether Postgres is down was not known goes.
func (a *Agent) fenceCheck(ctx context.Context, d fenceDecision, from string) fenceResult {
	res := a.fenceCheckOnce(ctx, d, from)
	if res == fenceSafe {
		a.fenceKnown()
	}
	return res
}

func (a *Agent) fenceCheckOnce(ctx context.Context, d fenceDecision, from string) fenceResult {
	why := d.why
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.fenceBudget())
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil {
		a.fenceNote(fmt.Sprintf("%s, but the Postgres container cannot be found: %v", why, err))
		if !errNotFound(err) {
			a.fenceUnreachable(ctx, d, err)
		}
		return fenceSkipped
	}
	if !ct.Running {
		a.fenceNote(why + "; the Postgres container is not running")
		return fenceSafe
	}
	var state postgres.Recovery
	var detail string
	if d.definite {
		// Not armed: only the session, never an exec, and only a definite
		// answer counts.
		state, detail = a.fenceSessionProbe(fctx)
		if state != postgres.RecoveryPrimary && state != postgres.RecoveryReplica {
			a.fenceNote(fmt.Sprintf("%s; this agent has not seen this node lead and the local Postgres gave no definite answer (%s), so it is not killed",
				why, detail))
			return fenceSkipped
		}
	} else {
		state, detail = a.fenceProbe(fctx)
	}
	am := a.am
	if state == postgres.RecoveryPrimary {
		am.mu.Lock()
		am.fence.sawPrimary = true
		am.mu.Unlock()
	}
	if state == postgres.RecoveryShuttingDown {
		// A fast or immediate shutdown commits nothing more; a smart one
		// still lets open sessions commit. Patroni stops Postgres only in
		// fast or immediate mode, and a live answer from it that it is
		// stopping Postgres tells the two apart; asked now when the last
		// answer is not fresh. Without one it counts as may accept writes.
		v, ok := a.freshPatroniView()
		if !ok {
			v, ok = a.patroniNow(fctx)
		}
		if ok && (v.status.State == "stopping" || v.status.State == "stopped") {
			detail += fmt.Sprintf("; Patroni reports Postgres %s, so this is its own fast shutdown", v.status.State)
			a.fenceNote(fmt.Sprintf("%s; the local Postgres cannot accept writes (%s: %s)", why, state, detail))
			return fenceSafe
		}
	}
	switch state {
	case postgres.RecoveryReplica, postgres.RecoveryStandbySignal, postgres.RecoveryNoServer, postgres.RecoveryContainerStopped:
		a.fenceNote(fmt.Sprintf("%s; the local Postgres cannot accept writes (%s: %s)", why, state, detail))
		return fenceSafe
	}
	if state != postgres.RecoveryPrimary {
		// An unknown answer: a kill restarts a database that may have been a
		// replica anyway. Not again within fenceRekill, and under rule (a)
		// not again in the same tenure of the other node, so that a probe
		// that keeps failing cannot kill in a loop, for example a replica
		// that Patroni is rebuilding (P5). A definite "primary" is acted on
		// every time.
		now := a.now()
		am.mu.Lock()
		f := am.fence
		am.mu.Unlock()
		switch {
		case d.otherHolds && f.unknownTenure == d.tenure:
			a.fenceNote(fmt.Sprintf("%s; the local Postgres could not be checked (%s), and it was killed once already while that node holds the lock, so not again",
				why, detail))
			return fenceSkipped
		case f.lastUnknown && now.Sub(f.lastKill) < fenceRekill:
			a.fenceNote(fmt.Sprintf("%s; the local Postgres could not be checked (%s), and it was killed %s, so not again yet",
				why, detail, a.agoString(now, f.lastKill)))
			return fenceSkipped
		}
	}
	// Read the store once more right before the kill: Patroni takes the
	// lock before it promotes, so a promotion of this node that began after
	// the first read shows here. Not when the store was unreadable for this
	// decision: the read would only wait out its timeout, past the deadline.
	am.mu.Lock()
	ec := am.etcd
	am.mu.Unlock()
	if ec != nil && !d.stale && !d.lapse {
		timeout := fenceRereadTimeout
		if d.otherHolds {
			timeout = fenceRereadOther
		}
		rctx, cancel := context.WithTimeout(fctx, timeout)
		sv := a.readStore(rctx, ec)
		cancel()
		if sv.ok() && sv.lockFound && sv.lockHolder == a.cfg.NodeID && (!sv.ttlKnown || sv.ttl > fenceMargin) {
			a.fenceNote(fmt.Sprintf("%s, but a second read shows this node holding the lock with time left; not killed", why))
			if sv.ttlKnown {
				am.mu.Lock()
				am.fence.deadline, am.fence.deadlineAt, am.fence.freshAt = sv.at.Add(sv.ttl), sv.at, sv.at
				am.mu.Unlock()
			}
			return fenceSkipped
		}
	}
	a.fenceKill(fctx, ct.ID, d, state, detail, from)
	return fenceKilled
}

// fenceSessionProbe asks Postgres through the agent's session only.
func (a *Agent) fenceSessionProbe(ctx context.Context) (postgres.Recovery, string) {
	qctx, cancel := context.WithTimeout(ctx, fenceProbeTimeout)
	inRec, err := a.postgres().InRecovery(qctx)
	cancel()
	switch {
	case err != nil:
		return postgres.RecoveryUnknown, fmt.Sprintf("the session failed: %v", err)
	case inRec:
		return postgres.RecoveryReplica, "pg_is_in_recovery() is true"
	}
	return postgres.RecoveryPrimary, "pg_is_in_recovery() is false"
}

// patroniNow asks the local Patroni once, briefly, without recording it.
func (a *Agent) patroniNow(ctx context.Context) (patroniView, bool) {
	a.am.mu.Lock()
	pc := a.am.patroni
	a.am.mu.Unlock()
	if pc == nil {
		return patroniView{}, false
	}
	qctx, cancel := context.WithTimeout(ctx, fenceProbeTimeout)
	defer cancel()
	v := a.evalPatroni(qctx, pc)
	return v, v.asked && v.err == nil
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

// fenceBudget bounds one check of the watchdog: the lookup, the probes, the
// second read and the kill.
func (a *Agent) fenceBudget() time.Duration {
	if a.fenceWait > 0 {
		return a.fenceWait
	}
	return fenceExecTimeout + fenceProbeTimeout + 15*time.Second
}

// fenceUnreachable: the watchdog acts on d, but the engine gave no
// container to kill (D39). Nothing is killed here, and the next look tries
// again. Whether a kill is wanted is decided as fenceCheck would, on what
// can be learned without the engine: the agent's session (a definite answer
// only, when not armed), a recent one-shot probe that found Postgres unable
// to accept writes, and the rules against a second kill on an unknown
// answer (P5). When one is wanted, auto.fence says so and that whether
// Postgres is down is not known; when the session finds a replica, there is
// nothing to kill.
//
// The session looks its container up through the engine as well, so while
// the engine does not answer, neither does the session. On an armed node
// Patroni's API, which needs no engine, is asked at the same time and with
// the same time, so that this takes no longer than the session alone: a
// running replica completes the fence as the session's replica does, a
// primary is reported as one, and otherwise the role is not known, so
// auto.fence says that the kill is due unless a look finds Postgres unable
// to accept writes once the engine answers. Patroni's answer only shapes
// that warning: it does not decide whether or when a kill is attempted.
func (a *Agent) fenceUnreachable(ctx context.Context, d fenceDecision, lookupErr error) {
	// The lookup may have used up the check's time: the session gets its own.
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fenceProbeTimeout)
	defer cancel()
	type answer struct {
		v  patroniView
		ok bool
	}
	var asked chan answer
	if !d.definite {
		asked = make(chan answer, 1)
		go func() {
			v, ok := a.patroniNow(pctx)
			asked <- answer{v, ok}
		}()
	}
	patroniAnswer := func() answer {
		if asked == nil {
			return answer{}
		}
		ans := <-asked
		asked = nil
		return ans
	}
	defer func() {
		// The session answered first: Patroni's answer is not needed.
		cancel()
		patroniAnswer()
	}()
	state, detail := a.fenceSessionProbe(pctx)
	now := a.now()
	am := a.am
	am.mu.Lock()
	f := am.fence
	am.mu.Unlock()
	primary := false
	switch state {
	case postgres.RecoveryPrimary:
		primary = true
	case postgres.RecoveryReplica:
		a.fenceKnown()
		return
	default:
		if d.definite {
			// Not armed: only a definite answer counts.
			return
		}
		ans := patroniAnswer()
		says := "Patroni was not asked"
		switch {
		case ans.ok:
			says = fmt.Sprintf("Patroni reports role %s, state %s", orDefault(ans.v.status.Role, "unknown"), orDefault(ans.v.status.State, "unknown"))
		case ans.v.err != nil:
			says = fmt.Sprintf("Patroni does not answer: %v", ans.v.err)
		}
		detail += "; " + says
		switch {
		case ans.ok && ans.v.status.Role == "replica" && ans.v.status.State == "running":
			a.fenceKnown()
			return
		case ans.ok && ans.v.status.IsPrimary():
			primary = true
		}
		if !primary {
			p := f.probe
			switch {
			case !p.at.IsZero() && now.Sub(p.at) < fenceProbeReuse && probeSafe(p.state):
				// A recent one-shot probe found it unable to accept writes.
				return
			case d.otherHolds && f.unknownTenure == d.tenure:
				return
			case f.lastUnknown && now.Sub(f.lastKill) < fenceRekill:
				return
			}
		}
	}
	if primary {
		a.fenceNotKnown(fmt.Sprintf("the Postgres container was to be killed because %s (Postgres: primary, %s), but %s (%v), "+
			"so it was not killed and whether it is down is not known; synha tries again at every look. Stop it by hand if the "+
			"engine stays unanswering and this node's Postgres is still a primary", d.why, detail, lookupAnswer(lookupErr), lookupErr))
		return
	}
	a.fenceNotKnown(fmt.Sprintf("the Postgres container is due to be killed because %s, unless a look once the container engine "+
		"answers finds Postgres unable to accept writes (a replica, or not running); whether it is a primary is not known (%s). "+
		"It was not killed because %s (%v), and whether it is down is not known; synha tries again at every look. Stop it by "+
		"hand if the engine stays unanswering and this node's Postgres is a primary", d.why, detail, lookupAnswer(lookupErr), lookupErr))
}

// lookupAnswer says how the engine answered a lookup that returned an error.
func lookupAnswer(err error) string {
	var ae *engine.APIError
	if errors.As(err, &ae) {
		return "the container engine answered the lookup of its container with an error"
	}
	return "the container engine did not answer the lookup of its container"
}

// fenceNotKnown sets auto.fence to a kill that was wanted with whether
// Postgres is down not known.
func (a *Agent) fenceNotKnown(msg string) {
	a.am.mu.Lock()
	a.am.fence.notKnown = msg
	a.am.mu.Unlock()
	a.warn.set(wAutoFence, msg)
}

// fenceKnown clears such a warning, and only such a one, when the fence
// completed. Another message of auto.fence (a kill done, a container that
// could not be stopped) stays.
func (a *Agent) fenceKnown() {
	a.am.mu.Lock()
	msg := a.am.fence.notKnown
	a.am.fence.notKnown = ""
	a.am.mu.Unlock()
	if msg != "" {
		a.warn.clearIf(wAutoFence, msg)
	}
}

func (a *Agent) fenceNote(s string) {
	a.am.mu.Lock()
	a.am.fence.lastCheck, a.am.fence.lastCheckAt = s, a.now()
	a.am.mu.Unlock()
}

// fenceKill kills the Postgres container and starts it again.
func (a *Agent) fenceKill(ctx context.Context, id string, d fenceDecision, state postgres.Recovery, detail string, from string) {
	why := d.why
	a.log.Error("FENCING POSTGRES: killing the local Postgres container, because the leader lock has moved on or is about to "+
		"expire while this database may still accept writes", "reason", why, "postgres", state, "detail", detail, "by", from)
	a.am.mu.Lock()
	a.am.fenceRestartPending = true
	a.am.mu.Unlock()
	// The record is handed to the state file's writer and the kill does not
	// wait for it (G1): a disk that does not take writes must not hold the
	// kill back. A crash before the record is on disk leaves the container
	// stopped, and nothing starts it again (docs/failure-modes.md).
	a.autoNote(func(s *autoStateDisk) { s.PostgresRestartPending = true })
	killErr := a.eng.Kill(ctx, id)
	// The container's state after the kill, within a time of its own: a
	// kill that the engine did not answer in time has used up ctx, and may
	// have taken effect all the same (D39). answered: the engine said the
	// container still runs.
	lctx, lcancel := context.WithTimeout(context.WithoutCancel(ctx), fenceKillLook)
	down, answered := false, false
	for {
		ct, err := a.eng.Inspect(lctx, id)
		if (err == nil && !ct.Running) || errNotFound(err) {
			down = true
			break
		}
		answered = answered || err == nil
		if lctx.Err() != nil {
			break
		}
		select {
		case <-lctx.Done():
		case <-time.After(50 * time.Millisecond):
		}
	}
	lcancel()
	if down && killErr != nil {
		a.log.Warn("FENCING POSTGRES: the Postgres container is down: the kill took effect although "+killAnswer(killErr), "error", killErr)
	}
	now := a.now()
	am := a.am
	am.mu.Lock()
	f := &am.fence
	if down {
		f.kills++
		f.lastKill, f.lastKillWhy = now, why
		f.lastUnknown = state != postgres.RecoveryPrimary && !d.lapse
		if f.lastUnknown && d.otherHolds {
			f.unknownTenure = d.tenure
		}
		if d.stale || !d.otherHolds && !f.deadline.IsZero() && !now.Before(f.deadline.Add(-fenceMargin)) {
			f.staleKilled = true
		}
		f.lastCheck, f.lastCheckAt = fmt.Sprintf("%s; Postgres was %s (%s): killed", why, state, detail), now
	}
	am.mu.Unlock()
	if !down {
		if answered {
			a.log.Error("FENCING POSTGRES FAILED: the Postgres container is still running after the kill", "error", killErr)
			a.warn.set(wAutoFence, fmt.Sprintf("the Postgres container could not be killed (%v) although %s; "+
				"stop it by hand if this node's Postgres is still a primary", killErr, why))
		} else {
			// D39: the engine did not say; Postgres may be down already.
			a.log.Error("FENCING POSTGRES FAILED: the container engine did not answer the kill", "error", killErr)
			a.fenceNotKnown(fmt.Sprintf("the Postgres container was to be killed because %s, but the container engine "+
				"did not answer (%v), so whether it is down is not known; synha tries again. Stop it by hand if the engine "+
				"stays unanswering and this node's Postgres is still a primary", why, killErr))
		}
		return
	}
	var msg, held string
	if a.lapseHolds() {
		msg = fmt.Sprintf("the Postgres container was killed at %s because %s%s", now.UTC().Format(time.RFC3339), why,
			unanswered(killErr)) + fenceHeldSuffix
		held = msg
	} else {
		msg = fmt.Sprintf("the Postgres container was killed at %s because %s (Postgres: %s)%s; "+
			"it is started again so that Patroni rejoins it as a replica", now.UTC().Format(time.RFC3339), why, state, unanswered(killErr))
	}
	am.mu.Lock()
	am.fence.held = held
	am.mu.Unlock()
	a.warn.set(wAutoFence, msg)
	a.fenceRestart(ctx, id)
}

// fenceHeldSuffix ends auto.fence's message while a kill under a lapse keeps
// the container stopped.
const fenceHeldSuffix = "; it is kept stopped (D36)"

// fenceHeldEnded rewrites auto.fence when the container that a kill under a
// lapse kept stopped runs again (how: what made it run): the warning stays
// the record of the kill, with the kill's time as its since, but it no
// longer says that the container is kept stopped. Only that message is
// rewritten; one that replaced it stays as it is.
func (a *Agent) fenceHeldEnded(how string) {
	a.am.mu.Lock()
	held := a.am.fence.held
	a.am.fence.held = ""
	a.am.mu.Unlock()
	if held == "" {
		return
	}
	a.warn.replaceIf(wAutoFence, held, strings.TrimSuffix(held, fenceHeldSuffix)+
		fmt.Sprintf("; it was kept stopped (D36) until %s, then %s", a.now().UTC().Format(time.RFC3339), how))
}

// unanswered notes a kill that took effect without the engine's answer.
func unanswered(killErr error) string {
	if killErr == nil {
		return ""
	}
	return fmt.Sprintf(" (%s: %v; the container was found down after it)", killAnswer(killErr), killErr)
}

// killAnswer says how the engine answered a kill that returned an error.
func killAnswer(killErr error) string {
	var ae *engine.APIError
	if errors.As(killErr, &ae) {
		return "the container engine answered the kill with an error"
	}
	return "the container engine did not answer the kill"
}

// fenceRestart starts the killed container again, unless the store is held
// as lost (auto_store.go): then it stays stopped. A lapse (D36) keeps it
// stopped with the restart pending, until it is resolved or another node
// holds the lock.
func (a *Agent) fenceRestart(ctx context.Context, id string) {
	if a.diskHoldHolds() {
		a.log.Warn("the Postgres container stays stopped: it was killed for a full data volume and is held until the other node " +
			"holds the leader lock (D37)")
		return
	}
	if a.lapseHolds() {
		a.log.Warn("the Postgres container stays stopped: this node's lock lapsed while it was gone (D36)")
		return
	}
	if a.tlHoldHolds() {
		a.log.Warn("the Postgres container stays stopped: this node is held for a timeline collision (D45)")
		return
	}
	if why := a.storeLostWhy(); why != "" {
		a.log.Warn("the Postgres container is not started again after the kill: the coordination store is held as lost", "reason", why)
		a.am.mu.Lock()
		a.am.fenceRestartPending = false
		a.am.mu.Unlock()
		a.autoNote(func(s *autoStateDisk) { s.PostgresRestartPending, s.PostgresHeldDown = false, true })
		return
	}
	if err := a.eng.Start(ctx, id); err != nil {
		a.log.Error("could not start the Postgres container again after the kill; retrying on every tick", "error", err)
		return
	}
	a.log.Warn("started the Postgres container again after the kill; Patroni decides its role")
	a.am.mu.Lock()
	a.am.fenceRestartPending = false
	a.am.mu.Unlock()
	a.autoNote(func(s *autoStateDisk) { s.PostgresRestartPending = false })
	a.fenceHeldEnded("started again so that Patroni rejoins it as a replica")
}

// autoFenceRestartPending finishes a restart that a kill left pending, also
// one an earlier agent process left.
func (a *Agent) autoFenceRestartPending(ctx context.Context) {
	am := a.am
	am.mu.Lock()
	pending := am.disk.PostgresRestartPending || am.fenceRestartPending
	am.mu.Unlock()
	if !pending {
		a.postgresStoppedNote(ctx)
		return
	}
	if a.storeLostWhy() != "" || a.lapseHolds() || a.diskHoldHolds() || a.tlHoldHolds() {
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
		am.mu.Lock()
		am.fenceRestartPending = false
		am.mu.Unlock()
		a.autoNote(func(s *autoStateDisk) { s.PostgresRestartPending = false })
		a.fenceHeldEnded("found running: something other than synha started it")
		return
	}
	a.fenceRestart(fctx, ct.ID)
}

// postgresStoppedEvery is how often postgresStoppedNote looks.
const postgresStoppedEvery = 30 * time.Second

// postgresStoppedNote says what to do about a Postgres container that is
// stopped while nothing in the state file says that synha stopped it or
// keeps it stopped: no restart pending, not held down for a lost store, a
// full data volume or a lapse. The watchdog's kill leaves exactly this when
// the agent or the host went down before the kill's record reached the
// state file (D41); so does an operator's stop or kill. The engine cannot
// tell these apart (exit code 137 is any SIGKILL, also a stop past its
// grace period, and the engine records no reason), and starting the
// container under an operator in the middle of a runbook step could undo
// it, so synha does not start it: status says how to.
func (a *Agent) postgresStoppedNote(ctx context.Context) {
	am := a.am
	now := a.now()
	am.mu.Lock()
	held := am.disk.PostgresHeldDown
	due := !now.Before(am.pgStoppedNext)
	if due {
		am.pgStoppedNext = now.Add(postgresStoppedEvery)
	}
	am.mu.Unlock()
	if !due {
		return
	}
	if held || a.storeLostWhy() != "" || a.lapseHolds() || a.diskHoldHolds() || a.tlHoldHolds() {
		a.warn.clear(wPostgresStopped)
		return
	}
	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil || ct.Running || ct.Status == "created" {
		a.warn.clear(wPostgresStopped)
		return
	}
	a.warn.set(wPostgresStopped, fmt.Sprintf("the Postgres container is stopped (%s, exit code %d) and synha's state file "+
		"does not say that synha stopped it, so synha does not start it. If the watchdog killed it just before the agent "+
		"or this host went down (exit code 137 is a kill), or a stop of yours is over, start it with `compose start "+
		"postgres` in deploy/compose/auto on this node: Patroni then decides its role. Until then this node has no "+
		"database and does not serve", ct.Status, ct.ExitCode))
}

// fenceGuardOnce is the watchdog's guard, a goroutine of its own: when the
// tick has not read the store lately and this node's lock deadline nears, it
// reads the store itself (at most once a second, from the read budget before
// rule (b) would act, each read ending by then or after fenceGuardRead) and
// decides on that read. Only when its own read fails
// does it act on the stale deadline, so a tick that is merely stuck is never
// taken for an unreadable store (C5). It returns how long until it needs to
// look again.
func (a *Agent) fenceGuardOnce(ctx context.Context) time.Duration {
	if !a.cfg.Auto.FencePostgres {
		return guardPoll
	}
	am := a.am
	now := a.now()
	am.mu.Lock()
	f := am.fence
	ec := am.etcd
	am.mu.Unlock()
	if !f.sawSelf || f.deadline.IsZero() || f.staleKilled {
		return guardPoll
	}
	fireAt := f.deadline.Add(-fenceMargin)
	readAt := fireAt.Add(-a.storeBudget())
	if !reached(now, readAt) {
		return readAt.Sub(now)
	}
	if d := now.Sub(f.tickAt); d < fenceGuardStale {
		// The tick reads the store and decides, with a fresh view.
		return fenceGuardStale - d
	}
	sv, read := f.guardRead, false
	if ec != nil && (f.guardEnd.IsZero() || now.Sub(f.guardEnd) >= fenceGuardRead) {
		rctx, cancel := context.WithTimeout(ctx, max(fireAt.Sub(now), fenceGuardRead))
		sv = a.readStore(rctx, ec)
		cancel()
		read = true
		if ctx.Err() != nil {
			// The agent is stopping: a read it cut short says nothing.
			return guardPoll
		}
		am.mu.Lock()
		am.fence.guardRead, am.fence.guardEnd = sv, a.now()
		am.mu.Unlock()
		if a.storeLostWhy() != "" {
			// This read found the store lost: Postgres is stopped now, not
			// at the tick's next turn.
			a.holdPostgresDown(ctx, "guard")
			return guardPoll
		}
	}
	now = a.now()
	// Rule (b)'s time has come: decide now unless a decision was made since
	// then (at most once a second after that). One made before it, such as
	// this guard's own on its failed read, could not act and does not count.
	if read || (reached(now, fireAt) && (!reached(f.lastEval, fireAt) || now.Sub(f.lastEval) >= time.Second)) {
		a.autoFence(ctx, patroniView{}, sv, "guard")
	}
	if now.Before(fireAt) {
		return min(guardPoll, fireAt.Sub(now))
	}
	return guardPoll
}

// fenceStatus is the watchdog's part of status.
func (a *Agent) fenceStatus(v patroniView) *PostgresFenceStatus {
	am := a.am
	am.mu.Lock()
	f := am.fence
	am.mu.Unlock()
	fs := &PostgresFenceStatus{Enabled: a.cfg.Auto.FencePostgres, Armed: f.sawSelf || f.sawPrimary, Kills: f.kills,
		LastKill: f.lastKill, LastKillReason: f.lastKillWhy, LastCheck: f.lastCheck,
		PatroniWatchdog: a.cfg.Auto.Patroni.Watchdog, PatroniWatchdogFailed: v.status.WatchdogFailed,
		ShutdownCuts: f.cuts, LastShutdownCut: f.lastCut, LastShutdownCutReason: f.lastCutWhy}
	if !f.deadline.IsZero() && f.deadlineAt.Equal(f.freshAt) {
		fs.LockDeadlineIn = f.deadline.Sub(a.now()).Round(100 * time.Millisecond).String()
	}
	return fs
}
