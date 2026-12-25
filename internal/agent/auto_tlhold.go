package agent

// Timeline collisions the reservation did not prevent (design D45).
//
// The pre_promote hook gives every promotion a number of its own, but not
// every promotion runs it: a Patroni image without the hook, the hook turned
// off, a reservation lost with etcd's data. Two promotions on one number
// leave two databases that diverged on the same timeline, and Patroni starts
// the old leader as a replica of the new one without pg_rewind (it rewinds
// only onto a higher timeline): the replica keeps writes the leader never
// had. The agent's backstop:
//
//   - Led (auto.TimelineLed, in the state file and the node record): the
//     timeline this node last led on. Recorded when Patroni reports this node
//     the lock-holding leader on a timeline other than Led's, and when the
//     reservation, at a revision this node has not looked at before, names
//     this node (its own hook reserved the number; exact, also for a
//     promotion that lives shorter than a tick). Its epoch is the highest
//     leader-record epoch known before that read, raised by the records this
//     node claims while it leads on the timeline. Kept across restarts and
//     reboots, cleared only by a completed `synha rejoin`.
//   - Detection, on one tick: a fresh read shows the leader record held by
//     another node X at an epoch above Led's and Patroni's key naming X;
//     Patroni's cluster view, asked after the read, shows X leading on Led's
//     timeline; this node's Patroni reports it a replica; and its own
//     Postgres runs in recovery with its control file on Led's timeline and
//     its walreceiver on none higher. When that holds on two ticks at least
//     tlHoldSettle apart, with no tick between showing otherwise (a tick that
//     lacks a fact neither confirms nor ends the run), the hold begins.
//   - The hold (auto.TimelineHold, in the state file and the node record):
//     published in the node record first, since the node's pre_promote hook
//     refuses a promotion while the record shows it; then the Postgres
//     container is stopped and kept stopped, and every start path checks it.
//     `synha rejoin` starts the container and has Patroni reinitialize at
//     once; the hold, and Led, end when this node streams from the leader on
//     the leader's timeline. `synha promote --yes` ends it too, accepting the
//     loss of what X accepted: while held, no node takes over automatically
//     if X is lost (as D36 (iv)).
//   - A rejoin, held or not, quiets the detection until it completes: once
//     Patroni accepted the reinitialization, it deletes the database the
//     detection watches before it copies X's, and the copy, on X's
//     timeline, looks like the collision until it streams. A rejoin that
//     has not completed tlRejoinBound after the acceptance is reported
//     stalled (status, and once in the log) with what to do; it is not
//     ended, since ending it would stop a copy that is only slow (a held
//     node's container) and leave a copy that completes later looking like
//     the collision. One whose reinitialization Patroni never accepted ends
//     tlRejoinStartWait plus a minute after it began.
//
// Not covered: a promotion without a reservation by this node (no hook)
// that lives shorter than a tick is never recorded; a reservation whose
// promotion did not happen records a number this node never ran on, until
// it leads again; a hand `patronictl reinit` leaves Led in place, and the
// copy of X's database on X's timeline then looks like a collision (the
// runbook says to run `synha rejoin`).

import (
	"context"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

var (
	// tlHoldSettle is how far apart the two observations of a collision
	// must be.
	tlHoldSettle = 30 * time.Second
	// tlHoldStopGrace is the stop's grace: Patroni stops a replica's
	// Postgres with a fast shutdown.
	tlHoldStopGrace = 30 * time.Second
	// tlRejoinStartWait bounds the wait for Patroni to answer, and to
	// accept the reinitialization, after a rejoin started the container.
	tlRejoinStartWait = 2 * time.Minute
	// tlRejoinBound is how long a rejoin's copy may run, after Patroni
	// accepted the reinitialization, before status reports the rejoin
	// stalled. pg_basebackup copies the whole database: at 10 MB/s, about
	// 36 GB an hour.
	tlRejoinBound = time.Hour
)

// tlWatch is the detection's run of observations, in memory only.
type tlWatch struct {
	first  time.Time
	leader string
}

// tlObservation is what one tick shows about a collision on Led's timeline.
type tlObservation int

const (
	// tlUnknown: a fact was not at hand; the run of observations goes on.
	tlUnknown tlObservation = iota
	// tlNo: the facts show no collision; the run ends.
	tlNo
	tlYes
)

// tlLedNext is Led after one tick: leaderTL is the timeline Patroni reports
// while this node is the lock-holding leader (0 otherwise), ownEpoch the
// epoch of the leader record the read shows this node holding (0
// otherwise), seenBefore the highest epoch known before the read, rec the
// reservation as read (nil when missing or unreadable) at revision rev, and
// seenRev the highest revision looked at before. It returns Led (cur itself
// when unchanged) and the revision to remember.
func tlLedNext(cur *auto.TimelineLed, self string, leaderTL int64, ownEpoch, seenBefore uint64,
	rec *auto.TimelineRecord, rev, seenRev int64, now time.Time) (*auto.TimelineLed, int64) {
	next := cur
	if leaderTL > 0 {
		switch {
		case cur == nil || cur.Timeline != leaderTL:
			next = &auto.TimelineLed{Timeline: leaderTL, Epoch: max(seenBefore, ownEpoch), At: now.UTC(), From: auto.TimelineLedPatroni}
		case ownEpoch > cur.Epoch:
			l := *cur
			l.Epoch = ownEpoch
			next = &l
		}
	}
	if rev > seenRev {
		seenRev = rev
		if rec != nil && rec.Node == self && (next == nil || rec.Timeline > next.Timeline) {
			next = &auto.TimelineLed{Timeline: rec.Timeline, Epoch: seenBefore, At: now.UTC(), From: auto.TimelineLedReservation}
		}
	}
	return next, seenRev
}

// tlFromPoll judges what the poll shows: the store's read and this node's
// Patroni. x is the record's holder.
func tlFromPoll(self string, led *auto.TimelineLed, v patroniView, sv storeView) (obs tlObservation, x string) {
	switch {
	case led == nil:
		return tlNo, ""
	case !sv.ok() || !sv.recFound || sv.recErr != nil:
		return tlUnknown, ""
	}
	x = sv.rec.Node
	switch {
	case x == self || sv.rec.Epoch <= led.Epoch:
		// No other node claimed the record since this node led.
		return tlNo, x
	case !sv.lockFound || sv.lockHolder != x:
		return tlNo, x
	case !v.asked || v.err != nil:
		return tlUnknown, x
	case v.leader || !isReplicaRole(v.status.Role):
		return tlNo, x
	}
	return tlYes, x
}

// tlFromView judges Patroni's cluster view, asked after the read: x leads on
// Led's timeline.
func tlFromView(led auto.TimelineLed, x string, cl patroni.Cluster, clErr error) tlObservation {
	if clErr != nil {
		return tlUnknown
	}
	if cl.Leader != x {
		return tlNo
	}
	m, ok := findMember(cl, x)
	switch {
	case !ok || m.Timeline <= 0:
		return tlUnknown
	case m.Timeline != led.Timeline:
		return tlNo
	}
	return tlYes
}

// tlFromPostgres judges this node's own Postgres: in recovery, its control
// file on Led's timeline, its walreceiver on none higher.
func tlFromPostgres(led auto.TimelineLed, st postgres.Status, err error) tlObservation {
	switch {
	case err != nil || !st.Running:
		return tlUnknown
	case !st.InRecovery || int64(st.Timeline) != led.Timeline || int64(st.WalReceiver.ReceivedTLI) > led.Timeline:
		return tlNo
	}
	return tlYes
}

// tlStep advances the run of observations; hold says to begin the hold.
func tlStep(w tlWatch, obs tlObservation, x string, now time.Time) (next tlWatch, hold bool) {
	switch obs {
	case tlNo:
		return tlWatch{}, false
	case tlUnknown:
		return w, false
	}
	if w.first.IsZero() || w.leader != x {
		return tlWatch{first: now, leader: x}, false
	}
	return w, now.Sub(w.first) >= tlHoldSettle
}

// rejoinDone reports whether Patroni's cluster view and this node's own
// Postgres show a completed rebuild: a replica streaming (Status.Streaming,
// a recent message) from the leader, on the leader's timeline, from a
// postmaster that started once Patroni had accepted the reinitialization
// (reinitAt). A held node's old database, started for the rejoin, streams
// from the leader on the leader's timeline too: that is the collision.
func rejoinDone(self string, cl patroni.Cluster, clErr error, st postgres.Status, pgErr error, reinitAt time.Time) bool {
	if reinitAt.IsZero() || clErr != nil || cl.Leader == "" || cl.Leader == self {
		return false
	}
	m, ok := findMember(cl, self)
	l, lok := findMember(cl, cl.Leader)
	if !ok || !lok || !isReplicaRole(m.Role) || m.State != "streaming" || l.Timeline <= 0 || m.Timeline != l.Timeline {
		return false
	}
	return pgErr == nil && st.Running && st.InRecovery && st.Streaming && int64(st.WalReceiver.ReceivedTLI) == l.Timeline &&
		!st.StartTime.IsZero() && !st.StartTime.Before(reinitAt)
}

// tlPublished is Led and the hold as the node record publishes them.
func (a *Agent) tlPublished() (*auto.TimelineLed, *auto.TimelineHold) {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return tlPublishedOf(a.am.disk)
}

func tlPublishedOf(d autoStateDisk) (*auto.TimelineLed, *auto.TimelineHold) {
	var led *auto.TimelineLed
	if d.Led != nil {
		l := *d.Led
		led = &l
	}
	var hold *auto.TimelineHold
	if d.TimelineHold != nil {
		h := *d.TimelineHold
		h.Rejoin = d.Rejoining
		hold = &h
	}
	return led, hold
}

// tlHoldHolds reports whether the hold keeps the Postgres container stopped:
// held, and no `synha rejoin` running.
func (a *Agent) tlHoldHolds() bool {
	if a.am == nil {
		return false
	}
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return a.am.disk.TimelineHold != nil && a.am.disk.Rejoining.IsZero()
}

// tlHoldNow is the hold, nil when there is none.
func (a *Agent) tlHoldNow() (*auto.TimelineHold, time.Time) {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	if a.am.disk.TimelineHold == nil {
		return nil, time.Time{}
	}
	h := *a.am.disk.TimelineHold
	return &h, a.am.disk.Rejoining
}

// tlLedNote records Led from this tick's poll.
func (a *Agent) tlLedNote(v patroniView, sv storeView) {
	self := a.cfg.NodeID
	var leaderTL int64
	if v.leader && v.status.Timeline > 0 {
		leaderTL = v.status.Timeline
	}
	var ownEpoch uint64
	var rec *auto.TimelineRecord
	var rev int64
	if sv.ok() {
		if sv.recFound && sv.recErr == nil && sv.rec.Node == self {
			ownEpoch = sv.rec.Epoch
		}
		if sv.counterFound {
			rev = sv.counterRev
			if r, err := auto.ParseTimelineRecord(sv.counterVal); err == nil {
				rec = &r
			}
		}
	}
	if leaderTL == 0 && rev == 0 {
		return
	}
	now := a.now()
	var changed *auto.TimelineLed
	a.autoNote(func(s *autoStateDisk) {
		led, seen := tlLedNext(s.Led, self, leaderTL, ownEpoch, sv.seenBefore, rec, rev, s.TimelineCounterRev, now)
		if led != s.Led {
			s.Led, changed = led, led
		}
		s.TimelineCounterRev = seen
	})
	if changed != nil {
		a.log.Info("recorded the timeline this node leads on (D45)", "timeline", changed.Timeline, "epoch", changed.Epoch,
			"from", changed.From)
		a.housekeepSoon.Store(true)
	}
}

// tlHoldTick runs the backstop on one tick, after the poll.
func (a *Agent) tlHoldTick(ctx context.Context, pc PatroniClient, v patroniView, sv storeView) {
	if a.am.witness {
		return
	}
	a.tlLedNote(v, sv)
	a.promoteAcceptTick(ctx, sv)
	am := a.am
	am.mu.Lock()
	d := am.disk
	lapse := am.lapse != nil
	am.mu.Unlock()
	switch {
	case !d.Rejoining.IsZero() && d.RejoinReinit.IsZero() && a.now().Sub(d.Rejoining) > tlRejoinStartWait+time.Minute:
		// The rejoin ended (or its agent process did) before Patroni
		// accepted the reinitialization: a hold applies again.
		a.log.Warn("a `synha rejoin` began but Patroni never accepted its reinitialization; it is over", "began", d.Rejoining)
		a.autoNote(func(s *autoStateDisk) { s.Rejoining = time.Time{} })
		return
	case !d.Rejoining.IsZero():
		// A `synha rejoin` runs: its completion ends Led and any hold.
		if pc != nil {
			cl, clErr := a.autoRefreshCluster(ctx, pc, true)
			st, err := a.postgres().Status(ctx)
			if rejoinDone(a.cfg.NodeID, cl, clErr, st, err, d.RejoinReinit) {
				a.tlRejoined(ctx, cl.Leader)
				return
			}
		}
		if tlRejoinStalled(d.RejoinReinit, a.now()) {
			am.mu.Lock()
			first := !am.tlRejoinLogged.Equal(d.RejoinReinit)
			am.tlRejoinLogged = d.RejoinReinit
			am.mu.Unlock()
			if first {
				a.log.Error(tlRejoinProblem(d.TimelineHold, d.Rejoining, d.RejoinReinit, a.now(), patroniState(v)))
			}
		}
		return
	case d.TimelineHold != nil:
		a.tlHoldStop(ctx, "found running while held")
		return
	case lapse || a.storeLostWhy() != "":
		am.mu.Lock()
		am.tlWatch = tlWatch{}
		am.mu.Unlock()
		return
	}
	obs, x := tlFromPoll(a.cfg.NodeID, d.Led, v, sv)
	if obs == tlYes {
		if pc == nil {
			obs = tlUnknown
		} else {
			cl, clErr := a.autoRefreshCluster(ctx, pc, true)
			obs = tlFromView(*d.Led, x, cl, clErr)
		}
	}
	if obs == tlYes {
		st, err := a.postgres().Status(ctx)
		obs = tlFromPostgres(*d.Led, st, err)
	}
	am.mu.Lock()
	w, hold := tlStep(am.tlWatch, obs, x, a.now())
	am.tlWatch = w
	am.mu.Unlock()
	if hold {
		a.tlHoldBegin(ctx, *d.Led, x, sv.rec.Epoch, w.first)
	}
}

// tlHoldBegin begins the hold: the state file, the node record, then the
// stop.
func (a *Agent) tlHoldBegin(ctx context.Context, led auto.TimelineLed, x string, epoch uint64, first time.Time) {
	now := a.now()
	h := &auto.TimelineHold{Timeline: led.Timeline, Leader: x, Epoch: epoch, Since: now.UTC()}
	a.autoNote(func(s *autoStateDisk) { s.TimelineHold, s.Rejoining, s.RejoinReinit = h, time.Time{}, time.Time{} })
	a.am.mu.Lock()
	a.am.tlWatch = tlWatch{}
	a.am.mu.Unlock()
	a.log.Error(fmt.Sprintf("TIMELINE COLLISION: this node led on timeline %d, and Patroni made it a replica of %s, which leads on "+
		"timeline %d too; Patroni does not rewind between equal timelines, so this database has writes %s never had. The Postgres "+
		"container is stopped and kept stopped (D45) until `synha rejoin` runs here", led.Timeline, x, led.Timeline, x),
		"led_epoch", led.Epoch, "led_from", led.From, "leader_epoch", epoch, "first_seen", first.UTC().Format(time.RFC3339))
	a.housekeepSoon.Store(true)
	if err := a.publishNodeRecord(ctx); err != nil {
		a.log.Warn("could not publish the hold in the node record now; the housekeeping loop does within 15 s", "error", err)
	}
	a.tlHoldStop(ctx, "held")
}

// tlHoldStop stops the Postgres container while the hold keeps it stopped.
func (a *Agent) tlHoldStop(ctx context.Context, why string) {
	am := a.am
	am.fenceMu.Lock()
	defer am.fenceMu.Unlock()
	if !a.tlHoldHolds() {
		return
	}
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tlHoldStopGrace+20*time.Second)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil {
		a.log.Error("this node is held for a timeline collision (D45), but the Postgres container cannot be found to stop it",
			"error", err)
		return
	}
	if !ct.Running {
		return
	}
	if err := a.eng.Stop(fctx, ct.ID, tlHoldStopGrace); err != nil {
		a.log.Error("could not stop the Postgres container of this node, held for a timeline collision (D45); trying again on "+
			"the next tick", "error", err, "reason", why)
		return
	}
	a.log.Error("stopped the Postgres container: this node is held for a timeline collision (D45); run `synha rejoin` here",
		"reason", why)
}

// tlRejoined ends Led and any hold after a completed `synha rejoin`.
func (a *Agent) tlRejoined(ctx context.Context, leader string) {
	var had autoStateDisk
	a.autoNote(func(s *autoStateDisk) {
		had = *s
		s.Led, s.TimelineHold, s.Rejoining, s.RejoinReinit = nil, nil, time.Time{}, time.Time{}
	})
	a.am.mu.Lock()
	a.am.tlWatch = tlWatch{}
	a.am.mu.Unlock()
	if had.Led == nil && had.TimelineHold == nil && had.Rejoining.IsZero() {
		return
	}
	args := []any{"leader", leader}
	if had.Led != nil {
		args = append(args, "led_timeline", had.Led.Timeline)
	}
	if had.TimelineHold != nil {
		a.log.Warn("the rejoin completed: this node streams from the leader on its timeline; the timeline hold ends (D45)", args...)
	} else {
		a.log.Info("the rejoin completed: this node streams from the leader on its timeline", args...)
	}
	a.housekeepSoon.Store(true)
	if err := a.publishNodeRecord(ctx); err != nil {
		a.log.Debug("could not publish the node record now; the housekeeping loop does", "error", err)
	}
}

// tlHoldProblem is the held node's problem in status, "" when not held.
func tlHoldProblem(h *auto.TimelineHold, rejoining time.Time) string {
	if h == nil {
		return ""
	}
	if !rejoining.IsZero() {
		return fmt.Sprintf("this node is held for a timeline collision (D45): it led on timeline %d, the number %s took too. A "+
			"`synha rejoin` began at %s: Patroni copies %s's database, and the hold ends when this node streams from the leader on "+
			"the leader's timeline", h.Timeline, h.Leader, rejoining.UTC().Format(time.RFC3339), h.Leader)
	}
	return fmt.Sprintf("this node led on timeline %[1]d, and Patroni then made it a replica of %[2]s, which leads on timeline %[1]d "+
		"too: both promotions took the same number. Patroni does not rewind between equal timelines, so this database has writes "+
		"%[2]s never had and lacks %[2]s's. Its Postgres container is kept stopped (D45, since %[3]s), and its pre_promote hook "+
		"refuses a promotion while the hold stands. Run `synha rejoin` here: Patroni copies %[2]s's database, and the writes only "+
		"this node had are lost. If %[2]s is lost instead, `synha promote --yes` here lets this node lead with its own database "+
		"and loses every write %[2]s accepted since it took over (epoch %[4]d and after)",
		h.Timeline, h.Leader, h.Since.UTC().Format(time.RFC3339), h.Epoch)
}

// tlRejoinStalled reports whether a rejoin whose reinitialization Patroni
// accepted at reinit has run for tlRejoinBound without completing.
func tlRejoinStalled(reinit, now time.Time) bool {
	return !reinit.IsZero() && now.Sub(reinit) >= tlRejoinBound
}

// patroniState is this node's state as Patroni answered it, "" without an
// answer.
func patroniState(v patroniView) string {
	if !v.asked || v.err != nil {
		return ""
	}
	return v.status.State
}

// tlRejoinProblem is a stalled rejoin (tlRejoinStalled) as a problem: h is
// the hold, nil when there is none, and state this node's Patroni state, ""
// when Patroni does not answer.
func tlRejoinProblem(h *auto.TimelineHold, rejoining, reinit, now time.Time, state string) string {
	patroni := "Patroni does not answer"
	if state != "" {
		patroni = fmt.Sprintf("Patroni reports it %q", state)
	}
	held := ""
	if h != nil {
		held = fmt.Sprintf(" The hold for the timeline collision with %s on timeline %d stands: the pre_promote hook here refuses "+
			"a promotion, and the Postgres container runs for the copy", h.Leader, h.Timeline)
	}
	return fmt.Sprintf("a `synha rejoin` began here at %s, and Patroni accepted its reinitialization at %s, %s ago, but this node "+
		"does not stream from the leader yet (%s). Patroni deleted this node's database and copies the leader's with "+
		"pg_basebackup: a large database over a slow link may still be copying, or the copy fails and Patroni tries again. Read "+
		"this node's Postgres log (`compose logs postgres`). If pg_basebackup fails (no space on this node's data volume, the "+
		"leader's pg_hba.conf or max_wal_senders, the link), fix the cause: Patroni tries again by itself, and `synha rejoin` "+
		"starts a fresh copy (runbook \"A rejoin does not complete\"). Until the rejoin completes, the timeline collision check "+
		"(D45) is off on this node.%s",
		rejoining.UTC().Format(time.RFC3339), reinit.UTC().Format(time.RFC3339), now.Sub(reinit).Round(time.Minute), patroni, held)
}

// tlProblemOf is the timeline hold's or a stalled rejoin's problem from the
// state file, "" when there is neither; held: the hold keeps the Postgres
// container stopped. state is as for tlRejoinProblem.
func tlProblemOf(d *autoStateDisk, now time.Time, state string) (problem string, held bool) {
	if !d.Rejoining.IsZero() && tlRejoinStalled(d.RejoinReinit, now) {
		return tlRejoinProblem(d.TimelineHold, d.Rejoining, d.RejoinReinit, now, state), false
	}
	return tlHoldProblem(d.TimelineHold, d.Rejoining), d.TimelineHold != nil && d.Rejoining.IsZero()
}

// rejoinStatus is a rejoin in status, nil when none runs.
func rejoinStatus(d *autoStateDisk, now time.Time) *RejoinStatus {
	if d.Rejoining.IsZero() {
		return nil
	}
	return &RejoinStatus{Began: d.Rejoining.UTC(), Reinitialized: d.RejoinReinit.UTC(), Stalled: tlRejoinStalled(d.RejoinReinit, now)}
}
