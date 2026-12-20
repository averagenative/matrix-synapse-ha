package agent

// A tenure that lapsed while this node was gone (design D36).
//
// A node whose agent did not run from before the watchdog's time (rule (b),
// fenceMargin before the lock's end) until after the lock's end was frozen,
// paused or starved as a whole: its Patroni could not renew the lock, nor its
// agent fence the database. Meanwhile the other node may have taken the lock,
// promoted, claimed the leader record and served. On thaw the stale node's
// Postgres is still a primary on the old timeline, and its Patroni can end up
// holding the leader key again: a thawed etcd member that led raft before the
// freeze can revoke the current leader's lease (etcd's stale lessor, see
// .notes/etcd-thaw-repro.md), and Patroni's update of a lock it believes it
// holds falls back to "create if absent" with no timeline check. Patroni then
// keeps or restarts this node's Postgres as primary, the other node's Patroni
// demotes and is rewound onto the old timeline, and every write the other
// node acknowledged since the failover is lost. A kill alone does not help:
// Patroni, holding the key, starts Postgres again as primary.
//
// So, once the agent notices such a lapse, until it is resolved:
//   - Patroni's "this node leads" counts as a no for the serving machine:
//     nothing is claimed, and Synapse does not run.
//   - The Postgres container is killed (no probe, no second read: whatever a
//     read shows, this database may be stale) and kept stopped, except while
//     a fresh read shows the lock held by another node (Patroni then follows
//     that node and rewinds this one), or held by nobody while the record
//     shows that nobody served since (Patroni may then take the lock).
//   - When a read shows Patroni's leader key naming this node and the leader
//     record at an epoch above the highest this node had seen, whoever holds
//     it and whether or not it is released, the key is deleted by
//     compare-and-swap on its mod revision. With this node's Patroni stopped,
//     the other node's Patroni is the only candidate, takes the lock and
//     promotes, and its agent claims.
//
// Every decision is made on one read: the record and the key come from one
// etcd transaction (GetKeysAt, a txn of range requests, which etcd answers at
// one revision). Only reads begun after the lapse was noticed count (after
// the process started, for a lapse an earlier process noticed): a read
// answered before the freeze and evaluated after the thaw, as the guard's
// can be, says nothing about now; with one, the agent only kills (kill
// first: a read first would keep a stale primary writable for up to the
// store budget, wider than D21's window). Patroni's
// cluster view for (ii) is asked after the read. The lapse is resolved when
// such a read, and for (ii) Patroni's cluster view, show
//
//	(i)   the key naming this node on the same lease as before the lapse:
//	      Patroni stayed connected throughout (an expired lease cannot be
//	      renewed), so only the agent was held up;
//	(ii)  the key naming another node, and Patroni's cluster view this node
//	      a replica in state streaming from that node, on a timeline above
//	      the one this node had as leader: this database follows the newer
//	      history. With that timeline unknown, the lock holder must also be
//	      the record's holder. This node's own promotion is never proof: an
//	      un-rewound database that Patroni promotes is on a higher timeline
//	      too. Patroni's "streaming" is the walreceiver's status flag, which
//	      a walreceiver that never connected or hangs keeps (D45), so this
//	      node's own Postgres, asked after the read too, must also run in
//	      recovery with its walreceiver streaming (postgres.Status.Streaming:
//	      a message within 1.25 times wal_receiver_timeout) on a timeline
//	      above that one (above 0 when it is unknown), connected to the host
//	      and port Patroni's view lists for the lock holder, by a walreceiver
//	      process that started after the lapsed lock's end. The timeline is
//	      the proof: Postgres moves its recovery onto a timeline only if that
//	      timeline forks at or after its replay position, and the primary's
//	      walsender refuses a start outside its history, so a database that
//	      kept writes past the fork streams on the newer timeline only once
//	      pg_rewind removed them; and that stays true. How recent the last
//	      message is adds nothing to it (design D36, D45);
//	(iii) the key naming this node and the record at an epoch this node had
//	      seen: nobody served since, and while the key is this node's nobody
//	      else can claim; Patroni keeps this node's own tail too. A key naming
//	      another node is not enough: that node may claim next, and this
//	      node's stale Patroni may then take the key again;
//	(iv)  the operator promotes this node (`synha promote --yes`),
//	      accepting the loss of what the other node accepted.
//
// Once a read showed that another node served since (stale), only (ii) and
// (iv) can end the lapse.
//
// While a lapse waits, every tick names the first condition its read, and
// for (ii) Patroni's cluster view and this node's Postgres, do not meet
// (lapseWaiting): the agent logs it once per change, with how long and over
// how many ticks the one before held, and the warning shows it.
//
// The lapse, and what is needed to notice one (the deadline, the tenure's
// lease, the timeline as leader, the highest epoch seen), are in the state
// file: an agent that starts, in the same boot, after this node's lock
// deadline has passed treats it as a lapse, since it cannot know whether its
// predecessor acted in time; and a lapse noticed before an agent restart is
// kept. After a reboot, or with the state file lost, nothing is known: the
// node starts as one without history (Patroni's own rules apply).

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// lapseState is a lapsed tenure while it is not resolved. Guarded by
// autoMode.mu.
type lapseState struct {
	// noticed is when the agent noticed, deadline the lapsed tenure's end,
	// and lease its lease (0: unknown).
	noticed, deadline time.Time
	lease             int64
	// fresh: only a read begun at or after it counts (noticed, or this
	// process's start for a restored lapse). Not persisted.
	fresh time.Time
	// seen is the highest epoch this node knew of before the lapse, and
	// timeline the one Patroni reported while this node led (0: unknown).
	seen     uint64
	timeline int64
	// hold: keep the Postgres container stopped.
	hold bool
	// stale says, once a read showed it, which node served since and at
	// which epoch.
	stale string
	// keysDeleted counts Patroni leader keys deleted.
	keysDeleted int
	// wait is what the lapse waits for, from the last tick. Not persisted.
	wait lapseWait
}

// lapseWait is the condition a lapse waits for (lapseWaiting's why), since
// when and over how many ticks.
type lapseWait struct {
	why   string
	since time.Time
	ticks int
}

// logArgs are w's figures for a log line, each key prefixed with p.
func (w lapseWait) logArgs(p string, now time.Time) []any {
	if w.why == "" {
		return nil
	}
	return []any{p + "waited_on", w.why, p + "waited_for", now.Sub(w.since).Round(100 * time.Millisecond).String(),
		p + "waited_ticks", w.ticks}
}

// lapseDisk is lapseState in the state file.
type lapseDisk struct {
	Noticed  time.Time `json:"noticed"`
	Deadline time.Time `json:"deadline"`
	Lease    int64     `json:"lease,omitempty"`
	Seen     uint64    `json:"seen_epoch,omitempty"`
	Timeline int64     `json:"timeline,omitempty"`
	Stale    string    `json:"stale,omitempty"`
}

// LapseStatus is a lapsed tenure in status (D36).
type LapseStatus struct {
	Noticed      time.Time `json:"noticed"`
	LockEnded    time.Time `json:"lock_ended"`
	SeenEpoch    uint64    `json:"seen_epoch"`
	Timeline     int64     `json:"timeline,omitempty"`
	PostgresHeld bool      `json:"postgres_held"`
	Stale        string    `json:"stale,omitempty"`
	KeysDeleted  int       `json:"keys_deleted,omitempty"`
	// Waiting is the condition the lapse waits for, from the agent's last
	// tick.
	Waiting string `json:"waiting,omitempty"`
}

// lapseNotice notices a lapse at the start of a tick, before the poll: the
// serving machine must not see this tick's Patroni answer as a yes.
func (a *Agent) lapseNotice() {
	if a.am == nil || a.am.witness || !a.cfg.Auto.FencePostgres {
		return
	}
	a.am.mu.Lock()
	l := a.lapseNoticeLocked(a.now())
	a.am.mu.Unlock()
	a.lapseBegan(l)
}

// lapseNoticeLocked starts a lapse when this node's lock deadline has come
// and the watchdog's previous evaluation was before its time to act. It
// returns the new lapse, or nil. am.mu is held.
func (a *Agent) lapseNoticeLocked(now time.Time) *lapseState {
	am := a.am
	f := &am.fence
	if am.lapse != nil || f.deadline.IsZero() || f.lastEval.IsZero() || !reached(now, f.deadline) ||
		reached(f.lastEval, f.deadline.Add(-fenceMargin)) {
		return nil
	}
	l := &lapseState{noticed: now, fresh: now, deadline: f.deadline, lease: f.deadlineLease, seen: max(am.disk.Seen, am.epochLocked()),
		timeline: f.heldTimeline, hold: true}
	am.lapse = l
	// This is an evaluation: the same deadline must not start a second
	// lapse once this one is resolved.
	f.lastEval = now
	return l
}

// lapseBegan logs and records a lapse that just began.
func (a *Agent) lapseBegan(l *lapseState) {
	if l == nil {
		return
	}
	a.log.Error("THIS NODE'S LEADER LOCK LAPSED WHILE IT WAS GONE: "+lapseGone(l.noticed, l.deadline)+"; Postgres is stopped "+
		"and kept stopped, and nothing is claimed, until the store shows who leads now", "seen_epoch", l.seen, "timeline", l.timeline)
	a.lapseSave()
	a.warn.set(wAutoLapse, a.lapseMessage())
}

// lapseGone says how the agent was gone past the deadline. A lapse is noticed
// when the deadline came on the monotonic or on the wall clock (reached):
// when only the wall clock passed it, the machine was suspended (Linux's
// monotonic clock stops then) or its wall clock was stepped forward, and the
// time on the monotonic clock is not "after" the deadline at all.
func lapseGone(noticed, deadline time.Time) string {
	r := func(d time.Duration) string { return d.Round(100 * time.Millisecond).String() }
	if mono := noticed.Sub(deadline); mono >= 0 {
		return "the agent did not run from before the lock's end until " + r(mono) + " after it"
	}
	return "the wall clock passed the lock's end " + r(noticed.Round(0).Sub(deadline.Round(0))) + " ago while the " +
		"agent did not run, although its monotonic clock is still " + r(-noticed.Sub(deadline)) + " before it: the " +
		"machine was suspended, or its wall clock was stepped forward"
}

// lapseSave writes the lapse to the state file (nil clears it).
func (a *Agent) lapseSave() {
	a.am.mu.Lock()
	var d *lapseDisk
	if l := a.am.lapse; l != nil {
		d = &lapseDisk{Noticed: l.noticed.Round(0), Deadline: l.deadline.Round(0), Lease: l.lease, Seen: l.seen,
			Timeline: l.timeline, Stale: l.stale}
	}
	a.am.mu.Unlock()
	a.autoNote(func(s *autoStateDisk) { s.Lapse = d })
}

// lapseRestore takes a lapse an earlier process persisted: Postgres stays
// held until a fresh read resolves it.
func (a *Agent) lapseRestore() {
	am := a.am
	am.mu.Lock()
	d := am.disk.Lapse
	if d != nil {
		am.lapse = &lapseState{noticed: d.Noticed, fresh: a.now(), deadline: d.Deadline, lease: d.Lease, seen: d.Seen,
			timeline: d.Timeline, stale: d.Stale, hold: true}
	}
	am.mu.Unlock()
	if d != nil {
		a.log.Warn("an earlier agent process noticed that this node's lock lapsed; Postgres stays stopped until the store shows who leads",
			"noticed", d.Noticed, "seen_epoch", d.Seen)
		a.warn.set(wAutoLapse, a.lapseMessage())
	}
}

// lapseAtStart treats a lock deadline that passed before this process
// started (in the same boot, fenceRestoreDeadline) as a lapse: whether the
// earlier process acted in time is not known. The first read resolves it
// when Patroni kept the lock or nobody served since.
func (a *Agent) lapseAtStart() {
	if !a.cfg.Auto.FencePostgres {
		return
	}
	am := a.am
	now := a.now()
	am.mu.Lock()
	f := &am.fence
	var l *lapseState
	if am.lapse == nil && !f.deadline.IsZero() && reached(now, f.deadline) {
		l = &lapseState{noticed: now, fresh: now, deadline: f.deadline, lease: f.deadlineLease, seen: max(am.disk.Seen, am.epochLocked()),
			timeline: f.heldTimeline, hold: true}
		am.lapse = l
		f.lastEval = now
	}
	am.mu.Unlock()
	if l == nil {
		return
	}
	a.log.Error("THIS NODE'S LEADER LOCK ENDED BEFORE THIS AGENT STARTED: whether the earlier agent process acted in time is not "+
		"known, so the lapse rules apply (D36); Postgres is stopped and kept stopped, and nothing is claimed, until the store shows "+
		"who leads now", "ended", now.Sub(l.deadline).Round(100*time.Millisecond).String()+" ago", "seen_epoch", l.seen)
	a.lapseSave()
	a.warn.set(wAutoLapse, a.lapseMessage())
}

// lapseHolds reports whether a lapse keeps the Postgres container stopped.
func (a *Agent) lapseHolds() bool {
	if a.am == nil {
		return false
	}
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return a.am.lapse != nil && a.am.lapse.hold
}

// lapseNoteLeader records the timeline Patroni reports while this node is the
// lock-holding primary.
func (a *Agent) lapseNoteLeader(v patroniView) {
	if !v.leader || v.status.Timeline <= 0 {
		return
	}
	a.am.mu.Lock()
	if a.am.lapse == nil {
		a.am.fence.heldTimeline = v.status.Timeline
	}
	a.am.mu.Unlock()
}

// lapseFilter turns Patroni's "this node leads" into a no while a lapse is
// not resolved: the serving machine claims nothing and stops Synapse.
func (a *Agent) lapseFilter(v patroniView) patroniView {
	a.am.mu.Lock()
	l := a.am.lapse
	a.am.mu.Unlock()
	if l == nil || !v.leader {
		return v
	}
	v.leader, v.no, v.role = false, true, autoRoleStandby
	v.why = "this node's leader lock lapsed while it was gone, and it is not yet known that no other node served since (D36)"
	return v
}

// lapseStep runs the watchdog while a lapse is not resolved, and reports
// whether it did (the caller then applies none of the usual rules). The
// caller holds fenceMu.
func (a *Agent) lapseStep(ctx context.Context, sv storeView, from string) bool {
	am := a.am
	self := a.cfg.NodeID
	am.mu.Lock()
	l := am.lapse
	var cur lapseState
	if l != nil {
		cur = *l
	}
	am.mu.Unlock()
	if l == nil {
		return false
	}
	old := sv.ok() && !cur.freshRead(sv)
	if old {
		// A read begun before the lapse was noticed says nothing about now:
		// as if the store could not be read (kill, delete nothing).
		sv = storeView{}
	}
	if resolved := lapseResolution(self, cur, sv, lapseFollow{}); resolved != "" {
		a.lapseEnd(resolved)
		return false
	}
	recOK := sv.ok() && sv.recFound && sv.recErr == nil
	// Someone served after this node: the record's epoch is above the
	// highest it had seen, whoever holds it, released or not (the other
	// node releases its record when its Patroni demotes on losing the key).
	newer := recOK && sv.rec.Epoch > cur.seen
	if newer {
		stale := fmt.Sprintf("%s has served at epoch %d", sv.rec.Node, sv.rec.Epoch)
		am.mu.Lock()
		changed := l.stale != stale
		l.stale = stale
		am.mu.Unlock()
		if changed {
			a.lapseSave()
		}
	}
	otherHolds := sv.ok() && sv.lockFound && sv.lockHolder != self
	// Nobody holds the lock and nobody served since: Patroni may run and
	// take it (then (iii) resolves the lapse), or follow the node that does.
	freeLock := sv.ok() && !sv.lockFound && recOK && !newer
	am.mu.Lock()
	l.hold = !otherHolds && !freeLock
	am.mu.Unlock()
	a.warn.set(wAutoLapse, a.lapseMessage())

	if freeLock {
		a.lapseStartHeld(ctx)
		return true
	}
	if otherHolds {
		// Another node holds the lock: Postgres may run, as a replica that
		// Patroni rewinds and makes follow that node. A primary here is
		// rule (a)'s case, without the second read.
		d := fenceDecision{why: fmt.Sprintf("this node's lock lapsed while it was gone, and the store shows the leader lock held by %s",
			sv.lockHolder), otherHolds: true, lapse: true, tenure: fmt.Sprintf("%s/%x", sv.lockHolder, sv.lockLease)}
		if a.fenceCheck(ctx, d, from) == fenceSafe {
			a.lapseStartHeld(ctx)
		}
		return true
	}

	// The lock names this node, nobody, or the store cannot be read: the
	// database must not run, whatever it is now.
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if ct, err := a.eng.Find(fctx, a.postgresRef); err != nil {
		a.fenceNote(fmt.Sprintf("this node's lock lapsed, but the Postgres container cannot be found: %v", err))
	} else if ct.Running {
		why := "this node's leader lock lapsed while it was gone, and "
		switch {
		case old:
			why += "the only read at hand began before the lapse was noticed"
		case !sv.ok():
			why += "the store cannot be read"
		case !sv.lockFound:
			why += "the store shows no member holding the lock"
		default:
			why += "the store shows the lock naming this node again, on a new lease"
		}
		a.fenceKill(fctx, ct.ID, fenceDecision{why: why, lapse: true}, postgres.RecoveryUnknown,
			"not probed: whatever it is now, this database may lack what another node accepted", from)
	}
	if newer && sv.lockFound && sv.lockHolder == self {
		a.lapseDeleteLock(fctx, sv)
	}
	return true
}

// lapseStartHeld starts a Postgres container the hold kept stopped.
func (a *Agent) lapseStartHeld(ctx context.Context) {
	am := a.am
	am.mu.Lock()
	pending := am.disk.PostgresRestartPending || am.fenceRestartPending
	am.mu.Unlock()
	if !pending {
		return
	}
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if ct, err := a.eng.Find(sctx, a.postgresRef); err == nil && !ct.Running {
		a.fenceRestart(sctx, ct.ID)
	}
}

// freshRead reports whether sv is a read begun after the lapse was noticed
// (after this process started, for a restored lapse).
func (l lapseState) freshRead(sv storeView) bool { return sv.ok() && !sv.at.Before(l.fresh) }

// lapseFollow is what Patroni's cluster view, asked after the store was read,
// says of this node following the lock holder (D36 (ii)).
type lapseFollow struct {
	// at is when it was asked, asked whether it answered (askErr when not).
	at     time.Time
	asked  bool
	askErr error
	// member: the view lists this node, with role and state. streaming:
	// this member is a replica in state streaming; leader is the view's
	// leader, and timeline this member's timeline in the view.
	member      bool
	role, state string
	streaming   bool
	leader      string
	timeline    int64
	// holderListed: the view lists the lock holder (the read's) with a
	// host; holderHost and holderPort are that member's, which Patroni
	// writes into this node's primary_conninfo when it follows it.
	holderListed bool
	holderHost   string
	holderPort   int
	// pgAt is when this node's own Postgres was asked, pgAsked whether it
	// answered and runs in recovery; pgStreaming its walreceiver streams
	// (Status.Streaming), receivedTLI is the walreceiver's timeline,
	// senderHost and senderPort whom it connected to (pg_stat_wal_receiver,
	// as primary_conninfo names it), rowPID the process of that row, and
	// procPID and procStart the walreceiver process pg_stat_activity shows.
	pgAt            time.Time
	pgAsked         bool
	pgStreaming     bool
	receivedTLI     int64
	senderHost      string
	senderPort      int
	rowPID, procPID int
	procStart       time.Time
	// For lapseWaiting: the query's error, what Postgres showed, its
	// walreceiver's status and the age of its last message (-1 unknown),
	// and wal_receiver_timeout.
	pgErr                   error
	pgRunning, pgInRecovery bool
	walStatus               string
	lastMsgAge, rcvTimeout  time.Duration
}

// ownFollows reports whether this node's own Postgres, asked after the read,
// confirms Patroni's view (D36 (ii)): it runs in recovery, and its
// walreceiver streams (Status.Streaming) on a timeline above l's, connected
// to the lock holder's host and port as the view lists them, and its process
// started after the lapsed lock's end. When its last message came does not
// count: see the comment at the top.
func (fw lapseFollow) ownFollows(sv storeView, l lapseState) bool {
	return fw.pgAsked && !fw.pgAt.Before(sv.at) && fw.pgStreaming && fw.receivedTLI > l.timeline && fw.senderIsHolder() &&
		fw.rowPID != 0 && fw.rowPID == fw.procPID && fw.procStart.After(l.deadline)
}

// senderIsHolder reports whether the walreceiver is connected to the lock
// holder: the sender's host and port are the ones Patroni's cluster view
// lists for it. Patroni 4.1.5 writes primary_conninfo from that member's
// conn_kwargs (its conn_url through urlparse: the host lowercased, an IPv6
// address without brackets, the port 5432 when the URL has none), and the
// view lists the same host and port; Postgres reports the sender as
// primary_conninfo names it (libpq's PQhost and PQport), not as resolved.
// Case and IPv6 brackets are ignored. A socket directory (a path) never
// matches, since Patroni lists no member at one.
func (fw lapseFollow) senderIsHolder() bool {
	return fw.holderListed && fw.senderHost != "" && connHost(fw.senderHost) == connHost(fw.holderHost) && fw.senderPort != 0 &&
		fw.senderPort == fw.holderPort
}

// connHost is a host as primary_conninfo and Patroni's view name it, for
// comparing: lower case, without IPv6 brackets.
func connHost(h string) string {
	return strings.ToLower(strings.TrimSuffix(strings.TrimPrefix(h, "["), "]"))
}

// hostPort shows a host and port for a waiting reason.
func hostPort(host string, port int) string {
	if host == "" {
		return "no sender"
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

// lapseResolution says why what one read, and Patroni's cluster view asked
// after it, show resolves the lapse l, or "".
func lapseResolution(self string, l lapseState, sv storeView, fw lapseFollow) string {
	if !l.freshRead(sv) {
		return ""
	}
	recOK := sv.recFound && sv.recErr == nil
	mine := sv.lockFound && sv.lockHolder == self
	other := sv.lockFound && sv.lockHolder != self
	// (ii): this database streams from the lock holder. With the timeline
	// this node had as leader unknown, the lock holder must also be the
	// record's holder (it claimed, so it is the history that counts).
	follows := other && fw.asked && !fw.at.Before(sv.at) && fw.streaming && fw.leader == sv.lockHolder && fw.timeline > 0 &&
		((l.timeline > 0 && fw.timeline > l.timeline) || (l.timeline == 0 && recOK && sv.rec.Node == sv.lockHolder)) &&
		fw.ownFollows(sv, l)
	// Once another node is known to have served since this node's tenure,
	// only (ii) or the operator ends the lapse. (iii) could not fire then
	// anyway, since epochs do not go down; (i) is excluded here too.
	served := l.stale != "" || recOK && sv.rec.Epoch > l.seen
	switch {
	case follows && l.timeline > 0:
		return fmt.Sprintf("Patroni shows this node a replica streaming from %s, which holds the lock, on timeline %d, above %d from when it "+
			"led: its database follows the newer history", sv.lockHolder, fw.timeline, l.timeline)
	case follows:
		return fmt.Sprintf("Patroni shows this node a replica streaming from %s, which holds the lock and the leader record (epoch %d), on "+
			"timeline %d (the timeline this node had as leader is not known): its database follows the newer history", sv.lockHolder,
			sv.rec.Epoch, fw.timeline)
	case served:
		return ""
	case mine && l.lease != 0 && sv.lockLease == l.lease:
		return fmt.Sprintf("a fresh read shows this node holding the lock on the same lease (%x) as before: Patroni renewed it throughout", l.lease)
	case mine && recOK && sv.rec.Epoch <= l.seen:
		return fmt.Sprintf("a fresh read shows this node holding the lock and the leader record at epoch %d, which this node knew of before: "+
			"no other node served since", sv.rec.Epoch)
	}
	return ""
}

// lapseResolve ends the lapse when this tick's poll resolves it, before the
// serving machine sees Patroni's answer (lapseFilter). While another node
// holds the lock and this node's Patroni is not the leader, it asks
// Patroni's cluster view whether this node streams from that node.
func (a *Agent) lapseResolve(ctx context.Context, pc PatroniClient, sv storeView) {
	a.am.mu.Lock()
	l := a.am.lapse
	var cur lapseState
	if l != nil {
		cur = *l
	}
	a.am.mu.Unlock()
	if l == nil {
		return
	}
	self := a.cfg.NodeID
	var fw lapseFollow
	if pc != nil && cur.freshRead(sv) && sv.lockFound && sv.lockHolder != self {
		at := a.now()
		cl, err := a.autoRefreshCluster(ctx, pc, true)
		m, ok := findMember(cl, self)
		hm, hok := findMember(cl, sv.lockHolder)
		fw = lapseFollow{at: at, asked: err == nil, askErr: err, member: ok, role: m.Role, state: m.State,
			streaming: ok && isReplicaRole(m.Role) && m.State == "streaming", leader: cl.Leader, timeline: m.Timeline,
			holderListed: hok && hm.Host != "", holderHost: hm.Host, holderPort: hm.Port}
		if fw.asked && fw.streaming {
			fw.pgAt = a.now()
			st, perr := a.postgres().Status(ctx)
			w := st.WalReceiver
			fw.pgAsked = perr == nil && st.Running && st.InRecovery
			fw.pgStreaming, fw.receivedTLI = st.Streaming, int64(w.ReceivedTLI)
			fw.senderHost, fw.senderPort, fw.rowPID, fw.procPID, fw.procStart = w.SenderHost, w.SenderPort, w.PID, w.ProcPID, w.ProcStart
			fw.pgErr, fw.pgRunning, fw.pgInRecovery = perr, st.Running, st.InRecovery
			fw.walStatus, fw.lastMsgAge, fw.rcvTimeout = w.Status, w.LastMsgAge, st.ReceiverTimeout
		}
	}
	if why := lapseResolution(self, cur, sv, fw); why != "" {
		a.lapseEnd(why)
		return
	}
	a.lapseWaitNote(l, lapseWaiting(self, cur, sv, fw))
}

// lapseWaitReason is lapseWaiting's answer: why is a text for status and for
// noticing a change, with no value that changes from tick to tick; detail
// the values behind it, for the log.
type lapseWaitReason struct {
	why    string
	detail []any
}

// lapseWaiting names the first condition that keeps what one read, and for
// (ii) Patroni's cluster view and this node's Postgres asked after it, from
// resolving the lapse l, in lapseResolution's order. The caller found no
// resolution.
func lapseWaiting(self string, l lapseState, sv storeView, fw lapseFollow) lapseWaitReason {
	r := func(why string, detail ...any) lapseWaitReason { return lapseWaitReason{why: why, detail: detail} }
	ms := func(d time.Duration) string { return d.Round(time.Millisecond).String() }
	switch {
	case sv.at.IsZero():
		return r("no read of the store this tick")
	case sv.err != nil:
		return r("the store cannot be read", "error", sv.err.Error())
	case !l.freshRead(sv):
		return r("no read begun after the lapse was noticed has answered yet", "read_began", sv.at.UTC(), "fresh_from", l.fresh.UTC())
	case !sv.lockFound:
		return r("the store shows no member holding Patroni's leader lock")
	}
	recOK := sv.recFound && sv.recErr == nil
	served := l.stale != "" || recOK && sv.rec.Epoch > l.seen
	h := sv.lockHolder
	if h == self {
		switch {
		case served:
			return r("the lock names this node, but another node served since this node led: only streaming from another lock holder, "+
				"or the operator's promote, ends the lapse", "stale", l.stale)
		case !recOK:
			return r("the lock names this node on a new lease, and the leader record cannot be read")
		}
		return r("the lock names this node on a new lease, and nothing shows that nobody served since", "record_epoch", sv.rec.Epoch,
			"seen_epoch", l.seen)
	}
	// (ii): another node holds the lock.
	switch {
	case fw.at.IsZero():
		return r("Patroni's cluster view was not asked")
	case !fw.asked:
		detail := []any{}
		if fw.askErr != nil {
			detail = append(detail, "error", fw.askErr.Error())
		}
		return r("this node's Patroni does not answer for its cluster view", detail...)
	case fw.at.Before(sv.at):
		return r("Patroni's cluster view was asked before the read began")
	case !fw.streaming && !fw.member:
		return r("Patroni's cluster view does not list this node")
	case !fw.streaming:
		return r(fmt.Sprintf("Patroni's cluster view shows this node as %s in state %s, not a replica in state streaming",
			orUnknown(fw.role), orUnknown(fw.state)))
	case fw.leader != h:
		return r(fmt.Sprintf("Patroni's cluster view names %s as leader, not the lock holder %s", orUnknown(fw.leader), h))
	case fw.timeline <= 0:
		return r("Patroni's cluster view shows no timeline for this node")
	case l.timeline > 0 && fw.timeline <= l.timeline:
		return r(fmt.Sprintf("Patroni's cluster view shows this node on timeline %d, not above %d, the one it led on", fw.timeline,
			l.timeline))
	case l.timeline <= 0 && !(recOK && sv.rec.Node == h):
		return r(fmt.Sprintf("the timeline this node led on is not known, and the leader record is not %s's", h), "record_node",
			sv.rec.Node)
	}
	// (ii): this node's own Postgres (D45).
	switch {
	case fw.pgErr != nil:
		return r("this node's Postgres does not answer", "error", fw.pgErr.Error())
	case !fw.pgAsked:
		return r("this node's Postgres does not run in recovery", "running", fw.pgRunning, "in_recovery", fw.pgInRecovery)
	case fw.pgAt.Before(sv.at):
		return r("this node's Postgres was asked before the read began")
	case !fw.pgStreaming:
		return r("this node's walreceiver does not stream: no row in state streaming with a message within its freshness bound",
			"status", orUnknown(fw.walStatus), "last_msg_age", ms(fw.lastMsgAge), "wal_receiver_timeout", ms(fw.rcvTimeout))
	case fw.receivedTLI <= l.timeline:
		return r(fmt.Sprintf("this node's walreceiver is on timeline %d, not above %d", fw.receivedTLI, l.timeline))
	case !fw.holderListed:
		return r(fmt.Sprintf("Patroni's cluster view lists no host for the lock holder %s", h))
	case !fw.senderIsHolder():
		return r(fmt.Sprintf("this node's walreceiver is connected to %s, not to %s, where Patroni's cluster view lists the lock holder %s",
			hostPort(fw.senderHost, fw.senderPort), hostPort(fw.holderHost, fw.holderPort), h))
	case fw.rowPID == 0 || fw.rowPID != fw.procPID:
		return r(fmt.Sprintf("this node's walreceiver row (PID %d) is not the walreceiver process Postgres lists (PID %d)", fw.rowPID,
			fw.procPID))
	case !fw.procStart.After(l.deadline):
		return r(fmt.Sprintf("this node's walreceiver process (PID %d) started at %s, not after the lapsed lock's end at %s", fw.procPID,
			fw.procStart.UTC().Format(time.RFC3339Nano), l.deadline.UTC().Format(time.RFC3339Nano)))
	}
	return r("no condition found unmet: lapseResolution and lapseWaiting disagree")
}

func orUnknown(s string) string {
	if s == "" {
		return "(unknown)"
	}
	return s
}

// lapseWaitNote records w as what the lapse l waits for. A change of reason
// is logged, with how long and over how many ticks the one before held, and
// the warning is updated.
func (a *Agent) lapseWaitNote(l *lapseState, w lapseWaitReason) {
	now := a.now()
	am := a.am
	am.mu.Lock()
	if am.lapse != l {
		am.mu.Unlock()
		return
	}
	prev := l.wait
	changed := prev.why != w.why
	if changed {
		l.wait = lapseWait{why: w.why, since: now}
	}
	l.wait.ticks++
	am.mu.Unlock()
	if !changed {
		return
	}
	args := append(append([]any{}, w.detail...), prev.logArgs("before_", now)...)
	a.log.Info("the lapse waits (D36): "+w.why, args...)
	a.warn.set(wAutoLapse, a.lapseMessage())
}

// lapseDeleteLock deletes Patroni's leader key, which names this node,
// if it is still the version sv read, so that the other node's Patroni can
// take the lock.
func (a *Agent) lapseDeleteLock(ctx context.Context, sv storeView) {
	am := a.am
	am.mu.Lock()
	ec := am.etcd
	am.mu.Unlock()
	if ec == nil {
		return
	}
	key := patroniLeaderKey(a.cfg.Auto.Cluster)
	dctx, cancel := context.WithTimeout(ctx, a.storeBudget())
	ok, err := ec.DeleteIf(dctx, key, etcdgw.ModIs(key, sv.lockRev))
	cancel()
	switch {
	case err != nil:
		a.log.Error("could not delete Patroni's leader key that names this stale node; trying again on the next read",
			"error", err, "revision", sv.lockRev)
	case !ok:
		a.log.Warn("Patroni's leader key changed since it was read; deciding again on the next read", "revision", sv.lockRev)
	default:
		am.mu.Lock()
		if am.lapse != nil {
			am.lapse.keysDeleted++
		}
		am.mu.Unlock()
		a.log.Error("DELETED PATRONI'S LEADER KEY: it named this node, whose lock lapsed while it was gone, while the leader "+
			"record shows another node serving since; that node's Patroni takes the lock", "revision", sv.lockRev, "record",
			fmt.Sprintf("%s@%d", sv.rec.Node, sv.rec.Epoch))
	}
}

// lapseEnd resolves the lapse: the usual rules apply again, and a held
// Postgres container is started at the next tick (autoFenceRestartPending).
func (a *Agent) lapseEnd(why string) {
	a.am.mu.Lock()
	l := a.am.lapse
	a.am.lapse = nil
	a.am.mu.Unlock()
	if l == nil {
		return
	}
	a.log.Warn("this node's lapsed lock is resolved; the usual rules apply again",
		append([]any{"reason", why, "noticed", l.noticed}, l.wait.logArgs("", a.now())...)...)
	a.lapseSave()
	a.warn.clear(wAutoLapse)
	a.fenceNote("lapse resolved: " + why)
}

// lapseAccept is the operator's promote of a node whose lapse is not
// resolved: it ends the hold, accepting the loss of what another node
// accepted since. It returns what was accepted, or "" when there was no
// lapse.
func (a *Agent) lapseAccept() string {
	a.am.mu.Lock()
	l := a.am.lapse
	a.am.mu.Unlock()
	if l == nil {
		return ""
	}
	what := l.stale
	if what == "" {
		what = "no other node is known to have served since"
	}
	a.log.Error("THE OPERATOR ENDS THE HOLD OF A NODE WHOSE LOCK LAPSED: what another node accepted since may be lost", "stale", what)
	a.lapseEnd("the operator promoted this node, accepting that " + what)
	return what
}

// lapseMessage is the warning, and the problem in status, while a lapse is
// not resolved.
func (a *Agent) lapseMessage() string {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return lapseText(a.am.lapse)
}

// lapseText is lapseMessage for l, "" for nil. Callers hold autoMode.mu.
func lapseText(l *lapseState) string {
	if l == nil {
		return ""
	}
	msg := fmt.Sprintf("this node's leader lock ended at %s while the node was gone (frozen, paused or starved: its agent did not run), "+
		"noticed at %s (D36)", l.deadline.UTC().Format(time.RFC3339), l.noticed.UTC().Format(time.RFC3339))
	if l.stale != "" {
		msg += fmt.Sprintf("; since then %s, which this node had not seen (it knew of epoch %d), so its database (timeline %d) may lack "+
			"what that node accepted", l.stale, l.seen, l.timeline)
	}
	if l.hold {
		msg += ". Its Postgres is kept stopped and it claims nothing; it rejoins as a replica by itself once another node holds the lock. " +
			"If no other node can come back, `synha promote --yes` here ends the hold and accepts losing what the other node accepted " +
			"(runbook \"A node frozen longer than the lock\")"
	} else {
		msg += ". Its Postgres runs so that Patroni follows the node that holds the lock (or takes a lock nobody holds while nobody " +
			"served since); it claims nothing until it streams from the lock holder on a newer timeline, or holds the lock with nobody " +
			"having served since"
	}
	if l.wait.why != "" {
		msg += ". Not resolved yet: " + l.wait.why
	}
	return msg
}

// LapseFromStateFile reads a lapse (D36) from this node's auto-mode state
// file, for `synha auto check`; nil when there is none.
func LapseFromStateFile(cfg config.Config) (*LapseStatus, error) {
	s, err := loadAutoState(filepath.Join(cfg.StateDir, AutoStateFileName), cfg.NodeID)
	if err != nil || s.Lapse == nil {
		return nil, err
	}
	d := s.Lapse
	return &LapseStatus{Noticed: d.Noticed, LockEnded: d.Deadline, SeenEpoch: d.Seen, Timeline: d.Timeline, Stale: d.Stale}, nil
}

// FenceOffWarning is what status and `auto check` say while
// auto.fence_postgres is false.
const FenceOffWarning = "auto.fence_postgres is false: the agent does not watch this node's leader lock, so a node that stands " +
	"still (frozen, paused or starved) for longer than the lock's ttl can, when it resumes, serve again on its old database, and " +
	"what the other node acknowledged in the meantime can be lost (design D21, D36)"

// lapseStatus is the lapse in status, nil without one.
func (a *Agent) lapseStatus() *LapseStatus {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	l := a.am.lapse
	if l == nil {
		return nil
	}
	return &LapseStatus{Noticed: l.noticed, LockEnded: l.deadline, SeenEpoch: l.seen, Timeline: l.timeline,
		PostgresHeld: l.hold, Stale: l.stale, KeysDeleted: l.keysDeleted, Waiting: l.wait.why}
}
