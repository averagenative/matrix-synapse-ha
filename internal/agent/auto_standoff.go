package agent

// The WAL position standoff (design D53).
//
// Patroni's leader race defers to any member whose WAL position is ahead,
// whatever its timeline (_is_healthiest_node in patroni/ha.py), and D49 keeps
// a member that is behind the newest timeline from leading (check_timeline,
// the pre_promote hook). With two data nodes, one of them, O, a replica on an
// older timeline whose WAL position is ahead (it wrote past the point where
// the newer timeline forked off), and the other, R, the node whose promotion
// reserved the newest timeline, running as a replica on it, no node leads: O
// is refused, R defers to O, and that does not change by itself.
//
// R's agent ends it. Once no member has held Patroni's leader lock for a
// settled term (ttl) for longer than the wait (ttl + 2 x loop_wait), it asks
// Patroni for a failover to R: POST /failover naming R, the request `synha
// promote --yes` makes, without an acceptance (R's own reservation does not
// refuse it). Patroni's candidate path skips the WAL comparison, O's Patroni
// steps aside while R is healthy, R's hook reserves the next number, and
// Patroni rewinds O onto R's new timeline, which discards O's writes past the
// fork. Those are writes that the failover to R gave up already: R took the
// lock only after O's had gone (O stops being writable before its lock ends,
// D21, D50). O cannot have accepted a client write since without leading
// again: not by a promotion (it would have reserved a new number, which takes
// the reservation off R), and not as a primary that takes the key back on the
// older timeline either, since Synapse serves only under a leader record and
// a node that lost the lock serves again only under a new claim, at an epoch
// above every one R knew when it recorded leading on T (Led's epoch, D45).
//
// It asks only when, on the tick's read and on fresh reads after it:
//   - no member holds the lock, and no read since the run began showed one
//     member holding it for ttl (a refused promotion holds it for its hook's
//     budget at most, ttl - loop_wait, D51);
//   - the reservation names this node, at timeline T, and this node's Led is
//     T, at epoch E;
//   - this node's Patroni reports it a running replica on T (the timeline its
//     Postgres replays on, from IDENTIFY_SYSTEM), not paused, its watchdog
//     usable; its Postgres runs in recovery and knows no timeline but T as
//     its highest; its Patroni container runs the hook;
//   - the cluster has two data nodes; Patroni lists both and no leader, and
//     the other one as a running replica on a timeline below T; that node's
//     record publishes no Led above T or above epoch E, and no acceptance of
//     the reservation (`synha promote --yes` there decided otherwise);
//   - the leader record is this node's, or at epoch E or below: no other
//     node claimed one after this node reached T;
//   - Patroni's /history puts the cluster's timeline at T or below;
//   - no switchover or failover is pending in Patroni's failover key, no
//     handover runs here, and nothing holds this node back: the store held as
//     lost, a lapsed lock (D36), a timeline hold or a rejoin (D45), the data
//     volume (D37).
//
// A request is followed by a back-off (standoffBackoff); a settled holder
// ends the run and the back-off. The watch is in memory only: after a
// restart the wait begins again.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

var (
	// standoffRecheck is how soon a due tick looks again after one that
	// asked Patroni's cluster view, Postgres or the store and found a reason
	// not to ask: each look runs queries in the container.
	standoffRecheck = 30 * time.Second
	// standoffShown is how long status shows the last request after its run
	// ended.
	standoffShown = 24 * time.Hour
)

// standoffBackoff is the least time after the n-th request of a run before
// the next one: 2, 4, 8, 16, then 30 minutes.
func standoffBackoff(n int) time.Duration {
	d := 2 * time.Minute
	for i := 1; i < n && d < 30*time.Minute; i++ {
		d *= 2
	}
	return min(d, 30*time.Minute)
}

// patroniHistoryKey is Patroni's timeline history key (/history).
func patroniHistoryKey(cluster string) string { return "/service/" + cluster + "/history" }

// patroniClusterTimeline is the cluster's timeline as Patroni computes it
// from its history key (Cluster.timeline in patroni/dcs/__init__.py): one
// above the last line's timeline, 1 for an empty list, 0 for no key. An
// error for a value Patroni would not read as a list of lines, or whose last
// line's timeline is not a number.
func patroniClusterTimeline(v []byte, found bool) (int64, error) {
	if !found {
		return 0, nil
	}
	var lines []json.RawMessage
	if err := json.Unmarshal(v, &lines); err != nil {
		return 0, fmt.Errorf("not a list: %.80q", v)
	}
	if len(lines) == 0 {
		return 1, nil
	}
	var last []any
	if err := json.Unmarshal(lines[len(lines)-1], &last); err != nil || len(last) == 0 {
		return 0, fmt.Errorf("its last line is not a list: %.80q", lines[len(lines)-1])
	}
	switch tl := last[0].(type) {
	case float64:
		return int64(tl) + 1, nil
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(tl), 10, 64)
		if err == nil {
			return n + 1, nil
		}
	}
	return 0, fmt.Errorf("its last line's timeline %v is not a number", last[0])
}

// StandoffStatus is this node's watch for the WAL position standoff (D53).
type StandoffStatus struct {
	// Since is when the run of store reads without a settled holder of the
	// leader lock began; zero when none runs.
	Since time.Time `json:"since,omitzero"`
	// Due is when the agent asks Patroni for a failover to this node, if the
	// conditions hold then: Since plus the wait, or later after a request.
	Due time.Time `json:"due,omitzero"`
	// Blocked says why it did not ask when it was due.
	Blocked string `json:"blocked,omitempty"`
	// Asked is the last request.
	Asked *StandoffAsk `json:"asked,omitempty"`
}

// StandoffAsk is a failover to this node that the agent asked Patroni for.
type StandoffAsk struct {
	At time.Time `json:"at"`
	// LeaderlessSeconds is how long no member had held the lock for a term.
	LeaderlessSeconds int64 `json:"leaderless_seconds"`
	// Timeline is the reservation, this node's; Other the other data node
	// and OtherTimeline its timeline in Patroni's view.
	Timeline      int64  `json:"timeline"`
	Other         string `json:"other"`
	OtherTimeline int64  `json:"other_timeline"`
	// Result is Patroni's answer; Refused when it refused the request.
	Result  string `json:"result"`
	Refused bool   `json:"refused,omitempty"`
}

// standoffWatch is the run of store reads without a settled holder of
// Patroni's leader lock, and the requests made in it. In memory only;
// guarded by autoMode.mu.
type standoffWatch struct {
	// since is when the first read of the run began that showed no holder;
	// zero when no run is on.
	since time.Time
	// The holding the last read showed: holder at mod revision rev, first
	// shown by the read begun at first.
	holder string
	rev    int64
	first  time.Time
	// mine: the last read's reservation names this node.
	mine bool
	// asks counts the requests of the run; next is the earliest the next
	// look may run; blocked is why the last due look did not ask.
	asks    int
	next    time.Time
	blocked string
	// asked is the last request, kept after its run.
	asked *StandoffAsk
}

// standoffStep is the watch after the read sv: a read that failed changes
// nothing; one without a holder begins a run, or continues it; one that
// shows the same holding (holder and mod revision) for settle or longer ends
// it, and its back-off.
func standoffStep(w standoffWatch, sv storeView, self string, settle time.Duration) standoffWatch {
	if !sv.ok() {
		return w
	}
	w.mine = false
	if sv.counterFound {
		if r, err := auto.ParseTimelineRecord(sv.counterVal); err == nil && r.Node == self {
			w.mine = true
		}
	}
	if !sv.lockFound {
		w.holder, w.rev, w.first = "", 0, time.Time{}
		if w.since.IsZero() {
			w.since = sv.at
		}
		return w
	}
	if w.first.IsZero() || sv.lockHolder != w.holder || sv.lockRev != w.rev {
		w.holder, w.rev, w.first = sv.lockHolder, sv.lockRev, sv.at
	}
	if sv.at.Sub(w.first) >= settle {
		w.since, w.asks, w.next, w.blocked = time.Time{}, 0, time.Time{}, ""
	}
	return w
}

// standoffTimings are the settled term (ttl) and the wait (ttl + 2 x
// loop_wait): the longer of this node's configuration and Patroni's dynamic
// configuration, which is what Patroni runs.
func (a *Agent) standoffTimings() (settle, wait time.Duration) {
	p := a.cfg.Auto.Patroni
	ttl, loop := p.TTL, p.LoopWait
	a.am.mu.Lock()
	if a.am.pcfg.err == nil && !a.am.pcfg.at.IsZero() {
		ttl = max(ttl, time.Duration(a.am.pcfg.cfg.TTL)*time.Second)
		loop = max(loop, time.Duration(a.am.pcfg.cfg.LoopWait)*time.Second)
	}
	a.am.mu.Unlock()
	// The configuration's floors (config/auto.go), should it lack them.
	ttl, loop = max(ttl, 20*time.Second), max(loop, time.Second)
	return ttl, ttl + 2*loop
}

// standoffFacts is what a request is made on.
type standoffFacts struct {
	timeline int64
	// epoch is Led's epoch: the highest leader-record epoch this node knew
	// when it recorded leading on timeline, raised by its own claims there.
	epoch         uint64
	other         string
	otherTimeline int64
}

// standoffTick runs the watch on one tick, after the poll: it asks Patroni
// for a failover to this node when the run has lasted the wait and every
// condition holds.
func (a *Agent) standoffTick(ctx context.Context, pc PatroniClient, v patroniView, sv storeView) {
	if a.am.witness || pc == nil {
		return
	}
	settle, wait := a.standoffTimings()
	now := a.now()
	am := a.am
	am.mu.Lock()
	w := standoffStep(am.standoff, sv, a.cfg.NodeID, settle)
	am.standoff = w
	am.mu.Unlock()
	if w.since.IsZero() {
		a.warn.clear(wAutoStandoff)
		return
	}
	if !sv.ok() || sv.lockFound || now.Sub(w.since) < wait || now.Before(w.next) {
		return
	}
	f, why, looked := a.standoffCheck(ctx, pc, v, sv)
	if why != "" {
		am.mu.Lock()
		changed := am.standoff.blocked != why
		am.standoff.blocked = why
		if looked {
			am.standoff.next = now.Add(standoffRecheck)
		}
		am.mu.Unlock()
		switch {
		case !changed:
		case looked:
			a.log.Info("no member holds the leader lock, and this node, which reserved the newest timeline, does not ask "+
				"Patroni for a failover to it (D53)", "why", why, "leaderless", now.Sub(w.since).Round(time.Second))
		default:
			a.log.Debug("no failover to this node for the standoff (D53)", "why", why)
		}
		return
	}
	a.standoffAsk(ctx, pc, f, now, now.Sub(w.since))
}

// standoffHeld says what holds this node back from leading, or "".
func (a *Agent) standoffHeld(sv storeView) string {
	if why := a.storeLostWhy(); why != "" {
		return "the coordination store is held as lost (" + why + ")"
	}
	am := a.am
	am.mu.Lock()
	lapse, d, diskHold := am.lapse != nil, am.disk, am.diskHold != nil
	am.mu.Unlock()
	switch {
	case lapse:
		return "this node's leader lock lapsed while it was gone, and the lapse is not resolved (D36)"
	case d.TimelineHold != nil:
		return "this node is held for a timeline collision (D45)"
	case !d.Rejoining.IsZero():
		return "a `synha rejoin` runs on this node"
	case diskHold || a.diskIsFull():
		return "this node's data volume is full, or its Postgres is held stopped for it (D37)"
	case am.handingOver.Load():
		return "a handover runs on this node"
	case sv.failoverPending:
		return "a switchover or failover is pending in Patroni's failover key"
	}
	return ""
}

// standoffCheck says why this node does not ask now, or "" with the facts to
// ask on; looked reports whether it got as far as the queries (Patroni's
// cluster view, Postgres, the container, the store).
func (a *Agent) standoffCheck(ctx context.Context, pc PatroniClient, v patroniView, sv storeView) (f standoffFacts, why string, looked bool) {
	self := a.cfg.NodeID
	rec, err := auto.ParseTimelineRecord(sv.counterVal)
	switch {
	case !sv.counterFound || err != nil:
		return f, "the timeline reservation is missing or unreadable", false
	case rec.Node != self:
		return f, fmt.Sprintf("the timeline reservation %d is not this node's (%s)", rec.Timeline, auto.DescribeReservation(rec)), false
	}
	t := rec.Timeline
	f.timeline = t
	if why := a.standoffHeld(sv); why != "" {
		return f, why, false
	}
	led, _ := a.tlPublished()
	if led == nil || led.Timeline != t {
		return f, fmt.Sprintf("this node has not recorded leading on timeline %d (D45's Led)", t), false
	}
	f.epoch = led.Epoch
	st := v.status
	switch {
	case !v.asked || v.err != nil:
		return f, orDefault(v.why, "Patroni has not answered"), false
	case st.Name != self:
		return f, fmt.Sprintf("Patroni answers as %q", st.Name), false
	case v.holdsLock || st.IsPrimary() || !isReplicaRole(st.Role):
		return f, fmt.Sprintf("Patroni reports this node %s, not a replica without the lock", orDefault(st.Role, "in no role")), false
	case st.State != "running":
		return f, fmt.Sprintf("Patroni reports this node's Postgres %s, not running", orDefault(st.State, "in no state")), false
	case st.Paused:
		return f, "Patroni is paused", false
	case st.WatchdogFailed:
		return f, "Patroni reports this node's watchdog failed", false
	case st.Timeline != t:
		return f, fmt.Sprintf("Patroni reports this node on timeline %d, not on the reserved %d", st.Timeline, t), false
	}
	other, data := "", 0
	for _, m := range a.cfg.Auto.Members {
		if m.Role == config.RoleData {
			data++
			if m.NodeID != self {
				other = m.NodeID
			}
		}
	}
	if data != 2 || other == "" {
		return f, fmt.Sprintf("the cluster has %d data nodes; the agent acts on a standoff of two (D53)", data), false
	}
	f.other = other

	cl, err := a.autoRefreshCluster(ctx, pc, true)
	if err != nil {
		return f, "Patroni's view of the cluster is not available: " + err.Error(), true
	}
	var mine, theirs *patroni.Member
	for i := range cl.Members {
		switch m := &cl.Members[i]; m.Name {
		case self:
			mine = m
		case other:
			theirs = m
		default:
			return f, fmt.Sprintf("Patroni lists a member %s that is not a data node of this cluster", m.Name), true
		}
	}
	switch {
	case cl.Leader != "":
		return f, "Patroni lists " + cl.Leader + " as the leader", true
	case cl.Paused:
		return f, "Patroni is paused", true
	case mine == nil || !isReplicaRole(mine.Role) || mine.Timeline != t:
		return f, fmt.Sprintf("Patroni's view does not list this node as a replica on timeline %d", t), true
	case theirs == nil:
		return f, other + " is not in Patroni's view of the cluster", true
	case !isReplicaRole(theirs.Role) || (theirs.State != "running" && theirs.State != "streaming"):
		return f, fmt.Sprintf("Patroni lists %s as %s, %s, not as a running replica", other, orDefault(theirs.Role, "no role"),
			orDefault(theirs.State, "no state")), true
	case theirs.Timeline <= 0 || theirs.Timeline >= t:
		return f, fmt.Sprintf("Patroni lists %s on timeline %d, not below the reserved %d", other, theirs.Timeline, t), true
	}
	f.otherTimeline = theirs.Timeline

	pst, err := a.postgres().Status(ctx)
	switch {
	case err != nil:
		return f, "this node's Postgres cannot be read: " + err.Error(), true
	case !pst.Running || !pst.InRecovery:
		return f, "this node's Postgres does not run in recovery", true
	case int64(pst.Timeline) > t:
		return f, fmt.Sprintf("this node's last checkpoint is on timeline %d, above the reserved %d", pst.Timeline, t), true
	}
	tk, ok := a.postgres().(timelineKnower)
	if !ok {
		return f, "the timelines this node's Postgres knows cannot be read", true
	}
	known, err := tk.KnownTimeline(ctx)
	switch {
	case err != nil:
		return f, "the timelines this node's Postgres knows cannot be read: " + err.Error(), true
	case known != t:
		return f, fmt.Sprintf("the highest timeline this node's Postgres knows is %d, not the reserved %d", known, t), true
	}
	if h := a.timelineHookState(ctx); h != auto.TimelineHookOn {
		return f, fmt.Sprintf("this node's Patroni container does not run the timeline hook (%s)", orDefault(h, "not found")), true
	}
	return f, a.standoffRead(ctx, sv, f), true
}

// standoffRead reads the store again just before the request: the lock, the
// failover key, the reservation (unchanged since the tick's read), Patroni's
// /history, the leader record and the other node's record. It says why not
// to ask, or "".
func (a *Agent) standoffRead(ctx context.Context, sv storeView, f standoffFacts) string {
	a.am.mu.Lock()
	ec := a.am.etcd
	a.am.mu.Unlock()
	if ec == nil {
		return "the store client is not set up"
	}
	t, other := f.timeline, f.other
	cluster := a.cfg.Auto.Cluster
	lockKey, failoverKey, counterKey := patroniLeaderKey(cluster), patroniFailoverKey(cluster), auto.TimelineKey(cluster)
	historyKey, recKey, otherKey := patroniHistoryKey(cluster), leaderKey(cluster), NodeRecordPrefix(cluster)+other
	rctx, cancel := context.WithTimeout(ctx, a.storeBudget())
	defer cancel()
	kvs, _, err := ec.GetKeysAt(rctx, lockKey, failoverKey, counterKey, historyKey, recKey, otherKey)
	if err != nil {
		return "the store cannot be read: " + err.Error()
	}
	if kv, ok := kvs[lockKey]; ok {
		return strings.TrimSpace(string(kv.Value)) + " holds the leader lock now"
	}
	if kv, ok := kvs[failoverKey]; ok && patroniFailoverPending(kv.Value) {
		return fmt.Sprintf("a switchover or failover is pending in Patroni's failover key (%.80s)", kv.Value)
	}
	counter, ok := kvs[counterKey]
	if !ok || counter.ModRevision != sv.counterRev {
		return "the timeline reservation changed since the tick's read"
	}
	h, found := kvs[historyKey]
	ct, err := patroniClusterTimeline(h.Value, found)
	switch {
	case err != nil:
		return "Patroni's /history cannot be read as Patroni reads it: " + err.Error()
	case ct > t:
		return fmt.Sprintf("Patroni's /history puts the cluster's timeline at %d, above the reserved %d", ct, t)
	}
	// A client write needs Synapse serving under a leader record, and a node
	// that lost the lock serves again only under a new claim: one above f.epoch
	// was made after this node reached t.
	if kv, ok := kvs[recKey]; ok {
		rec, err := parseLeaderRecord(kv.Value)
		switch {
		case err != nil:
			return "the leader record cannot be read: " + err.Error()
		case rec.Node != a.cfg.NodeID && rec.Epoch > f.epoch:
			return fmt.Sprintf("the leader record is %s's at epoch %d, above epoch %d, the highest this node knew when it reached "+
				"timeline %d: %s may have served since", rec.Node, rec.Epoch, f.epoch, t, rec.Node)
		}
	}
	if kv, ok := kvs[otherKey]; ok {
		var r NodeRecord
		if json.Unmarshal(kv.Value, &r) == nil {
			if r.Led != nil && r.Led.Timeline > t {
				return fmt.Sprintf("%s's record says it led on timeline %d, above the reserved %d", other, r.Led.Timeline, t)
			}
			if r.Led != nil && r.Led.Epoch > f.epoch {
				return fmt.Sprintf("%s's record says it led on timeline %d at epoch %d, above epoch %d, the highest this node knew "+
					"when it reached timeline %d: it may have served since", other, r.Led.Timeline, r.Led.Epoch, f.epoch, t)
			}
			if r.PromoteAccepted.Matches(counter.Value, true, counter.ModRevision, a.now()) {
				return fmt.Sprintf("`synha promote --yes` on %s accepted promoting it over this reservation (D49)", other)
			}
		}
	}
	return ""
}

// standoffAsk asks Patroni for the failover to this node and records it.
func (a *Agent) standoffAsk(ctx context.Context, pc PatroniClient, f standoffFacts, now time.Time, leaderless time.Duration) {
	self := a.cfg.NodeID
	a.log.Warn(fmt.Sprintf("no member has held the leader lock for %s: asking Patroni for a failover to this node, whose "+
		"promotion reserved the newest timeline and which runs on it, while %s is a replica on an older timeline (D53). "+
		"Patroni rewinds %s onto this node's next timeline, which discards what it wrote after timeline %d forked off",
		leaderless.Round(time.Second), f.other, f.other, f.timeline),
		"timeline", f.timeline, "other", f.other, "other_timeline", f.otherTimeline)
	fctx, cancel := context.WithTimeout(ctx, a.switchoverTimeout())
	err := pc.Failover(fctx, self)
	cancel()
	ask := &StandoffAsk{At: now.UTC(), LeaderlessSeconds: int64(leaderless / time.Second), Timeline: f.timeline, Other: f.other,
		OtherTimeline: f.otherTimeline}
	var api *patroni.APIError
	switch {
	case err == nil:
		ask.Result = "Patroni confirmed the failover"
	case errors.As(err, &api) && !switchoverRefused(api):
		ask.Result = "Patroni did not confirm the failover in time (" + err.Error() + "); it can still happen"
	default:
		ask.Result, ask.Refused = "the request failed: "+err.Error(), true
	}
	am := a.am
	am.mu.Lock()
	am.standoff.asks++
	n := am.standoff.asks
	am.standoff.next = now.Add(standoffBackoff(n))
	am.standoff.blocked, am.standoff.asked = "", ask
	next := am.standoff.next
	am.mu.Unlock()
	if ask.Refused {
		a.log.Warn("the failover to this node for the standoff failed (D53); the agent asks again later", "error", err,
			"next", next.UTC().Format(time.RFC3339))
	} else {
		a.log.Info("asked Patroni for a failover to this node for the standoff (D53)", "result", ask.Result)
	}
	a.warn.set(wAutoStandoff, standoffWarning(self, ask, next))
}

// standoffWarning is the warning after a request.
func standoffWarning(self string, ask *StandoffAsk, next time.Time) string {
	return fmt.Sprintf("no member had held the leader lock for %ds although %s, whose promotion reserved the newest timeline "+
		"%d, runs on it as a replica, and %s is a replica on timeline %d: the agent asked Patroni for a failover to %s at %s "+
		"(D53): %s. If %s does not lead, the agent asks again after %s; `synha status` on %s says why it does not lead",
		ask.LeaderlessSeconds, self, ask.Timeline, ask.Other, ask.OtherTimeline, self, ask.At.Format(time.RFC3339), ask.Result,
		self, next.UTC().Format(time.RFC3339), self)
}

// standoffStatus is status's view of the watch, nil when there is nothing
// to show: no run for at least the settled term on a node the reservation
// names, and no request within standoffShown.
func (a *Agent) standoffStatus() *StandoffStatus {
	if a.am == nil || a.am.witness {
		return nil
	}
	settle, wait := a.standoffTimings()
	now := a.now()
	a.am.mu.Lock()
	w := a.am.standoff
	a.am.mu.Unlock()
	var s StandoffStatus
	show := false
	if !w.since.IsZero() && w.mine && now.Sub(w.since) >= settle {
		s.Since, s.Blocked, show = w.since, w.blocked, true
		s.Due = w.since.Add(wait)
		if w.next.After(s.Due) {
			s.Due = w.next
		}
	}
	if w.asked != nil && (!w.since.IsZero() || now.Sub(w.asked.At) < standoffShown) {
		ask := *w.asked
		s.Asked, show = &ask, true
	}
	if !show {
		return nil
	}
	return &s
}
