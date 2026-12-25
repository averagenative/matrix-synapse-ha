//go:build e2e

package e2e

// Unique timeline numbers (design D45) in the degraded suite: the
// pre_promote hook of the Patroni image reserves each promotion's number in
// etcd, a number taken elsewhere is skipped with a placeholder history file,
// placeholders on top of a node's history are removed before Postgres
// starts, and the agents raise the reservation to the highest timeline their
// nodes know.
//
//   - TimelineSkip: the reservation says that a promotion of the standby
//     reserved the next number and did not happen; a `patronictl switchover`
//     takes the one above it, with a placeholder, and the old leader, started
//     again below the gap, follows. (A reservation by another node above the
//     standby's timeline refuses the promotion, D49: TimelineStaleReplicaPromotes.)
//   - TimelinePlaceholderStart: a placeholder left on top of the standby's
//     history (what a promotion cancelled after its hook wrote one leaves) is
//     removed by the postgres wrapper when Patroni restarts Postgres, and by
//     the start guard when the container restarts.
//   - TimelineReseed: a failover with the reservation gone (etcd lost its
//     data) and one after an agent raised it again.
//   - TimelineRollingUpgrade (only when named, with the run started on a
//     Patroni image without the hook): the rolling-upgrade runbook's Patroni
//     steps to an image with it, with a promotion of the old-image node in
//     between, which reserves nothing.
//
// TimelineCollision (auto_timeline_lab_e2e_test.go) is the double promotion
// that found D45.

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
)

// synhaLib is where the Patroni image installs the hook's module, the start
// guard and the postgres wrapper.
const synhaLib = "/usr/local/lib/synha"

// What the image's scripts log (deploy/images/postgres-patroni).
const (
	hookOnLine        = "synha-guard: unique timeline numbers on:"
	wrapperRemoveLine = "synha-postgres: removed timeline placeholders on top of the history chain before the start: "
	guardRemoveLine   = "synha-guard: removed timeline placeholders on top of the history chain: "
)

// reservedLine is the start of what the hook logs after it reserved tl for
// node.
func reservedLine(tl int64, node string) string {
	return fmt.Sprintf("synha-timeline: reserved timeline %d for %s (", tl, node)
}

func (c *autoCluster) clusterName() string { return c.a.autoConfig().Auto.Cluster }

// reservation reads the timeline reservation from etcd: the record, whether
// the key exists, and the raw value.
func (c *autoCluster) reservation() (auto.TimelineRecord, bool, string) {
	t := c.t()
	out, err := c.etcdctlWitness("get", auto.TimelineKey(c.clusterName()), "--print-value-only")
	if err != nil {
		t.Fatalf("read the timeline reservation: %v", err)
	}
	raw := strings.TrimSpace(out)
	if raw == "" {
		return auto.TimelineRecord{}, false, ""
	}
	rec, err := auto.ParseTimelineRecord([]byte(raw))
	if err != nil {
		t.Fatalf("the timeline reservation %q: %v", raw, err)
	}
	return rec, true, raw
}

// putReservation writes the reservation as another node's hook would.
func (c *autoCluster) putReservation(rec auto.TimelineRecord) {
	b, _ := json.Marshal(rec)
	if _, err := c.etcdctlWitness("put", auto.TimelineKey(c.clusterName()), string(b)); err != nil {
		c.t().Fatalf("write the timeline reservation: %v", err)
	}
}

// deleteReservation removes the reservation, as a whole-etcd loss does.
func (c *autoCluster) deleteReservation() {
	if _, err := c.etcdctlWitness("del", auto.TimelineKey(c.clusterName())); err != nil {
		c.t().Fatalf("delete the timeline reservation: %v", err)
	}
}

// housekeepingGap waits until neither data node's agent has a periodic
// housekeeping round (which raises a missing or lower reservation) due
// within need. A round runs 5 minutes after the last, whose time the node
// record it publishes gives; a claim of the leader record brings one
// forward, so the caller makes none meanwhile.
func (c *autoCluster) housekeepingGap(scenario string, need time.Duration) {
	const interval = 5 * time.Minute
	t := c.t()
	for range 4 {
		var next time.Time
		for _, n := range c.e.dataNodes() {
			out, err := c.etcdctlWitness("get", agent.NodeRecordPrefix(c.clusterName())+n.id, "--print-value-only")
			if err != nil {
				t.Fatalf("%s: read %s's node record: %v", scenario, n, err)
			}
			var rec agent.NodeRecord
			if err := json.Unmarshal([]byte(strings.TrimSpace(out)), &rec); err != nil || rec.Updated.IsZero() {
				t.Fatalf("%s: %s's node record %q: %v", scenario, n, out, err)
			}
			if due := rec.Updated.Add(interval - 5*time.Second); next.IsZero() || due.Before(next) {
				next = due
			}
		}
		left := time.Until(next)
		if left >= need {
			c.e.logf("%s: the next housekeeping round is due in %v", scenario, left.Round(time.Second))
			return
		}
		// After the round that is due, its record is newer.
		c.e.logf("%s: a housekeeping round is due in %v; waiting for it", scenario, left.Round(time.Second))
		time.Sleep(max(left, 0) + 30*time.Second)
	}
	t.Fatalf("%s: no gap of %v between the agents' housekeeping rounds", scenario, need)
}

// wantReservation requires the reservation to be tl by node's promotion.
func (c *autoCluster) wantReservation(scenario string, tl int64, node *node) {
	rec, found, raw := c.reservation()
	if !found || rec.Timeline != tl || rec.Node != node.id {
		c.t().Fatalf("%s: the timeline reservation is %q, want timeline %d by %s's promotion", scenario, raw, tl, node)
	}
}

// timelinePy runs Python with the image's synha_timeline module in n's
// Postgres container, as the postgres user (no __pycache__ is written), with
// W the data directory's pg_wal; it returns the output's last line.
func timelinePy(n *node, code string) (string, error) {
	script := "import os, sys; sys.dont_write_bytecode = True; sys.path.insert(0, '" + synhaLib + "'); " +
		"import synha_timeline as t; W = '" + diskFullData + "/pg_wal'; " + code
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	r, err := n.cli(ctx, "exec", "-u", "postgres", n.container(svcPostgres), "/opt/patroni/bin/python", "-I", "-c", script)
	if err != nil {
		return "", err
	}
	if r.code != 0 {
		return "", fmt.Errorf("exit %d: %s", r.code, strings.TrimSpace(r.output()))
	}
	lines := strings.Split(strings.TrimSpace(r.stdout), "\n")
	return strings.TrimSpace(lines[len(lines)-1]), nil
}

// historyState is "placeholder" when n's history file for tl is exactly the
// placeholder, "file" for another history file, "none" when there is none.
func historyState(n *node, tl int64) string {
	out, err := timelinePy(n, fmt.Sprintf("p = t.history_path(W, %d); "+
		"print('placeholder' if t.file_is_placeholder(p, %d) else ('file' if os.path.exists(p) else 'none'))", tl, tl))
	if err != nil {
		n.e.t.Fatalf("%s: read the history file of timeline %d: %v", n, tl, err)
	}
	return out
}

// plantPlaceholder writes the placeholder for tl into n's pg_wal the way the
// hook does.
func plantPlaceholder(n *node, tl int64) {
	out, err := timelinePy(n, fmt.Sprintf("print(t.write_placeholder(W, %d))", tl))
	if err != nil || out != "True" {
		n.e.t.Fatalf("%s: write a placeholder for timeline %d: %q %v", n, tl, out, err)
	}
}

// timelineOf is the timeline section of a status report, never nil.
func timelineOf(r agent.StatusReport) agent.TimelineStatus {
	if r.Auto == nil || r.Auto.Timeline == nil {
		return agent.TimelineStatus{}
	}
	return *r.Auto.Timeline
}

// checkLineOf returns the result and the whole line of the row name in
// `synha auto check` output.
func checkLineOf(out, name string) (string, string) {
	for _, l := range strings.Split(out, "\n") {
		if rest, ok := strings.CutPrefix(l, name); ok && strings.HasPrefix(rest, "  ") {
			if f := strings.Fields(rest); len(f) > 0 {
				return f[0], strings.Join(strings.Fields(l), " ")
			}
		}
	}
	return "", ""
}

// hooksAre is a check for wantTimelineStatus: each node's hook state.
func hooksAre(want map[*node]string) func(agent.TimelineStatus) string {
	return func(ts agent.TimelineStatus) string {
		for n, h := range want {
			if ts.Hooks[n.id] != h {
				return fmt.Sprintf("hooks %v, want %s %s", ts.Hooks, n.id, h)
			}
		}
		return ""
	}
}

// wantTimelineStatus asks n's status until its timeline section has level,
// says each of says and passes check (nil: none), and returns that report.
// A node's view of the other node's hook comes from that node's record,
// which its agent publishes every 5 minutes: a check of it needs that long.
func (c *autoCluster) wantTimelineStatus(scenario string, n *node, within time.Duration, level string,
	check func(agent.TimelineStatus) string, says ...string) agent.StatusReport {
	var last agent.StatusReport
	c.e.waitFor(within, fmt.Sprintf("%s: %s's status shows timelines %s", scenario, n, level), func() (bool, string) {
		r, _, err := n.status()
		if err != nil {
			return false, err.Error()
		}
		last = r
		ts := timelineOf(r)
		why := ""
		if ts.Level != level {
			why = fmt.Sprintf("level %q: %s", ts.Level, ts.Message)
		}
		for _, s := range says {
			if why == "" && !strings.Contains(ts.Message, s) {
				why = fmt.Sprintf("message %q lacks %q", ts.Message, s)
			}
		}
		if why == "" && check != nil {
			why = check(ts)
		}
		if why != "" {
			time.Sleep(2 * time.Second)
		}
		return why == "", why
	})
	return last
}

// wantTimelineRow waits until `synha auto check` on n shows the timelines
// row with result res and each of says (it reads every node's record, so
// what a node publishes can take 5 minutes to show).
func (c *autoCluster) wantTimelineRow(scenario string, n *node, within time.Duration, res string, says ...string) string {
	var line string
	c.e.waitFor(within, fmt.Sprintf("%s: `synha auto check` on %s shows timelines %s", scenario, n, res), func() (bool, string) {
		r := n.synha("auto", "check")
		var got string
		got, line = checkLineOf(r.stdout, "timelines")
		if got != res {
			time.Sleep(5 * time.Second)
			return false, fmt.Sprintf("timelines row %q", line)
		}
		for _, s := range says {
			if !strings.Contains(line, s) {
				return false, fmt.Sprintf("timelines row %q lacks %q", line, s)
			}
		}
		return true, ""
	})
	return line
}

// containerLog is n's Postgres container log since since (all of it when
// since is zero), stdout and stderr.
func containerLog(n *node, since time.Time) string {
	if !since.IsZero() {
		return podLog(n, since)
	}
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	r, err := n.cli(ctx, "logs", n.container(svcPostgres))
	if err != nil {
		return fmt.Sprintf("(logs of %s: %v)", n, err)
	}
	return r.output()
}

// requireLog waits up to 2 minutes for a line with text in n's Postgres
// container log since since (zero: since its creation), and returns it.
func requireLog(scenario string, n *node, since time.Time, text string) string {
	var log string
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(3 * time.Second) {
		log = containerLog(n, since)
		for _, l := range strings.Split(log, "\n") {
			if strings.Contains(l, text) {
				return strings.TrimSpace(l)
			}
		}
		if time.Now().After(deadline) {
			break
		}
	}
	n.e.t.Fatalf("%s: %s's Postgres container log since %s has no line with %q:\n%s", scenario, n,
		since.Format(time.RFC3339), text, truncate(log, 4000))
	return ""
}

// tlSwitchover switches over from c.leader to its peer, with patronictl or
// `synha switchover`, and waits for the old leader to stream again.
func (c *autoCluster) tlSwitchover(scenario string, patronictl bool) (old, nw *node) {
	t := c.t()
	old, nw = c.leader, c.leader.peer
	nw.waitAutoStandby(3*time.Minute, c.epoch)
	c.e.mon.note("%s: switchover from %s to %s", scenario, old, nw)
	if patronictl {
		r := old.patronictl("switchover", "--leader", old.id, "--candidate", nw.id, "--force")
		if r.code != 0 || !strings.Contains(r.stdout+r.stderr, "Successfully switched over") {
			t.Fatalf("%s: patronictl switchover failed:\n%s", scenario, r)
		}
	} else {
		r := old.synhaOK("switchover")
		if !strings.Contains(r.stdout, "Switched over: "+nw.id+" is leader") {
			t.Fatalf("%s: unexpected switchover output:\n%s", scenario, r)
		}
	}
	c.epoch++
	c.leader = nw
	nw.waitAutoLeader(3*time.Minute, c.epoch)
	old.waitAutoStandby(5*time.Minute, c.epoch)
	return old, nw
}

// tlFailover stops the leader's Postgres container (Patroni releases the
// lock), waits for the peer to serve, and starts the container again.
func (c *autoCluster) tlFailover(scenario string) (old, nw *node) {
	old, nw = c.leader, c.leader.peer
	nw.waitAutoStandby(3*time.Minute, c.epoch)
	c.e.mon.note("%s: stop %s's Postgres container", scenario, old)
	old.composeMust("stop", svcPostgres)
	st := nw.waitAutoLeader(3*time.Minute, 0)
	c.leader, c.epoch = nw, st.Node.Epoch
	c.e.mon.note("%s: start %s's Postgres container", scenario, old)
	old.composeMust("start", svcPostgres)
	old.waitAutoStandby(5*time.Minute, c.epoch)
	return old, nw
}

// wantTimeline requires n, a primary, to write on timeline tl.
func wantTimeline(scenario string, n *node, tl int64) {
	got, lsn := primaryTimeline(n)
	if got != tl {
		n.e.t.Fatalf("%s: %s writes on timeline %d (%s), want %d", scenario, n, got, lsn, tl)
	}
}

// standbyTimeline waits until n's own Patroni cluster view lists n as a
// streaming replica on timeline tl. (Patroni's /patroni state of a replica
// is "running"; the cluster view's member state says "streaming".)
func standbyTimeline(scenario string, n *node, tl int64, within time.Duration) {
	self := func(r agent.StatusReport) (agent.PatroniMemberStatus, bool) {
		if r.Auto == nil || r.Auto.Patroni == nil {
			return agent.PatroniMemberStatus{}, false
		}
		for _, m := range r.Auto.Patroni.Members {
			if m.Name == n.id {
				return m, true
			}
		}
		return agent.PatroniMemberStatus{}, false
	}
	_, ok := labWaitStatus(n, within, func(r agent.StatusReport) bool {
		m, found := self(r)
		return found && isReplica(m.Role) && m.State == "streaming" && m.Timeline == tl
	})
	if !ok {
		r, _, _ := n.status()
		m, found := self(r)
		n.e.t.Fatalf("%s: %s in its Patroni cluster view (listed %v): role %q, state %q, timeline %d; want a streaming replica on %d",
			scenario, n, found, m.Role, m.State, m.Timeline, tl)
	}
}

// --- TimelineSkip -------------------------------------------------------------

// timelineSkip makes the reservation say that the standby took the next
// number (as its promotion cancelled after its hook's write leaves), then
// switches over with patronictl. The new leader must take the number above,
// with a placeholder for the skipped one; the old leader, started again on
// the timeline below the gap, must fetch the placeholder and follow. The
// reservation names the standby: one by the old leader, above the standby's
// timeline, would make the standby's hook refuse the promotion (D49).
func (c *autoCluster) timelineSkip() {
	const scenario = "TimelineSkip"
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(3*time.Minute, c.epoch)
	for _, n := range []*node{old, nw} {
		requireLog(scenario, n, time.Time{}, hookOnLine)
	}
	tl, _ := primaryTimeline(old)
	if tl < 1 {
		c.t().Fatalf("%s: the leader's timeline is not readable", scenario)
	}
	before, _, raw := c.reservation()
	if before.Timeline > tl {
		c.t().Fatalf("%s: the reservation %q is above the leader's timeline %d before the scenario", scenario, raw, tl)
	}
	taken := tl + 1
	c.putReservation(auto.TimelineRecord{Timeline: taken, Node: nw.id, Nonce: "e2e", At: time.Now().Unix()})
	c.wantTimelineStatus(scenario, old, time.Minute, auto.TimelineNote, nil, fmt.Sprintf("numbers up to %d are taken", taken))
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the switchover")

	t0 := time.Now()
	c.tlSwitchover(scenario, true)
	want := taken + 1
	wantTimeline(scenario, nw, want)
	c.wantReservation(scenario, want, nw)
	hook := requireLog(scenario, nw, t0, reservedLine(want, nw.id))
	if !strings.Contains(hook, fmt.Sprintf("(reserved before: %d, this node's next number: %d); placeholders for %d", taken, taken, taken)) {
		c.t().Fatalf("%s: %s's hook says %q", scenario, nw, hook)
	}
	if s := historyState(nw, taken); s != "placeholder" {
		c.t().Fatalf("%s: %s's history file for timeline %d: %s, want the placeholder", scenario, nw, taken, s)
	}
	standbyTimeline(scenario, old, want, 3*time.Minute)
	if s := historyState(old, taken); s != "placeholder" {
		c.t().Fatalf("%s: %s, started below the gap, has %s for timeline %d, want the placeholder fetched from %s", scenario, old, s, taken, nw)
	}
	fetched := digestLines(podLog(old, t0), []string{"fetching timeline history file for timeline", "running pg_rewind", "new target timeline"})
	c.reportf("%s: %s took timeline %d over the reserved %d: %s; %s follows on %d with the placeholder; its log: %s",
		scenario, nw, want, taken, hook, old, want, strings.Join(fetched, " | "))
	st := c.wantTimelineStatus(scenario, nw, time.Minute, auto.TimelineOK,
		hooksAre(map[*node]string{old: auto.TimelineHookOn, nw: auto.TimelineHookOn}),
		fmt.Sprintf("reserved up to %d by %s's promotion", want, nw.id))
	if ts := timelineOf(st); ts.Reserved != want || ts.ReservedBy != nw.id || ts.LeaderTimeline != want {
		c.t().Fatalf("%s: %s's status timeline section %+v", scenario, nw, ts)
	}
	c.reportf("%s: `auto check` on %s: %s", scenario, nw, c.wantTimelineRow(scenario, nw, time.Minute, "ok", fmt.Sprintf("reserved up to %d", want)))
	c.assertFullHealth(scenario)
}

// --- TimelinePlaceholderStart -------------------------------------------------

// timelinePlaceholderStart leaves the standby what a promotion cancelled
// after its hook wrote a placeholder leaves: a placeholder for the number
// above the leader's on top of its history. A running standby ignores it;
// a start with it would wait for WAL on that timeline forever. Patroni's
// restart of Postgres (the wrapper) and a restart of the container (the
// guard) must each remove it, and the standby must stream again.
func (c *autoCluster) timelinePlaceholderStart() {
	const scenario = "TimelinePlaceholderStart"
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(3*time.Minute, c.epoch)
	tl, _ := primaryTimeline(ld)
	top := tl + 1
	if s := historyState(sb, top); s != "none" {
		t.Fatalf("%s: %s already has %s for timeline %d", scenario, sb, s, top)
	}

	// 1. Patroni restarts Postgres in the running container.
	plantPlaceholder(sb, top)
	t1 := time.Now()
	r := sb.patronictl("restart", c.clusterName(), sb.id, "--force")
	if r.code != 0 {
		t.Fatalf("%s: patronictl restart:\n%s", scenario, r)
	}
	line := requireLog(scenario, sb, t1, wrapperRemoveLine+strconv.FormatInt(top, 10))
	sb.waitAutoStandby(3*time.Minute, c.epoch)
	if s := historyState(sb, top); s != "none" {
		t.Fatalf("%s: after Patroni's restart %s still has %s for timeline %d", scenario, sb, s, top)
	}
	if d := c.e.mon.diesSince(sb.container(svcPostgres), t1); len(d) > 0 {
		t.Fatalf("%s: %s's Postgres container died during Patroni's restart of Postgres", scenario, sb)
	}
	c.reportf("%s: Patroni's restart of %s's Postgres (%v to a streaming standby): %s", scenario, sb,
		time.Since(t1).Round(time.Second), line)

	// 2. The container restarts.
	plantPlaceholder(sb, top)
	t2 := time.Now()
	sb.composeMust("restart", svcPostgres)
	line = requireLog(scenario, sb, t2, guardRemoveLine+strconv.FormatInt(top, 10))
	sb.waitAutoStandby(3*time.Minute, c.epoch)
	if s := historyState(sb, top); s != "none" {
		t.Fatalf("%s: after the container's restart %s still has %s for timeline %d", scenario, sb, s, top)
	}
	if strings.Contains(podLog(sb, t2), wrapperRemoveLine) {
		t.Fatalf("%s: the wrapper removed a placeholder after the guard had: the guard's cleanup did not take", scenario)
	}
	c.reportf("%s: the restart of %s's Postgres container (%v to a streaming standby): %s", scenario, sb,
		time.Since(t2).Round(time.Second), line)
	c.assertFullHealth(scenario)
}

// --- TimelineReseed -----------------------------------------------------------

// timelineReseed fails over twice. First with the reservation deleted, as
// after a whole-etcd loss before any agent raised it again: the hook takes
// the promoting node's own next number and creates the key. Then after an
// agent raised it again: its housekeeping puts back the highest timeline its
// node knows, and the next promotion reserves above it. The deletes wait for
// a gap in the agents' housekeeping, so that no round raises the reservation
// before the step looks; the raise comes from a restart of the standby's
// agent, whose first round runs 15 s after its start.
func (c *autoCluster) timelineReseed() {
	const scenario = "TimelineReseed"
	t := c.t()
	ld := c.leader
	tl, _ := primaryTimeline(ld)

	// 1. No reservation.
	c.housekeepingGap(scenario, 2*time.Minute)
	c.deleteReservation()
	if _, found, raw := c.reservation(); found {
		t.Fatalf("%s: the reservation is still there after the delete: %q", scenario, raw)
	}
	t1 := time.Now()
	old, nw := c.tlFailover(scenario)
	wantTimeline(scenario, nw, tl+1)
	c.wantReservation(scenario, tl+1, nw)
	hook := requireLog(scenario, nw, t1, reservedLine(tl+1, nw.id))
	if !strings.Contains(hook, fmt.Sprintf("(reserved before: 0, this node's next number: %d)", tl+1)) {
		t.Fatalf("%s: %s's hook says %q", scenario, nw, hook)
	}
	c.reportf("%s: failover from %s to %s without a reservation: %s", scenario, old, nw, hook)

	// 2. An agent raises it again.
	c.housekeepingGap(scenario, 90*time.Second)
	c.deleteReservation()
	c.wantTimelineStatus(scenario, nw, time.Minute, auto.TimelineNote, nil, "no timeline is reserved yet")
	t2 := time.Now()
	c.e.mon.note("%s: restart %s's agent", scenario, old)
	old.composeMust("restart", svcAgent)
	old.waitAgent()
	var rec auto.TimelineRecord
	c.e.waitFor(2*time.Minute, scenario+": an agent raises the reservation", func() (bool, string) {
		r, found, raw := c.reservation()
		if !found {
			time.Sleep(2 * time.Second)
		}
		rec = r
		return found, raw
	})
	if rec.Timeline != tl+1 || rec.Node != "" || (rec.SeededBy != old.id && rec.SeededBy != nw.id) {
		t.Fatalf("%s: the raised reservation %+v, want timeline %d raised by a data node's agent", scenario, rec, tl+1)
	}
	c.reportf("%s: %s's agent raised the reservation to %d, %v after the restart of %s's agent", scenario, rec.SeededBy,
		rec.Timeline, time.Since(t2).Round(time.Second), old)
	old.waitAutoStandby(3*time.Minute, c.epoch)
	c.wantTimelineStatus(scenario, nw, time.Minute, auto.TimelineOK, nil, fmt.Sprintf("raised by %s's agent", rec.SeededBy))

	t3 := time.Now()
	old, nw = c.tlFailover(scenario)
	wantTimeline(scenario, nw, tl+2)
	c.wantReservation(scenario, tl+2, nw)
	hook = requireLog(scenario, nw, t3, reservedLine(tl+2, nw.id))
	if !strings.Contains(hook, fmt.Sprintf("(reserved before: %d, this node's next number: %d)", tl+1, tl+2)) {
		t.Fatalf("%s: %s's hook says %q", scenario, nw, hook)
	}
	c.reportf("%s: failover from %s to %s after the raise: %s", scenario, old, nw, hook)
	c.assertFullHealth(scenario)
}

// --- TimelineRollingUpgrade ---------------------------------------------------

// patroniImageOf is the image n's Postgres container was created from.
func (n *node) patroniImageOf() string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", "{{.Config.Image}}", n.container(svcPostgres))
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: inspect postgres: %v\n%s", n, err, r)
	}
	return strings.TrimSpace(r.stdout)
}

// upgradePatroni recreates n's Patroni container from image, as the
// runbook's "Steps: Postgres minor version and Patroni" do, n being the
// standby.
func (c *autoCluster) upgradePatroni(scenario string, n *node, image string) {
	n.waitAutoStandby(3*time.Minute, c.epoch)
	t0 := time.Now()
	c.e.mon.note("%s: recreate %s's Patroni container from %s", scenario, n, image)
	n.setEnv("SYNHA_PATRONI_IMAGE", image)
	n.recreateLinked(svcPostgres)
	n.waitAutoStandby(5*time.Minute, c.epoch)
	if got := n.patroniImageOf(); got != image {
		c.t().Fatalf("%s: %s's Patroni container runs %s after the recreate, want %s", scenario, n, got, image)
	}
	line := requireLog(scenario, n, t0, hookOnLine)
	c.reportf("%s: %s's Patroni container recreated from %s in %v: %s", scenario, n, image, time.Since(t0).Round(time.Second), line)
}

// timelineRollingUpgrade starts from a cluster whose data nodes run a
// Patroni image without the hook (SYNHA_E2E_PATRONI_IMAGE) and the agents of
// this build (the runbook upgrades the agents first), and upgrades the
// Patroni containers to SYNHA_E2E_PATRONI_UPGRADE_TO by the runbook: the
// standby, a switchover, the other. In between, the node still on the old
// image is promoted (a switchover back to it): it reserves nothing, an agent
// raises the reservation to its timeline, and status and `auto check` warn
// about the node without the hook until it is upgraded. At the end both
// reserve.
func (c *autoCluster) timelineRollingUpgrade() {
	const scenario = "TimelineRollingUpgrade"
	t := c.t()
	to := os.Getenv("SYNHA_E2E_PATRONI_UPGRADE_TO")
	if to == "" {
		t.Fatalf("%s: set SYNHA_E2E_PATRONI_UPGRADE_TO to the Patroni image with the hook", scenario)
	}
	ld, sb := c.leader, c.leader.peer
	from := ld.patroniImageOf()
	if sb.patroniImageOf() != from || from == to {
		t.Fatalf("%s: the data nodes run %s and %s; both must run the image to upgrade from, not %s", scenario,
			from, sb.patroniImageOf(), to)
	}
	sb.waitAutoStandby(3*time.Minute, c.epoch)
	tl, _ := primaryTimeline(ld)
	st := c.wantTimelineStatus(scenario, ld, 2*time.Minute, auto.TimelineWarn,
		hooksAre(map[*node]string{ld: auto.TimelineHookMissing, sb: auto.TimelineHookMissing}),
		"run a Patroni image without the timeline hook", fmt.Sprintf("reserved up to %d", tl))
	c.reportf("%s: before the upgrade (%s on both): %s", scenario, from, timelineOf(st).Message)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the upgrade")

	// 1. The standby first.
	c.upgradePatroni(scenario, sb, to)
	// On the upgraded node its own hook is read from its container at once.
	st = c.wantTimelineStatus(scenario, sb, time.Minute, auto.TimelineWarn,
		hooksAre(map[*node]string{ld: auto.TimelineHookMissing, sb: auto.TimelineHookOn}),
		ld.id+" runs a Patroni image without the timeline hook")
	c.reportf("%s: mixed (%s upgraded): %s", scenario, sb, timelineOf(st).Message)

	// 2. Switch over to it: its hook reserves.
	t2 := time.Now()
	c.tlSwitchover(scenario, false)
	wantTimeline(scenario, sb, tl+1)
	c.wantReservation(scenario, tl+1, sb)
	requireLog(scenario, sb, t2, reservedLine(tl+1, sb.id))

	// 3. The old-image node promotes and reserves nothing. Its agent's claim
	// brings a housekeeping round forward, which raises the reservation to
	// the leader's timeline within seconds, so the warning that the leader
	// runs above the reservation shows only briefly (the unit tests cover
	// its text).
	t3 := time.Now()
	c.tlSwitchover(scenario, false)
	wantTimeline(scenario, ld, tl+2)
	if l := containerLog(ld, t3); strings.Contains(l, "synha-timeline:") {
		t.Fatalf("%s: %s, on the old image, logged the hook:\n%s", scenario, ld, truncate(l, 4000))
	}
	var rec auto.TimelineRecord
	c.e.waitFor(2*time.Minute, scenario+": an agent raises the reservation to the leader's timeline", func() (bool, string) {
		r, _, raw := c.reservation()
		if r.Timeline != tl+2 {
			time.Sleep(2 * time.Second)
		}
		rec = r
		return r.Timeline == tl+2, raw
	})
	if rec.Node != "" || (rec.SeededBy != ld.id && rec.SeededBy != sb.id) {
		t.Fatalf("%s: the reservation %+v after %s's unreserved promotion to %d, want it raised by an agent", scenario, rec, ld, tl+2)
	}
	c.reportf("%s: %s, on the old image, promoted to %d without a reservation; %s's agent raised it %v after the switchover began",
		scenario, ld, tl+2, rec.SeededBy, time.Since(t3).Round(time.Second))
	st = c.wantTimelineStatus(scenario, sb, time.Minute, auto.TimelineWarn,
		hooksAre(map[*node]string{ld: auto.TimelineHookMissing, sb: auto.TimelineHookOn}),
		ld.id+" runs a Patroni image without the timeline hook", fmt.Sprintf("the leader %s runs on it", ld.id))
	c.reportf("%s: status on %s: %s", scenario, sb, timelineOf(st).Message)
	c.reportf("%s: `auto check` on %s: %s", scenario, ld,
		c.wantTimelineRow(scenario, ld, time.Minute, "warn", ld.id+" runs a Patroni image without the timeline hook"))

	// 4. The other node: a switchover first, then its container.
	c.tlSwitchover(scenario, false)
	wantTimeline(scenario, sb, tl+3)
	c.wantReservation(scenario, tl+3, sb)
	c.upgradePatroni(scenario, ld, to)
	// ld's own status reads its container at once; sb's record went up
	// with sb's housekeeping since its upgrade.
	st = c.wantTimelineStatus(scenario, ld, 6*time.Minute, auto.TimelineOK,
		hooksAre(map[*node]string{ld: auto.TimelineHookOn, sb: auto.TimelineHookOn}),
		fmt.Sprintf("reserved up to %d by %s's promotion", tl+3, sb.id))
	c.reportf("%s: after the upgrade: %s", scenario, timelineOf(st).Message)

	// 5. The upgraded node reserves too.
	t6 := time.Now()
	c.tlSwitchover(scenario, false)
	wantTimeline(scenario, ld, tl+4)
	c.wantReservation(scenario, tl+4, ld)
	c.reportf("%s: after the upgrade %s reserved %d: %s", scenario, ld, tl+4, requireLog(scenario, ld, t6, reservedLine(tl+4, ld.id)))
	// `auto check` reads ld's own record too, published up to 5 minutes
	// after its upgrade.
	t7 := time.Now()
	row := c.wantTimelineRow(scenario, ld, 6*time.Minute, "ok", fmt.Sprintf("reserved up to %d", tl+4))
	c.reportf("%s: `auto check` on %s (%v): %s", scenario, ld, time.Since(t7).Round(time.Second), row)
	c.assertFullHealth(scenario)
}
