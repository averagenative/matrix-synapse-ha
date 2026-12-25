//go:build e2e

package e2e

// TimelineCollision, a scenario of the degraded suite
// (auto_degraded_e2e_test.go). It runs only when SYNHA_E2E_SCENARIOS names
// it, after every other selected scenario, and the run then has a lock ttl of
// 60s (timelineLabTTL). It makes two promotions from the same LSN, the state
// that SlowLink reached by chance, and requires what design D45 promises:
// the second promotion takes the number above the first one's, and Patroni
// rewinds the old leader when it rejoins.
//
//  1. The leader L streams to the standby S. A filter on S's Postgres
//     container drops every TCP segment with the SYN flag between it and L's
//     Postgres container: S's walreceiver keeps its connection, but no new
//     connection forms in either direction.
//  2. S's and the witness's etcd containers are paused: no quorum. L's Patroni
//     demotes ("DCS is not accessible"); its fast shutdown sends S the WAL up
//     to the shutdown checkpoint P, and S cannot connect again.
//  3. The etcd containers are unpaused. L's lock outlived the loss (ttl 60s:
//     with 30s it would be close), so L's Patroni promotes it again: its hook
//     reserves timeline N, and L promotes to N from P. L's agent serves
//     again, and the scenario writes rows on L.
//  4. L's Postgres container is stopped, so Patroni releases the lock. S, on
//     the timeline below N, does not take it (D49): Patroni's /history shows
//     N, and check_timeline keeps S out of the race, as L's writes on N would
//     be lost. `synha promote --yes` on S accepts that: its hook finds N
//     reserved by L and the acceptance in S's record, writes a placeholder
//     history file for N and reserves N+1, so S promotes to N+1 from P. S's
//     agent claims and serves, and the scenario writes rows on S.
//  5. The filter goes and L's Postgres container starts. S's history has no
//     line for N, so Patroni runs pg_rewind, and L streams from S on N+1. The
//     scenario reports Patroni's and Postgres's log lines, pg_controldata, the
//     history files and the replication views of both nodes, Patroni's
//     /history, `synha status`, and a row-level compare of the lab table and
//     of Synapse's events.
//
// The safety property: a node whose database has writes the leader never
// had does not run as the leader's replica without pg_rewind or a rebuild.
// The scenario requires the two reservations, the placeholder for N on S
// (and on L after the rewind, which copies S's history files), the rewind,
// L with the leader's rows, and full health, without `synha rejoin`. Before
// D45 (no hook) both promotions took N and L ran as S's replica without
// pg_rewind on diverged data.
//
// The agent's database watchdog does not act here: with ttl 60s no lock
// deadline comes during the loss of quorum. SlowLink's variant, where the
// watchdog killed the second promotion and Patroni promoted once more, is not
// this lab.

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
)

// timelineLabTTL is the lock's ttl in a run with TimelineCollision.
const timelineLabTTL = 60 * time.Second

// labTable is TimelineCollision's table, in the postgres database. Each write
// adds labRows rows with one tag.
const (
	labTable = "synha_lab_tlc"
	labRows  = 100
)

// synOnly are u32 selectors for TCP segments with the SYN flag (offset 33: a
// 20-byte IP header, then the TCP flags at byte 13). These are the first two
// segments of every handshake, so a connection that exists goes on and no new
// one forms.
var synOnly = []string{"match", "ip", "protocol", "6", "0xff", "match", "u8", "0x02", "0x02", "at", "33"}

// labLogPatterns are the lines of the old leader's Postgres container log
// (Patroni's and Postgres's) that the lab reports after it starts again.
var labLogPatterns = []string{
	"Local timeline", "primary_timeline", "rewind", "starting as a secondary", "starting as readonly",
	"invalid record", "prev-link", "contrecord", "unexpected pageaddr", "checksum", "started streaming WAL",
	"requested starting point", "new timeline", "consistent recovery state", "redo starts", "terminating walreceiver",
	"no action", "FATAL", "PANIC",
}

// controlKeys are the pg_controldata fields the lab reports.
var controlKeys = []string{
	"Database cluster state", "Latest checkpoint location", "Latest checkpoint's REDO location",
	"Latest checkpoint's TimeLineID", "Latest checkpoint's PrevTimeLineID", "Minimum recovery ending location",
	"Min recovery ending loc's timeline", "Time of latest checkpoint",
}

const (
	labRecvSQL  = "SELECT pg_is_in_recovery(), pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn(), pg_last_xact_replay_timestamp()"
	labWalRcv   = "SELECT status, receive_start_lsn, receive_start_tli, flushed_lsn, received_tli, last_msg_receipt_time, latest_end_lsn FROM pg_stat_wal_receiver"
	labProcsSQL = "SELECT backend_type, wait_event_type, wait_event, backend_start FROM pg_stat_activity WHERE backend_type IN ('walreceiver', 'startup')"
	labReplSQL  = "SELECT application_name, state, sent_lsn, write_lsn, flush_lsn, replay_lsn FROM pg_stat_replication"
	labEvents   = "SELECT count(*), max(stream_ordering) FROM events"
)

func (c *autoCluster) timelineCollision() {
	const name = "TimelineCollision"
	t := c.t()
	ld, sb, w := c.leader, c.leader.peer, c.w
	if c.ttl < timelineLabTTL {
		t.Fatalf("%s: the lock's ttl is %v; the lab needs %v, which the suite sets when SYNHA_E2E_SCENARIOS names it", name, c.ttl, timelineLabTTL)
	}
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the lab")
	cluster := ld.autoConfig().Auto.Cluster
	ld.psqlMust(time.Minute, "postgres", fmt.Sprintf("DROP TABLE IF EXISTS %[1]s; CREATE TABLE %[1]s (tag text, n int, PRIMARY KEY (tag, n))", labTable))
	labWrite(ld, "common")

	// 1. No new connection between S's Postgres container and L's.
	target := ld.linkIPs[svcPostgres]
	ready := func() int {
		r, err := sb.cliExec(30*time.Second, svcPostgres, "pg_isready", "-h", target, "-p", "5432", "-t", "3")
		if err != nil {
			return -1
		}
		return r.code
	}
	if code := ready(); code != 0 {
		t.Fatalf("%s: pg_isready from %s's Postgres container to %s's (%s) exits %d before the block, want 0", name, sb, ld, target, code)
	}
	blk := &shaped{n: sb, svc: svcPostgres, others: []string{target}, match: synOnly}
	pid, err := sb.livePID(svcPostgres)
	if err == nil {
		err = blk.install(pid, []string{"loss", "100%"})
	}
	blocked := true
	unblock := func() {
		if blocked {
			c.unshapeLink([]*shaped{blk})
			blocked = false
		}
	}
	defer unblock()
	if err != nil {
		t.Fatalf("%s: blocking new connections from %s's Postgres container to %s's: %v", name, sb, ld, err)
	}
	if code := ready(); code != 2 {
		t.Fatalf("%s: pg_isready from %s's Postgres container to %s's exits %d with the block, want 2 (no response)", name, sb, ld, code)
	}
	labWrite(ld, "common-after-block")
	c.e.waitFor(time.Minute, sb.id+" still streams on its connection", func() (bool, string) {
		got, err := labState(sb)
		if err != nil {
			return false, err.Error()
		}
		return got["common-after-block"].count == labRows, describeLab(got)
	})
	c.reportf("%s: TCP segments with SYN between %s's Postgres container and %s's (%s) are dropped (pg_isready: no response); "+
		"%s's walreceiver still streams on its connection", name, sb, ld, target, sb)

	// 2. No quorum until L's Patroni has demoted.
	tlBefore, lsnBefore := primaryTimeline(ld)
	etcds := []*node{sb, w}
	c.e.mon.note("%s: pause the etcd containers of %s and %s", name, sb, w)
	t0 := time.Now()
	for _, n := range etcds {
		n.cliMust(context.Background(), "pause", n.container(svcEtcd))
	}
	paused := true
	defer func() {
		if paused {
			for _, n := range etcds {
				ctx, cancel := ctxFor(time.Minute)
				_, _ = n.cli(ctx, "unpause", n.container(svcEtcd))
				cancel()
			}
		}
	}()
	down := postgresLogLine(ld, t0, "database system is shut down", 90*time.Second)
	seen := time.Now()
	if strings.HasPrefix(down, "(no line") {
		t.Fatalf("%s: %s's Postgres did not shut down within 90 s of the loss of quorum: %s", name, ld, down)
	}
	dcs := postgresLogLine(ld, t0, "DCS is not accessible", 5*time.Second)
	c.e.mon.note("%s: unpause the etcd containers of %s and %s", name, sb, w)
	for _, n := range etcds {
		n.cliMust(context.Background(), "unpause", n.container(svcEtcd))
	}
	paused = false
	back := time.Now()
	c.reportf("%s: quorum lost at %s with %s on timeline %d at %s; %s's Patroni: %s; its Postgres: %s (seen %v after the loss); "+
		"quorum back %v after the loss", name, c.e.mon.rel(t0), ld, tlBefore, lsnBefore, ld, dcs, down,
		seen.Sub(t0).Round(time.Second), back.Sub(t0).Round(time.Second))

	// 3. L's Patroni promotes it again on the lock it kept.
	var promoted time.Time
	c.e.waitFor(2*time.Minute, ld.id+" is writable again", func() (bool, string) {
		began, _ := c.e.mon.writableSince(ld, t0)
		if len(began) == 0 {
			other, _ := c.e.mon.writableSince(sb, t0)
			return false, fmt.Sprintf("not writable since the loss of quorum (%s became writable %d times)", sb, len(other))
		}
		promoted = began[len(began)-1]
		return true, ""
	})
	tlL, _ := primaryTimeline(ld)
	again := postgresLogLine(ld, back, "promoted self to leader", 10*time.Second)
	kills := c.e.mon.diesSince(ld.container(svcPostgres), t0)
	c.reportf("%s: %s writable again at %s, %v after quorum came back, on timeline %d: %s; its Postgres container died %d times "+
		"since the loss of quorum (0 expected: a kill by the agent's watchdog makes another variant)", name, ld,
		c.e.mon.rel(promoted), promoted.Sub(back).Round(time.Second), tlL, again, len(kills))
	if tlL <= tlBefore {
		t.Fatalf("%s: %s is on timeline %d, not above %d: Patroni did not promote it again", name, ld, tlL, tlBefore)
	}
	c.wantReservation(name, tlL, ld)
	c.reportf("%s: %s's hook: %s", name, ld, requireLog(name, ld, back, reservedLine(tlL, ld.id)))
	st, served := labWaitStatus(ld, 2*time.Minute, func(r agent.StatusReport) bool {
		return r.Node.Role == "leader" && r.Node.Synapse.Running && r.Node.Synapse.Healthy
	})
	if served {
		c.wl.waitAcked(time.Minute, promoted, 5, fmt.Sprintf("the workload writes through %s on timeline %d", ld, tlL))
	}
	labWrite(ld, "old-leader")
	_, lsnL := primaryTimeline(ld)
	sbRows, err := labState(sb)
	if err != nil {
		t.Fatalf("%s: the lab table on %s: %v", name, sb, err)
	}
	if sbRows["old-leader"].count != 0 {
		t.Fatalf("%s: %s has the rows %s wrote on timeline %d: it streams through the block (%s)", name, sb, ld, tlL, describeLab(sbRows))
	}
	c.reportf("%s: %s serves on timeline %d: %v (epoch %d, Synapse running %v); it wrote %d rows there and is at %s. "+
		"%s meanwhile: wal receiver [%s], processes [%s], received and replayed [%s]", name, ld, tlL, served, st.Node.Epoch,
		st.Node.Synapse.Running, labRows, lsnL, sb, labSQL(sb, "postgres", labWalRcv), labSQL(sb, "postgres", labProcsSQL),
		labSQL(sb, "postgres", "SELECT pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()"))
	hist := c.waitHistory(cluster, tlL-1, 30*time.Second)
	c.reportf("%s: Patroni's /history while %s leads: %s", name, ld, hist)
	c.reportf("%s: pg_controldata on %s before its stop: %s", name, ld, controlData(ld))

	// 4. L's Postgres stops; S stays a replica (D49) until `synha promote
	// --yes` on it.
	c.e.mon.note("%s: stop %s's Postgres container", name, ld)
	stopAt := time.Now()
	ld.composeMust("stop", svcPostgres)
	stopTook := time.Since(stopAt)
	withheld := c.wantNoPromotion(name, sb, stopAt, 2*c.ttl, withheldNewer(tlL, ld.id, sb))
	refusal := postgresLogLine(sb, stopAt, checkTimelineLine(tlBefore, tlL), 10*time.Second)
	if strings.HasPrefix(refusal, "(no line") {
		t.Fatalf("%s: %s's Patroni does not log %q since %s's stop: %s", name, sb, checkTimelineLine(tlBefore, tlL), ld, refusal)
	}
	c.reportf("%s: %s's Postgres stopped; %s not writable for %v: %s; its status: %s", name, ld, sb, 2*c.ttl, refusal,
		truncate(withheld, 500))
	promoteAt := time.Now()
	pr := sb.promoteYes(name)
	c.reportf("%s: `synha promote --yes` on %s: %s", name, sb, truncate(strings.TrimSpace(pr.stdout), 300))
	var tookOver time.Time
	c.e.waitFor(4*time.Minute, sb.id+" is writable", func() (bool, string) {
		began, _ := c.e.mon.writableSince(sb, promoteAt)
		if len(began) == 0 {
			return false, "not writable since `synha promote --yes`"
		}
		tookOver = began[0]
		return true, ""
	})
	tlS, _ := primaryTimeline(sb)
	race := postgresLogLine(sb, promoteAt, "promoted self to leader", 10*time.Second)
	stS := sb.waitAutoLeader(3*time.Minute, 0)
	c.leader, c.epoch = sb, stS.Node.Epoch
	labWrite(sb, "new-leader")
	_, lsnS := primaryTimeline(sb)
	c.reportf("%s: %s's Postgres container stopped in %v; %s writable %v after `synha promote --yes`, on timeline %d (%s's is %d): "+
		"%s; it serves at epoch %d, wrote %d rows and is at %s", name, ld, stopTook.Round(time.Second), sb,
		tookOver.Sub(promoteAt).Round(time.Second), tlS, ld, tlL, race, c.epoch, labRows, lsnS)
	if tlS != tlL+1 {
		t.Fatalf("%s: %s promoted to timeline %d after %s's promotion to %d; want %d, the number above the reserved one", name,
			sb, tlS, ld, tlL, tlL+1)
	}
	c.wantReservation(name, tlS, sb)
	acceptedS := requireLog(name, sb, promoteAt, hookAcceptedLine(tlL, ld.id))
	hookS := requireLog(name, sb, promoteAt, reservedLine(tlS, sb.id))
	if !strings.Contains(hookS, fmt.Sprintf("; placeholders for %d", tlL)) {
		t.Fatalf("%s: %s's hook wrote no placeholder for %d: %s", name, sb, tlL, hookS)
	}
	if hs := historyState(sb, tlL); hs != "placeholder" {
		t.Fatalf("%s: %s's history file for timeline %d: %s, want the placeholder", name, sb, tlL, hs)
	}
	c.reportf("%s: %s's hook: %s; %s", name, sb, acceptedS, hookS)
	c.reportf("%s: Patroni's /history while %s leads: %s", name, sb, c.waitHistory(cluster, 0, 0))

	// 5. The filter goes; L's Postgres container starts.
	unblock()
	c.e.mon.note("%s: start %s's Postgres container", name, ld)
	startAt := time.Now()
	ld.composeMust("start", svcPostgres)
	rep, settled := labWaitStatus(ld, 3*time.Minute, func(r agent.StatusReport) bool {
		role, state, _ := patroniOf(r)
		return isReplica(role) && state != "" && state != "starting" && state != "stopped"
	})
	role, state, tlRep := patroniOf(rep)
	c.reportf("%s: %s's Patroni %v after the start: role %q, state %q, timeline %d (settled %v)", name, ld,
		time.Since(startAt).Round(time.Second), role, state, tlRep, settled)
	recv1, wr1, procs1, sbLSN1 := labSQL(ld, "postgres", labRecvSQL), labSQL(ld, "postgres", labWalRcv),
		labSQL(ld, "postgres", labProcsSQL), labSQL(sb, "postgres", "SELECT pg_current_wal_lsn()")
	time.Sleep(30 * time.Second)
	recv2, wr2, procs2, sbLSN2 := labSQL(ld, "postgres", labRecvSQL), labSQL(ld, "postgres", labWalRcv),
		labSQL(ld, "postgres", labProcsSQL), labSQL(sb, "postgres", "SELECT pg_current_wal_lsn()")
	c.reportf("%s: %s (in recovery, received, replayed, last replayed commit): [%s], 30 s later [%s]; %s at %s, then %s",
		name, ld, recv1, recv2, sb, sbLSN1, sbLSN2)
	c.reportf("%s: %s's wal receiver: [%s], 30 s later [%s]", name, ld, wr1, wr2)
	c.reportf("%s: %s's startup and walreceiver processes: [%s], 30 s later [%s]", name, ld, procs1, procs2)
	c.reportf("%s: %s's replication: [%s]", name, sb, labSQL(sb, "postgres", labReplSQL))

	rawL := podLog(ld, startAt)
	for _, l := range digestLines(rawL, labLogPatterns) {
		c.reportf("%s: %s's log since its start: %s", name, ld, l)
	}
	for _, l := range digestLines(podLog(sb, startAt), []string{"requested starting point", "timeline", "ERROR", "FATAL"}) {
		c.reportf("%s: %s's log since %s's start: %s", name, sb, ld, l)
	}
	for _, n := range []*node{ld, sb} {
		c.reportf("%s: pg_controldata on %s: %s", name, n, controlData(n))
		c.reportf("%s: history files on %s: %s", name, n, historyFiles(n))
	}
	list := sb.patronictl("list")
	c.reportf("%s: patronictl list on %s: %s", name, sb, truncate(strings.Join(strings.Fields(list.stdout), " "), 900))
	ph := sb.patronictl("history")
	c.reportf("%s: patronictl history on %s: %s", name, sb, truncate(strings.Join(strings.Fields(ph.stdout), " "), 900))
	c.reportf("%s: Patroni's /history: %s", name, c.waitHistory(cluster, 0, 0))

	rowsL, errL := labState(ld)
	rowsS, errS := labState(sb)
	if errL != nil || errS != nil {
		t.Fatalf("%s: the lab table: on %s %v, on %s %v", name, ld, errL, sb, errS)
	}
	extra, missing := labDiff(rowsL, rowsS)
	c.reportf("%s: lab rows on %s: %s; on %s: %s", name, ld, describeLab(rowsL), sb, describeLab(rowsS))
	c.reportf("%s: Synapse's events (count, highest stream_ordering): on %s [%s], on %s [%s]", name, ld,
		labSQL(ld, "synapse", labEvents), sb, labSQL(sb, "synapse", labEvents))
	stL, _, repL := c.degradedReport(name, ld)
	c.degradedReport(name, sb)

	rewound := strings.Contains(rawL, "running pg_rewind")
	inRecovery := strings.HasPrefix(recv2, "t|")
	c.reportf("%s: verdict inputs: pg_rewind ran on %s: %v; in recovery: %v; streaming in its status: %v; rows only %s has: %d; "+
		"rows of %s it lacks: %d; `synha status` on %s exits %d", name, ld, rewound, inRecovery, repL.Node.Postgres.Streaming, ld,
		extra, sb, missing, ld, stL.code)
	if !rewound {
		t.Fatalf("%s: Patroni did not run pg_rewind on %s (timeline %d) before it followed %s (timeline %d)", name, ld, tlL, sb, tlS)
	}

	// No repair: L streams on S's timeline and has S's rows.
	ld.waitAutoStandby(5*time.Minute, c.epoch)
	standbyTimeline(name, ld, tlS, 3*time.Minute)
	var after map[string]labTag
	c.e.waitFor(2*time.Minute, ld.id+" has the leader's lab rows", func() (bool, string) {
		var err error
		if after, err = labState(ld); err != nil {
			return false, err.Error()
		}
		e, m := labDiff(after, rowsS)
		return e+m == 0, describeLab(after)
	})
	if hs := historyState(ld, tlL); hs != "placeholder" {
		t.Fatalf("%s: after the rewind %s's history file for timeline %d: %s, want S's placeholder", name, ld, tlL, hs)
	}
	c.reportf("%s: after pg_rewind (%v after its start) %s streams from %s on timeline %d, has the leader's lab rows (%s), "+
		"and its history file for %d is the placeholder", name, time.Since(startAt).Round(time.Second), ld, sb, tlS,
		describeLab(after), tlL)
	stT := c.wantTimelineStatus(name, ld, time.Minute, auto.TimelineOK,
		hooksAre(map[*node]string{ld: auto.TimelineHookOn, sb: auto.TimelineHookOn}), fmt.Sprintf("reserved up to %d by %s's promotion", tlS, sb.id))
	c.reportf("%s: timelines in %s's status: %s", name, ld, timelineOf(stT).Message)
	lost := c.verifyServes(sb, name, func(s wlSend) bool { return s.via == ld.id && !s.start.Before(t0) })
	c.reportf("%s: %d acknowledged messages that %s took on timeline %d are not on %s (excused: `synha promote --yes` on %s "+
		"accepted losing them, and the rewind discards them on %s)", name, len(lost), ld, tlL, sb, sb, ld)
	sb.psqlMust(time.Minute, "postgres", "DROP TABLE "+labTable)
	c.assertFullHealth(name)
}

// labWrite adds labRows rows with the tag to the lab table on n.
func labWrite(n *node, tag string) {
	n.psqlMust(time.Minute, "postgres", fmt.Sprintf("INSERT INTO %s SELECT '%s', g FROM generate_series(1, %d) g", labTable, tag, labRows))
}

// labTag is one tag's rows in the lab table on one node.
type labTag struct {
	count int
	sum   string // md5 of the row numbers, in order
}

// labState reads the lab table on n (on a replica, a hot standby read).
func labState(n *node) (map[string]labTag, error) {
	r, err := n.psqlOn(time.Minute, "postgres", fmt.Sprintf(
		"SELECT tag, count(*), md5(string_agg(n::text, ',' ORDER BY n)) FROM %s GROUP BY tag ORDER BY tag", labTable))
	if err != nil {
		return nil, err
	}
	if r.code != 0 {
		return nil, fmt.Errorf("exit %d: %s", r.code, r.output())
	}
	return parseLabState(r.stdout)
}

func parseLabState(out string) (map[string]labTag, error) {
	m := map[string]labTag{}
	for _, l := range strings.Split(strings.TrimSpace(out), "\n") {
		if l = strings.TrimSpace(l); l == "" {
			continue
		}
		f := strings.Split(l, "|")
		if len(f) != 3 {
			return nil, fmt.Errorf("unexpected row %q", l)
		}
		n, err := strconv.Atoi(f[1])
		if err != nil {
			return nil, fmt.Errorf("unexpected row %q", l)
		}
		m[f[0]] = labTag{count: n, sum: f[2]}
	}
	return m, nil
}

func describeLab(m map[string]labTag) string {
	var tags []string
	for tag := range m {
		tags = append(tags, tag)
	}
	slices.Sort(tags)
	var parts []string
	for _, tag := range tags {
		parts = append(parts, fmt.Sprintf("%s %d (%.8s)", tag, m[tag].count, m[tag].sum))
	}
	if len(parts) == 0 {
		return "(no rows)"
	}
	return strings.Join(parts, ", ")
}

// labDiff counts the rows have holds that want does not (extra) and the rows
// of want that have lacks (missing).
func labDiff(have, want map[string]labTag) (extra, missing int) {
	for tag, h := range have {
		switch w := want[tag]; {
		case h == w:
		case h.count == w.count:
			extra += h.count
		case h.count > w.count:
			extra += h.count - w.count
		}
	}
	for tag, w := range want {
		switch h := have[tag]; {
		case h == w:
		case h.count == w.count:
			missing += w.count
		case w.count > h.count:
			missing += w.count - h.count
		}
	}
	return extra, missing
}

// walTimeline is the timeline of a WAL file name: its first eight hex digits.
func walTimeline(name string) (int64, error) {
	if len(name) != 24 {
		return 0, fmt.Errorf("not a WAL file name: %q", name)
	}
	return strconv.ParseInt(name[:8], 16, 64)
}

// primaryTimeline returns the timeline a primary writes on and its current
// LSN, or 0 and what went wrong.
func primaryTimeline(n *node) (int64, string) {
	r, err := n.psqlOn(time.Minute, "postgres", "SELECT pg_walfile_name(pg_current_wal_lsn()), pg_current_wal_lsn()")
	if err != nil || r.code != 0 {
		return 0, fmt.Sprintf("(failed: %v %s)", err, truncate(r.output(), 200))
	}
	f := strings.Split(strings.TrimSpace(r.stdout), "|")
	if len(f) != 2 {
		return 0, fmt.Sprintf("(unexpected %q)", r.stdout)
	}
	tl, err := walTimeline(f[0])
	if err != nil {
		return 0, err.Error()
	}
	return tl, f[1]
}

// labSQL runs a query on n and returns its rows on one line, or what went
// wrong: evidence, never a failure of the test.
func labSQL(n *node, db, q string) string {
	r, err := n.psqlOn(time.Minute, db, q)
	if err != nil || r.code != 0 {
		return fmt.Sprintf("(failed: %v %s)", err, truncate(r.output(), 200))
	}
	out := strings.ReplaceAll(strings.TrimSpace(r.stdout), "\n", " ; ")
	if out == "" {
		return "(no rows)"
	}
	return out
}

// labExec runs a command in n's Postgres container and returns its output,
// or what went wrong.
func labExec(n *node, cmd ...string) string {
	r, err := n.cliExec(time.Minute, svcPostgres, cmd...)
	if err != nil || r.code != 0 {
		return fmt.Sprintf("(failed: %v, exit %d: %s)", err, r.code, truncate(r.output(), 300))
	}
	return strings.TrimSpace(r.stdout)
}

// controlData is pg_controldata on n's data directory, reduced to
// controlKeys.
func controlData(n *node) string {
	out := labExec(n, "pg_controldata", "-D", diskFullData)
	if strings.HasPrefix(out, "(failed") {
		return out
	}
	return pickControl(out)
}

func pickControl(out string) string {
	var parts []string
	for _, l := range strings.Split(out, "\n") {
		k, v, ok := strings.Cut(l, ":")
		if ok && slices.Contains(controlKeys, strings.TrimSpace(k)) {
			parts = append(parts, strings.TrimSpace(k)+": "+strings.TrimSpace(v))
		}
	}
	return strings.Join(parts, "; ")
}

// historyFiles lists the timeline history files in n's pg_wal, each with the
// md5 of its content and the content on one line.
func historyFiles(n *node) string {
	script := `cd ` + diskFullData + `/pg_wal && for f in *.history; do [ -e "$f" ] || continue; ` +
		`printf '%s md5 %s: ' "$f" "$(md5sum < "$f" | cut -c1-32)"; tr '\t\n' ' |' < "$f"; echo; done`
	return strings.ReplaceAll(labExec(n, "sh", "-c", script), "\n", " ; ")
}

// waitHistory returns Patroni's /history key. With tli above 0 it waits up
// to within for its last entry to be for that timeline.
func (c *autoCluster) waitHistory(cluster string, tli int64, within time.Duration) string {
	var raw string
	for deadline := time.Now().Add(within); ; time.Sleep(5 * time.Second) {
		out, err := c.etcdctlWitness("get", "/service/"+cluster+"/history", "--print-value-only")
		raw = strings.TrimSpace(out)
		if err != nil {
			raw = fmt.Sprintf("(failed: %v)", err)
		}
		if last, _ := historyLast(raw); tli == 0 || last == tli || time.Now().After(deadline) {
			break
		}
	}
	return truncate(raw, 600)
}

// historyLast returns the timeline and the leader of the last entry of
// Patroni's /history ([[tli, lsn, reason, time, leader], ...]).
func historyLast(raw string) (int64, string) {
	var h [][]any
	if json.Unmarshal([]byte(raw), &h) != nil || len(h) == 0 || len(h[len(h)-1]) == 0 {
		return 0, ""
	}
	e := h[len(h)-1]
	tli, _ := e[0].(float64)
	leader := ""
	if len(e) > 4 {
		leader, _ = e[4].(string)
	}
	return int64(tli), leader
}

// podLog is n's Postgres container log since since (Patroni's and
// Postgres's lines), from the engine.
func podLog(n *node, since time.Time) string {
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	r, err := n.cli(ctx, "logs", "--since", since.Format(time.RFC3339), n.container(svcPostgres))
	if err != nil {
		return fmt.Sprintf("(logs of %s: %v)", n, err)
	}
	return r.output()
}

// digestLines returns, for each pattern found in the log, how many lines
// have it and the first and the last of them.
func digestLines(log string, patterns []string) []string {
	lines := strings.Split(log, "\n")
	var out []string
	for _, p := range patterns {
		var hit []string
		for _, l := range lines {
			if strings.Contains(l, p) {
				hit = append(hit, strings.TrimSpace(l))
			}
		}
		switch len(hit) {
		case 0:
		case 1:
			out = append(out, fmt.Sprintf("%q x1: %s", p, truncate(hit[0], 300)))
		default:
			out = append(out, fmt.Sprintf("%q x%d: first %s | last %s", p, len(hit), truncate(hit[0], 300), truncate(hit[len(hit)-1], 300)))
		}
	}
	return out
}

// labWaitStatus asks n's status every 10 s until cond holds or the timeout
// passes, and returns the last report and whether cond held.
func labWaitStatus(n *node, timeout time.Duration, cond func(agent.StatusReport) bool) (agent.StatusReport, bool) {
	var last agent.StatusReport
	for deadline := time.Now().Add(timeout); ; time.Sleep(10 * time.Second) {
		if r, _, err := n.status(); err == nil {
			last = r
			if cond(r) {
				return r, true
			}
		}
		if time.Now().After(deadline) {
			return last, false
		}
	}
}

// patroniOf is the local Patroni's role, state and timeline in a status
// report.
func patroniOf(r agent.StatusReport) (role, state string, tl int64) {
	if r.Auto != nil && r.Auto.Patroni != nil {
		return r.Auto.Patroni.Role, r.Auto.Patroni.State, r.Auto.Patroni.Timeline
	}
	return "", "", 0
}

// TestTimelineLabHelpers checks TimelineCollision's parsing and comparing
// without containers.
func TestTimelineLabHelpers(t *testing.T) {
	s := &shaped{dev: "eth1", others: []string{"10.213.167.12"}, match: synOnly}
	cmds := s.cmds([]string{"loss", "100%"})
	want := "filter add dev eth1 parent 1:0 protocol ip prio 1 u32 match ip dst 10.213.167.12/32 " +
		"match ip protocol 6 0xff match u8 0x02 0x02 at 33 flowid 1:3"
	if len(cmds) != 3 || strings.Join(cmds[2], " ") != want || strings.Join(cmds[1], " ") != "qdisc add dev eth1 parent 1:3 handle 30: netem loss 100%" {
		t.Errorf("tc commands for the SYN block:\n%q", cmds)
	}
	if got := (&shaped{dev: "eth1", others: []string{"10.0.0.2"}, match: nonSynFrom5432}).cmds(nil)[2]; strings.Join(got, " ") !=
		"filter add dev eth1 parent 1:0 protocol ip prio 1 u32 match ip dst 10.0.0.2/32 match ip protocol 6 0xff "+
			"match u16 5432 0xffff at 20 match u8 0x00 0x02 at 33 flowid 1:3" {
		t.Errorf("tc filter for the answers from port 5432: %q", got)
	}
	if got := (&shaped{dev: "eth1", others: []string{"10.0.0.1"}}).cmds(nil)[2]; strings.Join(got, " ") !=
		"filter add dev eth1 parent 1:0 protocol ip prio 1 u32 match ip dst 10.0.0.1/32 flowid 1:3" {
		t.Errorf("a filter without match: %q", got)
	}

	a, err := parseLabState("common|100|aaa\nold-leader|100|bbb\n")
	if err != nil || len(a) != 2 || a["common"] != (labTag{100, "aaa"}) {
		t.Fatalf("parseLabState: %v %v", a, err)
	}
	if _, err := parseLabState("common|x|aaa"); err == nil {
		t.Error("parseLabState took a count that is not a number")
	}
	if m, err := parseLabState(""); err != nil || len(m) != 0 {
		t.Errorf("parseLabState of no rows: %v %v", m, err)
	}
	b := map[string]labTag{"common": {100, "aaa"}, "new-leader": {100, "ccc"}}
	if e, m := labDiff(a, b); e != 100 || m != 100 {
		t.Errorf("labDiff: extra %d missing %d, want 100 and 100", e, m)
	}
	if e, m := labDiff(b, b); e != 0 || m != 0 {
		t.Errorf("labDiff of equal tables: %d %d", e, m)
	}
	if e, m := labDiff(map[string]labTag{"x": {100, "a"}}, map[string]labTag{"x": {100, "b"}}); e != 100 || m != 100 {
		t.Errorf("labDiff with the same count and other rows: %d %d", e, m)
	}
	if e, m := labDiff(map[string]labTag{"x": {40, "a"}}, map[string]labTag{"x": {100, "b"}}); e != 0 || m != 60 {
		t.Errorf("labDiff with rows missing: %d %d", e, m)
	}
	if got := describeLab(b); got != "common 100 (aaa), new-leader 100 (ccc)" {
		t.Errorf("describeLab: %q", got)
	}

	for name, want := range map[string]int64{"000000030000000000000005": 3, "0000000A00000001000000FF": 10} {
		if got, err := walTimeline(name); err != nil || got != want {
			t.Errorf("walTimeline(%s) = %d, %v, want %d", name, got, err, want)
		}
	}
	if _, err := walTimeline("00000003"); err == nil {
		t.Error("walTimeline took a short name")
	}

	ctl := "pg_control version number:            1700\nDatabase cluster state:               in archive recovery\n" +
		"Latest checkpoint location:           0/2334F598\nLatest checkpoint's TimeLineID:       7\n" +
		"Time of latest checkpoint:            Sun Dec 20 10:40:29 2026\n"
	if got := pickControl(ctl); got != "Database cluster state: in archive recovery; Latest checkpoint location: 0/2334F598; "+
		"Latest checkpoint's TimeLineID: 7; Time of latest checkpoint: Sun Dec 20 10:40:29 2026" {
		t.Errorf("pickControl: %q", got)
	}

	hist := `[[5,587202720,"no recovery target specified","2026-12-20T10:00:00+00:00","node-a"],` +
		`[6,589625752,"no recovery target specified","2026-12-20T10:40:36+00:00","node-b"]]`
	if tli, leader := historyLast(hist); tli != 6 || leader != "node-b" {
		t.Errorf("historyLast: %d %q", tli, leader)
	}
	if tli, leader := historyLast("(failed: x)"); tli != 0 || leader != "" {
		t.Errorf("historyLast of an error: %d %q", tli, leader)
	}
	if tli, _ := historyLast(`[[3,100,"r"]]`); tli != 3 {
		t.Errorf("historyLast of an entry without a leader: %d", tli)
	}

	log := "a Local timeline=7 lsn=0/24000028\nb primary_timeline=7\nc no action. I am\nd no action. I am again\n"
	got := digestLines(log, []string{"Local timeline", "rewind", "no action"})
	if len(got) != 2 || !strings.HasPrefix(got[0], `"Local timeline" x1: a Local`) ||
		!strings.Contains(got[1], `"no action" x2: first c no action. I am | last d no action. I am again`) {
		t.Errorf("digestLines: %q", got)
	}
}
