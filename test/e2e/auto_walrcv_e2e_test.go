//go:build e2e

package e2e

// Two scenarios of the degraded suite (auto_degraded_e2e_test.go) with a
// walreceiver that connects for good while the other node's Postgres runs
// (design D45).
//
// HungWalReceiver: the standby's walreceiver gets no answer from the leader.
//
//  1. A filter on the leader's Postgres container drops every TCP segment
//     from its port 5432 to the standby's Postgres container that does not
//     carry the SYN flag. The standby's stream goes silent, and its
//     walreceiver ends at wal_receiver_timeout (60 s). Each new one completes
//     the TCP handshake (SYN and SYN-ACK pass) and sends its first message,
//     but never hears the leader's answer: it waits in
//     LibpqwalreceiverConnect (LibPQWalReceiverConnect on 15), which nothing in Postgres ends.
//  2. The leader's `synha status` warns that the standby has not been seen
//     streaming, with what a failover to it now loses.
//  3. The standby's `synha status` says that its walreceiver has not
//     connected to the primary.
//  4. The standby's agent stops the walreceiver once it has connected for 2
//     minutes (a SIGTERM by PID): status warns about the stop, and
//     pg_stat_activity shows another walreceiver process.
//  5. The filter goes: the standby streams again, and the leader's warning
//     goes.
//
// TimelineStaleReplicaPromotes: the shape of d44-deg2, where a node whose
// walreceiver never reached the new leader fetched none of its history and
// later promoted on the number that leader had taken.
//
//  1. A filter on the standby S's Postgres container drops every segment
//     without SYN from its port 5432 to the leader L's Postgres container.
//     Nothing flows that way while L leads.
//  2. `synha switchover` on L: S promotes to timeline N and serves. L
//     restarts as S's replica, and its walreceiver connects for good: L
//     never fetches N's history file. S writes rows.
//  3. S's Postgres container stops. S's Patroni releases the leader key as
//     it shuts down. No replica has S's shutdown checkpoint, but L is within
//     maximum_lag_on_failover and takes the lock within seconds (4 s in the
//     first run). Without the reservation L would promote to N as well; its
//     hook finds N reserved by S, writes a placeholder for N, and L promotes
//     to N+1. L serves and writes rows.
//  4. The filter goes, and S's Postgres container starts: Patroni rewinds S
//     onto N+1 (L's history has no line for N), and S streams from L with
//     L's rows. What S took after the switchover is gone: Patroni promoted a
//     replica that lacked it, within maximum_lag_on_failover.

import (
	"fmt"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
)

// nonSynFrom5432 are u32 selectors for TCP segments from port 5432 without
// the SYN flag (a 20-byte IP header: the TCP source port at byte 20, the
// flags at byte 33). A new connection to that port completes its handshake
// and then hears nothing from the server; an existing one hears nothing
// more.
var nonSynFrom5432 = []string{"match", "ip", "protocol", "6", "0xff", "match", "u16", "5432", "0xffff", "at", "20",
	"match", "u8", "0x00", "0x02", "at", "33"}

// The agent's warning keys and texts (internal/agent/auto_walrcv.go and
// auto_status.go).
const (
	walrcvWarnKey      = "auto.walreceiver"
	replicaStreamKey   = "auto.replica_stream"
	walrcvStoppedText  = "the agent stopped this node's walreceiver (PID"
	walrcvConnectText  = "its walreceiver has not connected to the primary in"
	replicaNotSeenText = " has not been seen streaming from this node since"
)

const (
	walrcvProcsSQL     = "SELECT pid, wait_event_type || '/' || wait_event, backend_start FROM pg_stat_activity WHERE backend_type = 'walreceiver'"
	walrcvStreamingSQL = "SELECT status FROM pg_stat_wal_receiver"
)

// warningWith is the message of r's warning with the key that contains
// text, "" when there is none.
func warningWith(r agent.StatusReport, key, text string) string {
	for _, w := range r.Warnings {
		if w.Key == key && strings.Contains(w.Message, text) {
			return w.Message
		}
	}
	return ""
}

// problemWith is r's first problem that contains text, "" when there is
// none.
func problemWith(r agent.StatusReport, text string) string {
	for _, p := range r.Problems {
		if strings.Contains(p, text) {
			return p
		}
	}
	return ""
}

// blockAnswers installs a filter on from's Postgres container that drops
// every segment without SYN from its port 5432 to to's Postgres container,
// and returns the function that removes it (also safe to call twice).
func (c *autoCluster) blockAnswers(scenario string, from, to *node) func() {
	t := c.t()
	target := to.linkIPs[svcPostgres]
	blk := &shaped{n: from, svc: svcPostgres, others: []string{target}, match: nonSynFrom5432}
	pid, err := from.livePID(svcPostgres)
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
	if err != nil {
		unblock()
		t.Fatalf("%s: blocking %s's Postgres answers to %s's (%s): %v", scenario, from, to, target, err)
	}
	c.e.mon.note("%s: segments without SYN from %s's port 5432 to %s's Postgres container (%s) are dropped", scenario, from, to, target)
	return unblock
}

func (c *autoCluster) hungWalReceiver() {
	const name = "HungWalReceiver"
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before "+name)
	t0 := time.Now()
	unblock := c.blockAnswers(name, ld, sb)
	defer unblock()

	// 2. The leader warns.
	r := ld.waitStatus(2*time.Minute, ld.id+" warns that "+sb.id+" does not stream", func(r agent.StatusReport) (bool, string) {
		return warningWith(r, replicaStreamKey, sb.id+replicaNotSeenText) != "", fmt.Sprintf("warnings %v", r.Warnings)
	})
	leaderWarn := warningWith(r, replicaStreamKey, sb.id+replicaNotSeenText)
	warnedAt := time.Since(t0)
	if !strings.Contains(leaderWarn, "a failover to "+sb.id+" loses what it lacks") {
		t.Errorf("%s: %s's warning does not name the loss: %s", name, ld, leaderWarn)
	}

	// 3. The standby's walreceiver connects for good.
	r = sb.waitStatus(4*time.Minute, sb.id+" says its walreceiver has not connected", func(r agent.StatusReport) (bool, string) {
		return problemWith(r, walrcvConnectText) != "", fmt.Sprintf("problems %v", r.Problems)
	})
	connecting := problemWith(r, walrcvConnectText)
	procsBefore := sb.psqlMust(time.Minute, "postgres", walrcvProcsSQL)
	// Postgres 15 spells the wait event LibPQWalReceiverConnect, 16 and later
	// LibpqwalreceiverConnect: the same event, renamed. Nothing in the product
	// compares the name (it is only shown in the status text).
	if !strings.Contains(strings.ToLower(procsBefore), "libpqwalreceiverconnect") {
		t.Errorf("%s: %s's walreceiver does not wait in LibpqwalreceiverConnect (spelled LibPQWalReceiverConnect on Postgres 15): %q", name, sb, procsBefore)
	}

	// 4. The agent stops it.
	r = sb.waitStatus(5*time.Minute, sb.id+"'s agent stops its walreceiver", func(r agent.StatusReport) (bool, string) {
		return warningWith(r, walrcvWarnKey, walrcvStoppedText) != "", fmt.Sprintf("warnings %v", r.Warnings)
	})
	stopped := warningWith(r, walrcvWarnKey, walrcvStoppedText)
	stoppedAt := time.Since(t0)
	stopLog := postgresLogLine(sb, t0, "terminating walreceiver process due to administrator command", 30*time.Second)
	var procsAfter string
	c.e.waitFor(time.Minute, sb.id+" runs another walreceiver", func() (bool, string) {
		procsAfter = sb.psqlMust(time.Minute, "postgres", walrcvProcsSQL)
		return procsAfter != "" && firstField(procsAfter) != firstField(procsBefore), procsAfter
	})
	if !strings.Contains(stopped, "(PID "+firstField(procsBefore)+")") {
		t.Errorf("%s: the stop names another PID than the hung walreceiver's (%s): %s", name, firstField(procsBefore), stopped)
	}

	// 5. The block goes: the standby streams, and the leader's warning goes.
	unblock()
	t1 := time.Now()
	c.e.waitFor(4*time.Minute, sb.id+" streams again", func() (bool, string) {
		out, err := sb.psqlOn(30*time.Second, "postgres", walrcvStreamingSQL)
		if err != nil {
			return false, err.Error()
		}
		return strings.TrimSpace(out.stdout) == "streaming", out.output()
	})
	streamsAfter := time.Since(t1)
	ld.waitStatus(2*time.Minute, ld.id+"'s warning about "+sb.id+" goes", func(r agent.StatusReport) (bool, string) {
		w := warningWith(r, replicaStreamKey, sb.id)
		return w == "", w
	})
	c.reportf("%s: %s's answers to %s blocked; %s warned after %v: %s", name, ld, sb, ld, warnedAt.Round(time.Second), truncate(leaderWarn, 400))
	c.reportf("%s: %s's problem: %s; its walreceiver: %s", name, sb, truncate(connecting, 300), procsBefore)
	c.reportf("%s: %s's agent stopped it %v after the block: %s; Postgres: %s; walreceiver after: %s", name, sb,
		stoppedAt.Round(time.Second), truncate(stopped, 400), stopLog, procsAfter)
	c.reportf("%s: unblocked; %s streams again after %v, and %s's warning went", name, sb, streamsAfter.Round(time.Second), ld)
	c.assertFullHealth(name)
}

// firstField is the text before the first "|" of the first line.
func firstField(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	f, _, _ := strings.Cut(line, "|")
	return f
}

func (c *autoCluster) timelineStaleReplicaPromotes() {
	const name = "TimelineStaleReplicaPromotes"
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	cluster := ld.autoConfig().Auto.Cluster
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before "+name)
	ld.psqlMust(time.Minute, "postgres", fmt.Sprintf("DROP TABLE IF EXISTS %[1]s; CREATE TABLE %[1]s (tag text, n int, PRIMARY KEY (tag, n))", labTable))
	labWrite(ld, "common")
	tlBefore, _ := primaryTimeline(ld)

	// 1. S's Postgres will not answer L's.
	unblock := c.blockAnswers(name, sb, ld)
	defer unblock()

	// 2. A switchover to S; L follows S without reaching it.
	t0 := time.Now()
	c.e.mon.note("%s: synha switchover on %s", name, ld)
	sw := ld.synhaOK("switchover")
	c.epoch++
	c.leader = sb
	sb.waitAutoLeader(2*time.Minute, c.epoch)
	tlN, _ := primaryTimeline(sb)
	if tlN != tlBefore+1 {
		t.Fatalf("%s: %s promoted to timeline %d from %d", name, sb, tlN, tlBefore)
	}
	c.wantReservation(name, tlN, sb)
	r := ld.waitStatus(3*time.Minute, ld.id+" says its walreceiver has not connected", func(r agent.StatusReport) (bool, string) {
		return problemWith(r, walrcvConnectText) != "", fmt.Sprintf("problems %v", r.Problems)
	})
	if hs := historyState(ld, tlN); hs != "none" {
		t.Fatalf("%s: %s has a history file for timeline %d (%s) although it never reached %s", name, ld, tlN, hs, sb)
	}
	labWrite(sb, "switchover-leader")
	c.wl.waitAcked(time.Minute, t0, 5, fmt.Sprintf("the workload writes through %s on timeline %d", sb, tlN))
	c.reportf("%s: `synha switchover` on %s: %s; %s serves on timeline %d at epoch %d and wrote %d rows; %s: %s", name, ld,
		truncate(strings.TrimSpace(sw.stdout), 200), sb, tlN, c.epoch, labRows, ld, truncate(problemWith(r, walrcvConnectText), 300))

	// 3. S's Postgres stops; L takes the lock and promotes past N.
	c.e.mon.note("%s: stop %s's Postgres container", name, sb)
	stopAt := time.Now()
	sb.composeMust("stop", svcPostgres)
	var tookOver time.Time
	c.e.waitFor(3*time.Minute, ld.id+" is writable", func() (bool, string) {
		began, _ := c.e.mon.writableSince(ld, stopAt)
		if len(began) == 0 {
			return false, "not writable since the stop; " + postgresLogLine(ld, stopAt, "maximum replication lag", time.Second)
		}
		tookOver = began[0]
		return true, ""
	})
	tlL, _ := primaryTimeline(ld)
	if tlL != tlN+1 {
		t.Fatalf("%s: %s promoted to timeline %d after %s's promotion to %d; want %d, the number above the reserved one", name,
			ld, tlL, sb, tlN, tlN+1)
	}
	c.wantReservation(name, tlL, ld)
	hookL := requireLog(name, ld, stopAt, reservedLine(tlL, ld.id))
	if !strings.Contains(hookL, fmt.Sprintf("; placeholders for %d", tlN)) {
		t.Fatalf("%s: %s's hook wrote no placeholder for %d: %s", name, ld, tlN, hookL)
	}
	if hs := historyState(ld, tlN); hs != "placeholder" {
		t.Fatalf("%s: %s's history file for timeline %d: %s, want the placeholder", name, ld, tlN, hs)
	}
	stL := ld.waitAutoLeader(3*time.Minute, 0)
	c.leader, c.epoch = ld, stL.Node.Epoch
	labWrite(ld, "stale-leader")
	c.reportf("%s: %s's Postgres stopped; %s writable %v later on timeline %d, serves at epoch %d; its hook: %s", name, sb, ld,
		tookOver.Sub(stopAt).Round(time.Second), tlL, c.epoch, hookL)

	// 4. S starts again and is rewound onto N+1.
	unblock()
	c.e.mon.note("%s: start %s's Postgres container", name, sb)
	startAt := time.Now()
	sb.composeMust("start", svcPostgres)
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	standbyTimeline(name, sb, tlL, 3*time.Minute)
	rawS := podLog(sb, startAt)
	for _, l := range digestLines(rawS, labLogPatterns) {
		c.reportf("%s: %s's log since its start: %s", name, sb, l)
	}
	if !strings.Contains(rawS, "running pg_rewind") {
		t.Fatalf("%s: Patroni did not run pg_rewind on %s (timeline %d) before it followed %s (timeline %d)", name, sb, tlN, ld, tlL)
	}
	rowsL, err := labState(ld)
	if err != nil {
		t.Fatalf("%s: the lab table on %s: %v", name, ld, err)
	}
	var rowsS map[string]labTag
	c.e.waitFor(2*time.Minute, sb.id+" has the leader's lab rows", func() (bool, string) {
		var err error
		if rowsS, err = labState(sb); err != nil {
			return false, err.Error()
		}
		e, m := labDiff(rowsS, rowsL)
		return e+m == 0, describeLab(rowsS)
	})
	if rowsL["switchover-leader"].count != 0 || rowsL["stale-leader"].count != labRows || rowsL["common"].count != labRows {
		t.Fatalf("%s: the lab rows on %s: %s; want common and stale-leader, not switchover-leader", name, ld, describeLab(rowsL))
	}
	stT := c.wantTimelineStatus(name, sb, time.Minute, auto.TimelineOK,
		hooksAre(map[*node]string{ld: auto.TimelineHookOn, sb: auto.TimelineHookOn}), fmt.Sprintf("reserved up to %d by %s's promotion", tlL, ld.id))
	c.reportf("%s: after pg_rewind (%v after its start) %s streams from %s on timeline %d with its lab rows (%s); the rows "+
		"%s took on timeline %d are gone on both; timelines in %s's status: %s; Patroni's /history: %s", name,
		time.Since(startAt).Round(time.Second), sb, ld, tlL, describeLab(rowsS), sb, tlN, sb, timelineOf(stT).Message,
		c.waitHistory(cluster, 0, 0))
	lost := c.verifyServes(ld, name, func(s wlSend) bool { return s.via == sb.id && !s.start.Before(t0) })
	c.reportf("%s: %d acknowledged messages that %s took on timeline %d are not on %s (excused: Patroni promoted a replica "+
		"that lacked them, within maximum_lag_on_failover)", name, len(lost), sb, tlN, ld)
	ld.psqlMust(time.Minute, "postgres", "DROP TABLE "+labTable)
	c.assertFullHealth(name)
}
