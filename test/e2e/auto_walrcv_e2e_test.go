//go:build e2e

package e2e

// Scenarios of the degraded suite (auto_degraded_e2e_test.go) with a
// walreceiver that connects for good while the other node's Postgres runs
// (design D45), and the timeline refusals that come from it (D49, D53).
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
//  4. The hung walreceiver ends within about 2 minutes, and
//     pg_stat_activity shows another walreceiver process. Either of two
//     things ends it, and the report says which and when: the standby's
//     agent stops it once it has connected for 2 minutes (a SIGTERM by PID,
//     D45), and status warns about the stop; or the kernel ends its
//     connection once its first message has gone unacknowledged for the
//     tcp_user_timeout of the image's libpq service (120 s, D52), and
//     Postgres logs that the connection timed out. The kernel is usually
//     first: it acts at 120 s, the agent at its first look after 2 minutes
//     (it looks every 15 s).
//  5. The filter goes: the standby streams again, and the leader's warning
//     goes.
//
// TimelineStaleReplicaPromotes: the shape of d44-deg2, where a node whose
// walreceiver never reached the new leader fetched none of its history and
// later promoted, discarding the new leader's writes (G2). Since D49 it must
// not promote by itself.
//
//  1. A filter on the standby S's Postgres container drops every segment
//     without SYN from its port 5432 to the leader L's Postgres container.
//     Nothing flows that way while L leads.
//  2. `synha switchover` on L: S promotes to timeline N and serves. L
//     restarts as S's replica, and its walreceivers never get through (each
//     connects until the kernel or the agent ends it, as in
//     HungWalReceiver): L never fetches N's history file. S writes rows.
//  3. S's Postgres container stops. L is within maximum_lag_on_failover, but
//     Patroni's /history shows N, and check_timeline keeps L, on N-1, out of
//     the leader race ("My timeline N-1 is behind last known cluster timeline
//     N"). No member holds the lock for 3 ttl, and L's status says why
//     (D49).
//  4. The filter goes, and S's Postgres container starts: S, ahead of L,
//     takes the lock again and promotes to N+1 on its own reservation, and L
//     follows it. S's rows are on both nodes, and no acknowledged message is
//     lost.
//  5. The override: the reservation is set by hand to N+2 by S (as a
//     promotion of S cancelled after its hook's write leaves), and S's
//     Postgres container stops. L streams on N+1 and passes check_timeline,
//     so it takes the lock, and its pre_promote hook refuses: N+2 is above
//     its timeline. `synha promote --yes` on L publishes the acceptance, and
//     L promotes to N+3 over a placeholder for N+2. S starts again and
//     follows L; nothing is lost.
//
// TimelineGapRefused: the gap case that check_timeline misses (G2 run 6's
// shape), which only the pre_promote hook refuses (D49).
//
//  1. As TimelineStaleReplicaPromotes 1 to 3: S promotes to N and writes
//     rows, L stays on N-1 without reaching it, and S's Postgres container
//     stops; L stays a replica.
//  2. `synha promote --yes` on L: L promotes to N+1 over a placeholder for N
//     (the acceptance in its record). Its history file's last line names
//     N-1, so Patroni's /history ends with N-1 and its cluster timeline is N:
//     the gap. L serves and writes rows.
//  3. A filter on L's Postgres container drops every segment without SYN
//     from its port 5432 to S's Postgres container, and S's Postgres
//     container starts: Patroni's rewind check cannot reach L ("Exception
//     when working with leader"), and S runs as a replica on N, the abandoned
//     number, without pg_rewind.
//  4. L writes rows, and L's Postgres container stops. S, on N, passes
//     check_timeline (the cluster timeline is N), takes the lock, and its
//     hook refuses: N+1 is reserved by L, above S's timeline. No member
//     holds the lock for 2 ttl.
//  5. L's Postgres container starts (its filter went with its stop): L leads
//     again by itself within 3 minutes (when Patroni defers to S, whose WAL
//     position on N can be ahead, L's agent asks Patroni for the failover to
//     L, D53), S is rewound onto L's timeline, and L's rows are on both. What
//     S took on N was given up in 2.
//
// TimelineStandoff: the WAL position standoff of CI run 12b (D53), built on
// purpose. The replica O, behind the newest timeline, is ahead in WAL: Patroni
// on R, whose promotion reserved that timeline, defers to O, and D49 refuses
// O, so no node leads until R's agent asks Patroni for a failover to R.
//
//  1. O leads on T; R streams with the common rows; a checkpoint on O.
//  2. A filter on O's Postgres container drops every segment without SYN
//     from its port 5432 to R's: R receives nothing more. O writes rows and
//     three WAL segment switches (O is 32 to 48 MB ahead of R), and the
//     workload writes through O.
//  3. O's Postgres container stops. R, too far behind for Patroni's
//     maximum_lag_on_failover, is promoted with `synha promote --yes` (if
//     Patroni does not promote it first): R leads on T+1, reserved by R. What
//     O accepted after the filter is given up here.
//  4. R writes rows; the precondition: R's WAL position is below O's.
//  5. R's Postgres container stops, and O's starts: O runs as a replica on T
//     and is refused (check_timeline or its hook). No member holds the lock.
//  6. R's Postgres container starts: a replica on T+1, behind O's WAL
//     position. R's agent asks Patroni for a failover to R (the log line, and
//     status's timeline.standoff.asked); R leads on T+2 within 3 minutes of
//     its start, O is rewound and follows with R's rows, O's rows from 2 are
//     gone, and no acknowledged message outside O's tail is lost.

import (
	"fmt"
	"strconv"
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

// How a hung walreceiver ended (walrcvEnd), and the longest the kernel's end
// may take: the libpq service's tcp_user_timeout of 120 s
// (deploy/images/postgres-patroni/pg_service.conf, D52) and a margin.
const (
	walrcvEndAgent  = "the agent stopped it"
	walrcvEndKernel = "the kernel ended its connection"
	walrcvKernelEnd = 150 * time.Second
)

// walrcvEnd reads n's Postgres log since since for how the walreceiver pid
// ended: walrcvEndAgent for the SIGTERM that only the agent sends (D45),
// walrcvEndKernel for a connection attempt that failed because it timed
// out (the libpq service, D52), "" for anything else or nothing yet. It
// also returns that log message, its lines joined, and the time Postgres
// logged it (zero when the prefix does not parse). Postgres's default
// log_line_prefix is "%m [%p] ", and a message's further lines start with
// a tab.
func walrcvEnd(n *node, since time.Time, pid string) (how, msg string, at time.Time) {
	mark := "[" + pid + "] FATAL:  "
	lines := strings.Split(podLog(n, since), "\n")
	for i, l := range lines {
		j := strings.Index(l, mark)
		if j < 0 {
			continue
		}
		parts := []string{strings.TrimSpace(l)}
		for _, more := range lines[i+1:] {
			if !strings.HasPrefix(more, "\t") && !strings.HasPrefix(more, " ") {
				break
			}
			parts = append(parts, strings.TrimSpace(more))
		}
		msg = strings.Join(parts, " / ")
		at, _ = time.Parse("2006-01-02 15:04:05.000 MST", strings.TrimSpace(l[:j]))
		switch rest := l[j+len(mark):]; {
		case strings.HasPrefix(rest, "terminating walreceiver process due to administrator command"):
			return walrcvEndAgent, msg, at
		case strings.HasPrefix(rest, "could not connect to the primary server") && strings.Contains(msg, "timed out"):
			return walrcvEndKernel, msg, at
		}
		return "", msg, at
	}
	return "", "", time.Time{}
}

// walrcvStartOf is the backend_start of the first walreceiver in out (from
// walrcvProcsSQL), zero when it does not parse.
func walrcvStartOf(out string) time.Time {
	line, _, _ := strings.Cut(strings.TrimSpace(out), "\n")
	f := strings.Split(line, "|")
	if len(f) < 3 {
		return time.Time{}
	}
	at, err := time.Parse("2006-01-02 15:04:05.999999-07", f[2])
	if err != nil {
		return time.Time{}
	}
	return at
}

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

	// 3. The standby's walreceiver hangs while it connects.
	r = sb.waitStatus(4*time.Minute, sb.id+" says its walreceiver has not connected", func(r agent.StatusReport) (bool, string) {
		return problemWith(r, walrcvConnectText) != "", fmt.Sprintf("problems %v", r.Problems)
	})
	connecting := problemWith(r, walrcvConnectText)
	// Postgres 15 spells the wait event LibPQWalReceiverConnect, 16 and later
	// LibpqwalreceiverConnect: the same event, renamed. Nothing in the product
	// compares the name (it is only shown in the status text). A walreceiver
	// that has just ended leaves none for a moment: look again.
	var procsBefore string
	c.e.waitFor(time.Minute, sb.id+"'s walreceiver waits in LibpqwalreceiverConnect (spelled LibPQWalReceiverConnect on Postgres 15)",
		func() (bool, string) {
			out, err := sb.psqlOn(time.Minute, "postgres", walrcvProcsSQL)
			if err != nil {
				return false, err.Error()
			}
			procsBefore = strings.TrimSpace(out.stdout)
			return strings.Contains(strings.ToLower(procsBefore), "libpqwalreceiverconnect"), out.output()
		})
	hung, hungStart := firstField(procsBefore), walrcvStartOf(procsBefore)

	// 4. The hung walreceiver ends: the agent stops it (D45), or the kernel
	// ends its connection (D52), whichever is first.
	stoppedText := walrcvStoppedText + " " + hung + ")"
	var stopped, procsAfter, lastWarnings string
	c.e.waitFor(5*time.Minute, sb.id+"'s hung walreceiver (PID "+hung+") ends: its agent stops it, or the kernel ends its connection",
		func() (bool, string) {
			r, res, err := sb.status()
			if err != nil {
				return false, res.String()
			}
			lastWarnings = fmt.Sprint(r.Warnings)
			if stopped = warningWith(r, walrcvWarnKey, stoppedText); stopped != "" {
				return true, ""
			}
			out, err := sb.psqlOn(time.Minute, "postgres", walrcvProcsSQL)
			if err != nil {
				return false, err.Error()
			}
			procsAfter = strings.TrimSpace(out.stdout)
			return procsAfter != "" && firstField(procsAfter) != hung, fmt.Sprintf("walreceiver %q; warnings %s", procsAfter, lastWarnings)
		})
	endedAt := time.Since(t0)
	// The Postgres log says which ended it. A stop can show there before the
	// agent's warning does.
	var how, endLog string
	var endTime time.Time
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(2 * time.Second) {
		if how, endLog, endTime = walrcvEnd(sb, t0, hung); how != "" || time.Now().After(deadline) {
			break
		}
	}
	switch how {
	case walrcvEndAgent:
		if stopped == "" {
			r = sb.waitStatus(30*time.Second, sb.id+" warns that its agent stopped the walreceiver", func(r agent.StatusReport) (bool, string) {
				return warningWith(r, walrcvWarnKey, stoppedText) != "", fmt.Sprintf("warnings %v", r.Warnings)
			})
			stopped = warningWith(r, walrcvWarnKey, stoppedText)
		}
	case walrcvEndKernel:
		// The agent's SIGTERM can reach a walreceiver that the kernel's
		// timeout ends in the same moment: harmless, and reported.
	default:
		t.Fatalf("%s: %s's walreceiver %s ended, but its Postgres log since the block says neither that the agent stopped it nor "+
			"that its connection timed out: %q; warnings %s", name, sb, hung, endLog, lastWarnings)
	}
	lived := "unknown (backend_start or the log prefix does not parse)"
	if !hungStart.IsZero() && !endTime.IsZero() {
		d := endTime.Sub(hungStart)
		lived = d.Round(100 * time.Millisecond).String()
		if how == walrcvEndKernel && d > walrcvKernelEnd {
			t.Errorf("%s: the kernel ended %s's walreceiver %s after %s, not within %s of its start (tcp_user_timeout is 120 s)",
				name, sb, hung, lived, walrcvKernelEnd)
		}
	}
	c.e.waitFor(time.Minute, sb.id+" runs another walreceiver", func() (bool, string) {
		procsAfter = sb.psqlMust(time.Minute, "postgres", walrcvProcsSQL)
		return procsAfter != "" && firstField(procsAfter) != hung, procsAfter
	})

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
	ended := how
	switch {
	case stopped != "" && how == walrcvEndKernel:
		ended += " (the agent's stop of it came in the same moment: " + truncate(stopped, 400) + ")"
	case stopped != "":
		ended += ": " + truncate(stopped, 400)
	}
	c.reportf("%s: %s's walreceiver %s ended %v after the block, %s after its start; %s; Postgres: %s; walreceiver after: %s",
		name, sb, hung, endedAt.Round(time.Second), lived, ended, truncate(endLog, 400), procsAfter)
	c.reportf("%s: unblocked; %s streams again after %v, and %s's warning went", name, sb, streamsAfter.Round(time.Second), ld)
	c.assertFullHealth(name)
}

// firstField is the text before the first "|" of the first line.
func firstField(s string) string {
	line, _, _ := strings.Cut(strings.TrimSpace(s), "\n")
	f, _, _ := strings.Cut(line, "|")
	return f
}

// Lines that the D49 refusals log: Patroni's check_timeline
// (patroni/ha.py), and the pre_promote hook (synha_timeline.py) through
// Patroni.
func checkTimelineLine(mine, cluster int64) string {
	return fmt.Sprintf("My timeline %d is behind last known cluster timeline %d", mine, cluster)
}

func hookRefusedLine(reserved, mine int64, by string) string {
	return fmt.Sprintf("synha-timeline: promotion refused: the reservation of timeline %d is above this node's timeline %d, and "+
		"%s's promotion reserved it (D49)", reserved, mine, by)
}

func hookAcceptedLine(reserved int64, by string) string {
	return fmt.Sprintf("synha-timeline: the reservation of timeline %d (%s's promotion reserved it) is above this node's timeline, "+
		"and `synha promote --yes` accepted promoting over it", reserved, by)
}

const prePromoteReleaseLine = "Releasing the leader key voluntarily because the pre-promote script failed"

// withheldNewer is the text of status's promotion_withheld that names the
// reservation of reserved by by above n's timeline (D49).
func withheldNewer(reserved int64, by string, n *node) string {
	return fmt.Sprintf("the timeline reservation %d (%s's promotion reserved it) is above the timeline of %s (on ", reserved, by, n.id)
}

// wantNoPromotion requires that n does not become writable from since for
// d, and returns its status's promotion_withheld at the end.
func (c *autoCluster) wantNoPromotion(scenario string, n *node, since time.Time, d time.Duration, want string) string {
	t := c.t()
	for deadline := time.Now().Add(d); time.Now().Before(deadline); time.Sleep(3 * time.Second) {
		if began, _ := c.e.mon.writableSince(n, since); len(began) > 0 {
			t.Fatalf("%s: %s became writable %v after %s (D49 refuses its promotion)", scenario, n, began[0].Sub(since).Round(time.Second),
				c.e.mon.rel(since))
		}
	}
	r := n.waitStatus(time.Minute, n.id+"'s status says why no member takes the lock", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil {
			return false, "no auto section"
		}
		return strings.Contains(r.Auto.PromotionWithheld, want), r.Auto.PromotionWithheld
	})
	return r.Auto.PromotionWithheld
}

// promoteYes runs `synha promote --yes` on n. A refusal because Patroni
// lists n as the leader for the moment its pre_promote hook runs, between
// two refusals, is tried again.
func (n *node) promoteYes(scenario string) cmdResult {
	n.e.t.Helper()
	var r cmdResult
	for i := 0; i < 5; i++ {
		r = n.synha("promote", "--yes")
		if r.code == 0 {
			return r
		}
		if !strings.Contains(r.output(), "does not list this node as a replica") && !strings.Contains(r.output(), "is busy with") {
			break
		}
		time.Sleep(3 * time.Second)
	}
	n.e.t.Fatalf("%s: synha promote --yes on %s failed:\n%s", scenario, n, r)
	return r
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
	hist := c.waitHistory(cluster, tlBefore, time.Minute)
	if last, _ := historyLast(hist); last != tlBefore {
		t.Fatalf("%s: Patroni's /history ends with timeline %d, not %d, a minute after %s promoted: %s", name, last, tlBefore, sb, hist)
	}
	c.reportf("%s: `synha switchover` on %s: %s; %s serves on timeline %d at epoch %d and wrote %d rows; %s: %s; /history: %s",
		name, ld, truncate(strings.TrimSpace(sw.stdout), 200), sb, tlN, c.epoch, labRows, ld,
		truncate(problemWith(r, walrcvConnectText), 300), hist)

	// 3. S's Postgres stops; L stays a replica: check_timeline.
	c.e.mon.note("%s: stop %s's Postgres container", name, sb)
	stopAt := time.Now()
	sb.composeMust("stop", svcPostgres)
	withheld := c.wantNoPromotion(name, ld, stopAt, 3*c.ttl, withheldNewer(tlN, sb.id, ld))
	refusal := postgresLogLine(ld, stopAt, checkTimelineLine(tlBefore, tlN), 10*time.Second)
	if strings.HasPrefix(refusal, "(no line") {
		t.Fatalf("%s: %s's Patroni does not log %q since %s's stop: %s", name, ld, checkTimelineLine(tlBefore, tlN), sb, refusal)
	}
	c.wantReservation(name, tlN, sb)
	c.reportf("%s: %s's Postgres stopped; %s not writable for %v: %s; its status: %s", name, sb, ld, 3*c.ttl, refusal,
		truncate(withheld, 500))

	// 4. S comes back and leads again; L follows it with S's rows.
	unblock()
	c.e.mon.note("%s: start %s's Postgres container", name, sb)
	startAt := time.Now()
	sb.composeMust("start", svcPostgres)
	stS := sb.waitAutoLeader(5*time.Minute, 0)
	c.leader, c.epoch = sb, stS.Node.Epoch
	// Patroni starts S as a replica and promotes it on its own reservation
	// (N+1); a start as the primary would keep N.
	tlS, _ := primaryTimeline(sb)
	if tlS != tlN && tlS != tlN+1 {
		t.Fatalf("%s: %s leads on timeline %d after its start, want %d or %d", name, sb, tlS, tlN, tlN+1)
	}
	c.wantReservation(name, tlS, sb)
	ld.waitAutoStandby(5*time.Minute, c.epoch)
	standbyTimeline(name, ld, tlS, 3*time.Minute)
	if began, _ := c.e.mon.writableSince(ld, stopAt); len(began) > 0 {
		t.Fatalf("%s: %s was writable at %s", name, ld, c.e.mon.rel(began[0]))
	}
	rowsS, err := labState(sb)
	if err != nil {
		t.Fatalf("%s: the lab table on %s: %v", name, sb, err)
	}
	if rowsS["switchover-leader"].count != labRows || rowsS["common"].count != labRows {
		t.Fatalf("%s: the lab rows on %s: %s; want common and switchover-leader", name, sb, describeLab(rowsS))
	}
	var rowsL map[string]labTag
	c.e.waitFor(2*time.Minute, ld.id+" has the leader's lab rows", func() (bool, string) {
		var err error
		if rowsL, err = labState(ld); err != nil {
			return false, err.Error()
		}
		e, m := labDiff(rowsL, rowsS)
		return e+m == 0, describeLab(rowsL)
	})
	c.verifyServes(sb, name, nil) // no acknowledged message may be missing
	c.reportf("%s: %s leads again on timeline %d, %v after its start; %s streams from it with its rows (%s); no acknowledged "+
		"message lost", name, sb, tlS, time.Since(startAt).Round(time.Second), ld, describeLab(rowsL))

	// 5. The override, over a reservation only the hook refuses.
	ld.waitAutoStandby(3*time.Minute, c.epoch)
	stale := tlS + 1
	c.putReservation(auto.TimelineRecord{Timeline: stale, Node: sb.id, Nonce: "e2e-d49", At: time.Now().Unix()})
	c.e.mon.note("%s: the reservation is %d by %s; stop %s's Postgres container", name, stale, sb, sb)
	stopAt = time.Now()
	sb.composeMust("stop", svcPostgres)
	withheld = c.wantNoPromotion(name, ld, stopAt, 2*c.ttl, withheldNewer(stale, sb.id, ld))
	hookLine := requireLog(name, ld, stopAt, hookRefusedLine(stale, tlS, sb.id))
	release := postgresLogLine(ld, stopAt, prePromoteReleaseLine, 10*time.Second)
	if line := postgresLogLine(ld, stopAt, "is behind last known cluster timeline", time.Second); !strings.HasPrefix(line, "(no line") {
		t.Fatalf("%s: check_timeline refused %s, which streams on the cluster's timeline: %s", name, ld, line)
	}
	c.reportf("%s: reservation %d by %s; %s's Postgres stopped; %s's hook: %s; Patroni: %s; its status: %s", name, stale, sb, sb,
		ld, hookLine, release, truncate(withheld, 500))
	promoteAt := time.Now()
	pr := ld.promoteYes(name)
	stL := ld.waitAutoLeader(4*time.Minute, 0)
	c.leader, c.epoch = ld, stL.Node.Epoch
	tlL, _ := primaryTimeline(ld)
	if tlL != stale+1 {
		t.Fatalf("%s: %s promoted to timeline %d over the reservation %d, want %d", name, ld, tlL, stale, stale+1)
	}
	c.wantReservation(name, tlL, ld)
	accepted := requireLog(name, ld, promoteAt, hookAcceptedLine(stale, sb.id))
	reserved := requireLog(name, ld, promoteAt, reservedLine(tlL, ld.id))
	if !strings.Contains(reserved, fmt.Sprintf("; placeholders for %d", stale)) {
		t.Fatalf("%s: %s's hook wrote no placeholder for %d: %s", name, ld, stale, reserved)
	}
	labWrite(ld, "override-leader")
	c.reportf("%s: `synha promote --yes` on %s: %s; it leads on timeline %d at epoch %d, %v later; its hook: %s; %s", name, ld,
		truncate(strings.TrimSpace(pr.stdout), 300), tlL, c.epoch, time.Since(promoteAt).Round(time.Second), accepted, reserved)
	startAt = time.Now()
	sb.composeMust("start", svcPostgres)
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	standbyTimeline(name, sb, tlL, 3*time.Minute)
	rowsL, err = labState(ld)
	if err != nil {
		t.Fatalf("%s: the lab table on %s: %v", name, ld, err)
	}
	c.e.waitFor(2*time.Minute, sb.id+" has the leader's lab rows", func() (bool, string) {
		got, err := labState(sb)
		if err != nil {
			return false, err.Error()
		}
		e, m := labDiff(got, rowsL)
		return e+m == 0, describeLab(got)
	})
	// L streamed on the timeline S led on: no acknowledged message may be
	// missing.
	c.verifyServes(ld, name, nil)
	stT := c.wantTimelineStatus(name, sb, time.Minute, auto.TimelineOK,
		hooksAre(map[*node]string{ld: auto.TimelineHookOn, sb: auto.TimelineHookOn}), fmt.Sprintf("reserved up to %d by %s's promotion", tlL, ld.id))
	c.reportf("%s: %s follows %s on timeline %d (%v after its start) with its rows (%s); timelines in %s's status: %s; "+
		"Patroni's /history: %s", name, sb, ld, tlL, time.Since(startAt).Round(time.Second), describeLab(rowsL), sb,
		timelineOf(stT).Message, c.waitHistory(cluster, 0, 0))
	ld.psqlMust(time.Minute, "postgres", "DROP TABLE "+labTable)
	c.assertFullHealth(name)
}

func (c *autoCluster) timelineGapRefused() {
	const name = "TimelineGapRefused"
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	cluster := ld.autoConfig().Auto.Cluster
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before "+name)
	ld.psqlMust(time.Minute, "postgres", fmt.Sprintf("DROP TABLE IF EXISTS %[1]s; CREATE TABLE %[1]s (tag text, n int, PRIMARY KEY (tag, n))", labTable))
	labWrite(ld, "common")
	tlBefore, _ := primaryTimeline(ld)

	// 1. S promotes to N; L stays on N-1; S's Postgres stops.
	// t0 is taken before the block: the filter drops segments from part-way
	// through blockAnswers, and a send acknowledged in that moment is one the
	// block kept from the other node.
	t0 := time.Now()
	unblockS := c.blockAnswers(name, sb, ld)
	defer unblockS()
	ld.synhaOK("switchover")
	c.epoch++
	c.leader = sb
	sb.waitAutoLeader(2*time.Minute, c.epoch)
	tlN, _ := primaryTimeline(sb)
	if tlN != tlBefore+1 {
		t.Fatalf("%s: %s promoted to timeline %d from %d", name, sb, tlN, tlBefore)
	}
	ld.waitStatus(3*time.Minute, ld.id+" says its walreceiver has not connected", func(r agent.StatusReport) (bool, string) {
		return problemWith(r, walrcvConnectText) != "", fmt.Sprintf("problems %v", r.Problems)
	})
	labWrite(sb, "abandoned")
	c.wl.waitAcked(time.Minute, t0, 5, fmt.Sprintf("the workload writes through %s on timeline %d", sb, tlN))
	c.waitHistory(cluster, tlBefore, time.Minute)
	c.e.mon.note("%s: stop %s's Postgres container", name, sb)
	stopS := time.Now()
	sb.composeMust("stop", svcPostgres)
	unblockS() // the filter went with the container
	c.wantNoPromotion(name, ld, stopS, c.ttl+20*time.Second, withheldNewer(tlN, sb.id, ld))

	// 2. The override makes the gap.
	promoteAt := time.Now()
	ld.promoteYes(name)
	stL := ld.waitAutoLeader(4*time.Minute, 0)
	c.leader, c.epoch = ld, stL.Node.Epoch
	tlL, _ := primaryTimeline(ld)
	if tlL != tlN+1 {
		t.Fatalf("%s: %s promoted to timeline %d over %s's reservation of %d, want %d", name, ld, tlL, sb, tlN, tlN+1)
	}
	c.wantReservation(name, tlL, ld)
	requireLog(name, ld, promoteAt, hookAcceptedLine(tlN, sb.id))
	hookL := requireLog(name, ld, promoteAt, reservedLine(tlL, ld.id))
	if !strings.Contains(hookL, fmt.Sprintf("; placeholders for %d", tlN)) {
		t.Fatalf("%s: %s's hook wrote no placeholder for %d: %s", name, ld, tlN, hookL)
	}
	hist := c.waitHistory(cluster, tlBefore, time.Minute)
	if last, _ := historyLast(hist); last != tlBefore {
		t.Fatalf("%s: Patroni's /history ends with %d, want %d (the parent of %s's timeline %d, below the gap): %s", name, last,
			tlBefore, ld, tlL, hist)
	}
	// What S took on N is given up here: the operator accepted it.
	given := c.verifyServes(ld, name, func(s wlSend) bool { return s.via == sb.id && !s.start.Before(t0) })
	labWrite(ld, "newer-leader")
	c.reportf("%s: `synha promote --yes` on %s: timeline %d over a placeholder for %d (%s); /history: %s; %d acknowledged "+
		"messages %s took on %d given up", name, ld, tlL, tlN, hookL, hist, len(given), sb, tlN)

	// 3. S starts without reaching L, and stays on N.
	unblockL := c.blockAnswers(name, ld, sb)
	defer unblockL()
	startS := time.Now()
	sb.composeMust("start", svcPostgres)
	check := requireLog(name, sb, startS, "Exception when working with leader")
	c.e.waitFor(3*time.Minute, sb.id+" runs in recovery on timeline "+fmt.Sprint(tlN), func() (bool, string) {
		out, err := sb.psqlOn(30*time.Second, "postgres", "SELECT pg_is_in_recovery(), timeline_id FROM pg_control_checkpoint()")
		if err != nil {
			return false, err.Error()
		}
		return strings.TrimSpace(out.stdout) == fmt.Sprintf("t|%d", tlN), out.output()
	})
	if strings.Contains(podLog(sb, startS), "running pg_rewind") {
		t.Fatalf("%s: Patroni rewound %s although it could not reach %s", name, sb, ld)
	}
	c.reportf("%s: %s started as a replica on timeline %d without reaching %s: %s", name, sb, tlN, ld, check)

	// 4. L stops; S passes check_timeline, and its hook refuses.
	labWrite(ld, "gap-leader")
	c.wl.waitAcked(time.Minute, time.Now(), 5, fmt.Sprintf("the workload writes through %s on timeline %d", ld, tlL))
	rowsL, err := labState(ld)
	if err != nil {
		t.Fatalf("%s: the lab table on %s: %v", name, ld, err)
	}
	c.e.mon.note("%s: stop %s's Postgres container", name, ld)
	stopL := time.Now()
	ld.composeMust("stop", svcPostgres)
	unblockL()
	withheld := c.wantNoPromotion(name, sb, stopL, 2*c.ttl, withheldNewer(tlL, ld.id, sb))
	refused := requireLog(name, sb, stopL, hookRefusedLine(tlL, tlN, ld.id))
	if line := postgresLogLine(sb, stopL, "is behind last known cluster timeline", time.Second); !strings.HasPrefix(line, "(no line") {
		t.Fatalf("%s: check_timeline refused %s across the gap: %s; the scenario needs the cluster timeline at %d", name, sb, line, tlN)
	}
	c.reportf("%s: %s's Postgres stopped; %s, on %d, passed check_timeline and its hook refused: %s; status: %s", name, ld, sb,
		tlN, refused, truncate(withheld, 500))

	// 5. L comes back and leads by itself: Patroni promotes it, or, when
	// Patroni defers to S, whose WAL position can be ahead, L's agent asks
	// for the failover (D53). S is rewound onto its timeline.
	startL := time.Now()
	ld.composeMust("start", svcPostgres)
	if !c.waitLeaderWithin(ld, 3*time.Minute) {
		t.Fatalf("%s: %s, on the newest timeline %d, is not writable 3 minutes after its start (D53); its agent's log: %s", name, ld,
			tlL, truncate(standoffLog(ld, startL), 600))
	}
	how := "by itself (Patroni promoted it)"
	if l := standoffLog(ld, startL); l != "" {
		how = "by itself (its agent asked Patroni for the failover, D53: " + truncate(l, 300) + ")"
	}
	stL = ld.waitAutoLeader(4*time.Minute, 0)
	c.leader, c.epoch = ld, stL.Node.Epoch
	tlL2, _ := primaryTimeline(ld)
	if tlL2 != tlL && tlL2 != tlL+1 {
		t.Fatalf("%s: %s leads on timeline %d after its start, want %d or %d", name, ld, tlL2, tlL, tlL+1)
	}
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	standbyTimeline(name, sb, tlL2, 3*time.Minute)
	if !strings.Contains(podLog(sb, startL), "running pg_rewind") {
		t.Fatalf("%s: Patroni did not run pg_rewind on %s (timeline %d) before it followed %s (timeline %d)", name, sb, tlN, ld, tlL2)
	}
	c.e.waitFor(2*time.Minute, sb.id+" has the leader's lab rows", func() (bool, string) {
		got, err := labState(sb)
		if err != nil {
			return false, err.Error()
		}
		e, m := labDiff(got, rowsL)
		return e+m == 0, describeLab(got)
	})
	if rowsL["abandoned"].count != 0 || rowsL["gap-leader"].count != labRows || rowsL["newer-leader"].count != labRows {
		t.Fatalf("%s: the lab rows on %s: %s; want common, newer-leader and gap-leader", name, ld, describeLab(rowsL))
	}
	c.verifyServes(ld, name, nil)
	c.reportf("%s: %s leads on timeline %d %s, %v after its start; %s was rewound and follows with %s's rows (%s)", name, ld,
		tlL2, how, time.Since(startL).Round(time.Second), sb, ld, describeLab(rowsL))
	ld.psqlMust(time.Minute, "postgres", "DROP TABLE "+labTable)
	c.assertFullHealth(name)
}

// standoffAskedLine is the agent's log line of its request for a failover
// in the WAL position standoff (internal/agent/auto_standoff.go, D53).
const standoffAskedLine = "asking Patroni for a failover to this node, whose promotion reserved the newest timeline"

// standoffLog is the first line of n's agent log since since with
// standoffAskedLine, "" when there is none.
func standoffLog(n *node, since time.Time) string {
	for _, l := range strings.Split(n.logsSince(svcAgent, since), "\n") {
		if strings.Contains(l, standoffAskedLine) {
			return strings.TrimSpace(l)
		}
	}
	return ""
}

// lsnAhead is how many bytes of WAL position a is ahead of b, read on n.
func lsnAhead(n *node, a, b string) int64 {
	n.e.t.Helper()
	out := n.psqlMust(time.Minute, "postgres", fmt.Sprintf("SELECT pg_wal_lsn_diff('%s', '%s')::bigint", a, b))
	v, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	if err != nil {
		n.e.t.Fatalf("%s: pg_wal_lsn_diff(%s, %s): %q", n, a, b, out)
	}
	return v
}

func (c *autoCluster) timelineStandoff() {
	const name = "TimelineStandoff"
	t := c.t()
	o, r := c.leader, c.leader.peer
	cluster := o.autoConfig().Auto.Cluster
	r.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before "+name)
	o.psqlMust(time.Minute, "postgres", fmt.Sprintf("DROP TABLE IF EXISTS %[1]s; CREATE TABLE %[1]s (tag text, n int, PRIMARY KEY (tag, n))", labTable))
	labWrite(o, "common")
	tlO, _ := primaryTimeline(o)
	c.e.waitFor(2*time.Minute, r.id+" has the common rows", func() (bool, string) {
		got, err := labState(r)
		if err != nil {
			return false, err.Error()
		}
		return got["common"].count == labRows, describeLab(got)
	})
	// The last checkpoint the two share is just before the fork: O's rewind
	// in 6 needs O's WAL from its redo point (wal_keep_size 64MB).
	o.psqlMust(5*time.Minute, "postgres", "CHECKPOINT")

	// 2. R receives nothing more; O writes past what R has.
	// t0 is taken before the block: the filter drops segments from part-way
	// through blockAnswers, and a send acknowledged in that moment is one the
	// block kept from the other node.
	t0 := time.Now()
	unblock := c.blockAnswers(name, o, r)
	defer unblock()
	labWrite(o, "tail")
	for i := 0; i < 3; i++ {
		o.psqlMust(time.Minute, "postgres", "SELECT pg_logical_emit_message(true, 'e2e', repeat('x', 1000)); SELECT pg_switch_wal()")
	}
	c.wl.waitAcked(time.Minute, t0, 5, fmt.Sprintf("the workload writes through %s on timeline %d", o, tlO))
	lsnO := strings.TrimSpace(o.psqlMust(time.Minute, "postgres", "SELECT pg_current_wal_lsn()"))

	// 3. O stops; R leads on T+1.
	c.e.mon.note("%s: stop %s's Postgres container", name, o)
	stopO := time.Now()
	o.composeMust("stop", svcPostgres)
	unblock() // the filter went with the container
	how := "Patroni promoted it"
	if !c.waitLeaderWithin(r, c.ttl+20*time.Second) {
		how = "`synha promote --yes` (Patroni withheld it, " + r.id + " being behind)"
		r.promoteYes(name)
	}
	stR := r.waitAutoLeader(4*time.Minute, 0)
	c.leader, c.epoch = r, stR.Node.Epoch
	tlR, _ := primaryTimeline(r)
	if tlR <= tlO {
		t.Fatalf("%s: %s leads on timeline %d, not above %s's %d", name, r, tlR, o, tlO)
	}
	c.wantReservation(name, tlR, r)
	hist := c.waitHistory(cluster, tlO, time.Minute)
	c.reportf("%s: %s wrote rows and 3 WAL segment switches after the filter, up to %s; it stopped, and %s leads on timeline %d "+
		"at epoch %d (%s, %v after the stop); /history: %s", name, o, lsnO, r, tlR, c.epoch, how, time.Since(stopO).Round(time.Second), hist)

	// 4. R writes; it must be behind O in WAL for the standoff.
	labWrite(r, "newer")
	c.wl.waitAcked(time.Minute, time.Now(), 5, fmt.Sprintf("the workload writes through %s on timeline %d", r, tlR))
	lsnR := strings.TrimSpace(r.psqlMust(time.Minute, "postgres", "SELECT pg_current_wal_lsn()"))
	if ahead := lsnAhead(r, lsnO, lsnR); ahead < 1<<20 {
		t.Fatalf("%s: precondition: %s's WAL position %s is not 1 MB ahead of %s's %s (%d bytes); the scenario needs it ahead",
			name, o, lsnO, r, lsnR, ahead)
	}
	rowsR, err := labState(r)
	if err != nil {
		t.Fatalf("%s: the lab table on %s: %v", name, r, err)
	}

	// 5. R stops, O starts and is refused.
	c.e.mon.note("%s: stop %s's Postgres container, start %s's", name, r, o)
	stopR := time.Now()
	r.composeMust("stop", svcPostgres)
	o.composeMust("start", svcPostgres)
	withheld := c.wantNoPromotion(name, o, stopR, c.ttl+20*time.Second, withheldNewer(tlR, r.id, o))
	replayO := strings.TrimSpace(o.psqlMust(time.Minute, "postgres", "SELECT pg_last_wal_replay_lsn()"))
	if ahead := lsnAhead(o, replayO, lsnR); ahead < 1<<20 {
		t.Fatalf("%s: precondition: %s replays up to %s, not 1 MB ahead of %s's %s (%d bytes)", name, o, replayO, r, lsnR, ahead)
	}
	c.reportf("%s: %s's Postgres stopped at %s; %s runs as a replica on timeline %d up to %s, refused: %s", name, r, lsnR, o, tlO,
		replayO, truncate(withheld, 400))

	// 6. R starts behind O's WAL position; its agent ends the standoff.
	c.e.mon.note("%s: start %s's Postgres container", name, r)
	startR := time.Now()
	r.composeMust("start", svcPostgres)
	if !c.waitLeaderWithin(r, 3*time.Minute) {
		t.Fatalf("%s: %s, on the newest timeline %d, is not writable 3 minutes after its start (D53); its agent's log: %s; "+
			"its Patroni: %s", name, r, tlR, truncate(standoffLog(r, startR), 600),
			postgresLogLine(r, startR, "is ahead of my wal position", 10*time.Second))
	}
	writable := time.Since(startR)
	asked := standoffLog(r, startR)
	if asked == "" {
		t.Fatalf("%s: %s leads, but its agent did not log %q: Patroni promoted it by itself, and the scenario did not make "+
			"the standoff", name, r, standoffAskedLine)
	}
	deferred := postgresLogLine(r, startR, "Wal position of "+o.id+" is ahead of my wal position", 5*time.Second)
	stR = r.waitAutoLeader(4*time.Minute, 0)
	c.leader, c.epoch = r, stR.Node.Epoch
	tlR2, _ := primaryTimeline(r)
	if tlR2 != tlR+1 {
		t.Fatalf("%s: %s leads on timeline %d after the failover, want %d", name, r, tlR2, tlR+1)
	}
	c.wantReservation(name, tlR2, r)
	reserved := requireLog(name, r, startR, reservedLine(tlR2, r.id))
	st := r.waitStatus(time.Minute, r.id+"'s status shows the request", func(rep agent.StatusReport) (bool, string) {
		if rep.Auto == nil || rep.Auto.Timeline == nil || rep.Auto.Timeline.Standoff == nil || rep.Auto.Timeline.Standoff.Asked == nil {
			return false, "no request in timeline.standoff"
		}
		a := rep.Auto.Timeline.Standoff.Asked
		return a.Timeline == tlR && a.Other == o.id && a.OtherTimeline == tlO && !a.Refused, fmt.Sprintf("%+v", *a)
	})
	ask := *st.Auto.Timeline.Standoff.Asked
	o.waitAutoStandby(5*time.Minute, c.epoch)
	standbyTimeline(name, o, tlR2, 3*time.Minute)
	if !strings.Contains(podLog(o, startR), "running pg_rewind") {
		t.Fatalf("%s: Patroni did not run pg_rewind on %s (timeline %d) before it followed %s (timeline %d)", name, o, tlO, r, tlR2)
	}
	if began, _ := c.e.mon.writableSince(o, stopO); len(began) > 0 {
		t.Fatalf("%s: %s was writable at %s", name, o, c.e.mon.rel(began[0]))
	}
	rowsR2, err := labState(r)
	if err != nil {
		t.Fatalf("%s: the lab table on %s: %v", name, r, err)
	}
	if e, m := labDiff(rowsR2, rowsR); e+m != 0 || rowsR2["tail"].count != 0 {
		t.Fatalf("%s: the lab rows on %s: %s; want those of timeline %d (%s), without O's tail", name, r, describeLab(rowsR2), tlR,
			describeLab(rowsR))
	}
	c.e.waitFor(2*time.Minute, o.id+" has the leader's lab rows", func() (bool, string) {
		got, err := labState(o)
		if err != nil {
			return false, err.Error()
		}
		e, m := labDiff(got, rowsR2)
		return e+m == 0, describeLab(got)
	})
	// What O accepted after the filter was given up in 3; nothing else may
	// be missing.
	given := c.verifyServes(r, name, func(s wlSend) bool { return s.via == o.id && !s.start.Before(t0) })
	c.reportf("%s: %s's Postgres started; %s writable %v later (%d s without a leader at the request): %s; Patroni: %s; "+
		"its hook: %s; %s follows on timeline %d after pg_rewind with %s's rows (%s); %d acknowledged messages %s took after "+
		"the filter given up in 3, none other lost", name, r, r, writable.Round(time.Second), ask.LeaderlessSeconds, asked,
		deferralOf(deferred), reserved, o, tlR2, r, describeLab(rowsR2), len(given), o)
	r.psqlMust(time.Minute, "postgres", "DROP TABLE "+labTable)
	c.assertFullHealth(name)
}

// deferralOf is s, or why there is none for a "(no line" answer of
// postgresLogLine.
func deferralOf(s string) string {
	if strings.HasPrefix(s, "(no line") {
		return "(no deferral line: the agent asked before Patroni's race logged one)"
	}
	return s
}

// waitLeaderWithin reports whether n is writable within d.
func (c *autoCluster) waitLeaderWithin(n *node, d time.Duration) bool {
	since := time.Now()
	for deadline := since.Add(d); time.Now().Before(deadline); time.Sleep(3 * time.Second) {
		if began, _ := c.e.mon.writableSince(n, since); len(began) > 0 {
			return true
		}
	}
	return false
}
