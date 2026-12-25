//go:build e2e

package e2e

// etcd leadership placement (design D43): the serving node's agent keeps
// etcd's raft leadership on the standby's member, else on its own, never on
// the witness's while a data node's member can lead. The helpers here wait
// for the placement and measure what a move costs (no failed send, no
// Patroni demotion), hold the placement for the scenarios that put
// leadership somewhere on purpose, and read the raft term and etcd's
// election lines. The scenarios check the placement after the bring-up, the
// loss of the standby with leadership on the serving node's member, and the
// loss of the witness while its member leads (the case the placement exists
// to avoid, measured with the placement held).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// placementHoldPath is agent.PlacementHoldFile in the agents' state dir.
const placementHoldPath = "/var/lib/synha/" + agent.PlacementHoldFile

// placeMinGap is the agent's least time between two placement moves
// (placeMinGap in internal/agent/etcd_placement.go).
const placeMinGap = time.Minute

// holdPlacement holds both data nodes' agents from moving etcd's leadership
// until the returned function runs (or an hour after the hold was written).
func (c *autoCluster) holdPlacement(scenario string) (release func()) {
	for _, n := range c.e.dataNodes() {
		n.cliExecMust(svcAgent, "touch", placementHoldPath)
	}
	c.e.mon.note("%s: etcd leadership placement held", scenario)
	return func() {
		for _, n := range c.e.dataNodes() {
			r, err := n.cliExec(time.Minute, svcAgent, "rm", "-f", placementHoldPath)
			if err != nil || r.code != 0 {
				c.t().Errorf("%s: %s: could not remove the placement hold, so its agent does not place etcd's leadership "+
					"for up to an hour: %v\n%s", scenario, n, err, r)
			}
		}
		c.e.mon.note("%s: etcd leadership placement released", scenario)
	}
}

// placeLeaderOn holds the placement and makes n's etcd member the leader,
// for a scenario that needs leadership there; the returned function ends
// the hold.
func (c *autoCluster) placeLeaderOn(n *node, scenario string) (release func()) {
	release = c.holdPlacement(scenario)
	c.e.moveEtcdLeader(n)
	return release
}

// etcdMemberState is one member's answer to `etcdctl endpoint status`.
type etcdMemberState struct {
	memberID, leader, term uint64
}

// etcdStatesOn asks every member for its status from n's etcd container
// (the members that answer; etcdctl fails for the others).
func (c *autoCluster) etcdStatesOn(n *node) map[*node]etcdMemberState {
	res, _ := c.etcdStatesErr(n)
	return res
}

// etcdStatesErr is etcdStatesOn with the error of the last etcdctl call: the
// members that answered are in the map even when etcdctl failed for the
// others (it then prints their status and exits non-zero).
func (c *autoCluster) etcdStatesErr(n *node) (map[*node]etcdMemberState, error) {
	out, err := c.e.etcdctlOn(n, "endpoint", "status", "-w", "json")
	var st []struct {
		Endpoint string `json:"Endpoint"`
		Status   struct {
			Header struct {
				MemberID uint64 `json:"member_id"`
			} `json:"header"`
			Leader   uint64 `json:"leader"`
			RaftTerm uint64 `json:"raftTerm"`
		} `json:"Status"`
	}
	_ = json.Unmarshal([]byte(out), &st)
	res := map[*node]etcdMemberState{}
	for _, s := range st {
		for _, m := range c.e.nodes() {
			if strings.Contains(s.Endpoint, "//"+m.member+":") {
				res[m] = etcdMemberState{memberID: s.Status.Header.MemberID, leader: s.Status.Leader, term: s.Status.RaftTerm}
			}
		}
	}
	return res, err
}

// raftTermReads and raftTermRetryAfter bound raftTermOn's attempts: etcdctl
// asks with a 3 s dial and a 5 s command timeout, and on a loaded runner,
// right after a container was killed, the engine's by-name lookups and the
// network's name resolution can stall for longer than that (run 51520000's
// StandbySiteLostLeaderOnServing read no term after the kill and compared 0
// with 16). 6 reads 5 s apart give a stall of about a minute to pass.
const (
	raftTermReads      = 6
	raftTermRetryAfter = 5 * time.Second
)

// raftTermOn is the highest raft term the members that answer n's etcd
// container report. A read that no member answered is not a term: it is
// retried (raftTermReads times), and when it stays unreadable the scenario
// fails with that reason, instead of comparing a zero value with a term. A
// real term is never 0 (a member starts at 1 and an election raises it).
func (c *autoCluster) raftTermOn(n *node) uint64 {
	var lastErr error
	for i := 0; i < raftTermReads; i++ {
		if i > 0 {
			time.Sleep(raftTermRetryAfter)
		}
		states, err := c.etcdStatesErr(n)
		var term uint64
		for _, s := range states {
			term = max(term, s.term)
		}
		if term > 0 {
			return term
		}
		lastErr = fmt.Errorf("no member answered %s's etcdctl endpoint status (%d members listed): %w", n, len(states), err)
		c.e.logf("raft term unreadable (read %d of %d): %v", i+1, raftTermReads, lastErr)
	}
	c.t().Fatalf("the raft term cannot be read from %s's etcd after %d reads %v apart (this is the harness's read, not an election): %v",
		n, raftTermReads, raftTermRetryAfter, lastErr)
	return 0
}

// electionLines returns the raft lines of an election (or a transfer, which
// is one) in the etcd logs of nodes since t, with podman's timestamps.
func (c *autoCluster) electionLines(t time.Time, nodes ...*node) []string {
	var out []string
	for _, n := range nodes {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := n.cli(ctx, "logs", "-t", "--since", t.Format(time.RFC3339Nano), n.container(svcEtcd))
		cancel()
		for _, l := range strings.Split(r.output(), "\n") {
			for _, k := range []string{"is starting a new election", "became pre-candidate", "became candidate",
				"elected leader", "lost leader", "became leader"} {
				if strings.Contains(l, k) {
					out = append(out, n.id+": "+truncate(l, 260))
					break
				}
			}
		}
	}
	return out
}

// firstElected is the podman timestamp of the first "elected leader" line in
// lines (electionLines), zero when there is none.
func firstElected(lines []string) time.Time {
	var first time.Time
	for _, l := range lines {
		if !strings.Contains(l, "elected leader") {
			continue
		}
		_, rest, _ := strings.Cut(l, ": ")
		ts, _, _ := strings.Cut(rest, " ")
		if at, err := time.Parse(time.RFC3339Nano, ts); err == nil && (first.IsZero() || at.Before(first)) {
			first = at
		}
	}
	return first
}

// demotionsSince returns the "demoting self" lines of the data nodes'
// Patroni since t.
func (c *autoCluster) demotionsSince(t time.Time, nodes ...*node) []string {
	if len(nodes) == 0 {
		nodes = c.e.dataNodes()
	}
	var out []string
	for _, n := range nodes {
		for _, l := range strings.Split(n.logsSince(svcPostgres, t), "\n") {
			if strings.Contains(l, "demoting self") {
				out = append(out, n.id+": "+truncate(l, 200))
			}
		}
	}
	return out
}

// placementSeen is what waitPlacement saw.
type placementSeen struct {
	scenario string
	// from is the member that led when the wait began, nil when leadership
	// was in place already; to is where it is now.
	from, to *node
	at       time.Time // when it was first seen in place
	waited   time.Duration
	// moving and moved are the serving agent's log lines of the move, if it
	// logged one: the reason is on moving's, the time it took on moved's.
	lost    string // the agent's line that leadership left the member it kept it on
	moving  string
	moved   string
	failed  []wlSend
	sends   int
	demoted []string
}

// waitPlacement waits until etcd's leadership is on want's member, where
// the serving node's agent puts it (D43), and records what a move in the
// meantime cost: the workload's sends from the wait's start to 5 s after,
// and Patroni's demotions.
func (c *autoCluster) waitPlacement(scenario string, want *node, timeout time.Duration) placementSeen {
	return c.waitPlacementSince(scenario, want, timeout, time.Now(), nil)
}

// waitPlacementSince is waitPlacement for a move by hand that the caller made
// at since, to handTo's member: the window of sends and demotions starts at
// since, and the agent's log is read from since whether or not leadership is
// seen away from want's member afterwards. What leadership was on when the
// wait began is not the question: etcdctl's move-leader can return only at its
// own 5 s timeout, by when the agent has moved leadership back (CI run
// 51524433076, docker: the hand move at 06:14:48.5, the agent's move back at
// 06:14:49.1, the call's return at 06:14:54), and a wait that started there
// saw nothing to wait for. With handTo set, from is handTo when the agent's
// log since the hand move says leadership left its member or that it moved
// it, and waited runs from since to the agent's "moved" line.
func (c *autoCluster) waitPlacementSince(scenario string, want *node, timeout time.Duration, since time.Time, handTo *node) placementSeen {
	start := since
	s := placementSeen{scenario: scenario, to: want}
	first := true
	c.e.waitFor(timeout, "etcd leadership on "+want.id+"'s member (D43)", func() (bool, string) {
		leader, _, err := c.e.etcdLeader()
		if err != nil {
			return false, err.Error()
		}
		if first {
			first = false
			if leader != want && handTo == nil {
				s.from = leader
			}
		}
		if leader == want {
			s.at = time.Now()
			return true, ""
		}
		return false, "leader " + leader.id
	})
	s.waited = s.at.Sub(start)
	if s.from != nil || handTo != nil {
		time.Sleep(5 * time.Second)
		var movedAt time.Time
		for _, l := range strings.Split(c.leader.logsSince(svcAgent, start), "\n") {
			switch {
			case strings.Contains(l, "etcd leadership left the member"):
				s.lost = truncate(l, 400)
			case strings.Contains(l, "moving etcd leadership"):
				s.moving = truncate(l, 600)
			case strings.Contains(l, "etcd leadership moved"):
				s.moved = truncate(l, 300)
				ts, _, _ := strings.Cut(l, " ")
				if at, err := time.Parse(time.RFC3339Nano, ts); err == nil {
					movedAt = at
				}
			}
		}
		if handTo != nil {
			if s.lost != "" || s.moving != "" {
				s.from = handTo
			}
			if !movedAt.IsZero() {
				s.waited = movedAt.Sub(start)
			}
		}
	}
	s.sends, s.failed = c.wl.window(start, time.Now())
	s.demoted = c.demotionsSince(start)
	from := "in place already"
	switch {
	case s.from != nil:
		from = fmt.Sprintf("moved from %s's member after %v (%s)", s.from, s.waited.Round(100*time.Millisecond), orNone(s.moved))
	case handTo != nil:
		from = fmt.Sprintf("moved by hand to %s's member, and the serving agent's log since then shows no loss of leadership and no move", handTo)
	}
	c.reportf("%s: etcd leadership on %s's member: %s; %d sends, %d failed; Patroni demotions: %d", scenario, want, from,
		s.sends, len(s.failed), len(s.demoted))
	return s
}

// check fails the scenario when the move cost a send or a Patroni demotion:
// a transfer drops the proposals in flight for about two round trips, which
// etcd's clients retry within their budgets (D43).
func (s placementSeen) check(c *autoCluster) placementSeen {
	if len(s.failed) > 0 {
		c.t().Errorf("%s: %d workload sends failed while etcd's leadership was placed on %s's member:\n%s",
			s.scenario, len(s.failed), s.to, describeSends(s.failed, 10))
	}
	if len(s.demoted) > 0 {
		c.t().Errorf("%s: Patroni demoted while etcd's leadership was placed on %s's member:\n%s",
			s.scenario, s.to, strings.Join(s.demoted, "\n"))
	}
	return s
}

// nextPatroniLoop is when n's Patroni is expected to run its next HA cycle:
// a loop_wait after its last "the leader with the lock" line.
func (c *autoCluster) nextPatroniLoop(n *node, loopWait time.Duration) (time.Time, bool) {
	ctx, cancel := ctxFor(30 * time.Second)
	r, _ := n.cli(ctx, "logs", "-t", "--since", time.Now().Add(-3*loopWait).Format(time.RFC3339Nano), n.container(svcPostgres))
	cancel()
	var last time.Time
	for _, l := range strings.Split(r.output(), "\n") {
		if !strings.Contains(l, "the leader with the lock") {
			continue
		}
		ts, _, _ := strings.Cut(l, " ")
		if at, err := time.Parse(time.RFC3339Nano, ts); err == nil {
			last = at
		}
	}
	if last.IsZero() {
		return time.Time{}, false
	}
	next := last.Add(loopWait)
	for next.Before(time.Now().Add(time.Second)) {
		next = next.Add(loopWait)
	}
	return next, true
}

// --- scenarios ------------------------------------------------------------------

// etcdLeaderPlacement checks D43 after the bring-up: the serving node's
// agent puts etcd's leadership on the standby's member and says so in
// status, and when leadership is moved away by hand it moves it back, with
// no failed send and no Patroni demotion.
func (c *autoCluster) etcdLeaderPlacement() {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs")
	c.waitPlacement("EtcdLeaderPlacement", sb, 3*time.Minute).check(c)

	placed := ld.waitStatus(time.Minute, "status shows the placement", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.EtcdLeader == nil {
			return false, "no etcd leader in status"
		}
		l := r.Auto.EtcdLeader
		return l.Member == sb.id && l.Placement == "placed" && l.Target == sb.id, fmt.Sprintf("%+v", *l)
	})
	if r := ld.synha("status"); !strings.Contains(r.stdout, "leadership: "+sb.id+"'s member") || !strings.Contains(r.stdout, "; placed: ") {
		t.Fatalf("status on the serving node does not show the placement:\n%s", r)
	}
	if r := sb.synha("status"); !strings.Contains(r.stdout, "placed by the serving node") {
		t.Fatalf("status on the standby does not say the serving node places etcd's leadership:\n%s", r)
	}

	// Moved to the witness by hand: the serving node's agent moves it back.
	// The agent moves at most once per placeMinGap, so the hand move waits
	// until that has passed since the agent's last move (status's last_move,
	// to the second), and the figure is the agent's reaction (its next look,
	// every 10 s, and the transfer: 9.1 s in d43-auto4), not the rest of
	// the gap: in d43-auto5 the agent's first move fell inside the fast
	// bring-up, 23 s before the hand move, and the move back took 46.1 s.
	if last, err := time.Parse(time.RFC3339, placed.Auto.EtcdLeader.LastMove); err == nil {
		if d := time.Until(last.Add(placeMinGap + time.Second)); d > 0 {
			c.e.mon.note("EtcdLeaderPlacement: wait %v: the agent's last move was at %s, and it moves at most once per %v",
				d.Round(100*time.Millisecond), last.Local().Format("15:04:05"), placeMinGap)
			time.Sleep(d)
		}
	}
	c.e.mon.note("etcd leadership moved to %s by hand", c.w)
	tHand := time.Now()
	c.e.moveEtcdLeader(c.w)
	s := c.waitPlacementSince("EtcdLeaderPlacement", sb, 2*time.Minute, tHand, c.w).check(c)
	// The agent's own lines since the hand move: it saw leadership leave the
	// member it kept it on, moved it, and finished the move. Leadership being
	// on the standby's member again is the end state, whenever etcdctl returned.
	if s.from == nil || s.lost == "" || s.moving == "" || s.moved == "" {
		t.Errorf("EtcdLeaderPlacement: no move of the agent's seen after the hand move (from %v; loss line %q, moving line %q, moved line %q)",
			s.from, s.lost, s.moving, s.moved)
	}
	if r := ld.mustStatus(); hasWarning(r, "etcd leadership has not been where") {
		t.Errorf("EtcdLeaderPlacement: the placement warns after a move back within the minute: %s", describe(r))
	}
	c.verifyServes(ld, "EtcdLeaderPlacement", nil)
}

// etcdLeaderPlacementServing checks the other choice of
// auto.etcd.place_leader, serving, briefly: with it in the serving node's
// config, its agent (restarted to read it) moves etcd's leadership to its own
// member, and back to the standby's once the default is restored. The rest
// of the suite runs with the default.
func (c *autoCluster) etcdLeaderPlacementServing() {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	orig, err := os.ReadFile(ld.configPath())
	if err != nil {
		t.Fatal(err)
	}
	restart := func(why string) time.Time {
		c.e.mon.note("restart %s's agent: %s", ld, why)
		at := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		r, err := ld.cli(ctx, "restart", ld.container(svcAgent))
		cancel()
		if err != nil || r.code != 0 {
			t.Fatalf("%s: restart the agent: %v\n%s", ld, err, r)
		}
		ld.waitAgent()
		ld.waitAutoLeader(time.Minute, c.epoch)
		return at
	}
	restored := false
	defer func() {
		if !restored {
			if err := os.WriteFile(ld.configPath(), orig, 0o644); err != nil {
				t.Errorf("%s: restore config.yaml: %v", ld, err)
			}
		}
	}()

	ld.editConfig(func(root *yaml.Node) {
		a := yamlGet(root, "auto")
		etcd := yamlGet(a, "etcd")
		if etcd == nil {
			etcd = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			yamlSet(a, "etcd", etcd)
		}
		yamlSet(etcd, "place_leader", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: config.PlaceServing})
	})
	t0 := restart("auto.etcd.place_leader: serving")
	s := c.waitPlacement("EtcdLeaderPlacementServing", ld, 2*time.Minute).check(c)
	ld.waitStatus(time.Minute, "status shows the serving placement", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.EtcdLeader == nil {
			return false, "no etcd leader in status"
		}
		l := r.Auto.EtcdLeader
		return l.Choice == config.PlaceServing && l.Member == ld.id && l.Placement == "placed" && l.Target == ld.id, fmt.Sprintf("%+v", *l)
	})
	if r := ld.synha("status"); !strings.Contains(r.stdout, "kept on the serving node's member") {
		t.Errorf("EtcdLeaderPlacementServing: status does not show the choice:\n%s", r)
	}
	if !strings.Contains(ld.logsSince(svcAgent, t0), "etcd leadership moved") {
		t.Errorf("EtcdLeaderPlacementServing: %s's agent logged no move to its own member (from %v)", ld, s.from)
	}

	if err := os.WriteFile(ld.configPath(), orig, 0o644); err != nil {
		t.Fatal(err)
	}
	restored = true
	t1 := restart("auto.etcd.place_leader back to the default")
	c.waitPlacement("EtcdLeaderPlacementServing", sb, 2*time.Minute).check(c)
	if stops := c.e.mon.synapseStopsSince(ld, t0); len(stops) > 0 {
		t.Errorf("EtcdLeaderPlacementServing: Synapse on %s stopped at %s", ld, c.e.mon.rel(stops[0]))
	}
	c.noKills("EtcdLeaderPlacementServing", t0, ld, sb)
	c.reportf("EtcdLeaderPlacementServing: with place_leader serving, %s's agent placed etcd's leadership on its own member "+
		"(%s); with the default again, on %s's (%v after the second restart)", ld, orNone(s.moved), sb, time.Since(t1).Round(time.Second))
}

// standbySiteLostLeaderOnServing is StandbySiteLost with etcd's leadership
// on the serving node's member (held there): the standby's loss costs no
// etcd election, so nothing at all may change on the serving node.
func (c *autoCluster) standbySiteLostLeaderOnServing() {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	release := c.placeLeaderOn(ld, "StandbySiteLostLeaderOnServing")
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	term0 := c.raftTermOn(ld)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	c.e.mon.note("power cut at %s (etcd leader %s)", sb, ld)
	killed := sb.powerCut()
	from := killed.Add(-2 * time.Second)
	c.waitPatroniForgets(ld, sb)
	c.wl.waitAcked(time.Minute, time.Now(), 25, "the workload runs after the standby left the cluster view")
	ok, failed := c.wl.window(from, time.Time{})
	term1 := c.raftTermOn(ld)
	demoted := c.demotionsSince(killed, ld)
	elections := c.electionLines(killed, ld, c.w)
	if term1 != term0 || len(elections) > 0 {
		t.Errorf("StandbySiteLostLeaderOnServing: etcd held an election although its leader was the serving node's member "+
			"(term %d to %d):\n%s", term0, term1, strings.Join(elections, "\n"))
	}
	if len(failed) > 0 {
		t.Errorf("StandbySiteLostLeaderOnServing: the workload failed while the standby was down (%d succeeded):\n%s", ok, describeSends(failed, 20))
	}
	if len(demoted) > 0 {
		t.Errorf("StandbySiteLostLeaderOnServing: Patroni demoted:\n%s", strings.Join(demoted, "\n"))
	}
	if stops := c.e.mon.synapseStopsSince(ld, killed); len(stops) > 0 {
		t.Errorf("StandbySiteLostLeaderOnServing: Synapse on %s stopped at %s", ld, c.e.mon.rel(stops[0]))
	}
	c.noKills("StandbySiteLostLeaderOnServing", killed, ld)
	c.reportf("StandbySiteLostLeaderOnServing: etcd leader %s's member, raft term %d before and %d after; %d sends, %d failed; "+
		"%d Patroni demotions", ld, term0, term1, ok, len(failed), len(demoted))

	c.e.mon.note("%s boots", sb)
	back := time.Now()
	sb.boot()
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	release()
	released = true
	c.waitPlacement("StandbySiteLostLeaderOnServing", sb, 3*time.Minute).check(c)
	c.verifyServes(ld, "StandbySiteLostLeaderOnServing", nil)
	c.noKills("StandbySiteLostLeaderOnServing", back, ld, sb)
}

// waitPatroniForgets waits until ld's Patroni no longer lists gone: its
// member key lives for the lock's ttl, so at least one ttl has passed.
func (c *autoCluster) waitPatroniForgets(ld, gone *node) {
	ld.waitStatus(3*time.Minute, "Patroni no longer lists "+gone.id, func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.Patroni == nil || r.Auto.Patroni.ClusterError != "" {
			return false, "no cluster view"
		}
		for _, m := range r.Auto.Patroni.Members {
			if m.Name == gone.id {
				return false, gone.id + " still listed: " + m.State
			}
		}
		return true, ""
	})
}

// witnessLostWhileLeading is the case D43 avoids, with the placement held:
// the witness's member leads when the witness is lost, cut just before the
// serving node's Patroni renews its lock, so that its keepalive meets the
// whole leaderless time (the worst case). etcd elects a leader among the
// data nodes' members; Patroni may run out of retries and demote. It did once
// in six runs (d45-auto, 2026-12-20): its requests went to its own member and
// then the standby's, both waiting for the election, and its last try to the
// lost witness's. The demoted Patroni promotes again while it still holds
// the lock, and the agent claims at the next epoch.
//
// The scenario records etcd's election time and Patroni's requests to the
// store, and checks what that path allows: at most one demotion, no watchdog
// kill, and, with the same node serving afterwards, no acknowledged message
// lost and failed sends for at most one ttl. The demoted Patroni promotes
// again only while its lock lives, at most one ttl after its last renewal
// before the cut, and the agent claims at its next tick and starts Synapse
// without a wait, since the record was its own.
func (c *autoCluster) witnessLostWhileLeading() {
	t := c.t()
	ld, w := c.leader, c.w
	ld.peer.waitAutoStandby(time.Minute, c.epoch)
	release := c.placeLeaderOn(w, "WitnessLostWhileLeading")
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	term0 := c.raftTermOn(ld)
	epoch0 := c.epoch
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	lastSeq, _ := c.lastReplicated(ld.peer)
	loopWait := ld.autoConfig().Auto.Patroni.LoopWait
	timing := "at no particular point of Patroni's cycle (its loop lines were not found)"
	if next, ok := c.nextPatroniLoop(ld, loopWait); ok {
		time.Sleep(time.Until(next.Add(-300 * time.Millisecond)))
		timing = fmt.Sprintf("%v before %s's Patroni's expected HA cycle", time.Until(next).Round(10*time.Millisecond), ld)
	}
	c.e.mon.note("power cut at %s while its etcd member leads (%s)", w, timing)
	killed := w.powerCut()
	from := killed.Add(-2 * time.Second)

	need := int(c.ttl/workloadEvery) + 10
	c.wl.waitAcked(3*time.Minute, killed, need, fmt.Sprintf("%d acknowledged sends without the witness", need))
	// Read the leader and its epoch only now: a demotion, and the claim
	// after Patroni promotes again, come seconds after the cut, and a leader
	// read right after the cut still shows the epoch from before.
	l := c.waitAnyLeader(3 * time.Minute)
	if l != ld {
		// Only the serving node's Patroni can lose the lock here, and only
		// to the standby once the lock expired; that is a failover, still
		// safe, and recorded.
		c.reportf("WitnessLostWhileLeading: %s leads afterwards at epoch %d, not %s", l, c.epoch, ld)
	}
	ok, failed := c.wl.window(from, time.Time{})
	elections := c.electionLines(killed, c.a, c.b)
	elected := firstElected(elections)
	term1 := c.raftTermOn(ld)
	demoted := c.demotionsSince(killed, c.a, c.b)
	stops := c.e.mon.synapseStopsSince(ld, killed)
	tries := c.patroniStoreTries(ld, killed)
	leaderless := "not seen"
	if !elected.IsZero() {
		leaderless = elected.Sub(killed).Round(10 * time.Millisecond).String()
	}
	c.reportf("WitnessLostWhileLeading: cut %s; etcd elected a leader %s after the cut (term %d to %d); "+
		"Patroni demotions: %d%s; Synapse stops on %s: %d; epoch %d to %d; workload %d sends, %s",
		timing, leaderless, term0, term1, len(demoted), firstOf(demoted), ld, len(stops), epoch0, c.epoch, ok, outage(failed))
	c.reportf("WitnessLostWhileLeading: %s's Patroni on the store since the cut: %s", ld, tries)
	if len(demoted) > 1 {
		t.Errorf("WitnessLostWhileLeading: %d Patroni demotions, at most 1 expected: %s", len(demoted), strings.Join(demoted, "; "))
	}
	if l == ld && len(failed) > 0 {
		if span := failed[len(failed)-1].end.Sub(failed[0].start); span > c.ttl {
			t.Errorf("WitnessLostWhileLeading: %s served again at epoch %d, but sends failed for %v, more than the lock's ttl %v: %s",
				ld, c.epoch, span.Round(time.Millisecond), c.ttl, outage(failed))
		}
	}
	lost := c.verifyServes(c.leader, "WitnessLostWhileLeading", func(s wlSend) bool { return s.via == ld.id && s.seq > lastSeq && l != ld })
	if len(lost) > 0 {
		c.reportf("WitnessLostWhileLeading: %d acknowledged messages lost in a failover", len(lost))
	}
	if l == ld {
		c.noKills("WitnessLostWhileLeading", killed, c.a, c.b)
	} else {
		// After a failover the old leader's watchdog may kill its own
		// Postgres (rule (a)); the new leader's must not.
		c.noKills("WitnessLostWhileLeading", killed, c.leader)
	}

	c.e.mon.note("%s boots", w)
	w.boot()
	w.waitQuorum(2*time.Minute, 3)
	c.leader.peer.waitAutoStandby(5*time.Minute, c.epoch)
	release()
	released = true
	c.waitPlacement("WitnessLostWhileLeading", c.leader.peer, 3*time.Minute).check(c)
}

func firstOf(lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	return " (" + lines[0] + ")"
}

// patroniStoreTries says what n's Patroni logged since t about the store, in
// order and at podman's times after t: each failed request with its server
// and error, its giving up, a demotion (begun and done) and a promotion.
func (c *autoCluster) patroniStoreTries(n *node, t time.Time) string {
	ctx, cancel := ctxFor(30 * time.Second)
	r, _ := n.cli(ctx, "logs", "-t", "--since", t.Format(time.RFC3339Nano), n.container(svcPostgres))
	cancel()
	return storeTries(strings.Split(r.output(), "\n"), t)
}

// storeTries is patroniStoreTries on log lines with podman's timestamps.
func storeTries(lines []string, t0 time.Time) string {
	var out []string
	for _, l := range lines {
		ts, rest, ok := strings.Cut(l, " ")
		if !ok {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, ts)
		if err != nil {
			continue
		}
		var what string
		switch {
		case strings.Contains(rest, "Request to server "):
			_, srv, _ := strings.Cut(rest, "Request to server ")
			srv, _, _ = strings.Cut(srv, " ")
			if u, err := url.Parse(srv); err == nil && u.Hostname() != "" {
				srv = u.Hostname()
			}
			kind := "failed"
			switch {
			case strings.Contains(rest, "ConnectTimeoutError"):
				kind = "connect timeout"
			case strings.Contains(rest, "ReadTimeoutError"):
				kind = "read timeout"
			case strings.Contains(rest, "Connection refused"):
				kind = "connection refused"
			default:
				if _, e, ok := strings.Cut(rest, " failed: "); ok {
					e, _, _ = strings.Cut(e, "(")
					kind = e
				}
			}
			what = srv + " " + kind
		case strings.Contains(rest, "Error communicating with DCS"):
			what = "gives up on the store"
		case strings.Contains(rest, "demoting self"):
			what = "demotes"
		case strings.Contains(rest, "demoted self"):
			what = "demoted"
		case strings.Contains(rest, "promoted self"):
			what = "promotes"
		default:
			continue
		}
		out = append(out, since(t0, at)+" "+what)
	}
	if len(out) == 0 {
		return "no failed request, demotion or promotion logged"
	}
	return strings.Join(out, ", ")
}

// --- planned stops and certificates (D43) ------------------------------------------

// etcdStopLines returns the lines of n's etcd log since t (with podman's
// timestamps) that show its shutdown and a leadership transfer.
func (c *autoCluster) etcdStopLines(n *node, t time.Time) []string {
	ctx, cancel := ctxFor(30 * time.Second)
	r, _ := n.cli(ctx, "logs", "-t", "--since", t.Format(time.RFC3339Nano), n.container(svcEtcd))
	cancel()
	var out []string
	for _, l := range strings.Split(r.output(), "\n") {
		for _, k := range []string{"received signal", "closing etcd server", "leadership transfer", "skipped leadership transfer",
			"closed etcd server", "stopping serving"} {
			if strings.Contains(l, k) {
				out = append(out, n.id+": "+truncate(l, 260))
				break
			}
		}
	}
	return out
}

// exitCode is the exit code of n's svc container, "?" when not known.
func (n *node) exitCode(svc string) string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", "{{.State.ExitCode}}", n.container(svc))
	if err != nil || r.code != 0 {
		return "?"
	}
	return strings.TrimSpace(r.stdout)
}

func anyContains(lines []string, s string) bool {
	for _, l := range lines {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}

// etcdLeaderRestart measures a planned restart (`compose stop`, then
// `compose start`) of the standby's etcd while its member leads etcd, as the
// standby placement (D43) leaves it, with a valid certificate: whether etcd's
// graceful stop hands leadership over before it ends, how long the stop
// takes and when another member leads, and whether the serving node's
// Patroni demotes. etcd's stop first waits for its clients' open requests,
// for up to its request timeout (5 s plus two election timeouts), and only
// then transfers leadership; the engine kills a container that has not
// stopped within its grace period (10 s unless compose sets one). A
// measurement: only a cluster that does not come back fails it.
func (c *autoCluster) etcdLeaderRestart() {
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.waitPlacement("EtcdLeaderRestart", sb, 3*time.Minute)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the restart")
	epoch0, term0 := c.epoch, c.raftTermOn(ld)

	c.e.mon.note("EtcdLeaderRestart: stop %s's etcd while its member leads", sb)
	stopAt := time.Now()
	sb.composeMust("stop", svcEtcd)
	stopTook := time.Since(stopAt)
	exit := sb.exitCode(svcEtcd)
	var after *node
	c.e.waitFor(time.Minute, "an etcd leader once the stop returned", func() (bool, string) {
		l, _, err := c.e.etcdLeader()
		if err != nil {
			return false, err.Error()
		}
		after = l
		return true, ""
	})
	lines := c.etcdStopLines(sb, stopAt.Add(-time.Second))
	elections := c.electionLines(stopAt, ld, c.w)
	elected := firstElected(elections)

	c.e.mon.note("EtcdLeaderRestart: start %s's etcd", sb)
	sb.composeMust("start", svcEtcd)
	for _, n := range c.e.nodes() {
		n.waitQuorum(2*time.Minute, 3)
	}
	l := c.waitAnyLeader(3 * time.Minute)
	c.wl.waitAcked(2*time.Minute, time.Now(), 10, "the workload runs after the restart")
	ok, failed := c.wl.window(stopAt.Add(-2*time.Second), time.Time{})
	demoted := c.demotionsSince(stopAt, c.e.dataNodes()...)
	term1 := c.raftTermOn(l)

	handover := "none logged"
	switch {
	case anyContains(lines, "leadership transfer finished"):
		handover = "transferred"
	case anyContains(lines, "leadership transfer failed"):
		handover = "transfer failed"
	case anyContains(lines, "skipped leadership transfer"):
		handover = "skipped"
	}
	leaderAfter := "?"
	if after != nil {
		leaderAfter = after.id
	}
	electedAt := "not seen"
	if !elected.IsZero() {
		electedAt = elected.Sub(stopAt).Round(10*time.Millisecond).String() + " after the stop began"
	}
	c.reportf("EtcdLeaderRestart: MEASURE `compose stop etcd` on %s took %v (exit code %s); hand-over: %s; then %s's member led, "+
		"first elected %s; raft term %d to %d; Patroni demotions: %d%s; epoch %d to %d, leader %s; workload %d sends, %s",
		sb, stopTook.Round(10*time.Millisecond), exit, handover, leaderAfter, electedAt, term0, term1, len(demoted), firstOf(demoted),
		epoch0, c.epoch, l, ok, outage(failed))
	for _, s := range append(lines, elections...) {
		c.e.logf("EtcdLeaderRestart: %s", s)
	}
	c.waitPlacement("EtcdLeaderRestart", c.leader.peer, 3*time.Minute)
}

// expiredEtcdLeader puts an expired certificate on the standby while its
// member leads etcd (no 20-day step first, so that the placement meets the
// expired leader): this node's connections refuse that member, and the
// serving node's agent moves leadership to its own member over a connection
// that accepts the expired certificate (MoveLeaderPastExpiry), before the
// lease renewals that the members pass to the leader fail long enough for
// Patroni to demote. The standby's etcd keeps the connections it had and is
// not restarted; its original certificate is put back at the end.
func (c *autoCluster) expiredEtcdLeader() {
	t := c.t()
	issuer := c.a
	if !issuer.fileExists("/etc/synha/auto/" + auto.FileCAKey) {
		t.Fatalf("ExpiredEtcdLeader: %s has no %s", issuer, auto.FileCAKey)
	}
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.waitPlacement("ExpiredEtcdLeader", sb, 3*time.Minute)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the certificate expires")
	restore := c.saveCerts(sb)
	restored := false
	defer func() {
		if !restored {
			restore()
		}
	}()
	epoch0, term0 := c.epoch, c.raftTermOn(ld)

	c.e.mon.note("ExpiredEtcdLeader: %s's certificate has expired while its etcd member leads", sb)
	at := time.Now()
	c.issueCert(issuer, sb, at.Add(-48*time.Hour), at.Add(-time.Hour))
	s := c.waitPlacement("ExpiredEtcdLeader", ld, time.Minute)
	// The time is the agent's: the first look of waitPlacement goes through
	// etcdctl, which waits on the expired member's endpoint, and may already
	// find the move done.
	took, measured := s.at.Sub(at), "the test's first look at the leader, an upper bound"
	logs := ld.logsSince(svcAgent, at.Add(-time.Second))
	past := false
	var moving, moved string
	for _, l := range strings.Split(logs, "\n") {
		if !strings.Contains(l, "past_expiry=true") && !strings.Contains(l, `"past_expiry":true`) {
			continue
		}
		switch {
		case strings.Contains(l, "moving etcd leadership") && moving == "":
			moving = l
		case strings.Contains(l, "etcd leadership moved") && moved == "":
			moved, past = l, true
			if mt, ok := logLineTime(l); ok {
				took, measured = mt.Sub(at), "the agent's log"
			}
		}
	}
	if !past {
		t.Errorf("ExpiredEtcdLeader: %s's agent logged no move past expiry; its etcd leadership lines:\n%s", ld,
			strings.Join(grepLines(logs, "etcd leadership"), "\n"))
	}
	term1 := c.raftTermOn(ld)
	demoted := c.demotionsSince(at, c.e.dataNodes()...)
	ok, failed := c.wl.window(at.Add(-2*time.Second), time.Now().Add(5*time.Second))
	c.reportf("ExpiredEtcdLeader: MEASURE leadership left %s's member %v after its certificate expired (from %s; agent: %s | %s); "+
		"raft term %d to %d; Patroni demotions: %d%s; workload %d sends, %s", sb, took.Round(100*time.Millisecond), measured,
		orNone(truncate(moving, 400)), orNone(truncate(moved, 300)), term0, term1, len(demoted), firstOf(demoted), ok, outage(failed))
	if len(demoted) > 0 || c.leaderEpoch(ld) != epoch0 {
		t.Errorf("ExpiredEtcdLeader: the expired leader cost a demotion or the epoch (%d to %d):\n%s", epoch0, c.leaderEpoch(ld),
			strings.Join(demoted, "\n"))
	}

	c.e.mon.note("ExpiredEtcdLeader: %s's original certificate back", sb)
	restore()
	restored = true
	for _, n := range c.e.nodes() {
		n.waitQuorum(2*time.Minute, 3)
	}
	c.waitPlacement("ExpiredEtcdLeader", sb, 3*time.Minute).check(c)
	c.noKills("ExpiredEtcdLeader", at, ld)
}

// leaderEpoch is n's epoch as its status reports it.
func (c *autoCluster) leaderEpoch(n *node) uint64 { return n.mustStatus().Node.Epoch }

// grepLines returns the lines of s that contain sub.
func grepLines(s, sub string) []string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			out = append(out, truncate(l, 300))
		}
	}
	return out
}

// saveCerts keeps n's certificate files as they are (node.crt and its etcd
// and Patroni copies) and returns the function that puts them back, renamed
// into place as synha writes them.
func (c *autoCluster) saveCerts(n *node) (restore func()) {
	t := c.t()
	dir := filepath.Join(n.dir, "config", "auto")
	saved := map[string][]byte{}
	for _, p := range []string{auto.FileCert, filepath.Join(auto.DirEtcd, auto.FileCert), filepath.Join(auto.DirPatroni, auto.DirPatroniTLS, auto.FileCert)} {
		path := filepath.Join(dir, p)
		if b, err := os.ReadFile(path); err == nil {
			saved[path] = b
		}
	}
	return func() {
		for path, b := range saved {
			tmp := path + ".e2e"
			if err := os.WriteFile(tmp, b, 0o644); err != nil {
				t.Errorf("%s: put back %s: %v", n, path, err)
				continue
			}
			if err := os.Rename(tmp, path); err != nil {
				t.Errorf("%s: put back %s: %v", n, path, err)
			}
		}
	}
}
