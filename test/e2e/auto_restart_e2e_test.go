//go:build e2e

package e2e

// Agent restarts in automatic mode (design D32): a restart on the serving
// leader keeps Synapse running under rule 5 and claims the same term again;
// a restart during a takeover's wait does not shorten the wait (rule 3: the
// restarted agent claims again over its own earlier record, with a full
// wait).

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

var claimLine = regexp.MustCompile(`time=(\S+) .*msg="claimed the leader record".* epoch=(\d+)`)

// claimsSince are the times of the claims in n's agent log since t, by
// epoch, in log order.
func (n *node) claimsSince(t time.Time) (times []time.Time, epochs []uint64) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "logs", "--since", t.Add(-time.Second).Format(time.RFC3339), n.container(svcAgent))
	if err != nil {
		n.e.t.Fatalf("%s: agent logs: %v", n, err)
	}
	for _, line := range strings.Split(r.stdout+"\n"+r.stderr, "\n") {
		m := claimLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, m[1])
		if err != nil || at.Before(t) {
			continue
		}
		e, _ := strconv.ParseUint(m[2], 10, 64)
		times, epochs = append(times, at), append(epochs, e)
	}
	return times, epochs
}

// fullWait is the wait a claim over a record that was not released owes.
func (n *node) fullWait() time.Duration {
	return n.autoConfig().Auto.ServeLease + config.ServeLeaseSlack
}

// checkTakeoverWait fails the scenario when n's Synapse started less than a
// full wait after n's first claim since t (D32 rule 3), and reports it.
func (c *autoCluster) checkTakeoverWait(scenario string, n *node, t, synStart time.Time) {
	claims, epochs := n.claimsSince(t)
	if len(claims) == 0 {
		c.t().Fatalf("%s: no claim in %s's agent log since %s", scenario, n, t.Format(time.RFC3339))
	}
	wait, after := n.fullWait(), synStart.Sub(claims[0])
	c.reportf("%s: %s claimed epoch %d %s, and its Synapse started %v after that claim (the wait is %v); claims %v",
		scenario, n, epochs[0], since(t, claims[0]), after.Round(100*time.Millisecond), wait, epochs)
	// The log line follows the acknowledgement, from which the wait counts.
	if after < wait-500*time.Millisecond {
		c.t().Errorf("%s: %s started Synapse %v after its claim over a record that was not released; the wait is %v",
			scenario, n, after.Round(100*time.Millisecond), wait)
	}
}

// agentRestartOnLeader restarts the agent container of the serving leader.
// Synapse keeps running (D32 rule 5: the persisted lease is recent, and the
// record is claimed again under a new nonce, the same epoch); nothing is
// stopped or killed, and no acknowledged message is lost.
func (c *autoCluster) agentRestartOnLeader() {
	t := c.t()
	ld := c.leader
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the agent restart")
	ld.waitAutoLeader(time.Minute, c.epoch)
	t0 := time.Now()
	c.e.mon.note("restart %s's agent", ld)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	r, err := ld.cli(ctx, "restart", ld.container(svcAgent))
	cancel()
	if err != nil || r.code != 0 {
		t.Fatalf("%s: restart the agent: %v\n%s", ld, err, r)
	}
	restarted := time.Now()
	ld.waitAgent()
	st := ld.waitAutoLeader(time.Minute, c.epoch)
	if s := c.e.mon.synapseStopsSince(ld, t0); len(s) > 0 {
		t.Errorf("Synapse on %s stopped at %s: an agent restart under a recent lease keeps it (rule 5)", ld, c.e.mon.rel(s[0]))
	}
	if s := c.e.mon.synapseStartsSince(ld, t0); len(s) > 0 {
		t.Errorf("Synapse on %s started at %s: an agent restart must not restart it", ld, c.e.mon.rel(s[0]))
	}
	c.noKills("AgentRestartOnLeader", t0, ld, ld.peer)
	claims, epochs := ld.claimsSince(t0)
	if len(claims) == 0 || epochs[0] != c.epoch {
		t.Errorf("%s did not claim epoch %d again after the restart (claims %v)", ld, c.epoch, epochs)
	}
	if rec := c.w.mustStatus().Auto.LeaderRecord; rec == nil || rec.Node != ld.id || rec.Epoch != c.epoch || rec.Released {
		t.Fatalf("the leader record is %+v, want %s at epoch %d, not released", rec, ld.id, c.epoch)
	}
	c.assertLeaderEndpoints()
	c.verifyServes(ld, "AgentRestartOnLeader", nil)
	_, failed := c.wl.window(t0, time.Now())
	claimed := "no claim"
	if len(claims) > 0 {
		claimed = "claimed again " + since(t0, claims[0])
	}
	c.reportf("AgentRestartOnLeader: `restart` of %s's agent took %v; it %s at epoch %d; Synapse was neither stopped nor "+
		"started; no acknowledged message lost; workload: %s (the traffic endpoint is the agent's)",
		ld, restarted.Sub(t0).Round(time.Millisecond), claimed, st.Node.Epoch, outage(failed))
}

// takeoverWaitAgentRestart cuts the leader's power; the other data node
// claims over the record its lost leader did not release, and its agent is
// restarted during the wait. The restarted agent claims again over its own
// earlier record and waits in full: Synapse starts no earlier than a full
// wait after the first claim. Then the old leader boots and rejoins.
func (c *autoCluster) takeoverWaitAgentRestart() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	lastSeq, _ := c.lastReplicated(nw)
	c.e.mon.note("power cut at %s", old)
	killed := old.powerCut()
	nw.waitStatus(3*time.Minute, "claimed, and waiting for the lost leader's lease", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.Lease == nil || r.Auto.Lease.WaitLeft == "" {
			return false, "no wait"
		}
		return true, ""
	})
	c.e.mon.note("restart %s's agent during its wait", nw)
	restartAt := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	r, err := nw.cli(ctx, "restart", nw.container(svcAgent))
	cancel()
	if err != nil || r.code != 0 {
		t.Fatalf("%s: restart the agent: %v\n%s", nw, err, r)
	}
	nw.waitAgent()
	st := nw.waitAutoLeader(4*time.Minute, 0)
	c.epoch, c.leader = st.Node.Epoch, nw
	synStart, ok := first(c.e.mon.synapseStartsSince(nw, killed))
	if !ok {
		t.Fatalf("the monitor saw no start of %s's Synapse", nw)
	}
	if synStart.Before(restartAt) {
		t.Fatalf("%s started Synapse at %s, before its agent was restarted at %s: the restart was not during the wait",
			nw, c.e.mon.rel(synStart), c.e.mon.rel(restartAt))
	}
	c.checkTakeoverWait("TakeoverWaitAgentRestart", nw, killed, synStart)
	// The restarted process does not serve under the record of the process
	// before it (rule 1): it claims again over it, and that claim owes a full
	// wait of its own (rule 3), so the wait ends later than the first one did.
	again, againEpochs := nw.claimsSince(restartAt)
	if len(again) == 0 || !again[0].Before(synStart) {
		t.Fatalf("%s did not claim again after its agent restarted (claims since the restart %v)", nw, againEpochs)
	}
	if after := synStart.Sub(again[0]); after < nw.fullWait()-500*time.Millisecond {
		t.Errorf("%s started Synapse %v after the restarted agent's claim of epoch %d over its own unreleased record; the wait is %v",
			nw, after.Round(100*time.Millisecond), againEpochs[0], nw.fullWait())
	} else {
		c.reportf("TakeoverWaitAgentRestart: the restarted agent claimed epoch %d %s and its Synapse started %v after that claim",
			againEpochs[0], since(killed, again[0]), after.Round(100*time.Millisecond))
	}
	if rec := c.w.mustStatus().Auto.LeaderRecord; rec == nil || rec.Node != nw.id || rec.Epoch != c.epoch {
		t.Fatalf("the leader record is %+v, want %s at epoch %d", rec, nw.id, c.epoch)
	}
	c.assertLeaderEndpoints()
	c.noKills("TakeoverWaitAgentRestart", killed, nw)
	lost := c.verifyServes(nw, "TakeoverWaitAgentRestart", func(s wlSend) bool { return s.via == old.id && s.seq > lastSeq })
	_, failed := c.wl.window(killed, time.Now())
	c.reportf("TakeoverWaitAgentRestart: power cut at %s, %s's agent restarted %s, its Synapse started %s; %d acknowledged "+
		"messages lost (sent after the last one %s had); workload: %s",
		old, nw, since(killed, restartAt), since(killed, synStart), len(lost), nw, outage(failed))

	// The old leader returns as a replica and never starts Synapse.
	back := time.Now()
	c.e.mon.note("%s boots", old)
	old.boot()
	old.waitAutoStandby(5*time.Minute, c.epoch)
	c.w.waitStatus(2*time.Minute, "tolerance back to 1", func(r agent.StatusReport) (bool, string) {
		q := quorumOf(r)
		return q.Healthy == 3 && q.Tolerates == 1, fmt.Sprintf("quorum %+v", q)
	})
	if starts := c.e.mon.synapseStartsSince(old, back); len(starts) > 0 {
		t.Fatalf("the returned old leader %s started Synapse", old)
	}
	c.noKills("TakeoverWaitAgentRestart", back, old, nw)
	c.reportf("TakeoverWaitAgentRestart: %s is a standby again %v after it booted", old, time.Since(back).Round(time.Second))
}
