//go:build e2e

package e2e

// Starts of Synapse that synha did not make (design D33). The Synapse
// container runs synha's start gate, which starts Synapse only while the
// agent's start token is valid; any other start exits with status 77 before
// Synapse runs, and the monitor records it as a refused start, never as
// Synapse running.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

// waitRefused waits until n's Synapse container has had a start refused by
// the gate since t, and checks that it is not running, that it said why (and,
// with exact, that it exited with the gate's status: not when the agent may
// have stopped it while the gate decided), and that the monitor saw no
// Synapse start.
func (c *autoCluster) waitRefused(scenario string, n *node, t time.Time, exact bool) {
	c.e.waitFor(time.Minute, n.id+"'s foreign start refused by the start gate", func() (bool, string) {
		// The monitor too has seen the last start end, and judged it.
		return len(c.e.mon.refusedSince(n, t)) > 0 && !n.running(svcSynapse) && !c.e.mon.synapseRunning(n), "not yet"
	})
	if s := c.e.mon.synapseStartsSince(n, t); len(s) > 0 {
		c.t().Fatalf("%s: Synapse on %s started at %s although synha did not start it", scenario, n, c.e.mon.rel(s[0]))
	}
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", "{{.State.ExitCode}}", n.container(svcSynapse))
	if exact && (err != nil || strings.TrimSpace(r.stdout) != fmt.Sprint(gateRefused)) {
		c.t().Fatalf("%s: %s's Synapse exited with %q, want the gate's %d: %v", scenario, n, strings.TrimSpace(r.stdout), gateRefused, err)
	}
	logs, err := n.cli(ctx, "logs", "--since", t.Add(-time.Second).Format(time.RFC3339), n.container(svcSynapse))
	if err != nil || !strings.Contains(logs.stdout+logs.stderr, "synha did not authorise this start of Synapse") {
		c.t().Fatalf("%s: %s's Synapse log does not say why the start was refused: %v\n%s", scenario, n, err, logs)
	}
}

// waitClusterSettled waits, within timeout, until the cluster is ready for a
// planned switchover: both data nodes report healthy in their status (which
// includes the peer answering), the standby streams, and the leader's view of
// Patroni lists both members, the standby streaming with a lag of at most
// 1 MiB, in two samples in a row. The scenario before OperatorStartsSynapse
// (TakeoverWaitAgentRestart) boots node-b's containers a few seconds earlier,
// and the switchover then ran while the engine's DNS and Patroni were still
// settling (CI run of PR 15, pg15: rsync "Could not resolve hostname
// site-b.e2e: Try again" 11.5 s after the boot; PR 9: Patroni's /leader did
// not answer in 2 s). It fails with a message that names what was not ready.
func (c *autoCluster) waitClusterSettled(scenario string, ld, sb *node, timeout time.Duration) {
	c.t().Helper()
	const maxLag = 1 << 20
	steady := 0
	ready := func(r agent.StatusReport) (bool, string) {
		if !r.Healthy {
			return false, "not healthy: " + strings.Join(r.Problems, "; ")
		}
		if r.Auto == nil || r.Auto.Patroni == nil {
			return false, "no Patroni status"
		}
		return true, ""
	}
	c.e.waitFor(timeout, scenario+": precondition: both nodes healthy, Patroni lists both members and the standby streams", func() (bool, string) {
		ok := false
		why := ""
		lr, _, lerr := ld.statusWithin(30 * time.Second)
		sr, _, serr := sb.statusWithin(30 * time.Second)
		switch {
		case lerr != nil:
			why = fmt.Sprintf("%s status: %v", ld, lerr)
		case serr != nil:
			why = fmt.Sprintf("%s status: %v", sb, serr)
		default:
			if good, w := ready(lr); !good {
				why = fmt.Sprintf("%s: %s", ld, w)
			} else if good, w := ready(sr); !good {
				why = fmt.Sprintf("%s: %s", sb, w)
			} else {
				seen := map[string]bool{}
				for _, m := range lr.Auto.Patroni.Members {
					seen[m.Name] = true
					if m.Name == sb.id && (m.State != "streaming" || m.LagBytes < 0 || m.LagBytes > maxLag) {
						why = fmt.Sprintf("Patroni lists %s %q, lag %d", sb, m.State, m.LagBytes)
					}
				}
				switch {
				case why != "":
				case !seen[ld.id] || !seen[sb.id]:
					why = "Patroni's cluster view does not list both members"
				default:
					ok = true
				}
			}
		}
		if !ok {
			steady = 0
			return false, why
		}
		steady++
		return steady >= 2, "settled in one sample, once more"
	})
}

// operatorStartsSynapse starts Synapse behind the agents' backs: on the
// standby; on the old leader again and again through a planned switchover,
// from the moment its Synapse stops (right after its agent deleted the
// token: what a start the engine carries out late looks like); and on the
// new leader during its takeover wait after the leader's power cut. Every
// one is refused; Synapse never runs on two nodes, the wait is not cut
// short, and nothing else changes.
func (c *autoCluster) operatorStartsSynapse() {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	c.waitClusterSettled("OperatorStartsSynapse", ld, sb, 2*time.Minute)
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the foreign starts")

	// 1. On the standby.
	t0 := time.Now()
	c.e.mon.note("compose up -d synapse on the standby %s", sb)
	sb.composeMust("up", "-d", svcSynapse)
	c.waitRefused("OperatorStartsSynapse", sb, t0, true)
	sb.waitAutoStandby(time.Minute, c.epoch)
	if s := c.e.mon.synapseStopsSince(ld, t0); len(s) > 0 {
		t.Fatalf("Synapse on the leader %s stopped at %s", ld, c.e.mon.rel(s[0]))
	}
	c.reportf("OperatorStartsSynapse: `compose up -d synapse` on the standby %s was refused by the start gate (%s); %s kept serving",
		sb, since(t0, c.e.mon.refusedSince(sb, t0)[0]), ld)

	// 2. On the old leader through a planned switchover.
	old, nw := ld, sb
	// Patroni refuses a switchover to a replica that its cluster view does
	// not list as streaming ("HTTP 412: switchover is not possible: no good
	// candidates have been found"): a CI run asked while the standby was not
	// streaming again yet after the steps before. waitAutoStandby above reads
	// the replica's own walreceiver, not Patroni's view (see
	// waitPatroniStreaming).
	nw.waitPatroniStreaming(time.Minute)
	t1 := time.Now()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var tries int
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(300 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			if _, ok := c.e.mon.synapseStoppedAt(old); !ok || c.e.mon.synapseRunning(old) {
				continue
			}
			sctx, scancel := ctxFor(10 * time.Second)
			_, _ = old.cli(sctx, "start", old.container(svcSynapse))
			scancel()
			tries++
		}
	}()
	c.e.mon.note("synha switchover on %s, with engine starts of its Synapse every 300 ms once it stops", old)
	r := old.synhaOK("switchover")
	if !strings.Contains(r.stdout, "Switched over: "+nw.id+" is leader") {
		cancel()
		wg.Wait()
		t.Fatalf("unexpected switchover output:\n%s", r)
	}
	c.epoch++
	c.leader = nw
	nw.waitAutoLeader(2*time.Minute, c.epoch)
	time.Sleep(3 * time.Second) // a few more starts with the new leader serving
	cancel()
	wg.Wait()
	refused := c.e.mon.refusedSince(old, t1)
	if tries == 0 || len(refused) == 0 {
		t.Fatalf("setup: %d engine starts of %s's Synapse, %d refusals", tries, old, len(refused))
	}
	c.waitRefused("OperatorStartsSynapse", old, t1, false)
	stop, _ := c.e.mon.synapseStoppedAt(old)
	start, ok := first(c.e.mon.synapseStartsSince(nw, t1))
	if !ok {
		t.Fatalf("the monitor saw no start of %s's Synapse", nw)
	}
	c.noKills("OperatorStartsSynapse", t1, old, nw)
	old.waitAutoStandby(5*time.Minute, c.epoch)
	c.reportf("OperatorStartsSynapse: through the switchover %d engine starts of the old leader %s's Synapse, %d refused by the gate, "+
		"none ran; its Synapse stopped %s, %s's started %s (%v later, no wait)", tries, old, len(refused), since(t1, stop), nw,
		since(t1, start), start.Sub(stop).Round(time.Millisecond))

	// 3. On the new leader during its takeover wait.
	ld, sb = c.leader, c.leader.peer
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	lastSeq, _ := c.lastReplicated(sb)
	c.e.mon.note("power cut at %s", ld)
	killed := ld.powerCut()
	sb.waitStatus(3*time.Minute, "claimed, and waiting for the lost leader's lease", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.Lease == nil || r.Auto.Lease.WaitLeft == "" {
			return false, "no wait"
		}
		return true, ""
	})
	t2 := time.Now()
	c.e.mon.note("compose up -d synapse on %s during its takeover wait", sb)
	sb.composeMust("up", "-d", svcSynapse)
	c.waitRefused("OperatorStartsSynapse", sb, t2, true)
	st := sb.waitAutoLeader(4*time.Minute, 0)
	c.epoch, c.leader = st.Node.Epoch, sb
	synStart, ok := first(c.e.mon.synapseStartsSince(sb, killed))
	if !ok {
		t.Fatalf("the monitor saw no start of %s's Synapse", sb)
	}
	c.checkTakeoverWait("OperatorStartsSynapse", sb, killed, synStart)
	c.assertLeaderEndpoints()
	c.verifyServes(sb, "OperatorStartsSynapse", func(s wlSend) bool { return s.via == ld.id && s.seq > lastSeq })
	c.noKills("OperatorStartsSynapse", killed, sb)
	c.reportf("OperatorStartsSynapse: `compose up -d synapse` on %s during its takeover wait was refused (%s after the power cut); "+
		"its Synapse started %s, after the full wait", sb, since(killed, c.e.mon.refusedSince(sb, t2)[0]), since(killed, synStart))
	back := time.Now()
	c.e.mon.note("%s boots", ld)
	ld.boot()
	ld.waitAutoStandby(5*time.Minute, c.epoch)
	c.w.waitStatus(2*time.Minute, "tolerance back to 1", func(r agent.StatusReport) (bool, string) {
		q := quorumOf(r)
		return q.Healthy == 3 && q.Tolerates == 1, fmt.Sprintf("quorum %+v", q)
	})
	if starts := c.e.mon.synapseStartsSince(ld, back); len(starts) > 0 {
		t.Fatalf("the returned old leader %s started Synapse", ld)
	}
	c.noKills("OperatorStartsSynapse", back, ld, sb)
}
