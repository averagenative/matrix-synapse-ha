//go:build e2e

package e2e

// Agent restarts in automatic mode (design D32): a restart on the serving
// leader keeps Synapse running under rule 5 and claims the same term again;
// a restart during a takeover's wait does not shorten the wait (rule 3: the
// restarted agent claims again over its own earlier record, with a full
// wait).

import (
	"context"
	"encoding/json"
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
	c.waitLeaderRecord(time.Minute, fmt.Sprintf("%s at epoch %d, not released", ld.id, c.epoch), func(rec *agent.LeaderRecordStatus) bool {
		return rec != nil && rec.Node == ld.id && rec.Epoch == c.epoch && !rec.Released
	})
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
	c.waitLeaderRecord(time.Minute, fmt.Sprintf("%s at epoch %d", nw.id, c.epoch), func(rec *agent.LeaderRecordStatus) bool {
		return rec != nil && rec.Node == nw.id && rec.Epoch == c.epoch
	})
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

// leaseSample is the serving lease file as read at a time (D39).
type leaseSample struct {
	at        time.Time
	err       string
	bootUntil float64
	notAfter  float64
}

// leaseSampler is the Python program of sampleLease's reader container: it
// prints one JSON line per read of the lease file, for at most five minutes.
const leaseSampler = `import json, time
end = time.time() + 300
while time.time() < end:
    at = time.time()
    try:
        with open("/synha-lease/lease") as f:
            print(json.dumps({"at": at, "lease": json.load(f)}), flush=True)
    except Exception as e:
        print(json.dumps({"at": at, "err": repr(e)}), flush=True)
    time.sleep(0.1)
`

// sampleLease reads n's serving lease file every 100 ms until stop is
// closed, in a throwaway container from Synapse's image that mounts the lease
// volume read-only. One container rather than an exec per read: Podman keeps
// two conmon helpers alive for five minutes after every exec, so ten execs a
// second would trip guarded-run.sh's conmon limit, and the reader goes on
// while Synapse's container is stopped.
func (n *node) sampleLease(stop <-chan struct{}) <-chan []leaseSample {
	t := n.e.t
	t.Helper()
	vol := n.volumeOf(svcSynapse, "/synha-lease")
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	img := strings.TrimSpace(n.cliMust(ctx, "inspect", "--format", "{{.Image}}", n.container(svcSynapse)).stdout)
	name := n.prefix + "lease-sampler"
	n.cliMust(ctx, "run", "-d", "--name", name, "--network", "none", "--security-opt", "label=disable",
		"-v", vol+":/synha-lease:ro", "--entrypoint", "python3", img, "-c", leaseSampler)
	out := make(chan []leaseSample, 1)
	go func() {
		<-stop
		ctx, cancel := ctxFor(2 * time.Minute)
		defer cancel()
		r, err := n.cli(ctx, "logs", name)
		_, _ = n.cli(ctx, "rm", "-f", name)
		var ss []leaseSample
		if err != nil || r.code != 0 {
			out <- []leaseSample{{at: time.Now(), err: fmt.Sprintf("logs of %s: %v %s", name, err, r.output())}}
			return
		}
		for _, line := range strings.Split(r.stdout, "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var l struct {
				At    float64 `json:"at"`
				Err   string  `json:"err"`
				Lease struct {
					BootUntil float64 `json:"boot_until"`
					NotAfter  float64 `json:"not_after"`
				} `json:"lease"`
			}
			if err := json.Unmarshal([]byte(line), &l); err != nil {
				ss = append(ss, leaseSample{at: time.Now(), err: "sampler output: " + err.Error()})
				continue
			}
			ss = append(ss, leaseSample{at: time.Unix(0, int64(l.At*1e9)), err: l.Err,
				bootUntil: l.Lease.BootUntil, notAfter: l.Lease.NotAfter})
		}
		out <- ss
	}()
	return out
}

// agentUpgradeOnLeader recreates the serving leader's agent container as the
// rolling-upgrade runbook does (`compose up -d --force-recreate synha`,
// here with the link attached before the start, as on a real host), and
// measures how long the serving lease goes unrenewed meanwhile (D39): the
// longest time between two extensions of its end, and the least time left
// before its end, when Synapse's lease watcher would stop Synapse. It
// reports whether Synapse kept running; either way the leader serves again
// at the same epoch, and nothing is killed.
func (c *autoCluster) agentUpgradeOnLeader() {
	t := c.t()
	ld := c.leader
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the agent upgrade")
	ld.waitAutoLeader(time.Minute, c.epoch)
	stop := make(chan struct{})
	samples := ld.sampleLease(stop)
	time.Sleep(3 * time.Second)
	t0 := time.Now()
	c.e.mon.note("recreate %s's agent container", ld)
	ld.recreateLinked(svcAgent)
	recreated := time.Now()
	ld.waitAgent()
	st := ld.waitAutoLeader(2*time.Minute, c.epoch)
	time.Sleep(3 * time.Second)
	close(stop)
	ss := <-samples

	// Extensions of the lease's end, and the least time left.
	var lastExt time.Time
	var longest time.Duration
	var longestFrom time.Time
	least := time.Duration(1 << 62)
	prev := 0.0
	reads, failed := 0, 0
	for _, s := range ss {
		if s.err != "" {
			failed++
			continue
		}
		reads++
		if s.bootUntil > prev+0.05 {
			if !lastExt.IsZero() && s.at.Sub(lastExt) > longest {
				longest, longestFrom = s.at.Sub(lastExt), lastExt
			}
			lastExt, prev = s.at, s.bootUntil
		}
		if left := time.Duration((s.notAfter - float64(s.at.UnixNano())/1e9) * float64(time.Second)); left < least {
			least = left
		}
	}
	stops := c.e.mon.synapseStopsSince(ld, t0.Add(-3*time.Second))
	kept := "Synapse kept running"
	if len(stops) > 0 {
		kept = "SYNAPSE WAS STOPPED at " + c.e.mon.rel(stops[0])
	}
	c.reportf("AgentUpgradeOnLeader: recreating %s's agent took %v; the serving lease's end was not extended for %v (from %s); "+
		"at its lowest %v were left before the watcher's SIGTERM (%d reads of the lease file, %d failed); %s; leader again at epoch %d",
		ld, recreated.Sub(t0).Round(time.Millisecond), longest.Round(10*time.Millisecond), since(t0, longestFrom),
		least.Round(10*time.Millisecond), reads, failed, kept, st.Node.Epoch)
	if reads == 0 {
		t.Errorf("AgentUpgradeOnLeader: the lease file could not be read: %v", ss)
	}
	if st.Node.Epoch != c.epoch {
		t.Errorf("AgentUpgradeOnLeader: %s leads at epoch %d after the upgrade, want %d", ld, st.Node.Epoch, c.epoch)
	}
	c.noKills("AgentUpgradeOnLeader", t0, ld, ld.peer)
	c.assertLeaderEndpoints()
	c.verifyServes(ld, "AgentUpgradeOnLeader", nil)
}
