//go:build e2e

package e2e

// The start back-off (design D54). A Synapse that cannot come up on the
// leader is started again at growing intervals, not at every tick: the test
// kills the leader's Synapse container as soon as it runs Synapse, which the
// agent sees as a start that stopped before Synapse passed a health check, as
// with a configuration that Synapse refuses. The leader keeps the lock, its record
// and its epoch throughout, status says that the start backs off, the other
// node never starts Synapse, and once the kills stop Synapse serves again
// within the longest wait.

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

func (c *autoCluster) synapseStartBackoff() {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	c.waitClusterSettled("SynapseStartBackoff", ld, sb, 2*time.Minute)
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before Synapse is made to fail")

	// Kill the leader's Synapse whenever it runs: first the healthy one,
	// whose crash after a passed health check is started again at once, then
	// every start after it, each a failed start. Six kills: the healthy
	// Synapse and five failed starts, which the back-off spaces 5, 10, 20 and
	// 40 s apart (D54), about 80 s in all; without it the agent started
	// Synapse again at every tick.
	const kills = 6
	var (
		mu     sync.Mutex
		killed []time.Time
	)
	done := make(chan struct{})
	stop := make(chan struct{})
	t0 := time.Now()
	c.e.mon.note("kill %s's Synapse whenever it runs, %d times", ld, kills)
	go func() {
		defer close(done)
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		deadline := time.After(4 * time.Minute)
		for {
			select {
			case <-stop:
				return
			case <-deadline:
				return
			case <-tick.C:
			}
			// Once synha's start gate has let Synapse run (D33): a kill
			// before would be a refused start on the timeline.
			from, ok := c.e.mon.synapseRunningSince(ld)
			if !ok || !c.e.mon.gateAuthorised(ld, from, time.Now()) {
				continue
			}
			ctx, cancel := ctxFor(10 * time.Second)
			r, err := ld.cli(ctx, "kill", ld.container(svcSynapse))
			cancel()
			if err != nil || r.code != 0 {
				continue // it stopped meanwhile, or the engine was busy with its start
			}
			mu.Lock()
			killed = append(killed, time.Now())
			n := len(killed)
			mu.Unlock()
			if n >= kills {
				return
			}
		}
	}()
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(killed)
	}

	// After the third kill (two failed starts) the next start waits 10 s,
	// and the one after it 20 s: status shows the back-off in the Synapse
	// line, the problem and the warning.
	c.e.waitFor(time.Minute, "three kills of "+ld.id+"'s Synapse", func() (bool, string) {
		return count() >= 3, fmt.Sprintf("%d kills", count())
	})
	held := ld.waitStatus(30*time.Second, "the start backs off", func(r agent.StatusReport) (bool, string) {
		s := r.Node.Synapse
		switch {
		case s.Running || s.NextStart.IsZero():
			return false, fmt.Sprintf("running %v, next start %v", s.Running, s.NextStart)
		case s.StartFailures < 2:
			return false, fmt.Sprintf("%d failed starts", s.StartFailures)
		case !hasWarning(r, "Synapse failed to start"):
			return false, "no start back-off warning"
		case !hasProblem(r, "holds the leader lock but Synapse is not running ("):
			return false, "problems: " + strings.Join(r.Problems, "; ")
		}
		return true, ""
	})
	if r := ld.synha("status"); !strings.Contains(r.stdout, "start BACKING OFF after") {
		t.Errorf("SynapseStartBackoff: the status text does not show the back-off:\n%s", r.stdout)
	}

	select {
	case <-done:
	case <-time.After(4 * time.Minute):
	}
	close(stop)
	<-done
	stopped := time.Now()
	mu.Lock()
	at := append([]time.Time(nil), killed...)
	mu.Unlock()
	c.e.mon.note("no more kills of %s's Synapse", ld)
	if len(at) < kills {
		t.Fatalf("SynapseStartBackoff: %d kills of %s's Synapse in 4 minutes, want %d: it was not started again", len(at), ld, kills)
	}
	// The gaps between the kills of failed starts are the gaps between those
	// starts, give or take the 200 ms poll and the kill: the back-off's
	// least waits, with a second for the tick.
	var gaps []string
	for i, want := range []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second} {
		got := at[i+2].Sub(at[i+1])
		gaps = append(gaps, got.Round(100*time.Millisecond).String())
		if got < want-time.Second {
			t.Errorf("SynapseStartBackoff: start %d after the first failed one came %v after the one before, want at least %v",
				i+1, got.Round(100*time.Millisecond), want)
		}
	}

	// Serving again, under the same record and epoch, once a start succeeds:
	// at most 60 s after the last failed start, plus Synapse's boot.
	st := ld.waitAutoLeader(3*time.Minute, c.epoch)
	back := time.Now()
	ld.waitStatus(30*time.Second, "the start back-off ended", func(r agent.StatusReport) (bool, string) {
		s := r.Node.Synapse
		return s.StartFailures == 0 && s.NextStart.IsZero() && !hasWarning(r, "Synapse failed to start"),
			fmt.Sprintf("%d failed starts, next %v", s.StartFailures, s.NextStart)
	})
	if s := c.e.mon.synapseStartsSince(sb, t0); len(s) > 0 {
		t.Fatalf("SynapseStartBackoff: %s started Synapse at %s: no handover is due for failed starts", sb, c.e.mon.rel(s[0]))
	}
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.noKills("SynapseStartBackoff", t0, ld, sb)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs again")
	c.verifyServes(ld, "SynapseStartBackoff", func(wlSend) bool { return false })
	c.reportf("SynapseStartBackoff: %s's Synapse killed %d times from %s; the failed starts %s apart (want at least 5s, 10s, 20s, 40s); "+
		"status showed %d failed starts and the next at %s; serving again at epoch %d %v after the last kill",
		ld, len(at), c.e.mon.rel(t0), strings.Join(gaps, ", "), held.Node.Synapse.StartFailures,
		held.Node.Synapse.NextStart.UTC().Format(time.RFC3339), st.Node.Epoch, back.Sub(stopped).Round(time.Second))
}

// synapseRunningSince returns when n's running Synapse container started,
// as the monitor saw it.
func (m *monitor) synapseRunningSince(n *node) (time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur := m.synapse[n.name].cur; cur != nil {
		return cur.from, true
	}
	return time.Time{}, false
}
