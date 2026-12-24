package agent

import (
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
)

// D48 in automatic mode: a serving leader whose health probe fails once
// (HealthFailures is 3 in the world) stays announced and /leader stays 200,
// status says the probe failed and that it is still announced, and the third
// failure ends it. The role stays the leader's throughout.
func TestAutoOneFailedProbeKeepsTheAnnouncement(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	if leaderCode(a) != http.StatusOK {
		t.Fatal("a serving leader answers /leader with something other than 200")
	}
	a.unhealthy.Store(true)
	for i := 1; i <= 2; i++ {
		aw.clock.advance(time.Second)
		mark := aw.mark()
		mustAutoTick(t, a)
		if !a.traffic.isAnnounced() || leaderCode(a) != http.StatusOK || hasEvent(aw.eventsSince(mark), "a:withdraw") {
			t.Fatalf("withdrawn after %d failed probe(s)\n%s", i, strings.Join(aw.eventsSince(mark), "\n"))
		}
		r := a.agent().Status(ctx)
		want := "this node holds the leader lock; Synapse failed its last health probe (" + string(rune('0'+i)) +
			" of 3 before it is restarted); it is still announced to the traffic backend"
		if r.Healthy || !slices.Contains(r.Problems, want) || !r.Node.Synapse.Routable || r.Node.Synapse.Healthy {
			t.Fatalf("status after %d failed probe(s): healthy %v problems %q synapse %+v", i, r.Healthy, r.Problems, r.Node.Synapse)
		}
		// The peer API's view says the same thing in its own words.
		if ns := a.agent().nodeState(); ns.SynapseHealthy || ns.Healthy {
			t.Fatalf("the peer API reports a Synapse that failed its probe as healthy: %+v", ns)
		}
	}
	aw.clock.advance(time.Second)
	mark := aw.mark()
	mustAutoTick(t, a)
	if a.traffic.isAnnounced() || leaderCode(a) != http.StatusServiceUnavailable {
		t.Fatalf("still announced after the third failed probe\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	assertOrder(t, aw.eventsSince(mark), "a:withdraw")
	if r := a.agent().Status(ctx); r.Node.Role != autoRoleLeader {
		t.Fatalf("a failed probe changed the role to %q", r.Node.Role)
	}
	aw.assertNoViolations(t)
}

// The tolerance never outlives the serving lease or the machine's yes: with
// the last probe passed, or one failed, the node is withdrawn at once when
// Patroni says it no longer holds the lock, and /leader answers 503 at the
// lease's end before any tick or guard has withdrawn.
func TestAutoWithdrawsAtOnceWhenNotServingEvenAfterAPassedProbe(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	aw.clock.advance(time.Second)
	mustAutoTick(t, a) // a probe has passed, none failed
	aw.pat("a").set(func(p *fakePatroni) { p.holds, p.role, p.state = false, "replica", "running" })
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if a.traffic.isAnnounced() || leaderCode(a) != http.StatusServiceUnavailable {
		t.Fatalf("still announced after Patroni said no\n%s", strings.Join(aw.eventsCopy(), "\n"))
	}
}

func TestAutoLeaseEndAnswers503EvenWithAFailedProbeTolerated(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	a.unhealthy.Store(true)
	aw.clock.advance(time.Second)
	mustAutoTick(t, a)
	if !a.traffic.isAnnounced() {
		t.Fatal("withdrawn after one failed probe")
	}
	// No further tick: the lease runs out, and the endpoint says no at
	// once, whatever the announcement flag still says.
	aw.clock.advance(a.cfg.Auto.ServeLease)
	if leaderCode(a) != http.StatusServiceUnavailable {
		t.Fatal("/leader answers 200 after the serving lease ended")
	}
}

// A container that is stopped is withdrawn at the next tick although only
// one probe failed before and the tolerance is in play.
func TestAutoStoppedContainerIsWithdrawnAtOnce(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	a.unhealthy.Store(true)
	aw.clock.advance(time.Second)
	mustAutoTick(t, a)
	_ = a.fake.Stop(ctx, "synapse", 0)
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if a.traffic.isAnnounced() || leaderCode(a) != http.StatusServiceUnavailable {
		t.Fatal("announced although Synapse was restarted and has not answered yet")
	}
}
