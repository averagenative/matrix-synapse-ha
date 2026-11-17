package agent

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// The fencing spec's scenarios, end to end through the agent.

// downLeader is a node whose state says leader at epoch 3, with Postgres a
// stopped primary and Synapse stopped, as after a reboot.
func downLeader(p *scriptPeer, policy string) nodeOpts {
	o := scripted(nodeOpts{pgPrimary: true}, leadership.RoleLeader, 3, p)
	o.configure = func(c *config.Config) { c.Fencing.OnUnconfirmedStart = policy }
	return o
}

func TestStartConfirmation(t *testing.T) {
	t.Run("peer confirms no higher epoch", func(t *testing.T) {
		for _, peer := range []api.NodeState{standbyState(3), standbyState(2)} {
			w := newWorld(t)
			p := &scriptPeer{state: peer}
			a := w.addNode("a", downLeader(p, config.UnconfirmedStayDown))
			a.mustTick(t)
			if !a.synapseRunning() {
				t.Fatalf("peer at epoch %d confirms; Synapse should start", peer.Epoch)
			}
		}
	})

	t.Run("peer reports a higher epoch", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(4)}
		a := w.addNode("a", downLeader(p, config.UnconfirmedStart))
		mark := w.mark()
		a.mustTick(t)
		ev := w.eventsSince(mark)
		assertNoEvent(t, ev, "a:synapse.start", "a:pg.start")
		if st := a.state(); st.IsLeader() || st.Epoch != 4 {
			t.Fatalf("state = %+v, want a non-leader role at epoch 4", st)
		}
		// Durably: a new process does not start it either.
		a.restart()
		a.mustTick(t)
		assertNoEvent(t, w.eventsSince(mark), "a:synapse.start")
	})

	t.Run("nothing reachable, stay-down", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{err: unreachable}
		a := w.addNode("a", downLeader(p, config.UnconfirmedStayDown))
		a.mustTick(t)
		if a.synapseRunning() {
			t.Fatal("started without confirmation under stay-down")
		}
		r := a.agent().Status(ctx)
		if r.Node.Fence.Decision != "wait" || !strings.Contains(r.Node.Fence.Reason, "waiting for confirmation") {
			t.Fatalf("fence status = %+v", r.Node.Fence)
		}
		if !hasWarning(a, wFence) || r.Healthy {
			t.Fatalf("status must say it is waiting and be unhealthy: %+v", r)
		}
		// It keeps retrying, and starts once the peer answers.
		calls := p.callCount()
		w.clock.advance(a.cfg.Fencing.PollInterval)
		a.mustTick(t)
		if p.callCount() <= calls {
			t.Fatal("the check is not retried")
		}
		p.set(standbyState(3), nil)
		w.clock.advance(a.cfg.Fencing.PollInterval)
		a.mustTick(t)
		if !a.synapseRunning() {
			t.Fatal("Synapse not started once the peer confirmed")
		}
		if hasWarning(a, wFence) {
			t.Fatal("the waiting warning should clear")
		}
	})

	t.Run("nothing reachable, start allowed", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{err: unreachable}
		a := w.addNode("a", downLeader(p, config.UnconfirmedStart))
		a.mustTick(t)
		if !a.synapseRunning() {
			t.Fatal("on_unconfirmed_start=start should start Synapse")
		}
		if !strings.Contains(a.logs.String(), "leadership was not confirmed") {
			t.Fatalf("no warning logged:\n%s", a.logs.String())
		}
		if !hasWarning(a, wFence) {
			t.Fatal("status should say leadership is unconfirmed")
		}
	})

	t.Run("a registered peer cannot be skipped by losing its registration", func(t *testing.T) {
		// Epoch 3 means a standby existed; with peer.json gone the node
		// must not treat itself as alone.
		w := newWorld(t)
		a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 3}})
		a.mustTick(t)
		if a.synapseRunning() {
			t.Fatal("a leader at epoch 3 with no peer registry started without confirmation")
		}
		if !hasWarning(a, wPeerRegistry) {
			t.Fatal("no warning about the missing peer registry")
		}
	})
}

func TestForcedStart(t *testing.T) {
	t.Run("explicit and recorded", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{err: unreachable}
		a := w.addNode("a", downLeader(p, config.UnconfirmedStayDown))
		a.mustTick(t)
		mark := w.mark()
		if _, err := a.agent().Start(ctx, StartRequest{}); !isConfirmation(err) {
			t.Fatalf("start without --force: %v", err)
		}
		if ev := w.eventsSince(mark); len(ev) != 0 {
			t.Fatalf("changed without the flag: %v", ev)
		}
		res, err := a.agent().Start(ctx, StartRequest{Force: true})
		if err != nil || !res.SynapseRunning {
			t.Fatalf("forced start: %+v %v", res, err)
		}
		logs := a.logs.String()
		for _, want := range []string{"start confirmation bypassed", `check="start confirmation"`, "role=leader", "epoch=3",
			"time=" + w.clock.now().UTC().Format("2006-01-02T15:04:05Z")} {
			if !strings.Contains(logs, want) {
				t.Errorf("log lacks %q:\n%s", want, logs)
			}
		}
		if r := a.agent().Status(ctx); !r.Node.Fence.Forced || !hasWarning(a, wOverride) {
			t.Fatalf("status must record the override: %+v", r.Node.Fence)
		}
	})
	t.Run("never overrides a higher epoch", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(4)}
		a := w.addNode("a", downLeader(p, config.UnconfirmedStayDown))
		_, err := a.agent().Start(ctx, StartRequest{Force: true})
		if err == nil || a.synapseRunning() || a.state().IsLeader() {
			t.Fatalf("forced start over a higher epoch: err %v, running %v, state %+v", err, a.synapseRunning(), a.state())
		}
	})
	t.Run("never overrides a same-epoch conflict", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(3)}
		a := w.addNode("a", downLeader(p, config.UnconfirmedStayDown))
		if _, err := a.agent().Start(ctx, StartRequest{Force: true}); err == nil || a.synapseRunning() {
			t.Fatalf("forced start over a conflict: %v", err)
		}
		if !strings.Contains(warningText(a, wFence), "conflict") {
			t.Fatal("conflict not reported")
		}
	})
}

func TestRunningLeaderKeepsServingWhenStandbyGoesOffline(t *testing.T) {
	w := newWorld(t)
	p := &scriptPeer{state: standbyState(1)}
	a := w.addNode("a", scripted(existingServer, leadership.RoleLeader, 1, p))
	a.mustTick(t)
	p.set(api.NodeState{}, unreachable)
	for range 5 {
		w.clock.advance(time.Minute)
		a.mustTick(t)
		if !a.synapseRunning() || !a.state().IsLeader() {
			t.Fatal("loss of contact with the standby stopped the leader")
		}
	}
}

func TestPromotionFence(t *testing.T) {
	t.Run("old leader reachable: demoted and stopped first", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		mark := c.w.mark()
		res, err := c.b.agent().Promote(ctx, PromoteRequest{Confirm: true})
		if err != nil || res.OldLeader != "demoted" {
			t.Fatalf("promote: %+v %v", res, err)
		}
		c.settle(t)
		ev := c.w.eventsSince(mark)
		assertOrder(t, ev, "a:state.demoting@2", "a:withdraw", "a:synapse.stop", "a:pg.stop", "b:pg.promote", "b:state.leader@2", "b:synapse.start")
		c.check(t, "b")
	})
	t.Run("old leader unreachable without confirmation", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		c.w.setPartitioned(true)
		before := c.b.state()
		mark := c.w.mark()
		_, err := c.b.agent().Promote(ctx, PromoteRequest{})
		var ce *ConfirmationRequiredError
		if !isConfirmation(err) {
			t.Fatalf("err = %v", err)
		}
		_ = errorsAs(err, &ce)
		if ce.Field != "confirm_old_leader_down" {
			t.Fatalf("field = %q", ce.Field)
		}
		for _, want := range []string{"cannot be reached", "Last contact", "epoch 2", "last successful media sync"} {
			if !strings.Contains(ce.Prompt, want) {
				t.Errorf("prompt lacks %q:\n%s", want, ce.Prompt)
			}
		}
		if ev := c.w.eventsSince(mark); len(ev) != 0 {
			t.Fatalf("changed: %v", ev)
		}
		if st := c.b.state(); st != before {
			t.Fatalf("state changed: %+v -> %+v", before, st)
		}
	})
}

func errorsAs(err error, target **ConfirmationRequiredError) bool { return errors.As(err, target) }
