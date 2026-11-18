package agent

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// expectStaleRefusal asserts a promote on n is refused for not being an
// up-to-date replica, mentioning want, and that nothing changed anywhere.
func expectStaleRefusal(t *testing.T, w *world, n *node, want string) {
	t.Helper()
	mark := w.mark()
	_, err := n.agent().Promote(ctx, PromoteRequest{Confirm: true})
	if !isRefusal(err) {
		t.Fatalf("want a refusal, got %v", err)
	}
	for _, s := range []string{"not an up-to-date replica", want, "would discard the leader's newer data",
		"synha switchover", "synha rejoin", "Nothing was changed"} {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("refusal lacks %q: %v", s, err)
		}
	}
	if ev := w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("a refused promote changed something: %v", ev)
	}
}

func TestPromoteOverAReachableLeader(t *testing.T) {
	t.Run("stale demoting node refuses and the leader is never demoted", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		c.a.kill()
		if _, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true}); err != nil {
			t.Fatal(err)
		}
		c.settle(t)
		c.a.revive()
		c.settle(t)
		expectRole(t, c.a, leadership.RoleDemoting, 2)
		expectStaleRefusal(t, c.w, c.a, "Postgres is stopped here")
		expectRole(t, c.b, leadership.RoleLeader, 2)
		c.check(t, "b")
	})

	t.Run("non-streaming standby refuses", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		// The leader loses the standby's slot: the standby cannot stream.
		c.a.pg.set(func(p *fakePG) { delete(p.slots, postgres.SlotName("b")) })
		expectStaleRefusal(t, c.w, c.b, "not streaming")
		expectRole(t, c.a, leadership.RoleLeader, 1)
		c.check(t, "a")
	})

	t.Run("standby too far behind refuses", func(t *testing.T) {
		lowLimit := func(cfg *config.Config) { cfg.Replication.SwitchoverMaxLagBytes = 0x100 }
		c := newClusterWith(t, nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, configure: lowLimit},
			nodeOpts{pgEmpty: true, configure: lowLimit})
		c.settle(t)
		c.b.pg.set(func(p *fakePG) { p.hold = true })
		c.w.write()
		c.w.write()
		c.a.mustTick(t) // the leader reports its new WAL position
		expectStaleRefusal(t, c.w, c.b, "bytes behind")
		c.check(t, "a")
	})

	t.Run("unknown lag refuses", func(t *testing.T) {
		w := newWorld(t)
		// b holds the primary a streams from; a's peer reports leader
		// without a WAL position.
		b := w.addNode("b", nodeOpts{pgRunning: true, pgPrimary: true})
		st := leaderState(1)
		st.WALPosition = ""
		p := &scriptPeer{state: st}
		a := w.addNode("a", scripted(nodeOpts{pgRunning: true}, leadership.RoleStandby, 1, p))
		b.pg.set(func(q *fakePG) { q.slots[postgres.SlotName("a")] = true })
		a.pg.set(func(q *fakePG) { q.upstream, q.writes = "b", append([]int(nil), b.pg.writes...) })
		expectStaleRefusal(t, w, a, "lag is unknown")
		if len(p.demotes) != 0 {
			t.Fatal("the leader was demoted")
		}
	})

	t.Run("streaming standby within the lag limit proceeds after confirmation", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		c.w.upload("a", "media/1")
		c.a.agent().SyncOnce(ctx)
		c.a.mustTick(t)

		mark := c.w.mark()
		for _, req := range []PromoteRequest{{}, {ConfirmOldLeaderDown: true}} {
			_, err := c.b.agent().Promote(ctx, req)
			var ce *ConfirmationRequiredError
			if !errors.As(err, &ce) || ce.Field != "confirm" {
				t.Fatalf("%+v: want confirmation of the takeover, got %v", req, err)
			}
			for _, want := range []string{"healthy leader a will be stopped", "bytes of WAL behind",
				"last successful media sync (2026-", "not copied", "synha switchover",
				"stays out of service as `demoting`", "run `synha rejoin` on it"} {
				if !strings.Contains(ce.Prompt, want) {
					t.Errorf("prompt lacks %q:\n%s", want, ce.Prompt)
				}
			}
		}
		if ev := c.w.eventsSince(mark); len(ev) != 0 {
			t.Fatalf("changed before confirmation: %v", ev)
		}
		res, err := c.b.agent().Promote(ctx, PromoteRequest{Confirm: true})
		if err != nil || res.OldLeader != "demoted" || res.Epoch != 2 {
			t.Fatalf("promote: %+v %v", res, err)
		}
		c.settle(t)
		c.check(t, "b")
	})
}

func TestPromoteConfirmations(t *testing.T) {
	t.Run("sync time unknown", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		_, err := c.b.agent().Promote(ctx, PromoteRequest{})
		var ce *ConfirmationRequiredError
		if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "last successful media sync (unknown)") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("peer not leader needs confirmation", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		// The switchover fails after the standby was asked: its promotion
		// fails, which leaves no leader.
		c.w.inject("b", "pg.promote", false)
		if _, err := c.a.agent().Switchover(ctx, SwitchoverRequest{}); !errors.Is(err, ErrNoLeader) {
			t.Fatalf("switchover: %v", err)
		}
		mark := c.w.mark()
		_, err := c.b.agent().Promote(ctx, PromoteRequest{})
		var ce *ConfirmationRequiredError
		if !errors.As(err, &ce) || ce.Field != "confirm" || !strings.Contains(ce.Prompt, "is demoting at epoch 1, not leader") {
			t.Fatalf("err = %v", err)
		}
		if ev := c.w.eventsSince(mark); len(ev) != 0 {
			t.Fatalf("changed: %v", ev)
		}
		if !strings.Contains(ce.Prompt, "out of service until you run `synha rejoin`") {
			t.Fatalf("a demoting peer's prompt must say it needs rejoin:\n%s", ce.Prompt)
		}
		res, err := c.b.agent().Promote(ctx, PromoteRequest{Confirm: true})
		if err != nil {
			t.Fatal(err)
		}
		if !res.PeerNeedsRejoin {
			t.Fatal("a demoting peer needs rejoin")
		}
	})
	t.Run("old leader down: the prompt and result say it needs rejoin", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		c.a.kill()
		_, err := c.b.agent().Promote(ctx, PromoteRequest{})
		var ce *ConfirmationRequiredError
		if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "stays out of service until you run `synha rejoin`") ||
			!strings.Contains(ce.Prompt, "discards any database changes") {
			t.Fatalf("prompt = %v", err)
		}
		res, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
		if err != nil || !res.PeerNeedsRejoin {
			t.Fatalf("result = %+v, %v", res, err)
		}
	})
	t.Run("old leader down: confirming it is down is the one confirmation", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		c.a.kill()
		_, err := c.b.agent().Promote(ctx, PromoteRequest{Confirm: true})
		var ce *ConfirmationRequiredError
		if !errors.As(err, &ce) || ce.Field != "confirm_old_leader_down" {
			t.Fatalf("--yes alone must not declare the old leader down: %v", err)
		}
		if _, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true}); err != nil {
			t.Fatalf("promote: %v", err)
		}
	})
}

func TestSwitchoverTakeoverChecksTheOldLeader(t *testing.T) {
	req := api.SwitchoverPromoteRequest{FromNodeID: "a", Epoch: 1, LSN: "0/0"}
	tests := []struct {
		name  string
		setup func(c *cluster)
		want  string
	}{
		{"caller still leader", func(*cluster) {}, "has not given up leadership (role leader"},
		{"caller demoting with Synapse running", func(c *cluster) {
			if _, err := c.a.lead.Manual.BeginDemote(); err != nil {
				t.Fatal(err)
			}
		}, "synapse running true"},
		{"caller's state unreadable", func(c *cluster) { c.w.injectSticky("b", "peer.state") }, "cannot read the old leader's state"},
		{"caller's state unreadable once, and it has not given up", func(c *cluster) { c.w.inject("b", "peer.state", false) }, "has not given up leadership"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newCluster(t)
			c.settle(t)
			tt.setup(c)
			mark := c.w.mark()
			_, err := c.b.agent().SwitchoverPromote(ctx, req)
			if !isRefusal(err) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want refusal containing %q, got %v", tt.want, err)
			}
			assertNoEvent(t, c.w.eventsSince(mark), "b:pg.promote", "b:state.leader@2")
			expectRole(t, c.b, leadership.RoleStandby, 1)
			if running, primary, _ := c.b.pg.snapshot(); !running || primary {
				t.Fatal("the standby's database was touched")
			}
			c.w.assertNoViolations(t)
		})
	}
}

// A peer that misses one contact is not down: promote keeps trying for the
// declare-down window, and an operator's "it is down" does not promote a
// stale node beside a leader that answers within it.
func TestPromoteRetriesASilentPeerBeforeDeclaringItDown(t *testing.T) {
	t.Run("the peer answers within the window", func(t *testing.T) {
		w := newWorld(t)
		w.declareDown = 2 * time.Second
		c := newClusterOn(t, w, existingServer, emptyServer)
		c.settle(t)
		w.setPartitioned(true)
		go func() {
			time.Sleep(150 * time.Millisecond)
			w.setPartitioned(false)
		}()
		// b is a healthy streaming standby and a a healthy leader: with a
		// reachable leader, "it is down" confirms nothing, and promote
		// asks for the takeover confirmation instead of proceeding.
		_, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
		var need *ConfirmationRequiredError
		if !errors.As(err, &need) || need.Field != "confirm" {
			t.Fatalf("promote = %v, want the takeover confirmation", err)
		}
		expectRole(t, c.a, leadership.RoleLeader, 1)
		expectRole(t, c.b, leadership.RoleStandby, 1)
		c.check(t, "a")
	})

	t.Run("the peer stays silent for the whole window", func(t *testing.T) {
		w := newWorld(t)
		w.declareDown = 200 * time.Millisecond
		c := newClusterOn(t, w, existingServer, emptyServer)
		c.settle(t)
		c.a.kill()
		start := time.Now()
		res, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
		if err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d < 200*time.Millisecond {
			t.Errorf("promote accepted a silent peer as down after %v, before the window passed", d)
		}
		if res.OldLeader != "declared down by the operator" {
			t.Errorf("old leader = %q", res.OldLeader)
		}
		expectRole(t, c.b, leadership.RoleLeader, 2)
	})
}
