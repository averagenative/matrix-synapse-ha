package agent

import (
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// When the standby refuses a switchover takeover before changing anything,
// the old leader resumes by itself, and only when the standby confirms that
// it stands by at the new epoch.
func TestSwitchoverResumesWhenTheStandbyRefuses(t *testing.T) {
	t.Run("refused takeover: the old leader serves again at the next epoch", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		c.w.inject("b", "pg.waitreplayed", false)
		_, err := c.a.agent().Switchover(ctx, SwitchoverRequest{})
		if !errors.Is(err, ErrResumed) {
			t.Fatalf("switchover = %v, want a resume", err)
		}
		c.settle(t)
		expectRole(t, c.a, leadership.RoleLeader, 2)
		expectRole(t, c.b, leadership.RoleStandby, 2)
		c.check(t, "a")
		c.w.assertNoViolations(t)
	})

	// The standby must confirm before anything starts. Without its answer
	// the old leader goes back to demoting and nothing serves.
	for _, tt := range []struct{ name, node, op string }{
		{"the confirmation cannot be sent", "a", "peer.demote"},
		{"the standby's confirmation is lost", "b", "respond:/v1/demote"},
	} {
		t.Run(tt.name+": the old leader stands down", func(t *testing.T) {
			c := newCluster(t)
			c.settle(t)
			c.w.inject("b", "pg.waitreplayed", false)
			c.w.inject(tt.node, tt.op, false)
			mark := c.w.mark()
			_, err := c.a.agent().Switchover(ctx, SwitchoverRequest{})
			if !errors.Is(err, ErrNoLeader) {
				t.Fatalf("switchover = %v, want no leader", err)
			}
			expectRole(t, c.a, leadership.RoleDemoting, 2)
			if c.a.synapseRunning() {
				t.Fatal("Synapse runs on a node that stood down")
			}
			if running, _, _ := c.a.pg.snapshot(); running {
				t.Fatal("Postgres runs on a node that stood down")
			}
			assertNoEvent(t, c.w.eventsSince(mark), "b:pg.promote")
			c.settle(t)
			c.w.assertNoViolations(t)
			// The operator recovers as before.
			if _, err := c.a.agent().Promote(ctx, PromoteRequest{Confirm: true}); err != nil {
				t.Fatalf("recovery: promote on a: %v", err)
			}
			c.settle(t)
			c.check(t, "a")
		})
	}

	// The case the confirmation exists for: the peer became leader after it
	// refused (an operator promoted it). The old leader must not start
	// anything beside it.
	t.Run("the peer is leader by the time it is asked: nothing starts here", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		a := c.a.agent()
		st := a.lead.Current()
		// The old leader as it is after the point of no return.
		if _, err := a.lead.BeginDemote(); err != nil {
			t.Fatal(err)
		}
		if err := a.gate.Stop(ctx); err != nil {
			t.Fatal(err)
		}
		if err := a.postgres().Stop(ctx); err != nil {
			t.Fatal(err)
		}
		c.a.mustTick(t)
		// Meanwhile an operator promotes the standby.
		if _, err := c.b.agent().Promote(ctx, PromoteRequest{Confirm: true}); err != nil {
			t.Fatalf("promote on b: %v", err)
		}
		expectRole(t, c.b, leadership.RoleLeader, 2)

		mark := c.w.mark()
		peer, info := a.peerClient()
		noLeader := func(string, error) (SwitchoverResult, error) { return SwitchoverResult{}, ErrNoLeader }
		log := slog.New(slog.NewTextHandler(io.Discard, nil))
		_, err := a.resumeAfterRefusal(ctx, log, SwitchoverResult{}, st, info.NodeID, peer, "switchover refused by b", errors.New("refused"), noLeader)
		if !errors.Is(err, ErrNoLeader) {
			t.Fatalf("resume beside a leader = %v, want it to stand down", err)
		}
		if got := a.lead.Current().Role; got != leadership.RoleDemoting {
			t.Fatalf("the old leader is %s, want demoting", got)
		}
		assertNoEvent(t, c.w.eventsSince(mark), "a:pg.start", "a:announce@2")
		if c.a.synapseRunning() {
			t.Fatal("Synapse was started beside a leader")
		}
		expectRole(t, c.b, leadership.RoleLeader, 2)
		c.settle(t)
		c.check(t, "b")
		c.w.assertNoViolations(t)
	})
}
