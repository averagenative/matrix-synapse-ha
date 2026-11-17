package agent

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// These tests fail each step of switchover and promote in turn, either as
// a step failure the operation sees (fail) or as the agent process dying at
// that step (crash), and check that:
//   - at no recorded moment do two nodes run Synapse or have a writable
//     database (the world checks this on every change);
//   - the documented recovery works: before the switchover's point of no
//     return the original leader serves again; after it, promote on either
//     node restores service; a failed promote can be retried;
//   - after recovery the other node rejoins as a streaming standby and no
//     committed transaction is missing on the final leader.

type failStep struct {
	node, op string
	// prePONR marks switchover steps before the point of no return.
	prePONR bool
	// fail, when set, produces the step failure in fail mode instead of an
	// injected fault, and returns a function that undoes it.
	fail func(c *cluster) (undo func())
}

func mode(crash bool) string {
	if crash {
		return "crash"
	}
	return "fail"
}

// synapseWontStop makes the Synapse container on n survive stop and kill.
func synapseWontStop(n *node) func(c *cluster) func() {
	return func(*cluster) func() {
		n.fake.StopIgnored["synapse"] = true
		n.fake.KillIgnored["synapse"] = true
		return func() {
			delete(n.fake.StopIgnored, "synapse")
			delete(n.fake.KillIgnored, "synapse")
		}
	}
}

// inject applies the step's failure and returns the undo function.
func (s failStep) inject(c *cluster, crash bool) func() {
	if !crash && s.fail != nil {
		return s.fail(c)
	}
	c.w.inject(s.node, s.op, crash)
	return func() {}
}

// restartCrashed restarts the agent of every node whose process died.
func (c *cluster) restartCrashed() {
	for _, n := range []*node{c.a, c.b} {
		c.w.mu.Lock()
		crashed, dead := c.w.crashed[n.id], c.w.dead[n.id]
		c.w.mu.Unlock()
		if crashed && !dead {
			n.restart()
		}
	}
}

func (c *cluster) other(n *node) *node {
	if n == c.a {
		return c.b
	}
	return c.a
}

func (c *cluster) byID(id string) *node {
	if id == "a" {
		return c.a
	}
	return c.b
}

// finish checks that leader serves with every committed transaction, and
// brings the other node back as a streaming standby, with rejoin if needed.
func (c *cluster) finish(t *testing.T, leader *node, committed []int) {
	t.Helper()
	c.settle(t)
	if st := leader.state(); st.Role != leadership.RoleLeader {
		t.Fatalf("%s should be leader, is %s at %d", leader.id, st.Role, st.Epoch)
	}
	other := c.other(leader)
	if r := other.agent().Status(ctx); other.state().Role != leadership.RoleStandby || !r.Node.Postgres.Streaming {
		if _, err := other.agent().Rejoin(ctx, RejoinRequest{Confirm: true}); err != nil {
			t.Fatalf("rejoin %s: %v", other.id, err)
		}
		c.settle(t)
	}
	expectRole(t, other, leadership.RoleStandby, leader.state().Epoch)
	expectStreaming(t, other, leader)
	c.check(t, leader.id)
	_, _, held := leader.pg.snapshot()
	if !isPrefix(committed, held) {
		t.Fatalf("committed data lost: had %v before the operation, the leader %s holds %v", committed, leader.id, held)
	}
	for _, n := range []*node{c.a, c.b} {
		if r := n.agent().Status(ctx); !r.Healthy {
			t.Fatalf("%s unhealthy after recovery: %v", n.id, r.Problems)
		}
	}
}

func TestSwitchoverFailureAtEachStep(t *testing.T) {
	steps := []failStep{
		{node: "a", op: "synapse.stop", prePONR: true},
		{node: "a", op: "sync", prePONR: true},
		{node: "a", op: "state.demote", prePONR: true},
		{node: "a", op: "pg.stop"},
		{node: "a", op: "pg.control"},
		{node: "b", op: "pg.waitreplayed"},
		{node: "b", op: "pg.promote"},
		{node: "b", op: "pg.sync"},
		{node: "b", op: "state.promote"},
		{node: "b", op: "pg.slot"},
		{node: "b", op: "respond:/v1/switchover/promote"},
		{node: "a", op: "state.observe"},
		{node: "a", op: "pg.follow"},
		{node: "a", op: "state.standby"},
	}
	for _, s := range steps {
		if s.op == "synapse.stop" {
			s.fail = func(c *cluster) func() { return synapseWontStop(c.a)(c) }
		}
		for _, crash := range []bool{false, true} {
			for _, recoverOn := range []string{"a", "b"} {
				name := fmt.Sprintf("%s:%s/%s/promote-%s", s.node, s.op, mode(crash), recoverOn)
				t.Run(name, func(t *testing.T) {
					c := newCluster(t)
					c.settle(t)
					c.w.write()
					_, _, committed := c.a.pg.snapshot()
					undo := s.inject(c, crash)

					_, err := c.a.agent().Switchover(ctx, SwitchoverRequest{})
					c.w.assertNoViolations(t)
					if s.prePONR && !crash {
						// The command itself restores service before returning.
						if err == nil || !strings.Contains(err.Error(), "aborted") {
							t.Fatalf("want an abort error, got %v", err)
						}
						if !c.a.synapseRunning() {
							t.Fatal("an aborted switchover must restart Synapse on the original leader")
						}
					}
					undo()
					c.restartCrashed()
					c.settle(t)
					c.w.assertNoViolations(t)

					switch {
					case err == nil:
						// The failure was absorbed (a retried slot, a lost
						// answer the old leader recovered from).
						if recoverOn == "b" {
							return
						}
						c.finish(t, c.b, committed)
					case s.prePONR:
						expectRole(t, c.a, leadership.RoleLeader, 1)
						expectRole(t, c.b, leadership.RoleStandby, 1)
						c.check(t, "a")
						if recoverOn == "b" {
							return
						}
						c.finish(t, c.a, committed)
					case errors.Is(err, ErrResumed):
						// The standby refused before it changed anything
						// and the old leader resumed at the next epoch.
						expectRole(t, c.a, leadership.RoleLeader, 2)
						expectRole(t, c.b, leadership.RoleStandby, 2)
						c.check(t, "a")
						if recoverOn == "b" {
							return
						}
						c.finish(t, c.a, committed)
					case errors.Is(err, ErrNoLeader) && c.b.state().Role == leadership.RoleLeader:
						// The old leader could not tell that the peer took
						// over (its answer was lost and it then crashed); it
						// serves after restarting. Status shows that, and the
						// recovery is rejoin here: promote on the stale old
						// leader is refused and does not touch the leader.
						c.check(t, "b")
						if recoverOn == "a" {
							mark := c.w.mark()
							if _, perr := c.a.agent().Promote(ctx, PromoteRequest{Confirm: true}); !isRefusal(perr) ||
								!strings.Contains(perr.Error(), "not an up-to-date replica") {
								t.Fatalf("promote on the stale old leader: %v", perr)
							}
							if ev := c.w.eventsSince(mark); len(ev) != 0 {
								t.Fatalf("a refused promote changed something: %v", ev)
							}
						} else if res, perr := c.b.agent().Promote(ctx, PromoteRequest{Confirm: true}); perr != nil || !res.NothingToDo {
							t.Fatalf("promote on the leader: %+v %v", res, perr)
						}
						c.finish(t, c.b, committed)
					case errors.Is(err, ErrNoLeader):
						c.check(t, "")
						n := c.byID(recoverOn)
						if _, perr := n.agent().Promote(ctx, PromoteRequest{Confirm: true}); perr != nil {
							t.Fatalf("recovery: promote on %s: %v (switchover error: %v)", n.id, perr, err)
						}
						c.finish(t, n, committed)
					default:
						// The peer took over; this node must rejoin.
						if c.b.state().Role != leadership.RoleLeader {
							t.Fatalf("switchover failed with %v but b is %s", err, c.b.state().Role)
						}
						if !strings.Contains(err.Error(), "rejoin") {
							t.Fatalf("the error should tell the operator to rejoin: %v", err)
						}
						if recoverOn == "b" {
							return
						}
						c.finish(t, c.b, committed)
					}
				})
			}
		}
	}
}

func TestPromoteFailureAtEachStepWithLeaderReachable(t *testing.T) {
	steps := []failStep{
		{node: "b", op: "peer.demote"},
		{node: "a", op: "state.observe"},
		{node: "a", op: "synapse.stop"},
		{node: "a", op: "pg.stop"},
		{node: "a", op: "respond:/v1/demote"},
		{node: "b", op: "pg.waitreplayed"},
		{node: "b", op: "pg.promote"},
		{node: "b", op: "pg.sync"},
		{node: "b", op: "state.promote"},
		{node: "b", op: "pg.slot"},
	}
	for _, s := range steps {
		for _, crash := range []bool{false, true} {
			for _, recoverOn := range []string{"b", "a"} {
				name := fmt.Sprintf("%s:%s/%s/recover-on-%s", s.node, s.op, mode(crash), recoverOn)
				t.Run(name, func(t *testing.T) {
					c := newCluster(t)
					c.settle(t)
					c.w.write()
					_, _, committed := c.a.pg.snapshot()
					mark := c.w.mark()
					s.inject(c, crash)

					_, err := c.b.agent().Promote(ctx, PromoteRequest{Confirm: true})
					c.w.assertNoViolations(t)
					c.restartCrashed()
					c.settle(t)
					c.w.assertNoViolations(t)

					if err == nil {
						// The old leader confirmed Synapse stopped before
						// the new one started it.
						ev := c.w.eventsSince(mark)
						assertOrder(t, ev, "a:state.demoting@2", "a:pg.stop", "b:pg.promote", "b:state.leader@2", "b:synapse.start")
						if down, up := lastIndex(ev, "a:synapse.stop", "a:synapse.kill"), lastIndex(ev, "b:synapse.start"); down < 0 || down > up {
							t.Fatalf("the old leader's Synapse was not stopped before the new one started:\n  %s", strings.Join(ev, "\n  "))
						}
						if recoverOn == "a" {
							return
						}
						c.finish(t, c.b, committed)
						return
					}
					if c.a.state().Role == leadership.RoleLeader {
						// Not fenced: the old leader serves on.
						c.check(t, "a")
						if recoverOn == "a" {
							c.finish(t, c.a, committed)
							return
						}
					} else {
						c.check(t, "")
					}
					n := c.byID(recoverOn)
					if _, perr := n.agent().Promote(ctx, PromoteRequest{Confirm: true}); perr != nil {
						t.Fatalf("recovery: promote on %s: %v (first error: %v)", n.id, perr, err)
					}
					c.finish(t, n, committed)
				})
			}
		}
	}
}

func TestPromoteFailureAtEachStepWithLeaderDown(t *testing.T) {
	steps := []failStep{
		{node: "b", op: "pg.waitreplayed"},
		{node: "b", op: "pg.promote"},
		{node: "b", op: "pg.sync"},
		{node: "b", op: "state.promote"},
		{node: "b", op: "pg.slot"},
	}
	for _, s := range steps {
		for _, crash := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s:%s/%s", s.node, s.op, mode(crash)), func(t *testing.T) {
				c := newCluster(t)
				c.settle(t)
				c.w.write()
				c.settle(t) // replicated before the leader dies
				_, _, committed := c.a.pg.snapshot()
				c.a.kill()
				s.inject(c, crash)

				_, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
				c.w.assertNoViolations(t)
				c.restartCrashed()
				c.settle(t)
				c.w.assertNoViolations(t)
				if err != nil {
					c.check(t, "")
					if _, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true}); err != nil {
						t.Fatalf("retry promote: %v", err)
					}
					c.settle(t)
				}
				if c.b.state().Role == leadership.RoleLeader && !c.b.synapseRunning() {
					// The agent restarted after the promotion and, with the
					// old leader still down, waits for start confirmation
					// (D5 rule 1). The operator's override is start --force.
					if r := c.b.agent().Status(ctx); r.Node.Fence.Decision != "wait" {
						t.Fatalf("expected the leader to be waiting for confirmation: %+v", r.Node.Fence)
					}
					c.check(t, "")
					if _, err := c.b.agent().Start(ctx, StartRequest{Force: true}); err != nil {
						t.Fatalf("start --force: %v", err)
					}
					c.settle(t)
				}
				c.check(t, "b")

				// The old leader comes back and must not serve.
				mark := c.w.mark()
				c.a.revive()
				c.settle(t)
				assertNoEvent(t, c.w.eventsSince(mark), "a:synapse.start")
				c.finish(t, c.b, committed)
			})
		}
	}
}

func lastIndex(events []string, names ...string) int {
	idx := -1
	for i, e := range events {
		for _, n := range names {
			if e == n {
				idx = i
			}
		}
	}
	return idx
}
