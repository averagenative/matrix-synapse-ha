package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// cluster is two nodes driven through the real peer API on loopback TCP.
type cluster struct {
	w    *world
	a, b *node
	// epochs remembers the highest epoch each node has shown.
	epochs map[string]uint64
}

var ctx = context.Background()

// newCluster adopts a running server as "a" with init, and joins "b".
func newCluster(t *testing.T) *cluster {
	t.Helper()
	return newClusterWith(t, existingServer, emptyServer)
}

func newClusterWith(t *testing.T, ao, bo nodeOpts) *cluster {
	t.Helper()
	return newClusterOn(t, newWorld(t), ao, bo)
}

// newClusterOn builds the cluster in a world the caller has configured.
func newClusterOn(t *testing.T, w *world, ao, bo nodeOpts) *cluster {
	t.Helper()
	c := &cluster{w: w, a: w.addNode("a", ao), b: w.addNode("b", bo), epochs: map[string]uint64{}}

	res, err := c.a.agent().Init(ctx, InitRequest{})
	if err != nil {
		t.Fatalf("init: %v", err)
	}
	if res.Epoch != 1 || res.Token == "" || !res.SynapseRunning {
		t.Fatalf("init result = %+v", res)
	}
	c.settle(t)
	c.check(t, "a")

	jr, err := c.b.agent().Join(ctx, JoinRequest{Peer: c.a.addr(), Token: res.Token})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if jr.Epoch != 1 || jr.Leader != "a" || !jr.Streaming {
		t.Fatalf("join result = %+v", jr)
	}
	c.settle(t)
	c.check(t, "a")
	return c
}

// settle runs reconcile ticks on every live node, past the fence poll
// interval, until nothing is left to converge.
func (c *cluster) settle(t *testing.T) {
	t.Helper()
	for range 3 {
		for _, n := range []*node{c.a, c.b} {
			if c.w.crashedNode(n.id) {
				continue
			}
			_ = n.tick(t)
		}
		c.w.clock.advance(6 * time.Second)
	}
}

// check asserts the invariant, monotonic epochs, and that exactly the named
// node serves ("" for none).
func (c *cluster) check(t *testing.T, serving string) {
	t.Helper()
	c.w.assertNoViolations(t)
	for _, n := range []*node{c.a, c.b} {
		e := n.state().Epoch
		if e < c.epochs[n.id] {
			t.Fatalf("epoch of %s went from %d to %d", n.id, c.epochs[n.id], e)
		}
		c.epochs[n.id] = e
		want := n.id == serving
		if n.synapseRunning() != want {
			t.Fatalf("Synapse running on %s = %v, want %v", n.id, n.synapseRunning(), want)
		}
	}
	took := c.w.write()
	switch {
	case serving == "" && len(took) != 0:
		t.Fatalf("writes accepted by %v with no leader", took)
	case serving != "" && (len(took) != 1 || took[0] != serving):
		t.Fatalf("writes accepted by %v, want only %s", took, serving)
	}
}

func expectRole(t *testing.T, n *node, role leadership.Role, epoch uint64) {
	t.Helper()
	if st := n.state(); st.Role != role || st.Epoch != epoch {
		t.Fatalf("%s is %s at %d, want %s at %d", n.id, st.Role, st.Epoch, role, epoch)
	}
}

// expectStreaming asserts n is a standby whose database holds everything
// the other node committed.
func expectStreaming(t *testing.T, standby, leader *node) {
	t.Helper()
	_, _, lw := leader.pg.snapshot()
	running, primary, sw := standby.pg.snapshot()
	if !running || primary {
		t.Fatalf("%s's database: running %v primary %v, want a running replica", standby.id, running, primary)
	}
	if !isPrefix(lw, sw) || len(sw) != len(lw) {
		t.Fatalf("%s holds %v, leader %s holds %v", standby.id, sw, leader.id, lw)
	}
}

func TestSimulationTwoNodeLifecycle(t *testing.T) {
	c := newCluster(t)
	a, b := c.a, c.b
	expectRole(t, a, leadership.RoleLeader, 1)
	expectRole(t, b, leadership.RoleStandby, 1)
	c.settle(t)
	expectStreaming(t, b, a)
	if r := b.agent().Status(ctx); !r.Healthy || r.Peer == nil || !r.Peer.Reachable {
		t.Fatalf("standby status: healthy %v problems %v peer %+v", r.Healthy, r.Problems, r.Peer)
	}

	// The leader pushes files to the standby.
	c.w.upload("a", "media/1")
	a.agent().SyncOnce(ctx)
	if _, ok := c.w.files["b"]["media/1"]; !ok {
		t.Fatal("media not synced to the standby")
	}

	// Switchover a -> b: no data lost, b serves at epoch 2.
	c.w.upload("a", "media/2")
	_, _, before := a.pg.snapshot()
	mark := c.w.mark()
	res, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	if err != nil {
		t.Fatalf("switchover: %v", err)
	}
	if res.Epoch != 2 || res.NewLeader != "b" {
		t.Fatalf("switchover result = %+v", res)
	}
	c.settle(t)
	ev := c.w.eventsSince(mark)
	assertOrder(t, ev, "a:withdraw", "a:synapse.stop", "a:sync", "a:state.demoting@1", "a:pg.stop",
		"b:pg.promote", "b:state.leader@2", "b:pg.slot:synha_a", "a:pg.follow", "a:state.standby@2")
	assertOrder(t, ev, "a:sync", "b:synapse.start", "b:announce@2")
	if _, ok := c.w.files["b"]["media/2"]; !ok {
		t.Fatal("media uploaded just before the switchover is missing on the new leader")
	}
	_, _, after := b.pg.snapshot()
	if !isPrefix(before, after) {
		t.Fatalf("committed data missing on the new leader: had %v, now %v", before, after)
	}
	expectRole(t, a, leadership.RoleStandby, 2)
	expectRole(t, b, leadership.RoleLeader, 2)
	c.check(t, "b")
	c.settle(t)
	expectStreaming(t, a, b)

	// And back.
	if _, err := b.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
		t.Fatalf("switchover back: %v", err)
	}
	c.settle(t)
	expectRole(t, a, leadership.RoleLeader, 3)
	expectRole(t, b, leadership.RoleStandby, 3)
	c.check(t, "a")
	c.settle(t)
	expectStreaming(t, b, a)

	// The leader's machine dies.
	_, _, lastOnA := a.pg.snapshot()
	a.kill()
	c.settle(t)
	c.check(t, "")
	expectRole(t, b, leadership.RoleStandby, 3) // never promotes on its own

	// Promote without confirmation: refused, nothing changes.
	mark = c.w.mark()
	_, err = b.agent().Promote(ctx, PromoteRequest{})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) {
		t.Fatalf("promote without confirmation: %v", err)
	}
	if ev := c.w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("an unconfirmed promote changed something: %v", ev)
	}
	expectRole(t, b, leadership.RoleStandby, 3)

	// Confirmed: b leads at 4 and serves.
	pr, err := b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	if pr.Epoch != 4 || pr.LastContact == nil || pr.OldLeader == "" {
		t.Fatalf("promote result = %+v", pr)
	}
	c.settle(t)
	expectRole(t, b, leadership.RoleLeader, 4)
	c.check(t, "b")
	_, _, onB := b.pg.snapshot()
	if !isPrefix(lastOnA, onB) {
		t.Fatalf("streaming was healthy, yet data is missing: a had %v, b has %v", lastOnA, onB)
	}

	// The old leader returns: it sees epoch 4 and never starts Synapse.
	mark = c.w.mark()
	a.revive()
	c.settle(t)
	ev = c.w.eventsSince(mark)
	assertNoEvent(t, ev, "a:synapse.start", "a:pg.start")
	assertOrder(t, ev, "a:state.demoting@4")
	expectRole(t, a, leadership.RoleDemoting, 4)
	c.check(t, "b")

	// Rejoin: confirmation first, then a is a streaming standby again.
	if _, err := a.agent().Rejoin(ctx, RejoinRequest{}); !errors.As(err, &ce) {
		t.Fatalf("rejoin without confirmation: %v", err)
	}
	rr, err := a.agent().Rejoin(ctx, RejoinRequest{Confirm: true})
	if err != nil {
		t.Fatalf("rejoin: %v", err)
	}
	if rr.Method != "rewind" || rr.Epoch != 4 {
		t.Fatalf("rejoin result = %+v", rr)
	}
	c.settle(t)
	expectRole(t, a, leadership.RoleStandby, 4)
	expectStreaming(t, a, b)
	c.check(t, "b")

	// File sync to the rejoined node resumes.
	c.w.upload("b", "media/3")
	b.agent().SyncOnce(ctx)
	if _, ok := c.w.files["a"]["media/3"]; !ok {
		t.Fatal("sync to the rejoined node did not resume")
	}
	for _, n := range []*node{a, b} {
		if r := n.agent().Status(ctx); !r.Healthy {
			t.Fatalf("%s unhealthy at the end: %v", n.id, r.Problems)
		}
	}
}

func TestSimulationPartitionAfterForcedPromotion(t *testing.T) {
	c := newCluster(t)
	a, b := c.a, c.b
	c.settle(t)

	// The link drops. The leader keeps serving.
	c.w.setPartitioned(true)
	c.settle(t)
	c.check(t, "a")

	// The operator wrongly declares the leader down and promotes b. Two
	// writers is the documented consequence until the partition heals.
	c.w.mu.Lock()
	c.w.allowDual = true
	c.w.mu.Unlock()
	if _, err := b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true}); err != nil {
		t.Fatalf("promote: %v", err)
	}
	c.settle(t)
	if !a.synapseRunning() || !b.synapseRunning() {
		t.Fatal("expected both nodes serving during the partition")
	}

	// Heal. Within the cached poll interval nothing changes; on the next
	// poll the old leader sees epoch 2 and gives up.
	_ = a.tick(t) // a fresh observation, made while still partitioned
	c.w.setPartitioned(false)
	mark := c.w.mark()
	_ = a.tick(t)
	if !a.synapseRunning() {
		t.Fatal("the cached observation should hold until the next poll")
	}
	c.w.clock.advance(a.cfg.Fencing.PollInterval)
	_ = a.tick(t)
	if a.synapseRunning() {
		t.Fatal("the old leader did not stop Synapse on its next fence poll after the partition healed")
	}
	assertOrder(t, c.w.eventsSince(mark), "a:state.demoting@2", "a:withdraw", "a:synapse.stop", "a:pg.stop")
	c.w.mu.Lock()
	c.w.allowDual = false
	c.w.mu.Unlock()
	c.settle(t)
	expectRole(t, a, leadership.RoleDemoting, 2)
	c.check(t, "b")

	// The old leader's divergent writes are discarded by rejoin.
	if _, err := a.agent().Rejoin(ctx, RejoinRequest{Confirm: true}); err != nil {
		t.Fatalf("rejoin: %v", err)
	}
	c.settle(t)
	expectRole(t, a, leadership.RoleStandby, 2)
	expectStreaming(t, a, b)
	c.check(t, "b")
}
