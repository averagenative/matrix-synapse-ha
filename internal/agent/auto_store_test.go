package agent

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Tests of the store's identity (auto_store.go): a store that lost its data
// is held as lost until an operator acknowledges it.

// acceptStore acknowledges the store n reads now, with the other node's
// epoch floor.
func acceptStore(t *testing.T, aw *autoWorld, n *node, floor uint64) AcceptStoreResult {
	t.Helper()
	aw.etcd.mu.Lock()
	id := aw.etcd.clusterID
	aw.etcd.mu.Unlock()
	res, err := n.agent().AcceptStore(context.Background(), AcceptStoreRequest{ClusterID: strconv.FormatUint(id, 10), EpochFloor: floor})
	if err != nil {
		t.Fatalf("%s: accept the store: %v", n.id, err)
	}
	return res
}

// lostAndHeld checks that n holds the store as lost: Synapse and the
// Postgres container are down and no epoch was claimed since mark.
func lostAndHeld(t *testing.T, aw *autoWorld, n *node, mark int) {
	t.Helper()
	ev := aw.eventsSince(mark)
	switch {
	case n.agent().storeLostWhy() == "":
		t.Fatalf("%s does not hold the store as lost:\n%s", n.id, strings.Join(ev, "\n"))
	case n.synapseRunning():
		t.Fatalf("%s: Synapse runs although the store is lost", n.id)
	case n.fake.Running("synapse-postgres"):
		t.Fatalf("%s: the Postgres container runs although the store is lost:\n%s", n.id, strings.Join(ev, "\n"))
	case firstWithPrefix(ev, n.id+":epoch@") >= 0:
		t.Fatalf("%s claimed an epoch in a lost store:\n%s", n.id, strings.Join(ev, "\n"))
	}
	r := n.agent().Status(context.Background())
	if r.Healthy || len(r.Problems) == 0 || !strings.Contains(r.Problems[0], "Restore after losing etcd entirely") ||
		r.Auto == nil || r.Auto.StoreLost == "" {
		t.Fatalf("%s: status does not report the lost store: %v", n.id, r.Problems)
	}
}

// etcd comes back empty as a new cluster while Patroni runs on both nodes; one
// of them promotes itself in the race. Neither agent claims; both stop Synapse
// and the Postgres container and keep them stopped, across a restart, until
// the store is acknowledged.
func TestAutoStoreRecreatedIsHeldAsLost(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if id := a.agent().acceptedCluster(); id != 7001 {
		t.Fatalf("a confirmed cluster %d, want 7001 from its first read", id)
	}
	mark := aw.mark()
	aw.etcd.recreate(7002)
	// b's Patroni wins the race in the empty store and promotes itself.
	aw.makeReplica("a")
	aw.makeLeader("b")
	aw.ticks(t, a, 2, time.Second)
	aw.ticks(t, b, 2, time.Second)
	lostAndHeld(t, aw, a, mark)
	lostAndHeld(t, aw, b, mark)
	if aw.etcd.putCount() != 1 {
		t.Fatalf("%d writes to the store; only the first claim was expected", aw.etcd.putCount())
	}
	// Kept stopped: a container started by hand is stopped again, and an
	// agent restart does not forget.
	_ = b.fake.Start(context.Background(), "synapse-postgres")
	aw.restartAuto(b)
	aw.ticks(t, b, 2, time.Second)
	lostAndHeld(t, aw, b, mark)
	if _, err := b.agent().autoSwitchover(context.Background()); err == nil || !strings.Contains(err.Error(), "held as lost") {
		t.Fatalf("switchover in a lost store: %v", err)
	}
	// The acknowledgement: refused for another cluster ID, accepted for the
	// one etcd reports now. Postgres is the runbook's to start again.
	if _, err := b.agent().AcceptStore(context.Background(), AcceptStoreRequest{ClusterID: "7001"}); err == nil {
		t.Fatal("the old cluster's ID was accepted")
	}
	res := acceptStore(t, aw, b, 0)
	if res.WasLost == "" || !res.PostgresHeldDown || res.PreviousClusterID != "7001" || b.agent().storeLostWhy() != "" {
		t.Fatalf("acknowledgement %+v", res)
	}
	aw.ticks(t, b, 1, time.Second)
	if b.fake.Running("synapse-postgres") {
		t.Fatal("the agent started Postgres again by itself")
	}
	_ = b.fake.Start(context.Background(), "synapse-postgres")
	aw.makeLeader("b")
	servingWithin(t, aw, b, 30)
	if r := aw.etcd.record(); r.Node != "b" || r.Epoch != 2 {
		t.Fatalf("record %+v, want b at 2", r)
	}
	if r := b.agent().Status(context.Background()); r.Auto.EtcdClusterID != "7002" || r.Auto.StoreLost != "" {
		t.Fatalf("status after the acknowledgement: %+v", r.Auto)
	}
}

// One member that answers for another cluster while the others answer for
// the confirmed one does not make the store lost: its answers are not used,
// and it is reported.
func TestAutoStoreOneMemberOfAnotherCluster(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	aw.etcd.mu.Lock()
	aw.etcd.answers["a"] = 9999
	aw.etcd.memberCluster["w"] = 9999
	aw.etcd.mu.Unlock()
	aw.ticks(t, a, 2, time.Second)
	if why := a.agent().storeLostWhy(); why != "" || !hasWarning(a, wAutoStoreOther) {
		t.Fatalf("lost %q, warning %q", why, warningText(a, wAutoStoreOther))
	}
	if !a.fake.Running("synapse-postgres") {
		t.Fatal("Postgres stopped over one member of another cluster")
	}
	// The member is fixed: serving goes on, the warning goes.
	aw.etcd.mu.Lock()
	delete(aw.etcd.answers, "a")
	delete(aw.etcd.memberCluster, "w")
	aw.etcd.mu.Unlock()
	aw.ticks(t, a, 2, time.Second)
	if !a.synapseRunning() || hasWarning(a, wAutoStoreOther) {
		t.Fatalf("synapse %v, warning %q", a.synapseRunning(), warningText(a, wAutoStoreOther))
	}
}

// First bring-up learns the cluster ID; a member replaced (the cluster keeps
// its ID and data) changes nothing; a node whose state has no ID yet (an
// upgrade) learns it without a claim.
func TestAutoStoreIdentityLearntAndKept(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	if a.agent().acceptedCluster() != 7001 || a.agent().storeLostWhy() != "" {
		t.Fatalf("cluster %d, lost %q", a.agent().acceptedCluster(), a.agent().storeLostWhy())
	}
	mark := aw.mark()
	aw.etcd.setMemberDown("w", true) // `auto member replace w`: removed, re-added
	aw.ticks(t, a, 2, time.Second)
	aw.etcd.setMemberDown("w", false)
	aw.ticks(t, a, 2, time.Second)
	// An upgrade: the state file has no cluster ID.
	if err := a.agent().autoSave(func(s *autoStateDisk) { s.EtcdCluster = "" }); err != nil {
		t.Fatal(err)
	}
	aw.restartAuto(a)
	aw.ticks(t, a, 3, time.Second)
	ev := aw.eventsSince(mark)
	// The restart claims the same term again under a new nonce (rule 5).
	if a.agent().storeLostWhy() != "" || hasEvent(ev, "a:synapse.stop") || firstWithPrefix(ev, "a:epoch@2") >= 0 ||
		a.agent().acceptedCluster() != 7001 {
		t.Fatalf("lost %q, cluster %d:\n%s", a.agent().storeLostWhy(), a.agent().acceptedCluster(), strings.Join(ev, "\n"))
	}
}

// A store with the confirmed ID that holds no record although this node
// knows an epoch existed in it (restored from an empty or old backup) is
// lost as well; after the acknowledgement the claim waits a lease, since
// whoever held the record may still serve.
func TestAutoStoreWithoutTheRecordIsHeldAsLost(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	mark := aw.mark()
	aw.etcd.wipe()
	aw.etcd.setDown("a", true) // a rides on its lease
	aw.makeReplica("a")
	aw.makeLeader("b")
	aw.ticks(t, b, 2, time.Second)
	lostAndHeld(t, aw, b, mark)
	acceptStore(t, aw, b, 0) // reads the store, and claims at once
	claimAt := aw.clock.now()
	_ = b.fake.Start(context.Background(), "synapse-postgres") // the runbook starts it again
	aw.makeLeader("b")
	if r := aw.etcd.record(); r.Node != "b" {
		t.Fatalf("record %+v", r)
	}
	noStartFor(t, aw, b, 25, claimAt)
	if !b.synapseRunning() {
		t.Fatal("b not serving after the wait")
	}
}

// The acknowledgement works on a node that does not hold the store as lost,
// even before its first read: the restore and start-over procedures run it
// whatever the agent has noticed.
func TestAutoAcceptStoreBeforeAnyRead(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	res := acceptStore(t, aw, a, 5)
	if res.WasLost != "" || res.EpochFloor != 5 || a.agent().acceptedCluster() != 7001 {
		t.Fatalf("acknowledgement %+v, cluster %d", res, a.agent().acceptedCluster())
	}
	servingWithin(t, aw, a, 30)
	if r := aw.etcd.record(); r.Epoch != 6 {
		t.Fatalf("record %+v, want epoch 6 above the floor", r)
	}
}
