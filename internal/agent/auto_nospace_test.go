package agent

import (
	"strings"
	"testing"
	"time"
)

// Seen in the degraded suite (EtcdNoSpace, deg5): with etcd's NOSPACE alarm
// on, every write is refused, the release of the leader record among them.
// The switchover aborts before Patroni is asked, and the old leader serves
// again under the record it still holds, at the same epoch, once a read
// shows the record still its own: a new claim could not land while the alarm
// lasts. Before, the release's refusal was taken for a lost answer, the
// record stayed given up for good, and the node claimed new epochs eight
// times a second without ever serving again.
//
// No second server: the record was never released, so the other node could
// claim it only with the full wait, and Patroni was never asked to move the
// lock.
func TestAutoSwitchoverWhileEtcdRefusesWrites(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	held := aw.etcd.recordNonce()
	aw.etcd.setNoSpace(true)
	mark := aw.mark()
	tried := aw.etcd.triedWrites()

	_, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	if err == nil || !strings.Contains(err.Error(), "started here again") {
		t.Fatalf("switchover while etcd refuses writes: err = %v", err)
	}
	if n := aw.etcd.triedWrites() - tried; n > 3 {
		t.Errorf("the switchover sent %d writes while etcd refused them; a refused write is tried again after a read, not at once", n)
	}
	servingWithin(t, aw, a, 3)
	if st := a.agent().serveStatus(); st.Standing != "active" || st.Epoch != held.Epoch {
		t.Fatalf("a serves with standing %q at epoch %d, want active at epoch %d", st.Standing, st.Epoch, held.Epoch)
	}
	if r := aw.etcd.recordNonce(); r != held {
		t.Fatalf("the record changed while etcd refused writes: %+v, was %+v", r, held)
	}

	// It serves on through more than two leases while the alarm lasts:
	// reads renew the record, and no write is attempted.
	tried = aw.etcd.triedWrites()
	for i := 0; i < 40; i++ {
		aw.ticks(t, a, 1, time.Second)
		if !a.synapseRunning() {
			t.Fatalf("a stopped Synapse %ds into the alarm: %s\n%s", i+1, a.agent().serveStatus().Why,
				strings.Join(aw.eventsSince(mark), "\n"))
		}
	}
	if n := aw.etcd.triedWrites() - tried; n != 0 {
		t.Errorf("a serving node sent %d writes while it held its record", n)
	}
	ev := aw.eventsSince(mark)
	assertNoEvent(t, ev, "a:patroni.switchover:a->b", "b:synapse.start")
	if b.synapseRunning() {
		t.Fatal("b runs Synapse")
	}
	aw.assertNoViolations(t)

	// Once the alarm is cleared a switchover goes through.
	aw.etcd.setNoSpace(false)
	aw.pat("a").set(func(p *fakePatroni) {
		p.onSwitchover = func(_, _ string) {
			aw.makeReplica("a")
			aw.makeLeader("b")
		}
	})
	stop := background(t, aw, b, 10*time.Millisecond)
	res, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	stop()
	if err != nil || res.Epoch != held.Epoch+1 {
		t.Fatalf("switchover after the alarm: %+v, %v", res, err)
	}
	aw.assertNoViolations(t)
}

// What gave the record up besides the switchover is not undone by its
// resume: when the store shows Patroni's lock elsewhere by the time the
// release is refused, the old leader does not serve again.
func TestAutoSwitchoverRefusedReleaseAfterTheLockMoved(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.etcd.setNoSpace(true)
	moved := false
	aw.etcd.beforePut = func(node string) {
		if node == "a" && !moved {
			moved = true
			aw.makeReplica("a")
			aw.makeLeader("b")
		}
	}
	if _, err := a.agent().Switchover(ctx, SwitchoverRequest{}); err == nil {
		t.Fatal("the switchover succeeded although etcd refused the release")
	}
	aw.ticks(t, a, 5, time.Second)
	if a.synapseRunning() {
		t.Fatalf("a serves again after the lock moved to b: %+v", a.agent().serveStatus())
	}
	aw.assertNoViolations(t)
}

// A release whose answer was lost may still land: the resume does not serve
// under that record until the doubt is settled, which takes a new claim (a
// write on the same revision); with writes working again, the old leader
// serves at a later epoch (the claims whose answers were lost used some).
func TestAutoSwitchoverLostReleaseAnswer(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	lost := make([]string, 100)
	for i := range lost {
		lost[i] = "unknown-lost"
	}
	aw.etcd.fault("a", lost...)
	if _, err := a.agent().Switchover(ctx, SwitchoverRequest{}); err == nil {
		t.Fatal("the switchover succeeded although every release's answer was lost")
	}
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() {
		t.Fatalf("a serves under a record whose release may still land: %+v", a.agent().serveStatus())
	}
	aw.etcd.mu.Lock()
	aw.etcd.putFaults["a"] = nil
	aw.etcd.mu.Unlock()
	servingWithin(t, aw, a, 3)
	if r := aw.etcd.record(); r.Node != "a" || r.Epoch < 2 || r.Released {
		t.Fatalf("record %+v, want a at a later epoch", r)
	}
	aw.assertNoViolations(t)
}

// Against a store that answers no write (each answer lost), a run of the
// serving machine sends two writes (the second settles the first when it
// lands), not one per round: in the degraded suite such a run claimed eight
// new epochs a second, each left in doubt.
func TestAutoLostWritesBoundedPerRun(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	lost := make([]string, 4*serveRounds)
	for i := range lost {
		lost[i] = "unknown-lost"
	}
	aw.etcd.fault("a", lost...)
	tried := aw.etcd.triedWrites()
	_ = autoTick(t, a)
	if n := aw.etcd.triedWrites() - tried; n != 2 {
		t.Fatalf("one tick sent %d writes to a store that answers none, want 2", n)
	}
	if st := a.agent().serveStatus(); st.WriteInFlight {
		t.Fatalf("a write is left in flight: %+v", st)
	}
	aw.ticks(t, a, 3, time.Second)
	if n := aw.etcd.triedWrites() - tried; n > 8 {
		t.Fatalf("four ticks sent %d writes, want at most 8", n)
	}
	if st := a.agent().serveStatus(); st.Floor > 8 {
		t.Fatalf("four ticks numbered claims up to epoch %d, want at most 8", st.Floor)
	}
	aw.etcd.mu.Lock()
	aw.etcd.putFaults["a"] = nil
	aw.etcd.mu.Unlock()
	servingWithin(t, aw, a, 3)
	aw.assertNoViolations(t)
}
