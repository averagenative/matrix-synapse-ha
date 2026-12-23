package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// serving brings n, whose Patroni reports it the lock-holding primary, to
// serving: Synapse started and healthy, announced.
func serving(t *testing.T, aw *autoWorld, n *node) {
	t.Helper()
	mustAutoTick(t, n)
	aw.clock.advance(time.Second)
	mustAutoTick(t, n)
	if !n.synapseRunning() || !n.traffic.isAnnounced() {
		t.Fatalf("%s is not serving: synapse %v, announced %v\n%s", n.id, n.synapseRunning(), n.traffic.isAnnounced(),
			strings.Join(aw.eventsCopy(), "\n"))
	}
}

// servingWithin ticks n every second until it serves, at most k ticks.
func servingWithin(t *testing.T, aw *autoWorld, n *node, k int) {
	t.Helper()
	for i := 0; i < k; i++ {
		_ = autoTick(t, n)
		if n.synapseRunning() && n.traffic.isAnnounced() {
			return
		}
		aw.clock.advance(time.Second)
	}
	t.Fatalf("%s is not serving after %d ticks: synapse %v, announced %v\n%s", n.id, k, n.synapseRunning(), n.traffic.isAnnounced(),
		strings.Join(aw.eventsCopy(), "\n"))
}

// stoppedAndWithdrawn checks that both happened, before the event before
// ("" for no bound).
func stoppedAndWithdrawn(t *testing.T, ev []string, id, before string) {
	t.Helper()
	b := indexOf(ev, before)
	for _, e := range []string{id + ":withdraw", id + ":synapse.stop"} {
		if i := indexOf(ev, e); i < 0 || (b >= 0 && i > b) {
			t.Fatalf("%s missing or not before %s:\n%s", e, before, strings.Join(ev, "\n"))
		}
	}
}

func firstWithPrefix(events []string, prefix string) int {
	for i, e := range events {
		if strings.HasPrefix(e, prefix) {
			return i
		}
	}
	return -1
}

// assertManualStateUntouched checks that no manual-mode leadership
// transition happened and no manual state file was written.
func assertManualStateUntouched(t *testing.T, aw *autoWorld, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if i := firstWithPrefix(aw.eventsCopy(), id+":state."); i >= 0 {
			t.Fatalf("%s: manual-mode leadership changed: %s", id, aw.eventsCopy()[i])
		}
		if _, err := os.Stat(leadership.NewStore(aw.node(id).cfg.StateDir).Path()); !os.IsNotExist(err) {
			t.Fatalf("%s: manual-mode state file written: %v", id, err)
		}
	}
}

func TestAutoBecomesLockHoldingPrimary(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	mark := aw.mark()

	mustAutoTick(t, a)
	mustAutoTick(t, b)
	if !a.synapseRunning() {
		t.Fatal("the lock-holding primary did not start Synapse")
	}
	if a.traffic.isAnnounced() {
		t.Fatal("announced before Synapse passed a health check")
	}
	aw.clock.advance(time.Second)
	mustAutoTick(t, a)
	mustAutoTick(t, b)

	ev := aw.eventsSince(mark)
	assertOrder(t, ev, "a:epoch@1", "a:synapse.start", "a:announce@1")
	if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 1}) {
		t.Fatalf("leader record = %+v", r)
	}
	if b.synapseRunning() || hasEvent(ev, "b:synapse.start") {
		t.Fatal("the replica started Synapse")
	}
	stateOnDisk(t, a)
	s, err := loadAutoState(filepath.Join(a.cfg.StateDir, AutoStateFileName), "a")
	if err != nil || s.Serve.Epoch != 1 || s.Role != autoRoleLeader {
		t.Fatalf("auto state = %+v, %v", s, err)
	}
	assertManualStateUntouched(t, aw, "a", "b")
	aw.assertNoViolations(t)

	ra, rb := a.agent().Status(ctx), b.agent().Status(ctx)
	if !ra.Healthy || ra.Node.Role != autoRoleLeader || ra.Node.Epoch != 1 || ra.Auto == nil || !ra.Auto.Epoch.Confirmed {
		t.Fatalf("leader status: healthy %v %v %+v %+v", ra.Healthy, ra.Problems, ra.Node, ra.Auto)
	}
	if ra.Auto.LockHolder != "a" || ra.Auto.LeaderRecord == nil || ra.Auto.LeaderRecord.Node != "a" {
		t.Fatalf("leader status auto = %+v", ra.Auto)
	}
	if !rb.Healthy || rb.Node.Role != autoRoleStandby {
		t.Fatalf("standby status: %v %v %+v", rb.Healthy, rb.Problems, rb.Node)
	}
}

func TestAutoReplicaNeverRunsSynapse(t *testing.T) {
	aw := newAutoWorld(t)
	b := aw.addData("b", autoOpts{synapseRunning: true})
	mark := aw.mark()
	mustAutoTick(t, b)
	if b.synapseRunning() {
		t.Fatal("Synapse kept running on a replica")
	}
	for i := 0; i < 5; i++ {
		// Something other than the agent starts it.
		b.fake.SetRunning("synapse", true)
		aw.clock.advance(time.Second)
		mustAutoTick(t, b)
		if b.synapseRunning() {
			t.Fatalf("tick %d: Synapse kept running on a replica", i)
		}
	}
	ev := aw.eventsSince(mark)
	if hasEvent(ev, "b:synapse.start") {
		t.Fatal("the agent started Synapse on a replica")
	}
	if n := countEvent(ev, "b:synapse.stop"); n != 6 {
		t.Fatalf("Synapse stopped %d times, want 6:\n%s", n, strings.Join(ev, "\n"))
	}
	if aw.etcd.putCount() != 0 {
		t.Fatal("a replica wrote to the store")
	}
	assertManualStateUntouched(t, aw, "b")
}

func TestAutoLeadershipMovesAToB(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	mark := aw.mark()

	// Patroni on a cannot renew the lock and demotes its database; the agent
	// sees it on its next poll, stops Synapse and releases the record.
	aw.makeReplica("a")
	mustAutoTick(t, a)
	// The lock expires and b's Patroni takes it: the record is released, so
	// b starts Synapse in the same tick, without a lease wait.
	aw.makeLeader("b")
	mustAutoTick(t, b)
	aw.clock.advance(time.Second)
	mustAutoTick(t, b)
	mustAutoTick(t, a)

	ev := aw.eventsSince(mark)
	stoppedAndWithdrawn(t, ev, "a", "a:released@1")
	assertOrder(t, ev, "a:released@1", "b:epoch@2", "b:synapse.start", "b:announce@2")
	if r := aw.etcd.record(); r != (leaderRecord{Node: "b", Epoch: 2}) {
		t.Fatalf("leader record = %+v", r)
	}
	if a.synapseRunning() || !b.synapseRunning() {
		t.Fatalf("synapse a %v b %v", a.synapseRunning(), b.synapseRunning())
	}
	aw.assertNoViolations(t)
	assertManualStateUntouched(t, aw, "a", "b")
}

// TestAutoLeadershipMoveAnyInterleaving flips the lock from a to b at once and
// runs every interleaving of six ticks, with and without a failing first
// epoch write on b, and then lets b tick until it serves. The world's
// single-Synapse check stays on: b starts at once only over a record that a
// released after stopping Synapse, and otherwise waits a serving lease plus
// two seconds, by which time a has stopped. b never runs Synapse before its
// epoch write has succeeded.
func TestAutoLeadershipMoveAnyInterleaving(t *testing.T) {
	const steps = 6
	for _, fault := range []string{"", "condfail", "unknown-applied", "unknown-lost", "down"} {
		for mask := 0; mask < 1<<steps; mask++ {
			t.Run(fmt.Sprintf("%s/%06b", orDefault(fault, "none"), mask), func(t *testing.T) {
				aw := newAutoWorld(t)
				a := aw.addData("a", autoOpts{leader: true})
				b := aw.addData("b", autoOpts{})
				serving(t, aw, a)
				if fault != "" {
					aw.etcd.fault("b", fault)
				}
				mark := aw.mark()
				aw.makeReplica("a")
				aw.makeLeader("b")

				tick := func(n *node) {
					aw.clock.advance(time.Second)
					_ = autoTick(t, n)
					ev := aw.eventsSince(mark)
					if n == b && fault == "" && !b.synapseRunning() && indexOf(ev, "a:released@1") >= 0 &&
						indexOf(ev, "b:epoch@2") > indexOf(ev, "a:released@1") {
						t.Fatalf("b claimed a released record and did not start Synapse at once:\n%s", strings.Join(ev, "\n"))
					}
					if s := indexOf(ev, "b:synapse.start"); s >= 0 {
						if e := firstWithPrefix(ev, "b:epoch@"); e < 0 || e > s {
							t.Fatalf("b started Synapse before its epoch write succeeded:\n%s", strings.Join(ev, "\n"))
						}
					}
				}
				for i := 0; i < steps; i++ {
					if mask&(1<<i) != 0 {
						tick(b)
					} else {
						tick(a)
					}
				}
				tick(a)
				for i := 0; i < 25 && (!b.synapseRunning() || !b.traffic.isAnnounced()); i++ {
					tick(b)
				}

				ev := aw.eventsSince(mark)
				if !hasEvent(ev, "a:withdraw") || !hasEvent(ev, "a:synapse.stop") {
					t.Fatalf("a did not withdraw and stop Synapse:\n%s", strings.Join(ev, "\n"))
				}
				if hasEvent(ev, "a:synapse.start") {
					t.Fatalf("a started Synapse after losing the lock:\n%s", strings.Join(ev, "\n"))
				}
				want := uint64(2)
				if fault == "condfail" || fault == "unknown-lost" || fault == "down" {
					// The first write did not land; its epoch is never reused.
					want = 3
				}
				if r := aw.etcd.record(); r.Node != "b" || r.Epoch != want || r.Released {
					t.Fatalf("leader record = %+v, want b at %d\n%s", r, want, strings.Join(ev, "\n"))
				}
				if a.synapseRunning() || !b.synapseRunning() || !b.traffic.isAnnounced() || a.traffic.isAnnounced() {
					t.Fatalf("end state: a synapse %v announced %v, b synapse %v announced %v\n%s",
						a.synapseRunning(), a.traffic.isAnnounced(), b.synapseRunning(), b.traffic.isAnnounced(), strings.Join(ev, "\n"))
				}
				if !hasEvent(ev, fmt.Sprintf("b:announce@%d", want)) {
					t.Fatalf("b did not announce at epoch %d:\n%s", want, strings.Join(ev, "\n"))
				}
				aw.assertNoViolations(t)
			})
		}
	}
}

// An explicit no from Patroni stops Synapse at once (D23).
func TestAutoNotLockHoldingPrimaryStopsSynapse(t *testing.T) {
	cases := []struct {
		name string
		set  func(p *fakePatroni)
	}{
		{name: "primary without the lock", set: func(p *fakePatroni) { p.holds = false }},
		{name: "lock but not running", set: func(p *fakePatroni) { p.state = "starting" }},
		{name: "lock but replica", set: func(p *fakePatroni) { p.role = "replica" }},
		{name: "answers as another member", set: func(p *fakePatroni) { p.name = "b" }},
		{name: "another cluster", set: func(p *fakePatroni) { p.scope = "other" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			serving(t, aw, a)
			puts := aw.etcd.putCount()
			mark := aw.mark()

			aw.pat("a").set(tc.set)
			_ = autoTick(t, a)
			stoppedAndWithdrawn(t, aw.eventsSince(mark), "a", "")
			for i := 0; i < 3; i++ {
				a.fake.SetRunning("synapse", true)
				aw.clock.advance(time.Second)
				_ = autoTick(t, a)
				if a.synapseRunning() {
					t.Fatal("Synapse kept running")
				}
			}
			ev := aw.eventsSince(mark)
			if hasEvent(ev, "a:synapse.start") || a.traffic.isAnnounced() {
				t.Fatalf("serving without the lock:\n%s", strings.Join(ev, "\n"))
			}
			// The only write is the release of a's own record.
			if got := aw.etcd.putCount(); got > puts+1 || aw.etcd.record().Epoch != 1 {
				t.Fatalf("the store was written %d times, record %+v", got-puts, aw.etcd.record())
			}
			if firstWithPrefix(ev, "a:PG-MUTATION") >= 0 {
				t.Fatal("Postgres was changed")
			}
			if st := a.agent().lead.Current(); st.Role == autoRoleLeader {
				t.Fatalf("role = %s", st.Role)
			}
		})
	}
}

// No answer from Patroni is unknown, not no: Synapse keeps running while
// the store confirms the lease, and nothing is restarted (D23, finding 9).
func TestAutoPatroniUnknownRidesOnTheLease(t *testing.T) {
	cases := []struct {
		name string
		set  func(p *fakePatroni)
		slow bool
	}{
		{name: "patroni unreachable", set: func(p *fakePatroni) { p.err = errors.New("dial tcp: connection refused") }},
		{name: "status fails", set: func(p *fakePatroni) { p.statusErr = errors.New("patroni GET /leader: HTTP 502") }},
		{name: "connection reset", set: func(p *fakePatroni) { p.lockErr = errors.New("connection reset by peer") }},
		{name: "patroni hangs", set: func(p *fakePatroni) { p.hang = true }, slow: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.slow {
				old := autoQueryTimeout
				autoQueryTimeout = 50 * time.Millisecond
				t.Cleanup(func() { autoQueryTimeout = old })
			}
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			serving(t, aw, a)
			mark := aw.mark()
			aw.pat("a").set(tc.set)
			aw.ticks(t, a, 40, time.Second)
			ev := aw.eventsSince(mark)
			if !a.synapseRunning() || hasEvent(ev, "a:synapse.stop") || hasEvent(ev, "a:synapse.start") {
				t.Fatalf("a Patroni blip restarted or stopped Synapse:\n%s", strings.Join(ev, "\n"))
			}
			if !hasWarning(a, wAutoPatroni) {
				t.Fatal("no warning about Patroni")
			}
			// With the store gone too, nothing confirms the lease: Synapse
			// stops by the deadline, with no "no" from Patroni.
			aw.etcd.setDown("a", true)
			aw.ticks(t, a, 15, time.Second)
			if a.synapseRunning() || a.traffic.isAnnounced() {
				t.Fatal("Synapse kept running with neither Patroni nor the store confirming the lease")
			}
		})
	}
}

func TestAutoEpochWriteFailures(t *testing.T) {
	t.Run("another node wrote first", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		once := true
		aw.etcd.beforePut = func(node string) {
			if once {
				once = false
				val, _ := json.Marshal(leaderRecord{Node: "b", Epoch: 5})
				aw.etcd.put(leaderKey("synha"), val)
			}
		}
		mustAutoTick(t, a)
		if a.synapseRunning() {
			t.Fatal("started Synapse although the compare-and-swap failed")
		}
		if !hasWarning(a, wAutoEpoch) {
			t.Fatal("no warning about the unconfirmed epoch")
		}
		aw.clock.advance(time.Second)
		mustAutoTick(t, a)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 6}) {
			t.Fatalf("record = %+v, want a at 6 after re-reading", r)
		}
		// b's record was not released: a waits before it starts Synapse.
		if a.synapseRunning() || !hasWarning(a, wAutoWait) {
			t.Fatal("started Synapse over another node's record without waiting")
		}
		servingWithin(t, aw, a, 20)
	})
	t.Run("outcome unknown, applied", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		aw.etcd.fault("a", "unknown-applied")
		// The answer is lost; the read that follows finds the claim's nonce
		// (D32 rule 2), and the claim stands, without a second write.
		mustAutoTick(t, a)
		aw.clock.advance(time.Second)
		mustAutoTick(t, a)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 1}) || aw.etcd.putCount() != 1 {
			t.Fatalf("record = %+v after %d writes; the applied write should be found", r, aw.etcd.putCount())
		}
		if !a.synapseRunning() {
			t.Fatal("Synapse not started after the record was read back")
		}
	})
	t.Run("outcome unknown, lost", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		aw.etcd.fault("a", "unknown-lost")
		// The read after the lost answer does not show the claim; the next
		// claim, on the same revision, settles it (D32 rule 2).
		mustAutoTick(t, a)
		aw.clock.advance(time.Second)
		mustAutoTick(t, a)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 2}) || !a.synapseRunning() {
			t.Fatalf("record = %+v, synapse %v", r, a.synapseRunning())
		}
	})
	t.Run("store unreachable", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		aw.etcd.setDown("a", true)
		aw.ticks(t, a, 5, time.Second)
		if a.synapseRunning() || a.traffic.isAnnounced() {
			t.Fatal("served without a confirmed epoch")
		}
		if r := a.agent().Status(ctx); r.Healthy || r.Auto.Epoch.Confirmed {
			t.Fatalf("status healthy %v, epoch %+v", r.Healthy, r.Auto.Epoch)
		}
		aw.etcd.setDown("a", false)
		aw.ticks(t, a, 2, time.Second)
		if !a.synapseRunning() || !a.traffic.isAnnounced() {
			t.Fatal("not serving once the store was back")
		}
	})
}

// A leader whose agent cannot read the store keeps serving only to the end of
// its serving lease, although Patroni still says yes: another node may have
// claimed the record, and it waits a lease before it starts (D20).
func TestAutoLeaseEndsWhenStoreIsUnreachable(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	aw.etcd.setDown("a", true)
	lastConfirm := aw.clock.now() // serving() read the store last at this time
	budget := a.cfg.SynapseStopBudget()
	for i := 0; i < 30; i++ {
		aw.clock.advance(500 * time.Millisecond)
		_ = autoTick(t, a)
		left := lastConfirm.Add(a.cfg.Auto.ServeLease - budget).Sub(aw.clock.now())
		switch {
		case left > time.Second && !a.synapseRunning():
			t.Fatalf("Synapse stopped %s before its lease required it:\n%s", left, strings.Join(aw.eventsSince(mark), "\n"))
		case left < 0 && a.synapseRunning():
			t.Fatalf("Synapse still runs %s after the stop was due", -left)
		}
	}
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:synapse.stop") || a.traffic.isAnnounced() {
		t.Fatalf("Synapse not stopped at the end of its lease:\n%s", strings.Join(ev, "\n"))
	}
	if !strings.Contains(warningText(a, wAutoEpoch), "until its serving lease ends") {
		t.Fatalf("warning = %q", warningText(a, wAutoEpoch))
	}
	// The store answers again and still names a: it serves again.
	aw.etcd.setDown("a", false)
	servingWithin(t, aw, a, 3)
	if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 1}) {
		t.Fatalf("record = %+v", r)
	}
}

func TestAutoRecordChangedWhileServing(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	val, _ := json.Marshal(leaderRecord{Node: "b", Epoch: 7})
	aw.etcd.put(leaderKey("synha"), val)
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() {
		t.Fatal("Synapse kept running after the record named another node")
	}
	// b did not release its record: a waits a lease plus two seconds.
	aw.ticks(t, a, 18, time.Second)
	ev := aw.eventsSince(mark)
	stoppedAndWithdrawn(t, ev, "a", "a:epoch@8")
	assertOrder(t, ev, "a:synapse.stop", "a:epoch@8", "a:synapse.start", "a:announce@8")
	if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 8}) {
		t.Fatalf("record = %+v", r)
	}
}

func TestAutoEpochNeverGoesBackwards(t *testing.T) {
	t.Run("restart with a wiped store", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		aw.makeReplica("a")
		mustAutoTick(t, a)
		aw.makeLeader("b")
		serving(t, aw, b)
		aw.makeReplica("b")
		mustAutoTick(t, b)
		aw.makeLeader("a")
		serving(t, aw, a)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 3}) {
			t.Fatalf("record = %+v", r)
		}
		aw.restartAuto(a)
		if got := a.agent().lead.Current().Epoch; got != 3 {
			t.Fatalf("epoch after restart = %d, want the last known 3", got)
		}
		aw.etcd.wipe()
		aw.ticks(t, a, 2, time.Second)
		// A store that lost the record is held as lost until an operator
		// acknowledges it (auto_store.go); then the epoch goes on above 3.
		if r := aw.etcd.record(); r != (leaderRecord{}) || a.agent().storeLostWhy() == "" {
			t.Fatalf("record after a wiped store = %+v, lost %q", r, a.agent().storeLostWhy())
		}
		acceptStore(t, aw, a, 0)
		_ = a.fake.Start(ctx, "synapse-postgres") // the runbook starts it again
		aw.makeLeader("a")
		servingWithin(t, aw, a, 25)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 4}) {
			t.Fatalf("record after the acknowledgement = %+v, want a at 4", r)
		}
	})
	t.Run("standby remembers what it saw", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		val, _ := json.Marshal(leaderRecord{Node: "a", Epoch: 9})
		aw.etcd.put(leaderKey("synha"), val)
		// A record naming a that this process did not write: a claims over
		// it, a@10, with a full wait (D32 rules 1 and 3).
		servingWithin(t, aw, a, 20)
		mustAutoTick(t, b)
		aw.etcd.wipe()
		aw.restartAuto(b)
		aw.makeReplica("a")
		mustAutoTick(t, a)
		aw.makeLeader("b")
		aw.ticks(t, b, 2, time.Second)
		if r := aw.etcd.record(); r != (leaderRecord{}) || b.agent().storeLostWhy() == "" {
			t.Fatalf("record = %+v, lost %q: b claimed in a store that lost its record", r, b.agent().storeLostWhy())
		}
		acceptStore(t, aw, b, 0)
		_ = b.fake.Start(ctx, "synapse-postgres") // the runbook starts it again
		aw.makeLeader("b")
		aw.ticks(t, b, 2, time.Second)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "b", Epoch: 11}) {
			t.Fatalf("record = %+v, want b at 11, above a's 10 that it saw", r)
		}
	})
	t.Run("the acknowledgement carries the other node's floor", func(t *testing.T) {
		// Finding 17: after the store's loss the epoch goes on above the
		// highest any data node knew, not only above the claimant's own.
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		serving(t, aw, a)
		aw.etcd.wipe()
		aw.ticks(t, a, 2, time.Second)
		acceptStore(t, aw, a, 9)
		_ = a.fake.Start(ctx, "synapse-postgres") // the runbook starts it again
		aw.makeLeader("a")
		aw.ticks(t, a, 2, time.Second)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 10}) {
			t.Fatalf("record = %+v, want a at 10, above the other node's 9", r)
		}
	})
	t.Run("migrated from manual mode", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true, manual: &leadership.State{Role: leadership.RoleLeader, Epoch: 7}})
		serving(t, aw, a)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 8}) {
			t.Fatalf("record = %+v, want a at 8 above the manual epoch", r)
		}
	})
	t.Run("store restored from an old backup", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		val, _ := json.Marshal(leaderRecord{Node: "a", Epoch: 5})
		aw.etcd.put(leaderKey("synha"), val)
		servingWithin(t, aw, a, 20)
		old, _ := json.Marshal(leaderRecord{Node: "a", Epoch: 2})
		aw.etcd.wipe()
		aw.etcd.put(leaderKey("synha"), old)
		aw.restartAuto(a)
		aw.ticks(t, a, 2, time.Second)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 2}) || a.agent().storeLostWhy() == "" {
			t.Fatalf("record = %+v, lost %q: the restored record was used", r, a.agent().storeLostWhy())
		}
		acceptStore(t, aw, a, 0)
		_ = a.fake.Start(ctx, "synapse-postgres") // the runbook starts it again
		aw.makeLeader("a")
		aw.ticks(t, a, 2, time.Second)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 7}) {
			t.Fatalf("record = %+v, want a at 7 (above its 6 over the seeded 5), not the restored 2", r)
		}
	})
}

func TestAutoAgentRestartKeepsServing(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	before := aw.etcd.recordNonce()
	aw.restartAuto(a)
	aw.ticks(t, a, 3, time.Second)
	ev := aw.eventsSince(mark)
	// Rule 5: the record is claimed again under a new nonce, the same epoch.
	if hasEvent(ev, "a:synapse.stop") || firstWithPrefix(ev, "a:epoch@2") >= 0 || aw.etcd.recordNonce().Nonce == before.Nonce {
		t.Fatalf("an agent restart restarted Synapse, claimed a new epoch, or did not claim again:\n%s", strings.Join(ev, "\n"))
	}
	if !a.synapseRunning() || !a.traffic.isAnnounced() {
		t.Fatal("not serving after the agent restarted")
	}
}

func TestAutoPostgresNotWritableKeepsSynapseDown(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	a.pg.set(func(p *fakePG) { p.primary = false })
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() || a.traffic.isAnnounced() {
		t.Fatal("Synapse runs on a database that does not accept writes")
	}
	if !hasWarning(a, wAutoPGAccepts) {
		t.Fatal("no warning")
	}
	if firstWithPrefix(aw.eventsCopy(), "a:PG-MUTATION") >= 0 {
		t.Fatal("Postgres was changed")
	}
	a.pg.set(func(p *fakePG) { p.primary = true })
	aw.ticks(t, a, 2, time.Second)
	if !a.synapseRunning() {
		t.Fatal("Synapse not started once Postgres accepted writes")
	}
}

func TestAutoMaterialMissingThenInstalled(t *testing.T) {
	aw := newAutoWorld(t)
	installed := false
	var a *node
	load := func() (PatroniClient, EtcdClient, error) {
		if !installed {
			return nil, nil, errors.New("/etc/synha/auto/ca.crt does not exist: this node has no cluster material yet")
		}
		return aw.pat("a"), aw.etcd.client("a"), nil
	}
	a = aw.addData("a", autoOpts{leader: true, synapseRunning: true, load: load})
	mustAutoTick(t, a)
	if a.synapseRunning() {
		t.Fatal("Synapse kept running without cluster material")
	}
	r := a.agent().Status(ctx)
	if r.Healthy || r.Auto == nil || !strings.Contains(r.Auto.MaterialError, "ca.crt") || !hasWarning(a, wAutoMaterial) {
		t.Fatalf("status = %v %+v", r.Problems, r.Auto)
	}
	installed = true
	aw.ticks(t, a, 2, time.Second)
	if !a.synapseRunning() || hasWarning(a, wAutoMaterial) {
		t.Fatal("not serving once the material was in place")
	}
}

func TestAutoHandover(t *testing.T) {
	// fail drives a's Synapse through failing health checks until the
	// gate has restarted it limit times and the restarted one fails again.
	fail := func(t *testing.T, aw *autoWorld, a *node, ticks int) {
		t.Helper()
		a.unhealthy.Store(true)
		aw.ticks(t, a, ticks, time.Second)
	}
	setup := func(t *testing.T, limit int) (*autoWorld, *node, *node) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true, configure: func(c *config.Config) { c.Auto.Patroni.HandoverAfterRestarts = limit }})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		return aw, a, b
	}
	// 3 failed checks per restart: two restarts, then one failed check.
	const toTrigger = 7

	t.Run("hands over once to a healthy replica", func(t *testing.T) {
		aw, a, _ := setup(t, 2)
		fail(t, aw, a, toTrigger)
		if got := aw.pat("a").switchoverCount(); got != 1 {
			t.Fatalf("switchovers = %d, want 1", got)
		}
		assertOrder(t, aw.eventsCopy(), "a:withdraw", "a:synapse.stop", "a:patroni.switchover:a->b")
		if a.synapseRunning() {
			t.Fatal("Synapse running after the handover was requested")
		}
		// Patroni has not moved the lock yet: Synapse stays down while the
		// handover is pending, and no second request is sent.
		fail(t, aw, a, 30)
		if a.synapseRunning() || aw.pat("a").switchoverCount() != 1 {
			t.Fatalf("synapse %v, switchovers %d", a.synapseRunning(), aw.pat("a").switchoverCount())
		}
	})
	t.Run("not to a lagging replica", func(t *testing.T) {
		aw, a, _ := setup(t, 2)
		aw.pat("b").set(func(p *fakePatroni) { p.lag = 64 << 20 })
		fail(t, aw, a, toTrigger+6)
		if got := aw.pat("a").switchoverCount(); got != 0 {
			t.Fatalf("switchovers = %d", got)
		}
		if !strings.Contains(warningText(a, wAutoHandover), "bytes behind") {
			t.Fatalf("warning = %q", warningText(a, wAutoHandover))
		}
	})
	t.Run("not to an absent replica", func(t *testing.T) {
		aw, a, _ := setup(t, 2)
		aw.pat("b").set(func(p *fakePatroni) { p.absent = true })
		fail(t, aw, a, toTrigger+6)
		if got := aw.pat("a").switchoverCount(); got != 0 {
			t.Fatalf("switchovers = %d", got)
		}
	})
	t.Run("not to a replica that is not streaming", func(t *testing.T) {
		aw, a, _ := setup(t, 2)
		aw.pat("b").set(func(p *fakePatroni) { p.state = "running" })
		fail(t, aw, a, toTrigger+6)
		if got := aw.pat("a").switchoverCount(); got != 0 {
			t.Fatalf("switchovers = %d", got)
		}
	})
	t.Run("not when disabled", func(t *testing.T) {
		aw, a, _ := setup(t, 0)
		fail(t, aw, a, 30)
		if got := aw.pat("a").switchoverCount(); got != 0 {
			t.Fatalf("switchovers = %d", got)
		}
	})
	t.Run("not before the restarts", func(t *testing.T) {
		aw, a, _ := setup(t, 3)
		fail(t, aw, a, toTrigger)
		if got := aw.pat("a").switchoverCount(); got != 0 {
			t.Fatalf("switchovers = %d", got)
		}
	})
	t.Run("at most once per backoff window", func(t *testing.T) {
		aw, a, _ := setup(t, 2)
		aw.pat("a").set(func(p *fakePatroni) {
			p.switchoverErr = &patroni.APIError{Method: "POST", Path: "/switchover", Status: 412, Message: "candidate name does not match with sync_standby"}
		})
		fail(t, aw, a, toTrigger)
		if got := aw.pat("a").switchoverCount(); got != 1 {
			t.Fatalf("switchovers = %d, want 1", got)
		}
		// Refused: Synapse is restarted here and keeps failing.
		fail(t, aw, a, 60)
		if got := aw.pat("a").switchoverCount(); got != 1 {
			t.Fatalf("switchovers within the backoff = %d, want 1", got)
		}
		if !a.synapseRunning() {
			t.Fatal("Synapse not restarted after Patroni refused the handover")
		}
		aw.clock.advance(autoHandoverBackoff)
		fail(t, aw, a, 4)
		if got := aw.pat("a").switchoverCount(); got != 2 {
			t.Fatalf("switchovers after the backoff = %d, want 2", got)
		}
	})
	t.Run("leadership moves and b serves", func(t *testing.T) {
		aw, a, b := setup(t, 2)
		aw.pat("a").set(func(p *fakePatroni) {
			p.onSwitchover = func(_, _ string) {
				aw.makeReplica("a")
				aw.makeLeader("b")
			}
		})
		fail(t, aw, a, toTrigger)
		aw.ticks(t, a, 1, time.Second)
		serving(t, aw, b)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "b", Epoch: 2}) {
			t.Fatalf("record = %+v", r)
		}
		aw.assertNoViolations(t)
	})
}

func TestAutoSyncFollowsLeadership(t *testing.T) {
	aw := newAutoWorld(t)
	peerA := &PeerInfo{NodeID: "a", APIAddress: "10.0.0.1:7480", PostgresAddress: "10.0.0.1:5432", SyncTarget: "10.0.0.1:2222"}
	peerBInfo := &PeerInfo{NodeID: "b", APIAddress: "10.0.0.2:7480", PostgresAddress: "10.0.0.2:5432", SyncTarget: "10.0.0.2:2222"}
	a := aw.addData("a", autoOpts{leader: true, peer: peerBInfo, token: "tok"})
	b := aw.addData("b", autoOpts{peer: peerA, token: "tok"})
	serving(t, aw, a)
	mustAutoTick(t, b)
	mark := aw.mark()
	a.agent().SyncOnce(ctx)
	b.agent().SyncOnce(ctx)
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:sync") || hasEvent(ev, "b:sync") {
		t.Fatalf("only the leader pushes:\n%s", strings.Join(ev, "\n"))
	}
	if r := b.agent().Status(ctx); r.Node.Sync.Active || !strings.Contains(r.Node.Sync.Inactive, "not the lock-holding primary") {
		t.Fatalf("standby sync = %+v", r.Node.Sync)
	}

	// b drops out of Patroni's view: a must not push to what may be a
	// former leader that still serves.
	aw.pat("b").set(func(p *fakePatroni) { p.absent = true })
	aw.ticks(t, a, 6, time.Second)
	mark = aw.mark()
	a.agent().SyncOnce(ctx)
	if hasEvent(aw.eventsSince(mark), "a:sync") {
		t.Fatal("pushed to a peer Patroni does not list as a replica")
	}
	aw.pat("b").set(func(p *fakePatroni) { p.absent = false })
	aw.ticks(t, a, 6, time.Second)

	// Leadership moves: b pushes, a does not.
	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	serving(t, aw, b)
	mark = aw.mark()
	a.agent().SyncOnce(ctx)
	b.agent().SyncOnce(ctx)
	ev = aw.eventsSince(mark)
	if hasEvent(ev, "a:sync") || !hasEvent(ev, "b:sync") {
		t.Fatalf("sync did not follow the leader:\n%s", strings.Join(ev, "\n"))
	}
}

func TestAutoSyncWithoutPeerIsInactive(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	r := a.agent().Status(ctx)
	if r.Node.Sync.Active || !strings.Contains(r.Node.Sync.Inactive, "no peer is registered") || !hasWarning(a, wAutoPeer) {
		t.Fatalf("sync = %+v, warnings %v", r.Node.Sync, r.Warnings)
	}
	// Enrolment registers the peer while the agent runs.
	if err := NewPeerRegistry(a.cfg.StateDir).Save(PeerInfo{NodeID: "b", APIAddress: "10.0.0.2:7480", SyncTarget: "10.0.0.2:2222"}); err != nil {
		t.Fatal(err)
	}
	aw.ticks(t, a, 1, autoPeerEvery)
	if hasWarning(a, wAutoPeer) {
		t.Fatal("the registered peer was not picked up")
	}
	mark := aw.mark()
	a.agent().SyncOnce(ctx)
	if !hasEvent(aw.eventsSince(mark), "a:sync") {
		t.Fatal("no push once the peer was registered")
	}
}

// A tick that hangs (here in Synapse's health check) is interrupted as soon
// as Patroni stops reporting the lock, so stopping Synapse does not wait for
// it.
func TestAutoWatcherInterruptsASlowTick(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	aw.hangHealth["a"].Store(true)
	aw.clock.advance(2 * time.Second) // a health check is due
	go func() {
		time.Sleep(100 * time.Millisecond)
		aw.makeReplica("a")
	}()
	start := time.Now()
	lost := a.agent().autoTickWatched(ctx, 20*time.Millisecond)
	if !lost {
		t.Fatal("the watcher did not interrupt the tick")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("interrupting took %s", d)
	}
	mark := aw.mark()
	aw.hangHealth["a"].Store(false)
	mustAutoTick(t, a)
	stoppedAndWithdrawn(t, aw.eventsSince(mark), "a", "")
	if a.synapseRunning() {
		t.Fatal("Synapse kept running")
	}

	// On a node that keeps the lock the watcher stays quiet.
	b := aw.addData("b", autoOpts{})
	aw.makeLeader("b")
	serving(t, aw, b)
	if b.agent().autoTickWatched(ctx, 5*time.Millisecond) {
		t.Fatal("interrupted a tick of a node that holds the lock")
	}
}
