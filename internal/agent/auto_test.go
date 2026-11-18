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
	s, err := loadAutoState(filepath.Join(a.cfg.StateDir, AutoStateFileName), "a")
	if err != nil || s.Epoch != 1 || s.Role != autoRoleLeader {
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
	// sees it on its next poll.
	aw.makeReplica("a")
	mustAutoTick(t, a)
	// The lock expires and b's Patroni takes it.
	aw.makeLeader("b")
	mustAutoTick(t, b)
	aw.clock.advance(time.Second)
	mustAutoTick(t, b)
	mustAutoTick(t, a)

	ev := aw.eventsSince(mark)
	assertOrder(t, ev, "a:withdraw", "a:synapse.stop", "b:epoch@2", "b:synapse.start", "b:announce@2")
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
// epoch write on b. b must never run Synapse before its epoch write has
// succeeded, and never in the tick whose write failed or whose outcome it did
// not learn; a always withdraws and then stops Synapse.
//
// The world's single-Synapse check is suspended here: interleavings where b
// ticks before a has noticed the change model an agent that is slower than
// the lock timing allows, which configuration validation rules out (D15;
// Patroni demotes a's database before b can take the lock, so a's Synapse
// cannot write). TestAutoLeadershipMovesAToB keeps the check on.
func TestAutoLeadershipMoveAnyInterleaving(t *testing.T) {
	const steps = 6
	for _, fault := range []string{"", "condfail", "unknown-applied", "unknown-lost", "down"} {
		for mask := 0; mask < 1<<steps; mask++ {
			t.Run(fmt.Sprintf("%s/%06b", orDefault(fault, "none"), mask), func(t *testing.T) {
				aw := newAutoWorld(t)
				aw.world.mu.Lock()
				aw.allowDual = true
				aw.world.mu.Unlock()
				a := aw.addData("a", autoOpts{leader: true})
				b := aw.addData("b", autoOpts{})
				serving(t, aw, a)
				if fault != "" {
					aw.etcd.fault("b", fault)
				}
				mark := aw.mark()
				aw.makeReplica("a")
				aw.makeLeader("b")

				bTicks := 0
				tick := func(n *node) {
					aw.clock.advance(time.Second)
					_ = autoTick(t, n)
					ev := aw.eventsSince(mark)
					if n == b {
						bTicks++
						if bTicks == 1 && b.synapseRunning() != (fault == "") {
							t.Fatalf("after b's first tick (write fault %q) Synapse running = %v\n%s", fault, b.synapseRunning(), strings.Join(ev, "\n"))
						}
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
				tick(b)
				tick(b)
				tick(b)

				ev := aw.eventsSince(mark)
				w, s := indexOf(ev, "a:withdraw"), indexOf(ev, "a:synapse.stop")
				if w < 0 || s < 0 || w > s {
					t.Fatalf("a did not withdraw and then stop Synapse:\n%s", strings.Join(ev, "\n"))
				}
				if hasEvent(ev, "a:synapse.start") {
					t.Fatalf("a started Synapse after losing the lock:\n%s", strings.Join(ev, "\n"))
				}
				want := uint64(2)
				if fault == "condfail" || fault == "unknown-lost" || fault == "down" {
					// The first write did not land; its epoch is never reused.
					want = 3
				}
				if r := aw.etcd.record(); r != (leaderRecord{Node: "b", Epoch: want}) {
					t.Fatalf("leader record = %+v, want b at %d\n%s", r, want, strings.Join(ev, "\n"))
				}
				if a.synapseRunning() || !b.synapseRunning() || !b.traffic.isAnnounced() || a.traffic.isAnnounced() {
					t.Fatalf("end state: a synapse %v announced %v, b synapse %v announced %v",
						a.synapseRunning(), a.traffic.isAnnounced(), b.synapseRunning(), b.traffic.isAnnounced())
				}
				if !hasEvent(ev, fmt.Sprintf("b:announce@%d", want)) {
					t.Fatalf("b did not announce at epoch %d:\n%s", want, strings.Join(ev, "\n"))
				}
			})
		}
	}
}

func TestAutoNotLockHoldingPrimaryStopsSynapse(t *testing.T) {
	cases := []struct {
		name string
		set  func(p *fakePatroni)
		// slow cases wait for the query timeout in real time; it is
		// shortened for them.
		slow bool
	}{
		{name: "patroni unreachable", set: func(p *fakePatroni) { p.err = errors.New("dial tcp: connection refused") }},
		{name: "status fails", set: func(p *fakePatroni) { p.statusErr = errors.New("patroni GET /patroni: HTTP 503") }},
		{name: "lock check fails", set: func(p *fakePatroni) { p.lockErr = errors.New("connection reset by peer") }},
		{name: "primary without the lock", set: func(p *fakePatroni) { p.holds = false }},
		{name: "lock but not running", set: func(p *fakePatroni) { p.state = "starting" }},
		{name: "lock but replica", set: func(p *fakePatroni) { p.role = "replica" }},
		{name: "answers as another member", set: func(p *fakePatroni) { p.name = "b" }},
		{name: "another cluster", set: func(p *fakePatroni) { p.scope = "other" }},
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
			puts := aw.etcd.putCount()
			mark := aw.mark()

			aw.pat("a").set(tc.set)
			_ = autoTick(t, a)
			assertOrder(t, aw.eventsSince(mark), "a:withdraw", "a:synapse.stop")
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
			if aw.etcd.putCount() != puts {
				t.Fatal("the store was written")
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
		if !a.synapseRunning() {
			t.Fatal("Synapse not started after the claim succeeded")
		}
	})
	t.Run("outcome unknown, applied", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		aw.etcd.fault("a", "unknown-applied")
		mustAutoTick(t, a)
		if a.synapseRunning() {
			t.Fatal("started Synapse although the write's outcome is unknown")
		}
		aw.clock.advance(time.Second)
		mustAutoTick(t, a)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 1}) || aw.etcd.putCount() != 1 {
			t.Fatalf("record = %+v after %d writes; the applied write should be adopted", r, aw.etcd.putCount())
		}
		if !a.synapseRunning() {
			t.Fatal("Synapse not started after the record was read back")
		}
	})
	t.Run("outcome unknown, lost", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		aw.etcd.fault("a", "unknown-lost")
		mustAutoTick(t, a)
		if a.synapseRunning() {
			t.Fatal("started Synapse although the write's outcome is unknown")
		}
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

// A leader that has confirmed its epoch keeps serving while the store is
// unreachable, on Patroni's word that it still holds the lock: Patroni uses
// the same store, and demotes Postgres when it cannot renew the lock, at
// which point the agent stops Synapse.
func TestAutoConfirmedLeaderKeepsServingWhenStoreIsUnreachable(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	aw.etcd.setDown("a", true)
	aw.ticks(t, a, 60, time.Second)
	ev := aw.eventsSince(mark)
	if !a.synapseRunning() || !a.traffic.isAnnounced() || hasEvent(ev, "a:synapse.stop") || hasEvent(ev, "a:withdraw") {
		t.Fatalf("stopped serving while Patroni reports the lock:\n%s", strings.Join(ev, "\n"))
	}
	if !strings.Contains(warningText(a, wAutoEpoch), "keeps serving at epoch 1") {
		t.Fatalf("warning = %q", warningText(a, wAutoEpoch))
	}
	aw.makeReplica("a")
	mustAutoTick(t, a)
	if a.synapseRunning() {
		t.Fatal("Synapse kept running after Patroni gave up the lock")
	}
}

func TestAutoRecordChangedWhileServing(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	val, _ := json.Marshal(leaderRecord{Node: "b", Epoch: 7})
	aw.etcd.put(leaderKey("synha"), val)
	aw.ticks(t, a, 11, time.Second)
	ev := aw.eventsSince(mark)
	assertOrder(t, ev, "a:withdraw", "a:synapse.stop", "a:epoch@8", "a:synapse.start", "a:announce@8")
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
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 4}) {
			t.Fatalf("record after a wiped store = %+v, want a at 4", r)
		}
	})
	t.Run("standby remembers what it saw", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		val, _ := json.Marshal(leaderRecord{Node: "a", Epoch: 9})
		aw.etcd.put(leaderKey("synha"), val)
		serving(t, aw, a)
		mustAutoTick(t, b)
		aw.etcd.wipe()
		aw.restartAuto(b)
		aw.makeReplica("a")
		mustAutoTick(t, a)
		aw.makeLeader("b")
		aw.ticks(t, b, 2, time.Second)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "b", Epoch: 10}) {
			t.Fatalf("record = %+v, want b at 10", r)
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
		serving(t, aw, a)
		old, _ := json.Marshal(leaderRecord{Node: "a", Epoch: 2})
		aw.etcd.wipe()
		aw.etcd.put(leaderKey("synha"), old)
		aw.restartAuto(a)
		aw.ticks(t, a, 2, time.Second)
		if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 6}) {
			t.Fatalf("record = %+v, want a at 6, not the restored 2", r)
		}
	})
}

func TestAutoAgentRestartKeepsServing(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	aw.restartAuto(a)
	aw.ticks(t, a, 3, time.Second)
	ev := aw.eventsSince(mark)
	if hasEvent(ev, "a:synapse.stop") || firstWithPrefix(ev, "a:epoch@") >= 0 {
		t.Fatalf("an agent restart restarted Synapse or claimed a new epoch:\n%s", strings.Join(ev, "\n"))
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
	assertOrder(t, aw.eventsSince(mark), "a:withdraw", "a:synapse.stop")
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
