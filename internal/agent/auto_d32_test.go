package agent

// The third adversarial review's reproductions (review3-core.md), as tests of
// the serving machine's rules (D32). Each failed on the code before D32
// (the pre-D32 copy of the tree, scratchpad pre-d32/).

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// F1 (R1): a "no" from the watcher while the claim is being written leaves
// nothing that keeps the lock holder down once Patroni says yes again: the
// claim's record is given up, and a new claim serves.
func TestAutoNoDuringAClaimRecovers(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	fired := false
	aw.etcd.beforePut = func(node string) {
		if node == "a" && !fired {
			fired = true
			a.agent().serveStep(ctx, serve.Patroni{Answer: serve.No, Why: "a passing no"})
		}
	}
	_ = autoTick(t, a)
	aw.etcd.beforePut = nil
	aw.clock.advance(time.Second)
	servingWithin(t, aw, a, 30)
}

// F1 (R1b): the same with the "no" after the read of the tick.
func TestAutoNoAfterTheReadRecovers(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	seedRecord(aw, leaderRecord{Node: "a", Epoch: 3}) // a's own record of an earlier process
	fired := false
	aw.etcd.afterGet = func(node string) {
		if node == "a" && !fired {
			fired = true
			a.agent().serveStep(ctx, serve.Patroni{Answer: serve.No, Why: "a passing no"})
		}
	}
	aw.clock.advance(30 * time.Second)
	_ = autoTick(t, a)
	aw.etcd.afterGet = nil
	aw.clock.advance(time.Second)
	servingWithin(t, aw, a, 30)
}

// F2 (R2): a release whose answer was lost is never followed by serving under
// that record. Serving again takes a claim by compare-and-swap, which moves
// the revision, so the release, if it lands later, fails its compare; and
// the next claimant then waits.
func TestAutoReleaseInDoubtCannotLandUnderServing(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a) // a@1
	aw.clock.advance(30 * time.Second)
	mustAutoTick(t, a)
	// 1. One "no" from Patroni on a (Postgres restarting): a stops Synapse
	// and sends the release; its answer is lost and it has not landed.
	aw.pat("a").set(func(p *fakePatroni) { p.state = "restarting" })
	aw.etcd.fault("a", "unknown-lost")
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if a.synapseRunning() {
		t.Fatal("setup: Synapse should be stopped")
	}
	released := aw.etcd.recordNonce()
	rev := recRev(aw)
	// 2. Patroni says yes again; the read does not show the release. a
	// serves again, but only under a new record.
	aw.pat("a").set(func(p *fakePatroni) { p.state = "running" })
	aw.clock.advance(time.Second)
	servingWithin(t, aw, a, 5)
	if recRev(aw) == rev || aw.etcd.recordNonce().Nonce == released.Nonce {
		t.Fatalf("a serves again under the record whose release is in doubt (revision %d, %+v)", rev, aw.etcd.recordNonce())
	}
	// 3. The release lands now: its compare on the old revision fails.
	released.Released = true
	if ok := putIfRev(t, aw, "a", released, rev); ok {
		t.Fatal("the delayed release landed over a's new record")
	}
	// 4. a's agent is cut off and rides its lease; the lock moves to b,
	// which claims over a's unreleased record and waits.
	aw.etcd.setDown("a", true)
	aw.pat("a").set(func(p *fakePatroni) { p.hang = true; p.holds = false })
	aw.node("a").pg.set(func(p *fakePG) { p.primary = false })
	aw.makeLeader("b")
	for i := 0; i < 25; i++ {
		aw.clock.advance(time.Second)
		_ = autoTick(t, b)
		a.agent().guardOnce(ctx)
		if a.synapseRunning() && b.synapseRunning() {
			t.Fatalf("Synapse runs on a and b %d s after the lock moved:\n%s", i+1, strings.Join(aw.eventsCopy(), "\n"))
		}
	}
	if !b.synapseRunning() {
		t.Fatal("b does not serve after its wait")
	}
}

func recRev(aw *autoWorld) int64 {
	aw.etcd.mu.Lock()
	defer aw.etcd.mu.Unlock()
	return aw.etcd.kv[leaderKey("synha")].mod
}

func putIfRev(t *testing.T, aw *autoWorld, node string, rec leaderRecord, rev int64) bool {
	t.Helper()
	val, _ := json.Marshal(rec)
	ok, err := aw.etcd.client(node).PutIf(context.Background(), leaderKey("synha"), val, etcdgw.ModIs(leaderKey("synha"), rev))
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

// F5 (R3): a record older than one this node has seen (the store went back
// in time) is not taken at face value: the store is held as lost.
func TestAutoRegressedStoreIsNotTakenAtFaceValue(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{})
	seedRecord(aw, leaderRecord{Node: "b", Epoch: 9})
	aw.clock.advance(30 * time.Second)
	mustAutoTick(t, a)
	seedRecord(aw, leaderRecord{Node: "b", Epoch: 4, Released: true})
	aw.makeLeader("a")
	mark := aw.mark()
	aw.ticks(t, a, 3, time.Second)
	if a.agent().storeLostWhy() == "" || firstWithPrefix(aw.eventsSince(mark), "a:epoch@") >= 0 || a.synapseRunning() {
		t.Fatalf("lost %q:\n%s", a.agent().storeLostWhy(), strings.Join(aw.eventsSince(mark), "\n"))
	}
}

// F3 (R6): Patroni's /leader with HTTP 200 and state "unknown" (its REST
// thread could not query Postgres) is no answer, not a "no" (D23, D32).
func TestAutoPatroniStateUnknownIsNotANo(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	aw.pat("a").set(func(p *fakePatroni) { p.state = "unknown" })
	aw.ticks(t, a, 3, time.Second)
	if !a.synapseRunning() || a.agent().serveStatus().Standing != "active" {
		t.Fatalf("one /leader answer with state \"unknown\" stopped Synapse:\n%s", strings.Join(aw.eventsCopy(), "\n"))
	}
}

// P4: an agent restarted beside a Patroni that does not answer and a store
// it cannot read still watches the lock deadline the earlier process saw:
// the watchdog kills a primary Postgres before that deadline.
func TestAutoWatchdogKeepsTheDeadlineAcrossARestart(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	expiry := aw.clock.now().Add(aw.etcd.lockTTL)
	aw.pat("a").set(func(p *fakePatroni) { p.err = errTestHung })
	aw.etcd.setDown("a", true)
	aw.restartAuto(a)
	var killedAt time.Time
	for i := 0; i < 70 && killedAt.IsZero(); i++ {
		aw.clock.advance(500 * time.Millisecond)
		mark := aw.mark()
		_ = autoTick(t, a)
		a.agent().fenceGuardOnce(ctx)
		if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
			killedAt = aw.clock.now()
		}
	}
	if killedAt.IsZero() || !killedAt.Before(expiry) {
		t.Fatalf("killed at %v, the lock this node held expires at %v", killedAt, expiry)
	}
}

var errTestHung = errors.New("context deadline exceeded")
