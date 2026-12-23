package agent

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// D36: a node whose tenure lapsed while it was gone (auto_lapse.go).

func (aw *autoWorld) setAllowDual(v bool) {
	aw.world.mu.Lock()
	aw.allowDual = v
	aw.world.mu.Unlock()
}

// demote makes a node's Patroni and Postgres a replica on timeline tl, not
// (yet) streaming.
func (aw *autoWorld) demote(id string, tl int64) {
	aw.node(id).pg.set(func(p *fakePG) { p.primary = false })
	aw.pat(id).set(func(p *fakePatroni) { p.holds, p.role, p.state, p.timeline = false, "replica", "running", tl })
}

// follow makes a node's Patroni and Postgres a replica streaming on
// timeline tl: rewound if need be, it follows the lock holder, and its
// postmaster (with the walreceiver) started now.
func (aw *autoWorld) follow(id string, tl int64) {
	aw.node(id).pg.set(func(p *fakePG) { p.primary, p.running = false, true })
	now := aw.clock.now()
	aw.pat(id).set(func(p *fakePatroni) {
		p.holds, p.role, p.state, p.timeline, p.pgStarted = false, "replica", "streaming", tl, now
	})
}

// lapseOf is n's unresolved lapse in status, nil without one.
func lapseOf(n *node) *LapseStatus { return n.agent().Status(ctx).Auto.Lapse }

// noClaimOrStart fails when events show n claiming or starting anything.
func noClaimOrStart(t *testing.T, n *node, ev []string) {
	t.Helper()
	for _, e := range ev {
		if e == n.id+":synapse.start" || strings.HasPrefix(e, n.id+":epoch@") {
			t.Fatalf("%s claimed or started Synapse while its lapse was not resolved: %s\n%s", n.id, e, strings.Join(ev, "\n"))
		}
	}
}

// serveOne ticks both data nodes every second until want serves (the other
// node's agent gives its record up on the way).
func serveOne(t *testing.T, aw *autoWorld, want, other *node, k int) {
	t.Helper()
	for i := 0; i < k; i++ {
		_ = autoTick(t, other)
		_ = autoTick(t, want)
		if want.synapseRunning() && want.traffic.isAnnounced() {
			return
		}
		aw.clock.advance(time.Second)
	}
	t.Fatalf("%s is not serving after %d ticks\n%s", want.id, k, strings.Join(aw.eventsCopy(), "\n"))
}

// staleThaw brings a cluster to the moment a stale node thaws: a led at
// epoch 1 on timeline 1 and froze as a whole (its agent did not run); b took
// the lock, promoted to timeline 2, claimed epoch 2 and served; then the
// store's Patroni key names a again on a new lease (a thawed etcd member
// revoked b's lease and a's Patroni, whose view is from before the freeze,
// created the key), and b's Patroni demoted.
func staleThaw(t *testing.T) (*autoWorld, *node, *node) {
	t.Helper()
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	// a is frozen: its Synapse and primary stand still, which the invariant
	// cannot tell from running (the D21 window).
	aw.setAllowDual(true)
	aw.clock.advance(30 * time.Second)
	aw.etcd.setLockLease("b", 5555, 7, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	servingWithin(t, aw, b, 40)
	aw.etcd.setLockLease("a", 6666, 9, time.Time{})
	aw.demote("b", 2)
	return aw, a, b
}

// The stale node thaws holding Patroni's key: it fences its Postgres and
// keeps it stopped, claims nothing, and deletes the key; b takes the lock
// again and serves, and a rejoins as a replica, which ends the lapse.
func TestAutoLapseStaleNodeHandsTheLockBack(t *testing.T) {
	aw, a, b := staleThaw(t)
	mark := aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	ev := aw.eventsSince(mark)
	aw.setAllowDual(false)
	if !hasEvent(ev, "a:synapse-postgres.kill") || hasEvent(ev, "a:synapse-postgres.start") {
		t.Fatalf("a's Postgres must be killed and kept stopped:\n%s", strings.Join(ev, "\n"))
	}
	if !hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a did not delete Patroni's key:\n%s", strings.Join(ev, "\n"))
	}
	if a.synapseRunning() || a.pg.isPrimary() {
		t.Fatalf("a: Synapse %v, primary %v", a.synapseRunning(), a.pg.isPrimary())
	}
	r := a.agent().Status(ctx)
	if r.Auto.Lapse == nil || !r.Auto.Lapse.PostgresHeld || !strings.Contains(r.Auto.Lapse.Stale, "b has served at epoch 2") ||
		r.Auto.Lapse.KeysDeleted != 1 || r.Healthy {
		t.Fatalf("status: lapse %+v healthy %v problems %v", r.Auto.Lapse, r.Healthy, r.Problems)
	}
	if !strings.Contains(strings.Join(r.Problems, "\n"), "Its Postgres is kept stopped") {
		t.Fatalf("problems %v", r.Problems)
	}
	// Nobody holds the lock yet: a starts nothing and claims nothing.
	mark = aw.mark()
	aw.ticks(t, a, 3, time.Second)
	for _, e := range aw.eventsSince(mark) {
		if e == "a:synapse-postgres.start" || strings.HasPrefix(e, "a:epoch@") || e == "a:synapse.start" {
			t.Fatalf("while held: %s", e)
		}
	}
	// b's Patroni takes the lock and promotes again; b serves.
	aw.etcd.setLockLease("b", 5555, 11, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 3 })
	servingWithin(t, aw, b, 40)
	// a starts its Postgres again so that Patroni makes it follow b.
	mark = aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("a's Postgres was not started once b held the lock:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	if r := a.agent().Status(ctx); r.Auto.Lapse == nil || r.Auto.Lapse.PostgresHeld {
		t.Fatalf("lapse %+v", r.Auto.Lapse)
	}
	// Not yet streaming (Patroni rewinds it): the lapse holds.
	aw.demote("a", 1)
	aw.ticks(t, a, 2, time.Second)
	if lapseOf(a) == nil {
		t.Fatal("the lapse was resolved before a streamed on the newer timeline")
	}
	// Patroni reports it streaming on b's timeline, but its walreceiver is
	// connected elsewhere than where Patroni's view lists b: the lapse
	// holds, and status names both.
	aw.pat("a").set(func(p *fakePatroni) {
		p.walrcv = func(st postgres.Status) postgres.Status {
			st.WalReceiver.SenderHost = "site-c.e2e"
			return st
		}
	})
	aw.follow("a", 3)
	aw.ticks(t, a, 2, time.Second)
	const elsewhere = "this node's walreceiver is connected to site-c.e2e:5432, not to site-b.e2e:5432, where Patroni's cluster " +
		"view lists the lock holder b"
	if r := a.agent().Status(ctx); r.Auto.Lapse == nil || r.Auto.Lapse.Waiting != elsewhere ||
		!strings.Contains(strings.Join(r.Problems, "\n"), "Not resolved yet: "+elsewhere) {
		t.Fatalf("lapse %+v, problems %v", r.Auto.Lapse, r.Problems)
	}
	// Each other part of its own Postgres's answer, wrong by itself, holds
	// the lapse too: another port, a row of another process, a walreceiver
	// started before the lock ended.
	lockEnded := lapseOf(a).LockEnded
	for _, c := range []struct {
		change func(*postgres.WalReceiver)
		want   string
	}{
		{func(w *postgres.WalReceiver) { w.SenderPort = 5433 }, "this node's walreceiver is connected to site-b.e2e:5433, not to site-b.e2e:5432"},
		{func(w *postgres.WalReceiver) { w.PID = 101 }, "this node's walreceiver row (PID 101) is not the walreceiver process Postgres lists (PID 100)"},
		{func(w *postgres.WalReceiver) { w.ProcStart = lockEnded.Add(-time.Second) }, "this node's walreceiver process (PID 100) started at"},
	} {
		aw.pat("a").set(func(p *fakePatroni) {
			p.walrcv = func(st postgres.Status) postgres.Status {
				c.change(&st.WalReceiver)
				return st
			}
		})
		aw.ticks(t, a, 2, time.Second)
		if l := lapseOf(a); l == nil || !strings.HasPrefix(l.Waiting, c.want) {
			t.Fatalf("want waiting on %q: lapse %+v", c.want, l)
		}
	}
	// Its own walreceiver has heard nothing for 80 s (Patroni's
	// "streaming" is the flag; a hung walreceiver): the lapse holds (D45).
	aw.pat("a").set(func(p *fakePatroni) {
		p.walrcv = func(st postgres.Status) postgres.Status {
			st.Streaming = false
			st.WalReceiver.LastMsg = aw.clock.now().Add(-80 * time.Second)
			st.WalReceiver.LastMsgAge = 80 * time.Second
			return st
		}
	})
	aw.follow("a", 3)
	aw.ticks(t, a, 3, time.Second)
	if lapseOf(a) == nil {
		t.Fatal("the lapse was resolved on Patroni's word while a's own walreceiver heard nothing from b")
	}
	// The wait names the clause, in status and once in the log.
	const notStreaming = "this node's walreceiver does not stream"
	if r := a.agent().Status(ctx); !strings.HasPrefix(r.Auto.Lapse.Waiting, notStreaming) ||
		!strings.Contains(strings.Join(r.Problems, "\n"), "Not resolved yet: "+notStreaming) {
		t.Fatalf("lapse %+v, problems %v", r.Auto.Lapse, r.Problems)
	}
	if n := strings.Count(a.logs.String(), "the lapse waits (D36): "+notStreaming); n != 1 {
		t.Fatalf("the wait was logged %d times, want once:\n%s", n, a.logs.String())
	}
	// It streams on b's timeline from an idle primary: the last message
	// came 20 s before the read, within the streaming bound. The lapse is
	// resolved, and the resolution says what it waited for last.
	aw.pat("a").set(func(p *fakePatroni) {
		p.walrcv = func(st postgres.Status) postgres.Status {
			st.WalReceiver.LastMsg = aw.clock.now().Add(-20 * time.Second)
			st.WalReceiver.LastMsgAge = 20 * time.Second
			st.Streaming = st.WalReceiver.LastMsgAge <= postgres.StreamFreshness(st.ReceiverTimeout)
			return st
		}
	})
	aw.ticks(t, a, 1, time.Second)
	if r := a.agent().Status(ctx); r.Auto.Lapse != nil {
		t.Fatalf("lapse not resolved: %+v", r.Auto.Lapse)
	}
	if !strings.Contains(a.logs.String(), `waited_on="`+notStreaming) {
		t.Fatalf("the resolution does not say what the lapse waited for:\n%s", a.logs.String())
	}
	aw.assertNoViolations(t)
}

// auto.fence says that the killed container is kept stopped only while it
// is: once another node holds the lock and the agent starts the container
// again, the warning says until when it was held and that it was started,
// and it keeps the time of the kill. In d44-deg "it is kept stopped (D36)"
// stayed for 15 minutes on two nodes whose Postgres ran.
func TestAutoLapseFenceWarningFollowsTheHold(t *testing.T) {
	aw, a, b := staleThaw(t)
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	held := warning(a, wAutoFence)
	if !strings.Contains(held, "was killed at") || !strings.HasSuffix(held, "; it is kept stopped (D36)") {
		t.Fatalf("auto.fence while held: %q", held)
	}
	since := func() time.Time {
		for _, w := range a.agent().warn.list() {
			if w.Key == wAutoFence {
				return w.Since
			}
		}
		return time.Time{}
	}
	killedAt := since()
	// Still held while nobody holds the lock.
	aw.ticks(t, a, 3, time.Second)
	if w := warning(a, wAutoFence); w != held {
		t.Fatalf("auto.fence changed while the container was held: %q", w)
	}
	// b takes the lock again; a starts its Postgres.
	aw.etcd.setLockLease("b", 5555, 11, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 3 })
	servingWithin(t, aw, b, 40)
	mark := aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("a's Postgres was not started once b held the lock:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	started := warning(a, wAutoFence)
	if strings.Contains(started, "it is kept stopped") || !strings.HasPrefix(started, strings.TrimSuffix(held, "; it is kept stopped (D36)")) ||
		!strings.Contains(started, "it was kept stopped (D36) until ") || !strings.Contains(started, "then started again") {
		t.Fatalf("auto.fence after the start: %q", started)
	}
	if !since().Equal(killedAt) {
		t.Fatalf("auto.fence since %v, want the kill's %v", since(), killedAt)
	}
	// The lapse is resolved: the record of the kill stays as it is.
	aw.follow("a", 3)
	aw.ticks(t, a, 2, time.Second)
	if lapseOf(a) != nil {
		t.Fatalf("lapse not resolved: %+v", lapseOf(a))
	}
	if w := warning(a, wAutoFence); w != started {
		t.Fatalf("auto.fence after the lapse ended: %q", w)
	}
	aw.assertNoViolations(t)
}

// An operator who starts the held container makes the warning say that it
// was found running, not that it is kept stopped.
func TestAutoLapseFenceWarningContainerFoundRunning(t *testing.T) {
	aw, a, b := staleThaw(t)
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	held := warning(a, wAutoFence)
	if !strings.HasSuffix(held, "; it is kept stopped (D36)") {
		t.Fatalf("auto.fence while held: %q", held)
	}
	aw.etcd.setLockLease("b", 5555, 11, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 3 })
	servingWithin(t, aw, b, 40)
	// The container runs before the agent starts it: the tick that reads b
	// holding the lock finds nothing to start, and the next one clears the
	// pending restart.
	a.fake.SetRunning("synapse-postgres", true)
	mark := aw.mark()
	aw.ticks(t, a, 2, time.Second)
	if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("a started a running container:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	if w := warning(a, wAutoFence); strings.Contains(w, "it is kept stopped") || !strings.Contains(w, "then found running") {
		t.Fatalf("auto.fence after the container was found running: %q", w)
	}
}

// A later message of auto.fence is not rewritten when the held container
// runs again.
func TestAutoLapseFenceWarningLaterMessageStays(t *testing.T) {
	aw, a, b := staleThaw(t)
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	if w := warning(a, wAutoFence); !strings.HasSuffix(w, "; it is kept stopped (D36)") {
		t.Fatalf("auto.fence while held: %q", w)
	}
	later := "the Postgres container could not be stopped although the coordination store is lost: x"
	a.agent().warn.set(wAutoFence, later)
	aw.etcd.setLockLease("b", 5555, 11, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 3 })
	servingWithin(t, aw, b, 40)
	mark := aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("a's Postgres was not started once b held the lock:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	if w := warning(a, wAutoFence); w != later {
		t.Fatalf("auto.fence: %q, want the later message", w)
	}
}

// lapsedAndResolved checks that a's agent noticed a lapse and resolved it
// for the reason given.
func lapsedAndResolved(t *testing.T, n *node, reason string) {
	t.Helper()
	logs := n.logs.String()
	noticed := strings.Contains(logs, "LEADER LOCK LAPSED") || strings.Contains(logs, "LEADER LOCK ENDED BEFORE THIS AGENT STARTED")
	if !noticed || !strings.Contains(logs, "lapsed lock is resolved") || !strings.Contains(logs, reason) {
		t.Fatalf("%s: the lapse was not noticed and resolved (%q):\n%s", n.id, reason, logs)
	}
}

// The whole cluster stood still: nobody served since, so the old leader's
// Patroni may keep the lock on a new lease, and nothing is killed.
func TestAutoLapseNobodyServedSince(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.clock.advance(time.Minute)
	aw.etcd.setLockLease("a", 6666, 9, time.Time{})
	mark := aw.mark()
	servingWithin(t, aw, a, 20)
	ev := aw.eventsSince(mark)
	if hasEvent(ev, "a:synapse-postgres.kill") || hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("nothing to fence:\n%s", strings.Join(ev, "\n"))
	}
	if r := a.agent().Status(ctx); r.Auto.Lapse != nil {
		t.Fatalf("lapse %+v", r.Auto.Lapse)
	}
	lapsedAndResolved(t, a, "no other node served since")
	aw.assertNoViolations(t)
}

// Only the agent stalled: Patroni kept the lock on the same lease, so the
// lapse is resolved by the first read, and nothing is killed.
func TestAutoLapseSameLeaseIsNoLapse(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	aw.clock.advance(40 * time.Second)
	mark := aw.mark()
	servingWithin(t, aw, a, 20)
	if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.kill") {
		t.Fatalf("killed:\n%s", strings.Join(ev, "\n"))
	}
	if r := a.agent().Status(ctx); r.Auto.Lapse != nil {
		t.Fatalf("lapse %+v", r.Auto.Lapse)
	}
	lapsedAndResolved(t, a, "on the same lease")
	aw.assertNoViolations(t)
}

// While a's agent stalled past its deadline, Patroni switched over to b, a
// followed b, and b served at epoch 2. a's agent sees itself a replica
// streaming on b's timeline while b holds the lock: the lapse is resolved at
// once. A switchover back to a later is an ordinary one: nothing is killed or
// deleted, and a serves at the next epoch.
func TestAutoLapseSwitchoverBackIsNotStale(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.setAllowDual(true)
	aw.clock.advance(30 * time.Second)
	aw.etcd.setLockLease("b", 5555, 7, time.Time{})
	aw.follow("a", 2)
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	mark := aw.mark()
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	servingWithin(t, aw, b, 40)
	if lapseOf(a) != nil {
		t.Fatalf("lapse not resolved: %+v", lapseOf(a))
	}
	lapsedAndResolved(t, a, "follows the newer history")
	// The switchover back.
	aw.etcd.setLockLease("a", 6666, 9, time.Time{})
	aw.demote("b", 3)
	aw.makeLeader("a")
	aw.pat("a").set(func(p *fakePatroni) { p.timeline = 3 })
	serveOne(t, aw, a, b, 40)
	ev := aw.eventsSince(mark)
	if hasEvent(ev, "a:synapse-postgres.kill") || hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a legitimate switchover back was taken for a stale node:\n%s", strings.Join(ev, "\n"))
	}
	aw.assertNoViolations(t)
}

// This node's own promotion is never proof (D36 (ii)). Here a's agent
// stalled through a switchover to b, b serving at epoch 2, and one back to
// a: Patroni shows a primary on timeline 3 on a new lease. Without having
// seen a follow b, that is a stale node's case: a's database is killed and
// the key deleted; b takes the lock again and serves; a rejoins. Nothing b
// acknowledged is lost.
func TestAutoLapseOwnPromotionIsNoProof(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.setAllowDual(true)
	aw.clock.advance(5 * time.Second)
	aw.etcd.setLockLease("b", 5555, 7, time.Time{})
	aw.demote("a", 2)
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	servingWithin(t, aw, b, 40)
	aw.etcd.setLockLease("a", 6666, 9, time.Time{})
	aw.demote("b", 3)
	aw.makeLeader("a")
	aw.pat("a").set(func(p *fakePatroni) { p.timeline = 3 })
	aw.clock.advance(30 * time.Second)
	mark := aw.mark()
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:synapse-postgres.kill") || !hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a's own promotion was taken as proof:\n%s", strings.Join(ev, "\n"))
	}
	aw.ticks(t, a, 2, time.Second)
	noClaimOrStart(t, a, aw.eventsSince(mark))
	aw.etcd.setLockLease("b", 5555, 11, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 4 })
	servingWithin(t, aw, b, 40)
	aw.ticks(t, a, 2, time.Second)
	aw.follow("a", 4)
	aw.ticks(t, a, 2, time.Second)
	if lapseOf(a) != nil {
		t.Fatalf("lapse not resolved after a followed b: %+v", lapseOf(a))
	}
	aw.assertNoViolations(t)
}

// Correction 3's case: a's Postgres runs again because b holds the lock, but
// before it is rewound b is lost; a's Patroni takes the lock and promotes its
// un-rewound database to a timeline above a's old one. That is not proof:
// a's database is killed, the key deleted, and the hold stays.
func TestAutoLapseUnrewoundPromotionIsNoProof(t *testing.T) {
	aw, a, _ := staleThaw(t)
	aw.etcd.setLockLease("b", 5555, 10, time.Time{})
	aw.makeLeader("b")
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	aw.ticks(t, a, 2, time.Second)
	if l := lapseOf(a); l == nil || l.PostgresHeld {
		t.Fatalf("while b holds the lock, a's Postgres may run: %+v", l)
	}
	if r := a.agent().Status(ctx); r.Healthy || !strings.Contains(strings.Join(r.Problems, "\n"), "claims nothing until it streams") {
		t.Fatalf("an unresolved lapse with Postgres running is not a problem: %v", r.Problems)
	}
	// b is lost; a's Patroni promotes the old data to timeline 2.
	aw.demote("b", 2)
	aw.etcd.setLockLease("a", 7777, 12, time.Time{})
	aw.makeLeader("a")
	aw.pat("a").set(func(p *fakePatroni) { p.timeline = 2 })
	mark := aw.mark()
	aw.ticks(t, a, 3, time.Second)
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:synapse-postgres.kill") || !hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a's un-rewound promotion was taken as proof:\n%s", strings.Join(ev, "\n"))
	}
	noClaimOrStart(t, a, ev)
	if l := lapseOf(a); l == nil || !l.PostgresHeld {
		t.Fatalf("lapse %+v, want held", l)
	}
}

// Correction 1: the record still at the epoch a had seen, but the key naming
// b, does not resolve the lapse: b may claim next, and a's stale Patroni may
// then take the key again. That order, played out: b claims epoch 2 and
// serves, the key names a again, and a fences and deletes it instead of
// claiming.
func TestAutoLapseKeyOfAnotherNodeIsNotEnough(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.setAllowDual(true)
	aw.clock.advance(30 * time.Second)
	// b took the lock and promoted, but has not claimed.
	aw.etcd.setLockLease("b", 5555, 7, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	mark := aw.mark()
	_ = autoTick(t, a)
	if r := aw.etcd.record(); r.Epoch != 1 {
		t.Fatalf("record %+v, want epoch 1 still", r)
	}
	if lapseOf(a) == nil {
		t.Fatal("record at epoch 1 with the key naming b resolved the lapse")
	}
	aw.setAllowDual(false)
	servingWithin(t, aw, b, 40)
	// A thawed etcd member revokes b's lease; a's stale Patroni takes the key.
	aw.etcd.setLockLease("a", 6666, 9, time.Time{})
	aw.demote("b", 2)
	aw.ticks(t, a, 3, time.Second)
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a did not delete the key:\n%s", strings.Join(ev, "\n"))
	}
	noClaimOrStart(t, a, ev)
	aw.assertNoViolations(t)
}

// Correction 2: the other node releases its record when its Patroni demotes
// on losing the key; a released record at an epoch a had not seen still
// means that node served.
func TestAutoLapseReleasedRecordCountsAsNewer(t *testing.T) {
	aw, a, b := staleThaw(t)
	aw.setAllowDual(false)
	aw.ticks(t, b, 3, time.Second)
	if r := aw.etcd.record(); r.Node != "b" || r.Epoch != 2 || !r.Released {
		t.Fatalf("record %+v, want b's epoch 2, released", r)
	}
	mark := aw.mark()
	_ = autoTick(t, a)
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:synapse-postgres.kill") || !hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a released record of b's was not taken as newer:\n%s", strings.Join(ev, "\n"))
	}
	if l := lapseOf(a); l == nil || !strings.Contains(l.Stale, "b has served at epoch 2") {
		t.Fatalf("lapse %+v", l)
	}
}

// Correction 4: an agent that starts, in the same boot, after this node's
// lock deadline treats it as a lapse. Here the agent was down while b took
// over and served and a's Patroni took the key again: it fences and deletes.
func TestAutoLapseNoticedAtAgentStart(t *testing.T) {
	aw, a, _ := staleThaw(t)
	aw.setAllowDual(false)
	aw.restartAuto(a)
	mark := aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:synapse-postgres.kill") || !hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a restarted agent did not treat the passed deadline as a lapse:\n%s", strings.Join(ev, "\n"))
	}
	if !strings.Contains(a.logs.String(), "ENDED BEFORE THIS AGENT STARTED") {
		t.Fatal("the lapse at start is not logged")
	}
	noClaimOrStart(t, a, ev)
}

// An agent restarted late while Patroni kept the lock on the same lease: the
// first read resolves the lapse, nothing is killed, and a keeps serving.
func TestAutoLapseAtStartPatroniKeptTheLock(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	aw.clock.advance(40 * time.Second)
	aw.restartAuto(a)
	mark := aw.mark()
	servingWithin(t, aw, a, 20)
	if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.kill") {
		t.Fatalf("killed:\n%s", strings.Join(ev, "\n"))
	}
	lapsedAndResolved(t, a, "on the same lease")
	aw.assertNoViolations(t)
}

// While a lapse holds the Postgres container (and Patroni in it) stopped,
// status says why Patroni does not answer.
func TestAutoLapsePatroniSilenceExplained(t *testing.T) {
	f := autoFacts{view: patroniView{asked: true, err: errors.New("connection refused"), why: "cannot reach Patroni: connection refused"},
		lapseHeld: true}
	p := strings.Join(autoProblems(f), "\n")
	if !strings.Contains(p, "kept stopped: this node's lock lapsed (D36)") || strings.Contains(p, "cannot reach Patroni") {
		t.Fatalf("problems: %s", p)
	}
}

// The hold survives an agent restart, and only the operator's promote ends
// it while no other node takes the lock.
func TestAutoLapseHoldSurvivesRestartAndPromoteEndsIt(t *testing.T) {
	aw, a, _ := staleThaw(t)
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	// The key is gone and b never takes the lock again (it is lost).
	aw.restartAuto(a)
	mark := aw.mark()
	aw.ticks(t, a, 3, time.Second)
	if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.start") {
		t.Fatalf("started after the agent restart:\n%s", strings.Join(ev, "\n"))
	}
	if r := a.agent().Status(ctx); r.Auto.Lapse == nil || !r.Auto.Lapse.PostgresHeld {
		t.Fatalf("lapse after restart %+v", r.Auto.Lapse)
	}
	var cre *ConfirmationRequiredError
	if _, err := a.agent().Promote(ctx, PromoteRequest{}); !errors.As(err, &cre) || !strings.Contains(cre.Prompt, "lapsed") {
		t.Fatalf("promote without confirmation: %v", err)
	}
	res, err := a.agent().Promote(ctx, PromoteRequest{Confirm: true})
	if err != nil || !strings.Contains(res.Message, "ended the hold") {
		t.Fatalf("promote: %+v %v", res, err)
	}
	mark = aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("not started after the promote:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	if r := a.agent().Status(ctx); r.Auto.Lapse != nil {
		t.Fatalf("lapse %+v", r.Auto.Lapse)
	}
}

// Review A: a read begun before the lapse was noticed resolves nothing. The
// guard can evaluate a read answered just before a freeze just after the
// thaw: it shows this node's key on the same lease and the record at the
// epoch it had seen, which would pass (i) and (iii). The agent only kills;
// the next read, begun after the notice, resolves the lapse (Patroni kept
// the lock here).
func TestAutoLapseOldReadResolvesNothing(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	ag.am.mu.Lock()
	ec := ag.am.etcd
	ag.am.mu.Unlock()
	old := ag.readStore(ctx, ec)
	if !old.ok() || old.lockHolder != "a" {
		t.Fatalf("read before the freeze: %+v", old)
	}
	aw.clock.advance(40 * time.Second)
	mark := aw.mark()
	ag.autoFence(ctx, patroniView{}, old, "guard")
	ev := aw.eventsSince(mark)
	if lapseOf(a) == nil {
		t.Fatal("a read from before the freeze resolved the lapse")
	}
	if !hasEvent(ev, "a:synapse-postgres.kill") || hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("with only an old read the agent kills and deletes nothing:\n%s", strings.Join(ev, "\n"))
	}
	if !strings.Contains(a.logs.String(), "began before the lapse was noticed") {
		t.Fatal("the kill does not say the read was old")
	}
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if lapseOf(a) != nil {
		t.Fatalf("a fresh read of the same lease did not resolve the lapse: %+v", lapseOf(a))
	}
	lapsedAndResolved(t, a, "on the same lease")
	// Kill first: one kill, then the held container is started again.
	servingWithin(t, aw, a, 20)
	if k := countEvent(aw.eventsSince(mark), "a:synapse-postgres.kill"); k != 1 {
		t.Fatalf("%d kills, want exactly one", k)
	}
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatal("the killed Postgres container was not started again")
	}
}

// The tick path's hole: the freeze lands between the poll's read and the
// fence hook, so the lapse is noticed with the tick's own read older than
// the notice. That read resolves nothing (it shows the same lease); the agent
// kills; the next tick's read resolves the lapse.
func TestAutoLapseFreezeAfterThePollRead(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	done := false
	aw.etcd.afterGet = func(node string) {
		if node == "a" && !done {
			done = true
			aw.clock.advance(40 * time.Second)
		}
	}
	mark := aw.mark()
	_ = autoTick(t, a)
	aw.etcd.afterGet = nil
	if !done {
		t.Fatal("the hook did not run")
	}
	if lapseOf(a) == nil {
		t.Fatal("the tick's read from before the freeze resolved the lapse")
	}
	if ev := aw.eventsSince(mark); !hasEvent(ev, "a:synapse-postgres.kill") || hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("with only an old read the agent kills and deletes nothing:\n%s", strings.Join(ev, "\n"))
	}
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if lapseOf(a) != nil {
		t.Fatalf("a fresh read of the same lease did not resolve the lapse: %+v", lapseOf(a))
	}
	lapsedAndResolved(t, a, "on the same lease")
	servingWithin(t, aw, a, 20)
	aw.assertNoViolations(t)
}

// Review B: with the timeline this node had as leader unknown, (ii) needs
// the lock holder to be the record's holder too: a replica streaming from a
// node that took the lock but has not claimed is not enough, and is once it
// has claimed.
func TestAutoLapseUnknownTimelineNeedsTheRecordHolder(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	ag := a.agent()
	ag.am.mu.Lock()
	ag.am.fence.heldTimeline = 0
	ag.am.mu.Unlock()
	aw.setAllowDual(true)
	aw.clock.advance(30 * time.Second)
	aw.etcd.setLockLease("b", 5555, 7, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	aw.follow("a", 2)
	mark := aw.mark()
	_ = autoTick(t, a)
	aw.setAllowDual(false)
	if l := lapseOf(a); l == nil || l.Timeline != 0 {
		t.Fatalf("lapse %+v, want one with the timeline unknown", l)
	}
	if r := aw.etcd.record(); r.Node != "a" {
		t.Fatalf("record %+v, want a's still", r)
	}
	aw.ticks(t, a, 2, time.Second)
	if lapseOf(a) == nil {
		t.Fatal("streaming from a lock holder that does not hold the record resolved a lapse of unknown timeline")
	}
	servingWithin(t, aw, b, 40)
	aw.ticks(t, a, 2, time.Second)
	if lapseOf(a) != nil {
		t.Fatalf("not resolved once b holds the lock and the record: %+v", lapseOf(a))
	}
	lapsedAndResolved(t, a, "the timeline this node had as leader is not known")
	noClaimOrStart(t, a, aw.eventsSince(mark))
	aw.assertNoViolations(t)
}

// lapseResolution case by case (D36, review A and B).
func TestLapseResolution(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	at := t0.Add(time.Second)
	l := lapseState{noticed: t0, fresh: t0, deadline: t0.Add(-30 * time.Second), lease: 0x10, seen: 4, timeline: 3}
	mine := storeView{at: at, lockFound: true, lockHolder: "a", lockLease: 0x10, recFound: true, rec: leaderRecord{Node: "a", Epoch: 4}}
	other := storeView{at: at, lockFound: true, lockHolder: "b", lockLease: 0x20, recFound: true, rec: leaderRecord{Node: "b", Epoch: 5}}
	streams := lapseFollow{at: at, asked: true, member: true, role: "replica", state: "streaming", streaming: true, leader: "b", timeline: 4,
		holderListed: true, holderHost: "site-b.e2e", holderPort: 5432,
		pgAt: at, pgAsked: true, pgStreaming: true, receivedTLI: 4, senderHost: "site-b.e2e", senderPort: 5432, rowPID: 100, procPID: 100,
		procStart: t0.Add(-10 * time.Second), lastMsgAge: 20 * time.Second, rcvTimeout: time.Minute}
	// Patroni's "streaming" is the walreceiver's flag: this node's own
	// Postgres must confirm it (D45).
	pgUnasked := streams
	pgUnasked.pgAsked = false
	pgStale := streams
	pgStale.pgStreaming = false
	pgOldTL := streams
	pgOldTL.receivedTLI = 3
	// The sender: the lock holder's host and port as Patroni's view lists
	// them (Patroni wrote them into primary_conninfo), in every form
	// sender_host takes.
	with := func(f func(*lapseFollow)) lapseFollow {
		fw := streams
		f(&fw)
		return fw
	}
	senderOther := with(func(fw *lapseFollow) { fw.senderHost = "site-c.e2e" })
	senderPort := with(func(fw *lapseFollow) { fw.senderPort = 5433 })
	senderNone := with(func(fw *lapseFollow) { fw.senderHost, fw.senderPort = "", 0 })
	senderSocket := with(func(fw *lapseFollow) { fw.senderHost = "/var/run/postgresql" })
	senderIP := with(func(fw *lapseFollow) { fw.holderHost, fw.senderHost = "100.64.0.2", "100.64.0.2" })
	senderIPOther := with(func(fw *lapseFollow) { fw.holderHost, fw.senderHost = "100.64.0.2", "100.64.0.1" })
	senderIPv6 := with(func(fw *lapseFollow) { fw.holderHost, fw.senderHost = "fd00::2", "[FD00::2]" })
	senderCase := with(func(fw *lapseFollow) { fw.senderHost = "SITE-B.e2e" })
	holderUnlisted := with(func(fw *lapseFollow) { fw.holderListed, fw.holderHost, fw.holderPort = false, "", 0 })
	holderNoPort := with(func(fw *lapseFollow) { fw.holderPort = 0 })
	// Neither side's host, or neither side's port, known: no match.
	bothNoHost := with(func(fw *lapseFollow) { fw.holderHost, fw.senderHost = "", "" })
	bothNoPort := with(func(fw *lapseFollow) { fw.holderPort, fw.senderPort = 0, 0 })
	// Each flag counts by itself, whatever the other fields say.
	viewNoAnswer := with(func(fw *lapseFollow) { fw.asked = false })
	holderFlagOff := with(func(fw *lapseFollow) { fw.holderListed = false })
	noProcess := with(func(fw *lapseFollow) { fw.rowPID, fw.procPID = 0, 0 })
	// The walreceiver process: its row's, started after the lock's end.
	rowNone := with(func(fw *lapseFollow) { fw.rowPID = 0 })
	rowOther := with(func(fw *lapseFollow) { fw.rowPID = 101 })
	startAtEnd := with(func(fw *lapseFollow) { fw.procStart = l.deadline })
	startBefore := with(func(fw *lapseFollow) { fw.procStart = l.deadline.Add(-time.Second) })
	startUnknown := with(func(fw *lapseFollow) { fw.procStart = time.Time{} })
	// The last message's time does not count: an idle primary's replica
	// that heard last 20 s ago, before the read began, follows (its
	// Streaming holds); a hung walreceiver does not stream.
	idle := with(func(fw *lapseFollow) { fw.lastMsgAge = 20 * time.Second })
	hung := with(func(fw *lapseFollow) { fw.pgStreaming, fw.lastMsgAge = false, 80*time.Second })
	pgAskedBefore := streams
	pgAskedBefore.pgAt = t0
	pgUnknownTL := streams
	pgUnknownTL.receivedTLI = 0
	withStale := l
	withStale.stale = "b has served at epoch 5"
	unknownTL := l
	unknownTL.timeline = 0
	newLease := mine
	newLease.lockLease = 0x30
	mineNewer := mine
	mineNewer.rec = leaderRecord{Node: "b", Epoch: 5, Released: true}
	oldRead := mine
	oldRead.at = t0.Add(-time.Second)
	otherOld := other
	otherOld.at = t0.Add(-time.Second)
	sameTL := streams
	sameTL.timeline = 3
	primary := streams
	primary.streaming, primary.role, primary.state = false, "leader", "running"
	askedBefore := streams
	askedBefore.at = t0
	fromElse := streams
	fromElse.leader = "c"
	otherNoClaim := other
	otherNoClaim.rec = leaderRecord{Node: "a", Epoch: 4, Released: true}
	unreadable := storeView{at: at, err: errors.New("deadline exceeded")}
	noLock := other
	noLock.lockFound = false
	mineNoRec := newLease
	mineNoRec.recFound = false
	noMember := lapseFollow{at: at, asked: true, leader: "b"}
	running := lapseFollow{at: at, asked: true, member: true, role: "replica", state: "running", leader: "b", timeline: 4}
	pgDown := pgUnasked
	pgDown.pgErr = errors.New("psql session ended")
	for _, c := range []struct {
		name string
		l    lapseState
		sv   storeView
		fw   lapseFollow
		want string // a substring of the reason, "" for unresolved
		wait string // for unresolved: the start of lapseWaiting's why
	}{
		{"(i) same lease", l, mine, lapseFollow{}, "same lease", ""},
		{"(iii) new lease, record seen", l, newLease, lapseFollow{}, "no other node served since", ""},
		{"no read", l, storeView{}, lapseFollow{}, "", "no read of the store"},
		{"store unreadable", l, unreadable, lapseFollow{}, "", "the store cannot be read"},
		{"old read", l, oldRead, lapseFollow{}, "", "no read begun after the lapse was noticed"},
		{"no lock", l, noLock, lapseFollow{}, "", "the store shows no member holding"},
		{"stale: no (i)", withStale, mine, lapseFollow{}, "", "the lock names this node, but another node served"},
		{"stale: no (iii)", withStale, newLease, lapseFollow{}, "", "the lock names this node, but another node served"},
		{"newer record, released: no (i)", l, mineNewer, lapseFollow{}, "", "the lock names this node, but another node served"},
		{"mine, record unreadable", l, mineNoRec, lapseFollow{}, "", "the lock names this node on a new lease, and the leader record"},
		{"(ii)", l, other, streams, "above 3", ""},
		{"(ii) on a stale lapse", withStale, other, streams, "above 3", ""},
		{"(ii) same timeline", l, other, sameTL, "", "Patroni's cluster view shows this node on timeline 3, not above 3"},
		{"(ii) own promotion", l, other, primary, "", "Patroni's cluster view shows this node as leader in state running"},
		{"(ii) member running", l, other, running, "", "Patroni's cluster view shows this node as replica in state running"},
		{"(ii) not listed", l, other, noMember, "", "Patroni's cluster view does not list this node"},
		{"(ii) from another node", l, other, fromElse, "", "Patroni's cluster view names c as leader, not the lock holder b"},
		{"(ii) old read", l, otherOld, streams, "", "no read begun after the lapse was noticed"},
		{"(ii) cluster asked before the read", l, other, askedBefore, "", "Patroni's cluster view was asked before"},
		{"(ii) not asked", l, other, lapseFollow{}, "", "Patroni's cluster view was not asked"},
		{"(ii) no answer", l, other, lapseFollow{at: at}, "", "this node's Patroni does not answer"},
		{"(ii) timeline unknown, holder claimed", unknownTL, other, streams, "not known", ""},
		{"(ii) timeline unknown, holder did not claim", unknownTL, otherNoClaim, streams, "", "the timeline this node led on is not known"},
		{"(ii) own Postgres not asked", l, other, pgUnasked, "", "this node's Postgres does not run in recovery"},
		{"(ii) own Postgres does not answer", l, other, pgDown, "", "this node's Postgres does not answer"},
		{"(ii) own walreceiver not streaming", l, other, pgStale, "", "this node's walreceiver does not stream"},
		{"(ii) own walreceiver on the old timeline", l, other, pgOldTL, "", "this node's walreceiver is on timeline 3, not above 3"},
		{"(ii) idle primary, last message before the read", l, other, idle, "above 3", ""},
		{"(ii) hung walreceiver", l, other, hung, "", "this node's walreceiver does not stream"},
		{"(ii) sender another host", l, other, senderOther, "",
			"this node's walreceiver is connected to site-c.e2e:5432, not to site-b.e2e:5432, where Patroni's cluster view lists the lock holder b"},
		{"(ii) sender another port", l, other, senderPort, "", "this node's walreceiver is connected to site-b.e2e:5433, not to site-b.e2e:5432"},
		{"(ii) no sender", l, other, senderNone, "", "this node's walreceiver is connected to no sender, not to site-b.e2e:5432"},
		{"(ii) sender a socket", l, other, senderSocket, "",
			"this node's walreceiver is connected to /var/run/postgresql:5432, not to site-b.e2e:5432"},
		{"(ii) sender an IP address", l, other, senderIP, "above 3", ""},
		{"(ii) sender another IP address", l, other, senderIPOther, "", "this node's walreceiver is connected to 100.64.0.1:5432, not to 100.64.0.2:5432"},
		{"(ii) sender an IPv6 address", l, other, senderIPv6, "above 3", ""},
		{"(ii) sender in other case", l, other, senderCase, "above 3", ""},
		{"(ii) holder not listed", l, other, holderUnlisted, "", "Patroni's cluster view lists no host for the lock holder b"},
		{"(ii) holder without a port", l, other, holderNoPort, "", "this node's walreceiver is connected to site-b.e2e:5432, not to site-b.e2e:0"},
		{"(ii) no host on either side", l, other, bothNoHost, "", "this node's walreceiver is connected to no sender, not to no sender"},
		{"(ii) no port on either side", l, other, bothNoPort, "", "this node's walreceiver is connected to site-b.e2e:0, not to site-b.e2e:0"},
		{"(ii) view did not answer, fields set", l, other, viewNoAnswer, "", "this node's Patroni does not answer"},
		{"(ii) holder not listed, address set", l, other, holderFlagOff, "", "Patroni's cluster view lists no host for the lock holder b"},
		{"(ii) no walreceiver row or process", l, other, noProcess, "", "this node's walreceiver row (PID 0) is not the walreceiver process Postgres lists (PID 0)"},
		{"(ii) no walreceiver row", l, other, rowNone, "", "this node's walreceiver row (PID 0) is not the walreceiver process Postgres lists (PID 100)"},
		{"(ii) row of another process", l, other, rowOther, "", "this node's walreceiver row (PID 101) is not the walreceiver process"},
		{"(ii) walreceiver started at the lock's end", l, other, startAtEnd, "", "this node's walreceiver process (PID 100) started at 2026-12-11T11:59:30Z, not after"},
		{"(ii) walreceiver started before the lock's end", l, other, startBefore, "", "this node's walreceiver process (PID 100) started at"},
		{"(ii) walreceiver start unknown", l, other, startUnknown, "", "this node's walreceiver process (PID 100) started at"},
		{"(ii) own Postgres asked before the read", l, other, pgAskedBefore, "", "this node's Postgres was asked before"},
		{"(ii) timeline unknown, walreceiver on none", unknownTL, other, pgUnknownTL, "", "this node's walreceiver is on timeline 0, not above 0"},
		{"key of another node, record seen", l, otherNoClaim, lapseFollow{}, "", "Patroni's cluster view was not asked"},
	} {
		got := lapseResolution("a", c.l, c.sv, c.fw)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
		if got != "" {
			continue
		}
		w := lapseWaiting("a", c.l, c.sv, c.fw)
		if !strings.HasPrefix(w.why, c.wait) || c.wait == "" {
			t.Errorf("%s: waiting %q, want %q", c.name, w.why, c.wait)
		}
	}
}

// Review C, correction 1's interleaving, inside one tick: a's read (one
// transaction) shows the record at epoch 1 and the key naming b; right after
// it, before a decides, b claims epoch 2, b's lease is revoked and a's stale
// Patroni creates the key. a decides on its snapshot (unresolved: the key
// names b), and the next read shows the record at epoch 2 with the key
// naming a: a kills and deletes; it never claims.
func TestAutoLapseInterleavingAfterTheRead(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.setAllowDual(true)
	aw.clock.advance(30 * time.Second)
	aw.etcd.setLockLease("b", 5555, 7, time.Time{})
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	done := false
	aw.etcd.afterGet = func(node string) {
		if node != "a" || done {
			return
		}
		done = true
		rec, _ := json.Marshal(leaderRecord{Node: "b", Epoch: 2})
		aw.etcd.put(leaderKey("synha"), rec)
		aw.etcd.setLockLease("a", 6666, 9, time.Time{})
	}
	mark := aw.mark()
	_ = autoTick(t, a)
	aw.etcd.afterGet = nil
	if !done {
		t.Fatal("the hook did not run")
	}
	if lapseOf(a) == nil {
		t.Fatal("the lapse was resolved on a read showing the key naming b")
	}
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:synapse-postgres.kill") || !hasEvent(ev, "a:delete-lock:a") {
		t.Fatalf("a did not kill and delete once it read the record at epoch 2 with the key naming a:\n%s", strings.Join(ev, "\n"))
	}
	noClaimOrStart(t, a, ev)
	if l := lapseOf(a); l == nil || !strings.Contains(l.Stale, "b has served at epoch 2") {
		t.Fatalf("lapse %+v", l)
	}
}
