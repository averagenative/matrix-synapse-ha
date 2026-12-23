package agent

import (
	"strings"
	"testing"
	"time"
	"unsafe"
)

// withWallStep is t with its wall-clock reading moved by d and its monotonic
// reading kept: what time.Now reads after the wall clock was stepped by d.
// The time package cannot make such a time, so this copies t's monotonic
// reading into t.Add(d). time.Time is {wall uint64; ext int64; loc
// *Location}, and ext holds the monotonic reading when there is one;
// checkWallStep fails the tests that use it if that ever changes. A t without
// a monotonic reading is only moved.
func withWallStep(t time.Time, d time.Duration) time.Time {
	type rawTime struct {
		wall uint64
		ext  int64
		loc  *time.Location
	}
	u := t.Add(d)
	if unsafe.Sizeof(rawTime{}) == unsafe.Sizeof(t) && strings.Contains(t.String(), " m=") {
		(*rawTime)(unsafe.Pointer(&u)).ext = (*rawTime)(unsafe.Pointer(&t)).ext
	}
	return u
}

// checkWallStep fails the test unless withWallStep moves the wall reading
// alone.
func checkWallStep(t *testing.T) {
	t.Helper()
	now := time.Now()
	u := withWallStep(now, 30*time.Second)
	if mono, wall := u.Sub(now), u.Round(0).Sub(now.Round(0)); mono != 0 || wall != 30*time.Second {
		t.Fatalf("withWallStep: monotonic moved %v, wall %v; want 0 and 30s (time.Time's layout changed?)", mono, wall)
	}
}

// monoClock starts the world clock at a time with a monotonic reading, so
// that a node's wall-clock step (stepWall) is not time passing on its
// monotonic clock. Call it before any node is added.
func (aw *autoWorld) monoClock() {
	aw.clock.set(time.Now())
	aw.mu.Lock()
	aw.bootAt = aw.clock.now().Add(-time.Hour)
	aw.mu.Unlock()
}

// wallStepPastTheLock is a serving at epoch 1 and b its streaming replica, on
// a world clock with a monotonic reading. Patroni keeps renewing a's lock
// (the store shows 25s left at every read), so a's lock deadline is about
// 25s ahead of a's last read.
func wallStepPastTheLock(t *testing.T) (*autoWorld, *node, *node) {
	t.Helper()
	checkWallStep(t)
	aw := newAutoWorld(t)
	aw.monoClock()
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if r := a.agent().Status(ctx); r.Node.Epoch != 1 {
		t.Fatalf("a serves at epoch %d, want 1", r.Node.Epoch)
	}
	return aw, a, b
}

// afterWallStep checks what the three cases have in common once a serves
// again: the lapse was noticed and resolved on the same lease (Patroni kept
// the lock: D36 (i)); Synapse was stopped and started again at the same
// epoch, without a new claim or a release; b neither claimed nor started
// anything; a killed its Postgres container kills times and started it
// again after each kill; and no invariant broke.
func afterWallStep(t *testing.T, aw *autoWorld, a, b *node, mark, kills int) {
	t.Helper()
	ev := aw.eventsSince(mark)
	if lapseOf(a) != nil {
		t.Fatalf("lapse not resolved: %+v", lapseOf(a))
	}
	lapsedAndResolved(t, a, "on the same lease")
	if !hasEvent(ev, "a:synapse.stop") || !hasEvent(ev, "a:synapse.start") {
		t.Fatalf("Synapse was not stopped and started again:\n%s", strings.Join(ev, "\n"))
	}
	for _, e := range ev {
		if strings.HasPrefix(e, "a:epoch@") || strings.HasPrefix(e, "a:released@") {
			t.Fatalf("a wrote its record (%s); the step must not claim, re-claim or release:\n%s", e, strings.Join(ev, "\n"))
		}
	}
	if r := a.agent().Status(ctx); r.Node.Epoch != 1 || !a.synapseRunning() {
		t.Fatalf("a: epoch %d, Synapse running %v; want epoch 1, running", r.Node.Epoch, a.synapseRunning())
	}
	noClaimOrStart(t, b, ev)
	if k, s := countEvent(ev, "a:synapse-postgres.kill"), countEvent(ev, "a:synapse-postgres.start"); k != kills || s != kills {
		t.Fatalf("a's Postgres container: %d kills and %d starts, want %d of each:\n%s", k, s, kills, strings.Join(ev, "\n"))
	}
	aw.assertNoViolations(t)
}

// tickBoth is one second of the cluster: both agents tick, then the world
// clock advances.
func tickBoth(t *testing.T, aw *autoWorld, a, b *node) {
	t.Helper()
	_ = autoTick(t, a)
	_ = autoTick(t, b)
	aw.clock.advance(time.Second)
}

// A forward wall-clock step on the leader past its lock's deadline, with the
// agent running on time. The lease ends on the wall clock (D32), so the
// lease guard stops Synapse within its poll; the watchdog's guard leaves the
// lock to the tick, which ran less than fenceGuardStale ago on the monotonic
// clock. The next tick notices the lapse (D36: the deadline has come on the
// wall clock, and the evaluation before the step was before rule (b)'s
// time) before its poll, and its poll read, begun after the notice, shows
// a's key on the same lease: the lapse is resolved at once, nothing is
// killed, and a starts Synapse again at epoch 1.
func TestAutoWallStepPastTheLockDeadline(t *testing.T) {
	aw, a, b := wallStepPastTheLock(t)
	mark := aw.mark()
	c0 := a.agent().serveClock()
	aw.stepWall("a", 30*time.Second)
	if c1 := a.agent().serveClock(); c1.Mono != c0.Mono || c1.Boot != c0.Boot || c1.Wall.Sub(c0.Wall) != 30*time.Second {
		t.Fatalf("the step moved the machine's clocks from %+v to %+v; want the wall clock alone, by 30s", c0, c1)
	}
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatalf("the lease guard did not stop Synapse after the wall clock passed the stop point:\n%s",
			strings.Join(aw.eventsSince(mark), "\n"))
	}
	if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.kill") {
		t.Fatalf("the watchdog's guard killed although the tick ran a second ago:\n%s", strings.Join(ev, "\n"))
	}
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if lapseOf(a) != nil {
		t.Fatalf("the tick's own read, begun after the notice, did not resolve the lapse: %+v", lapseOf(a))
	}
	serveOne(t, aw, a, b, 20)
	for i := 0; i < 5; i++ {
		tickBoth(t, aw, a, b)
	}
	afterWallStep(t, aw, a, b, mark, 0)
}

// The step lands inside a tick, between its poll read and the watchdog's
// hook (the hole TestAutoLapseFreezeAfterThePollRead covers for a freeze;
// the read takes 10ms of every clock, as a real one takes some): the lapse
// is noticed with only a read older than the notice, so the agent
// kills its Postgres container first (D36) and decides nothing else; the
// next tick's read resolves the lapse, the container is started again, and
// a serves at epoch 1. One needless kill: the cost D36 accepts.
func TestAutoWallStepInsideTheTick(t *testing.T) {
	aw, a, b := wallStepPastTheLock(t)
	done := false
	aw.etcd.afterGet = func(node string) {
		if node == "a" && !done {
			done = true
			aw.clock.advance(10 * time.Millisecond)
			aw.stepWall("a", 30*time.Second)
		}
	}
	mark := aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	aw.etcd.afterGet = nil
	if !done {
		t.Fatal("the hook did not run")
	}
	if lapseOf(a) == nil {
		t.Fatal("no lapse noticed")
	}
	if ev := aw.eventsSince(mark); !hasEvent(ev, "a:synapse-postgres.kill") || hasEvent(ev, "a:delete-lock:a") || a.synapseRunning() {
		t.Fatalf("with only an old read the agent kills, deletes nothing, and Synapse stops (running %v):\n%s",
			a.synapseRunning(), strings.Join(ev, "\n"))
	}
	serveOne(t, aw, a, b, 20)
	for i := 0; i < 5; i++ {
		tickBoth(t, aw, a, b)
	}
	afterWallStep(t, aw, a, b, mark, 1)
}

// The step while the tick is late by fenceGuardStale (2s): the watchdog's
// guard reads the store itself (the read takes 10ms, as a real one takes
// some), and its read began before the lapse it then notices, so it kills
// first; the next tick resolves the lapse as above.
func TestAutoWallStepWhileTheTickIsLate(t *testing.T) {
	aw, a, b := wallStepPastTheLock(t)
	mark := aw.mark()
	aw.clock.advance(2 * time.Second)
	aw.stepWall("a", 30*time.Second)
	aw.etcd.afterGet = func(node string) {
		if node == "a" {
			aw.clock.advance(10 * time.Millisecond)
		}
	}
	a.agent().guardOnce(ctx)
	aw.etcd.afterGet = nil
	ev := aw.eventsSince(mark)
	if !hasEvent(ev, "a:synapse-postgres.kill") || a.synapseRunning() {
		t.Fatalf("the guards: Postgres killed %v, Synapse running %v; want killed and stopped:\n%s",
			hasEvent(ev, "a:synapse-postgres.kill"), a.synapseRunning(), strings.Join(ev, "\n"))
	}
	if lapseOf(a) == nil {
		t.Fatal("the guard's own read, begun before the notice, resolved the lapse")
	}
	// The kill is not repeated while the tick is still late.
	aw.clock.advance(time.Second)
	a.agent().guardOnce(ctx)
	if k := countEvent(aw.eventsSince(mark), "a:synapse-postgres.kill"); k != 1 {
		t.Fatalf("%d kills before the tick ran again, want 1", k)
	}
	serveOne(t, aw, a, b, 20)
	for i := 0; i < 5; i++ {
		tickBoth(t, aw, a, b)
	}
	afterWallStep(t, aw, a, b, mark, 1)
}

// After the kill the lock moves: a's Patroni, killed with its container,
// stopped renewing it, and once it expired b's Patroni took it and promoted
// (timeline 2). The step made no earlier claim possible: a released its
// record only after its Synapse was confirmed stopped (D20), b claimed only
// after that release and started Synapse after its claim, and a started
// nothing after the step. Had a not released, b would wait
// auto.serve_lease + 2s from its claim; either way, no overlap.
func TestAutoWallStepKillThenTheLockMoves(t *testing.T) {
	aw, a, b := wallStepPastTheLock(t)
	done := false
	aw.etcd.afterGet = func(node string) {
		if node == "a" && !done {
			done = true
			aw.clock.advance(10 * time.Millisecond)
			aw.stepWall("a", 30*time.Second)
		}
	}
	mark := aw.mark()
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	aw.etcd.afterGet = nil
	if ev := aw.eventsSince(mark); !hasEvent(ev, "a:synapse-postgres.kill") || a.synapseRunning() {
		t.Fatalf("want a's Postgres killed and its Synapse stopped:\n%s", strings.Join(ev, "\n"))
	}
	aw.makeReplica("a")
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	serveOne(t, aw, b, a, 40)
	ev := aw.eventsSince(mark)
	at := func(want string) int {
		for i, e := range ev {
			if e == want {
				return i
			}
		}
		t.Fatalf("no %s:\n%s", want, strings.Join(ev, "\n"))
		return -1
	}
	stop, rel, claim, start := at("a:synapse.stop"), at("a:released@1"), at("b:epoch@2"), at("b:synapse.start")
	if stop > rel || rel > claim || claim > start {
		t.Fatalf("want a's stop, a's release, b's claim, b's start in that order:\n%s", strings.Join(ev, "\n"))
	}
	for _, e := range ev {
		if strings.HasPrefix(e, "a:epoch@") || e == "a:synapse.start" {
			t.Fatalf("a: %s after the step:\n%s", e, strings.Join(ev, "\n"))
		}
	}
	aw.assertNoViolations(t)
}

// A forward step smaller than the lock's deadline but past the lease's stop
// point (D39's case): Synapse is stopped once and started again at the same
// epoch; no lapse, nothing killed.
func TestAutoWallStepPastTheStopPointOnly(t *testing.T) {
	aw, a, b := wallStepPastTheLock(t)
	mark := aw.mark()
	aw.stepWall("a", 15*time.Second)
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("the lease guard did not stop Synapse after the wall clock passed the stop point")
	}
	serveOne(t, aw, a, b, 20)
	for i := 0; i < 5; i++ {
		tickBoth(t, aw, a, b)
	}
	ev := aw.eventsSince(mark)
	if strings.Contains(a.logs.String(), "LEADER LOCK LAPSED") || hasEvent(ev, "a:synapse-postgres.kill") {
		t.Fatalf("a 15s step is not a lapse (the lock has about 25s left):\n%s", strings.Join(ev, "\n"))
	}
	for _, e := range ev {
		if strings.HasPrefix(e, "a:epoch@") || strings.HasPrefix(e, "a:released@") {
			t.Fatalf("a wrote its record (%s):\n%s", e, strings.Join(ev, "\n"))
		}
	}
	noClaimOrStart(t, b, ev)
	if r := a.agent().Status(ctx); r.Node.Epoch != 1 {
		t.Fatalf("epoch %d", r.Node.Epoch)
	}
	aw.assertNoViolations(t)
}

// The lapse's log line after a wall step: the time past the deadline on the
// wall clock, and how far before it the monotonic clock still is, never a
// negative "after it".
func TestAutoLapseGoneMessage(t *testing.T) {
	deadline := time.Now()
	if got := lapseGone(deadline.Add(23*time.Second), deadline); !strings.Contains(got, "until 23s after it") {
		t.Fatalf("on time: %q", got)
	}
	noticed := withWallStep(deadline.Add(-2*time.Second), 30*time.Second)
	checkWallStep(t)
	got := lapseGone(noticed, deadline)
	if !strings.Contains(got, "passed the lock's end 28s ago") || !strings.Contains(got, "still 2s before it") ||
		strings.Contains(got, "-") {
		t.Fatalf("after a wall step: %q", got)
	}
}
