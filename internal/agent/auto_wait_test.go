package agent

// The serving lease, the claim's wait and the watchdog under the
// interleavings of the second adversarial review (C1 to C7, P1 to P6). Each
// test names the rule it holds the code to.

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// seedRecord writes the leader record directly, as another node would have.
func seedRecord(aw *autoWorld, rec leaderRecord) {
	val, _ := json.Marshal(rec)
	aw.etcd.put(leaderKey("synha"), val)
}

// noStartFor ticks n every second for k ticks and fails if Synapse starts
// before the claim's wait, counted from claimAt, is over.
func noStartFor(t *testing.T, aw *autoWorld, n *node, k int, claimAt time.Time) {
	t.Helper()
	wait := n.cfg.Auto.ServeLease + config.ServeLeaseSlack
	for i := 0; i < k; i++ {
		aw.clock.advance(time.Second)
		_ = autoTick(t, n)
		if n.synapseRunning() && aw.clock.now().Sub(claimAt) < wait {
			t.Fatalf("Synapse started %s after the claim over an unreleased record (the wait is %s); record %+v\n%s",
				aw.clock.now().Sub(claimAt), wait, aw.etcd.record(), strings.Join(aw.eventsCopy(), "\n"))
		}
	}
}

// C1: a claim over b's unreleased record whose answer is lost, then a tick in
// which Patroni does not answer, then Patroni says yes again. The node must
// neither release its unwaited claim nor claim again without the wait.
func TestAutoClaimWaitSurvivesALostAnswer(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	seedRecord(aw, leaderRecord{Node: "b", Epoch: 5}) // b did not release: b may still serve
	aw.clock.advance(30 * time.Second)                // this agent process is older than L+2
	aw.etcd.fault("a", "unknown-applied")
	mustAutoTick(t, a) // claims a@6; the answer is lost
	claimAt := aw.clock.now()
	if r := aw.etcd.record(); r.Node != "a" || r.Epoch != 6 {
		t.Fatalf("record %+v", r)
	}
	aw.pat("a").set(func(p *fakePatroni) { p.statusErr = errors.New("context deadline exceeded") })
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if r := aw.etcd.record(); r.Released {
		t.Fatalf("the node released its own claim while that claim's wait ran: %+v", r)
	}
	aw.pat("a").set(func(p *fakePatroni) { p.statusErr = nil })
	noStartFor(t, aw, a, 25, claimAt)
	if !a.synapseRunning() {
		t.Fatalf("Synapse not started after the wait\n%s", strings.Join(aw.eventsCopy(), "\n"))
	}
}

// C2: a switchover asked for while the claim's wait runs is refused, and
// the wait is not cut short by anything it does.
func TestAutoSwitchoverIsRefusedDuringTheClaimWait(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.addData("b", autoOpts{})
	seedRecord(aw, leaderRecord{Node: "b", Epoch: 5})
	aw.clock.advance(30 * time.Second)
	mustAutoTick(t, a) // claims a@6 over b@5, not released: waits
	claimAt := aw.clock.now()
	if a.synapseRunning() || !hasWarning(a, wAutoWait) {
		t.Fatal("expected the claim's wait")
	}
	aw.pat("a").set(func(p *fakePatroni) {
		p.switchoverErr = &patroni.APIError{Status: 503, Message: "Switchover failed"}
	})
	aw.clock.advance(time.Second)
	_, err := a.agent().autoSwitchover(context.Background())
	if err == nil || !strings.Contains(err.Error(), "wait") {
		t.Fatalf("switchover during the wait: %v", err)
	}
	if r := aw.etcd.record(); r.Released {
		t.Fatalf("record released during the wait: %+v", r)
	}
	noStartFor(t, aw, a, 25, claimAt)
	if !a.synapseRunning() {
		t.Fatal("Synapse not started after the wait")
	}
}

// C5: an operation holds the node (no ticks) for longer than the lock's
// remaining life at the last tick while Patroni renews normally. The
// watchdog reads the store itself before it acts on its stale deadline, and
// does not kill a healthy primary.
func TestAutoWatchdogReadsTheStoreBeforeAStaleKill(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ctx := context.Background()
	if err := a.agent().acquire(ctx, "switchover"); err != nil {
		t.Fatal(err)
	}
	defer a.agent().release()
	mark := aw.mark()
	for i := 0; i < 60; i++ {
		aw.clock.advance(time.Second)
		a.agent().fenceGuardOnce(ctx)
	}
	for _, e := range aw.eventsSince(mark) {
		if strings.Contains(e, "synapse-postgres.kill") {
			t.Fatalf("the watchdog killed a healthy primary while an operation held the node; lock holder %q\n%s",
				aw.etcd.lockHolderNow(), strings.Join(aw.eventsSince(mark), "\n"))
		}
	}
}

// Rule (b) on time when the store cannot be read (seen in the end-to-end
// suite, LeaderPaused: the kill came 0.5 s instead of 2 s before the lock's
// expiry). The guard's own read begins the read budget before rule (b) acts
// and fails before then; its evaluation of that failed read must not keep the
// guard from acting when rule (b)'s time comes.
func TestAutoWatchdogActsOnTimeAfterItsOwnFailedRead(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	ag.am.mu.Lock()
	deadline := ag.am.fence.deadline
	ag.am.mu.Unlock()
	if deadline.IsZero() {
		t.Fatal("setup: no lock deadline")
	}
	// The agent is cut off from the store (Patroni, paused, renews nothing it
	// could see either); no tick reads.
	aw.etcd.setDown("a", true)
	fireAt := deadline.Add(-fenceMargin)
	mark := aw.mark()
	aw.clock.advance(fireAt.Add(-fenceGuardRead + 200*time.Millisecond).Sub(aw.clock.now()))
	ag.fenceGuardOnce(ctx)
	if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
		t.Fatalf("killed %v before rule (b)'s time", fireAt.Sub(aw.clock.now()))
	}
	aw.clock.advance(fireAt.Sub(aw.clock.now()))
	ag.fenceGuardOnce(ctx)
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
		t.Fatalf("no kill at rule (b)'s time, %v before the lock's deadline; last check: %s", fenceMargin, ag.fenceStatus(patroniView{}).LastCheck)
	}
}

// C7: the handover marks the record released before it asks Patroni, so
// that the other node needs no wait.
func TestAutoHandoverReleasesTheRecord(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true, configure: func(c *config.Config) { c.Auto.Patroni.HandoverAfterRestarts = 2 }})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	var atSwitchover leaderRecord
	aw.pat("a").set(func(p *fakePatroni) {
		p.onSwitchover = func(string, string) { atSwitchover = aw.etcd.record() }
	})
	a.unhealthy.Store(true)
	aw.ticks(t, a, 7, time.Second)
	if aw.pat("a").switchoverCount() != 1 {
		t.Fatalf("switchovers = %d", aw.pat("a").switchoverCount())
	}
	if atSwitchover.Node != "a" || !atSwitchover.Released {
		t.Fatalf("record when Patroni was asked to switch over: %+v, want a's, released", atSwitchover)
	}
}

// C3: the guard's stop at the end of the serving lease does not wait for the
// watchdog, which a tick's long fence check holds.
func TestAutoLeaseStopIsIndependentOfTheWatchdog(t *testing.T) {
	aw := newAutoWorld(t)
	aw.etcd.mu.Lock()
	aw.etcd.lockTTL = 8 * time.Second // the lock's remaining life at the last read
	aw.etcd.mu.Unlock()
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	ag.am.fenceMu.Lock() // a tick inside fenceCheck (probe, kill, restart: up to ~20 s)
	gctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); ag.autoGuard(gctx) }()
	aw.clock.advance(7 * time.Second) // the watchdog's deadline nears, and the store is "stale"
	time.Sleep(600 * time.Millisecond)
	aw.clock.advance(10 * time.Second) // the serving lease is over (stop at confirmation + 12 s)
	deadline := time.Now().Add(3 * time.Second)
	for a.synapseRunning() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	still := a.synapseRunning()
	ag.am.fenceMu.Unlock()
	cancel()
	<-done
	if still {
		t.Fatal("the serving lease ended, but Synapse was not stopped while the watchdog was busy")
	}
}

// C6: restarts after health checks that fail by timing out count, so the
// handover fires; the start guard asks again rather than refusing an answer
// that is old only because the check took its time.
func TestAutoHealthRestartsCountWhenTheCheckTimesOut(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true, configure: func(c *config.Config) { c.Auto.Patroni.HandoverAfterRestarts = 2 }})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	aw.healthDelay.Store(int64(5 * time.Second))
	a.unhealthy.Store(true)
	aw.ticks(t, a, 40, time.Second)
	st := a.agent().gate.Status()
	if aw.pat("a").switchoverCount() == 0 {
		t.Fatalf("Synapse failed its health checks for 40 ticks, %d restarts counted, and no handover was requested (last error %q)",
			st.Restarts, st.LastError)
	}
}

// P1 and D33: a start request that returned an error may still be carried
// out by the engine. Its start token is deleted at once, so the late start
// finds none and the container exits before Synapse runs; until the delete
// is confirmed, nothing is released and a stop is issued whatever the engine
// reports; after it, the record is released without the fixed 30 s window.
func TestAutoUncertainStartIsStoppedAndNotReleased(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	ctx := context.Background()
	// Synapse exits; the agent's start request then fails on the client's
	// side, and the engine carries it out later.
	a.fake.SetRunning("synapse", false)
	aw.inject("a", "synapse.start", false)
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	if a.synapseRunning() {
		t.Fatal("the start was expected to fail")
	}
	if _, err := os.Stat(filepath.Join(a.cfg.Synapse.StartTokenDir, startTokenFile)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the failed start's token is still there: %v", err)
	}
	failedAt := aw.clock.now()
	// Patroni hands the lock to b.
	aw.makeReplica("a")
	aw.makeLeader("b")
	aw.clock.advance(time.Second)
	mark := aw.mark()
	_ = autoTick(t, a)
	// The engine carries out the start now: the gate finds no token.
	_ = a.eng.Start(ctx, "synapse")
	if a.synapseRunning() || !hasEvent(aw.eventsSince(mark), "a:synapse.gate-refused") {
		t.Fatalf("the late start ran Synapse:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	a.agent().guardOnce(ctx)
	released := time.Time{}
	for i := 0; i < 10 && released.IsZero(); i++ {
		aw.clock.advance(time.Second)
		_ = autoTick(t, a)
		if aw.etcd.record().Released {
			released = aw.clock.now()
		}
	}
	if released.IsZero() || released.Sub(failedAt) > 5*time.Second {
		t.Fatalf("released %v after the failed start, want within a few ticks once its token is gone", released.Sub(failedAt))
	}
}

// D33: when the failed start's token cannot be deleted, the start stays in
// doubt until the token's time has passed: no release before then, and the
// late start still runs Synapse only before that time.
func TestAutoUndeletableTokenHoldsTheReleaseUntilItsTime(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	a.fake.SetRunning("synapse", false)
	aw.inject("a", "synapse.start", false)
	dir := a.cfg.Synapse.StartTokenDir
	// The start's token is written, then the directory becomes read-only:
	// the delete after the failure fails.
	a.eng.pre = func(cid, verb string) {
		if cid == "synapse" && verb == "start" {
			_ = os.Chmod(dir, 0o500)
		}
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	a.eng.pre = nil
	until, ok := a.agent().startTokenBoot()
	if !ok {
		t.Fatal("setup: no token left behind")
	}
	aw.makeReplica("a")
	aw.makeLeader("b")
	before := func() bool { _, up, _ := aw.bootClock(); return up < until.Up+startTokenMargin }
	for before() {
		aw.clock.advance(500 * time.Millisecond)
		_ = autoTick(t, a)
		if aw.etcd.record().Released && before() {
			t.Fatal("released before the undeletable token's time")
		}
	}
	// Past its time (on the boot clock) it lets no start through: the release
	// follows although the file is still there, and it is deleted once it
	// can be.
	for i := 0; i < 5 && !aw.etcd.record().Released; i++ {
		aw.clock.advance(time.Second)
		_ = autoTick(t, a)
	}
	if !aw.etcd.record().Released {
		t.Fatal("not released after the token's time")
	}
	if _, ok := a.agent().startTokenBoot(); !ok {
		t.Fatal("setup: the token's file went away although its directory is read-only")
	}
	_ = os.Chmod(dir, 0o700)
	for i := 0; i < 3; i++ {
		aw.clock.advance(time.Second)
		_ = autoTick(t, a)
	}
	if _, ok := a.agent().startTokenBoot(); ok {
		t.Fatal("a token past its time is left on disk once it can be deleted")
	}
}

// P2: an agent restart during a claim's wait, with Synapse started meanwhile
// by the operator (`compose up -d`), does not adopt that Synapse: the wait
// is in the state file, and Synapse stays down until it is over.
func TestAutoRestartDoesNotAdoptASynapseDuringTheWait(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	seedRecord(aw, leaderRecord{Node: "b", Epoch: 5})
	aw.clock.advance(30 * time.Second)
	mustAutoTick(t, a) // claims a@6 over b@5, not released: waits
	claimAt := aw.clock.now()
	if a.synapseRunning() {
		t.Fatal("expected the claim's wait")
	}
	aw.clock.advance(2 * time.Second)
	_ = a.fake.Start(context.Background(), "synapse")
	aw.restartAuto(a)
	_ = autoTick(t, a)
	if a.synapseRunning() {
		t.Fatalf("the restarted agent left Synapse running %s into the claim's wait", aw.clock.now().Sub(claimAt))
	}
	noStartFor(t, aw, a, 25, claimAt)
	if !a.synapseRunning() {
		t.Fatal("Synapse not started after the wait")
	}
}

// P3: an agent that has just started on a node whose Patroni does not
// answer at all, while the store shows the other node holding the lock and
// the local Postgres answers pg_is_in_recovery() = false, kills it although
// it never saw this node lead. With no definite answer it does not, and
// with no other holder (a first bring-up) it does not look at all.
func TestAutoWatchdogUnarmedActsOnADefinitePrimary(t *testing.T) {
	setup := func(t *testing.T) (*autoWorld, *node) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{})
		b := aw.addData("b", autoOpts{leader: true})
		serving(t, aw, b)
		a.pg.set(func(p *fakePG) { p.primary = true })
		aw.pat("a").set(func(p *fakePatroni) { p.err = errors.New("connection refused") })
		aw.restartAuto(a)
		return aw, a
	}
	t.Run("definite primary", func(t *testing.T) {
		aw, a := setup(t)
		mark := aw.mark()
		aw.ticks(t, a, 2, time.Second)
		if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
			t.Fatalf("an orphaned primary was not killed:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
		}
	})
	t.Run("no definite answer", func(t *testing.T) {
		aw, a := setup(t)
		aw.injectSticky("a", "pg.inrecovery")
		mark := aw.mark()
		aw.ticks(t, a, 5, time.Second)
		if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.kill") {
			t.Fatalf("killed on no definite answer:\n%s", strings.Join(ev, "\n"))
		}
		if a.pg.probes != 0 {
			t.Fatalf("%d one-shot probes on a node that is not armed", a.pg.probes)
		}
	})
	t.Run("no other holder", func(t *testing.T) {
		aw, a := setup(t)
		aw.etcd.setLock("", time.Time{})
		mark := aw.mark()
		aw.ticks(t, a, 5, time.Second)
		if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.kill") {
			t.Fatalf("killed with no other lock holder:\n%s", strings.Join(ev, "\n"))
		}
	})
}

// P5: with the lock held by another node, a probe that keeps failing kills
// the local Postgres once in that node's tenure, not every fenceRekill.
func TestAutoWatchdogUnknownProbeKillsOncePerTenure(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.makeReplica("a")
	aw.makeLeader("b")
	aw.injectSticky("a", "pg.inrecovery")
	aw.injectSticky("a", "pg.probe")
	mark := aw.mark()
	aw.ticks(t, a, 3*int(fenceRekill/time.Second), time.Second)
	if n := countEvent(aw.eventsSince(mark), "a:synapse-postgres.kill"); n != 1 {
		t.Fatalf("killed %d times on an unknown probe while b held the lock", n)
	}
}

// C5, the promotion variant: once a fresh read shows no holder and the
// local Postgres cannot accept writes, this node's old deadline is gone, so
// a promotion of this node while no tick runs and the store cannot be read
// is not killed on it.
func TestAutoWatchdogForgetsTheDeadlineWhenTheLockHasNoHolder(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	// Patroni released the lock and stopped Postgres; nobody holds it.
	aw.makeReplica("a")
	a.pg.set(func(p *fakePG) { p.running = false })
	aw.etcd.setLock("", time.Time{})
	aw.ticks(t, a, 30, time.Second)
	a.agent().am.mu.Lock()
	dl := a.agent().am.fence.deadline
	a.agent().am.mu.Unlock()
	if !dl.IsZero() {
		t.Fatalf("the old tenure's deadline is still set (%s from now)", dl.Sub(aw.clock.now()))
	}
	// `synha promote`: the operation holds the node; Patroni promotes a; the
	// store then cannot be read by the agent.
	if err := a.agent().acquire(ctx, "promote"); err != nil {
		t.Fatal(err)
	}
	defer a.agent().release()
	aw.etcd.followPatroni()
	aw.makeLeader("a")
	aw.etcd.setDown("a", true)
	mark := aw.mark()
	for i := 0; i < 40; i++ {
		aw.clock.advance(time.Second)
		a.agent().fenceGuardOnce(ctx)
	}
	if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
		t.Fatalf("the watchdog killed the newly promoted primary on an old tenure's deadline:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
}

// The watchdog's pending restart is kept in memory too: with the state file
// unwritable and the first start after the kill failing, a later tick still
// starts the Postgres container.
func TestAutoFenceRestartPendingWithoutTheStateFile(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if err := os.Chmod(a.cfg.StateDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(a.cfg.StateDir, 0o700) })
	aw.etcd.setLock("b", time.Time{}) // a's Patroni hangs and says leader
	aw.inject("a", "synapse-postgres.start", false)
	aw.clock.advance(time.Second)
	mark := aw.mark()
	_ = autoTick(t, a)
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") || a.fake.Running("synapse-postgres") {
		t.Fatalf("expected a kill and a failed start:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	aw.ticks(t, a, 2, time.Second)
	if !a.fake.Running("synapse-postgres") {
		t.Fatalf("the Postgres container was not started again:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
}

// C4, now: the guard keeps no record of what it enforced. An enforcement
// begun under a lease that ended, interleaved with a new claim and start,
// neither stops the new Synapse nor leaves the new lease unguarded.
func TestAutoStaleEnforcementLeavesTheNewLeaseGuarded(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	ag.serveStep(ctx, serve.Patroni{Answer: serve.No, Why: "a passing no"})
	// While the guard looks at the engine, the tick claims again and starts
	// Synapse under the new record.
	hook := func(name string) {
		if name != "synapse" {
			return
		}
		a.eng.onFind.Store(nil)
		aw.ticks(t, a, 2, time.Second)
	}
	a.eng.onFind.Store(&hook)
	ag.leaseGuardOnce(ctx)
	if !a.synapseRunning() || !ag.serveStatus().Serving {
		t.Fatalf("the enforcement for the given-up record stopped the new one's Synapse: serving %v", ag.serveStatus())
	}
	aw.etcd.setDown("a", true) // the store becomes unreadable and the tick hangs: only the guard acts
	for i := 0; i < 30; i++ {
		aw.clock.advance(time.Second)
		ag.leaseGuardOnce(ctx)
	}
	if a.synapseRunning() {
		t.Fatalf("Synapse still runs 30 s after its lease began without a renewal (lease %s)", a.cfg.Auto.ServeLease)
	}
}

// A give-up cancels a start in flight, and a start that returned an error
// is in doubt.
func TestAutoGiveUpCancelsAStartInFlight(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	_ = a.fake.Stop(ctx, "synapse", 0)
	sctx, done, err := ag.autoStartGuard(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ag.serveStep(ctx, serve.Patroni{Answer: serve.No, Why: "no"})
	select {
	case <-sctx.Done():
	case <-time.After(time.Second):
		t.Fatal("the start's context outlived the give-up")
	}
	// D33: while the start is in flight its token is not deleted (it may not
	// be written yet); once its result is in, it is, and the start is no
	// longer in doubt: a start the engine carries out now finds no token.
	if _, ok := ag.startTokenBoot(); !ok || !ag.serveState().InDoubt(ag.serveClock()) {
		t.Fatal("the token of a start in flight is gone, or the start is not in doubt")
	}
	done(sctx.Err())
	if _, ok := ag.startTokenBoot(); ok || ag.serveState().InDoubt(ag.serveClock()) {
		t.Fatal("the cancelled start's token is still there, or the start is still in doubt")
	}
	_ = a.eng.Start(ctx, "synapse")
	if a.synapseRunning() {
		t.Fatal("a start carried out after the cancel ran Synapse")
	}
}

// Saves of the state file from several goroutines lose nothing.
func TestAutoStateSavesAreSerialised(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	ag := a.agent()
	var wg sync.WaitGroup
	for i := uint64(1); i <= 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = ag.autoSave(func(s *autoStateDisk) { s.Seen = max(s.Seen, i) })
			_ = ag.servePersist()
		}()
	}
	wg.Wait()
	ag.am.mu.Lock()
	n := ag.am.disk.Seen
	ag.am.mu.Unlock()
	if n != 20 {
		t.Fatalf("seen %d after 20 saves, want 20", n)
	}
}

// P6: a slow Patroni does not make every start fail the guard's freshness:
// Postgres is asked again first, then Patroni, so both answers are fresh at
// the check.
func TestAutoStartGuardAsksAgainInOrder(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	aw.clock.advance(time.Second)
	ag.serveWritable(context.Background())
	aw.clock.advance(2600 * time.Millisecond) // Patroni's yes 3.6 s old, Postgres's 2.6 s
	aw.pat("a").set(func(p *fakePatroni) { p.askDelay = 1500 * time.Millisecond })
	_, done, err := ag.autoStartGuard(context.Background())
	if err != nil {
		t.Fatalf("a slow Patroni refused the start: %v", err)
	}
	done(nil)
}
