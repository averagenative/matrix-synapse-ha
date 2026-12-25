package agent

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// Tests of the serving lease (D20), the database watchdog (D21), the check of
// Patroni's settings (D22) and the blip rules (D23).

// guardUntil advances the clock in steps and runs a's guard (not its tick)
// after each, until cond holds or limit has passed. It returns the clock.
func guardUntil(t *testing.T, aw *autoWorld, n *node, step, limit time.Duration, cond func() bool) time.Time {
	t.Helper()
	for passed := time.Duration(0); passed <= limit; passed += step {
		n.agent().guardOnce(ctx)
		if cond() {
			return aw.clock.now()
		}
		aw.clock.advance(step)
	}
	t.Fatalf("not done within %s", limit)
	return time.Time{}
}

func (p *fakePG) isPrimary() bool {
	p.w.mu.Lock()
	defer p.w.mu.Unlock()
	return p.running && p.primary
}

// The old leader's last confirmation is in flight while the new leader claims:
// the old read began before the claim was acknowledged, so the old lease ends
// before the new leader's wait does. The old leader's agent cannot read the
// store after that read, and its Patroni keeps saying yes (hung): only the
// lease stops its Synapse. The world's single-Synapse check is on.
func TestAutoClaimWhileOldConfirmationIsInFlight(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)

	var claimedAt time.Time
	var once sync.Once
	aw.etcd.afterGet = func(node string) {
		if node != "a" {
			return
		}
		once.Do(func() {
			// a's read has its values (the record and the lock name a). Now
			// a's Patroni stops Postgres and hangs, still answering yes; a's
			// agent cannot check Postgres (unknown, not "read-only", so it
			// rides on the lease); the lock moves to b and b claims, while
			// a's read is in flight.
			aw.injectSticky("a", "pg.writable")
			a.pg.set(func(p *fakePG) { p.running, p.primary = false, false })
			aw.etcd.setLock("b", time.Time{})
			aw.makeLeader("b")
			aw.clock.advance(300 * time.Millisecond)
			mustAutoTick(t, b)
			claimedAt = aw.clock.now()
			aw.clock.advance(300 * time.Millisecond)
			aw.etcd.setDown("a", true)
		})
	}
	aw.clock.advance(time.Second)
	readAt := aw.clock.now()
	mustAutoTick(t, a)
	aw.etcd.afterGet = nil
	if claimedAt.IsZero() || b.synapseRunning() {
		t.Fatalf("b did not claim, or started Synapse at once: %v", b.synapseRunning())
	}
	if !a.synapseRunning() {
		t.Fatal("a stopped Synapse although it had no reason to know yet")
	}

	var aStopped, bStarted time.Time
	for i := 0; i < 80 && bStarted.IsZero(); i++ {
		aw.clock.advance(250 * time.Millisecond)
		a.agent().guardOnce(ctx)
		_ = autoTick(t, a)
		if aStopped.IsZero() && !a.synapseRunning() {
			aStopped = aw.clock.now()
		}
		_ = autoTick(t, b)
		if bStarted.IsZero() && b.synapseRunning() {
			bStarted = aw.clock.now()
		}
	}
	aw.assertNoViolations(t)
	if aStopped.IsZero() || bStarted.IsZero() {
		t.Fatalf("a stopped %v, b started %v\n%s", aStopped, bStarted, strings.Join(aw.eventsCopy(), "\n"))
	}
	lease, budget := a.cfg.Auto.ServeLease, a.cfg.SynapseStopBudget()
	if aStopped.After(readAt.Add(lease)) {
		t.Fatalf("a stopped %s after its last confirmation began, later than the lease %s", aStopped.Sub(readAt), lease)
	}
	if bStarted.Before(claimedAt.Add(lease + 2*time.Second)) {
		t.Fatalf("b started %s after its claim, before the lease plus 2s", bStarted.Sub(claimedAt))
	}
	t.Logf("a's read began at 0, b's claim was acknowledged at %s, a stopped at %s (lease %s, stop budget %s), b started at %s",
		claimedAt.Sub(readAt), aStopped.Sub(readAt), lease, budget, bStarted.Sub(readAt))
}

// The guard stops Synapse at the end of the lease without any tick, through
// the engine, and withdraws.
func TestAutoGuardStopsSynapseWithoutATick(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	confirmed := aw.clock.now()
	stopAt := confirmed.Add(a.cfg.Auto.ServeLease - a.cfg.SynapseStopBudget())
	at := guardUntil(t, aw, a, 100*time.Millisecond, 30*time.Second, func() bool { return !a.synapseRunning() })
	if at.Before(stopAt) || at.After(stopAt.Add(200*time.Millisecond)) {
		t.Fatalf("stopped at %s after the confirmation, want %s", at.Sub(confirmed), stopAt.Sub(confirmed))
	}
	if a.traffic.isAnnounced() || a.gate.Status().Running {
		t.Fatalf("announced %v, gate status %+v", a.traffic.isAnnounced(), a.gate.Status())
	}
	// No start under the ended lease, even if something asks.
	if _, _, err := a.agent().autoStartGuard(ctx); err == nil {
		t.Fatal("the start guard allows a start after the lease ended")
	}
}

// The guard goroutine stops Synapse while the tick hangs in a health check,
// which holds the gate.
func TestAutoGuardRunsWhileTheTickHangs(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	gctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); a.agent().autoGuard(gctx) }()
	aw.hangHealth["a"].Store(true)
	aw.etcd.setDown("a", true)
	aw.clock.advance(2 * time.Second) // a health check is due
	tickCtx, tickCancel := context.WithCancel(context.Background())
	go func() { defer wg.Done(); _ = a.agent().AutoOnce(tickCtx) }()
	time.Sleep(50 * time.Millisecond)
	aw.clock.advance(a.cfg.Auto.ServeLease)
	deadline := time.Now().Add(5 * time.Second)
	for a.synapseRunning() {
		if time.Now().After(deadline) {
			t.Fatal("the guard did not stop Synapse while the tick hung")
		}
		time.Sleep(10 * time.Millisecond)
	}
	tickCancel()
	cancel()
	wg.Wait()
}

// A hung Patroni: its REST API still says leader, but the store shows the lock
// held by the other node. Synapse stops and the Postgres container is killed
// (and started again) before the other node's database becomes writable.
func TestAutoHungPatroniLockMoved(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	mark := aw.mark()
	// b's Patroni took the lock; a's Patroni is hung and says leader.
	aw.etcd.setLock("b", time.Time{})
	aw.clock.advance(time.Second)
	mustAutoTick(t, a)
	ev := aw.eventsSince(mark)
	stoppedAndWithdrawn(t, ev, "a", "")
	assertOrder(t, ev, "a:synapse-postgres.kill", "a:synapse-postgres.start")
	if a.pg.isPrimary() {
		t.Fatal("a's Postgres is still a primary")
	}
	// Now b promotes: one writable database.
	aw.makeLeader("b")
	servingWithin(t, aw, b, 25)
	aw.assertNoViolations(t)
	r := a.agent().Status(ctx)
	if r.Auto.Fence == nil || r.Auto.Fence.Kills != 1 || !strings.Contains(r.Auto.Fence.LastKillReason, "held by b") {
		t.Fatalf("fence status %+v", r.Auto.Fence)
	}
	// Killed once only: a is a replica now.
	aw.ticks(t, a, 10, time.Second)
	if n := countEvent(aw.eventsSince(mark), "a:synapse-postgres.kill"); n != 1 {
		t.Fatalf("killed %d times", n)
	}
}

// A hung Patroni that no longer renews: the lock runs out while its REST API
// still says leader. The watchdog kills Postgres before the lock expires.
func TestAutoHungPatroniLockRunsOut(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	expiry := aw.clock.now().Add(12 * time.Second)
	aw.etcd.setLock("a", expiry)
	var killedAt time.Time
	for i := 0; i < 20 && killedAt.IsZero(); i++ {
		aw.clock.advance(time.Second)
		mark := aw.mark()
		_ = autoTick(t, a)
		if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
			killedAt = aw.clock.now()
		}
	}
	if killedAt.IsZero() || !killedAt.Before(expiry.Add(-time.Second)) {
		t.Fatalf("killed at %s, the lock expires at %s", killedAt, expiry)
	}
	if !hasEvent(aw.eventsCopy(), "a:synapse-postgres.start") {
		t.Fatal("Postgres was not started again")
	}
	t.Logf("killed %s before the lock expired", expiry.Sub(killedAt))
	// The restarted Patroni still owns the lock and renews it: a stays the
	// leader, and nothing more is killed.
	aw.etcd.followPatroni()
	mark := aw.mark()
	aw.ticks(t, a, 30, time.Second)
	if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.kill") || !a.synapseRunning() {
		t.Fatalf("after the restart:\n%s", strings.Join(ev, "\n"))
	}
	aw.assertNoViolations(t)
}

// The agent cannot reach the store, but Patroni can and keeps renewing: the
// serving lease stops Synapse, and the watchdog kills Postgres once when the
// last deadline it read runs out (the one false kill the design accepts),
// and not again until the store answers.
func TestAutoAgentCutOffFromStore(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	aw.etcd.setDown("a", true)
	start := aw.clock.now()
	var synStop, kill time.Time
	for i := 0; i < 90; i++ {
		aw.clock.advance(time.Second)
		before := aw.mark()
		_ = autoTick(t, a)
		a.agent().guardOnce(ctx)
		ev := aw.eventsSince(before)
		if synStop.IsZero() && !a.synapseRunning() {
			synStop = aw.clock.now()
		}
		if kill.IsZero() && hasEvent(ev, "a:synapse-postgres.kill") {
			kill = aw.clock.now()
		}
	}
	ev := aw.eventsSince(mark)
	if synStop.IsZero() || synStop.Sub(start) > a.cfg.Auto.ServeLease {
		t.Fatalf("Synapse stopped %s after the store went away (lease %s)", synStop.Sub(start), a.cfg.Auto.ServeLease)
	}
	if n := countEvent(ev, "a:synapse-postgres.kill"); n != 1 || kill.Before(synStop) {
		t.Fatalf("killed %d times, first at %s (Synapse stopped at %s)\n%s", n, kill.Sub(start), synStop.Sub(start), strings.Join(ev, "\n"))
	}
	if !hasEvent(ev, "a:synapse-postgres.start") {
		t.Fatal("Postgres was not started again after the kill")
	}
	// The store answers again: a serves again, and nothing more is killed.
	aw.etcd.setDown("a", false)
	servingWithin(t, aw, a, 5)
	aw.ticks(t, a, 40, time.Second)
	if n := countEvent(aw.eventsSince(mark), "a:synapse-postgres.kill"); n != 1 {
		t.Fatalf("killed %d times", n)
	}
	t.Logf("Synapse stopped %s and Postgres was killed %s after the agent lost the store", synStop.Sub(start), kill.Sub(start))
}

// A paused Patroni never demotes. The leader is cut off; the lock expires on
// the other side, where an operator resumes and b takes the lock. a's Synapse
// stops on its lease, a's Postgres is killed before the lock expires, and b
// waits out a's lease before it starts Synapse.
func TestAutoPausedLeaderIsolated(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.pat("a").set(func(p *fakePatroni) { p.paused = true })
	aw.ticks(t, a, 1, time.Second)
	cut := aw.clock.now()
	expiry := cut.Add(20 * time.Second)
	aw.etcd.setLock("a", expiry)
	aw.ticks(t, a, 1, 0) // the last read before the cut sees 20 s left
	aw.etcd.setDown("a", true)
	aw.etcd.mu.Lock()
	aw.etcd.patroniCut["a"] = true
	aw.etcd.mu.Unlock()
	var synStop, kill time.Time
	for i := 0; i < 80; i++ {
		aw.clock.advance(500 * time.Millisecond)
		before := aw.mark()
		_ = autoTick(t, a)
		a.agent().guardOnce(ctx)
		if synStop.IsZero() && !a.synapseRunning() {
			synStop = aw.clock.now()
		}
		if kill.IsZero() && hasEvent(aw.eventsSince(before), "a:synapse-postgres.kill") {
			kill = aw.clock.now()
		}
		if !aw.clock.now().Before(expiry) && aw.etcd.lockHolderNow() != "b" {
			// The operator resumes on b's side; b's Patroni takes the lock.
			aw.etcd.setLock("b", time.Time{})
			aw.makeLeader("b")
		}
		if aw.etcd.lockHolderNow() == "b" {
			_ = autoTick(t, b)
		}
	}
	aw.assertNoViolations(t)
	if synStop.IsZero() || kill.IsZero() || !kill.Before(expiry) {
		t.Fatalf("a's Synapse stopped %v, Postgres killed %v, the lock expired %v", synStop.Sub(cut), kill.Sub(cut), expiry.Sub(cut))
	}
	if !b.synapseRunning() {
		t.Fatal("b does not serve")
	}
	t.Logf("from the cut: a's Synapse stopped %s, a's Postgres killed %s, the lock expired %s", synStop.Sub(cut), kill.Sub(cut), expiry.Sub(cut))
}

// One failed poll of any kind leaves a serving Synapse alone.
func TestAutoSingleFailedPollKeepsSynapse(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	mark := aw.mark()
	blips := []struct {
		name       string
		on, off    func()
		slow, pgUp bool
	}{
		{name: "Patroni", on: func() { aw.pat("a").set(func(p *fakePatroni) { p.err = errInjected }) },
			off: func() { aw.pat("a").set(func(p *fakePatroni) { p.err = nil }) }},
		{name: "store", on: func() { aw.etcd.setDown("a", true) }, off: func() { aw.etcd.setDown("a", false) }},
		{name: "lease time-to-live", on: func() {
			aw.etcd.mu.Lock()
			aw.etcd.ttlDown["a"] = true
			aw.etcd.mu.Unlock()
		}, off: func() {
			aw.etcd.mu.Lock()
			aw.etcd.ttlDown["a"] = false
			aw.etcd.mu.Unlock()
		}},
		{name: "Postgres check", on: func() { aw.injectSticky("a", "pg.writable") }, off: func() {
			aw.world.mu.Lock()
			delete(aw.faults, "a:pg.writable")
			aw.world.mu.Unlock()
		}},
	}
	for _, bl := range blips {
		bl.on()
		aw.ticks(t, a, 1, time.Second)
		bl.off()
		aw.ticks(t, a, 2, time.Second)
		if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse.stop") || hasEvent(ev, "a:withdraw") || !a.synapseRunning() {
			t.Fatalf("one failed %s poll stopped Synapse:\n%s", bl.name, strings.Join(ev, "\n"))
		}
	}
	// An explicit "read-only" from Postgres does stop it.
	a.pg.set(func(p *fakePG) { p.primary = false })
	aw.ticks(t, a, 1, time.Second)
	if a.synapseRunning() {
		t.Fatal("Synapse kept running on a database that answers read-only")
	}
}

// The watchdog never kills a healthy replica: not one that never led, not a
// former leader, and not during a bring-up before any lock exists.
func TestAutoWatchdogNeverKillsAReplica(t *testing.T) {
	t.Run("never led", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		// b's session and probe fail: it is not looked at, since b never led.
		aw.injectSticky("b", "pg.inrecovery")
		aw.injectSticky("b", "pg.probe")
		aw.ticks(t, b, 40, time.Second)
		assertNoEvent(t, aw.eventsCopy(), "b:synapse-postgres.kill")
	})
	t.Run("former leader", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		aw.makeReplica("a")
		mustAutoTick(t, a)
		aw.makeLeader("b")
		serving(t, aw, b)
		// a's session fails; its probe still finds a replica.
		aw.injectSticky("a", "pg.inrecovery")
		aw.ticks(t, a, 40, time.Second)
		assertNoEvent(t, aw.eventsCopy(), "a:synapse-postgres.kill")
		if r := a.agent().Status(ctx); r.Auto.Fence == nil || !r.Auto.Fence.Armed || !strings.Contains(r.Auto.Fence.LastCheck, "cannot accept writes") {
			t.Fatalf("fence status %+v", r.Auto.Fence)
		}
	})
	t.Run("bring-up before any lock", func(t *testing.T) {
		aw := newAutoWorld(t)
		aw.etcd.setLock("", time.Time{})
		a := aw.addData("a", autoOpts{leader: true})
		// Patroni bootstraps: Postgres runs as primary, no lock yet.
		aw.pat("a").set(func(p *fakePatroni) { p.holds = false })
		aw.ticks(t, a, 40, time.Second)
		assertNoEvent(t, aw.eventsCopy(), "a:synapse-postgres.kill", "a:synapse.start")
	})
	t.Run("disabled", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true, configure: func(c *config.Config) { c.Auto.FencePostgres = false }})
		serving(t, aw, a)
		aw.etcd.setLock("b", time.Time{})
		aw.ticks(t, a, 5, time.Second)
		assertNoEvent(t, aw.eventsCopy(), "a:synapse-postgres.kill")
		if a.synapseRunning() {
			t.Fatal("Synapse kept running with the lock elsewhere")
		}
	})
}

// The start guard checks again, right before the engine start, that Patroni's
// yes and the database's "accepts writes" are fresh and the lease leaves time
// (P2).
func TestAutoStartGuard(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	if _, done, err := ag.autoStartGuard(ctx); err != nil {
		t.Fatalf("fresh: %v", err)
	} else {
		done(nil)
	}
	// A stale yes is asked again (C6); one that does not come refuses.
	aw.clock.advance(autoYesFresh + time.Second)
	if _, done, err := ag.autoStartGuard(ctx); err != nil {
		t.Fatalf("stale yes, asked again: %v", err)
	} else {
		done(nil)
	}
	aw.clock.advance(autoYesFresh + time.Second)
	aw.pat("a").set(func(p *fakePatroni) { p.statusErr = errors.New("context deadline exceeded") })
	if _, _, err := ag.autoStartGuard(ctx); err == nil || !strings.Contains(err.Error(), "the last yes from Patroni is not fresh") {
		t.Fatalf("stale yes, no answer: %v", err)
	}
	aw.pat("a").set(func(p *fakePatroni) { p.statusErr = nil })
	// A Synapse that crashed is started again only after a fresh look.
	a.fake.SetRunning("synapse", false)
	mustAutoTick(t, a)
	if !a.synapseRunning() {
		t.Fatal("not started after a fresh look")
	}
}

// A state file that cannot be written: the epoch is claimed (finding 12, the
// file is not needed for that), but Synapse is not started, because a start
// must be on disk before it is made, so that an agent restart knows a start
// may still be carried out (m2 of the third review). It serves once the file
// can be written again.
func TestAutoStateFileWriteFailure(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	if err := os.MkdirAll(a.cfg.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(a.cfg.StateDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(a.cfg.StateDir, 0o700) })
	aw.ticks(t, a, 3, time.Second)
	if r := aw.etcd.record(); r.Node != "a" || a.synapseRunning() || !hasWarning(a, wAutoState) {
		t.Fatalf("record %+v, synapse %v, warning %q", r, a.synapseRunning(), warningText(a, wAutoState))
	}
	if err := os.Chmod(a.cfg.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	servingWithin(t, aw, a, 3)
	if hasWarning(a, wAutoState) {
		t.Fatal("the warning stays")
	}
}

// Patroni's dynamic configuration: differences are problems in status, the
// leader writes its own values back, a standby only reports (D22).
func TestAutoPatroniConfigChecked(t *testing.T) {
	aw := newAutoWorld(t)
	aw.dcs.TTL, aw.dcs.LoopWait = 45, 5
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	mustAutoTick(t, b)
	if r := b.agent().Status(ctx); !strings.Contains(strings.Join(r.Problems, "\n"), "ttl is 45 in Patroni's dynamic configuration, 30") {
		t.Fatalf("standby problems %v", r.Problems)
	}
	if len(aw.patches) != 0 {
		t.Fatalf("the standby wrote the configuration: %v", aw.patches)
	}
	serving(t, aw, a)
	mark := aw.mark()
	if len(aw.patches) != 1 || !strings.Contains(aw.patches[0], "ttl:30") || !strings.Contains(aw.patches[0], "loop_wait:10") {
		t.Fatalf("patches %v", aw.patches)
	}
	aw.ticks(t, a, 12, time.Second)
	if r := a.agent().Status(ctx); r.Auto.PatroniConfig == nil || len(r.Auto.PatroniConfig.Differences) != 0 || !r.Healthy {
		t.Fatalf("leader status after converging: %+v %v", r.Auto.PatroniConfig, r.Problems)
	}
	if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse.stop") {
		t.Fatal("a configuration difference stopped Synapse")
	}
	aw.dcs.Paused = true
	aw.ticks(t, a, 1, patroniConfigEvery)
	if r := a.agent().Status(ctx); !strings.Contains(strings.Join(r.Problems, "\n"), "Patroni is paused") || !a.synapseRunning() {
		t.Fatalf("paused: problems %v, synapse %v", r.Problems, a.synapseRunning())
	}
}

// A read of the dynamic configuration that fails (Patroni's REST API not yet
// listening after a start) is tried again soon on a standby too, not after
// the five minutes between good reads.
func TestAutoPatroniConfigRetriesAfterError(t *testing.T) {
	aw := newAutoWorld(t)
	aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	pb := aw.pat("b")
	pb.mu.Lock()
	pb.cfgErr = errors.New("connection refused")
	pb.mu.Unlock()
	mustAutoTick(t, b)
	if r := b.agent().Status(ctx); r.Auto.PatroniConfig == nil || r.Auto.PatroniConfig.Error == "" {
		t.Fatalf("no error shown: %+v", r.Auto.PatroniConfig)
	}
	pb.mu.Lock()
	pb.cfgErr = nil
	pb.mu.Unlock()
	aw.ticks(t, b, 1, patroniConfigRetry+time.Second)
	if r := b.agent().Status(ctx); r.Auto.PatroniConfig == nil || r.Auto.PatroniConfig.Error != "" {
		t.Fatalf("the error stays: %+v", r.Auto.PatroniConfig)
	}
	if len(aw.patches) != 0 {
		t.Fatalf("the standby wrote the configuration: %v", aw.patches)
	}
}

// The early retry of a failed read stops after patroniConfigRetries failures
// in a row: the read waits for Patroni inside the tick, and a Patroni that does
// not answer must not cost every tick its timeout.
func TestAutoPatroniConfigRetriesAreBounded(t *testing.T) {
	aw := newAutoWorld(t)
	aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	pb := aw.pat("b")
	pb.mu.Lock()
	pb.cfgErr = errors.New("connection refused")
	pb.mu.Unlock()
	mustAutoTick(t, b)
	aw.ticks(t, b, patroniConfigRetries, patroniConfigRetry+time.Second)
	pb.mu.Lock()
	pb.cfgErr = nil
	pb.mu.Unlock()
	aw.ticks(t, b, 1, patroniConfigRetry+time.Second)
	if r := b.agent().Status(ctx); r.Auto.PatroniConfig == nil || r.Auto.PatroniConfig.Error == "" {
		t.Fatalf("read again early after %d failures: %+v", patroniConfigRetries+1, r.Auto.PatroniConfig)
	}
	aw.ticks(t, b, 1, patroniConfigEvery)
	if r := b.agent().Status(ctx); r.Auto.PatroniConfig == nil || r.Auto.PatroniConfig.Error != "" {
		t.Fatalf("the error stays after the normal interval: %+v", r.Auto.PatroniConfig)
	}
}

// A cluster created before D49 has no check_timeline in its dynamic
// configuration, and one can be turned off with `patronictl edit-config`: the
// standby reports it, the leader writes true back.
func TestAutoPatroniConfigCheckTimeline(t *testing.T) {
	for _, c := range []struct {
		name    string
		set     func(dc *patroni.DynamicConfig)
		problem string
	}{
		{"missing", func(dc *patroni.DynamicConfig) { dc.CheckTimeline, dc.Missing = false, []string{"check_timeline"} },
			"check_timeline is not set in Patroni's dynamic configuration (this node: true)"},
		{"false", func(dc *patroni.DynamicConfig) { dc.CheckTimeline = false },
			"check_timeline is false in Patroni's dynamic configuration, true in this node's configuration"},
	} {
		t.Run(c.name, func(t *testing.T) {
			aw := newAutoWorld(t)
			c.set(&aw.dcs)
			a := aw.addData("a", autoOpts{leader: true})
			b := aw.addData("b", autoOpts{})
			mustAutoTick(t, b)
			if r := b.agent().Status(ctx); !strings.Contains(strings.Join(r.Problems, "\n"), c.problem) {
				t.Fatalf("standby problems %v", r.Problems)
			}
			if len(aw.patches) != 0 {
				t.Fatalf("the standby wrote the configuration: %v", aw.patches)
			}
			serving(t, aw, a)
			if len(aw.patches) != 1 || aw.patches[0] != "a:map[check_timeline:true]" {
				t.Fatalf("patches %v", aw.patches)
			}
			aw.ticks(t, a, 12, time.Second)
			if !aw.dcs.CheckTimeline || len(aw.dcs.Missing) != 0 {
				t.Fatalf("dynamic configuration after converging: %+v", aw.dcs)
			}
			if r := a.agent().Status(ctx); r.Auto.PatroniConfig == nil || len(r.Auto.PatroniConfig.Differences) != 0 || !r.Healthy {
				t.Fatalf("leader status after converging: %+v %v", r.Auto.PatroniConfig, r.Problems)
			}
		})
	}
}

// Status shows the lease and a claim's wait with its remaining time.
func TestAutoStatusShowsLeaseAndWait(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	r := a.agent().Status(ctx)
	if l := r.Auto.Lease; l == nil || !l.Valid || l.Epoch != 1 || l.StopIn == "" {
		t.Fatalf("lease %+v", r.Auto.Lease)
	}
	// a goes silent without releasing; b takes over and waits.
	aw.etcd.setLock("b", time.Time{})
	aw.makeLeader("b")
	a.pg.set(func(p *fakePG) { p.primary = false })
	mustAutoTick(t, b)
	r = b.agent().Status(ctx)
	if l := r.Auto.Lease; l == nil || l.WaitLeft == "" || !strings.Contains(strings.Join(r.Problems, "\n"), "waits") {
		t.Fatalf("lease %+v, problems %v", r.Auto.Lease, r.Problems)
	}
	if !strings.Contains(warningText(b, wAutoWait), "waits") {
		t.Fatalf("warning %q", warningText(b, wAutoWait))
	}
}

// A passing "no" (the watcher saw one, then Patroni says yes again) is not
// stuck: the record is given up and released, and the next tick claims a new
// one over it without a wait and serves.
func TestAutoRevokedLeaseRecovers(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	a.agent().serveStep(ctx, serve.Patroni{Answer: serve.No, Why: "a passing no"})
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("the guard did not stop Synapse after the record was given up")
	}
	servingWithin(t, aw, a, 3)
	if r := aw.etcd.record(); r.Node != "a" || r.Epoch != 2 || r.Released {
		t.Fatalf("record %+v", r)
	}
}

// A change of pause mode is noticed at the next poll, not minutes later.
func TestAutoPauseChangeRereadsConfig(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	aw.dcs.Paused = true
	aw.pat("a").set(func(p *fakePatroni) { p.paused = true })
	aw.ticks(t, a, 2, time.Second)
	if r := a.agent().Status(ctx); !strings.Contains(strings.Join(r.Problems, "\n"), "Patroni is paused") {
		t.Fatalf("problems %v", r.Problems)
	}
	aw.dcs.Paused = false
	aw.pat("a").set(func(p *fakePatroni) { p.paused = false })
	aw.ticks(t, a, 2, time.Second)
	if r := a.agent().Status(ctx); !r.Healthy {
		t.Fatalf("problems after the resume %v", r.Problems)
	}
}

// An agent that restarts during a claim's wait does not serve under the
// earlier process's record (D32 rule 1): it claims again over it and waits
// a lease plus two seconds from that claim (rule 3), in the same boot or
// after a reboot. It does not mark the record released before then.
func TestAutoRestartDuringClaimWait(t *testing.T) {
	for _, reboot := range []bool{false, true} {
		t.Run(map[bool]string{false: "same boot", true: "after a reboot"}[reboot], func(t *testing.T) {
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			b := aw.addData("b", autoOpts{})
			serving(t, aw, a)
			mustAutoTick(t, b)
			aLast := aw.clock.now()
			// a's agent goes silent: only its guard runs. Its Patroni demoted
			// Postgres; the lock passes to b.
			aw.etcd.setDown("a", true)
			a.pg.set(func(p *fakePG) { p.running, p.primary = false, false })
			aw.etcd.setLock("b", time.Time{})
			aw.makeLeader("b")
			aw.clock.advance(time.Second)
			mustAutoTick(t, b)
			claimed := aw.clock.now()
			if aw.etcd.record().Node != "b" || b.synapseRunning() {
				t.Fatalf("record %+v, synapse %v", aw.etcd.record(), b.synapseRunning())
			}
			var restarted, started time.Time
			for i := 0; i < 80 && started.IsZero(); i++ {
				aw.clock.advance(500 * time.Millisecond)
				a.agent().guardOnce(ctx)
				if restarted.IsZero() && aw.clock.now().Sub(claimed) >= 5*time.Second {
					if reboot {
						aw.reboot()
					}
					aw.restartAuto(b)
					restarted = aw.clock.now()
				}
				_ = autoTick(t, b)
				if b.synapseRunning() {
					started = aw.clock.now()
				}
				if r := aw.etcd.record(); r.Released {
					t.Fatalf("the record was released during the wait, %s after the claim", aw.clock.now().Sub(claimed))
				}
			}
			aw.assertNoViolations(t)
			// D32 rule 3: the restarted process claims again over its own
			// record of the earlier one, and waits in full from that claim.
			wait := b.cfg.Auto.ServeLease + config.ServeLeaseSlack
			from := restarted
			if started.IsZero() || started.Before(from.Add(wait)) || started.After(from.Add(wait+2*time.Second)) {
				t.Fatalf("b started %v after the claim, %v after its restart; want %v after the %s (a's last confirmation %v before the claim)",
					started.Sub(claimed), started.Sub(restarted), wait, map[bool]string{false: "claim", true: "restart"}[reboot],
					claimed.Sub(aLast))
			}
		})
	}
}

// The watchdog of a former leader does not act on its old lock's deadline
// when the lock comes back to it: the deadline ended with the read that
// showed the lock held by the other node, and the guard defers to a tick that
// reads the store (found by the end-to-end suite: a patronictl switchover back
// to this node).
func TestAutoWatchdogForgetsAPastTenure(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	// A planned move to b: a is a replica, its reads show b's lock.
	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	serving(t, aw, b)
	aw.ticks(t, a, 3, time.Second)
	// 40 s later, the lock comes back: b releases, a acquires and
	// promotes, while a's guard keeps running.
	for i := 0; i < 40; i++ {
		aw.clock.advance(time.Second)
		a.agent().guardOnce(ctx)
		_ = autoTick(t, a)
	}
	aw.makeReplica("b")
	aw.etcd.setLock("", time.Time{})
	mustAutoTick(t, b) // b stops Synapse and releases
	aw.clock.advance(time.Second)
	_ = autoTick(t, a)
	a.agent().guardOnce(ctx)
	aw.etcd.followPatroni()
	aw.makeLeader("a")
	// The guard looks before the next tick has read the store again.
	aw.clock.advance(1100 * time.Millisecond)
	a.agent().guardOnce(ctx)
	for i := 0; i < 6; i++ {
		_ = autoTick(t, a)
		aw.clock.advance(500 * time.Millisecond)
		a.agent().guardOnce(ctx)
	}
	assertNoEvent(t, aw.eventsCopy(), "a:synapse-postgres.kill", "b:synapse-postgres.kill")
	servingWithin(t, aw, a, 3)
	assertNoEvent(t, aw.eventsCopy(), "a:synapse-postgres.kill")
	aw.assertNoViolations(t)
}

// While Patroni reports Postgres not running, the agent does not query it
// (each attempt is an exec, which on Podman leaves helper processes behind);
// it queries again as soon as Patroni reports it running. The watchdog's
// one-shot probe, an exec too, is reused for a while when it found Postgres
// unable to accept writes.
func TestAutoHoldsPostgresWhilePatroniReportsItDown(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	// a hands over and its Patroni rebuilds it: Postgres is down for a
	// while, which Patroni reports.
	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	serving(t, aw, b)
	aw.pat("a").set(func(p *fakePatroni) { p.state = "creating replica" })
	a.pg.set(func(p *fakePG) { p.running = false })
	aw.ticks(t, a, 30, time.Second)
	spg := a.agent().postgres().(*strictPG)
	aw.world.mu.Lock()
	held, holds, probes := spg.held, append([]string(nil), spg.holds...), a.pg.probes
	aw.world.mu.Unlock()
	if !strings.Contains(held, "creating replica") {
		t.Fatalf("queries not held while Patroni reports Postgres down: %q %v", held, holds)
	}
	// a's watchdog is armed (it led) and the lock is b's: it looks every
	// tick, but probes by exec at most every fenceProbeReuse.
	if limit := 30/int(fenceProbeReuse/time.Second) + 1; probes > limit {
		t.Fatalf("%d probes in 30 s, want at most %d", probes, limit)
	}
	assertNoEvent(t, aw.eventsCopy(), "a:synapse-postgres.kill")
	aw.pat("a").set(func(p *fakePatroni) { p.state = "streaming" })
	a.pg.set(func(p *fakePG) { p.running = true })
	aw.ticks(t, a, 1, time.Second)
	aw.world.mu.Lock()
	held = spg.held
	aw.world.mu.Unlock()
	if held != "" {
		t.Fatalf("still held after Patroni reported Postgres running: %q", held)
	}
}

// Patroni's own fast shutdown can hang in "shutting down" (a WAL sender waits
// on a replica it cannot reach): with Patroni reporting that it is stopping
// Postgres, that is no reason to kill; without such an answer, it is.
func TestAutoWatchdogAndPatroniShutdown(t *testing.T) {
	for _, tc := range []struct {
		state string
		kill  bool
	}{{"stopping", false}, {"running", true}} {
		t.Run(tc.state, func(t *testing.T) {
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			serving(t, aw, a)
			aw.injectSticky("a", "pg.inrecovery")
			a.pg.set(func(p *fakePG) { p.probeState = postgres.RecoveryShuttingDown })
			aw.pat("a").set(func(p *fakePatroni) { p.holds, p.state = false, tc.state })
			aw.etcd.setLock("b", time.Time{})
			aw.ticks(t, a, 1, time.Second)
			if killed := hasEvent(aw.eventsCopy(), "a:synapse-postgres.kill"); killed != tc.kill {
				t.Fatalf("Patroni %s: killed %v, want %v", tc.state, killed, tc.kill)
			}
		})
	}
}

// Every stop of Synapse that the agent makes says why in the log.
func TestAutoSynapseStopsLogTheirReason(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		do         func(aw *autoWorld, a *node)
	}{
		{"Patroni says no", `its state is \"starting\", not running`, func(aw *autoWorld, a *node) {
			aw.pat("a").set(func(p *fakePatroni) { p.state = "starting" })
		}},
		{"lock gone", "the store shows no member holding Patroni's leader lock", func(aw *autoWorld, a *node) { aw.makeReplica("a") }},
		{"record changed", "the leader record changed to b at epoch 7", func(aw *autoWorld, a *node) {
			val, _ := json.Marshal(leaderRecord{Node: "b", Epoch: 7})
			aw.etcd.put(leaderKey("synha"), val)
		}},
		{"read-only", "Postgres answers that it does not accept writes", func(aw *autoWorld, a *node) {
			a.pg.set(func(p *fakePG) { p.primary = false })
		}},
		{"lock moved", "Patroni's leader lock held by b", func(aw *autoWorld, a *node) { aw.etcd.setLock("b", time.Time{}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			serving(t, aw, a)
			tc.do(aw, a)
			aw.ticks(t, a, 2, time.Second)
			if a.synapseRunning() {
				t.Fatal("Synapse kept running")
			}
			logs := a.logs.String()
			found := false
			for _, line := range strings.Split(logs, "\n") {
				if strings.Contains(line, "stopping Synapse") && strings.Contains(line, tc.want) {
					found = true
				}
			}
			if !found {
				t.Fatalf("no stop logged with %q:\n%s", tc.want, logs)
			}
		})
	}
}
