package agent

import (
	"testing"
	"time"
)

// syncerMadeAt fixes when n's syncer was made, so that it can fall behind.
func syncerMadeAt(n *node) {
	now := n.w.clock.now()
	n.w.mu.Lock()
	defer n.w.mu.Unlock()
	n.sync.status.Since = now
}

func mustReconcile(t *testing.T, n *node) {
	t.Helper()
	if err := n.agent().ReconcileOnce(ctx); err != nil {
		t.Fatalf("%s: reconcile: %v", n.id, err)
	}
}

// A node that was leader keeps the times of its pushes. As a standby it does
// not push and is not behind; as leader again it is behind only when it has
// not pushed for sync.warn_after of the new term.
func TestAutoSyncWarningFollowsLeadership(t *testing.T) {
	aw := newAutoWorld(t)
	a, b := peered(aw)
	syncerMadeAt(a)
	const warnAfter = 20 * time.Second
	a.agent().cfg.Sync.WarnAfter = warnAfter
	// idle ticks both nodes past warnAfter; no cycle runs.
	idle := func() {
		for i := 0; i < 30; i++ {
			aw.clock.advance(time.Second)
			_ = autoTick(t, a)
			_ = autoTick(t, b)
		}
	}
	serving(t, aw, a)
	mustAutoTick(t, b)
	a.agent().SyncOnce(ctx)
	if a.sync.Status().LastMediaSuccess.IsZero() {
		t.Fatal("a did not push")
	}

	aw.makeReplica("a")
	_ = autoTick(t, a)
	aw.makeLeader("b")
	servingWithin(t, aw, b, 60)
	idle()
	if hasWarning(a, wSync) {
		t.Fatalf("standby warns: %s", warningText(a, wSync))
	}

	aw.makeReplica("b")
	_ = autoTick(t, b)
	aw.makeLeader("a")
	servingWithin(t, aw, a, 60)
	if hasWarning(a, wSync) {
		t.Fatalf("new leader warns at once: %s", warningText(a, wSync))
	}

	// It pushes nothing from here on.
	idle()
	if !hasWarning(a, wSync) {
		t.Fatal("a leader that does not push does not warn")
	}
}

func TestSyncWarningStartsWithTheTerm(t *testing.T) {
	c := newCluster(t)
	a := c.a
	syncerMadeAt(a)
	warnAfter := a.agent().cfg.Sync.WarnAfter
	a.agent().SyncOnce(ctx)
	if _, err := a.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
		t.Fatal(err)
	}
	c.w.clock.advance(warnAfter + time.Minute)
	mustReconcile(t, a)
	if hasWarning(a, wSync) {
		t.Fatalf("standby warns: %s", warningText(a, wSync))
	}
	mustReconcile(t, c.b)
	if _, err := c.b.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
		t.Fatal(err)
	}
	mustReconcile(t, a)
	if hasWarning(a, wSync) {
		t.Fatalf("new leader warns at once: %s", warningText(a, wSync))
	}
	c.w.clock.advance(warnAfter)
	mustReconcile(t, a)
	if hasWarning(a, wSync) {
		t.Fatalf("warns before sync.warn_after has passed: %s", warningText(a, wSync))
	}
	c.w.clock.advance(time.Second)
	mustReconcile(t, a)
	if !hasWarning(a, wSync) {
		t.Fatal("a leader that does not push does not warn")
	}
}
