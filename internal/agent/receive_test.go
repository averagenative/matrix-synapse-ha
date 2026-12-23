//go:build unix

package agent

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
)

// D40: the receiving node decides whether a push writes into it. These
// tests stand in for the sidecar's forced command with fakePush, which keeps
// its protocol (deploy/images/sync-sshd/synha-rrsync, tested in filesync).

// fakePush is a push into a node as the forced command runs one: it holds
// the receive lock shared while it runs and ends once the marker is gone or
// changed, other than in its rescue window (D42); a stubborn one only once
// release is closed as well.
type fakePush struct {
	release chan struct{}
	done    chan struct{}
}

// startPush starts a push into n, or returns nil when the forced command
// would refuse it.
func startPush(t *testing.T, w *world, n *node, stubborn bool) *fakePush {
	t.Helper()
	f, err := os.Open(filepath.Join(n.recvDir, filesync.ReceiveLock))
	if err != nil {
		return nil
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil
	}
	first, err := os.ReadFile(filepath.Join(n.recvDir, filesync.ReceiveMarker))
	if err != nil {
		_ = f.Close()
		return nil
	}
	p := &fakePush{release: make(chan struct{}), done: make(chan struct{})}
	if !stubborn {
		close(p.release)
	}
	go func() {
		defer close(p.done)
		for {
			b, err := os.ReadFile(filepath.Join(n.recvDir, filesync.ReceiveMarker))
			if err != nil || !bytes.Equal(markerIdent(b), markerIdent(first)) {
				<-p.release
				w.record(n.id, "push.stopped")
				_ = f.Close()
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	t.Cleanup(func() {
		select {
		case <-p.release:
		default:
			close(p.release)
		}
		<-p.done
	})
	return p
}

// markerIdent is the marker as the forced command compares it while a push
// runs: without rescue_until.
func markerIdent(b []byte) []byte {
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return b
	}
	delete(m, "rescue_until")
	out, err := json.Marshal(m)
	if err != nil {
		return b
	}
	return out
}

func takesPushes(n *node) bool { return filesync.ReceiveOpen(n.recvDir) }

// Auto mode: the standby takes pushes, the node that serves does not; when
// leadership moves, the new leader stops the push that runs into it before
// its Synapse starts, and the old one takes pushes once its Synapse stopped.
func TestReceiveAutoFollowsLeadership(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if takesPushes(a) || !takesPushes(b) {
		t.Fatalf("open: a %v, b %v; want only the standby b", takesPushes(a), takesPushes(b))
	}
	if startPush(t, aw.world, a, false) != nil {
		t.Fatal("a push into the node that serves was taken")
	}
	p := startPush(t, aw.world, b, false)
	if p == nil {
		t.Fatal("a push into the standby was refused")
	}

	mark := aw.mark()
	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	servingWithin(t, aw, b, 10)
	ev := aw.eventsSince(mark)
	stopped, start := indexOf(ev, "b:push.stopped"), indexOf(ev, "b:synapse.start")
	if stopped < 0 || start < 0 || stopped > start {
		t.Fatalf("the push into b did not end before b's Synapse started:\n%s", strings.Join(ev, "\n"))
	}
	if takesPushes(b) || startPush(t, aw.world, b, false) != nil {
		t.Fatal("b takes pushes while it serves")
	}
	aw.ticks(t, a, 2, time.Second)
	if a.synapseRunning() || !takesPushes(a) {
		t.Fatalf("a: synapse %v, open %v; want stopped and taking pushes", a.synapseRunning(), takesPushes(a))
	}
}

// A push into the node about to serve that does not end (the forced command
// cannot stop it) refuses the start, and says why; the start follows once it
// ended.
func TestReceiveAutoStuckPushRefusesTheStart(t *testing.T) {
	old := receiveWait
	receiveWait = 150 * time.Millisecond
	t.Cleanup(func() { receiveWait = old })
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	p := startPush(t, aw.world, b, true)
	if p == nil {
		t.Fatal("a push into the standby was refused")
	}
	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	aw.ticks(t, b, 4, time.Second)
	if b.synapseRunning() || !hasWarning(b, wReceive) || takesPushes(b) {
		t.Fatalf("b: synapse %v, warning %v, open %v; want refused, warned, closed", b.synapseRunning(), hasWarning(b, wReceive),
			takesPushes(b))
	}
	close(p.release)
	<-p.done
	servingWithin(t, aw, b, 10)
	if hasWarning(b, wReceive) {
		t.Fatal("the warning stayed after the start")
	}
}

// G3 (a): the lease guard ends a sync cycle in flight at the stop point,
// without the tick: a cycle asks whether it may push only when it begins.
func TestReceiveLeaseGuardCancelsTheSyncAtTheStopPoint(t *testing.T) {
	aw := newAutoWorld(t)
	peerA := &PeerInfo{NodeID: "a", APIAddress: "10.0.0.1:7480", PostgresAddress: "10.0.0.1:5432", SyncTarget: "10.0.0.1:2222"}
	peerB := &PeerInfo{NodeID: "b", APIAddress: "10.0.0.2:7480", PostgresAddress: "10.0.0.2:5432", SyncTarget: "10.0.0.2:2222"}
	a := aw.addData("a", autoOpts{leader: true, peer: peerB, token: "tok"})
	b := aw.addData("b", autoOpts{peer: peerA, token: "tok"})
	serving(t, aw, a)
	mustAutoTick(t, b)
	confirmed := aw.clock.now()
	stopAt := confirmed.Add(a.cfg.Auto.ServeLease - a.cfg.SynapseStopBudget())

	hold := make(chan struct{})
	defer close(hold)
	a.sync.entered = make(chan struct{}, 1)
	a.sync.hold.Store(&hold)
	ended := make(chan struct{})
	go func() { defer close(ended); a.agent().SyncOnce(ctx) }()
	select {
	case <-a.sync.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no sync cycle began")
	}

	aw.clock.advance(stopAt.Sub(aw.clock.now()) - 500*time.Millisecond)
	a.agent().leaseGuardOnce(ctx)
	select {
	case <-ended:
		t.Fatal("the cycle ended before the stop point")
	case <-time.After(100 * time.Millisecond):
	}
	aw.clock.advance(time.Second)
	a.agent().leaseGuardOnce(ctx)
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease guard did not end the sync cycle at the stop point")
	}
	if !hasEvent(aw.eventsCopy(), "a:sync.cancelled") {
		t.Fatal("the cycle was not cancelled")
	}
}

// Manual mode has the same exposure: a promote with a confirmation that is
// wrong, or a stuck agent on the old leader, leaves its sync pushing. The
// promoted node stops that push before its Synapse starts and takes no other.
func TestReceiveManualPromoteStopsThePushFirst(t *testing.T) {
	c := newCluster(t)
	c.settle(t)
	if takesPushes(c.a) || !takesPushes(c.b) {
		t.Fatalf("open: a %v, b %v; want only the standby b", takesPushes(c.a), takesPushes(c.b))
	}
	if startPush(t, c.w, c.b, false) == nil {
		t.Fatal("a push into the standby was refused")
	}
	mark := c.w.mark()
	c.a.kill()
	if _, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true}); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	ev := c.w.eventsSince(mark)
	stopped, start := indexOf(ev, "b:push.stopped"), indexOf(ev, "b:synapse.start")
	if stopped < 0 || start < 0 || stopped > start {
		t.Fatalf("the push into b did not end before b's Synapse started:\n%s", strings.Join(ev, "\n"))
	}
	if takesPushes(c.b) || startPush(t, c.w, c.b, false) != nil {
		t.Fatal("the promoted node takes pushes")
	}
}

// Manual mode, a push that does not end: the promoted node does not start
// Synapse until it has.
func TestReceiveManualStuckPushRefusesTheStart(t *testing.T) {
	old := receiveWait
	receiveWait = 150 * time.Millisecond
	t.Cleanup(func() { receiveWait = old })
	c := newCluster(t)
	c.settle(t)
	p := startPush(t, c.w, c.b, true)
	if p == nil {
		t.Fatal("a push into the standby was refused")
	}
	c.a.kill()
	_, _ = c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
	c.settle(t)
	if c.b.synapseRunning() || !hasWarning(c.b, wReceive) || takesPushes(c.b) {
		t.Fatalf("b: synapse %v, warning %v, open %v; want refused, warned, closed", c.b.synapseRunning(),
			hasWarning(c.b, wReceive), takesPushes(c.b))
	}
	close(p.release)
	<-p.done
	c.settle(t)
	if !c.b.synapseRunning() || hasWarning(c.b, wReceive) {
		t.Fatalf("b: synapse %v, warning %v after the push ended", c.b.synapseRunning(), hasWarning(c.b, wReceive))
	}
}

// The tick does not open the marker over a start it did not see: a start
// guard that ran between the tick's reading and its decision, or a start
// still in flight, keeps it closed.
func TestReceiveSetSkipsAfterAStart(t *testing.T) {
	aw := newAutoWorld(t)
	b := aw.addData("b", autoOpts{})
	ag := b.agent()
	gen := ag.receiveGen()
	end, err := ag.receiveClose()
	if err != nil {
		t.Fatal(err)
	}
	ag.receiveSet(gen, true, 1)
	if takesPushes(b) {
		t.Fatal("opened over a start in flight")
	}
	end()
	ag.receiveSet(gen, true, 1)
	if takesPushes(b) {
		t.Fatal("opened with a reading from before a start")
	}
	ag.receiveSet(ag.receiveGen(), true, 1)
	if !takesPushes(b) {
		t.Fatal("not opened on a standby")
	}
}

// A marker that cannot be written is the warning sync.receive.open, and the
// tick leaves it alone for receiveRetry, so that a volume that does not
// answer does not slow every tick.
func TestReceiveOpenFailureBacksOff(t *testing.T) {
	aw := newAutoWorld(t)
	b := aw.addData("b", autoOpts{})
	ag := b.agent()
	if err := os.Chmod(b.recvDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(b.recvDir, 0o755) })
	ag.receiveSet(ag.receiveGen(), true, 1)
	if takesPushes(b) || !hasWarning(b, wReceiveOpen) {
		t.Fatalf("open %v, warned %v; want closed and warned", takesPushes(b), hasWarning(b, wReceiveOpen))
	}
	if err := os.Chmod(b.recvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	ag.receiveSet(ag.receiveGen(), true, 1)
	if takesPushes(b) {
		t.Fatal("tried again before receiveRetry")
	}
	aw.clock.advance(receiveRetry)
	ag.receiveSet(ag.receiveGen(), true, 1)
	if !takesPushes(b) || hasWarning(b, wReceiveOpen) {
		t.Fatalf("after receiveRetry: open %v, warned %v", takesPushes(b), hasWarning(b, wReceiveOpen))
	}
}

// The order the lead's review found (D40): the tick's write of the marker
// stalls on a volume that does not answer and is given up; the node becomes
// the leader, and its start guard removes the marker; then the volume
// recovers and the given-up write lands, so the marker is in place while
// Synapse runs. Instead the guard's removal fails behind the write that has
// not returned, refusing the start, and the start after it removes the
// marker that the write left.
func TestReceiveLateMarkerWriteRefusesTheStart(t *testing.T) {
	oldIO, oldWait := receiveIOTimeout, receiveWait
	receiveIOTimeout, receiveWait = 100*time.Millisecond, 150*time.Millisecond
	t.Cleanup(func() { receiveIOTimeout, receiveWait = oldIO, oldWait })
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)

	gate, entered := make(chan struct{}), make(chan struct{}, 1)
	filesync.SetReceiveHook(b.recvDir, func(step string) {
		if step == "rename" {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-gate
		}
	})
	var recovered bool
	heal := func() {
		if !recovered {
			recovered = true
			close(gate)
		}
	}
	t.Cleanup(func() { heal(); filesync.SetReceiveHook(b.recvDir, nil) })
	mustAutoTick(t, b)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("b's tick did not write the marker")
	}
	if takesPushes(b) || !hasWarning(b, wReceiveOpen) {
		t.Fatalf("b: open %v, warned %v; want the write given up and warned", takesPushes(b), hasWarning(b, wReceiveOpen))
	}

	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	aw.ticks(t, b, 4, time.Second)
	if b.synapseRunning() || !hasWarning(b, wReceive) {
		t.Fatalf("b: synapse %v, warned %v; want the start refused behind the write that has not returned\n%s",
			b.synapseRunning(), hasWarning(b, wReceive), strings.Join(aw.eventsCopy(), "\n"))
	}

	heal()
	for end := time.Now().Add(5 * time.Second); !takesPushes(b); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the given-up write did not land")
		}
	}
	if b.synapseRunning() {
		t.Fatal("b's Synapse runs while the late marker is in place")
	}
	servingWithin(t, aw, b, 10)
	if takesPushes(b) || startPush(t, aw.world, b, false) != nil {
		t.Fatal("b serves with the marker in place")
	}
	if hasWarning(b, wReceive) {
		t.Fatal("the warning stayed after the start")
	}
}

// Defence in depth (D40): while the node may run Synapse, every tick looks
// for the marker; one that is there is removed, loudly.
func TestReceiveMarkerFoundWhileServingIsRemoved(t *testing.T) {
	plant := func(t *testing.T, n *node) {
		t.Helper()
		data := []byte(`{"accept":true,"node":"stray"}` + "\n")
		if err := os.WriteFile(filepath.Join(n.recvDir, filesync.ReceiveMarker), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(t *testing.T, n *node) {
		t.Helper()
		if takesPushes(n) || !hasWarning(n, wReceiveFound) || !strings.Contains(n.logs.String(), "FOUND THE RECEIVE MARKER") {
			t.Fatalf("%s: open %v, warned %v, logged %v; want removed, warned and logged", n.id, takesPushes(n),
				hasWarning(n, wReceiveFound), strings.Contains(n.logs.String(), "FOUND THE RECEIVE MARKER"))
		}
		if !n.synapseRunning() {
			t.Fatalf("%s: Synapse stopped", n.id)
		}
	}
	t.Run("auto", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		serving(t, aw, a)
		plant(t, a)
		aw.ticks(t, a, 1, time.Second)
		check(t, a)
	})
	t.Run("manual", func(t *testing.T) {
		c := newCluster(t)
		c.settle(t)
		plant(t, c.a)
		_ = c.a.tick(t)
		check(t, c.a)
		c.settle(t)
		if !takesPushes(c.b) {
			t.Fatal("the standby stopped taking pushes")
		}
	})
}
