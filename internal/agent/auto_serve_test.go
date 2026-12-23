package agent

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// Rule 4 on disk: a record is given up on disk before it is released, so
// that a restarted agent never keeps a Synapse under a released record. The
// give-up's write comes in an earlier step than the release (which waits for
// Synapse to be confirmed down): while the state file cannot be written, no
// release is sent; once it can, the release follows.
func TestAutoNoReleaseWhileTheGiveUpIsNotOnDisk(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	if err := os.Chmod(a.cfg.StateDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(a.cfg.StateDir, 0o700) })
	aw.pat("a").set(func(p *fakePatroni) { p.state = "restarting" })
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() {
		t.Fatal("Synapse runs after Patroni's no")
	}
	if r := aw.etcd.recordNonce(); r.Released {
		t.Fatalf("the record was released while the give-up could not be written to the state file: %+v", r)
	}
	if err := os.Chmod(a.cfg.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	aw.ticks(t, a, 2, time.Second)
	if r := aw.etcd.recordNonce(); !r.Released {
		t.Fatalf("not released once the state file can be written: %+v", r)
	}
	if d := a.agent().serveState().Disk(); d.Epoch != 0 {
		t.Fatalf("the state file still holds the released record: %+v", d)
	}
}

// serveRun bounds how many rounds of actions one event leads to. A claim
// that the bound cuts off must still be answered (not sent): the machine
// counts it as in flight and writes nothing more until it is answered, so a
// dropped one would keep the lock holder from ever claiming again.
func TestAutoRoundLimitAnswersTheWriteInFlight(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	// Every claim is refused, more often than one event's rounds allow: each
	// refusal leads to a read, and the read to the next claim.
	faults := make([]string, 4*serveRounds)
	for i := range faults {
		faults[i] = "condfail"
	}
	aw.etcd.fault("a", faults...)
	_ = autoTick(t, a)
	if st := a.agent().serveStatus(); st.WriteInFlight {
		t.Fatalf("a claim is left in flight after the round limit: %+v", st)
	}
	aw.etcd.mu.Lock()
	aw.etcd.putFaults["a"] = nil
	aw.etcd.mu.Unlock()
	aw.clock.advance(time.Second)
	servingWithin(t, aw, a, 5)
	if !strings.Contains(strings.Join(aw.eventsCopy(), "\n"), "a:epoch@") {
		t.Fatalf("no claim landed:\n%s", strings.Join(aw.eventsCopy(), "\n"))
	}
}

// D33: the start token is on disk, durably, when the engine is asked to
// start Synapse, and allows the start until the serving lease's stop, under
// this node's record.
func TestAutoStartTokenWrittenBeforeTheStart(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	var at time.Time
	var tok startToken
	var seen bool
	a.eng.pre = func(cid, verb string) {
		if cid != "synapse" || verb != "start" {
			return
		}
		data, err := os.ReadFile(filepath.Join(a.cfg.Synapse.StartTokenDir, startTokenFile))
		seen = err == nil && json.Unmarshal(data, &tok) == nil
		at = aw.clock.now()
	}
	serving(t, aw, a)
	if !seen {
		t.Fatal("no start token when the engine was asked to start Synapse")
	}
	st := a.agent().serveStatus()
	notAfter := time.Unix(0, int64(tok.NotAfter*1e9))
	if left := notAfter.Sub(at); left <= 0 || left > a.cfg.Auto.ServeLease-a.agent().stopBudget() {
		t.Fatalf("the token allows a start for %v, want up to the lease's stop (%v)", left, a.cfg.Auto.ServeLease-a.agent().stopBudget())
	}
	if tok.Node != "a" || tok.Epoch != st.Epoch || tok.Nonce != st.Rec.Nonce {
		t.Fatalf("token %+v, record %+v", tok, st.Rec)
	}
}

// D33: a token that cannot be written refuses the start (the engine is not
// asked), with a warning; Synapse starts once it can be written.
func TestAutoStartTokenWriteFailureRefusesTheStart(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	dir := a.cfg.Synapse.StartTokenDir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	mark := aw.mark()
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() || hasEvent(aw.eventsSince(mark), "a:synapse.start") || !hasWarning(a, wStartToken) {
		t.Fatalf("running %v, warning %q:\n%s", a.synapseRunning(), warningText(a, wStartToken), strings.Join(aw.eventsSince(mark), "\n"))
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	servingWithin(t, aw, a, 3)
	if hasWarning(a, wStartToken) {
		t.Fatal("the warning stays")
	}
}

// D33: at its start the agent deletes the token an earlier process left,
// before it asks the engine whether Synapse runs.
func TestAutoStartTokenDeletedAtAgentStart(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	path := filepath.Join(a.cfg.Synapse.StartTokenDir, startTokenFile)
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("setup: no token after the start: %v", err)
	}
	var atFind []bool
	h := func(name string) {
		if name == "synapse" {
			_, err := os.Stat(path)
			atFind = append(atFind, err == nil)
		}
	}
	a.eng.onFind.Store(&h)
	aw.restartAuto(a)
	a.eng.onFind.Store(nil)
	if len(atFind) == 0 || atFind[0] {
		t.Fatalf("the token was still there when the restarted agent first looked at Synapse (%v)", atFind)
	}
}

// D33: the token is deleted when the record is given up, and when the store
// is held as lost.
func TestAutoStartTokenDeletedWhenSynapseMayNotRun(t *testing.T) {
	path := func(n *node) string { return filepath.Join(n.cfg.Synapse.StartTokenDir, startTokenFile) }
	t.Run("given up", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		serving(t, aw, a)
		aw.pat("a").set(func(p *fakePatroni) { p.state = "restarting" })
		aw.clock.advance(time.Second)
		_ = autoTick(t, a)
		if _, err := os.Stat(path(a)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the token is still there after the give-up: %v", err)
		}
	})
	t.Run("store lost", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		serving(t, aw, a)
		a.agent().storeLost("test")
		if _, err := os.Stat(path(a)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the token is still there with the store lost: %v", err)
		}
	})
}

// D33: a start of Synapse that the agent did not make (an operator's
// `compose up -d`) finds no token on the standby, and none on the leader's
// peer during its takeover wait: the container exits before Synapse runs.
func TestAutoForeignStartFindsNoToken(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	_ = b.eng.Start(ctx, "synapse")
	if b.synapseRunning() {
		t.Fatal("a foreign start ran Synapse on the standby")
	}
	// The lock moves to b, which claims over a's record and waits.
	aw.etcd.setDown("a", true)
	aw.makeReplica("a")
	aw.makeLeader("b")
	for i := 0; i < 3; i++ {
		aw.clock.advance(time.Second)
		_ = autoTick(t, b)
	}
	if b.agent().serveStatus().WaitLeft <= 0 {
		t.Fatalf("setup: b does not wait: %+v", b.agent().serveStatus())
	}
	_ = b.eng.Start(ctx, "synapse")
	if b.synapseRunning() {
		t.Fatal("a foreign start ran Synapse during the takeover wait")
	}
}

// D33: in automatic mode the agent does not start a Synapse container that
// does not run the start gate, and says why.
func TestAutoRefusesAnUngatedSynapse(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	a.fake.Add(engine.Container{Name: "synapse", Entrypoint: []string{"/start.py"}})
	mark := aw.mark()
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() || hasEvent(aw.eventsSince(mark), "a:synapse.start") ||
		!strings.Contains(warningText(a, wStartGate), "start gate") {
		t.Fatalf("running %v, warning %q", a.synapseRunning(), warningText(a, wStartGate))
	}
}

// The lease ends on the boot clock too (D20, D32), for the guard and for the
// queries alike: after a suspend that the monotonic clock did not see, with
// the wall clock stepped back as far, the boot clock alone says the lease
// has ended. The status (the query clock) must not call serving what the
// guard stops.
func TestAutoLeaseEndsOnTheBootClock(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	if st := a.agent().serveStatus(); !st.Serving {
		t.Fatalf("not serving: %+v", st)
	}
	// A minute of suspend: the boot clock moves, the monotonic and the wall
	// clock (stepped back by as much) do not.
	aw.mu.Lock()
	aw.bootAt = aw.bootAt.Add(-time.Minute)
	aw.mu.Unlock()
	if st := a.agent().serveStatus(); st.Serving || !strings.Contains(st.Why, "boot clock") {
		t.Fatalf("the status calls serving a lease the boot clock has ended: %+v", st)
	}
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("the guard did not stop Synapse when the boot clock ended the lease")
	}
}
