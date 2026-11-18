package agent

import (
	"os"
	"strings"
	"testing"
	"time"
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
