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
)

// blockStateWrites makes every write of n's state file wait until the
// returned function is called (also at the end of the test).
func blockStateWrites(t *testing.T, n *node) (unblock func()) {
	t.Helper()
	release := make(chan struct{})
	var once sync.Once
	unblock = func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	am := n.agent().am
	am.mu.Lock()
	am.sw.write = func(path string, data []byte, mode os.FileMode) error {
		<-release
		return writeFileAtomic(path, data, mode)
	}
	am.mu.Unlock()
	return unblock
}

func readStateFile(t *testing.T, n *node) autoStateDisk {
	t.Helper()
	data, err := os.ReadFile(n.agent().am.path)
	if err != nil {
		t.Fatal(err)
	}
	var d autoStateDisk
	if err := json.Unmarshal(data, &d); err != nil {
		t.Fatal(err)
	}
	return d
}

// G1: the watchdog's kill does not wait for the state file. Every write of
// it blocks from before the lock stops being renewed, and a save that waits
// would wait a minute; the tick does not run (hung, on the disk say), so the
// guard alone decides. The kill lands before the lock expires, and the
// container is started again; the records follow once the disk takes writes.
func TestAutoKillDoesNotWaitForTheStateFile(t *testing.T) {
	old := autoSaveWait
	autoSaveWait = time.Minute
	t.Cleanup(func() { autoSaveWait = old })
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	expiry := aw.clock.now().Add(12 * time.Second)
	aw.etcd.setLock("a", expiry)
	// One tick reads the lock's deadline; then the tick no longer runs.
	aw.clock.advance(500 * time.Millisecond)
	mustAutoTick(t, a)
	stateOnDisk(t, a)
	unblock := blockStateWrites(t, a)

	killed := make(chan time.Time, 1)
	go func() {
		for i := 0; i < 40; i++ {
			aw.clock.advance(500 * time.Millisecond)
			mark := aw.mark()
			a.agent().fenceGuardOnce(ctx)
			if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
				killed <- aw.clock.now()
				return
			}
		}
		killed <- time.Time{}
	}()
	select {
	case at := <-killed:
		if at.IsZero() || !at.Before(expiry) {
			t.Fatalf("killed at %v, the lock expires at %v", at, expiry)
		}
		t.Logf("killed %s before the lock expired, with every state file write blocked", expiry.Sub(at))
	case <-time.After(20 * time.Second):
		t.Fatal("the watchdog's kill waited for the state file")
	}
	if !hasEvent(aw.eventsCopy(), "a:synapse-postgres.start") {
		t.Fatal("Postgres was not started again")
	}
	am := a.agent().am
	am.mu.Lock()
	blocked := am.sw.writing && am.sw.ok < am.sw.want
	am.mu.Unlock()
	if !blocked {
		t.Fatal("no write was blocked: the test did not test anything")
	}
	if d := readStateFile(t, a); d.PostgresRestartPending {
		t.Fatal("the file has a record no write could have made")
	}
	unblock()
	stateOnDisk(t, a)
	if d := readStateFile(t, a); d.PostgresRestartPending || d.LockDeadline.Wall.IsZero() {
		t.Fatalf("after the disk took writes: pending %v, deadline %v; want the restart done and the deadline kept",
			d.PostgresRestartPending, d.LockDeadline.Wall)
	}
}

// The writer: autoNote never waits; autoSave waits at most autoSaveWait, and
// fails then; a later save fails at once while that write still hangs (one
// wait per disk that does not answer, not one per save); a change that
// changes nothing waits for nothing (G4); a failed write is written again
// with the next change.
func TestAutoStateWriter(t *testing.T) {
	old := autoSaveWait
	autoSaveWait = 200 * time.Millisecond
	t.Cleanup(func() { autoSaveWait = old })
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{})
	ag := a.agent()
	mustAutoTick(t, a)
	stateOnDisk(t, a)
	unblock := blockStateWrites(t, a)

	t0 := time.Now()
	ag.autoNote(func(s *autoStateDisk) { s.Seen = 7 })
	ag.autoNote(func(s *autoStateDisk) { s.Seen = 7 })
	if d := time.Since(t0); d > 100*time.Millisecond {
		t.Fatalf("autoNote took %v", d)
	}
	t0 = time.Now()
	err := ag.autoSave(func(s *autoStateDisk) { s.SeenRev = 9 })
	if d := time.Since(t0); err == nil || d < autoSaveWait || d > autoSaveWait+time.Second {
		t.Fatalf("autoSave on a blocked disk: %v after %v; want an error after %v", err, d, autoSaveWait)
	}
	time.Sleep(autoSaveWait)
	t0 = time.Now()
	if err := ag.autoSave(func(s *autoStateDisk) { s.SeenRev = 10 }); err == nil || time.Since(t0) > 100*time.Millisecond {
		t.Fatalf("a second autoSave while the write hangs: %v after %v; want an error at once", err, time.Since(t0))
	}
	ag.am.mu.Lock()
	if ag.am.disk.Seen != 7 || ag.am.disk.SeenRev != 10 {
		t.Fatalf("memory: seen %d, rev %d", ag.am.disk.Seen, ag.am.disk.SeenRev)
	}
	ag.am.mu.Unlock()
	unblock()
	stateOnDisk(t, a)
	if d := readStateFile(t, a); d.Seen != 7 || d.SeenRev != 10 {
		t.Fatalf("file: seen %d, rev %d; want the newest", d.Seen, d.SeenRev)
	}

	// A write that fails: the save says so, and the next change, even one
	// that changes nothing, writes again.
	fail := true
	ag.am.mu.Lock()
	ag.am.sw.write = func(path string, data []byte, mode os.FileMode) error {
		if fail {
			return errors.New("no space left on device")
		}
		return writeFileAtomic(path, data, mode)
	}
	ag.am.mu.Unlock()
	if err := ag.autoSave(func(s *autoStateDisk) { s.Seen = 8 }); err == nil || !hasWarning(a, wAutoState) {
		t.Fatalf("a failed write: %v, warned %v", err, hasWarning(a, wAutoState))
	}
	ag.am.mu.Lock()
	fail = false
	ag.am.mu.Unlock()
	if err := ag.autoSave(func(s *autoStateDisk) { s.Seen = 8 }); err != nil {
		t.Fatalf("the save after the disk works again: %v", err)
	}
	if d := readStateFile(t, a); d.Seen != 8 || hasWarning(a, wAutoState) {
		t.Fatalf("file seen %d, warned %v", d.Seen, hasWarning(a, wAutoState))
	}
}

// G5: a read of the store does not wait for the state file, whatever it
// learns (here a newer revision of the leader record, which is noted).
func TestAutoStoreReadDoesNotWaitForTheStateFile(t *testing.T) {
	old := autoSaveWait
	autoSaveWait = time.Minute
	t.Cleanup(func() { autoSaveWait = old })
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	stateOnDisk(t, a)
	ag := a.agent()
	ag.am.mu.Lock()
	before := ag.am.disk.SeenRev
	ag.am.mu.Unlock()
	blockStateWrites(t, a)
	aw.clock.advance(time.Second)
	done := make(chan storeView, 1)
	// The record is written again (the same value): its revision moves on.
	aw.etcd.put(leaderKey("synha"), aw.etcd.snapshot().kv[leaderKey("synha")].val)
	go func() {
		ag.am.mu.Lock()
		ec := ag.am.etcd
		ag.am.mu.Unlock()
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		done <- ag.readStore(rctx, ec)
	}()
	var sv storeView
	select {
	case sv = <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the read waited for the state file")
	}
	ag.am.mu.Lock()
	after := ag.am.disk.SeenRev
	ag.am.mu.Unlock()
	if !sv.ok() || after <= before || after != sv.recRev {
		t.Fatalf("read ok %v at revision %d; noted revision %d, was %d", sv.ok(), sv.recRev, after, before)
	}
}

// Rule 4 with a disk that does not take writes: the give-up is not on disk,
// so the record is not released (the other node waits for the lease to end
// instead); once the disk takes writes, it is.
func TestAutoReleaseWaitsForTheStateFile(t *testing.T) {
	old := autoSaveWait
	autoSaveWait = 200 * time.Millisecond
	t.Cleanup(func() { autoSaveWait = old })
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	stateOnDisk(t, a)
	unblock := blockStateWrites(t, a)
	aw.makeReplica("a")
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() {
		t.Fatal("Synapse runs after the give-up")
	}
	if r := aw.etcd.record(); r.Released {
		t.Fatalf("released while the give-up could not be on disk: %+v", r)
	}
	unblock()
	stateOnDisk(t, a)
	// A release not sent is tried again after the next read.
	for i := 0; i < 10 && !aw.etcd.record().Released; i++ {
		aw.ticks(t, a, 1, time.Second)
	}
	if r := aw.etcd.record(); !r.Released {
		t.Fatalf("not released once the disk took writes: %+v", r)
	}
}

// D41 and the claim: the claim's epoch is on disk before the claim, as when
// the claim wrote the file itself, when the disk takes the write within
// autoSaveWait. A disk that does not take it does not stop the claim (D23,
// a loud warning): it goes once the wait ends.
func TestAutoClaimWaitsForTheStateFile(t *testing.T) {
	old := autoSaveWait
	t.Cleanup(func() { autoSaveWait = old })
	replica := func(t *testing.T) (*autoWorld, *node) {
		t.Helper()
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{})
		mustAutoTick(t, a)
		stateOnDisk(t, a)
		if r := aw.etcd.record(); r.Node != "" {
			t.Fatalf("a replica claimed: %+v", r)
		}
		return aw, a
	}
	t.Run("slow disk", func(t *testing.T) {
		autoSaveWait = 3 * time.Second
		aw, a := replica(t)
		unblock := blockStateWrites(t, a)
		aw.makeLeader("a")
		aw.clock.advance(time.Second)
		done := make(chan error, 1)
		go func() { done <- a.agent().AutoOnce(ctx) }()
		for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if r := aw.etcd.record(); r.Node != "" {
				t.Fatalf("claimed while the claim's epoch could not be on disk: %+v", r)
			}
		}
		unblock()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("the tick did not end")
		}
		r := aw.etcd.record()
		if r.Node != "a" {
			t.Fatalf("no claim in the tick: %+v\n%s", r, strings.Join(aw.eventsCopy(), "\n"))
		}
		stateOnDisk(t, a)
		if d := readStateFile(t, a); d.Serve.Highest < r.Epoch {
			t.Fatalf("the state file's highest epoch %d is below the claim's %d", d.Serve.Highest, r.Epoch)
		}
		if strings.Contains(a.logs.String(), "claiming anyway") {
			t.Fatal("warned with the epoch on disk")
		}
	})
	t.Run("disk not taking writes", func(t *testing.T) {
		autoSaveWait = 200 * time.Millisecond
		aw, a := replica(t)
		blockStateWrites(t, a)
		aw.makeLeader("a")
		aw.clock.advance(time.Second)
		mustAutoTick(t, a)
		if r := aw.etcd.record(); r.Node != "a" {
			t.Fatalf("a disk that does not take writes stopped the claim: %+v", r)
		}
		if !strings.Contains(a.logs.String(), "claiming anyway") {
			t.Fatal("no warning that the claim's epoch is not on disk")
		}
	})
	// The claim landed and its epoch is not in the state file; the agent
	// restarts. The record in the store is then another process's: the node
	// claims above it, and serves only after a full wait.
	t.Run("restart after a claim the file does not know", func(t *testing.T) {
		autoSaveWait = 200 * time.Millisecond
		aw, a := replica(t)
		am := a.agent().am
		am.mu.Lock()
		am.sw.write = func(string, []byte, os.FileMode) error { return errors.New("input/output error (stand-in)") }
		am.mu.Unlock()
		aw.makeLeader("a")
		aw.clock.advance(time.Second)
		mustAutoTick(t, a)
		first := aw.etcd.recordNonce()
		if first.Node != "a" {
			t.Fatalf("no claim: %+v", first)
		}
		if d := readStateFile(t, a); d.Serve.Highest >= first.Epoch || d.Serve.Nonce == first.Nonce {
			t.Fatalf("the state file knows the claim: %+v", d.Serve)
		}
		aw.restartAuto(a)
		claimAt := aw.clock.now()
		wait := a.cfg.Auto.ServeLease + config.ServeLeaseSlack
		noStartFor(t, aw, a, int(wait/time.Second)+2, claimAt)
		servingWithin(t, aw, a, 10)
		if r := aw.etcd.recordNonce(); r.Node != "a" || r.Epoch <= first.Epoch || r.Nonce == first.Nonce {
			t.Fatalf("serves under %+v; want a new record above %+v", r, first)
		}
	})
}

// The limit of G1: the agent goes down right after the watchdog's kill,
// before the kill's record reached the state file. The restarted agent does
// not start the container (it cannot tell that kill from an operator's), and
// status says what to do; the warning goes once the container runs. With
// the record on disk, the container is started and no such warning is set.
func TestAutoPostgresStoppedWithoutARecordSaysWhatToDo(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	stateOnDisk(t, a)
	a.fake.SetRunning("synapse-postgres", false)
	aw.restartAuto(a)
	aw.ticks(t, a, 2, time.Second)
	msg := warningText(a, wPostgresStopped)
	if !strings.Contains(msg, "compose start postgres") {
		t.Fatalf("warning %q; want one that says to run compose start postgres", msg)
	}
	if a.fake.Running("synapse-postgres") {
		t.Fatal("synha started a Postgres container it has no record of stopping")
	}
	a.fake.SetRunning("synapse-postgres", true)
	aw.ticks(t, a, 1, postgresStoppedEvery)
	if hasWarning(a, wPostgresStopped) {
		t.Fatal("the warning stayed once the container runs")
	}

	a.agent().autoNote(func(s *autoStateDisk) { s.PostgresRestartPending = true })
	stateOnDisk(t, a)
	a.fake.SetRunning("synapse-postgres", false)
	aw.restartAuto(a)
	aw.ticks(t, a, 2, postgresStoppedEvery)
	if !a.fake.Running("synapse-postgres") || hasWarning(a, wPostgresStopped) {
		t.Fatalf("with the record on disk: running %v, warned %v; want started, no warning",
			a.fake.Running("synapse-postgres"), hasWarning(a, wPostgresStopped))
	}
}
