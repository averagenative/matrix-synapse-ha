package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// diskTarget is a's flushed WAL position in the step-down tests.
const diskTarget = postgres.LSN(0x5000)

// diskStepDownWorld prepares a, the leader of a diskPair, for a step-down
// (D37): short catch-up waits; a store whose leader key names a until it is
// deleted; a Patroni that stops answering when its container is killed; and
// WAL positions with b caught up to diskTarget.
func diskStepDownWorld(t *testing.T, aw *autoWorld, a *node) {
	t.Helper()
	wait, poll := diskCatchUpWait, diskCatchUpPoll
	diskCatchUpWait, diskCatchUpPoll = 200*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { diskCatchUpWait, diskCatchUpPoll = wait, poll })
	aw.etcd.setLockLease("a", fakeLockLease, 7, time.Time{})
	prev := a.eng.hook
	a.eng.hook = func(cid, verb string) {
		prev(cid, verb)
		if cid == "synapse-postgres" && verb == "kill" {
			aw.pat(a.id).set(func(p *fakePatroni) {
				p.err, p.holds, p.role, p.state = errors.New("connection refused"), false, "", ""
			})
		}
	}
	standbyAt(a, diskTarget, diskTarget)
}

// standbyAt makes a's Postgres report diskTarget flushed and b at flush and
// replay.
func standbyAt(a *node, flush, replay postgres.LSN) {
	a.pg.set(func(p *fakePG) {
		p.wal = func() (postgres.WALPositions, error) {
			return postgres.WALPositions{Flush: diskTarget, Standbys: []postgres.StandbyPosition{
				{Name: "b", State: "streaming", Flush: flush, Replay: replay}}}, nil
		}
	})
}

// diskKills counts the kills of id's Postgres container.
func diskKills(aw *autoWorld, id string) int {
	n := 0
	for _, e := range aw.eventsCopy() {
		if e == id+":synapse-postgres.kill" {
			n++
		}
	}
	return n
}

// firstEvent is the index of the first event from from on that starts with
// one of prefixes, -1 when there is none.
func firstEvent(events []string, from int, prefixes ...string) int {
	for i := from; i < len(events); i++ {
		for _, p := range prefixes {
			if strings.HasPrefix(events[i], p) {
				return i
			}
		}
	}
	return -1
}

func pgRunning(n *node) bool { return n.fake.Running("synapse-postgres") }

// D37: a leader whose data volume stays full stops Synapse, waits for the
// standby to flush and replay its WAL, then kills its Postgres container,
// keeps it stopped and deletes Patroni's leader key; it never asks Patroni
// to switch over (the demotion's checkpoint PANICs on a full volume). Once
// the other node holds the lock, the container is started again.
func TestAutoDiskFullLeaderHandsOver(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	var atKill leaderRecord
	a.eng.pre = func(cid, verb string) {
		if cid == "synapse-postgres" && verb == "kill" {
			atKill = aw.etcd.record()
		}
	}
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter-1)
	if n := diskKills(aw, "a"); n != 0 {
		t.Fatalf("stepped down after %d failed writes: kills = %d", diskStepDownAfter-1, n)
	}
	r := a.agent().Status(context.Background())
	if r.Healthy || !hasLine(r.Problems, "the Postgres data volume is full") {
		t.Fatalf("status of a leader on a full volume: healthy %v, problems %q", r.Healthy, r.Problems)
	}
	if !hasWarning(a, wDiskFull) || r.Node.Postgres.Disk == nil || !r.Node.Postgres.Disk.NoSpace {
		t.Fatalf("no disk warning or report: %v, %+v", a.agent().warn.list(), r.Node.Postgres.Disk)
	}
	from := len(aw.eventsCopy())
	diskChecks(t, aw, a, 1)
	ev := aw.eventsCopy()
	stop := firstEvent(ev, from, "a:synapse.stop", "a:synapse.kill")
	wal := firstEvent(ev, from, "a:pg.wal")
	kill := firstEvent(ev, from, "a:synapse-postgres.kill")
	del := firstEvent(ev, from, "a:delete-lock:a")
	if stop < 0 || wal < stop || kill < wal || del < kill {
		t.Fatalf("order: Synapse stop %d, WAL read %d, kill %d, key delete %d, want increasing:\n%s", stop, wal, kill, del,
			strings.Join(ev[from:], "\n"))
	}
	if n := aw.pat("a").switchoverCount(); n != 0 {
		t.Fatalf("Patroni was asked to switch over %d times", n)
	}
	if atKill.Node != "a" || !atKill.Released {
		t.Fatalf("record at the kill: %+v, want a's, released", atKill)
	}
	if a.synapseRunning() || pgRunning(a) {
		t.Fatalf("after the step-down: Synapse running %v, Postgres running %v", a.synapseRunning(), pgRunning(a))
	}
	if w := warningText(a, wAutoDiskHold); !strings.Contains(w, "kept stopped until b holds the leader lock") {
		t.Fatalf("hold warning = %q", w)
	}
	if w := warningText(a, wAutoDiskHandover); !strings.Contains(w, "leadership was handed to b") {
		t.Fatalf("handover warning = %q", w)
	}
	r = a.agent().Status(context.Background())
	if r.Healthy || !hasLine(r.Problems, "is kept stopped until b holds the leader lock") {
		t.Fatalf("status during the hold: healthy %v, problems %q", r.Healthy, r.Problems)
	}
	if !strings.Contains(a.logs.String(), "the standby has everything this node acknowledged") {
		t.Fatal("the catch-up is not logged")
	}
	// Nobody holds the lock yet: the container stays stopped, and a fence
	// restart pending from elsewhere does not start it.
	a.agent().am.mu.Lock()
	a.agent().am.fenceRestartPending = true
	a.agent().am.mu.Unlock()
	aw.ticks(t, a, 5, time.Second)
	if pgRunning(a) {
		t.Fatal("the held container was started before b held the lock")
	}
	// b takes the lock: a's container starts, and the hold ends.
	aw.etcd.setLock("b", time.Time{})
	mustAutoTick(t, a)
	if !pgRunning(a) || a.agent().diskHoldHolds() || hasWarning(a, wAutoDiskHold) {
		t.Fatalf("after b took the lock: Postgres running %v, held %v, warnings %v", pgRunning(a), a.agent().diskHoldHolds(),
			a.agent().warn.list())
	}
	a.agent().am.mu.Lock()
	persisted := a.agent().am.disk.DiskHold
	a.agent().am.mu.Unlock()
	if persisted != nil {
		t.Fatalf("hold still in the state file: %+v", persisted)
	}
	// No second step-down within the backoff.
	diskChecks(t, aw, a, 10)
	if n := diskKills(aw, "a"); n != 1 {
		t.Fatalf("kills = %d, want 1", n)
	}
}

// D37: the standby does not reach the leader's flushed position in time:
// nothing is killed, the leader serves again, and the step-down is not tried
// again within the backoff.
func TestAutoDiskStepDownCatchUpTimeout(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	standbyAt(a, diskTarget, diskTarget-0x100)
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter)
	if n := diskKills(aw, "a"); n != 0 {
		t.Fatalf("kills = %d, want 0", n)
	}
	w := warningText(a, wAutoDiskHandover)
	if !strings.Contains(w, "abandoned without killing anything") || !strings.Contains(w, "did not report flushing and replaying up to 0/5000") {
		t.Fatalf("warning = %q", w)
	}
	aw.clock.advance(autoHandoverWait)
	diskChecks(t, aw, a, 3)
	if !a.synapseRunning() || !pgRunning(a) {
		t.Fatalf("after the abandoned step-down: Synapse running %v, Postgres running %v", a.synapseRunning(), pgRunning(a))
	}
	reads := 0
	for _, e := range aw.eventsCopy() {
		if e == "a:pg.wal" {
			reads++
		}
	}
	standbyAt(a, diskTarget, diskTarget)
	diskChecks(t, aw, a, 10)
	if n := diskKills(aw, "a"); n != 0 {
		t.Fatalf("stepped down again within the backoff: kills = %d", n)
	}
	after := 0
	for _, e := range aw.eventsCopy() {
		if e == "a:pg.wal" {
			after++
		}
	}
	if after != reads {
		t.Fatalf("WAL read again within the backoff: %d reads, then %d", reads, after)
	}
}

// D37: the leader's WAL position cannot be read (Postgres in crash recovery,
// hung, or held): nothing is killed and the leader serves again.
func TestAutoDiskStepDownUnreadablePosition(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	a.pg.set(func(p *fakePG) {
		p.wal = func() (postgres.WALPositions, error) {
			return postgres.WALPositions{}, errors.New("FATAL: the database system is in recovery mode")
		}
	})
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter)
	if n := diskKills(aw, "a"); n != 0 {
		t.Fatalf("kills = %d, want 0", n)
	}
	if w := warningText(a, wAutoDiskHandover); !strings.Contains(w, "WAL position cannot be read") {
		t.Fatalf("warning = %q", w)
	}
	aw.clock.advance(autoHandoverWait)
	diskChecks(t, aw, a, 3)
	if !a.synapseRunning() {
		t.Fatal("Synapse does not run again after the abandoned step-down")
	}
}

// D37: nobody takes the lock after the kill: the container is started again
// after diskHoldMax, so the cluster is not left without a database.
func TestAutoDiskHoldEndsWhenNobodyTakesTheLock(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter)
	if n := diskKills(aw, "a"); n != 1 {
		t.Fatalf("kills = %d, want 1", n)
	}
	if h := aw.etcd.lockHolderNow(); h != "" {
		t.Fatalf("lock holder after the step-down = %q, want none (deleted)", h)
	}
	aw.ticks(t, a, 80, time.Second)
	if pgRunning(a) {
		t.Fatal("started before diskHoldMax")
	}
	aw.ticks(t, a, 12, time.Second)
	if !pgRunning(a) || a.agent().diskHoldHolds() {
		t.Fatalf("after diskHoldMax: Postgres running %v, held %v", pgRunning(a), a.agent().diskHoldHolds())
	}
	if w := warningText(a, wAutoDiskHandover); !strings.Contains(w, "did not take the leader lock within") {
		t.Fatalf("warning = %q", w)
	}
	if !strings.Contains(a.logs.String(), "although no other node took the leader lock") {
		t.Fatal("the start without a lock holder is not logged")
	}
}

// D37: the hold survives an agent restart, and a container started during
// the hold is killed again.
func TestAutoDiskHoldSurvivesAgentRestart(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter)
	if n := diskKills(aw, "a"); n != 1 {
		t.Fatalf("kills = %d, want 1", n)
	}
	aw.restartAuto(a)
	if !a.agent().diskHoldHolds() || !hasWarning(a, wAutoDiskHold) {
		t.Fatalf("after the restart: held %v, warnings %v", a.agent().diskHoldHolds(), a.agent().warn.list())
	}
	aw.ticks(t, a, 3, time.Second)
	if pgRunning(a) {
		t.Fatal("the restarted agent started the held container")
	}
	// Someone starts it: the hold kills it again.
	a.fake.SetRunning("synapse-postgres", true)
	mustAutoTick(t, a)
	if pgRunning(a) || diskKills(aw, "a") != 2 {
		t.Fatalf("a container started during the hold: running %v, kills %d", pgRunning(a), diskKills(aw, "a"))
	}
	aw.etcd.setLock("b", time.Time{})
	mustAutoTick(t, a)
	if !pgRunning(a) || a.agent().diskHoldHolds() {
		t.Fatalf("after b took the lock: running %v, held %v", pgRunning(a), a.agent().diskHoldHolds())
	}
}

// D37 backstop: Patroni reports this node's Postgres stopping for
// diskStopStuck while the volume is full (the shutdown that hangs in crash
// recovery): the container is killed and held, and the key deleted.
func TestAutoDiskBackstopKillsAStuckStop(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	aw.pat("a").set(func(p *fakePatroni) { p.state = "stopping" })
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, int(diskStopStuck/time.Second)-5)
	if n := diskKills(aw, "a"); n != 0 {
		t.Fatalf("killed before diskStopStuck: %d", n)
	}
	diskChecks(t, aw, a, 10)
	if n := diskKills(aw, "a"); n != 1 {
		t.Fatalf("kills = %d, want 1", n)
	}
	if !a.agent().diskHoldHolds() || aw.etcd.lockHolderNow() != "" {
		t.Fatalf("held %v, lock holder %q", a.agent().diskHoldHolds(), aw.etcd.lockHolderNow())
	}
	if w := warningText(a, wAutoDiskHandover); !strings.Contains(w, "did not end within") {
		t.Fatalf("warning = %q", w)
	}
	// Not when the volume has room: a stop that takes long is Patroni's.
	aw2, c, _ := diskPair(t, peerVolume(roomyVolume))
	aw2.pat("a").set(func(p *fakePatroni) { p.state = "stopping" })
	diskChecks(t, aw2, c, int(diskStopStuck/time.Second)+10)
	if n := diskKills(aw2, "a"); n != 0 {
		t.Fatalf("killed a stop on a volume with room: %d", n)
	}
}

// D37: a hold that ends while another hold wants Postgres stopped leaves the
// container to that hold: a lapse of this node's lock (D36) gets a pending
// restart, a store held as lost keeps it stopped.
func TestAutoDiskHoldEndsUnderAnotherHold(t *testing.T) {
	t.Run("lapse", func(t *testing.T) {
		aw, a, _ := diskPair(t, peerVolume(roomyVolume))
		setDisk(a, fullDisk())
		diskChecks(t, aw, a, diskStepDownAfter)
		if n := diskKills(aw, "a"); n != 1 {
			t.Fatalf("kills = %d, want 1", n)
		}
		ag := a.agent()
		ag.am.mu.Lock()
		ag.am.lapse = &lapseState{hold: true}
		ag.am.mu.Unlock()
		ag.diskHoldStep(context.Background(), storeView{at: ag.now(), lockFound: true, lockHolder: "b"})
		ag.am.mu.Lock()
		pending, saved := ag.am.fenceRestartPending, ag.am.disk.PostgresRestartPending
		ag.am.mu.Unlock()
		if pgRunning(a) || ag.diskHoldHolds() || !pending || !saved {
			t.Fatalf("running %v, held %v, restart pending %v (saved %v)", pgRunning(a), ag.diskHoldHolds(), pending, saved)
		}
	})
	t.Run("store lost", func(t *testing.T) {
		aw, a, _ := diskPair(t, peerVolume(roomyVolume))
		setDisk(a, fullDisk())
		diskChecks(t, aw, a, diskStepDownAfter)
		if n := diskKills(aw, "a"); n != 1 {
			t.Fatalf("kills = %d, want 1", n)
		}
		mark := aw.mark()
		aw.etcd.recreate(7002)
		aw.ticks(t, a, int(diskHoldMax/time.Second)+5, time.Second)
		if a.agent().diskHoldHolds() {
			t.Fatal("still held after diskHoldMax")
		}
		lostAndHeld(t, aw, a, mark)
		if i := firstEvent(aw.eventsSince(mark), 0, "a:synapse-postgres.start"); i >= 0 {
			t.Fatalf("the container was started although the store is held as lost:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
		}
		a.agent().am.mu.Lock()
		down := a.agent().am.disk.PostgresHeldDown
		a.agent().am.mu.Unlock()
		if !down {
			t.Fatal("the store's hold does not own the stopped container")
		}
	})
}

// D37 (sub1): once the other node holds the lock after the step-down,
// status keeps saying that this node gave up leadership, across an agent
// restart and while the volume stays full or the test write cannot be run
// (0 B free reads full, never almost full); Postgres held while Patroni
// reports it stopped says that the volume is full. A test write that works
// clears it.
func TestAutoDiskGaveUpStaysUntilAWriteWorks(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter)
	if n := diskKills(aw, "a"); n != 1 {
		t.Fatalf("kills = %d, want 1", n)
	}
	r := a.agent().Status(context.Background())
	if hasLine(r.Problems, "gave up leadership") {
		t.Fatalf("during the hold the hold is the problem, not the handover: %q", r.Problems)
	}
	aw.etcd.setLock("b", time.Time{})
	mustAutoTick(t, a)
	if a.agent().diskHoldHolds() || !pgRunning(a) {
		t.Fatalf("after b took the lock: held %v, running %v", a.agent().diskHoldHolds(), pgRunning(a))
	}
	gaveUp := func(when string) StatusReport {
		t.Helper()
		r := a.agent().Status(context.Background())
		if r.Healthy || !hasLine(r.Problems, "this node gave up leadership at ") ||
			!hasLine(r.Problems, " to b because its Postgres data volume was full (D37); free space") {
			t.Fatalf("%s: problems %q", when, r.Problems)
		}
		if hasLine(r.Problems, "almost full") {
			t.Fatalf("%s: a full volume reads almost full: %q", when, r.Problems)
		}
		return r
	}
	gaveUp("after the hold")
	// The restarted container before Patroni put a database in the
	// directory: 0 B free and no test write.
	// (The first look waits: the tick that started the container asked
	// Patroni before it ran.)
	setDisk(a, &postgres.Disk{SizeBytes: 1 << 30})
	diskChecks(t, aw, a, 2)
	r = gaveUp("with the test write not run")
	if !hasLine(r.Problems, "is full: 0 B of 1.0 GiB free, less than one block; the test write could not be run") {
		t.Fatalf("0 B free without a test write: %q", r.Problems)
	}
	// Patroni reports the restarted container's Postgres stopped: the
	// agent's queries are held, and the reason names the volume.
	aw.pat("a").set(func(p *fakePatroni) { p.state = "stopped" })
	mustAutoTick(t, a)
	a.pg.w.mu.Lock()
	held := a.pg.held
	a.pg.w.mu.Unlock()
	if held != "Patroni reports Postgres stopped; its data volume is full, and Postgres needs room to start (D37)" {
		t.Fatalf("Postgres held with %q", held)
	}
	aw.restartAuto(a)
	mustAutoTick(t, a)
	gaveUp("after an agent restart")
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, 2)
	gaveUp("with the test write failing")
	// Space freed: a test write works.
	setDisk(a, &postgres.Disk{SizeBytes: 1 << 30, AvailBytes: 512 << 20, Probed: true})
	diskChecks(t, aw, a, 1)
	r = a.agent().Status(context.Background())
	if hasLine(r.Problems, "gave up leadership") {
		t.Fatalf("after a test write worked: %q", r.Problems)
	}
	a.agent().am.mu.Lock()
	persisted := a.agent().am.disk.DiskGaveUp
	a.agent().am.mu.Unlock()
	if persisted != nil {
		t.Fatalf("record still in the state file: %+v", persisted)
	}
}

// D37: a hold that ends with nobody holding the lock leaves no record that
// this node gave up leadership (the handover warning says what happened).
func TestAutoDiskNoGaveUpWhenNobodyTookTheLock(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter)
	aw.ticks(t, a, int(diskHoldMax/time.Second)+5, time.Second)
	if a.agent().diskHoldHolds() {
		t.Fatal("still held after diskHoldMax")
	}
	if m := a.agent().diskGaveUpMessage(); m != "" {
		t.Fatalf("gave-up record without a taker: %q", m)
	}
}
