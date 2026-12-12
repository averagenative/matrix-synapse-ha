package agent

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

const enospc = "dd: error writing '/var/lib/postgresql/data/pg_stat_tmp/synha_disk_probe': No space left on device"

func fullDisk() *postgres.Disk {
	return &postgres.Disk{SizeBytes: 1 << 30, AvailBytes: 0, Probed: true, WriteErr: enospc}
}

func setDisk(n *node, d *postgres.Disk) {
	n.pg.set(func(p *fakePG) { p.disk = d })
}

// diskChecks takes k looks at n's data volume, one tick apart.
func diskChecks(t *testing.T, aw *autoWorld, n *node, k int) {
	t.Helper()
	for i := 0; i < k; i++ {
		n.agent().diskCheck(context.Background())
		_ = autoTick(t, n)
		aw.clock.advance(time.Second)
	}
}

func TestDiskVerdict(t *testing.T) {
	const gib = 1 << 30
	for _, c := range []struct {
		name string
		d    postgres.Disk
		want diskLevel
		text string
	}{
		{"no size", postgres.Disk{}, diskUnknown, ""},
		{"plenty", postgres.Disk{SizeBytes: 100 * gib, AvailBytes: 50 * gib, Probed: true}, diskOK, ""},
		{"low", postgres.Disk{SizeBytes: 100 * gib, AvailBytes: 9 * gib, Probed: true}, diskLow, "low on space: 9.0 GiB of 100.0 GiB free"},
		{"almost full by percent", postgres.Disk{SizeBytes: 100 * gib, AvailBytes: gib - 1, Probed: true}, diskAlmostFull, "almost full"},
		{"almost full by the floor", postgres.Disk{SizeBytes: gib, AvailBytes: 60 << 20, Probed: true}, diskAlmostFull, "almost full: 60.0 MiB of 1.0 GiB free"},
		{"write fails", postgres.Disk{SizeBytes: gib, AvailBytes: gib / 2, Probed: true, WriteErr: "Read-only file system"}, diskWriteFails, "writes to the Postgres data volume fail"},
		{"full", *fullDisk(), diskFull, "the Postgres data volume is full: a test write of one block failed"},
		// df may still show room the database's user cannot have.
		{"full with room shown", postgres.Disk{SizeBytes: gib, AvailBytes: gib / 2, Probed: true, WriteErr: enospc}, diskFull, "is full"},
	} {
		lvl, msg := diskVerdict(c.d)
		if lvl != c.want || !strings.Contains(msg, c.text) {
			t.Errorf("%s: %v %q, want %v containing %q", c.name, lvl, msg, c.want, c.text)
		}
	}
}

func TestPeerDiskBlocker(t *testing.T) {
	ok := &api.DataVolume{SizeBytes: 10 << 30, AvailBytes: 5 << 30, AgeSeconds: 3}
	for _, c := range []struct {
		name string
		ns   api.NodeState
		err  error
		want string
	}{
		{"unreachable", api.NodeState{}, errors.New("connection refused"), "did not answer: connection refused"},
		{"older version", api.NodeState{NodeID: "b"}, nil, "does not report its data volume"},
		{"stale", api.NodeState{DataVolume: &api.DataVolume{SizeBytes: 10 << 30, AvailBytes: 5 << 30, AgeSeconds: 300}}, nil, "300s old"},
		{"full", api.NodeState{DataVolume: &api.DataVolume{SizeBytes: 10 << 30, NoSpace: true, WriteError: "No space left on device", AgeSeconds: 1}}, nil, "on that node, the Postgres data volume is full"},
		{"almost full", api.NodeState{DataVolume: &api.DataVolume{SizeBytes: 10 << 30, AvailBytes: 10 << 20, AgeSeconds: 1}}, nil, "on that node, the Postgres data volume is almost full"},
		{"no size", api.NodeState{DataVolume: &api.DataVolume{AgeSeconds: 1}}, nil, "no size"},
		{"fine", api.NodeState{DataVolume: ok}, nil, ""},
		// Low on space is no reason to stay on a full volume.
		{"low", api.NodeState{DataVolume: &api.DataVolume{SizeBytes: 10 << 30, AvailBytes: 512 << 20, AgeSeconds: 1}}, nil, ""},
	} {
		got := peerDiskBlocker(c.ns, c.err)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
}

// diskPair is a serving leader a, its peer answering for b, and b a streaming
// replica.
func diskPair(t *testing.T, peer api.NodeState) (*autoWorld, *node, *node) {
	t.Helper()
	aw := newAutoWorld(t)
	aw.setPeer("a", &scriptPeer{state: peer})
	a := aw.addData("a", autoOpts{leader: true, peer: &PeerInfo{NodeID: "b", APIAddress: "b:7480"}, token: "tok"})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	return aw, a, b
}

func peerVolume(d *api.DataVolume) api.NodeState {
	return api.NodeState{NodeID: "b", Role: "replica", DataVolume: d}
}

var roomyVolume = &api.DataVolume{SizeBytes: 10 << 30, AvailBytes: 5 << 30, AgeSeconds: 2}

// D37: a leader whose data volume stays full hands over with the planned
// switchover: Synapse stops and the record is released before Patroni is
// asked, and it is not asked again within the backoff.
func TestAutoDiskFullLeaderHandsOver(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	var atSwitchover leaderRecord
	aw.pat("a").set(func(p *fakePatroni) {
		p.onSwitchover = func(string, string) { atSwitchover = aw.etcd.record() }
	})
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter-1)
	if n := aw.pat("a").switchoverCount(); n != 0 {
		t.Fatalf("handed over after %d failed writes: switchovers = %d", diskStepDownAfter-1, n)
	}
	r := a.agent().Status(context.Background())
	if r.Healthy || !hasLine(r.Problems, "the Postgres data volume is full") {
		t.Fatalf("status of a leader on a full volume: healthy %v, problems %q", r.Healthy, r.Problems)
	}
	if !hasWarning(a, wDiskFull) || r.Node.Postgres.Disk == nil || !r.Node.Postgres.Disk.NoSpace {
		t.Fatalf("no disk warning or report: %v, %+v", a.agent().warn.list(), r.Node.Postgres.Disk)
	}
	diskChecks(t, aw, a, 1)
	if n := aw.pat("a").switchoverCount(); n != 1 {
		t.Fatalf("switchovers after %d failed writes = %d, want 1\n%s", diskStepDownAfter, n, strings.Join(aw.eventsCopy(), "\n"))
	}
	if atSwitchover.Node != "a" || !atSwitchover.Released {
		t.Fatalf("record when Patroni was asked to switch over: %+v, want a's, released", atSwitchover)
	}
	if a.synapseRunning() {
		t.Fatal("Synapse still runs on the node that handed over")
	}
	if w := warningText(a, wAutoDiskHandover); !strings.Contains(w, "a handover to b was requested") {
		t.Fatalf("handover warning = %q", w)
	}
	if !strings.Contains(a.logs.String(), "handing leadership to the other data node: the Postgres data volume is full") {
		t.Fatal("the handover is not logged")
	}
	// Patroni did not move the lock (the fake does nothing): after the
	// hold, a serves again, and is not handed over again before the backoff.
	aw.clock.advance(autoHandoverWait)
	diskChecks(t, aw, a, 10)
	if n := aw.pat("a").switchoverCount(); n != 1 {
		t.Fatalf("switchovers within the backoff = %d, want 1", n)
	}
	if w := warningText(a, wAutoDiskHandover); !strings.Contains(w, "is not requested again before") {
		t.Fatalf("handover warning within the backoff = %q", w)
	}
	// Space freed: the warnings go, and status is healthy again.
	setDisk(a, nil)
	diskChecks(t, aw, a, 2)
	if hasWarning(a, wAutoDiskHandover) || hasWarning(a, wDiskFull) {
		t.Fatalf("warnings after space was freed: %v", a.agent().warn.list())
	}
	if p := a.agent().diskProblem(); p != "" {
		t.Fatalf("problem after space was freed: %q", p)
	}
}

// D37: no handover when the other node's volume is full too, or it cannot
// say: the leader keeps serving and says why.
func TestAutoDiskFullNoHandoverWhenThePeerCannotTakeIt(t *testing.T) {
	for _, c := range []struct {
		name string
		peer api.NodeState
		want string
	}{
		{"peer full", peerVolume(&api.DataVolume{SizeBytes: 1 << 30, NoSpace: true, WriteError: "No space left on device", AgeSeconds: 1}), "on that node, the Postgres data volume is full"},
		{"older peer", api.NodeState{NodeID: "b"}, "does not report its data volume"},
	} {
		t.Run(c.name, func(t *testing.T) {
			aw, a, _ := diskPair(t, c.peer)
			setDisk(a, fullDisk())
			diskChecks(t, aw, a, diskStepDownAfter+2)
			if n := aw.pat("a").switchoverCount(); n != 0 {
				t.Fatalf("switchovers = %d, want 0", n)
			}
			if !a.synapseRunning() {
				t.Fatal("Synapse was stopped although nothing could take over")
			}
			if w := warningText(a, wAutoDiskHandover); !strings.Contains(w, "not handed to b") || !strings.Contains(w, c.want) {
				t.Fatalf("handover warning = %q, want %q", w, c.want)
			}
		})
	}
}

// D37: only failed writes in a row count; a write that works resets the
// run, and a write that fails for another reason is a problem but no reason
// to hand over.
func TestAutoDiskHandoverNeedsFailedWritesInARow(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	for i := 0; i < 3; i++ {
		setDisk(a, fullDisk())
		diskChecks(t, aw, a, diskStepDownAfter-1)
		setDisk(a, nil)
		diskChecks(t, aw, a, 1)
	}
	setDisk(a, &postgres.Disk{SizeBytes: 1 << 30, AvailBytes: 1 << 29, Probed: true, WriteErr: "Read-only file system"})
	diskChecks(t, aw, a, diskStepDownAfter+2)
	if n := aw.pat("a").switchoverCount(); n != 0 {
		t.Fatalf("switchovers = %d, want 0", n)
	}
	r := a.agent().Status(context.Background())
	if r.Healthy || !hasLine(r.Problems, "writes to the Postgres data volume fail") {
		t.Fatalf("status: healthy %v, problems %q", r.Healthy, r.Problems)
	}
	// A look that fails (an exec timing out) neither counts nor resets.
	setDisk(a, fullDisk())
	diskChecks(t, aw, a, diskStepDownAfter-1)
	a.pg.set(func(p *fakePG) { p.diskErr = errors.New("exec timed out") })
	diskChecks(t, aw, a, 2)
	a.pg.set(func(p *fakePG) { p.diskErr = nil })
	diskChecks(t, aw, a, 1)
	if n := aw.pat("a").switchoverCount(); n != 1 {
		t.Fatalf("switchovers after %d failed writes with failed looks between = %d, want 1", diskStepDownAfter, n)
	}
}

// D37 in automatic mode: the probe does not start its shell in the Postgres
// container until Patroni answers there as this node (the start guard may
// still be clearing a stale postmaster.pid), nor while it answers as another
// member or not at all.
func TestAutoDiskWaitsForPatroni(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	setDisk(a, fullDisk())
	looked := func() bool {
		w := &a.agent().disk
		w.mu.Lock()
		defer w.mu.Unlock()
		return !w.at.IsZero()
	}
	a.agent().diskCheck(context.Background())
	if looked() {
		t.Fatal("looked before Patroni answered at all")
	}
	aw.pat("a").set(func(p *fakePatroni) { p.name = "someone-else" })
	_ = autoTick(t, a)
	a.agent().diskCheck(context.Background())
	if looked() {
		t.Fatal("looked while Patroni answers as another member")
	}
	aw.pat("a").set(func(p *fakePatroni) { p.name = "" })
	_ = autoTick(t, a)
	a.agent().diskCheck(context.Background())
	if !looked() {
		t.Fatal("did not look once Patroni answered as this node")
	}
	// The look does not wait for Postgres: a crash loop on a full volume,
	// with Patroni answering, is still reported.
	if !hasWarning(a, wDiskFull) {
		t.Fatalf("warnings %v", a.agent().warn.list())
	}
	// An old answer is not enough.
	w := &a.agent().disk
	w.mu.Lock()
	w.at = time.Time{}
	w.mu.Unlock()
	aw.clock.advance(diskPatroniFresh + time.Second)
	a.agent().diskCheck(context.Background())
	if looked() {
		t.Fatal("looked on an answer from Patroni older than diskPatroniFresh")
	}
	aw.pat("a").set(func(p *fakePatroni) { p.err = errors.New("connection refused") })
	_ = autoTick(t, a)
	a.agent().diskCheck(context.Background())
	if looked() {
		t.Fatal("looked while Patroni does not answer")
	}
}

// D37: a reading too old to trust is neither a problem nor a reason to hand
// over.
func TestAutoDiskStaleReadingIsIgnored(t *testing.T) {
	aw, a, _ := diskPair(t, peerVolume(roomyVolume))
	setDisk(a, fullDisk())
	for i := 0; i < diskStepDownAfter; i++ {
		a.agent().diskCheck(context.Background())
	}
	aw.clock.advance(diskFresh + time.Second)
	mustAutoTick(t, a)
	if n := aw.pat("a").switchoverCount(); n != 0 {
		t.Fatalf("switchovers on a stale reading = %d", n)
	}
	if p := a.agent().diskProblem(); p != "" {
		t.Fatalf("stale reading is a problem: %q", p)
	}
}

// D37 in manual mode: status names a full volume and exits non-zero; the
// peer API reports the volume.
func TestDiskFullManualStatus(t *testing.T) {
	w := newWorld(t)
	p := &scriptPeer{state: standbyState(1)}
	a := w.addNode("a", scripted(existingServer, leadership.RoleLeader, 1, p))
	a.mustTick(t)
	a.mustTick(t)
	if r := a.agent().Status(context.Background()); !r.Healthy {
		t.Fatalf("not healthy before the volume filled: %v", r.Problems)
	}
	setDisk(a, fullDisk())
	a.agent().diskCheck(context.Background())
	r := a.agent().Status(context.Background())
	if r.Healthy || !hasLine(r.Problems, "the Postgres data volume is full") || !hasWarning(a, wDiskFull) {
		t.Fatalf("manual status on a full volume: healthy %v, problems %q", r.Healthy, r.Problems)
	}
	ns := a.agent().nodeState()
	if ns.DataVolume == nil || !ns.DataVolume.NoSpace || ns.Healthy {
		t.Fatalf("peer API: %+v, healthy %v", ns.DataVolume, ns.Healthy)
	}
	setDisk(a, &postgres.Disk{SizeBytes: 100 << 30, AvailBytes: 5 << 30, Probed: true})
	a.agent().diskCheck(context.Background())
	if r := a.agent().Status(context.Background()); !r.Healthy || hasWarning(a, wDiskFull) || !hasWarning(a, wDiskLow) {
		t.Fatalf("after space was freed to 5%%: healthy %v, problems %q, warnings %v", r.Healthy, r.Problems, a.agent().warn.list())
	}
}

func hasLine(lines []string, s string) bool {
	for _, l := range lines {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}
