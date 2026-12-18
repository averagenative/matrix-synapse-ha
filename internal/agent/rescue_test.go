//go:build unix

package agent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// D42: a node that served keeps, for a while once it takes pushes again,
// what the other node's pushes delete or replace on it. The sidecar's
// forced command does the keeping (tested in filesync); these tests look at
// what the agent writes into the receive marker, and at the rescue dir.

func withRescue(o nodeOpts, configure func(*config.Config)) nodeOpts {
	o.rescue = true
	o.configure = configure
	return o
}

// markerRescue returns the rescue window's end in n's receive marker, and
// whether the marker is in place.
func markerRescue(n *node) (int64, bool) {
	r, err := filesync.ReadReceive(n.recvDir)
	if err != nil {
		return 0, false
	}
	return r.RescueUntil, true
}

func rescueRecordOf(t *testing.T, n *node) rescueRecord {
	t.Helper()
	var rec rescueRecord
	data, err := os.ReadFile(filepath.Join(n.cfg.StateDir, rescueFileName))
	if err != nil {
		t.Fatalf("%s: the rescue record: %v", n.id, err)
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("%s: the rescue record: %v", n.id, err)
	}
	return rec
}

func stampName(at time.Time, pid int) string {
	return at.UTC().Format("20060102T150405Z") + "." + strconv.Itoa(pid)
}

// keptFile stands in for a push that kept a file of size bytes under stamp.
func keptFile(t *testing.T, n *node, stamp string, size int) string {
	t.Helper()
	if err := filesync.EnsureRescueDir(n.rescueDir); err != nil {
		t.Fatal(err)
	}
	d := filepath.Join(n.rescueDir, stamp, "media_store", "local_content", "ab", "cd")
	if err := os.MkdirAll(d, 0o755); err != nil {
		t.Fatal(err)
	}
	f := filepath.Join(d, "efghij")
	if err := os.WriteFile(f, make([]byte, size), 0o640); err != nil {
		t.Fatal(err)
	}
	return f
}

func exists(p string) bool {
	_, err := os.Lstat(p)
	return err == nil
}

// A planned switchover: the old leader keeps what pushes delete once it is
// a standby; a fresh join and a standby's restart do not; the window
// outlives the agent's restart, and ends when its time is up.
func TestRescueWindowOpensOnlyAfterTheNodeServed(t *testing.T) {
	c := newClusterWith(t, withRescue(existingServer, nil), withRescue(emptyServer, nil))
	c.settle(t)
	if u, ok := markerRescue(c.b); !ok || u != 0 {
		t.Fatalf("b after a fresh join: marker %v, rescue_until %d; want taking pushes, without a window", ok, u)
	}
	c.b.restart()
	c.settle(t)
	if u, ok := markerRescue(c.b); !ok || u != 0 {
		t.Fatalf("b after its agent restarted: marker %v, rescue_until %d; want no window", ok, u)
	}
	if takesPushes(c.a) || !rescueRecordOf(t, c.a).Served {
		t.Fatalf("a, leader: takes pushes %v, served %+v", takesPushes(c.a), rescueRecordOf(t, c.a))
	}

	if _, err := c.a.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	expectRole(t, c.a, leadership.RoleStandby, 2)
	rec := rescueRecordOf(t, c.a)
	u, ok := markerRescue(c.a)
	if !ok || rec.Served || rec.Opened.IsZero() || u != rec.Opened.Add(24*time.Hour).Unix() {
		t.Fatalf("a after the switchover: marker %v, rescue_until %d, record %+v; want a 24h window from when it "+
			"took pushes", ok, u, rec)
	}
	if exists(c.a.rescueDir) {
		t.Fatal("the tick touched the synced volume: the scan makes the rescue dir")
	}
	c.a.agent().rescueScan()
	if fi, err := os.Lstat(c.a.rescueDir); err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		t.Fatalf("the rescue dir: %v, %v; want a directory only its owner reads", fi, err)
	}
	if takesPushes(c.b) || !rescueRecordOf(t, c.b).Served {
		t.Fatalf("b, leader now: takes pushes %v, record %+v", takesPushes(c.b), rescueRecordOf(t, c.b))
	}
	if !strings.Contains(c.a.logs.String(), "rescue window open") {
		t.Fatal("the window's opening was not logged")
	}

	c.a.restart()
	c.settle(t)
	if u2, ok := markerRescue(c.a); !ok || u2 != u {
		t.Fatalf("a after its agent restarted: marker %v, rescue_until %d; want the same window, %d", ok, u2, u)
	}

	c.w.clock.advance(24*time.Hour + time.Minute)
	c.a.restart()
	c.settle(t)
	if u3, ok := markerRescue(c.a); !ok || u3 != 0 {
		t.Fatalf("a once the window passed: marker %v, rescue_until %d; want no window", ok, u3)
	}
}

// An unplanned failover: the old leader comes back demoting, is made a
// standby again by rejoin, and keeps what the first pushes delete.
func TestRescueWindowAfterDemoting(t *testing.T) {
	c := newClusterWith(t, withRescue(existingServer, nil), withRescue(emptyServer, nil))
	c.settle(t)
	c.a.kill()
	if _, err := c.b.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true}); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	c.a.revive()
	c.settle(t)
	if c.a.state().Role != leadership.RoleDemoting || takesPushes(c.a) {
		t.Fatalf("a after it came back: %s, takes pushes %v; want demoting, not taking pushes", c.a.state().Role,
			takesPushes(c.a))
	}
	if _, err := c.a.agent().Rejoin(ctx, RejoinRequest{Confirm: true}); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	expectRole(t, c.a, leadership.RoleStandby, c.b.state().Epoch)
	if u, ok := markerRescue(c.a); !ok || u <= c.w.clock.now().Unix() {
		t.Fatalf("a after the rejoin: marker %v, rescue_until %d; want a window", ok, u)
	}
}

// Once the rescue dir holds sync.rescue_max, the window ends: the marker
// loses it, and a push that runs goes on. The end outlives a restart.
func TestRescueCapEndsTheWindow(t *testing.T) {
	small := func(cfg *config.Config) { cfg.Sync.RescueMax = 1024 }
	c := newClusterWith(t, withRescue(existingServer, small), withRescue(emptyServer, small))
	c.settle(t)
	if _, err := c.a.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	if u, _ := markerRescue(c.a); u == 0 {
		t.Fatal("no window after the switchover")
	}
	p := startPush(t, c.w, c.a, false)
	if p == nil {
		t.Fatal("a push into a was refused")
	}
	c.a.agent().rescueScan()
	if u, _ := markerRescue(c.a); u == 0 || hasWarning(c.a, wRescueCap) {
		t.Fatal("the window ended below the cap")
	}

	keptFile(t, c.a, stampName(c.w.clock.now(), 4242), 2048)
	c.a.agent().rescueScan()
	if u, ok := markerRescue(c.a); !ok || u != 0 {
		t.Fatalf("at the cap: marker %v, rescue_until %d; want the window gone from it", ok, u)
	}
	if !hasWarning(c.a, wRescueCap) || !hasWarning(c.a, wRescued) {
		t.Fatalf("warnings: cap %q, rescued %q", warningText(c.a, wRescueCap), warningText(c.a, wRescued))
	}
	if rec := rescueRecordOf(t, c.a); rec.Ended.IsZero() {
		t.Fatalf("the record does not say the window ended: %+v", rec)
	}
	select {
	case <-p.done:
		t.Fatal("ending the window stopped the push that ran")
	case <-time.After(200 * time.Millisecond):
	}

	c.a.restart()
	c.settle(t)
	if u, ok := markerRescue(c.a); !ok || u != 0 {
		t.Fatalf("after a restart: marker %v, rescue_until %d; want the window still ended", ok, u)
	}
}

// Only age removes what was kept, and only stamps: on a node that serves
// too, and never through a symbolic link.
func TestRescuePruneByAgeOnly(t *testing.T) {
	c := newClusterWith(t, withRescue(existingServer, nil), withRescue(emptyServer, nil))
	c.settle(t)
	n := c.a // the leader
	now := c.w.clock.now()
	keep := n.cfg.Sync.RescueKeep
	oldStamp, youngStamp := stampName(now.Add(-keep-time.Hour), 1), stampName(now.Add(-keep+time.Hour), 2)
	keptFile(t, n, oldStamp, 10)
	young := keptFile(t, n, youngStamp, 10)
	foreign := filepath.Join(n.rescueDir, "not-a-stamp")
	if err := os.MkdirAll(foreign, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	precious := filepath.Join(outside, "precious")
	if err := os.WriteFile(precious, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(n.rescueDir, oldStamp, "link")); err != nil {
		t.Fatal(err)
	}

	n.agent().rescueScan()
	if exists(filepath.Join(n.rescueDir, oldStamp)) {
		t.Fatal("the stamp older than sync.rescue_keep stayed")
	}
	if !exists(young) || !exists(foreign) || !exists(precious) {
		t.Fatalf("removed what it must not: young %v, not a stamp %v, behind a link %v", exists(young),
			exists(foreign), exists(precious))
	}
	if w := warningText(n, wRescued); !strings.Contains(w, "1 files") || !strings.Contains(w, n.rescueDir) {
		t.Fatalf("the warning: %q", w)
	}
	c.settle(t)
	n.agent().rescueScan()
	if !exists(young) {
		t.Fatal("the node that serves removed a kept file before it aged out")
	}
}

// A record that cannot be saved is logged and shown, and the window still
// goes into the marker; once it can be saved, the warning goes.
func TestRescueRecordSaveFailureIsNotSilent(t *testing.T) {
	c := newClusterWith(t, withRescue(existingServer, nil), withRescue(emptyServer, nil))
	c.settle(t)
	path := filepath.Join(c.a.cfg.StateDir, rescueFileName)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil { // a rename cannot replace it
		t.Fatal(err)
	}
	if _, err := c.a.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	if u, ok := markerRescue(c.a); !ok || u == 0 {
		t.Fatalf("marker %v, rescue_until %d; want the window in it", ok, u)
	}
	if !hasWarning(c.a, wRescueSave) || !strings.Contains(c.a.logs.String(), "cannot save the rescue window's record") {
		t.Fatalf("the failure was not shown: warning %q", warningText(c.a, wRescueSave))
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	c.a.agent().rescueScan()
	if hasWarning(c.a, wRescueSave) || rescueRecordOf(t, c.a).Until.IsZero() {
		t.Fatal("the record was not saved once it could be")
	}
}

// A record that cannot be read counts as one of a node that served: keeping
// too much is the safe side.
func TestRescueUnreadableRecordCountsAsServed(t *testing.T) {
	c := newClusterWith(t, withRescue(existingServer, nil), withRescue(emptyServer, nil))
	c.settle(t)
	if err := os.WriteFile(filepath.Join(c.b.cfg.StateDir, rescueFileName), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.b.restart()
	c.settle(t)
	if u, ok := markerRescue(c.b); !ok || u == 0 {
		t.Fatalf("marker %v, rescue_until %d; want a window", ok, u)
	}
	if !strings.Contains(c.b.logs.String(), "record is unreadable") {
		t.Fatal("the unreadable record was not logged")
	}
}

// Automatic mode: the node that served keeps what pushes delete once it
// stands by; the node that never served does not.
func TestRescueAutoFollowsServing(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true, rescue: true})
	b := aw.addData("b", autoOpts{rescue: true})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if u, ok := markerRescue(b); !ok || u != 0 {
		t.Fatalf("b, a standby that never served: marker %v, rescue_until %d", ok, u)
	}
	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	servingWithin(t, aw, b, 10)
	aw.ticks(t, a, 2, time.Second)
	if u, ok := markerRescue(a); !ok || u <= aw.clock.now().Unix() {
		t.Fatalf("a once it stands by: marker %v, rescue_until %d; want a window", ok, u)
	}
}

// A state dir that does not answer holds nothing up for longer than
// rescueSaveWait (D41): the switchover completes, the marker carries the
// window, and the record lands once the write returns.
func TestRescueRecordSaveDoesNotHoldUpTheTick(t *testing.T) {
	c := newClusterWith(t, withRescue(existingServer, nil), withRescue(emptyServer, nil))
	c.settle(t)
	oldWait, oldWrite := rescueSaveWait, rescueWriteFile
	release := make(chan struct{})
	rescueSaveWait = 50 * time.Millisecond
	rescueWriteFile = func(path string, data []byte, mode os.FileMode) error {
		<-release
		return oldWrite(path, data, mode)
	}
	released := false
	t.Cleanup(func() {
		if !released {
			close(release)
		}
		rescueSaveWait, rescueWriteFile = oldWait, oldWrite
	})
	if _, err := c.a.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	u, ok := markerRescue(c.a)
	if !ok || u == 0 {
		t.Fatalf("marker %v, rescue_until %d; want the window while the record's write hangs", ok, u)
	}
	if !strings.Contains(c.a.logs.String(), "slow to save") {
		t.Fatal("the slow save was not logged")
	}
	if rescueRecordOf(t, c.a).Until.Unix() == u {
		t.Fatal("the record landed while its write hung")
	}
	close(release)
	released = true
	for end := time.Now().Add(5 * time.Second); rescueRecordOf(t, c.a).Until.Unix() != u; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("the record never landed: %+v", rescueRecordOf(t, c.a))
		}
	}
}
