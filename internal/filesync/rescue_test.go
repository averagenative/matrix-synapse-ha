//go:build unix

package filesync

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRescueStampTime(t *testing.T) {
	for name, want := range map[string]string{
		"20261218T101757Z.4242": "2026-12-18T10:17:57Z",
		"20261218T101757Z.1":    "2026-12-18T10:17:57Z",
	} {
		got, ok := RescueStampTime(name)
		if !ok || got.Format(time.RFC3339) != want {
			t.Errorf("%s: %v %v, want %s", name, got, ok, want)
		}
	}
	for _, name := range []string{"", "20261218T101757Z", "20261218T101757Z.", "20261218T101757.12", "x20261218T101757Z.1",
		"20261218T101757Z.1/", "20261318T101757Z.1", "20261218T101757Z.12345678901", "old", ".synha-rescue"} {
		if _, ok := RescueStampTime(name); ok {
			t.Errorf("%q counted as a stamp", name)
		}
	}
}

func TestEnsureRescueDir(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, RescueDirName)
	must(t, EnsureRescueDir(dir))
	if fi, err := os.Lstat(dir); err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
		t.Fatalf("made %v %v; want an owner-only directory", fi, err)
	}
	must(t, os.Chmod(dir, 0o755))
	must(t, EnsureRescueDir(dir))
	if fi, _ := os.Lstat(dir); fi.Mode().Perm() != 0o700 {
		t.Fatalf("mode %v; want 0700", fi.Mode().Perm())
	}

	other := t.TempDir()
	link := filepath.Join(t.TempDir(), RescueDirName)
	must(t, os.Symlink(other, link))
	if err := EnsureRescueDir(link); err == nil {
		t.Fatal("a symbolic link was taken for the rescue dir")
	}
	if fi, _ := os.Stat(other); fi.Mode().Perm() == 0o700 {
		t.Fatal("the link's target was changed")
	}
	file := filepath.Join(t.TempDir(), RescueDirName)
	must(t, os.WriteFile(file, nil, 0o600))
	if err := EnsureRescueDir(file); err == nil {
		t.Fatal("a file was taken for the rescue dir")
	}
}

// rescueTree makes a rescue dir with an old stamp, a young one, entries
// that are not stamps, and links out of it.
type rescueTree struct {
	dir, old, young, outside string
}

func newRescueTree(t *testing.T, now time.Time, keep time.Duration) rescueTree {
	t.Helper()
	r := rescueTree{dir: filepath.Join(t.TempDir(), RescueDirName), outside: t.TempDir()}
	must(t, EnsureRescueDir(r.dir))
	r.old = now.Add(-keep-time.Hour).UTC().Format("20060102T150405Z") + ".10"
	r.young = now.Add(-keep+time.Hour).UTC().Format("20060102T150405Z") + ".11"
	for _, s := range []string{r.old, r.young} {
		d := filepath.Join(r.dir, s, "media_store", "local_content", "ab", "cd")
		must(t, os.MkdirAll(d, 0o755))
		must(t, os.WriteFile(filepath.Join(d, "ef"), make([]byte, 100), 0o640))
	}
	// Not stamps: a directory, and a file with a stamp's name.
	must(t, os.MkdirAll(filepath.Join(r.dir, "notes"), 0o700))
	must(t, os.WriteFile(filepath.Join(r.dir, "notes", "big"), make([]byte, 5000), 0o600))
	must(t, os.WriteFile(filepath.Join(r.dir, now.Add(-keep*2).UTC().Format("20060102T150405Z")+".12"), nil, 0o600))
	// Links out of it, from inside an old stamp, and a stamp that is a link.
	must(t, os.WriteFile(filepath.Join(r.outside, "precious"), make([]byte, 7000), 0o600))
	must(t, os.Symlink(r.outside, filepath.Join(r.dir, r.old, "link")))
	must(t, os.Symlink(r.outside, filepath.Join(r.dir, now.Add(-keep*2).UTC().Format("20060102T150405Z")+".13")))
	return r
}

func TestRescueScanCountsStampsOnlyAndFollowsNoLink(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	keep := 14 * 24 * time.Hour
	r := newRescueTree(t, now, keep)
	u, err := RescueScan(r.dir)
	must(t, err)
	oldT, _ := RescueStampTime(r.old)
	if u.Stamps != 2 || u.Files != 2 || u.Bytes != 200 || !u.Oldest.Equal(oldT) {
		t.Fatalf("usage %+v; want 2 stamps, 2 files, 200 bytes, the oldest %v", u, oldT)
	}
	if u, err := RescueScan(filepath.Join(t.TempDir(), "missing")); err != nil || u != (RescueUsage{}) {
		t.Fatalf("a missing dir: %+v %v", u, err)
	}
}

func TestRescuePruneRemovesOldStampsOnly(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	keep := 14 * 24 * time.Hour
	r := newRescueTree(t, now, keep)
	removed, err := RescuePrune(r.dir, now, keep)
	must(t, err)
	if strings.Join(removed, ",") != r.old {
		t.Fatalf("removed %v; want only %s", removed, r.old)
	}
	if _, err := os.Lstat(filepath.Join(r.dir, r.old)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the old stamp is still there: %v", err)
	}
	entries, err := os.ReadDir(r.dir)
	must(t, err)
	if len(entries) != 4 { // young, notes, the stamp-named file, the stamp-named link
		t.Fatalf("left %d entries, want 4: %v", len(entries), entries)
	}
	if fi, err := os.Stat(filepath.Join(r.outside, "precious")); err != nil || fi.Size() != 7000 {
		t.Fatalf("the file behind a link: %v %v", fi, err)
	}

	// A rescue dir that is a link is not pruned at all.
	link := filepath.Join(t.TempDir(), RescueDirName)
	must(t, os.Symlink(r.dir, link))
	if _, err := RescuePrune(link, now.Add(365*24*time.Hour), keep); err == nil {
		t.Fatal("a rescue dir that is a link was pruned")
	}
	if _, err := os.Lstat(filepath.Join(r.dir, r.young)); err != nil {
		t.Fatal("pruning through a link removed a stamp")
	}
	if removed, err := RescuePrune(filepath.Join(t.TempDir(), "missing"), now, keep); err != nil || removed != nil {
		t.Fatalf("a missing dir: %v %v", removed, err)
	}
}

func TestUpdateReceiveRescue(t *testing.T) {
	dir := t.TempDir()
	if err := UpdateReceiveRescue(dir, 5, time.Second); !errors.Is(err, ErrReceiveClosed) {
		t.Fatalf("no marker: %v, want ErrReceiveClosed", err)
	}
	if ReceiveOpen(dir) {
		t.Fatal("the update wrote a marker that was not there")
	}
	since := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	must(t, OpenReceive(dir, Receive{Node: "a", Epoch: 3, Since: since, RescueUntil: 1797612310}, time.Second))
	before, err := ReadReceive(dir)
	must(t, err)
	if before.RescueUntil != 1797612310 || !before.Accept {
		t.Fatalf("written %+v", before)
	}
	must(t, UpdateReceiveRescue(dir, 0, time.Second))
	after, err := ReadReceive(dir)
	must(t, err)
	want := before
	want.RescueUntil = 0
	if after != want {
		t.Fatalf("after the update %+v, want %+v (the nonce kept)", after, want)
	}
	raw, err := os.ReadFile(filepath.Join(dir, ReceiveMarker))
	must(t, err)
	if strings.Contains(string(raw), "rescue_until") {
		t.Fatalf("a zero window is written: %s", raw)
	}
	must(t, CloseReceive(dir, time.Second))
	if err := UpdateReceiveRescue(dir, 7, time.Second); !errors.Is(err, ErrReceiveClosed) || ReceiveOpen(dir) {
		t.Fatalf("after close: %v, open %v", err, ReceiveOpen(dir))
	}
}

func TestEnsureRescueDirTakesTheParentsOwner(t *testing.T) {
	var gotUID, gotGID, calls int
	realOwner := ownerOf
	t.Cleanup(func() {
		ownerOf = realOwner
		chownRescue = func(f *os.File, uid, gid int) error { return f.Chown(uid, gid) }
	})
	// The rescue dir looks root-owned and its parent owned by 1000:1001.
	ownerOf = func(fi os.FileInfo) (int, int, bool) {
		if fi.Name() == "." { // the rescue dir, as opened by its handle
			return 0, 0, true
		}
		return 1000, 1001, true
	}
	chownRescue = func(_ *os.File, uid, gid int) error {
		gotUID, gotGID, calls = uid, gid, calls+1
		return errors.New("not permitted")
	}
	dir := filepath.Join(t.TempDir(), RescueDirName)
	if err := EnsureRescueDir(dir); err != nil { // a refused chown is not an error
		t.Fatal(err)
	}
	if calls != 1 || gotUID != 1000 || gotGID != 1001 {
		t.Errorf("chown calls %d to %d:%d; want one to 1000:1001", calls, gotUID, gotGID)
	}
	if fi, _ := os.Lstat(dir); fi.Mode().Perm() != 0o700 {
		t.Errorf("mode %v; want 0700", fi.Mode().Perm())
	}
	// Already the parent's owner: no chown.
	ownerOf = realOwner
	calls = 0
	must(t, EnsureRescueDir(dir))
	if calls != 0 {
		t.Errorf("chown called %d times for a dir that has the parent's owner", calls)
	}
}
