//go:build unix

package auto

import (
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func permOf(t *testing.T, path string) fs.FileMode {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

// TestMkdirAuto: auto.dir and the parents MkdirAuto creates get 0711 under
// any umask; a directory that exists keeps its mode.
func TestMkdirAuto(t *testing.T) {
	old := syscall.Umask(0o077)
	t.Cleanup(func() { syscall.Umask(old) })
	base := t.TempDir()
	if err := os.Chmod(base, 0o750); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "a", "b", "auto")
	if err := MkdirAuto(dir); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{filepath.Join(base, "a"), filepath.Join(base, "a", "b"), dir} {
		if got := permOf(t, p); got != AutoDirMode {
			t.Errorf("%s: mode %04o, want %04o", p, got, AutoDirMode)
		}
	}
	if got := permOf(t, base); got != 0o750 {
		t.Errorf("the existing parent: mode %04o, want 0750 kept", got)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := MkdirAuto(dir); err != nil || permOf(t, dir) != 0o700 {
		t.Errorf("an existing auto.dir: mode %04o, %v; want 0700 kept", permOf(t, dir), err)
	}
}

// TestRaiseAutoDirMode: exactly 0700, what an older synha created, becomes
// 0711; any other mode, a missing directory and a file stay as they are.
func TestRaiseAutoDirMode(t *testing.T) {
	base := t.TempDir()
	for _, tc := range []struct {
		from   fs.FileMode
		raised bool
		want   fs.FileMode
	}{
		{0o700, true, 0o711},
		{0o711, false, 0o711},
		{0o750, false, 0o750},
		{0o755, false, 0o755},
		{0o500, false, 0o500},
	} {
		dir := filepath.Join(base, tc.from.String())
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, tc.from); err != nil {
			t.Fatal(err)
		}
		raised, err := RaiseAutoDirMode(dir)
		if err != nil || raised != tc.raised || permOf(t, dir) != tc.want {
			t.Errorf("from %04o: raised %v, mode %04o, %v; want %v, %04o", tc.from, raised, permOf(t, dir), err, tc.raised, tc.want)
		}
	}
	if raised, err := RaiseAutoDirMode(filepath.Join(base, "missing")); raised || err != nil {
		t.Errorf("a missing directory: %v, %v", raised, err)
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, nil, 0o700); err != nil {
		t.Fatal(err)
	}
	if raised, err := RaiseAutoDirMode(file); raised || err != nil || permOf(t, file) != 0o700 {
		t.Errorf("a file: %v, %v, mode %04o", raised, err, permOf(t, file))
	}
}

// TestEnrolmentLockCreatesAutoDir: the enrolment lock, the first thing an
// issuing agent may write, creates a missing auto.dir with 0711 and its lock
// file with 0600.
func TestEnrolmentLockCreatesAutoDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "auto")
	if err := withEnrolmentLock(dir, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := permOf(t, dir); got != AutoDirMode {
		t.Errorf("auto.dir: mode %04o, want %04o", got, AutoDirMode)
	}
	if got := permOf(t, Path(dir, fileEnrolmentLock)); got != 0o600 {
		t.Errorf("%s: mode %04o, want 0600", fileEnrolmentLock, got)
	}
}
