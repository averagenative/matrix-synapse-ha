//go:build unix

package filesync

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// A backup job running as the directory's owner must be able to read the
// sentinel, whatever umask the agent runs with.
func TestSentinelIsReadableByOthers(t *testing.T) {
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)
	root := t.TempDir()
	if err := EnsureSentinel(root); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(filepath.Join(root, SentinelName))
	if err != nil {
		t.Fatal(err)
	}
	if got := fi.Mode().Perm(); got != 0o644 {
		t.Fatalf("sentinel mode is %o, want 644", got)
	}
}
