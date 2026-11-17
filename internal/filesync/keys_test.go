package filesync

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestEnsureSentinel(t *testing.T) {
	root := t.TempDir()
	must(t, EnsureSentinel(root))
	must(t, EnsureSentinel(root)) // idempotent
	if _, err := os.Stat(filepath.Join(root, SentinelName)); err != nil {
		t.Fatal(err)
	}
	if err := EnsureSentinel(filepath.Join(root, "missing")); err == nil {
		t.Fatal("want error for a missing root")
	}
}

func TestGenerateKeyPair(t *testing.T) {
	path := filepath.Join(t.TempDir(), "id")
	line, err := GenerateKeyPair(path)
	must(t, err)
	if !strings.HasPrefix(line, "ssh-ed25519 ") || strings.Contains(line, "\n") || strings.Contains(line, "command=") {
		t.Fatalf("line = %q", line)
	}
	fi, err := os.Stat(path)
	must(t, err)
	if fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", fi.Mode().Perm())
	}
	if _, err := GenerateKeyPair(path); err == nil {
		t.Fatal("overwrote an existing key")
	}
	// ssh-keygen must read our hand-built format and derive the same public key.
	if _, err := exec.LookPath("ssh-keygen"); err != nil {
		t.Skip("no ssh-keygen")
	}
	out, err := exec.Command("ssh-keygen", "-y", "-f", path).CombinedOutput()
	if err != nil {
		t.Fatalf("ssh-keygen rejected the key: %v: %s", err, out)
	}
	got := strings.Fields(string(out))
	want := strings.Fields(line)
	if len(got) < 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("derived %q, want %q", out, line)
	}
}

func TestAuthorizedKeyEntry(t *testing.T) {
	got := AuthorizedKeyEntry("ssh-ed25519 AAAA synha-sync\n", "/data")
	want := `command="synha-rrsync /data",restrict ssh-ed25519 AAAA synha-sync`
	if got != want {
		t.Fatalf("got %q", got)
	}
	if g := AuthorizedKeyEntry("k", `/da"ta`); !strings.Contains(g, `/da\"ta`) {
		t.Fatalf("quote not escaped: %q", g)
	}
}
