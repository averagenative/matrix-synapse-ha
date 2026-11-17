package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
)

func TestFileCredentials(t *testing.T) {
	dir := t.TempDir()
	hostKey := filepath.Join(dir, "host.pub")
	writeFile(t, hostKey, "ssh-ed25519 AAAAhost root@sidecar\n", 0o644)
	root := filepath.Join(dir, "data")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	c := &FileCredentials{
		KeyFile:            filepath.Join(dir, "keys", "sync_ed25519"),
		HostKeyFile:        hostKey,
		AuthorizedKeysFile: filepath.Join(dir, "authorized_keys"),
		KnownHostsFile:     filepath.Join(dir, "known_hosts"),
		Root:               root,
	}

	pub, err := c.EnsureKeyPair()
	if err != nil || !strings.HasPrefix(pub, "ssh-ed25519 ") {
		t.Fatalf("EnsureKeyPair = %q, %v", pub, err)
	}
	again, err := c.EnsureKeyPair()
	if err != nil || again != pub {
		t.Fatalf("a second call must reuse the key: %q %v", again, err)
	}
	if hk, err := c.HostKey(); err != nil || hk != "ssh-ed25519 AAAAhost root@sidecar" {
		t.Fatalf("HostKey = %q, %v", hk, err)
	}
	if err := c.EnsureSentinel(); err != nil {
		t.Fatal(err)
	}

	p := PeerInfo{NodeID: "b", SyncTarget: "10.0.0.2:2222", SyncPublicKey: "ssh-ed25519 AAAApeer synha-sync", SyncHostKey: "ssh-ed25519 AAAApeerhost x"}
	if err := c.InstallPeer(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	ak, _ := os.ReadFile(c.AuthorizedKeysFile)
	if want := filesync.AuthorizedKeyEntry(p.SyncPublicKey, root) + "\n"; string(ak) != want {
		t.Fatalf("authorized_keys = %q, want %q", ak, want)
	}
	kh, _ := os.ReadFile(c.KnownHostsFile)
	if string(kh) != "[10.0.0.2]:2222 ssh-ed25519 AAAApeerhost\n" {
		t.Fatalf("known_hosts = %q", kh)
	}
	// An unchanged key is not rewritten.
	fi, _ := os.Stat(c.AuthorizedKeysFile)
	if err := c.InstallPeer(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if fi2, _ := os.Stat(c.AuthorizedKeysFile); !os.SameFile(fi, fi2) {
		t.Fatal("an unchanged authorized key was rewritten")
	}

	// A private key without its public half is not silently replaced.
	if err := os.Remove(c.KeyFile + ".pub"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.EnsureKeyPair(); err == nil {
		t.Fatal("want an error for a private key without its public key")
	}
}
