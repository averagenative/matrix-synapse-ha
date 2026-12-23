//go:build unix

package cli

import (
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// autoModes classifies every path synha may write in auto.dir (design D47):
// "." is auto.dir itself, 0711 so that compose, run by a user who does not
// own it, can read etcd.env; every file with a key or a password is 0600;
// the subdirectories only the engine reads stay 0700. A 0644 file holds no
// secret: certificates, etcd.env and etcd-state.yaml (member name, URLs,
// cluster state, TLS file paths, timings and etcd's initial-cluster token,
// an identity value that grants nothing: etcd checks a client certificate
// on every client and peer connection), adopted-parameters.yaml (eight
// Postgres settings such as max_connections).
var autoModes = map[string]fs.FileMode{
	".":                    0o711,
	auto.FileCACert:        0o644,
	auto.FileCAKey:         0o600,
	auto.FileCert:          0o644,
	auto.FileKey:           0o600,
	auto.FileSecrets:       0o600,
	auto.FileEtcdEnv:       0o644,
	auto.FileEtcdState:     0o644,
	auto.FileEnrolment:     0o600,
	".enrolment.lock":      0o600,
	auto.FileAdopted:       0o644,
	auto.DirEtcd:           0o700,
	"etcd/ca.crt":          0o644,
	"etcd/node.crt":        0o644,
	"etcd/node.key":        0o600,
	auto.DirPatroni:        0o700,
	"patroni/patroni.yml":  0o600,
	"patroni/tls":          0o700,
	"patroni/tls/ca.crt":   0o644,
	"patroni/tls/node.crt": 0o644,
	"patroni/tls/node.key": 0o600,
}

// checkAutoModes walks n's auto.dir: every entry must be in autoModes with
// that mode, and each of want must be there.
func checkAutoModes(t *testing.T, n autoNode, want []string) {
	t.Helper()
	seen := map[string]bool{}
	err := filepath.WalkDir(n.cfg.Auto.Dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(n.cfg.Auto.Dir, p)
		fi, err := d.Info()
		if err != nil {
			return err
		}
		seen[rel] = true
		m, ok := autoModes[rel]
		switch {
		case !ok:
			t.Errorf("%s: %s (%04o) is not classified: add it to autoModes, 0600 if it holds a key or a password",
				n.cfg.NodeID, rel, fi.Mode().Perm())
		case fi.Mode().Perm() != m:
			t.Errorf("%s: %s has mode %04o, want %04o", n.cfg.NodeID, rel, fi.Mode().Perm(), m)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range append([]string{"."}, want...) {
		if !seen[w] {
			t.Errorf("%s: %s is missing", n.cfg.NodeID, w)
		}
	}
}

func checkSecretFile(t *testing.T, path string, present bool) {
	t.Helper()
	fi, err := os.Stat(path)
	switch {
	case !present && err == nil:
		t.Errorf("%s exists", path)
	case present && err != nil:
		t.Errorf("%s: %v", path, err)
	case present && fi.Mode().Perm() != 0o600:
		t.Errorf("%s has mode %04o, want 0600", path, fi.Mode().Perm())
	}
}

// TestAutoDirModes: what auto init, auto join, witness init and auto render
// write on the three nodes, with each file's mode (design D47).
func TestAutoDirModes(t *testing.T) {
	for _, s := range []string{auto.FileCAKey, auto.FileKey, auto.FileSecrets, auto.FileEnrolment, ".enrolment.lock",
		"etcd/node.key", "patroni/patroni.yml", "patroni/tls/node.key"} {
		if autoModes[s] != 0o600 {
			t.Fatalf("autoModes[%s] = %04o: a file with a key or a password is 0600", s, autoModes[s])
		}
	}
	port := freePort(t)
	addrs := [3]string{"127.0.0.1", "127.0.0.2", "198.51.100.9"}
	write := func(n autoNode) {
		n.cfg.Listen.Peer = "0.0.0.0:" + strconv.Itoa(port)
		b, _ := n.cfg.Marshal()
		if err := os.WriteFile(n.path, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	home := newAutoNode(t, "home", addrs)
	write(home)
	out, _, err := run(t, false, "", "--config", home.path, "auto", "init")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "Changed the mode") {
		t.Errorf("auto init of a new auto.dir reports a mode change:\n%s", out)
	}
	joins := joinLines(t, out)
	home.cfg, _ = config.Load(home.path)
	serveOn(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), splitIssuer{Server: api.NewPeerHandler("x", nodeState{"home"}), cfg: home.cfg})
	serveOn(t, net.JoinHostPort("127.0.0.2", strconv.Itoa(port)), api.NewPeerHandler("secret", nodeState{"vps"}))
	peer := "127.0.0.1:" + strconv.Itoa(port)

	vps := newAutoNode(t, "vps", addrs)
	if _, _, err := run(t, false, "", "--config", vps.path, "auto", "join", "--peer", peer, "--token", joins["vps"].token,
		"--ca-hash", joins["vps"].pin); err != nil {
		t.Fatal(err)
	}
	w := newAutoNode(t, "witness", addrs)
	write(w)
	if _, _, err := run(t, false, "", "--config", w.path, "witness", "init", "--peer", peer, "--token", joins["witness"].token,
		"--ca-hash", joins["witness"].pin); err != nil {
		t.Fatal(err)
	}

	common := []string{auto.FileCACert, auto.FileCert, auto.FileKey, auto.FileEtcdEnv, auto.FileEtcdState,
		auto.DirEtcd, "etcd/ca.crt", "etcd/node.crt", "etcd/node.key"}
	data := append(append([]string{}, common...), auto.FileSecrets, auto.DirPatroni, "patroni/patroni.yml", "patroni/tls",
		"patroni/tls/ca.crt", "patroni/tls/node.crt", "patroni/tls/node.key")
	issuer := append(append([]string{}, data...), auto.FileCAKey, auto.FileEnrolment, ".enrolment.lock")
	for _, n := range []autoNode{home, vps, w} {
		if _, _, err := run(t, false, "", "--config", n.path, "auto", "render"); err != nil {
			t.Fatalf("%s: auto render: %v", n.cfg.NodeID, err)
		}
	}
	for _, c := range []struct {
		n    autoNode
		want []string
	}{{home, issuer}, {vps, data}, {w, common}} {
		checkAutoModes(t, c.n, c.want)
		isData := c.n.cfg.NodeID != "witness"
		checkSecretFile(t, c.n.cfg.ClusterTokenFile, isData)
		checkSecretFile(t, c.n.cfg.Postgres.ReplicationPasswordFile, isData)
	}
}

// TestAutoDirModeRaised: an auto.dir an older synha created with 0700 is
// raised to 0711 by auto render, auto join and auto init --force, each
// saying so; any other mode stays, and nothing is said.
func TestAutoDirModeRaised(t *testing.T) {
	first, _ := initFirst(t, cgnatAddrs)
	dir := first.cfg.Auto.Dir
	chmod := func(m fs.FileMode) {
		t.Helper()
		if err := os.Chmod(dir, m); err != nil {
			t.Fatal(err)
		}
	}
	perm := func(p string) fs.FileMode {
		t.Helper()
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatal(err)
		}
		return fi.Mode().Perm()
	}
	render := func() string {
		t.Helper()
		out, _, err := run(t, false, "", "--config", first.path, "auto", "render")
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	chmod(0o700)
	if out := render(); !strings.Contains(out, "from 0700 to 0711") || strings.Contains(out, "Nothing changed") || perm(dir) != 0o711 {
		t.Fatalf("render of a 0700 auto.dir: mode %04o, output:\n%s", perm(dir), out)
	}
	if out := render(); strings.Contains(out, "Changed the mode") || !strings.Contains(out, "Nothing changed") {
		t.Fatalf("render again:\n%s", out)
	}
	chmod(0o750)
	if out := render(); strings.Contains(out, "Changed the mode") || perm(dir) != 0o750 {
		t.Fatalf("render of a 0750 auto.dir: mode %04o, output:\n%s", perm(dir), out)
	}

	// auto init --force over the old layout (nothing answers on etcd).
	chmod(0o700)
	out, _, err := run(t, false, "", "--config", first.path, "auto", "init", "--force", "--patroni-stopped")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "from 0700 to 0711") || perm(dir) != 0o711 {
		t.Fatalf("auto init --force over a 0700 auto.dir: mode %04o, output:\n%s", perm(dir), out)
	}

	// auto join into an auto.dir left at 0700.
	joins := joinLines(t, out) // --force made new join tokens
	peer := serveIssuer(t, first)
	second := newAutoNode(t, "vps", cgnatAddrs)
	if err := os.Mkdir(second.cfg.Auto.Dir, 0o700); err != nil {
		t.Fatal(err)
	}
	out, _, err = run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--token", joins["vps"].token,
		"--ca-hash", joins["vps"].pin)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "from 0700 to 0711") || perm(second.cfg.Auto.Dir) != 0o711 {
		t.Fatalf("auto join into a 0700 auto.dir: mode %04o, output:\n%s", perm(second.cfg.Auto.Dir), out)
	}
}
