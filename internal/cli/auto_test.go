package cli

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/pki"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

type autoNode struct {
	cfg  config.Config
	path string // configuration file
	root string
}

// newAutoNode writes a configuration file for one of three nodes. addrs are
// the members' addresses in the order home, vps, witness.
func newAutoNode(t *testing.T, node string, addrs [3]string) autoNode {
	t.Helper()
	root := t.TempDir()
	c := config.Default()
	c.NodeID, c.Mode = node, config.ModeAuto
	if node == "witness" {
		c.Mode = config.ModeWitness
	}
	ids := [3]string{"home", "vps", "witness"}
	roles := [3]string{config.RoleData, config.RoleData, config.RoleWitness}
	for i := range ids {
		c.Auto.Members = append(c.Auto.Members, config.Member{NodeID: ids[i], Address: addrs[i], Role: roles[i]})
		if ids[i] == node {
			c.PrivateAddress = addrs[i]
			c.Listen.Advertise = addrs[i] + ":7480"
			c.Postgres.AdvertiseAddress = addrs[i] + ":5432"
			c.Sync.AdvertiseAddress = addrs[i] + ":2222"
		}
	}
	c.Auto.Cluster = "clitest"
	c.Auto.Dir = filepath.Join(root, "auto")
	c.StateDir = filepath.Join(root, "state")
	c.ClusterTokenFile = filepath.Join(root, "token")
	c.Postgres.ReplicationPasswordFile = filepath.Join(root, "repl")
	c.Postgres.Superuser = "synapse"
	c.Listen.Peer = "0.0.0.0:7480"
	c.Listen.Control = filepath.Join(root, "ctl.sock")
	c.Synapse.StopTimeout = 5 * time.Second
	c.Sync.Root = filepath.Join(root, "data")
	c.Sync.KeyFile = filepath.Join(root, "sync_key")
	c.Sync.HostKeyFile = filepath.Join(root, "host.pub")
	c.Sync.AuthorizedKeysFile = filepath.Join(root, "authorized_keys")
	c.Sync.KnownHostsFile = filepath.Join(root, "known_hosts")
	c.Peer.Timeout = 2 * time.Second
	if err := os.MkdirAll(c.Sync.Root, 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(c.Sync.HostKeyFile, []byte("ssh-ed25519 AAAAhost x\n"), 0o644)
	b, err := c.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "config.yaml")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := config.Load(path)
	if err != nil {
		t.Fatalf("configuration of %s: %v", node, err)
	}
	return autoNode{cfg: loaded, path: path, root: root}
}

var cgnatAddrs = [3]string{"100.64.0.1", "100.64.0.2", "100.64.0.3"}

var loopbackAddrs = [3]string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}

// joinLine is one per-member line of `synha auto init`'s output.
type joinLine struct{ verb, peer, token, pin string }

var joinLineRE = regexp.MustCompile(`(?m)^  (\w+): synha (auto join|witness init) --peer (\S+) --token (\S+) --ca-hash (sha256:[0-9a-f]{64})$`)

// joinLines parses the join commands in out, by node.
func joinLines(t *testing.T, out string) map[string]joinLine {
	t.Helper()
	got := map[string]joinLine{}
	for _, m := range joinLineRE.FindAllStringSubmatch(out, -1) {
		got[m[1]] = joinLine{verb: m[2], peer: m[3], token: m[4], pin: m[5]}
	}
	return got
}

func TestAutoInit(t *testing.T) {
	n := newAutoNode(t, "home", cgnatAddrs)
	out, _, err := run(t, false, "", "--config", n.path, "auto", "init")
	if err != nil {
		t.Fatal(err)
	}
	// The cluster token is for the peer API between the data nodes; the
	// output, which lands in terminals and logs, never shows it.
	tok, _ := auto.ReadSecretFile(n.cfg.ClusterTokenFile)
	if len(tok) != 64 || strings.Contains(out, tok) {
		t.Fatalf("cluster token %q must exist and must not be printed:\n%s", tok, out)
	}
	ca, _ := os.ReadFile(auto.Path(n.cfg.Auto.Dir, auto.FileCACert))
	pin, _ := pki.CAPin(ca)
	if !strings.Contains(out, "CA pin, which every joining node checks this node against: "+pin+"\n") {
		t.Errorf("the CA pin %s is not printed:\n%s", pin, out)
	}
	lines := joinLines(t, out)
	if len(lines) != 2 {
		t.Fatalf("join lines = %+v\n%s", lines, out)
	}
	if l := lines["vps"]; l.verb != "auto join" || l.peer != "100.64.0.1:7480" || l.pin != pin {
		t.Errorf("vps line = %+v", l)
	}
	if l := lines["witness"]; l.verb != "witness init" || l.peer != "100.64.0.1:7480" || l.pin != pin {
		t.Errorf("witness line = %+v", l)
	}
	if lines["vps"].token == lines["witness"].token {
		t.Error("both members got the same join token")
	}
	for _, want := range []string{"ca.key", "etcd", "Created the cluster token"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	for _, id := range []string{"vps", "witness"} {
		if _, _, err := auto.ParseJoinToken(lines[id].token); err != nil {
			t.Errorf("the token of %s does not parse: %v", id, err)
		}
	}
	if _, err := auto.LoadRuntime(n.cfg.Auto.Dir); err != nil {
		t.Fatal(err)
	}
	// The first node pushes files after enrolment: without the sync root's
	// sentinel every sync cycle is refused.
	if _, err := os.Stat(filepath.Join(n.cfg.Sync.Root, filesync.SentinelName)); err != nil {
		t.Fatalf("auto init did not create the sync sentinel: %v", err)
	}
	_, _, err = run(t, false, "", "--config", n.path, "auto", "init")
	if err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("second init: %v", err)
	}
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "init", "--new-secrets"); err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("--new-secrets without --force: %v", err)
	}
}

func TestAutoInitRefusesOtherModes(t *testing.T) {
	n := newAutoNode(t, "witness", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "init"); err == nil || !strings.Contains(err.Error(), "mode") {
		t.Fatalf("init on a witness: %v", err)
	}
}

// freePort returns a TCP port that is free on 127.0.0.1 now.
func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// splitIssuer is the issuing agent's peer handler: the token-protected peer
// API on plain HTTP and enrolment over TLS on the same port.
type splitIssuer struct {
	*api.Server
	cfg config.Config
}

func (s splitIssuer) TLSSplit() (*tls.Config, http.Handler) {
	return agent.EnrolTLSConfig(s.cfg.Auto.Dir), agent.EnrolHandler(s.cfg, nil)
}

// serveOn runs h on addr until the test ends.
func serveOn(t *testing.T, addr string, h http.Handler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = api.Serve(ctx, addr, h) }()
	t.Cleanup(func() { cancel(); <-done })
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
			_ = c.Close()
			return
		}
	}
	t.Fatalf("nothing listens on %s", addr)
}

// serveIssuer serves first's enrolment and peer API on a free port of
// 127.0.0.1 and returns the peer address.
func serveIssuer(t *testing.T, first autoNode) string {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
	serveOn(t, addr, splitIssuer{Server: api.NewPeerHandler("x", nodeState{"home"}), cfg: first.cfg})
	return addr
}

type nodeState struct{ id string }

func (s nodeState) State(_ context.Context) (api.NodeState, error) {
	return api.NodeState{NodeID: s.id, ProtocolVersion: api.ProtocolVersion}, nil
}

func (nodeState) Demote(_ context.Context, _ api.DemoteRequest) (api.NodeState, error) {
	return api.NodeState{}, nil
}

// initFirst runs `synha auto init` on the first data node and returns the
// node and the join commands it printed.
func initFirst(t *testing.T, addrs [3]string) (autoNode, map[string]joinLine) {
	t.Helper()
	first := newAutoNode(t, "home", addrs)
	out, _, err := run(t, false, "", "--config", first.path, "auto", "init")
	if err != nil {
		t.Fatal(err)
	}
	lines := joinLines(t, out)
	if len(lines) != 2 {
		t.Fatalf("join lines = %+v\n%s", lines, out)
	}
	return first, lines
}

func TestAutoJoin(t *testing.T) {
	first, joins := initFirst(t, cgnatAddrs)
	peer := serveIssuer(t, first)
	second := newAutoNode(t, "vps", cgnatAddrs)
	j := joins["vps"]
	wantTok, _ := auto.ReadSecretFile(first.cfg.ClusterTokenFile)

	// --ca-hash is mandatory.
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--token", j.token); err == nil ||
		!strings.Contains(err.Error(), "--ca-hash is required") {
		t.Fatalf("no --ca-hash: %v", err)
	}
	// A wrong token and a wrong pin change nothing and do not spend the token.
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--ca-hash", j.pin,
		"--token", j.token[:9]+strings.Repeat("0", 32)); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("wrong token: %v", err)
	}
	other, _ := pki.NewCA("other", time.Now())
	otherPin, _ := pki.CAPin(other.CertPEM)
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--ca-hash", otherPin,
		"--token", j.token); err == nil || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("wrong pin: %v", err)
	}
	if _, err := os.Stat(second.cfg.Auto.Dir); err == nil {
		t.Fatal("a rejected join wrote files")
	}
	// @file token.
	tokFile := filepath.Join(t.TempDir(), "tok")
	_ = os.WriteFile(tokFile, []byte(j.token+"\n"), 0o600)
	out, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--ca-hash", j.pin, "--token", "@"+tokFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Enrolled vps") || !strings.Contains(out, "etcd") {
		t.Fatalf("output:\n%s", out)
	}
	rt, err := auto.LoadRuntime(second.cfg.Auto.Dir)
	if err != nil || rt.Secrets.ReplicationPassword == "" {
		t.Fatalf("runtime: %+v, %v", rt, err)
	}
	if got, _ := auto.ReadSecretFile(second.cfg.ClusterTokenFile); got != wantTok {
		t.Fatalf("token file = %q", got)
	}
	peerJSON, err := os.ReadFile(filepath.Join(second.cfg.StateDir, "peer.json"))
	if err != nil || !strings.Contains(string(peerJSON), `"node_id": "home"`) {
		t.Fatalf("peer.json = %s, %v", peerJSON, err)
	}
	// The token works once.
	again := newAutoNode(t, "vps", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", again.path, "auto", "join", "--peer", peer, "--ca-hash", j.pin, "--token", j.token); err == nil ||
		!strings.Contains(err.Error(), "allow-enroll") {
		t.Fatalf("token reuse: %v", err)
	}
	// join on the witness's configuration is refused: wrong role.
	w := newAutoNode(t, "witness", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", w.path, "auto", "join", "--peer", peer, "--ca-hash", j.pin, "--token", joins["witness"].token); err == nil {
		t.Fatal("auto join ran on a witness")
	}
}

func TestPlacementWarning(t *testing.T) {
	mk := func(a [3]string) config.Config {
		c := config.Default()
		for i, id := range []string{"home", "vps", "witness"} {
			role := config.RoleData
			if id == "witness" {
				role = config.RoleWitness
			}
			c.Auto.Members = append(c.Auto.Members, config.Member{NodeID: id, Address: a[i], Role: role})
		}
		return c
	}
	for _, tt := range []struct {
		name  string
		addrs [3]string
		warn  bool
	}{
		{"all in the overlay range", cgnatAddrs, false},
		{"same /24", [3]string{"192.168.1.10", "203.0.113.5", "192.168.1.20"}, true},
		{"different networks", [3]string{"192.168.1.10", "203.0.113.5", "198.51.100.7"}, false},
		{"same /24 as the second node", [3]string{"192.168.1.10", "203.0.113.5", "203.0.113.99"}, true},
		{"host names say nothing", [3]string{"home.example", "vps.example", "witness.example"}, false},
	} {
		got := placementWarning(mk(tt.addrs))
		if (got != "") != tt.warn {
			t.Errorf("%s: warning = %q", tt.name, got)
		}
		if tt.warn && !strings.Contains(got, "two of the three voters") {
			t.Errorf("%s: warning does not explain: %q", tt.name, got)
		}
	}
}

func TestWitnessInit(t *testing.T) {
	// Data nodes and witness all answer on loopback; the addresses are
	// in one /24, so the warning applies.
	first, joins := initFirst(t, loopbackAddrs)
	peer := serveIssuer(t, first)
	w := newAutoNode(t, "witness", loopbackAddrs)
	j := joins["witness"]

	out, _, err := run(t, false, "", "--config", w.path, "witness", "init", "--peer", peer, "--token", j.token, "--ca-hash", j.pin)
	if err == nil || !strings.Contains(err.Error(), "--yes") || !strings.Contains(err.Error(), "same /24") {
		t.Fatalf("without --yes: %v", err)
	}
	if !strings.Contains(out, "different failure domain") {
		t.Fatalf("the placement rule was not printed:\n%s", out)
	}
	if _, err := os.Stat(w.cfg.Auto.Dir); err == nil {
		t.Fatal("a refused witness init changed something")
	}
	// The other data node (127.0.0.2, listen.peer's port) is not running:
	// unreachable, no change, and the token is not spent.
	_, port, _ := net.SplitHostPort(peer)
	w.cfg.Listen.Peer = "0.0.0.0:" + port
	b, _ := w.cfg.Marshal()
	_ = os.WriteFile(w.path, b, 0o600)
	_, _, err = run(t, false, "", "--config", w.path, "witness", "init", "--peer", peer, "--token", j.token, "--ca-hash", j.pin, "--yes")
	if err == nil || !strings.Contains(err.Error(), "127.0.0.2:"+port) || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("unreachable data node: %v", err)
	}
	if st, _ := auto.LoadEnrolment(first.cfg.Auto.Dir); len(st.Enrolled) != 0 || len(st.Tokens) != 2 {
		t.Fatalf("enrolment state after a refused witness init = %+v", st)
	}
}

func TestWitnessInitEnrolls(t *testing.T) {
	// Both data nodes on loopback at the same port; the witness is in
	// another network, so there is no prompt.
	port := freePort(t)
	addrs := [3]string{"127.0.0.1", "127.0.0.2", "198.51.100.9"}
	first := newAutoNode(t, "home", addrs)
	first.cfg.Listen.Peer = "0.0.0.0:" + strconv.Itoa(port)
	b, _ := first.cfg.Marshal()
	_ = os.WriteFile(first.path, b, 0o600)
	out, _, err := run(t, false, "", "--config", first.path, "auto", "init")
	if err != nil {
		t.Fatal(err)
	}
	j := joinLines(t, out)["witness"]
	first.cfg, _ = config.Load(first.path)
	serveOn(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), splitIssuer{Server: api.NewPeerHandler("x", nodeState{"home"}), cfg: first.cfg})
	// The second data node answers on its peer API too. It sends 401 to a
	// request without a token, which still shows an agent listens.
	serveOn(t, net.JoinHostPort("127.0.0.2", strconv.Itoa(port)), api.NewPeerHandler("secret", nodeState{"vps"}))

	w := newAutoNode(t, "witness", addrs)
	w.cfg.Listen.Peer = "0.0.0.0:" + strconv.Itoa(port)
	b, _ = w.cfg.Marshal()
	_ = os.WriteFile(w.path, b, 0o600)
	// A cluster token left over from a manual-mode install is removed.
	if err := auto.WriteSecretFile(w.cfg.ClusterTokenFile, "left-over"); err != nil {
		t.Fatal(err)
	}

	out, _, err = run(t, false, "", "--config", w.path, "witness", "init", "--peer", "127.0.0.1:"+strconv.Itoa(port), "--token", j.token, "--ca-hash", j.pin)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Enrolled witness") || !strings.Contains(out, "Removed") {
		t.Fatalf("output:\n%s", out)
	}
	if _, err := auto.LoadRuntime(w.cfg.Auto.Dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(auto.Path(w.cfg.Auto.Dir, auto.FileSecrets)); err == nil {
		t.Fatal("the witness has secrets")
	}
	if _, err := os.Stat(w.cfg.ClusterTokenFile); err == nil {
		t.Fatal("the witness kept a cluster token file")
	}
	// Without --ca-hash it refuses.
	w2 := newAutoNode(t, "witness", addrs)
	w2.cfg.Listen.Peer = "0.0.0.0:" + strconv.Itoa(port)
	b, _ = w2.cfg.Marshal()
	_ = os.WriteFile(w2.path, b, 0o600)
	if _, _, err := run(t, false, "", "--config", w2.path, "witness", "init", "--peer", "127.0.0.1:"+strconv.Itoa(port), "--token", j.token); err == nil ||
		!strings.Contains(err.Error(), "--ca-hash is required") {
		t.Fatalf("no --ca-hash: %v", err)
	}
}

func TestAutoInitForce(t *testing.T) {
	old := etcdCheckTimeout
	etcdCheckTimeout = 500 * time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout = old })

	t.Run("refused while etcd answers", func(t *testing.T) {
		first, _ := initFirst(t, loopbackAddrs)
		port := etcdFake(t, first, [3]bool{true, true, true})
		setEtcdPort(t, &first, port)
		ca := mustReadFile(t, auto.Path(first.cfg.Auto.Dir, auto.FileCACert))
		_, _, err := run(t, false, "", "--config", first.path, "auto", "init", "--force", "--patroni-stopped")
		if err == nil || !strings.Contains(err.Error(), "etcd still answers") || !strings.Contains(err.Error(), "nothing was changed") {
			t.Fatalf("init --force with a running etcd: %v", err)
		}
		if string(ca) != string(mustReadFile(t, auto.Path(first.cfg.Auto.Dir, auto.FileCACert))) {
			t.Fatal("a refused init --force changed the CA")
		}
	})
	t.Run("a single answering member is enough to refuse", func(t *testing.T) {
		first, _ := initFirst(t, loopbackAddrs)
		port := etcdFake(t, first, [3]bool{false, false, true})
		setEtcdPort(t, &first, port)
		if _, _, err := run(t, false, "", "--config", first.path, "auto", "init", "--force", "--patroni-stopped"); err == nil || !strings.Contains(err.Error(), "127.0.0.3") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("allowed when nothing answers, keeps the secrets", func(t *testing.T) {
		first, joins := initFirst(t, loopbackAddrs)
		setEtcdPort(t, &first, freePort(t))
		s1, _ := auto.LoadSecrets(first.cfg.Auto.Dir)
		ca1 := mustReadFile(t, auto.Path(first.cfg.Auto.Dir, auto.FileCACert))
		out, _, err := run(t, false, "", "--config", first.path, "auto", "init", "--force", "--patroni-stopped")
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := auto.LoadSecrets(first.cfg.Auto.Dir)
		if s1 != s2 || !strings.Contains(out, "passwords in secrets.yaml were kept") {
			t.Errorf("secrets changed or the output does not say they were kept:\n%s", out)
		}
		if string(ca1) == string(mustReadFile(t, auto.Path(first.cfg.Auto.Dir, auto.FileCACert))) {
			t.Error("the CA did not change")
		}
		// New tokens and a new pin: the old join commands are dead.
		again := joinLines(t, out)
		if again["vps"].token == joins["vps"].token || again["vps"].pin == joins["vps"].pin {
			t.Errorf("join commands did not change: %+v vs %+v", again["vps"], joins["vps"])
		}
	})
	t.Run("--new-secrets changes the passwords", func(t *testing.T) {
		first, _ := initFirst(t, loopbackAddrs)
		setEtcdPort(t, &first, freePort(t))
		s1, _ := auto.LoadSecrets(first.cfg.Auto.Dir)
		if _, _, err := run(t, false, "", "--config", first.path, "auto", "init", "--force", "--new-secrets", "--patroni-stopped"); err != nil {
			t.Fatal(err)
		}
		s2, _ := auto.LoadSecrets(first.cfg.Auto.Dir)
		if s1.RewindPassword == s2.RewindPassword || s1.PatroniRESTPassword == s2.PatroniRESTPassword {
			t.Error("--new-secrets kept the rewind or REST password")
		}
	})
}

func mustReadFile(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAutoAllowEnroll(t *testing.T) {
	first, joins := initFirst(t, cgnatAddrs)
	old := joins["vps"]
	out, _, err := run(t, false, "", "--config", first.path, "auto", "allow-enroll", "vps", "--ttl", "30m")
	if err != nil {
		t.Fatal(err)
	}
	fresh := joinLines(t, out)
	if len(fresh) != 1 || fresh["vps"].verb != "auto join" || fresh["vps"].peer != "100.64.0.1:7480" || fresh["vps"].pin != old.pin {
		t.Fatalf("allow-enroll output:\n%s", out)
	}
	if fresh["vps"].token == old.token {
		t.Error("allow-enroll printed the old token")
	}
	if strings.Contains(out, "enrolled last") {
		t.Error("a member that never enrolled is said to have enrolled")
	}
	// The old token is replaced.
	issue := func() (string, error) { return "1", nil }
	if err := auto.ConsumeJoinToken(first.cfg, old.token, "vps", "", time.Now(), issue); !errors.Is(err, auto.ErrBadJoinToken) {
		t.Errorf("the replaced token still works: %v", err)
	}
	// A witness line has the witness verb.
	out, _, err = run(t, false, "", "--config", first.path, "auto", "allow-enroll", "witness")
	if err != nil || joinLines(t, out)["witness"].verb != "witness init" {
		t.Fatalf("allow-enroll witness: %v\n%s", err, out)
	}
	// After an enrolment it says when the member enrolled.
	peer := serveIssuer(t, first)
	second := newAutoNode(t, "vps", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--ca-hash", fresh["vps"].pin, "--token", fresh["vps"].token); err != nil {
		t.Fatal(err)
	}
	out, _, err = run(t, false, "", "--config", first.path, "auto", "allow-enroll", "vps")
	if err != nil || !strings.Contains(out, "vps enrolled last on") {
		t.Fatalf("allow-enroll after an enrolment: %v\n%s", err, out)
	}

	// Refusals: an unknown node, this node, and a node that is not the issuer.
	t.Run("unknown node and the issuer itself", func(t *testing.T) {
		out, _, err := run(t, false, "", "--config", first.path, "auto", "allow-enroll", "stranger")
		if len(joinLines(t, out)) != 0 {
			t.Errorf("allow-enroll for an unknown node printed a join command:\n%s", out)
		}
		if err == nil || !strings.Contains(err.Error(), "not listed") {
			t.Errorf("unknown node: %v", err)
		}
		if _, _, err := run(t, false, "", "--config", first.path, "auto", "allow-enroll", "home"); err == nil {
			t.Error("allow-enroll for the issuing node itself")
		}
	})
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "allow-enroll", "witness"); err == nil || !strings.Contains(err.Error(), "issuing node") {
		t.Errorf("allow-enroll on a node that holds no CA key: %v", err)
	}
	w := newAutoNode(t, "witness", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", w.path, "auto", "allow-enroll", "vps"); err == nil {
		t.Error("allow-enroll on a witness")
	}
}

func TestAutoRender(t *testing.T) {
	first, _ := initFirst(t, cgnatAddrs)
	out, _, err := run(t, false, "", "--config", first.path, "auto", "render")
	if err != nil || strings.TrimSpace(out) != "Nothing changed." {
		t.Fatalf("render right after init: %v\n%q", err, out)
	}
	// A change in config.yaml reaches patroni.yml, and nothing else.
	first.cfg.Auto.Patroni.TTL = 60 * time.Second
	b, err := first.cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(first.path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	out, _, err = run(t, false, "", "--config", first.path, "auto", "render")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Changed: patroni/patroni.yml\n") || strings.Contains(out, "etcd.env") {
		t.Fatalf("render after a ttl change:\n%s", out)
	}
	if !strings.Contains(out, "Patroni reads patroni.yml") {
		t.Errorf("the restart advice is missing:\n%s", out)
	}
	out, _, err = run(t, false, "", "--config", first.path, "auto", "render")
	if err != nil || strings.TrimSpace(out) != "Nothing changed." {
		t.Fatalf("second render: %v\n%q", err, out)
	}
}

func TestAutoRenewOnIssuerAndMember(t *testing.T) {
	first, joins := initFirst(t, cgnatAddrs)
	before := mustReadFile(t, auto.Path(first.cfg.Auto.Dir, auto.FileCert))
	out, _, err := run(t, false, "", "--config", first.path, "auto", "renew")
	if err != nil || !strings.Contains(out, "node.crt") {
		t.Fatalf("renew: %v\n%s", err, out)
	}
	if string(before) == string(mustReadFile(t, auto.Path(first.cfg.Auto.Dir, auto.FileCert))) {
		t.Error("renew did not issue a new certificate")
	}
	// A member only says how.
	peer := serveIssuer(t, first)
	second := newAutoNode(t, "vps", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--ca-hash", joins["vps"].pin, "--token", joins["vps"].token); err != nil {
		t.Fatal(err)
	}
	cert := mustReadFile(t, auto.Path(second.cfg.Auto.Dir, auto.FileCert))
	out, _, err = run(t, false, "", "--config", second.path, "auto", "renew")
	if err != nil || !strings.Contains(out, "synha auto allow-enroll vps") {
		t.Fatalf("renew on a member: %v\n%s", err, out)
	}
	if string(cert) != string(mustReadFile(t, auto.Path(second.cfg.Auto.Dir, auto.FileCert))) {
		t.Error("renew changed a member's certificate")
	}
}

// gateway is the state of the fake etcd: what its JSON gateway answers on
// each route. A test sets fields before the first request.
type gateway struct {
	mu sync.Mutex
	// clusterID is every member's cluster ID.
	clusterID string
	// dbSize is the database size every member reports, in bytes.
	dbSize int64
	// statusErrors are the "errors" a member's status carries.
	statusErrors []string
	// alarms are the cluster's active alarms, such as NOSPACE.
	alarms []string
	// dropMember is a node left out of the member list; unnamed is listed
	// without a name, as a member added but not started yet; extraMembers are
	// listed too.
	dropMember, unnamed string
	extraMembers        []map[string]any
	// kv are the keys etcd holds.
	kv map[string]string
	// dateOffset shifts the Date header of every reply.
	dateOffset time.Duration
	// etcdVersion, when set for a node, is the etcd version it reports.
	etcdVersion map[string]string
	// rev is each key's mod revision. A key a test put in kv directly has
	// revision 5; every write through the gateway gives its key the next
	// revision, starting at 101. writes are the transactions, puts and
	// deletes the gateway received, in order, as decoded JSON.
	rev    map[string]int64
	clock  int64
	writes []map[string]any
	// onTxn, when set, runs (under the lock) before a transaction is
	// applied: a test changes kv in it to simulate a concurrent writer.
	onTxn func()
	// memberDelay is how long a membership change takes to be answered, as
	// on a slow disk; membership records the member removals and additions.
	memberDelay time.Duration
	membership  []string
	// addRefusals is how many member adds etcd refuses as "unhealthy
	// cluster" (HTTP 503) before it accepts one; each refusal is recorded in
	// membership as "refused add ...". refuseAddOn does the same for the
	// member at one node only (node -> refusals left; a negative count
	// refuses every add), and addFailOn makes that member answer every add
	// with a 503 that leaves the outcome unknown. addVia records, for every
	// add, the node it reached and "refused", "failed" or "added".
	// afterRefusal, when set, runs (under the lock) after each refusal.
	addRefusals  int
	refuseAddOn  map[string]int
	addFailOn    map[string]bool
	addVia       []string
	afterRefusal func()
	// statusDelay is how long a member takes to answer status, and
	// firstStatus when the first answer was sent.
	statusDelay time.Duration
	firstStatus time.Time
}

// modRev is the mod revision of key, 0 when it does not exist.
func (g *gateway) modRev(key string) int64 {
	if _, ok := g.kv[key]; !ok {
		return 0
	}
	if r, ok := g.rev[key]; ok {
		return r
	}
	return 5
}

func (g *gateway) bump(key string) {
	if g.rev == nil {
		g.rev = map[string]int64{}
	}
	if g.clock == 0 {
		g.clock = 100
	}
	g.clock++
	g.rev[key] = g.clock
}

func (g *gateway) put(key, val string) { g.kv[key] = val; g.bump(key) }

func (g *gateway) del(key string) { delete(g.kv, key); delete(g.rev, key) }

// txn applies a transaction of mod-revision compares and puts or deletes.
func (g *gateway) txn(raw []byte) (bool, []map[string]any) {
	var req struct {
		Compare []struct {
			Key, Result, Target string
			ModRevision         string `json:"mod_revision"`
		} `json:"compare"`
		Success []struct {
			Put   *struct{ Key, Value string } `json:"request_put"`
			Del   *struct{ Key string }        `json:"request_delete_range"`
			Range *struct{ Key string }        `json:"request_range"`
		} `json:"success"`
	}
	_ = json.Unmarshal(raw, &req)
	dec := func(s string) string { b, _ := base64.StdEncoding.DecodeString(s); return string(b) }
	for _, c := range req.Compare {
		want, _ := strconv.ParseInt(c.ModRevision, 10, 64)
		if c.Result != "EQUAL" || c.Target != "MOD" || g.modRev(dec(c.Key)) != want {
			return false, nil
		}
	}
	var responses []map[string]any
	for _, op := range req.Success {
		switch {
		case op.Put != nil:
			g.put(dec(op.Put.Key), dec(op.Put.Value))
			responses = append(responses, map[string]any{"response_put": map[string]any{}})
		case op.Del != nil:
			g.del(dec(op.Del.Key))
			responses = append(responses, map[string]any{"response_delete_range": map[string]any{}})
		case op.Range != nil:
			rr := map[string]any{}
			k := dec(op.Range.Key)
			if v, ok := g.kv[k]; ok {
				rr["kvs"] = []map[string]any{{"key": op.Range.Key, "value": base64.StdEncoding.EncodeToString([]byte(v)),
					"mod_revision": strconv.FormatInt(g.modRev(k), 10)}}
			}
			responses = append(responses, map[string]any{"response_range": rr})
		}
	}
	return true, responses
}

// recorded returns a copy of the writes the gateway received.
func (g *gateway) recorded() []map[string]any {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]map[string]any(nil), g.writes...)
}

// newGateway returns the state of a healthy cluster for first's members: a
// node record from each agent and an initialized database.
func newGateway(first autoNode) *gateway {
	g := &gateway{clusterID: "4242", dbSize: 4096, kv: map[string]string{}, etcdVersion: map[string]string{}}
	for _, m := range first.cfg.Auto.Members {
		rec, _ := json.Marshal(agent.NodeRecord{Node: m.NodeID, Mode: first.cfg.Mode, Version: version.Version})
		g.kv[agent.NodeRecordPrefix(first.cfg.Auto.Cluster)+m.NodeID] = string(rec)
	}
	g.kv[auto.InitializeKey(first.cfg.Auto.Cluster)] = "7000000000000000001"
	return g
}

func (g *gateway) members(cfg config.Config) []map[string]any {
	var out []map[string]any
	for i, m := range cfg.Auto.Members {
		if m.NodeID == g.dropMember {
			continue
		}
		name := m.NodeID
		if m.NodeID == g.unnamed {
			name = ""
		}
		out = append(out, map[string]any{"ID": strconv.Itoa(i + 1), "name": name, "peerURLs": []string{auto.EtcdPeerURL(cfg, m)}})
	}
	return append(out, g.extraMembers...)
}

// handler serves the routes `synha auto check` uses.
func (g *gateway) handler(cfg config.Config, id, node string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.dateOffset != 0 {
			w.Header().Set("Date", time.Now().Add(g.dateOffset).UTC().Format(http.TimeFormat))
		}
		var body struct {
			Key      string `json:"key"`
			RangeEnd string `json:"range_end"`
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		switch r.URL.Path {
		case "/v3/kv/txn", "/v3/kv/put", "/v3/kv/deleterange":
			var rec map[string]any
			_ = json.Unmarshal(raw, &rec)
			g.writes = append(g.writes, map[string]any{"path": r.URL.Path, "body": rec})
			switch r.URL.Path {
			case "/v3/kv/txn":
				if g.onTxn != nil {
					g.onTxn()
				}
				ok, responses := g.txn(raw)
				api.WriteJSON(w, http.StatusOK, map[string]any{"succeeded": ok, "responses": responses,
					"header": map[string]any{"cluster_id": g.clusterID, "member_id": id, "revision": "9"}})
			case "/v3/kv/put":
				k, _ := base64.StdEncoding.DecodeString(body.Key)
				var p struct{ Value string }
				_ = json.Unmarshal(raw, &p)
				v, _ := base64.StdEncoding.DecodeString(p.Value)
				g.put(string(k), string(v))
				api.WriteJSON(w, http.StatusOK, map[string]any{})
			default:
				k, _ := base64.StdEncoding.DecodeString(body.Key)
				_, had := g.kv[string(k)]
				g.del(string(k))
				api.WriteJSON(w, http.StatusOK, map[string]any{"deleted": map[bool]string{true: "1", false: "0"}[had]})
			}
		case "/v3/maintenance/status":
			time.Sleep(g.statusDelay)
			if g.firstStatus.IsZero() {
				g.firstStatus = time.Now()
			}
			v := "3.5.21"
			if x := g.etcdVersion[node]; x != "" {
				v = x
			}
			api.WriteJSON(w, http.StatusOK, map[string]any{
				"header":  map[string]any{"cluster_id": g.clusterID, "member_id": id, "raft_term": "2"},
				"version": v, "leader": "1", "raftTerm": "2",
				"dbSize": strconv.FormatInt(g.dbSize, 10), "dbSizeInUse": "2048", "errors": g.statusErrors,
			})
		case "/v3/cluster/member/list":
			api.WriteJSON(w, http.StatusOK, map[string]any{"members": g.members(cfg)})
		case "/v3/cluster/member/remove", "/v3/cluster/member/add":
			time.Sleep(g.memberDelay)
			var req struct {
				ID       string   `json:"ID"`
				PeerURLs []string `json:"peerURLs"`
			}
			_ = json.Unmarshal(raw, &req)
			if r.URL.Path == "/v3/cluster/member/remove" {
				g.membership = append(g.membership, "remove "+req.ID)
				api.WriteJSON(w, http.StatusOK, map[string]any{"members": g.members(cfg)})
				break
			}
			if g.addFailOn[node] {
				g.addVia = append(g.addVia, node+":failed")
				api.WriteJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "etcdserver: request timed out",
					"code": 14, "message": "etcdserver: request timed out"})
				break
			}
			refuse := false
			if n, ok := g.refuseAddOn[node]; ok {
				// This node's own count; the shared one does not apply.
				refuse = n != 0
				if n > 0 {
					g.refuseAddOn[node]--
				}
			} else if g.addRefusals > 0 {
				refuse = true
				g.addRefusals--
			}
			if refuse {
				g.membership = append(g.membership, "refused add "+strings.Join(req.PeerURLs, ","))
				g.addVia = append(g.addVia, node+":refused")
				api.WriteJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "etcdserver: unhealthy cluster",
					"code": 14, "message": "etcdserver: unhealthy cluster"})
				if g.afterRefusal != nil {
					g.afterRefusal()
				}
				break
			}
			g.addVia = append(g.addVia, node+":added")
			g.membership = append(g.membership, "add "+strings.Join(req.PeerURLs, ","))
			api.WriteJSON(w, http.StatusOK, map[string]any{"member": map[string]any{"ID": "77", "peerURLs": req.PeerURLs},
				"members": g.members(cfg)})
		case "/v3/maintenance/alarm":
			var alarms []map[string]any
			for _, a := range g.alarms {
				alarms = append(alarms, map[string]any{"memberID": "1", "alarm": a})
			}
			api.WriteJSON(w, http.StatusOK, map[string]any{"alarms": alarms})
		case "/v3/kv/range":
			k, _ := base64.StdEncoding.DecodeString(body.Key)
			end, _ := base64.StdEncoding.DecodeString(body.RangeEnd)
			var kvs []map[string]any
			for key, val := range g.kv {
				match := key == string(k)
				if body.RangeEnd != "" {
					match = key >= string(k) && key < string(end)
				}
				if match {
					kvs = append(kvs, map[string]any{
						"key": base64.StdEncoding.EncodeToString([]byte(key)), "value": base64.StdEncoding.EncodeToString([]byte(val)), "mod_revision": strconv.FormatInt(g.modRev(key), 10),
					})
				}
			}
			api.WriteJSON(w, http.StatusOK, map[string]any{"kvs": kvs})
		default:
			http.NotFound(w, r)
		}
	})
}

// etcdFake serves a healthy cluster's etcd JSON gateway over mutual TLS on
// the three loopback addresses at one port. up says which members answer.
func etcdFake(t *testing.T, first autoNode, up [3]bool) int {
	return etcdFakeWith(t, first, up, newGateway(first))
}

// etcdFakeWith is etcdFake with the cluster's state in g.
func etcdFakeWith(t *testing.T, first autoNode, up [3]bool, g *gateway) int {
	t.Helper()
	dir := first.cfg.Auto.Dir
	ca, _ := os.ReadFile(auto.Path(dir, auto.FileCACert))
	cert, _ := os.ReadFile(auto.Path(dir, auto.FileCert))
	key, _ := os.ReadFile(auto.Path(dir, auto.FileKey))
	port := freePort(t)
	for i, ip := range []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"} {
		if !up[i] {
			continue
		}
		l, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
		if err != nil {
			t.Skipf("cannot listen on %s: %v", ip, err)
		}
		node := []string{"home", "vps", "witness"}[i]
		c, k := cert, key
		if i > 0 { // each member presents a certificate issued for its own address
			b, err := auto.IssueBundle(first.cfg, node, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			c, k = []byte(b.Cert), []byte(b.Key)
		}
		tc, err := pki.ServerTLSConfig(ca, c, k)
		if err != nil {
			t.Fatal(err)
		}
		ts := httptest.NewUnstartedServer(g.handler(first.cfg, strconv.Itoa(i+1), node))
		ts.Listener = tls.NewListener(l, tc)
		ts.Start()
		t.Cleanup(ts.Close)
	}
	return port
}

// checkRowOf returns the RESULT column of the row that starts with name in
// the output of `synha auto check`, or "".
func checkRowOf(out, name string) string {
	for _, l := range strings.Split(out, "\n") {
		if rest, ok := strings.CutPrefix(l, name); ok && strings.HasPrefix(rest, "  ") {
			if f := strings.Fields(rest); len(f) > 0 {
				return f[0]
			}
		}
	}
	return ""
}

// healthyNode initialises a first node on loopback, serves a healthy etcd
// for it and renders its files for the fake's port.
func healthyNode(t *testing.T, g func(autoNode) *gateway, up [3]bool) autoNode {
	t.Helper()
	n, _ := initFirst(t, loopbackAddrs)
	var gw *gateway
	if g != nil {
		gw = g(n)
	} else {
		gw = newGateway(n)
	}
	port := etcdFakeWith(t, n, up, gw)
	setEtcdPort(t, &n, port)
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "render"); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestAutoCheck(t *testing.T) {
	old := etcdCheckTimeout
	etcdCheckTimeout = 500 * time.Millisecond
	oldP := patroniCheckTimeout
	patroniCheckTimeout = 300 * time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout, patroniCheckTimeout = old, oldP })
	addrs := loopbackAddrs

	t.Run("no material", func(t *testing.T) {
		n := newAutoNode(t, "home", addrs)
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		var ee *ExitError
		if !asExit(err, &ee) || ee.Code != 1 || !strings.Contains(out, "FAIL") || !strings.Contains(out, "synha auto init") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("manual mode without an auto section", func(t *testing.T) {
		n := newAutoNode(t, "home", addrs)
		n.cfg.Mode = config.ModeManual
		n.cfg.Auto.Members = nil
		b, _ := n.cfg.Marshal()
		_ = os.WriteFile(n.path, b, 0o600)
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err == nil || !strings.Contains(out, "not complete for automatic mode") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("healthy cluster", func(t *testing.T) {
		n := healthyNode(t, nil, [3]bool{true, true, true})
		out, errOut, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || strings.Contains(out, "FAIL") {
			t.Fatalf("err = %v\n%s\n%s", err, out, errOut)
		}
		for name, want := range map[string]string{
			"etcd quorum": resOK, "etcd members": resOK, "etcd cluster ID": resOK, "etcd alarms": resOK,
			"etcd database size": resOK, "clocks": resOK, "synha versions": resOK, "cluster in etcd": resOK,
			"generated files": resOK, "certificate copies": resOK, "patroni": resSkip, "timelines": resOK,
			"etcd leadership": resSkip,
		} {
			if got := checkRowOf(out, name); got != want {
				t.Errorf("%s = %q, want %q", name, got, want)
			}
		}
		for _, want := range []string{"3 of 3 members; can lose 1 more", "exactly the 3 members", "system identifier 7000000000000000001", "all three agents run " + version.Version} {
			if !strings.Contains(out, want) {
				t.Errorf("output lacks %q:\n%s", want, out)
			}
		}
		// With --patroni the missing Patroni is a failure.
		if _, _, err := run(t, false, "", "--config", n.path, "auto", "check", "--patroni"); err == nil {
			t.Fatal("--patroni passed without Patroni")
		}
	})
	t.Run("etcd leadership from the local agent", func(t *testing.T) {
		oldL := etcdLeaderCheckTimeout
		etcdLeaderCheckTimeout = 300 * time.Millisecond
		t.Cleanup(func() { etcdLeaderCheckTimeout = oldL })
		n := healthyNode(t, nil, [3]bool{true, true, true})
		check := func(sock string) (string, time.Duration, error) {
			start := time.Now()
			out, _, err := run(t, false, "", "--config", n.path, "--socket", sock, "auto", "check")
			return out, time.Since(start), err
		}
		// No agent: skipped at once, and the exit status is the same.
		out, none, err := check(filepath.Join(shortDir(t), "none.sock"))
		if err != nil || checkRowOf(out, "etcd leadership") != resSkip || !strings.Contains(out, "cannot reach the local agent") {
			t.Fatalf("no agent: err = %v\n%s", err, out)
		}
		// An agent that hangs costs at most the row's timeout.
		out, hung, err := check(hangingSocket(t))
		if err != nil || checkRowOf(out, "etcd leadership") != resSkip || hung > none+etcdLeaderCheckTimeout+time.Second {
			t.Fatalf("hung agent: err = %v after %v (%v without an agent)\n%s", err, hung, none, out)
		}
		// The placement backs off: a warning, which leaves the exit status
		// alone.
		f := newFakeAgent(t, func(string, map[string]any) (int, any) {
			return http.StatusOK, agent.StatusReport{Auto: &agent.AutoStatus{EtcdLeader: backingOff()}}
		})
		// The agent is asked before the etcd checks have their answers.
		var g *gateway
		slow := healthyNode(t, func(n autoNode) *gateway {
			g = newGateway(n)
			g.statusDelay = 100 * time.Millisecond
			return g
		}, [3]bool{true, true, true})
		var askedAt time.Time
		var askedMu sync.Mutex
		timed := newFakeAgent(t, func(string, map[string]any) (int, any) {
			askedMu.Lock()
			askedAt = time.Now()
			askedMu.Unlock()
			return http.StatusOK, agent.StatusReport{Auto: &agent.AutoStatus{EtcdLeader: backingOff()}}
		})
		g.mu.Lock()
		g.firstStatus = time.Time{}
		g.mu.Unlock()
		out, _, err = run(t, false, "", "--config", slow.path, "--socket", timed.sock, "auto", "check")
		g.mu.Lock()
		first := g.firstStatus
		g.mu.Unlock()
		askedMu.Lock()
		asked := askedAt
		askedMu.Unlock()
		if err != nil || checkRowOf(out, "etcd leadership") != resWarn || asked.IsZero() || !asked.Before(first) {
			t.Fatalf("agent asked at %s, etcd's first status answer at %s: err = %v\n%s", asked.Format("15:04:05.000"),
				first.Format("15:04:05.000"), err, out)
		}
		out, _, err = check(f.sock)
		if err != nil || checkRowOf(out, "etcd leadership") != resWarn ||
			!strings.Contains(out, "backing off: leadership left the member it was kept on 2 times in a row; moving again after "+
				`2026-12-20T23:04:28Z. It ends by itself (runbook "Steps: etcd")`) {
			t.Fatalf("backing off: err = %v\n%s", err, out)
		}
	})
	t.Run("one member down is a warning, two are a failure", func(t *testing.T) {
		n := healthyNode(t, nil, [3]bool{true, true, false})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || checkRowOf(out, "etcd quorum") != resWarn || !strings.Contains(out, "cannot lose another") {
			t.Fatalf("two of three: err = %v\n%s", err, out)
		}
		n2 := healthyNode(t, nil, [3]bool{true, false, false})
		out, _, err = run(t, false, "", "--config", n2.path, "auto", "check")
		if err == nil || !strings.Contains(out, "a majority (2) is needed") {
			t.Fatalf("one of three: err = %v\n%s", err, out)
		}
		if strings.Contains(out, "this node's own member") {
			t.Fatalf("another node's member is described as this node's own:\n%s", out)
		}
	})
	t.Run("this node's own member down points at its log and the runbook", func(t *testing.T) {
		n := healthyNode(t, nil, [3]bool{false, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || checkRowOf(out, "etcd quorum") != resWarn ||
			!strings.Contains(out, "this node's own member: `compose logs etcd` says why") || !strings.Contains(out, "An etcd member lost its data") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("an extra member fails", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway {
			g := newGateway(n)
			g.extraMembers = []map[string]any{{"ID": "9", "name": "ghost", "peerURLs": []string{"https://100.64.9.9:2380"}}}
			return g
		}, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err == nil || checkRowOf(out, "etcd members") != resFail || !strings.Contains(out, "ghost") || !strings.Contains(out, "counts toward quorum") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("a member that is not started is a warning", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway { g := newGateway(n); g.unnamed = "witness"; return g }, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || checkRowOf(out, "etcd members") != resWarn || !strings.Contains(out, "witness added but not started") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("a missing member fails", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway { g := newGateway(n); g.dropMember = "vps"; return g }, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err == nil || checkRowOf(out, "etcd members") != resFail || !strings.Contains(out, "vps (https://127.0.0.2:2380) is not a member") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("an alarm fails", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway { g := newGateway(n); g.alarms = []string{"NOSPACE"}; return g }, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err == nil || checkRowOf(out, "etcd alarms") != resFail || !strings.Contains(out, "NOSPACE") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("a large database warns", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway {
			g := newGateway(n)
			g.dbSize = auto.EtcdQuotaBackendBytes * 6 / 10
			return g
		}, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || checkRowOf(out, "etcd database size") != resWarn {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("different cluster IDs fail", func(t *testing.T) {
		// The members of one fake share an ID, so serve two fakes and give
		// the home node's etcd another cluster.
		n, _ := initFirst(t, loopbackAddrs)
		g := newGateway(n)
		port := etcdFakeWith(t, n, [3]bool{true, false, false}, g)
		g2 := newGateway(n)
		g2.clusterID = "9999"
		// The second fake needs the same port on the other addresses.
		for i, ip := range []string{"127.0.0.2", "127.0.0.3"} {
			l, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
			if err != nil {
				t.Skipf("cannot listen on %s: %v", ip, err)
			}
			node := []string{"vps", "witness"}[i]
			b, err := auto.IssueBundle(n.cfg, node, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			ca, _ := os.ReadFile(auto.Path(n.cfg.Auto.Dir, auto.FileCACert))
			tc, err := pki.ServerTLSConfig(ca, []byte(b.Cert), []byte(b.Key))
			if err != nil {
				t.Fatal(err)
			}
			ts := httptest.NewUnstartedServer(g2.handler(n.cfg, strconv.Itoa(i+2), node))
			ts.Listener = tls.NewListener(l, tc)
			ts.Start()
			t.Cleanup(ts.Close)
		}
		setEtcdPort(t, &n, port)
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err == nil || checkRowOf(out, "etcd cluster ID") != resFail || !strings.Contains(out, "bootstrapped separately") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("clock skew warns", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway { g := newGateway(n); g.dateOffset = 10 * time.Second; return g }, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || checkRowOf(out, "clocks") != resWarn {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
	t.Run("version skew and a designation", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway {
			g := newGateway(n)
			g.etcdVersion["vps"] = "3.5.20"
			rec, _ := json.Marshal(agent.NodeRecord{Node: "vps", Version: "v9.9.9"})
			g.kv[agent.NodeRecordPrefix(n.cfg.Auto.Cluster)+"vps"] = string(rec)
			delete(g.kv, auto.InitializeKey(n.cfg.Auto.Cluster))
			d := auto.NewDesignation("home", auto.DesignateNew, "", "test", time.Now(), time.Hour)
			g.kv[auto.BootstrapKey(n.cfg.Auto.Cluster)] = string(d.Marshal())
			return g
		}, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil {
			t.Fatalf("err = %v\n%s", err, out)
		}
		if checkRowOf(out, "etcd versions") != resWarn || checkRowOf(out, "synha versions") != resWarn || !strings.Contains(out, "vps runs v9.9.9") {
			t.Errorf("version rows:\n%s", out)
		}
		if !strings.Contains(out, "Cluster: not in etcd yet. Designation: home may create a new database") {
			t.Errorf("the designation is not shown:\n%s", out)
		}
	})
	t.Run("timelines: the reservation and a node without the hook", func(t *testing.T) {
		n := healthyNode(t, func(n autoNode) *gateway {
			g := newGateway(n)
			rec, _ := json.Marshal(agent.NodeRecord{Node: "vps", Version: version.Version, TimelineHook: auto.TimelineHookMissing})
			g.kv[agent.NodeRecordPrefix(n.cfg.Auto.Cluster)+"vps"] = string(rec)
			g.kv[auto.TimelineKey(n.cfg.Auto.Cluster)] = `{"timeline":4,"node":"home","at":1797000000}`
			return g
		}, [3]bool{true, true, true})
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || checkRowOf(out, "timelines") != resWarn {
			t.Fatalf("err = %v\n%s", err, out)
		}
		for _, want := range []string{"reserved up to 4 by home's promotion", "vps runs a Patroni image without the timeline hook"} {
			if !strings.Contains(out, want) {
				t.Errorf("output lacks %q:\n%s", want, out)
			}
		}
	})
	t.Run("drift after a change in config.yaml", func(t *testing.T) {
		n := healthyNode(t, nil, [3]bool{true, true, true})
		n.cfg.Auto.Patroni.TTL = 60 * time.Second
		b, _ := n.cfg.Marshal()
		_ = os.WriteFile(n.path, b, 0o600)
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || checkRowOf(out, "generated files") != resWarn || !strings.Contains(out, "patroni/patroni.yml differ") {
			t.Fatalf("err = %v\n%s", err, out)
		}
	})
}

func asExit(err error, target **ExitError) bool {
	return errors.As(err, target)
}

func setEtcdPort(t *testing.T, n *autoNode, port int) {
	t.Helper()
	n.cfg.Auto.Etcd.ClientPort = port
	b, err := n.cfg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(n.path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A manual-mode node that is being migrated can enroll and be checked while
// its configuration still says mode: manual.
func TestMigrationNodeInManualMode(t *testing.T) {
	first, joins := initFirst(t, cgnatAddrs)
	peer := serveIssuer(t, first)
	second := newAutoNode(t, "vps", cgnatAddrs)
	second.cfg.Mode = config.ModeManual
	b, _ := second.cfg.Marshal()
	_ = os.WriteFile(second.path, b, 0o600)
	j := joins["vps"]
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", peer, "--token", j.token, "--ca-hash", j.pin); err != nil {
		t.Fatalf("auto join in manual mode: %v", err)
	}
	if _, err := auto.LoadRuntime(second.cfg.Auto.Dir); err != nil {
		t.Fatal(err)
	}
	// The configuration file was not rewritten.
	if got, _ := config.Load(second.path); got.Mode != config.ModeManual {
		t.Fatalf("mode = %s", got.Mode)
	}
}
