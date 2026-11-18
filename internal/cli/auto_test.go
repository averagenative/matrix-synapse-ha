package cli

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/pki"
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

func TestAutoInit(t *testing.T) {
	n := newAutoNode(t, "home", cgnatAddrs)
	out, _, err := run(t, false, "", "--config", n.path, "auto", "init")
	if err != nil {
		t.Fatal(err)
	}
	tok, _ := auto.ReadSecretFile(n.cfg.ClusterTokenFile)
	if len(tok) != 64 || !strings.Contains(out, tok) {
		t.Fatalf("token %q not printed:\n%s", tok, out)
	}
	for _, want := range []string{"synha auto join --peer 100.64.0.1:7480", "synha witness init --peer 100.64.0.1:7480", "ca.key", "etcd"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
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
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "init", "--force"); err != nil {
		t.Fatalf("init --force: %v", err)
	}
}

func TestAutoInitRefusesOtherModes(t *testing.T) {
	n := newAutoNode(t, "witness", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "init"); err == nil || !strings.Contains(err.Error(), "mode") {
		t.Fatalf("init on a witness: %v", err)
	}
}

// fakeIssuer answers like the first data node's peer API and records calls.
type fakeIssuer struct {
	url     string
	enrolls int
}

func newFakeIssuer(t *testing.T, first autoNode, token string) *fakeIssuer {
	t.Helper()
	f := &fakeIssuer{}
	srv := api.NewPeerHandler(token, nodeState{"home"})
	srv.Handle("POST "+api.RouteEnroll, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req api.EnrollRequest
		if !api.DecodeJSON(w, r, &req) {
			return
		}
		f.enrolls++
		b, err := auto.IssueBundle(first.cfg, req.NodeID, time.Now())
		if err != nil {
			api.WriteError(w, http.StatusConflict, err.Error())
			return
		}
		raw, _ := json.Marshal(b)
		api.WriteJSON(w, http.StatusOK, api.EnrollResponse{
			NodeID: "home", Role: b.Role, Bundle: raw, ProtocolVersion: api.ProtocolVersion,
			APIAddress: "100.64.0.1:7480", PostgresAddress: "100.64.0.1:5432", SyncTarget: "100.64.0.1:2222",
			SyncPublicKey: "ssh-ed25519 AAAAfirst synha-sync", SyncHostKey: "ssh-ed25519 AAAAfirsthost x",
		})
	}))
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	f.url = strings.TrimPrefix(ts.URL, "http://")
	return f
}

type nodeState struct{ id string }

func (s nodeState) State(_ context.Context) (api.NodeState, error) {
	return api.NodeState{NodeID: s.id, ProtocolVersion: api.ProtocolVersion}, nil
}

func (nodeState) Demote(_ context.Context, _ api.DemoteRequest) (api.NodeState, error) {
	return api.NodeState{}, nil
}

func initFirst(t *testing.T, addrs [3]string) (autoNode, string) {
	t.Helper()
	first := newAutoNode(t, "home", addrs)
	if _, _, err := run(t, false, "", "--config", first.path, "auto", "init"); err != nil {
		t.Fatal(err)
	}
	tok, _ := auto.ReadSecretFile(first.cfg.ClusterTokenFile)
	return first, tok
}

func TestAutoJoin(t *testing.T) {
	first, tok := initFirst(t, cgnatAddrs)
	iss := newFakeIssuer(t, first, tok)
	second := newAutoNode(t, "vps", cgnatAddrs)

	// @file token, and a wrong token changes nothing.
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", iss.url, "--token", "wrong"); err == nil ||
		!strings.Contains(err.Error(), "rejected the cluster token") {
		t.Fatalf("wrong token: %v", err)
	}
	if _, err := os.Stat(second.cfg.Auto.Dir); err == nil {
		t.Fatal("a rejected join wrote files")
	}
	tokFile := filepath.Join(t.TempDir(), "tok")
	_ = os.WriteFile(tokFile, []byte(tok+"\n"), 0o600)
	out, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", iss.url, "--token", "@"+tokFile)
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
	if got, _ := auto.ReadSecretFile(second.cfg.ClusterTokenFile); got != tok {
		t.Fatalf("token file = %q", got)
	}
	peer, err := os.ReadFile(filepath.Join(second.cfg.StateDir, "peer.json"))
	if err != nil || !strings.Contains(string(peer), `"node_id": "home"`) {
		t.Fatalf("peer.json = %s, %v", peer, err)
	}
	// join on the witness's configuration is refused: wrong role.
	w := newAutoNode(t, "witness", cgnatAddrs)
	if _, _, err := run(t, false, "", "--config", w.path, "auto", "join", "--peer", iss.url, "--token", tok); err == nil {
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
	addrs := [3]string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}
	first, tok := initFirst(t, addrs)
	iss := newFakeIssuer(t, first, tok)
	w := newAutoNode(t, "witness", addrs)
	w.cfg.Peer.Address = ""

	out, _, err := run(t, false, "", "--config", w.path, "witness", "init", "--peer", iss.url, "--token", tok)
	if err == nil || !strings.Contains(err.Error(), "--yes") || !strings.Contains(err.Error(), "same /24") {
		t.Fatalf("without --yes: %v", err)
	}
	if !strings.Contains(out, "different failure domain") {
		t.Fatalf("the placement rule was not printed:\n%s", out)
	}
	if _, err := os.Stat(w.cfg.Auto.Dir); err == nil || iss.enrolls != 0 {
		t.Fatal("a refused witness init changed something")
	}
	// The other data node (127.0.0.2:7480) is not running: unreachable, no change.
	_, _, err = run(t, false, "", "--config", w.path, "witness", "init", "--peer", iss.url, "--token", tok, "--yes")
	if err == nil || !strings.Contains(err.Error(), "127.0.0.2:7480") || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("unreachable data node: %v", err)
	}
	if iss.enrolls != 0 {
		t.Fatal("enrolled although a data node was unreachable")
	}
}

func TestWitnessInitEnrolls(t *testing.T) {
	// Both data nodes on loopback at the configured listen port.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	addrs := [3]string{"127.0.0.1", "127.0.0.2", "198.51.100.9"}
	first := newAutoNode(t, "home", addrs)
	first.cfg.Listen.Peer = "0.0.0.0:" + strconv.Itoa(port)
	if err := auto.Init(first.cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	tok := "witness-test-token"
	srv := api.NewPeerHandler(tok, nodeState{"home"})
	srv.Handle("POST "+api.RouteEnroll, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req api.EnrollRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		b, err := auto.IssueBundle(first.cfg, req.NodeID, time.Now())
		if err != nil {
			api.WriteError(w, http.StatusConflict, err.Error())
			return
		}
		raw, _ := json.Marshal(b)
		api.WriteJSON(w, http.StatusOK, api.EnrollResponse{NodeID: "home", Role: b.Role, Bundle: raw, ProtocolVersion: api.ProtocolVersion})
	}))
	for _, ip := range []string{"127.0.0.1", "127.0.0.2"} {
		l, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
		if err != nil {
			t.Skipf("cannot listen on %s: %v", ip, err)
		}
		ts := httptest.NewUnstartedServer(srv)
		ts.Listener = l
		ts.Start()
		t.Cleanup(ts.Close)
	}
	w := newAutoNode(t, "witness", addrs)
	w.cfg.Listen.Peer = "0.0.0.0:" + strconv.Itoa(port)
	b, _ := w.cfg.Marshal()
	_ = os.WriteFile(w.path, b, 0o600)

	// The witness address is in another network than both data nodes: no prompt.
	out, _, err := run(t, false, "", "--config", w.path, "witness", "init", "--peer", "127.0.0.1:"+strconv.Itoa(port), "--token", tok)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "Enrolled witness") {
		t.Fatalf("output:\n%s", out)
	}
	if _, err := auto.LoadRuntime(w.cfg.Auto.Dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(auto.Path(w.cfg.Auto.Dir, auto.FileSecrets)); err == nil {
		t.Fatal("the witness has secrets")
	}
}

// etcdFake serves /v3/maintenance/status over mutual TLS on the three
// loopback addresses at one port.
func etcdFake(t *testing.T, first autoNode, up [3]bool) int {
	t.Helper()
	dir := first.cfg.Auto.Dir
	ca, _ := os.ReadFile(auto.Path(dir, auto.FileCACert))
	cert, _ := os.ReadFile(auto.Path(dir, auto.FileCert))
	key, _ := os.ReadFile(auto.Path(dir, auto.FileKey))
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := probe.Addr().(*net.TCPAddr).Port
	_ = probe.Close()
	for i, ip := range []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"} {
		if !up[i] {
			continue
		}
		l, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
		if err != nil {
			t.Skipf("cannot listen on %s: %v", ip, err)
		}
		id := strconv.Itoa(i + 1)
		c, k := cert, key
		if i > 0 { // each member presents a certificate issued for its own address
			b, err := auto.IssueBundle(first.cfg, []string{"home", "vps", "witness"}[i], time.Now())
			if err != nil {
				t.Fatal(err)
			}
			c, k = []byte(b.Cert), []byte(b.Key)
		}
		tc, err := pki.ServerTLSConfig(ca, c, k)
		if err != nil {
			t.Fatal(err)
		}
		ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"header":{"member_id":"` + id + `","raft_term":"2"},"version":"3.5.21","leader":"1","raftTerm":"2"}`))
		}))
		ts.Listener = tls.NewListener(l, tc)
		ts.Start()
		t.Cleanup(ts.Close)
	}
	return port
}

func TestAutoCheck(t *testing.T) {
	old := etcdCheckTimeout
	etcdCheckTimeout = 500 * time.Millisecond
	oldP := patroniCheckTimeout
	patroniCheckTimeout = 300 * time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout, patroniCheckTimeout = old, oldP })
	addrs := [3]string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}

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
		n := newAutoNode(t, "home", addrs)
		first := n
		if _, _, err := run(t, false, "", "--config", n.path, "auto", "init"); err != nil {
			t.Fatal(err)
		}
		port := etcdFake(t, first, [3]bool{true, true, true})
		setEtcdPort(t, &n, port)
		out, errOut, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil {
			t.Fatalf("err = %v\n%s\n%s", err, out, errOut)
		}
		for _, want := range []string{"etcd quorum", "3 of 3 members; can lose 1 more", "patroni", "skip"} {
			if !strings.Contains(out, want) {
				t.Errorf("output lacks %q:\n%s", want, out)
			}
		}
		// With --patroni the missing Patroni is a failure.
		if _, _, err := run(t, false, "", "--config", n.path, "auto", "check", "--patroni"); err == nil {
			t.Fatal("--patroni passed without Patroni")
		}
	})
	t.Run("one member down is a warning, two are a failure", func(t *testing.T) {
		n := newAutoNode(t, "home", addrs)
		if _, _, err := run(t, false, "", "--config", n.path, "auto", "init"); err != nil {
			t.Fatal(err)
		}
		port := etcdFake(t, n, [3]bool{true, true, false})
		setEtcdPort(t, &n, port)
		out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
		if err != nil || !strings.Contains(out, "warn") || !strings.Contains(out, "cannot lose another") {
			t.Fatalf("two of three: err = %v\n%s", err, out)
		}
		n2 := newAutoNode(t, "home", addrs)
		if _, _, err := run(t, false, "", "--config", n2.path, "auto", "init"); err != nil {
			t.Fatal(err)
		}
		port = etcdFake(t, n2, [3]bool{true, false, false})
		setEtcdPort(t, &n2, port)
		out, _, err = run(t, false, "", "--config", n2.path, "auto", "check")
		if err == nil || !strings.Contains(out, "a majority (2) is needed") {
			t.Fatalf("one of three: err = %v\n%s", err, out)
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
	first, tok := initFirst(t, cgnatAddrs)
	iss := newFakeIssuer(t, first, tok)
	second := newAutoNode(t, "vps", cgnatAddrs)
	second.cfg.Mode = config.ModeManual
	b, _ := second.cfg.Marshal()
	_ = os.WriteFile(second.path, b, 0o600)
	if _, _, err := run(t, false, "", "--config", second.path, "auto", "join", "--peer", iss.url, "--token", tok); err != nil {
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
