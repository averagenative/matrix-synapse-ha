package cli

import (
	"context"
	"encoding/base64"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

const testSysID = "7000000000000000002"

// peerFake answers the other data node's agent API.
type peerFake struct {
	state api.NodeState
}

func (p peerFake) State(context.Context) (api.NodeState, error) { return p.state, nil }

func (peerFake) Demote(context.Context, api.DemoteRequest) (api.NodeState, error) {
	return api.NodeState{}, nil
}

// editConfig rewrites n's configuration file and reloads it.
func editConfig(t *testing.T, n *autoNode, f func(*config.Config)) {
	t.Helper()
	c, err := config.Load(n.path)
	if err != nil {
		t.Fatal(err)
	}
	f(&c)
	b, err := c.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(n.path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if n.cfg, err = config.Load(n.path); err != nil {
		t.Fatal(err)
	}
}

// closedAddr is a loopback address nothing listens on.
func closedAddr(t *testing.T) string {
	t.Helper()
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(freePort(t)))
}

func clusterToken(t *testing.T, n autoNode) string {
	t.Helper()
	tok, err := auto.ReadSecretFile(n.cfg.ClusterTokenFile)
	if err != nil || tok == "" {
		t.Fatalf("cluster token: %q %v", tok, err)
	}
	return tok
}

// registerPeer saves the registry entry of the other data node, vps.
func registerPeer(t *testing.T, n autoNode, nodeID, addr string) {
	t.Helper()
	if err := os.MkdirAll(n.cfg.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := agent.NewPeerRegistry(n.cfg.StateDir).Save(agent.PeerInfo{NodeID: nodeID, APIAddress: addr}); err != nil {
		t.Fatal(err)
	}
}

// servePeer serves the other node's peer API with token and registers it.
func servePeer(t *testing.T, n autoNode, token string, st api.NodeState) string {
	t.Helper()
	ts := httptest.NewServer(api.NewPeerHandler(token, peerFake{st}))
	t.Cleanup(ts.Close)
	addr := strings.TrimPrefix(ts.URL, "http://")
	registerPeer(t, n, "vps", addr)
	return addr
}

// bootEnv is a data node, home, with a healthy etcd that holds no cluster.
type bootEnv struct {
	n  autoNode
	gw *gateway
}

func newBootEnv(t *testing.T, mut func(*gateway)) bootEnv {
	t.Helper()
	old, oldP := etcdCheckTimeout, patroniCheckTimeout
	etcdCheckTimeout, patroniCheckTimeout = 500*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout, patroniCheckTimeout = old, oldP })
	var gw *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		gw = newGateway(n)
		delete(gw.kv, auto.InitializeKey(n.cfg.Auto.Cluster))
		if mut != nil {
			mut(gw)
		}
		return gw
	}, [3]bool{true, true, true})
	// No container engine: the local Postgres is "not running", whatever
	// runs on this machine.
	editConfig(t, &n, func(c *config.Config) {
		c.Runtime.Socket = filepath.Join(n.root, "no-engine.sock")
		c.Peer.Timeout = time.Second
	})
	return bootEnv{n: n, gw: gw}
}

func (e bootEnv) run(t *testing.T, args ...string) (string, error) {
	t.Helper()
	out, errOut, err := run(t, false, "", append([]string{"--config", e.n.path, "auto", "bootstrap"}, args...)...)
	if err != nil {
		return out + errOut + err.Error(), err
	}
	return out + errOut, nil
}

func (e bootEnv) designation(t *testing.T) (auto.Designation, bool) {
	t.Helper()
	e.gw.mu.Lock()
	defer e.gw.mu.Unlock()
	v, ok := e.gw.kv[auto.BootstrapKey(e.n.cfg.Auto.Cluster)]
	if !ok {
		return auto.Designation{}, false
	}
	d, err := auto.ParseDesignation([]byte(v))
	if err != nil {
		t.Fatal(err)
	}
	return d, true
}

func (e bootEnv) noWrites(t *testing.T) {
	t.Helper()
	if w := e.gw.recorded(); len(w) != 0 {
		t.Errorf("etcd was written: %v", w)
	}
	if _, ok := e.designation(t); ok {
		t.Error("a designation exists")
	}
}

func TestAskOtherDataNodeErrorClasses(t *testing.T) {
	n := newAutoNode(t, "home", loopbackAddrs)
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "init"); err != nil {
		t.Fatal(err)
	}
	editConfig(t, &n, func(c *config.Config) { c.Peer.Timeout = 300 * time.Millisecond })
	tok := clusterToken(t, n)
	ask := func() otherNode {
		return askOtherDataNode(context.Background(), n.cfg)
	}

	t.Run("timeout", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		t.Cleanup(func() { _ = l.Close(); close(done) })
		go func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				go func() { <-done; _ = c.Close() }()
			}
		}()
		registerPeer(t, n, "vps", l.Addr().String())
		start := time.Now()
		o := ask()
		if o.known || o.err == nil {
			t.Fatalf("known = %v err = %v", o.known, o.err)
		}
		if d := time.Since(start); d > 3*time.Second {
			t.Errorf("took %s with a 300ms timeout", d)
		}
	})
	t.Run("401", func(t *testing.T) {
		servePeer(t, n, "another-token", api.NodeState{NodeID: "vps", PostgresRunning: true})
		o := ask()
		if o.known || o.err == nil || o.running || o.writable {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("connection refused", func(t *testing.T) {
		registerPeer(t, n, "vps", closedAddr(t))
		if o := ask(); o.known || o.err == nil {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("wrong address", func(t *testing.T) {
		registerPeer(t, n, "vps", "nonexistent.invalid:7480")
		o := ask()
		if o.known || o.err == nil || o.address != "nonexistent.invalid:7480" {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("answer from another node", func(t *testing.T) {
		servePeer(t, n, tok, api.NodeState{NodeID: "witness", PostgresRunning: true, PostgresWritable: true})
		o := ask()
		if o.known || o.err == nil || !strings.Contains(o.err.Error(), "witness") {
			t.Fatalf("%+v", o)
		}
		if o.running || o.writable {
			t.Errorf("the other node's answer leaked into the result: %+v", o)
		}
	})
	t.Run("registry entry for another node falls back to the member address", func(t *testing.T) {
		registerPeer(t, n, "witness", "10.9.9.9:1")
		o := ask()
		want := net.JoinHostPort("127.0.0.2", "7480")
		if o.address != want {
			t.Errorf("address = %q, want %q", o.address, want)
		}
	})
	t.Run("running and writable", func(t *testing.T) {
		servePeer(t, n, tok, api.NodeState{NodeID: "vps", PostgresWritable: true})
		o := ask()
		if !o.known || o.err != nil || !o.running || !o.writable || o.node != "vps" {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("running, not writable", func(t *testing.T) {
		servePeer(t, n, tok, api.NodeState{NodeID: "vps", PostgresRunning: true, PostgresInRecovery: true})
		o := ask()
		if !o.known || o.err != nil || !o.running || o.writable {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("not running", func(t *testing.T) {
		servePeer(t, n, tok, api.NodeState{NodeID: "vps"})
		o := ask()
		if !o.known || o.err != nil || o.running || o.writable {
			t.Fatalf("%+v", o)
		}
	})
	t.Run("no cluster token", func(t *testing.T) {
		servePeer(t, n, tok, api.NodeState{NodeID: "vps"})
		if err := os.Remove(n.cfg.ClusterTokenFile); err != nil {
			t.Fatal(err)
		}
		o := ask()
		if o.known || o.err == nil || !strings.Contains(o.err.Error(), "token") {
			t.Fatalf("%+v", o)
		}
	})
}

func TestBootstrapRestore(t *testing.T) {
	args := func(extra ...string) []string { return append([]string{"restore", "--sysid", testSysID}, extra...) }

	t.Run("refused when the other node cannot be asked", func(t *testing.T) {
		e := newBootEnv(t, nil)
		registerPeer(t, e.n, "vps", closedAddr(t))
		out, err := e.run(t, args("--yes")...)
		if err == nil || !strings.Contains(out, "--other-node-down") || !strings.Contains(out, "nothing was changed") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("refused when the other node reports a writable Postgres", func(t *testing.T) {
		e := newBootEnv(t, nil)
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps", PostgresWritable: true})
		out, err := e.run(t, args("--yes")...)
		if err == nil || !strings.Contains(out, "writable Postgres") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
		// --other-node-down does not override an answer.
		out, err = e.run(t, args("--yes", "--other-node-down")...)
		if err == nil || !strings.Contains(out, "writable Postgres") {
			t.Fatalf("with --other-node-down: err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("refused when synha's leader record exists", func(t *testing.T) {
		e := newBootEnv(t, func(g *gateway) { g.kv[auto.LeaderRecordKey("clitest")] = `{"node":"vps"}` })
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps"})
		out, err := e.run(t, args("--yes", "--other-node-down")...)
		if err == nil || !strings.Contains(out, "leader record") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("refused when the cluster exists", func(t *testing.T) {
		e := newBootEnv(t, func(g *gateway) { g.kv[auto.InitializeKey("clitest")] = "7000000000000000001" })
		out, err := e.run(t, args("--yes", "--other-node-down")...)
		if err == nil || !strings.Contains(out, "not a restore") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	stalled := func(mode, sysid, leader string) func(*gateway) {
		return func(g *gateway) {
			g.kv[auto.InitializeKey("clitest")] = sysid
			g.kv[auto.BootstrapKey("clitest")] = string(auto.NewDesignation("vps", mode, testSysID, "vps", time.Now(), time.Hour).Marshal())
			if leader != "" {
				g.kv[auto.PatroniLeaderKey("clitest")] = leader
			}
		}
	}
	t.Run("a stalled restore of the other node is replaced", func(t *testing.T) {
		e := newBootEnv(t, stalled(auto.DesignateRestore, testSysID, ""))
		registerPeer(t, e.n, "vps", closedAddr(t))
		out, err := e.run(t, args("--yes", "--other-node-down")...)
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		d, ok := e.designation(t)
		if !ok || d.Node != "home" || d.Mode != auto.DesignateRestore || d.SysID != testSysID {
			t.Fatalf("designation = %+v (found %v)", d, ok)
		}
		if !strings.Contains(out, "instead of vps") {
			t.Errorf("output:\n%s", out)
		}
	})
	t.Run("a stalled restore needs confirmation, and says what it replaces", func(t *testing.T) {
		e := newBootEnv(t, stalled(auto.DesignateRestore, testSysID, ""))
		registerPeer(t, e.n, "vps", closedAddr(t))
		out, err := e.run(t, args("--other-node-down")...)
		if err == nil || !strings.Contains(out, "its start has stalled") || !strings.Contains(out, "--yes") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		if d, _ := e.designation(t); d.Node != "vps" {
			t.Errorf("the designation changed: %+v", d)
		}
	})
	for _, tt := range []struct {
		name               string
		mode, sysid, owner string
	}{
		{"the other node holds the leader lock", auto.DesignateRestore, testSysID, "vps"},
		{"the cluster is another database", auto.DesignateRestore, "7000000000000000001", ""},
		{"the other node's designation is not a restore", auto.DesignateAdopt, testSysID, ""},
	} {
		t.Run("not replaced when "+tt.name, func(t *testing.T) {
			e := newBootEnv(t, stalled(tt.mode, tt.sysid, tt.owner))
			out, err := e.run(t, args("--yes", "--other-node-down")...)
			if err == nil || !strings.Contains(out, "not a restore") {
				t.Fatalf("err = %v\n%s", err, out)
			}
			if d, _ := e.designation(t); d.Node != "vps" {
				t.Errorf("the designation changed: %+v", d)
			}
		})
	}
	t.Run("a bad system identifier is refused", func(t *testing.T) {
		e := newBootEnv(t, nil)
		out, err := e.run(t, "restore", "--sysid", "123", "--yes", "--other-node-down")
		if err == nil || !strings.Contains(out, "--sysid") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("--other-node-down needs confirmation, and says why", func(t *testing.T) {
		e := newBootEnv(t, nil)
		registerPeer(t, e.n, "vps", closedAddr(t))
		out, err := e.run(t, args("--other-node-down")...)
		if err == nil || !strings.Contains(out, "vps") || !strings.Contains(out, "second primary") || !strings.Contains(out, "--yes") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("--other-node-down --yes writes the designation", func(t *testing.T) {
		e := newBootEnv(t, nil)
		registerPeer(t, e.n, "vps", closedAddr(t))
		out, err := e.run(t, args("--yes", "--other-node-down")...)
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		d, ok := e.designation(t)
		if !ok || d.Mode != auto.DesignateRestore || d.SysID != testSysID || d.Node != "home" || d.Expired(time.Now()) {
			t.Fatalf("designation = %+v (found %v)", d, ok)
		}
		if !strings.Contains(out, "Designated home") {
			t.Errorf("output:\n%s", out)
		}
	})
	t.Run("a reachable, not writable other node and --yes writes the designation", func(t *testing.T) {
		e := newBootEnv(t, nil)
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps", PostgresRunning: true, PostgresInRecovery: true})
		out, err := e.run(t, args("--yes")...)
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		d, ok := e.designation(t)
		if !ok || d.Mode != auto.DesignateRestore || d.SysID != testSysID {
			t.Fatalf("designation = %+v (found %v)", d, ok)
		}
	})
	t.Run("without --yes a non-interactive run does not write", func(t *testing.T) {
		e := newBootEnv(t, nil)
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps"})
		out, err := e.run(t, args()...)
		if err == nil || !strings.Contains(out, "--yes") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
}

func TestBootstrapNew(t *testing.T) {
	t.Run("refused when the other node runs a Postgres", func(t *testing.T) {
		e := newBootEnv(t, nil)
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps", PostgresRunning: true})
		out, err := e.run(t, "new")
		if err == nil || !strings.Contains(out, "not a new cluster") || !strings.Contains(out, "a replica") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
		out, err = e.run(t, "new", "--other-node-down")
		if err == nil || !strings.Contains(out, "not a new cluster") {
			t.Fatalf("with --other-node-down: err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("a writable other node is called a primary", func(t *testing.T) {
		e := newBootEnv(t, nil)
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps", PostgresWritable: true})
		out, err := e.run(t, "new")
		if err == nil || !strings.Contains(out, "a primary") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("refused when the other node is unknown", func(t *testing.T) {
		e := newBootEnv(t, nil)
		registerPeer(t, e.n, "vps", closedAddr(t))
		out, err := e.run(t, "new")
		if err == nil || !strings.Contains(out, "--other-node-down") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
	t.Run("succeeds when the other node is known and not running", func(t *testing.T) {
		e := newBootEnv(t, nil)
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps"})
		out, err := e.run(t, "new")
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		d, ok := e.designation(t)
		if !ok || d.Mode != auto.DesignateNew || d.Node != "home" || d.SysID != "" {
			t.Fatalf("designation = %+v (found %v)", d, ok)
		}
	})
	t.Run("succeeds with --other-node-down when unknown", func(t *testing.T) {
		e := newBootEnv(t, nil)
		registerPeer(t, e.n, "vps", closedAddr(t))
		out, err := e.run(t, "new", "--other-node-down")
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		if d, ok := e.designation(t); !ok || d.Mode != auto.DesignateNew {
			t.Fatalf("designation = %+v (found %v)", d, ok)
		}
	})
	t.Run("refused when the cluster exists", func(t *testing.T) {
		e := newBootEnv(t, func(g *gateway) { g.kv[auto.InitializeKey("clitest")] = "7000000000000000001" })
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps"})
		out, err := e.run(t, "new")
		if err == nil || !strings.Contains(out, "already holds the cluster") {
			t.Fatalf("err = %v\n%s", err, out)
		}
		e.noWrites(t)
	})
}

func (e bootEnv) writeDesignation(t *testing.T, d auto.Designation, now time.Time) error {
	t.Helper()
	cl, err := etcdClient(e.n.cfg, etcdCheckTimeout)
	if err != nil {
		t.Fatal(err)
	}
	return writeDesignation(context.Background(), e.n.cfg, cl, d, now)
}

// txnOf decodes the compares and the operations of one recorded transaction.
func txnOf(t *testing.T, w map[string]any) (cmps map[string]string, ops []string) {
	t.Helper()
	if w["path"] != "/v3/kv/txn" {
		t.Fatalf("write = %v, want a txn", w)
	}
	dec := func(s any) string { b, _ := base64.StdEncoding.DecodeString(s.(string)); return string(b) }
	body := w["body"].(map[string]any)
	cmps = map[string]string{}
	for _, c := range body["compare"].([]any) {
		m := c.(map[string]any)
		if m["target"] != "MOD" || m["result"] != "EQUAL" {
			t.Errorf("compare = %v", m)
		}
		cmps[dec(m["key"])] = m["mod_revision"].(string)
	}
	for _, o := range body["success"].([]any) {
		m := o.(map[string]any)
		for k, v := range m {
			ops = append(ops, k+":"+dec(v.(map[string]any)["key"]))
		}
	}
	return cmps, ops
}

func TestWriteDesignation(t *testing.T) {
	desigKey, initKey := auto.BootstrapKey("clitest"), auto.InitializeKey("clitest")
	now := time.Now()
	mine := auto.NewDesignation("home", auto.DesignateNew, "", "home", now, time.Hour)

	t.Run("one transaction, both compares, no delete", func(t *testing.T) {
		e := newBootEnv(t, nil)
		if err := e.writeDesignation(t, mine, now); err != nil {
			t.Fatal(err)
		}
		w := e.gw.recorded()
		if len(w) != 1 {
			t.Fatalf("writes = %v, want one", w)
		}
		cmps, ops := txnOf(t, w[0])
		if len(cmps) != 2 || cmps[desigKey] != "0" || cmps[initKey] != "0" {
			t.Errorf("compares = %v, want both keys at revision 0", cmps)
		}
		if len(ops) != 1 || ops[0] != "request_put:"+desigKey {
			t.Errorf("ops = %v", ops)
		}
		for _, x := range w {
			if x["path"] == "/v3/kv/deleterange" || x["path"] == "/v3/kv/put" {
				t.Errorf("unexpected %v", x["path"])
			}
		}
		if _, ok := e.designation(t); !ok {
			t.Error("no designation written")
		}
	})
	t.Run("replacing a designation compares its revision", func(t *testing.T) {
		e := newBootEnv(t, nil)
		e.gw.put(desigKey, string(auto.NewDesignation("home", auto.DesignateRestore, testSysID, "home", now, time.Hour).Marshal()))
		rev := e.gw.rev[desigKey]
		if rev <= 5 {
			t.Fatalf("revision %d did not grow", rev)
		}
		if err := e.writeDesignation(t, mine, now); err != nil {
			t.Fatal(err)
		}
		w := e.gw.recorded()
		if len(w) != 1 {
			t.Fatalf("writes = %v", w)
		}
		cmps, _ := txnOf(t, w[0])
		if cmps[desigKey] != strconv.FormatInt(rev, 10) || cmps[initKey] != "0" {
			t.Errorf("compares = %v, want designation at %d and initialize at 0", cmps, rev)
		}
		if d, _ := e.designation(t); d.Mode != auto.DesignateNew || e.gw.rev[desigKey] <= rev {
			t.Errorf("designation %+v at revision %d", d, e.gw.rev[desigKey])
		}
	})
	t.Run("refused while another node's designation is valid", func(t *testing.T) {
		e := newBootEnv(t, nil)
		e.gw.put(desigKey, string(auto.NewDesignation("vps", auto.DesignateAdopt, testSysID, "vps", now, time.Hour).Marshal()))
		err := e.writeDesignation(t, mine, now)
		if err == nil || !strings.Contains(err.Error(), "vps is designated already") {
			t.Fatalf("err = %v", err)
		}
		if w := e.gw.recorded(); len(w) != 0 {
			t.Errorf("writes = %v", w)
		}
	})
	t.Run("another node's expired designation is replaced", func(t *testing.T) {
		e := newBootEnv(t, nil)
		e.gw.put(desigKey, string(auto.NewDesignation("vps", auto.DesignateAdopt, testSysID, "vps", now.Add(-2*time.Hour), time.Hour).Marshal()))
		if err := e.writeDesignation(t, mine, now); err != nil {
			t.Fatal(err)
		}
		if d, _ := e.designation(t); d.Node != "home" {
			t.Errorf("designation = %+v", d)
		}
	})
	t.Run("an unreadable designation is replaced", func(t *testing.T) {
		e := newBootEnv(t, nil)
		e.gw.put(desigKey, "{not json")
		if err := e.writeDesignation(t, mine, now); err != nil {
			t.Fatal(err)
		}
		if d, ok := e.designation(t); !ok || d.Node != "home" {
			t.Errorf("designation = %+v", d)
		}
	})
	t.Run("refused when the cluster exists", func(t *testing.T) {
		e := newBootEnv(t, func(g *gateway) { g.kv[initKey] = "7000000000000000001" })
		err := e.writeDesignation(t, mine, now)
		if err == nil || !strings.Contains(err.Error(), "already holds the cluster") {
			t.Fatalf("err = %v", err)
		}
		if w := e.gw.recorded(); len(w) != 0 {
			t.Errorf("writes = %v", w)
		}
	})
	t.Run("the cluster appearing between the read and the write refuses", func(t *testing.T) {
		e := newBootEnv(t, nil)
		e.gw.onTxn = func() { e.gw.put(initKey, "7000000000000000001") }
		err := e.writeDesignation(t, mine, now)
		if err == nil || !strings.Contains(err.Error(), "appeared in etcd") {
			t.Fatalf("err = %v", err)
		}
		if _, ok := e.gw.kv[desigKey]; ok {
			t.Error("the designation was written although the compare failed")
		}
	})
	t.Run("another node's designation appearing between the read and the write refuses", func(t *testing.T) {
		e := newBootEnv(t, nil)
		e.gw.onTxn = func() {
			e.gw.put(desigKey, string(auto.NewDesignation("vps", auto.DesignateNew, "", "vps", now, time.Hour).Marshal()))
		}
		err := e.writeDesignation(t, mine, now)
		if err == nil || !strings.Contains(err.Error(), "another designation") {
			t.Fatalf("err = %v", err)
		}
		if d, _ := e.designation(t); d.Node != "vps" {
			t.Errorf("the other node's designation was overwritten: %+v", d)
		}
	})
}

func TestAssessBootstrap(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	live := auto.NewDesignation("home", auto.DesignateNew, "", "home", now, time.Hour)
	expired := auto.NewDesignation("home", auto.DesignateNew, "", "home", now.Add(-3*time.Hour), time.Hour)
	const sysid = "7000000000000000001"
	for _, tt := range []struct {
		name string
		st   bootstrapState
		lock bool
		want string
		text string
	}{
		{"initialized with a designation", bootstrapState{initialized: sysid, initFound: true, desig: &live}, false, resWarn, "left over"},
		{"initialized with an unreadable designation", bootstrapState{initialized: sysid, initFound: true, desig: &auto.Designation{}, desigErr: os.ErrInvalid}, false, resWarn, "left over"},
		{"initialized", bootstrapState{initialized: sysid, initFound: true}, false, resOK, "exists in etcd"},
		{"initialized, with the leader key", bootstrapState{initialized: sysid, initFound: true}, true, resOK, "exists in etcd"},
		{"leader key without initialize", bootstrapState{}, true, resWarn, "leader key exists"},
		{"leader key, designation, no initialize", bootstrapState{desig: &live}, true, resWarn, "leader key exists"},
		{"initialize key not yet a system identifier", bootstrapState{initialized: "creating", initFound: true}, false, resOK, "being created"},
		{"expired designation", bootstrapState{desig: &expired}, false, resWarn, "Designate again"},
		{"unreadable designation", bootstrapState{desig: &auto.Designation{}, desigErr: os.ErrInvalid}, false, resWarn, "unreadable"},
		{"valid designation", bootstrapState{desig: &live}, false, resOK, "may create a new database"},
		{"nothing", bootstrapState{}, false, resOK, "not in etcd yet"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			row := assessBootstrap(tt.st, tt.lock, now)
			if row.name != "cluster in etcd" || row.result != tt.want || !strings.Contains(row.detail, tt.text) {
				t.Fatalf("row = %+v, want %s containing %q", row, tt.want, tt.text)
			}
		})
	}
}

func TestMemberResetRefusesWhileEtcdAnswers(t *testing.T) {
	old := etcdCheckTimeout
	etcdCheckTimeout = 500 * time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout = old })
	n := healthyNode(t, nil, [3]bool{true, true, true})
	st, err := auto.LoadEtcdState(n.cfg.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := auto.SaveEtcdState(n.cfg.Auto.Dir, auto.SealEtcdState(n.cfg, st)); err != nil {
		t.Fatal(err)
	}
	before := mustReadFile(t, auto.Path(n.cfg.Auto.Dir, auto.FileEtcdState))
	envBefore := mustReadFile(t, auto.Path(n.cfg.Auto.Dir, auto.FileEtcdEnv))
	_, _, err = run(t, false, "", "--config", n.path, "auto", "member", "reset", "--yes", "--patroni-stopped")
	if err == nil || !strings.Contains(err.Error(), "still has its data") || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("err = %v", err)
	}
	if string(before) != string(mustReadFile(t, auto.Path(n.cfg.Auto.Dir, auto.FileEtcdState))) ||
		string(envBefore) != string(mustReadFile(t, auto.Path(n.cfg.Auto.Dir, auto.FileEtcdEnv))) {
		t.Error("a refused reset changed files")
	}
}

func TestMemberReset(t *testing.T) {
	old := etcdCheckTimeout
	etcdCheckTimeout = 500 * time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout = old })
	n := healthyNode(t, nil, [3]bool{false, false, false})
	st, err := auto.LoadEtcdState(n.cfg.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if st.Token == "" {
		t.Fatal("no etcd token to keep")
	}
	sealed := auto.SealEtcdState(n.cfg, st)
	sealed.ClusterID, sealed.DataDir, sealed.Generation = "4242", "/var/lib/etcd/gen-2", 2
	if err := auto.SaveEtcdState(n.cfg.Auto.Dir, sealed); err != nil {
		t.Fatal(err)
	}
	if _, _, err := run(t, false, "", "--config", n.path, "auto", "render"); err != nil {
		t.Fatal(err)
	}
	envOf := func() string { return string(mustReadFile(t, auto.Path(n.cfg.Auto.Dir, auto.FileEtcdEnv))) }
	if !strings.Contains(envOf(), "ETCD_INITIAL_CLUSTER_STATE=existing") {
		t.Fatalf("setup: etcd.env is not sealed:\n%s", envOf())
	}

	// Without --yes a non-interactive run changes nothing.
	_, _, err = run(t, false, "", "--config", n.path, "auto", "member", "reset", "--patroni-stopped")
	if err == nil || !strings.Contains(err.Error(), "--yes") {
		t.Fatalf("err = %v", err)
	}
	if got, _ := auto.LoadEtcdState(n.cfg.Auto.Dir); got != sealed {
		t.Fatalf("state changed without confirmation: %+v", got)
	}

	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "reset", "--yes", "--patroni-stopped")
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	got, err := auto.LoadEtcdState(n.cfg.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if got.ClusterState != auto.EtcdStateNew || got.Token != st.Token || got.InitialCluster != "" || got.ClusterID != "" || got.DataDir != "" || got.Generation != 0 {
		t.Errorf("state = %+v, want new with the token %q kept and nothing else", got, st.Token)
	}
	env := envOf()
	for _, want := range []string{
		"ETCD_INITIAL_CLUSTER_STATE=new\n",
		"ETCD_INITIAL_CLUSTER=" + auto.EtcdInitialCluster(n.cfg) + "\n",
		"ETCD_INITIAL_CLUSTER_TOKEN=" + st.Token + "\n",
		"ETCD_DATA_DIR=" + auto.EtcdDataDir + "\n",
	} {
		if !strings.Contains(env, want) {
			t.Errorf("etcd.env lacks %q:\n%s", want, env)
		}
	}
	for _, m := range n.cfg.Auto.Members {
		if !strings.Contains(env, m.NodeID+"=https://"+m.Address+":2380") {
			t.Errorf("the initial cluster lacks %s:\n%s", m.NodeID, env)
		}
	}
	if !strings.Contains(out, "token kept") {
		t.Errorf("output:\n%s", out)
	}
}

func TestMemberReplaceRefusesAStaleMember(t *testing.T) {
	old := etcdCheckTimeout
	etcdCheckTimeout = 500 * time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout = old })
	for _, stale := range []map[string]any{
		{"ID": "9", "name": "ghost", "peerURLs": []string{"https://100.64.9.9:2380"}},
		{"ID": "10", "name": "", "peerURLs": []string{"https://100.64.9.10:2380"}},
	} {
		n := healthyNode(t, func(n autoNode) *gateway {
			g := newGateway(n)
			g.extraMembers = []map[string]any{stale}
			return g
		}, [3]bool{true, true, true})
		_, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
		if err == nil || !strings.Contains(err.Error(), "member remove "+stale["ID"].(string)) ||
			!strings.Contains(err.Error(), "not in auto.members") || !strings.Contains(err.Error(), "nothing was changed") {
			t.Fatalf("stale %v: err = %v", stale["name"], err)
		}
	}
}

// A membership change is answered only once etcd has committed and applied
// it, which on a slow disk takes longer than a read: `member replace` must
// wait for that answer with its own timeout, not give up after the
// per-member read timeout and leave the outcome unknown (seen in the
// end-to-end suite: the removal was answered after 5 s and applied).
func TestMemberReplaceWaitsForASlowMembershipChange(t *testing.T) {
	old, oldM := etcdCheckTimeout, etcdMemberTimeout
	etcdCheckTimeout, etcdMemberTimeout = 300*time.Millisecond, 5*time.Second
	t.Cleanup(func() { etcdCheckTimeout, etcdMemberTimeout = old, oldM })
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.memberDelay = time.Second
		return g
	}, [3]bool{true, true, true})
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
	if err != nil {
		t.Fatalf("member replace with a membership change answered after 1s: %v\n%s", err, out)
	}
	g.mu.Lock()
	got := strings.Join(g.membership, "; ")
	g.mu.Unlock()
	if !strings.HasPrefix(got, "remove ") || !strings.Contains(got, "; add https://") ||
		!strings.Contains(out, "Removed vps") || !strings.Contains(out, "Added vps back") {
		t.Fatalf("membership changes %q, output:\n%s", got, out)
	}
}

// setMemberAddTiming sets the add's retry bound and pause for one test.
func setMemberAddTiming(t *testing.T, wait, retry time.Duration) {
	t.Helper()
	oldC, oldW, oldR := etcdCheckTimeout, memberAddWait, memberAddRetry
	etcdCheckTimeout, memberAddWait, memberAddRetry = 500*time.Millisecond, wait, retry
	t.Cleanup(func() { etcdCheckTimeout, memberAddWait, memberAddRetry = oldC, oldW, oldR })
}

func membershipOf(g *gateway) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.membership)
}

// addViaOf returns, for every member add the fake received, the node it
// reached and what it answered ("home:refused").
func addViaOf(g *gateway) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.addVia)
}

// Right after the removal etcd may refuse the add as "unhealthy cluster"
// until the member that takes it has been connected to the others for 5 s
// (seen in the end-to-end suite, twice in a row 5 s apart): `member replace`
// asks again by itself, the next member first, and says once what it waits
// for. The member being replaced (it answers here, with --force) is never
// asked.
func TestMemberReplaceRetriesAnUnhealthyAdd(t *testing.T) {
	setMemberAddTiming(t, 5*time.Second, 20*time.Millisecond)
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.addRefusals = 3
		return g
	}, [3]bool{true, true, true})
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
	if err != nil {
		t.Fatalf("member replace with three refused adds: %v\n%s", err, out)
	}
	got := membershipOf(g)
	if len(got) != 5 || !strings.HasPrefix(got[0], "remove ") || got[4] != "add "+got[1][len("refused add "):] {
		t.Fatalf("membership changes %q", got)
	}
	for _, c := range got[1:4] {
		if !strings.HasPrefix(c, "refused add https://") {
			t.Fatalf("membership changes %q", got)
		}
	}
	if via := addViaOf(g); !slices.Equal(via, []string{"home:refused", "witness:refused", "home:refused", "witness:added"}) {
		t.Errorf("adds reached %q, want home and witness in turn", via)
	}
	if c := strings.Count(out, "etcd refuses the add for now (unhealthy cluster)"); c != 1 {
		t.Errorf("the wait is said %d times, want once:\n%s", c, out)
	}
	if !strings.Contains(out, "Removed vps") || !strings.Contains(out, "Added vps back") || !strings.Contains(out, "member rejoin") {
		t.Errorf("output:\n%s", out)
	}
}

// CI (PR 19, degraded suite, both Postgres versions): this node's etcd held
// a stale peer status and refused every add for two minutes, while the
// witness would have accepted at once. A refusal moves the add to the next
// member that answers, at once, without the pause.
func TestMemberReplaceAsksTheNextMemberWhenOneRefuses(t *testing.T) {
	setMemberAddTiming(t, 30*time.Second, 10*time.Second)
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.refuseAddOn = map[string]int{"home": -1}
		return g
	}, [3]bool{true, true, true})
	start := time.Now()
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
	took := time.Since(start)
	if err != nil {
		t.Fatalf("member replace with home refusing every add: %v\n%s", err, out)
	}
	if via := addViaOf(g); !slices.Equal(via, []string{"home:refused", "witness:added"}) {
		t.Errorf("adds reached %q, want home, then witness", via)
	}
	if took > 5*time.Second {
		t.Errorf("took %s: the witness was not asked at once", took)
	}
	for _, want := range []string{"etcd refuses the add for now (unhealthy cluster) on home", "Asking witness instead.",
		"etcd on witness accepted the add.", "Removed vps", "Added vps back as member 77"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}

// The node being replaced is never asked to take the add, even when its
// endpoint answers while the cluster no longer lists it (a rerun after the
// removal; a wiped member that formed a cluster of its own would answer so).
func TestMemberReplaceNeverAsksTheReplacedNode(t *testing.T) {
	setMemberAddTiming(t, 5*time.Second, 20*time.Millisecond)
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.dropMember = "vps"
		g.refuseAddOn = map[string]int{"home": -1}
		return g
	}, [3]bool{true, true, true})
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps")
	if err != nil {
		t.Fatalf("member replace: %v\n%s", err, out)
	}
	if via := addViaOf(g); !slices.Equal(via, []string{"home:refused", "witness:added"}) {
		t.Errorf("adds reached %q, want home, then witness, and never vps", via)
	}
	if strings.Contains(out, "Removed vps") || !strings.Contains(out, "Asking witness instead.") {
		t.Errorf("output:\n%s", out)
	}
}

// When every member that answers refuses, the command asks them again in
// the same order after each pause, and says so once.
func TestMemberReplaceCyclesThroughTheMembers(t *testing.T) {
	setMemberAddTiming(t, 5*time.Second, 20*time.Millisecond)
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.refuseAddOn = map[string]int{"home": 2, "witness": 2}
		return g
	}, [3]bool{true, true, true})
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
	if err != nil {
		t.Fatalf("member replace: %v\n%s", err, out)
	}
	want := []string{"home:refused", "witness:refused", "home:refused", "witness:refused", "home:added"}
	if via := addViaOf(g); !slices.Equal(via, want) {
		t.Errorf("adds reached %q, want %q", via, want)
	}
	if c := strings.Count(out, "etcd on witness refuses it too. Asking home, witness again in turn every 20ms for up to 5s."); c != 1 {
		t.Errorf("the turn is said %d times, want once:\n%s", c, out)
	}
	if c := strings.Count(out, "refuses"); c != 2 {
		t.Errorf("%d refusals are told, want the first round's two:\n%s", c, out)
	}
}

// An add that a member refused was not applied; before it asks again the
// command lists the members, and a member with the peer URL (added by
// another run, or by an add that was not what it seemed) is never added a
// second time. The member just removed, which the fake still lists, is a
// lagging view and does not count.
func TestMemberReplaceNeverAddsTwice(t *testing.T) {
	setMemberAddTiming(t, 5*time.Second, 20*time.Millisecond)
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.refuseAddOn = map[string]int{"home": 1}
		vps, _ := memberOf(n.cfg, "vps")
		g.afterRefusal = func() {
			g.extraMembers = append(g.extraMembers, map[string]any{"ID": "88", "name": "", "peerURLs": []string{auto.EtcdPeerURL(n.cfg, vps)}})
		}
		return g
	}, [3]bool{true, true, true})
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
	if err != nil {
		t.Fatalf("member replace: %v\n%s", err, out)
	}
	if via := addViaOf(g); !slices.Equal(via, []string{"home:refused"}) {
		t.Fatalf("adds reached %q, want only the refused one", via)
	}
	if !strings.Contains(out, "lists a member with peer URL") || !strings.Contains(out, "(member 88)") ||
		!strings.Contains(out, "it is not added again") || !strings.Contains(out, "Added vps back as member 88") {
		t.Errorf("output:\n%s", out)
	}
}

// A failure whose outcome is unknown (a 503 other than "unhealthy cluster")
// ends the command at once, after a refusal too: the add may have been
// applied, so no other member is asked. The error names the refusal.
func TestMemberReplaceStopsAtAnUnknownOutcome(t *testing.T) {
	setMemberAddTiming(t, 5*time.Second, 20*time.Millisecond)
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.refuseAddOn = map[string]int{"home": -1}
		g.addFailOn = map[string]bool{"witness": true}
		return g
	}, [3]bool{true, true, true})
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
	if err == nil {
		t.Fatalf("member replace succeeded:\n%s", out)
	}
	if via := addViaOf(g); !slices.Equal(via, []string{"home:refused", "witness:failed"}) {
		t.Errorf("adds reached %q, want home's refusal and witness's failure, nothing after", via)
	}
	for _, want := range []string{"outcome unknown", "request timed out", "asked after etcd refused the add as unhealthy: home once",
		"run this command again"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err lacks %q: %v", want, err)
		}
	}
}

// Past the bound the command gives up with the old guidance, and running it
// again is safe: once the removal went through it only adds the member.
func TestMemberReplaceGivesUpOnAnUnhealthyAddAndARerunAddsOnly(t *testing.T) {
	setMemberAddTiming(t, 200*time.Millisecond, 20*time.Millisecond)
	var g *gateway
	n := healthyNode(t, func(n autoNode) *gateway {
		g = newGateway(n)
		g.addRefusals = 1 << 20
		return g
	}, [3]bool{true, true, true})
	start := time.Now()
	out, _, err := run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps", "--force")
	took := time.Since(start)
	if err == nil {
		t.Fatalf("member replace succeeded although etcd refused every add:\n%s", out)
	}
	for _, want := range []string{"add vps back", "etcd still refused after", "unhealthy cluster",
		"on every member that answers (home ", ", witness ", "the cluster now has 2 members: run this command again"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err lacks %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "outcome unknown") {
		t.Errorf("a refused add is reported as of unknown outcome: %v", err)
	}
	got := membershipOf(g)
	refused := 0
	for _, c := range got[1:] {
		if !strings.HasPrefix(c, "refused add ") {
			t.Fatalf("membership changes %q", got)
		}
		refused++
	}
	// 200 ms at one round of two tries per 20 ms, and none once the next
	// pause would end past the bound.
	if !strings.HasPrefix(got[0], "remove ") || refused < 2 || refused > 22 || refused%2 != 0 || took > 5*time.Second {
		t.Fatalf("%d refused adds in %s: %q", refused, took, got)
	}
	for i, v := range addViaOf(g) {
		if want := []string{"home:refused", "witness:refused"}[i%2]; v != want {
			t.Fatalf("add %d reached %s, want %s: home and witness in turn", i, v, want)
		}
	}

	// The removal went through: etcd lists vps no more, and accepts adds.
	g.mu.Lock()
	g.addRefusals, g.dropMember, g.membership = 0, "vps", nil
	g.mu.Unlock()
	out, _, err = run(t, false, "", "--config", n.path, "auto", "member", "replace", "vps")
	if err != nil {
		t.Fatalf("rerun: %v\n%s", err, out)
	}
	if got := membershipOf(g); len(got) != 1 || !strings.HasPrefix(got[0], "add https://") {
		t.Fatalf("rerun's membership changes %q, want one add", got)
	}
	if strings.Contains(out, "Removed vps") || !strings.Contains(out, "Added vps back") {
		t.Errorf("rerun output:\n%s", out)
	}
}

func TestAutoCheckEtcdRowsWithoutAnswer(t *testing.T) {
	old, oldP := etcdCheckTimeout, patroniCheckTimeout
	etcdCheckTimeout, patroniCheckTimeout = 300*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout, patroniCheckTimeout = old, oldP })
	n := healthyNode(t, nil, [3]bool{false, false, false})
	out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
	if err == nil {
		t.Fatalf("no etcd answers but check passed:\n%s", out)
	}
	if got := checkRowOf(out, "etcd quorum"); got != resFail {
		t.Errorf("etcd quorum = %q\n%s", got, out)
	}
	for _, name := range []string{"etcd database size", "etcd cluster ID"} {
		if got := checkRowOf(out, name); got != resSkip {
			t.Errorf("%s = %q, want skip\n%s", name, got, out)
		}
	}
}

func TestAutoCheckCertificateCopies(t *testing.T) {
	old, oldP := etcdCheckTimeout, patroniCheckTimeout
	etcdCheckTimeout, patroniCheckTimeout = 500*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { etcdCheckTimeout, patroniCheckTimeout = old, oldP })
	for _, f := range []string{auto.FileCACert, auto.FileCert, auto.FileKey} {
		t.Run(f, func(t *testing.T) {
			n := healthyNode(t, nil, [3]bool{true, true, true})
			p := auto.Path(n.cfg.Auto.Dir, auto.DirPatroni, auto.DirPatroniTLS, f)
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("setup: %v", err)
			}
			if err := os.WriteFile(p, []byte("stale\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			out, _, err := run(t, false, "", "--config", n.path, "auto", "check")
			var ee *ExitError
			if !asExit(err, &ee) || checkRowOf(out, "certificate copies") != resFail ||
				!strings.Contains(out, filepath.ToSlash(filepath.Join(auto.DirPatroni, auto.DirPatroniTLS, f))) {
				t.Fatalf("err = %v\n%s", err, out)
			}
			// Rendering repairs the copy.
			if _, _, err := run(t, false, "", "--config", n.path, "auto", "render"); err != nil {
				t.Fatal(err)
			}
			out, _, _ = run(t, false, "", "--config", n.path, "auto", "check")
			if got := checkRowOf(out, "certificate copies"); got != resOK {
				t.Errorf("after render: %q\n%s", got, out)
			}
		})
	}
}

func TestEnsureRolesRefusesWithoutSecrets(t *testing.T) {
	n := newAutoNode(t, "home", loopbackAddrs)
	editConfig(t, &n, func(c *config.Config) { c.Runtime.Socket = filepath.Join(n.root, "no-engine.sock") })
	_, _, err := run(t, false, "", "--config", n.path, "auto", "ensure-roles")
	if err == nil || !strings.Contains(err.Error(), "no cluster secrets") {
		t.Fatalf("err = %v", err)
	}
}
