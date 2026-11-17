package agent

import (
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

func isConfirmation(err error) bool {
	var ce *ConfirmationRequiredError
	return errors.As(err, &ce)
}

func isRefusal(err error) bool {
	var he *api.Error
	return errors.As(err, &he) && he.Status == http.StatusConflict
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// --- init ----------------------------------------------------------------------

func TestInitRestartNeedsConfirmationThenOrders(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", existingServer)
	a.pg.set(func(p *fakePG) {
		p.prereqs = postgres.Prereqs{Checks: []postgres.Check{
			{Name: "wal_log_hints or data checksums", Fix: postgres.FixRestart, Detail: "neither is enabled"},
			{Name: "replication role", Fix: postgres.FixOnline},
		}}
	})

	mark := w.mark()
	_, err := a.agent().Init(ctx, InitRequest{})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "wal_log_hints") || !strings.Contains(ce.Prompt, "restart") {
		t.Fatalf("want a confirmation naming the restart, got %v", err)
	}
	if ev := w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("init changed something before confirmation: %v", ev)
	}
	if fileExists(a.cfg.ClusterTokenFile) || fileExists(a.cfg.Postgres.ReplicationPasswordFile) {
		t.Fatal("secrets were written before confirmation")
	}
	if a.state().Role != leadership.RoleUninitialized {
		t.Fatal("state changed before confirmation")
	}

	res, err := a.agent().Init(ctx, InitRequest{Confirm: true})
	if err != nil {
		t.Fatalf("init: %v", err)
	}
	ev := w.eventsSince(mark)
	assertOrder(t, ev, "a:pg.applyprereqs", "a:pg.role", "a:synapse.stop", "a:pg.stop", "a:pg.start", "a:state.leader@1", "a:synapse.start")
	if !res.PostgresRestarted || res.Epoch != 1 || len(res.Token) != 64 || !res.SynapseRunning {
		t.Fatalf("result = %+v", res)
	}
	if !strings.Contains(res.JoinCommand, "synha join --peer "+a.addr()+" --token "+res.Token) {
		t.Fatalf("join command = %q", res.JoinCommand)
	}
	for _, f := range []string{a.cfg.ClusterTokenFile, a.cfg.Postgres.ReplicationPasswordFile} {
		fi, err := os.Stat(f)
		if err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("%s: %v %v", f, fi, err)
		}
	}
}

func TestInitRefusals(t *testing.T) {
	tests := []struct {
		name  string
		opts  nodeOpts
		setup func(*node)
		want  string
	}{
		{"unfixable prerequisite", existingServer, func(n *node) {
			n.pg.set(func(p *fakePG) {
				p.prereqs = postgres.Prereqs{Checks: []postgres.Check{{Name: "Synapse database encoding and collation",
					Detail: "database has collation en_US.UTF-8", Fix: postgres.FixNone}}}
			})
		}, "collation"},
		{"wrong restart policy", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, restartPolicy: "unless-stopped"},
			nil, `restart: \"no\"`},
		{"wrong postgres restart policy", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, pgRestartPolicy: "always"},
			nil, `the Postgres container synapse-postgres`},
		{"postgres not running", nodeOpts{synapseRunning: true, pgPrimary: true}, nil, "Postgres must be running"},
		{"already initialised", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true,
			state: &leadership.State{Role: leadership.RoleStandby, Epoch: 3}}, nil, "already has cluster state"},
		{"unusable state file", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, configure: func(c *config.Config) {
			writeFile(t, c.StateDir+"/"+leadership.StateFileName, "garbage", 0o600)
		}}, nil, "cannot be used"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			a := w.addNode("a", tt.opts)
			if tt.setup != nil {
				tt.setup(a)
			}
			before := a.state()
			mark := w.mark()
			_, err := a.agent().Init(ctx, InitRequest{Confirm: true})
			if !isRefusal(err) || !strings.Contains(err.Error(), strings.ReplaceAll(tt.want, `\"`, `"`)) {
				t.Fatalf("want refusal containing %q, got %v", tt.want, err)
			}
			if ev := w.eventsSince(mark); len(ev) != 0 {
				t.Fatalf("a refused init changed something: %v", ev)
			}
			if fileExists(a.cfg.ClusterTokenFile) {
				t.Fatal("a refused init wrote the token")
			}
			if st := a.state(); st.Role != before.Role || st.Epoch != before.Epoch {
				t.Fatalf("state changed: %+v -> %+v", before, st)
			}
		})
	}
}

// --- join ----------------------------------------------------------------------

func initLeader(t *testing.T, w *world) (*node, string) {
	t.Helper()
	a := w.addNode("a", existingServer)
	res, err := a.agent().Init(ctx, InitRequest{})
	if err != nil {
		t.Fatal(err)
	}
	a.mustTick(t)
	return a, res.Token
}

func TestJoinWithWrongTokenChangesNothing(t *testing.T) {
	w := newWorld(t)
	a, _ := initLeader(t, w)
	b := w.addNode("b", nodeOpts{synapseRunning: true, pgEmpty: true})
	mark := w.mark()
	_, err := b.agent().Join(ctx, JoinRequest{Peer: a.addr(), Token: strings.Repeat("0", 64)})
	if !isRefusal(err) || !strings.Contains(err.Error(), "rejected the cluster token") {
		t.Fatalf("err = %v", err)
	}
	if ev := w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("a join with a wrong token changed something: %v", ev)
	}
	if !b.synapseRunning() {
		t.Fatal("Synapse on the joining node was touched")
	}
	for _, f := range []string{b.cfg.ClusterTokenFile, b.cfg.Postgres.ReplicationPasswordFile, NewPeerRegistry(b.cfg.StateDir).Path()} {
		if fileExists(f) {
			t.Fatalf("%s written by a failed join", f)
		}
	}
	if p, _ := a.agent().peerClient(); p != nil {
		t.Fatal("the leader registered a peer with a wrong token")
	}
}

func TestJoinNonEmptyDataDirectory(t *testing.T) {
	w := newWorld(t)
	a, tok := initLeader(t, w)
	// A stopped database of its own; a running one would be a second
	// writable primary before the node is even a member.
	b := w.addNode("b", nodeOpts{pgPrimary: true})
	mark := w.mark()
	_, err := b.agent().Join(ctx, JoinRequest{Peer: a.addr(), Token: tok})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "already contains a database") {
		t.Fatalf("want confirmation for the data directory, got %v", err)
	}
	if ev := w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("join changed something before confirming the overwrite: %v", ev)
	}
	if _, err := b.agent().Join(ctx, JoinRequest{Peer: a.addr(), Token: tok, Overwrite: true}); err != nil {
		t.Fatalf("join with overwrite: %v", err)
	}
	assertOrder(t, w.eventsSince(mark), "a:pg.slot:synha_b", "b:pg.basebackup", "b:pg.start", "b:state.standby@1")
	expectStreaming(t, b, a)
	w.assertNoViolations(t)
}

func TestJoinRefusesANonLeader(t *testing.T) {
	c := newCluster(t)
	n := c.w.addNode("c", emptyServer)
	_, err := n.agent().Join(ctx, JoinRequest{Peer: c.b.addr(), Token: c.b.token(t)})
	if !isRefusal(err) || !strings.Contains(err.Error(), "not leader") {
		t.Fatalf("err = %v", err)
	}
	// A third node cannot join the leader either.
	_, err = n.agent().Join(ctx, JoinRequest{Peer: c.a.addr(), Token: c.a.token(t)})
	if err == nil || !strings.Contains(err.Error(), "already this cluster's standby") {
		t.Fatalf("third node: %v", err)
	}
}

// --- switchover -------------------------------------------------------------------

func TestSwitchoverPreflightFailures(t *testing.T) {
	tests := []struct {
		name  string
		setup func(c *cluster)
		want  string
	}{
		{"standby not streaming", func(c *cluster) { c.b.pg.set(func(p *fakePG) { p.running = false }) }, "not streaming"},
		{"standby too far behind", func(c *cluster) {
			c.b.pg.set(func(p *fakePG) { p.hold = true })
			c.w.write()
			c.w.write()
		}, "bytes behind"},
		{"peer unreachable", func(c *cluster) { c.w.setPartitioned(true) }, "cannot reach the standby"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := newClusterWith(t, nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true,
				configure: func(cfg *config.Config) { cfg.Replication.SwitchoverMaxLagBytes = 0x100 }}, emptyServer)
			c.settle(t)
			tt.setup(c)
			mark := c.w.mark()
			_, err := c.a.agent().Switchover(ctx, SwitchoverRequest{})
			if !isRefusal(err) || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("want refusal containing %q, got %v", tt.want, err)
			}
			if ev := c.w.eventsSince(mark); len(ev) != 0 {
				t.Fatalf("a failed preflight changed something: %v", ev)
			}
			if !c.a.synapseRunning() {
				t.Fatal("Synapse must keep running after a failed preflight")
			}
		})
	}
}

func TestSwitchoverOnlyOnLeader(t *testing.T) {
	c := newCluster(t)
	if _, err := c.b.agent().Switchover(ctx, SwitchoverRequest{}); !isRefusal(err) {
		t.Fatalf("switchover on the standby: %v", err)
	}
}

// --- promote and rejoin -------------------------------------------------------------

func TestPromoteOnLeaderChangesNothing(t *testing.T) {
	c := newCluster(t)
	mark := c.w.mark()
	res, err := c.a.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
	if err != nil || !res.NothingToDo || !strings.Contains(res.Message, "already leader") {
		t.Fatalf("res = %+v, err = %v", res, err)
	}
	if ev := c.w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("promote on the leader changed something: %v", ev)
	}
}

func TestPromoteRefusesWhenPeerAnswersWithAnError(t *testing.T) {
	w := newWorld(t)
	p := &scriptPeer{err: &api.Error{Status: 500, Message: "boom"}}
	a := w.addNode("a", scripted(nodeOpts{pgRunning: true}, leadership.RoleStandby, 1, p))
	mark := w.mark()
	_, err := a.agent().Promote(ctx, PromoteRequest{ConfirmOldLeaderDown: true})
	if !isRefusal(err) || !strings.Contains(err.Error(), "it is up") {
		t.Fatalf("err = %v", err)
	}
	if ev := w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("changed: %v", ev)
	}
}

func TestPromoteFencesAPeerWithAWritableDatabase(t *testing.T) {
	// A peer that is not leader but has a writable database is demoted too.
	w := newWorld(t)
	p := &scriptPeer{state: api.NodeState{NodeID: "b", Role: "standby", Epoch: 1, PostgresRunning: true, PostgresWritable: true,
		ProtocolVersion: api.ProtocolVersion}}
	p.onDemote = func(api.DemoteRequest) (api.NodeState, error) {
		return api.NodeState{NodeID: "b", Role: "standby", Epoch: 2}, nil
	}
	a := w.addNode("a", scripted(nodeOpts{pgRunning: true}, leadership.RoleStandby, 1, p))
	a.pg.set(func(p *fakePG) { p.writes = []int{1} })
	if _, err := a.agent().Promote(ctx, PromoteRequest{}); !isConfirmation(err) || len(p.demotes) != 0 {
		t.Fatalf("promote without confirmation: %v, demotes %v", err, p.demotes)
	}
	if _, err := a.agent().Promote(ctx, PromoteRequest{Confirm: true}); err != nil {
		t.Fatalf("promote: %v", err)
	}
	if len(p.demotes) != 1 || p.demotes[0].Epoch != 2 {
		t.Fatalf("demotes = %+v", p.demotes)
	}
}

func TestRejoinRefusals(t *testing.T) {
	t.Run("no leader reachable", func(t *testing.T) {
		c := newCluster(t)
		c.a.kill()
		c.settle(t)
		mark := c.w.mark()
		_, err := c.b.agent().Rejoin(ctx, RejoinRequest{Confirm: true})
		if !isRefusal(err) || !strings.Contains(err.Error(), "nothing was changed") {
			t.Fatalf("err = %v", err)
		}
		if ev := c.w.eventsSince(mark); len(ev) != 0 {
			t.Fatalf("a refused rejoin changed something: %v", ev)
		}
	})
	t.Run("peer not leader", func(t *testing.T) {
		c := newCluster(t)
		if _, err := c.a.agent().Rejoin(ctx, RejoinRequest{Confirm: true}); !isRefusal(err) {
			t.Fatalf("rejoin on the leader: %v", err)
		}
	})
	t.Run("needs confirmation and says what is discarded", func(t *testing.T) {
		c := newCluster(t)
		mark := c.w.mark()
		_, err := c.b.agent().Rejoin(ctx, RejoinRequest{})
		var ce *ConfirmationRequiredError
		if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "discarded") {
			t.Fatalf("err = %v", err)
		}
		if ev := c.w.eventsSince(mark); len(ev) != 0 {
			t.Fatalf("changed: %v", ev)
		}
		// Rejoining a healthy standby is allowed and reports the method.
		c.b.pg.set(func(p *fakePG) { p.rewindFails = true })
		res, err := c.b.agent().Rejoin(ctx, RejoinRequest{Confirm: true})
		if err != nil || res.Method != "base backup" {
			t.Fatalf("res = %+v, err = %v", res, err)
		}
	})
}

// --- control API ------------------------------------------------------------------

func TestControlHandler(t *testing.T) {
	c := newCluster(t)
	h := c.b.agent().ControlHandler()
	do := func(method, path, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
		return rec
	}
	rec := do(http.MethodGet, RouteStatus, "")
	var rep StatusReport
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &rep) != nil || rep.Node.NodeID != "b" {
		t.Fatalf("status: %d %s", rec.Code, rec.Body)
	}
	rec = do(http.MethodPost, RouteRejoin, `{}`)
	if rec.Code != StatusConfirmationRequired || !strings.Contains(rec.Body.String(), "discarded") {
		t.Fatalf("rejoin without confirm: %d %s", rec.Code, rec.Body)
	}
	rec = do(http.MethodPost, RouteInit, `{}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("init on a member: %d %s", rec.Code, rec.Body)
	}
	rec = do(http.MethodPost, RoutePromote, `{"bogus": true}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown field: %d %s", rec.Code, rec.Body)
	}
	rec = do(http.MethodGet, RoutePromote, "")
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET on an operation: %d", rec.Code)
	}
}

func TestPeerRegistry(t *testing.T) {
	dir := t.TempDir()
	r := NewPeerRegistry(dir)
	if p, err := r.Load(); p != nil || err != nil {
		t.Fatalf("missing file: %v %v", p, err)
	}
	want := PeerInfo{NodeID: "b", APIAddress: "10.0.0.2:7480", PostgresAddress: "10.0.0.2:5432", SyncTarget: "10.0.0.2:2222",
		SyncPublicKey: "ssh-ed25519 AAAA k", SyncHostKey: "ssh-ed25519 BBBB"}
	if err := r.Save(want); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(r.Path())
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode: %v %v", fi, err)
	}
	got, err := r.Load()
	if err != nil || got.NodeID != "b" || got.SyncHostKey != want.SyncHostKey || got.Version != peerSchemaVersion {
		t.Fatalf("load: %+v %v", got, err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("temporary files left: %v", entries)
	}
	writeFile(t, r.Path(), "{", 0o600)
	if _, err := r.Load(); err == nil {
		t.Fatal("corrupt registry should be an error")
	}
}

func TestCompleteHost(t *testing.T) {
	for in, want := range map[string]string{
		":7480":          "10.1.1.1:7480",
		"0.0.0.0:7480":   "10.1.1.1:7480",
		"[::]:7480":      "10.1.1.1:7480",
		"10.0.0.9:7480":  "10.0.0.9:7480",
		"node-b:5432":    "node-b:5432",
		"":               "",
		"not an address": "not an address",
	} {
		if got := completeHost(in, "10.1.1.1"); got != want {
			t.Errorf("completeHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestKnownHostsLine(t *testing.T) {
	got, err := knownHostsLine("10.0.0.2:2222", "ssh-ed25519 AAAAC3 root@sidecar")
	if err != nil || got != "[10.0.0.2]:2222 ssh-ed25519 AAAAC3" {
		t.Fatalf("got %q, %v", got, err)
	}
	if got, _ := knownHostsLine("h:22", "ssh-ed25519 K"); got != "h ssh-ed25519 K" {
		t.Fatalf("port 22: %q", got)
	}
	if _, err := knownHostsLine("h:22", "junk"); err == nil {
		t.Fatal("want error for a malformed key")
	}
}

// wildcard makes the node bind every interface, as inside a container,
// advertising its real address only when advertise is set.
func wildcard(advertise bool) func(*config.Config) {
	return func(c *config.Config) {
		_, port, _ := net.SplitHostPort(c.Listen.Peer)
		if advertise {
			c.Listen.Advertise = c.Listen.Peer
		}
		c.Listen.Peer = "0.0.0.0:" + port
	}
}

func TestWildcardListenPeer(t *testing.T) {
	t.Run("advertise is what the peer is told", func(t *testing.T) {
		c := newClusterWith(t, nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, configure: wildcard(true)},
			nodeOpts{pgEmpty: true, configure: wildcard(true)})
		_, info := c.a.agent().peerClient()
		if info == nil || info.APIAddress != c.b.addr() {
			t.Fatalf("leader registered %+v, want API address %s", info, c.b.addr())
		}
		if hasWarning(c.a, wAdvertise) || hasWarning(c.b, wAdvertise) {
			t.Fatal("no advertise warning expected when listen.advertise is set")
		}
		// The registered address works: a switchover reaches the standby.
		c.settle(t)
		if _, err := c.a.agent().Switchover(ctx, SwitchoverRequest{}); err != nil {
			t.Fatalf("switchover: %v", err)
		}
	})
	t.Run("without advertise the leader uses the address the join came from", func(t *testing.T) {
		c := newClusterWith(t, existingServer, nodeOpts{pgEmpty: true, configure: wildcard(false)})
		_, info := c.a.agent().peerClient()
		if info == nil || info.APIAddress != c.b.addr() {
			t.Fatalf("leader registered %+v, want %s", info, c.b.addr())
		}
		if !strings.Contains(warningText(c.b, wAdvertise), "listen.advertise") {
			t.Fatal("no warning about the missing listen.advertise")
		}
	})
	t.Run("init's join command", func(t *testing.T) {
		for _, adv := range []bool{true, false} {
			w := newWorld(t)
			a := w.addNode("a", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, configure: wildcard(adv)})
			res, err := a.agent().Init(ctx, InitRequest{})
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case strings.Contains(res.JoinCommand, "0.0.0.0"):
				t.Fatalf("join command names a wildcard: %s", res.JoinCommand)
			case adv && !strings.Contains(res.JoinCommand, "--peer "+a.addr()):
				t.Fatalf("join command = %s, want %s", res.JoinCommand, a.addr())
			case !adv && (!strings.Contains(res.JoinCommand, "<this node's private address>") || len(res.Warnings) == 0):
				t.Fatalf("join command = %s, warnings %v", res.JoinCommand, res.Warnings)
			}
		}
	})
}
