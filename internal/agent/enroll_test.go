package agent

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

type stateOnly struct{ id string }

func (s stateOnly) State(context.Context) (api.NodeState, error) {
	return api.NodeState{NodeID: s.id, ProtocolVersion: api.ProtocolVersion}, nil
}

func (stateOnly) Demote(context.Context, api.DemoteRequest) (api.NodeState, error) {
	return api.NodeState{}, nil
}

func autoNodeConfig(t *testing.T, node string) config.Config {
	t.Helper()
	root := t.TempDir()
	c := config.Default()
	c.NodeID, c.Mode = node, config.ModeAuto
	if node == "witness" {
		c.Mode = config.ModeWitness
	}
	c.Auto.Members = []config.Member{
		{NodeID: "home", Address: "100.64.0.1", Role: config.RoleData},
		{NodeID: "vps", Address: "100.64.0.2", Role: config.RoleData},
		{NodeID: "witness", Address: "100.64.0.3", Role: config.RoleWitness},
	}
	for _, m := range c.Auto.Members {
		if m.NodeID == node {
			c.PrivateAddress = m.Address
			c.Listen.Advertise = m.Address + ":7480"
			c.Postgres.AdvertiseAddress = m.Address + ":5432"
			c.Sync.AdvertiseAddress = m.Address + ":2222"
		}
	}
	c.Auto.Dir = filepath.Join(root, "auto")
	c.StateDir = filepath.Join(root, "state")
	c.ClusterTokenFile = filepath.Join(root, "token")
	c.Postgres.ReplicationPasswordFile = filepath.Join(root, "repl")
	c.Postgres.Superuser = "synapse"
	c.Listen.Peer = "0.0.0.0:7480"
	c.Synapse.StopTimeout = 5 * time.Second
	c.Sync.Root = filepath.Join(root, "data")
	c.Sync.KeyFile = filepath.Join(root, "keys", "sync_ed25519")
	c.Sync.HostKeyFile = filepath.Join(root, "host.pub")
	c.Sync.AuthorizedKeysFile = filepath.Join(root, "authorized_keys")
	c.Sync.KnownHostsFile = filepath.Join(root, "known_hosts")
	c.Peer.Timeout = 5 * time.Second
	if err := os.MkdirAll(c.Sync.Root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.Sync.HostKeyFile, []byte("ssh-ed25519 AAAAhost"+node+" root@sidecar\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("config for %s: %v", node, err)
	}
	return c
}

// issuer starts the first node's enrolment endpoint.
func issuer(t *testing.T) (cfg config.Config, url string, peers *[]PeerInfo) {
	t.Helper()
	cfg = autoNodeConfig(t, "home")
	now := time.Now()
	if err := auto.Init(cfg, now); err != nil {
		t.Fatal(err)
	}
	var saved []PeerInfo
	e := &enroller{
		cfg: cfg, now: func() time.Time { return now }, log: slog.New(slog.DiscardHandler),
		creds: NewFileCredentials(cfg), registry: NewPeerRegistry(cfg.StateDir),
		token:   func() string { return "tok" },
		setPeer: func(_ string, info PeerInfo) { saved = append(saved, info) },
	}
	srv := api.NewPeerHandler("tok", stateOnly{"home"})
	srv.Handle("POST "+api.RouteEnroll, http.HandlerFunc(e.serve))
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return cfg, ts.URL, &saved
}

func TestEnrollSecondDataNode(t *testing.T) {
	first, url, peers := issuer(t)
	second := autoNodeConfig(t, "vps")
	res, err := EnrollWithPeer(context.Background(), second, url, "tok")
	if err != nil {
		t.Fatal(err)
	}
	if res.Issuer != "home" || res.Role != config.RoleData {
		t.Fatalf("result = %+v", res)
	}
	rt, err := auto.LoadRuntime(second.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	s, _ := auto.LoadSecrets(first.Auto.Dir)
	if rt.Secrets != s {
		t.Fatal("secrets differ")
	}
	if tok, _ := auto.ReadSecretFile(second.ClusterTokenFile); tok != "tok" {
		t.Fatalf("token file = %q", tok)
	}

	// The issuing node registered the joiner as its peer and authorized its key.
	if len(*peers) != 1 || (*peers)[0].NodeID != "vps" || (*peers)[0].APIAddress != "100.64.0.2:7480" {
		t.Fatalf("issuer peers = %+v", *peers)
	}
	if p, err := NewPeerRegistry(first.StateDir).Load(); err != nil || p == nil || p.NodeID != "vps" || p.SyncPublicKey == "" || p.SyncHostKey == "" {
		t.Fatalf("issuer registry = %+v, %v", p, err)
	}
	if ak, _ := os.ReadFile(first.Sync.AuthorizedKeysFile); !strings.Contains(string(ak), "ssh-ed25519") {
		t.Fatalf("issuer authorized_keys = %q", ak)
	}
	// And the joiner registered the issuer, pinned its host key and has a key of its own.
	p, err := NewPeerRegistry(second.StateDir).Load()
	if err != nil || p == nil || p.NodeID != "home" || p.APIAddress != url || p.PostgresAddress != "100.64.0.1:5432" ||
		p.SyncTarget != "100.64.0.1:2222" || p.SyncPublicKey == "" || !strings.Contains(p.SyncHostKey, "AAAAhosthome") {
		t.Fatalf("joiner registry = %+v, %v", p, err)
	}
	if kh, _ := os.ReadFile(second.Sync.KnownHostsFile); !strings.Contains(string(kh), "100.64.0.1") {
		t.Fatalf("known_hosts = %q", kh)
	}
	if _, err := os.Stat(second.Sync.KeyFile + ".pub"); err != nil {
		t.Fatal(err)
	}
}

func TestEnrollWitness(t *testing.T) {
	_, url, peers := issuer(t)
	w := autoNodeConfig(t, "witness")
	if _, err := EnrollWithPeer(context.Background(), w, url, "tok"); err != nil {
		t.Fatal(err)
	}
	if len(*peers) != 0 {
		t.Fatal("a witness was registered as a sync peer")
	}
	if _, err := os.Stat(auto.Path(w.Auto.Dir, auto.FileSecrets)); err == nil {
		t.Fatal("the witness received secrets")
	}
	if _, err := auto.LoadRuntime(w.Auto.Dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(w.StateDir + "/" + PeerFileName); err == nil {
		t.Fatal("the witness has a peer registry")
	}
}

func TestEnrollRefusals(t *testing.T) {
	first, url, _ := issuer(t)

	// Wrong token: nothing is written.
	w := autoNodeConfig(t, "witness")
	if _, err := EnrollWithPeer(context.Background(), w, url, "wrong"); err == nil || !strings.Contains(err.Error(), "rejected the cluster token") {
		t.Fatalf("wrong token: %v", err)
	}
	if _, err := os.Stat(w.Auto.Dir); err == nil {
		t.Fatal("a refused enrolment wrote files")
	}

	// A node that is not listed on the issuing node.
	stranger := autoNodeConfig(t, "witness")
	stranger.NodeID = "stranger"
	stranger.Auto.Members[2].NodeID = "stranger"
	if _, err := EnrollWithPeer(context.Background(), stranger, url, "tok"); err == nil || !strings.Contains(err.Error(), "not listed") {
		t.Fatalf("stranger: %v", err)
	}

	// A node that holds no CA key does not issue.
	e := &enroller{cfg: autoNodeConfig(t, "vps"), now: time.Now, log: slog.New(slog.DiscardHandler)}
	if _, err := e.enroll(context.Background(), api.EnrollRequest{NodeID: "witness", ProtocolVersion: api.ProtocolVersion}); err == nil ||
		!strings.Contains(err.Error(), "no cluster CA key") {
		t.Fatalf("no CA key: %v", err)
	}
	// Manual mode does not enroll.
	m := first
	m.Mode = config.ModeManual
	e = &enroller{cfg: m, now: time.Now, log: slog.New(slog.DiscardHandler)}
	if _, err := e.enroll(context.Background(), api.EnrollRequest{NodeID: "witness", ProtocolVersion: api.ProtocolVersion}); err == nil ||
		!strings.Contains(err.Error(), "mode") {
		t.Fatalf("manual mode: %v", err)
	}
	// A data member must give its addresses.
	e = &enroller{cfg: first, now: time.Now, log: slog.New(slog.DiscardHandler)}
	if _, err := e.enroll(context.Background(), api.EnrollRequest{NodeID: "vps", ProtocolVersion: api.ProtocolVersion}); err == nil {
		t.Fatal("a data member without addresses was enrolled")
	}
}

func TestEnrollRequiresToken(t *testing.T) {
	_, url, _ := issuer(t)
	resp, err := http.Post(url+api.RouteEnroll, "application/json", strings.NewReader(`{"node_id":"witness"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}
