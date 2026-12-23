package agent

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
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
	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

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

// enrolIssuer is a running issuing node: its configuration, where its TLS
// enrolment endpoint listens and the pin of its CA.
type enrolIssuer struct {
	cfg  config.Config
	peer string
	pin  string
}

// serveEnrol serves h over TLS with cfg's cluster certificate and the CA
// after it, as the agent does on the peer API port. It uses its own listener
// rather than httptest's StartTLS because that adds a default certificate,
// which wins over GetCertificate when the client sends no server name.
func serveEnrol(t *testing.T, cfg config.Config, h http.Handler) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h, TLSConfig: EnrolTLSConfig(cfg.Auto.Dir), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(tls.NewListener(ln, srv.TLSConfig)) }()
	t.Cleanup(func() { _ = srv.Close() })
	return ln.Addr().String()
}

// newIssuer initialises the first data node and starts its enrolment endpoint.
func newIssuer(t *testing.T) *enrolIssuer {
	t.Helper()
	cfg := autoNodeConfig(t, "home")
	if err := auto.Init(cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := auto.WriteSecretFile(cfg.ClusterTokenFile, "tok"); err != nil {
		t.Fatal(err)
	}
	ca, err := os.ReadFile(auto.Path(cfg.Auto.Dir, auto.FileCACert))
	if err != nil {
		t.Fatal(err)
	}
	pin, err := pki.CAPin(ca)
	if err != nil {
		t.Fatal(err)
	}
	return &enrolIssuer{cfg: cfg, peer: serveEnrol(t, cfg, EnrolHandler(cfg, nil)), pin: pin}
}

// token mints a join token for node.
func (is *enrolIssuer) token(t *testing.T, node string) string {
	t.Helper()
	tok, _, err := auto.MintJoinToken(is.cfg, node, time.Hour, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestEnrollSecondDataNode(t *testing.T) {
	is := newIssuer(t)
	second := autoNodeConfig(t, "vps")
	res, err := EnrollWithPeer(context.Background(), second, is.peer, is.pin, is.token(t, "vps"))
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
	s, _ := auto.LoadSecrets(is.cfg.Auto.Dir)
	if rt.Secrets != s {
		t.Fatal("secrets differ")
	}
	if tok, _ := auto.ReadSecretFile(second.ClusterTokenFile); tok != "tok" {
		t.Fatalf("cluster token file = %q", tok)
	}
	// The etcd token travelled with the bundle.
	want, _ := auto.LoadEtcdState(is.cfg.Auto.Dir)
	if got, _ := auto.LoadEtcdState(second.Auto.Dir); got.Token == "" || got.Token != want.Token {
		t.Errorf("etcd token = %q, want %q", got.Token, want.Token)
	}

	// The issuing node registered the joiner as its peer and authorized its key.
	if p, err := NewPeerRegistry(is.cfg.StateDir).Load(); err != nil || p == nil || p.NodeID != "vps" || p.APIAddress != "100.64.0.2:7480" ||
		p.SyncPublicKey == "" || p.SyncHostKey == "" {
		t.Fatalf("issuer registry = %+v, %v", p, err)
	}
	if ak, _ := os.ReadFile(is.cfg.Sync.AuthorizedKeysFile); !strings.Contains(string(ak), "ssh-ed25519") {
		t.Fatalf("issuer authorized_keys = %q", ak)
	}
	// The enrolment is recorded and the token is spent.
	st, _ := auto.LoadEnrolment(is.cfg.Auto.Dir)
	if _, ok := st.LastEnrolment("vps"); !ok || len(st.Tokens) != 0 {
		t.Errorf("issuer enrolment state = %+v", st)
	}
	// And the joiner registered the issuer, pinned its host key and has a key of its own.
	p, err := NewPeerRegistry(second.StateDir).Load()
	if err != nil || p == nil || p.NodeID != "home" || p.APIAddress != is.peer || p.PostgresAddress != "100.64.0.1:5432" ||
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
	is := newIssuer(t)
	w := autoNodeConfig(t, "witness")
	res, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, is.token(t, "witness"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Role != config.RoleWitness || len(res.Notes) != 0 {
		t.Errorf("result = %+v", res)
	}
	if _, err := os.Stat(auto.Path(w.Auto.Dir, auto.FileSecrets)); err == nil {
		t.Fatal("the witness received secrets")
	}
	if _, err := os.Stat(w.ClusterTokenFile); err == nil {
		t.Fatal("the witness has a cluster token file")
	}
	if _, err := auto.LoadRuntime(w.Auto.Dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(w.StateDir + "/" + PeerFileName); err == nil {
		t.Fatal("the witness has a peer registry")
	}
	if st, _ := auto.LoadEtcdState(w.Auto.Dir); st.Token == "" {
		t.Error("the witness has no etcd token")
	}
}

func TestEnrollWitnessRemovesClusterToken(t *testing.T) {
	is := newIssuer(t)
	w := autoNodeConfig(t, "witness")
	if err := auto.WriteSecretFile(w.ClusterTokenFile, "left-over"); err != nil {
		t.Fatal(err)
	}
	res, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, is.token(t, "witness"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(w.ClusterTokenFile); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the cluster token file is still there: %v", err)
	}
	if len(res.Notes) != 1 || !strings.Contains(res.Notes[0], "Removed") {
		t.Errorf("notes = %v", res.Notes)
	}
}

func TestEnrollTokenCannotBeReused(t *testing.T) {
	is := newIssuer(t)
	tok := is.token(t, "vps")
	if _, err := EnrollWithPeer(context.Background(), autoNodeConfig(t, "vps"), is.peer, is.pin, tok); err != nil {
		t.Fatal(err)
	}
	again := autoNodeConfig(t, "vps")
	_, err := EnrollWithPeer(context.Background(), again, is.peer, is.pin, tok)
	if err == nil || !strings.Contains(err.Error(), "refused") || !strings.Contains(err.Error(), "allow-enroll") {
		t.Fatalf("reuse: %v", err)
	}
	if _, err := os.Stat(again.Auto.Dir); err == nil {
		t.Fatal("a refused enrolment wrote files")
	}
}

func TestEnrollTokenIsBoundToItsNode(t *testing.T) {
	is := newIssuer(t)
	witnessTok := is.token(t, "witness")
	vps := autoNodeConfig(t, "vps")
	_, err := EnrollWithPeer(context.Background(), vps, is.peer, is.pin, witnessTok)
	if err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("the witness's token enrolled vps: %v", err)
	}
	if _, err := os.Stat(vps.Auto.Dir); err == nil {
		t.Fatal("a refused enrolment wrote files")
	}
	// A refused attempt does not spend the witness's token.
	if _, err := EnrollWithPeer(context.Background(), autoNodeConfig(t, "witness"), is.peer, is.pin, witnessTok); err != nil {
		t.Fatalf("the witness's own token after a refused use: %v", err)
	}
}

func TestEnrollWrongTokenAndMalformedToken(t *testing.T) {
	is := newIssuer(t)
	good := is.token(t, "vps")
	w := autoNodeConfig(t, "vps")
	wrong := good[:9] + strings.Repeat("0", 32)
	if _, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, wrong); err == nil || !strings.Contains(err.Error(), "refused") {
		t.Fatalf("wrong secret: %v", err)
	}
	if _, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, "tok"); err == nil || !strings.Contains(err.Error(), "join token has the form") {
		t.Fatalf("malformed token: %v", err)
	}
	if _, err := os.Stat(w.Auto.Dir); err == nil {
		t.Fatal("a refused enrolment wrote files")
	}
}

func TestEnrollWrongPinWritesNothing(t *testing.T) {
	is := newIssuer(t)
	other, err := pki.NewCA("other", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	wrongPin, _ := pki.CAPin(other.CertPEM)
	tok := is.token(t, "vps")
	w := autoNodeConfig(t, "vps")
	_, err = EnrollWithPeer(context.Background(), w, is.peer, wrongPin, tok)
	if err == nil || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("wrong pin: %v", err)
	}
	if _, err := os.Stat(w.Auto.Dir); err == nil {
		t.Fatal("the auto directory exists")
	}
	if _, err := os.Stat(w.StateDir); err == nil {
		t.Fatal("the state directory exists")
	}
	// The token was never presented: it still works with the right pin.
	if st, _ := auto.LoadEnrolment(is.cfg.Auto.Dir); len(st.Tokens) != 1 || len(st.Enrolled) != 0 {
		t.Fatalf("issuer state after a wrong-pin attempt = %+v", st)
	}
	if _, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, tok); err != nil {
		t.Fatalf("right pin: %v", err)
	}
	// A malformed pin is refused up front.
	if _, err := EnrollWithPeer(context.Background(), autoNodeConfig(t, "witness"), is.peer, "nope", is.token(t, "witness")); err == nil {
		t.Fatal("a malformed pin was accepted")
	}
}

func TestEnrollSettingsMismatchIsRefusedBeforeTheTokenIsUsed(t *testing.T) {
	is := newIssuer(t)
	tok := is.token(t, "vps")
	w := autoNodeConfig(t, "vps")
	w.Auto.Patroni.TTL = 45 * time.Second
	_, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, tok)
	if err == nil || !strings.Contains(err.Error(), "auto.patroni.ttl") || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("ttl mismatch: %v", err)
	}
	if _, err := os.Stat(w.Auto.Dir); err == nil {
		t.Fatal("a refused enrolment wrote files")
	}
	if st, _ := auto.LoadEnrolment(is.cfg.Auto.Dir); len(st.Tokens) != 1 || len(st.Enrolled) != 0 {
		t.Fatalf("the token was used: %+v", st)
	}

	// Members that differ are refused the same way.
	w.Auto.Patroni.TTL = is.cfg.Auto.Patroni.TTL
	w.Auto.Members[1].Address = "100.64.9.9"
	if _, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, tok); err == nil || !strings.Contains(err.Error(), "auto.members.vps") {
		t.Fatalf("members mismatch: %v", err)
	}

	// Per-node settings do not matter, and the same token works after the fix.
	w = autoNodeConfig(t, "vps")
	w.Auto.Patroni.RESTPort = 9999
	w.Auto.Patroni.PollInterval = 3 * time.Second
	if _, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, tok); err != nil {
		t.Fatalf("the same token after fixing the settings: %v", err)
	}
}

func TestEnrollRefusesOtherClusterAndNonIssuer(t *testing.T) {
	is := newIssuer(t)
	w := autoNodeConfig(t, "vps")
	w.Auto.Cluster = "another"
	if _, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, is.token(t, "vps")); err == nil ||
		!strings.Contains(err.Error(), "cluster") || !strings.Contains(err.Error(), "nothing was changed") {
		t.Fatalf("other cluster: %v", err)
	}

	// A member that holds no CA key answers hello with issuer false.
	member := autoNodeConfig(t, "vps")
	if _, err := EnrollWithPeer(context.Background(), member, is.peer, is.pin, is.token(t, "vps")); err != nil {
		t.Fatal(err)
	}
	peer := serveEnrol(t, member, EnrolHandler(member, nil))
	joiner := autoNodeConfig(t, "witness")
	if _, err := EnrollWithPeer(context.Background(), joiner, peer, is.pin, is.token(t, "witness")); err == nil ||
		!strings.Contains(err.Error(), "not the issuing node") {
		t.Fatalf("non-issuer: %v", err)
	}
}

func TestEnrollRefusesWrongModeAndUnlistedNode(t *testing.T) {
	is := newIssuer(t)
	tok := is.token(t, "vps")
	w := autoNodeConfig(t, "vps")
	w.Mode = config.ModeManual
	if _, err := EnrollWithPeer(context.Background(), w, is.peer, is.pin, tok); err == nil || !strings.Contains(err.Error(), "mode") {
		t.Fatalf("manual mode: %v", err)
	}
	stranger := autoNodeConfig(t, "vps")
	stranger.NodeID = "stranger"
	if _, err := EnrollWithPeer(context.Background(), stranger, is.peer, is.pin, tok); err == nil || !strings.Contains(err.Error(), "not listed") {
		t.Fatalf("stranger: %v", err)
	}
}

func TestEnrolHelloNeedsToken(t *testing.T) {
	is := newIssuer(t)
	for _, tok := range []string{"", "0123abcd." + strings.Repeat("0", 32)} {
		c, err := api.NewEnrolClient(is.peer, is.pin, tok, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		var he *api.Error
		if _, err := c.Hello(context.Background()); !errors.As(err, &he) || he.Status != http.StatusUnauthorized {
			t.Fatalf("hello with token %q: %v, want 401", tok, err)
		}
	}
	c, err := api.NewEnrolClient(is.peer, is.pin, is.token(t, "witness"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	h, err := c.Hello(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want, _ := auto.ClusterSettings(is.cfg)
	if h.NodeID != "home" || h.Cluster != is.cfg.Auto.Cluster || !h.Issuer || h.ProtocolVersion != api.ProtocolVersion {
		t.Errorf("hello = %+v", h)
	}
	if d := auto.DiffSettings(want, h.Settings, "here", "there"); len(d) != 0 {
		t.Errorf("hello settings differ: %v", d)
	}
}

func TestEnrolServerRequiresToken(t *testing.T) {
	is := newIssuer(t)
	hc := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}} //nolint:gosec // the test checks the status only
	resp, err := hc.Post("https://"+is.peer+api.RouteEnroll, "application/json", strings.NewReader(`{"node_id":"witness"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	resp2, err := hc.Get("https://" + is.peer + "/v1/state")
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusNotFound {
		t.Errorf("the TLS handler serves %s: status %d", "/v1/state", resp2.StatusCode)
	}
}

func TestPlainEnrolIsExplainedNotServed(t *testing.T) {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, api.RouteEnroll, strings.NewReader("{}"))
	(*Agent)(nil).serveEnroll(rec, req)
	if rec.Code != http.StatusUpgradeRequired || !strings.Contains(rec.Body.String(), "--ca-hash") {
		t.Fatalf("plain enrolment: %d %s", rec.Code, rec.Body)
	}
}

func TestEnrollerRefusals(t *testing.T) {
	is := newIssuer(t)
	log := slog.New(slog.DiscardHandler)
	settings, err := auto.ClusterSettings(is.cfg)
	if err != nil {
		t.Fatal(err)
	}
	req := func(node string) api.EnrollRequest {
		return api.EnrollRequest{NodeID: node, ProtocolVersion: api.ProtocolVersion, Settings: settings}
	}

	// A node that holds no CA key does not issue.
	e := &enroller{cfg: autoNodeConfig(t, "vps"), now: time.Now, log: log}
	if _, err := e.enroll(context.Background(), req("witness"), "x", ""); err == nil || !strings.Contains(err.Error(), "no cluster CA key") {
		t.Fatalf("no CA key: %v", err)
	}
	// Manual mode does not enroll.
	m := is.cfg
	m.Mode = config.ModeManual
	e = &enroller{cfg: m, now: time.Now, log: log}
	if _, err := e.enroll(context.Background(), req("witness"), "x", ""); err == nil || !strings.Contains(err.Error(), "mode") {
		t.Fatalf("manual mode: %v", err)
	}
	e = &enroller{cfg: is.cfg, now: time.Now, log: log}
	// A data member must give its addresses.
	if _, err := e.enroll(context.Background(), req("vps"), "x", ""); err == nil {
		t.Fatal("a data member without addresses was enrolled")
	}
	// A node that is not listed: no token can be minted for it, so it is
	// refused like any bad token, which tells the caller nothing about
	// which node IDs exist.
	if _, err := e.enroll(context.Background(), req("stranger"), "x", ""); !errors.Is(err, auto.ErrBadJoinToken) {
		t.Fatalf("stranger: %v", err)
	}
	// This node's own ID, a missing ID and another protocol version.
	if _, err := e.enroll(context.Background(), req("home"), "x", ""); err == nil {
		t.Fatal("the issuer enrolled itself")
	}
	if _, err := e.enroll(context.Background(), req(""), "x", ""); err == nil {
		t.Fatal("an empty node ID was enrolled")
	}
	bad := req("witness")
	bad.ProtocolVersion++
	wtok, _, err := auto.MintJoinToken(is.cfg, "witness", time.Hour, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.enroll(context.Background(), bad, wtok, ""); err == nil || !strings.Contains(err.Error(), "protocol") {
		t.Fatalf("protocol: %v", err)
	}
	// A bad token is the one error for everything else.
	if _, err := e.enroll(context.Background(), req("witness"), "x", ""); !errors.Is(err, auto.ErrBadJoinToken) {
		t.Fatalf("bad token: %v", err)
	}
}
