package agent

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// enroller is the issuing node's side of enrolment: it hands out cluster
// material and, for the other data node, records it as this node's peer the
// way manual mode's join does. Enrolment runs over TLS on the peer API port
// (api.TLSSplitter) and needs the member's one-time join token.
type enroller struct {
	cfg      config.Config
	now      func() time.Time
	log      *slog.Logger
	creds    Credentials
	registry *PeerRegistry
	// token is the current cluster token.
	token func() string
	// setPeer makes info the registered peer (Agent.setCluster).
	setPeer func(token string, info PeerInfo)
}

func (a *Agent) enroller() *enroller {
	return &enroller{
		cfg: a.cfg, now: a.now, log: a.log, creds: a.creds, registry: a.registry,
		token: func() string {
			a.mu.Lock()
			defer a.mu.Unlock()
			return a.token
		},
		setPeer: func(token string, info PeerInfo) { a.setCluster(token, &info) },
	}
}

// serveEnroll is POST /v1/auto/enroll on the plain peer API. Enrolment moved
// to TLS, so it only explains that.
func (a *Agent) serveEnroll(w http.ResponseWriter, r *http.Request) {
	if r.TLS == nil {
		api.WriteError(w, http.StatusUpgradeRequired, "enrolment runs over TLS with the cluster CA pinned: "+
			"run `synha auto join` or `synha witness init` with --ca-hash, from the same synha version as this node")
		return
	}
	a.enroller().serve(w, r)
}

// peerHandler is the agent's peer API. On a data node in automatic mode it
// also serves enrolment over TLS on the same port.
type peerHandler struct{ a *Agent }

func (h peerHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.a.peerSrv.Load().ServeHTTP(w, r)
}

// TLSSplit implements api.TLSSplitter.
func (h peerHandler) TLSSplit() (*tls.Config, http.Handler) {
	if h.a.am == nil || h.a.am.witness {
		return nil, nil
	}
	return enrolTLSConfig(h.a.cfg.Auto.Dir), h.a.enrolTLSHandler()
}

// enrolTLSHandler serves the hello and enrolment routes. Everything else is
// not found: the token-protected peer API stays on plain HTTP.
func (a *Agent) enrolTLSHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+api.RouteHello, func(w http.ResponseWriter, r *http.Request) { serveHello(w, r, a.cfg, a.now()) })
	mux.HandleFunc("POST "+api.RouteEnroll, func(w http.ResponseWriter, r *http.Request) {
		a.enroller().serve(w, r)
	})
	return mux
}

// EnrolHandler returns the issuing node's TLS enrolment handler (hello and
// enrol routes) for cfg outside a running agent, for tests and tools. Serve
// it with EnrolTLSConfig. A data member that enrolls is recorded as this
// node's peer in its state directory, as the agent would.
func EnrolHandler(cfg config.Config, log *slog.Logger) http.Handler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	e := &enroller{
		cfg: cfg, now: time.Now, log: log, creds: NewFileCredentials(cfg), registry: NewPeerRegistry(cfg.StateDir),
		token: func() string {
			tok, _ := auto.ReadSecretFile(cfg.ClusterTokenFile)
			return tok
		},
		setPeer: func(string, PeerInfo) {},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+api.RouteHello, func(w http.ResponseWriter, r *http.Request) { serveHello(w, r, cfg, time.Now()) })
	mux.HandleFunc("POST "+api.RouteEnroll, e.serve)
	return mux
}

// EnrolTLSConfig is the server TLS configuration enrolment uses: this
// node's certificate and the CA certificate from dir.
func EnrolTLSConfig(dir string) *tls.Config { return enrolTLSConfig(dir) }

// serveHello answers the hello route. A node that is not the issuing node
// says only that, with its node ID and cluster name. The issuing node shows
// its cluster settings (members, addresses, ports, timings) only to a caller
// with a pending join token, which the joining node sends after the TLS
// handshake has checked the issuer against the CA pin.
func serveHello(w http.ResponseWriter, r *http.Request, cfg config.Config, now time.Time) {
	if cfg.Mode != config.ModeAuto || !auto.HasCAKey(cfg) {
		api.WriteJSON(w, http.StatusOK, api.Hello{ProtocolVersion: api.ProtocolVersion, NodeID: cfg.NodeID,
			Cluster: cfg.Auto.Cluster, Version: version.Version})
		return
	}
	const prefix = "Bearer "
	authz := r.Header.Get("Authorization")
	if !strings.HasPrefix(authz, prefix) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		api.WriteError(w, http.StatusUnauthorized, "the issuing node answers only to a caller with a join token")
		return
	}
	if err := auto.CheckJoinToken(cfg, authz[len(prefix):], "", now); err != nil {
		w.Header().Set("WWW-Authenticate", "Bearer")
		api.WriteError(w, http.StatusUnauthorized, auto.ErrBadJoinToken.Error())
		return
	}
	h, err := helloOf(cfg)
	if err != nil {
		api.WriteError(w, http.StatusInternalServerError, err.Error())
		return
	}
	api.WriteJSON(w, http.StatusOK, h)
}

func helloOf(cfg config.Config) (api.Hello, error) {
	settings, err := auto.ClusterSettings(cfg)
	if err != nil {
		return api.Hello{}, err
	}
	return api.Hello{
		ProtocolVersion: api.ProtocolVersion, NodeID: cfg.NodeID, Cluster: cfg.Auto.Cluster,
		Version: version.Version, Issuer: cfg.Mode == config.ModeAuto && auto.HasCAKey(cfg), Settings: settings,
	}, nil
}

// enrolTLSConfig presents this node's certificate followed by the CA
// certificate, read from dir at each handshake (cached while the files do not
// change), so a joining node can check the chain against its pin. Before
// `synha auto init` has run, handshakes fail.
func enrolTLSConfig(dir string) *tls.Config {
	var mu sync.Mutex
	var cached *tls.Certificate
	var stamp string
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			paths := []string{auto.Path(dir, auto.FileCert), auto.Path(dir, auto.FileKey), auto.Path(dir, auto.FileCACert)}
			var sb strings.Builder
			for _, p := range paths {
				fi, err := os.Stat(p)
				if err != nil {
					return nil, fmt.Errorf("no cluster material for TLS: %w", err)
				}
				fmt.Fprintf(&sb, "%s:%d:%d;", p, fi.ModTime().UnixNano(), fi.Size())
			}
			mu.Lock()
			defer mu.Unlock()
			if cached != nil && stamp == sb.String() {
				return cached, nil
			}
			certPEM, err1 := os.ReadFile(paths[0])
			keyPEM, err2 := os.ReadFile(paths[1])
			caPEM, err3 := os.ReadFile(paths[2])
			if err := errors.Join(err1, err2, err3); err != nil {
				return nil, err
			}
			pair, err := tls.X509KeyPair(append(append([]byte{}, certPEM...), caPEM...), keyPEM)
			if err != nil {
				return nil, err
			}
			cached, stamp = &pair, sb.String()
			return cached, nil
		},
	}
}

func (e *enroller) serve(w http.ResponseWriter, r *http.Request) {
	const prefix = "Bearer "
	authz := r.Header.Get("Authorization")
	if !strings.HasPrefix(authz, prefix) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		api.WriteError(w, http.StatusUnauthorized, "enrolment needs a join token")
		return
	}
	var req api.EnrollRequest
	if !api.DecodeJSON(w, r, &req) {
		return
	}
	host := remoteHost(r)
	req.APIAddress = completeHost(req.APIAddress, host)
	req.PostgresAddress = completeHost(req.PostgresAddress, host)
	req.SyncTarget = completeHost(req.SyncTarget, host)
	resp, err := e.enroll(r.Context(), req, authz[len(prefix):], r.RemoteAddr)
	if err != nil {
		if errors.Is(err, auto.ErrBadJoinToken) {
			api.WriteError(w, http.StatusUnauthorized, err.Error())
			return
		}
		api.WriteError(w, httpStatus(err), err.Error())
		return
	}
	api.WriteJSON(w, http.StatusOK, resp)
}

func (e *enroller) enroll(ctx context.Context, req api.EnrollRequest, joinToken, remote string) (api.EnrollResponse, error) {
	var resp api.EnrollResponse
	switch {
	case e.cfg.Mode != config.ModeAuto:
		return resp, refuse("this node is in mode %q; only the first data node of an automatic-mode cluster enrolls members", e.cfg.Mode)
	case !auto.HasCAKey(e.cfg):
		return resp, refuse("this node holds no cluster CA key: run `synha auto init` here first, or enroll with the node that did")
	}
	// Nothing about the cluster (which node IDs exist, its settings) is told
	// to a caller without a valid token for the node it claims to be.
	if err := auto.CheckJoinToken(e.cfg, joinToken, req.NodeID, e.now()); err != nil {
		return resp, err
	}
	switch {
	case req.ProtocolVersion != api.ProtocolVersion:
		return resp, refuse("the enrolling node speaks protocol %d and this node %d", req.ProtocolVersion, api.ProtocolVersion)
	case req.NodeID == "":
		return resp, &api.Error{Status: http.StatusBadRequest, Message: "node_id is required"}
	case req.NodeID == e.cfg.NodeID:
		return resp, refuse("the enrolling node has this node's ID (%s); node IDs must differ", req.NodeID)
	}
	member, ok := memberOf(e.cfg, req.NodeID)
	if !ok {
		return resp, refuse("node %q is not listed in auto.members on this node; add it to the configuration of every node first", req.NodeID)
	}
	if member.Role == config.RoleData && (req.APIAddress == "" || req.PostgresAddress == "") {
		return resp, &api.Error{Status: http.StatusBadRequest, Message: "a data member must send api_address and postgres_address"}
	}
	mine, err := auto.ClusterSettings(e.cfg)
	if err != nil {
		return resp, err
	}
	if diff := auto.DiffSettings(mine, req.Settings, e.cfg.NodeID, req.NodeID); len(diff) > 0 {
		return resp, refuse("the cluster settings differ between %s and %s; make them equal in both config.yaml files "+
			"(then run `synha auto render` on any node that already has material) and enroll again:\n  %s",
			e.cfg.NodeID, req.NodeID, strings.Join(diff, "\n  "))
	}

	// Everything that changes state on this node happens inside the token
	// check, so a failure leaves the token unused.
	err = auto.ConsumeJoinToken(e.cfg, joinToken, req.NodeID, remote, e.now(), func() (string, error) {
		bundle, err := auto.IssueBundle(e.cfg, req.NodeID, e.now())
		if err != nil {
			return "", err
		}
		raw, err := json.Marshal(bundle)
		if err != nil {
			return "", err
		}
		resp = api.EnrollResponse{NodeID: e.cfg.NodeID, Role: member.Role, Bundle: raw, ProtocolVersion: api.ProtocolVersion}
		if member.Role != config.RoleData {
			return bundle.Serial, nil
		}
		return bundle.Serial, e.acceptDataMember(ctx, req, &resp)
	})
	if err != nil {
		return api.EnrollResponse{}, err
	}
	e.log.Info("member enrolled", "member", req.NodeID, "role", member.Role, "remote", remote)
	return resp, nil
}

// acceptDataMember registers the other data node as the peer, as acceptJoin
// does in manual mode, and fills in this node's own details.
func (e *enroller) acceptDataMember(ctx context.Context, req api.EnrollRequest, resp *api.EnrollResponse) error {
	info := PeerInfo{
		NodeID:          req.NodeID,
		APIAddress:      req.APIAddress,
		PostgresAddress: req.PostgresAddress,
		SyncTarget:      req.SyncTarget,
		SyncPublicKey:   req.SyncPublicKey,
		SyncHostKey:     req.SyncHostKey,
		UpdatedAt:       e.now().UTC(),
	}
	if err := e.registry.Save(info); err != nil {
		return err
	}
	e.setPeer(e.token(), info)
	if err := e.creds.InstallPeer(ctx, info); err != nil {
		// Not fatal: sync to this node matters only after a switchover.
		e.log.Warn("could not install the new member's sync credentials", "error", err)
	}
	pub, err := e.creds.EnsureKeyPair()
	if err != nil {
		return fmt.Errorf("sync key pair: %w", err)
	}
	hostKey, err := e.creds.HostKey()
	if err != nil {
		e.log.Warn("this node's sync host key is unknown; the new member cannot sync to it after a switchover", "error", err)
	}
	resp.APIAddress = orDefault(e.cfg.Listen.Advertise, e.cfg.Listen.Peer)
	resp.PostgresAddress = e.cfg.Postgres.AdvertiseAddress
	resp.SyncTarget = e.cfg.Sync.AdvertiseAddress
	if resp.SyncTarget == "" {
		if host, _, err := net.SplitHostPort(resp.APIAddress); err == nil {
			resp.SyncTarget = net.JoinHostPort(host, "2222")
		}
	}
	resp.SyncPublicKey, resp.SyncHostKey = pub, hostKey
	return nil
}

func memberOf(cfg config.Config, nodeID string) (config.Member, bool) {
	for _, m := range cfg.Auto.Members {
		if m.NodeID == nodeID {
			return m, true
		}
	}
	return config.Member{}, false
}

// --- the enrolling node ----------------------------------------------------------

// EnrollResult reports a completed enrolment.
type EnrollResult struct {
	NodeID string `json:"node_id"`
	Role   string `json:"role"`
	// Issuer is the node that issued the material.
	Issuer string `json:"issuer"`
	// Warnings are problems that do not stop the enrolment.
	Warnings []string `json:"warnings,omitempty"`
	// Notes say what else was done.
	Notes []string `json:"notes,omitempty"`
}

// NewFileCredentials returns the sync credentials of cfg, as the agent builds
// them.
func NewFileCredentials(cfg config.Config) *FileCredentials {
	return &FileCredentials{
		KeyFile:            cfg.Sync.KeyFile,
		HostKeyFile:        cfg.Sync.HostKeyFile,
		AuthorizedKeysFile: orDefault(cfg.Sync.AuthorizedKeysFile, cfg.StateDir+"/sync_authorized_keys"),
		KnownHostsFile:     knownHostsFile(cfg),
		Root:               cfg.Sync.Root,
	}
}

// EnrollWithPeer runs on the second data node or the witness: it enrolls
// with the issuing node at peer (host:port of its peer API) over TLS, trusting
// only a server certificate from the CA with the given pin, presents the join
// token, installs the cluster material, and on a data node registers the
// issuing node as the peer for file sync. Nothing is written until the
// issuing node has accepted the token and sent a bundle that fits this node.
func EnrollWithPeer(ctx context.Context, cfg config.Config, peer, pin, joinToken string) (EnrollResult, error) {
	var res EnrollResult
	self, ok := cfg.Self()
	if !ok {
		return res, fmt.Errorf("node_id %q is not listed in auto.members", cfg.NodeID)
	}
	wantMode := config.ModeAuto
	if self.Role == config.RoleWitness {
		wantMode = config.ModeWitness
	}
	if cfg.Mode != wantMode {
		return res, fmt.Errorf("mode is %q but this node is a %s in auto.members; set mode: %s", cfg.Mode, self.Role, wantMode)
	}
	if _, _, err := auto.ParseJoinToken(joinToken); err != nil {
		return res, fmt.Errorf("%w; nothing was changed", err)
	}
	client, err := api.NewEnrolClient(peer, pin, joinToken, cfg.Peer.Timeout)
	if err != nil {
		return res, err
	}
	hello, err := client.Hello(ctx)
	var hErr *api.Error
	if errors.As(err, &hErr) && hErr.Status == http.StatusUnauthorized {
		return res, fmt.Errorf("the issuing node refused: %s; nothing was changed", hErr.Message)
	}
	if err != nil {
		return res, fmt.Errorf("cannot talk to the issuing node at %s over TLS: %w; check --peer, --ca-hash, that `synha auto init` "+
			"ran there and that it runs this synha version (%s); nothing was changed", peer, err, version.Version)
	}
	mine, err := auto.ClusterSettings(cfg)
	if err != nil {
		return res, err
	}
	switch {
	case hello.ProtocolVersion != api.ProtocolVersion:
		return res, fmt.Errorf("the node at %s speaks protocol %d and this node %d; install the same synha version on every node", peer, hello.ProtocolVersion, api.ProtocolVersion)
	case hello.NodeID == cfg.NodeID:
		return res, fmt.Errorf("the node at %s has the same node ID (%s) as this one; node IDs must differ", peer, hello.NodeID)
	case hello.Cluster != cfg.Auto.Cluster:
		return res, fmt.Errorf("the node at %s belongs to cluster %q, this node to %q; nothing was changed", peer, hello.Cluster, cfg.Auto.Cluster)
	case !hello.Issuer:
		return res, fmt.Errorf("the node at %s (%s) is not the issuing node: enroll with the node that ran `synha auto init`; nothing was changed", peer, hello.NodeID)
	}
	if diff := auto.DiffSettings(mine, hello.Settings, cfg.NodeID, hello.NodeID); len(diff) > 0 {
		return res, fmt.Errorf("the cluster settings differ between this node and %s; make them equal in both config.yaml files "+
			"and enroll again (nothing was changed):\n  %s", hello.NodeID, strings.Join(diff, "\n  "))
	}

	req := api.EnrollRequest{NodeID: cfg.NodeID, ProtocolVersion: api.ProtocolVersion, Settings: mine}
	var creds *FileCredentials
	if self.Role == config.RoleData {
		creds = NewFileCredentials(cfg)
		pub, err := creds.EnsureKeyPair()
		if err != nil {
			return res, fmt.Errorf("create sync key pair: %w", err)
		}
		hostKey, err := creds.HostKey()
		if err != nil {
			res.Warnings = append(res.Warnings, "the other node cannot pin this node's sync host key, so sync to this node will fail after a switchover: "+err.Error())
		}
		req.APIAddress = orDefault(cfg.Listen.Advertise, cfg.Listen.Peer)
		req.PostgresAddress = cfg.Postgres.AdvertiseAddress
		req.SyncTarget = cfg.Sync.AdvertiseAddress
		req.SyncPublicKey, req.SyncHostKey = pub, hostKey
	}
	resp, err := client.Enroll(ctx, req)
	if err != nil {
		var he *api.Error
		if errors.As(err, &he) {
			return res, fmt.Errorf("the issuing node refused: %s; nothing was changed", he.Message)
		}
		return res, fmt.Errorf("enroll with %s: %w", peer, err)
	}
	var bundle auto.Bundle
	if err := json.Unmarshal(resp.Bundle, &bundle); err != nil {
		return res, fmt.Errorf("the issuing node's bundle is unreadable: %w", err)
	}
	if err := bundle.Install(cfg); err != nil {
		return res, fmt.Errorf("install the cluster material: %w", err)
	}
	res.NodeID, res.Role, res.Issuer = cfg.NodeID, self.Role, resp.NodeID
	if self.Role != config.RoleData {
		// The witness keeps no cluster token: it serves no peer API and
		// must not be able to enroll as a data node.
		if tok, _ := auto.ReadSecretFile(cfg.ClusterTokenFile); tok != "" {
			if err := os.Remove(cfg.ClusterTokenFile); err != nil {
				res.Warnings = append(res.Warnings, fmt.Sprintf("remove %s, which the witness does not need: %v", cfg.ClusterTokenFile, err))
			} else {
				res.Notes = append(res.Notes, fmt.Sprintf("Removed %s: the witness needs no cluster token.", cfg.ClusterTokenFile))
			}
		}
		return res, nil
	}
	if resp.PostgresAddress == "" {
		return res, errors.New("the issuing node's answer is incomplete: no postgres_address")
	}
	info := PeerInfo{
		NodeID:          resp.NodeID,
		APIAddress:      peer,
		PostgresAddress: resp.PostgresAddress,
		SyncTarget:      resp.SyncTarget,
		SyncPublicKey:   resp.SyncPublicKey,
		SyncHostKey:     resp.SyncHostKey,
		UpdatedAt:       time.Now().UTC(),
	}
	if err := NewPeerRegistry(cfg.StateDir).Save(info); err != nil {
		return res, err
	}
	if err := creds.InstallPeer(ctx, info); err != nil {
		return res, fmt.Errorf("install the issuing node's sync credentials: %w", err)
	}
	if err := creds.EnsureSentinel(); err != nil {
		res.Warnings = append(res.Warnings, "sync sentinel not created: "+err.Error())
	}
	return res, nil
}
