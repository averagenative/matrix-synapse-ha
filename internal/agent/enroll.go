package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

// enroller is the issuing node's side of enrolment: it hands out cluster
// material and, for the other data node, records it as this node's peer the
// way manual mode's join does.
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

// serveEnroll is POST /v1/auto/enroll on the issuing node. Register it with
// the other peer routes (see setCluster).
func (a *Agent) serveEnroll(w http.ResponseWriter, r *http.Request) {
	a.enroller().serve(w, r)
}

func (e *enroller) serve(w http.ResponseWriter, r *http.Request) {
	var req api.EnrollRequest
	if !api.DecodeJSON(w, r, &req) {
		return
	}
	host := remoteHost(r)
	req.APIAddress = completeHost(req.APIAddress, host)
	req.PostgresAddress = completeHost(req.PostgresAddress, host)
	req.SyncTarget = completeHost(req.SyncTarget, host)
	resp, err := e.enroll(r.Context(), req)
	if err != nil {
		api.WriteError(w, httpStatus(err), err.Error())
		return
	}
	api.WriteJSON(w, http.StatusOK, resp)
}

func (e *enroller) enroll(ctx context.Context, req api.EnrollRequest) (api.EnrollResponse, error) {
	var resp api.EnrollResponse
	switch {
	case e.cfg.Mode != config.ModeAuto:
		return resp, refuse("this node is in mode %q; only the first data node of an automatic-mode cluster enrolls members", e.cfg.Mode)
	case !auto.HasCAKey(e.cfg):
		return resp, refuse("this node holds no cluster CA key: run `synha auto init` here first, or enroll with the node that did")
	case req.ProtocolVersion != api.ProtocolVersion:
		return resp, refuse("the enrolling node speaks protocol %d and this node %d", req.ProtocolVersion, api.ProtocolVersion)
	case req.NodeID == "":
		return resp, &api.Error{Status: http.StatusBadRequest, Message: "node_id is required"}
	case req.NodeID == e.cfg.NodeID:
		return resp, refuse("the enrolling node has this node's ID (%s); node IDs must differ", req.NodeID)
	}
	var member *config.Member
	for i, m := range e.cfg.Auto.Members {
		if m.NodeID == req.NodeID {
			member = &e.cfg.Auto.Members[i]
		}
	}
	if member == nil {
		return resp, refuse("node %q is not listed in auto.members on this node; add it to the configuration of every node first", req.NodeID)
	}
	if member.Role == config.RoleData && (req.APIAddress == "" || req.PostgresAddress == "") {
		return resp, &api.Error{Status: http.StatusBadRequest, Message: "a data member must send api_address and postgres_address"}
	}

	bundle, err := auto.IssueBundle(e.cfg, req.NodeID, e.now())
	if err != nil {
		return resp, err
	}
	raw, err := json.Marshal(bundle)
	if err != nil {
		return resp, err
	}
	resp = api.EnrollResponse{NodeID: e.cfg.NodeID, Role: member.Role, Bundle: raw, ProtocolVersion: api.ProtocolVersion}
	if member.Role != config.RoleData {
		e.log.Info("witness enrolled", "member", req.NodeID)
		return resp, nil
	}

	// The other data node: register it as the peer, as acceptJoin does.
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
		return api.EnrollResponse{}, err
	}
	e.setPeer(e.token(), info)
	if err := e.creds.InstallPeer(ctx, info); err != nil {
		// Not fatal: sync to this node matters only after a switchover.
		e.log.Warn("could not install the new member's sync credentials", "error", err)
	}
	pub, err := e.creds.EnsureKeyPair()
	if err != nil {
		return api.EnrollResponse{}, fmt.Errorf("sync key pair: %w", err)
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
	e.log.Info("data member enrolled", "member", req.NodeID)
	return resp, nil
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
// with the issuing node at peer, installs the cluster material, stores the
// cluster token, and on a data node registers the issuing node as the peer
// for file sync. Nothing is written until the issuing node has accepted the
// token and sent a bundle that fits this node.
func EnrollWithPeer(ctx context.Context, cfg config.Config, peer, token string) (EnrollResult, error) {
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
	client := api.NewPeerClient(peer, token, cfg.Peer.Timeout)
	st, err := client.State(ctx)
	if err != nil {
		var he *api.Error
		if errors.As(err, &he) && he.Status == http.StatusUnauthorized {
			return res, fmt.Errorf("the node at %s rejected the cluster token; nothing was changed", peer)
		}
		return res, fmt.Errorf("cannot reach the node at %s: %w; nothing was changed", peer, err)
	}
	switch {
	case st.ProtocolVersion != api.ProtocolVersion:
		return res, fmt.Errorf("the node at %s speaks protocol %d and this node %d; install the same synha version on every node", peer, st.ProtocolVersion, api.ProtocolVersion)
	case st.NodeID == cfg.NodeID:
		return res, fmt.Errorf("the node at %s has the same node ID (%s) as this one; node IDs must differ", peer, st.NodeID)
	}

	req := api.EnrollRequest{NodeID: cfg.NodeID, ProtocolVersion: api.ProtocolVersion}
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
			return res, fmt.Errorf("the node at %s refused: %s; nothing was changed", peer, he.Message)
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
	if err := auto.WriteSecretFile(cfg.ClusterTokenFile, token); err != nil {
		return res, fmt.Errorf("store the cluster token: %w", err)
	}
	res.NodeID, res.Role, res.Issuer = cfg.NodeID, self.Role, resp.NodeID
	if self.Role != config.RoleData {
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
