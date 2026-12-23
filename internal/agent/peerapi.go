package agent

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

var _ api.Node = (*Agent)(nil)

// State implements api.Node. It never waits for an operation: the peer's
// fencing checks depend on getting an answer.
func (a *Agent) State(context.Context) (api.NodeState, error) {
	return a.nodeState(), nil
}

func (a *Agent) nodeState() api.NodeState {
	st := a.lead.Current()
	gs := a.gate.Status()
	a.mu.Lock()
	ps := a.pgSnap.status
	a.mu.Unlock()
	ns := api.NodeState{
		NodeID:             a.cfg.NodeID,
		Role:               string(st.Role),
		Epoch:              st.Epoch,
		SynapseRunning:     gs.Running,
		SynapseHealthy:     gs.Running && gs.Healthy,
		PostgresRunning:    ps.Running,
		PostgresWritable:   ps.Running && !ps.InRecovery,
		PostgresInRecovery: ps.Running && ps.InRecovery,
		Streaming:          ps.Running && ps.InRecovery && ps.Streaming,
		PostgresAddress:    a.cfg.Postgres.AdvertiseAddress,
		Version:            version.Version,
		ProtocolVersion:    api.ProtocolVersion,
		Warnings:           a.warn.messages(),
		DataVolume:         a.diskReport(),
	}
	if ps.Running {
		if ps.InRecovery {
			ns.WALPosition = ps.ReplayLSN.String()
		} else {
			ns.WALPosition = ps.CurrentLSN.String()
		}
	}
	a.mu.Lock()
	syncer := a.syncer
	a.mu.Unlock()
	if syncer != nil {
		ss := syncer.Status()
		ns.LastConfigSync, ns.LastMediaSync = ss.LastConfigSuccess, ss.LastMediaSuccess
	}
	ns.Healthy = len(a.problems(st, gs.Running, gs.Healthy, ps)) == 0
	return ns
}

// Demote implements api.Node: the peer has become, or is becoming, leader
// at req.Epoch. This node records the higher epoch, which makes a leader
// demoting, and replies only once Synapse is stopped and Postgres is not a
// writable primary.
func (a *Agent) Demote(ctx context.Context, req api.DemoteRequest) (api.NodeState, error) {
	if err := a.acquire(ctx, "demote requested by the peer"); err != nil {
		return api.NodeState{}, err
	}
	defer a.release()
	// Once started, the demotion completes even if the caller gives up.
	ctx = context.WithoutCancel(ctx)

	st := a.lead.Current()
	if st.Role == leadership.RoleUninitialized {
		return api.NodeState{}, refuse("this node is not part of a cluster")
	}
	if req.Epoch <= st.Epoch {
		return api.NodeState{}, refuse("demote epoch %d is not higher than this node's epoch %d", req.Epoch, st.Epoch)
	}
	a.log.Warn("demotion requested by the peer", "epoch", req.Epoch, "reason", req.Reason, "role", st.Role)
	nst, superseded, err := a.lead.Observe(req.Epoch)
	if err != nil {
		return api.NodeState{}, fmt.Errorf("persist the higher epoch: %w", err)
	}
	a.noteState(nst)
	a.cancelSync()
	a.withdraw(ctx)
	if err := a.gate.Stop(ctx); err != nil {
		return a.nodeState(), fmt.Errorf("stop Synapse: %w", err)
	}
	pg := a.postgres()
	snap := a.refreshPG(ctx)
	if superseded || st.Role == leadership.RoleDemoting || (snap.status.Running && !snap.status.InRecovery) {
		if err := pg.Stop(ctx); err != nil {
			a.refreshPG(ctx)
			return a.nodeState(), fmt.Errorf("stop Postgres: %w", err)
		}
		a.refreshPG(ctx)
	}
	if superseded {
		a.warn.set(wRole, fmt.Sprintf("demoted by the peer at epoch %d (%s); run `synha rejoin` to make this node a standby", req.Epoch, req.Reason))
	}
	return a.nodeState(), nil
}

// serveJoin is POST /v1/join on the leader.
func (a *Agent) serveJoin(w http.ResponseWriter, r *http.Request) {
	var req api.JoinRequest
	if !api.DecodeJSON(w, r, &req) {
		return
	}
	host := remoteHost(r)
	req.APIAddress = completeHost(req.APIAddress, host)
	req.PostgresAddress = completeHost(req.PostgresAddress, host)
	req.SyncTarget = completeHost(req.SyncTarget, host)
	resp, err := a.acceptJoin(r.Context(), req)
	if err != nil {
		api.WriteError(w, httpStatus(err), err.Error())
		return
	}
	api.WriteJSON(w, http.StatusOK, resp)
}

// acceptJoin registers the standby: creates its replication slot, stores
// it as the peer, and trusts its sync credentials.
func (a *Agent) acceptJoin(ctx context.Context, req api.JoinRequest) (api.JoinResponse, error) {
	var resp api.JoinResponse
	if err := a.acquire(ctx, "join requested by a standby"); err != nil {
		return resp, err
	}
	defer a.release()
	ctx = context.WithoutCancel(ctx)

	st := a.lead.Current()
	switch {
	case st.Role != leadership.RoleLeader:
		return resp, refuse("this node is %s, not leader; join the leader", st.Role)
	case req.ProtocolVersion != api.ProtocolVersion:
		return resp, refuse("the joining node speaks protocol %d and this node %d", req.ProtocolVersion, api.ProtocolVersion)
	case req.NodeID == "" || req.APIAddress == "" || req.PostgresAddress == "":
		return resp, &api.Error{Status: http.StatusBadRequest, Message: "node_id, api_address and postgres_address are required"}
	case req.NodeID == a.cfg.NodeID:
		return resp, refuse("the joining node has this node's ID (%s); node IDs must differ", req.NodeID)
	}
	if _, cur := a.peerClient(); cur != nil && cur.NodeID != req.NodeID {
		return resp, refuse("node %s is already this cluster's standby; a cluster has exactly two nodes", cur.NodeID)
	}
	pw, err := readSecret(a.cfg.Postgres.ReplicationPasswordFile)
	if err != nil || pw == "" {
		return resp, fmt.Errorf("read the replication password: %w", errors.Join(err, errors.New("it is not set; was init run here?")))
	}
	slot := postgres.SlotName(req.NodeID)
	if err := a.postgres().EnsureSlot(ctx, slot); err != nil {
		return resp, fmt.Errorf("create the standby's replication slot: %w", err)
	}
	info := PeerInfo{
		NodeID:          req.NodeID,
		APIAddress:      req.APIAddress,
		PostgresAddress: req.PostgresAddress,
		SyncTarget:      req.SyncTarget,
		SyncPublicKey:   req.SyncPublicKey,
		SyncHostKey:     req.SyncHostKey,
		UpdatedAt:       a.now().UTC(),
	}
	if err := a.registry.Save(info); err != nil {
		return resp, err
	}
	a.mu.Lock()
	token := a.token
	a.mu.Unlock()
	a.setCluster(token, &info)
	if err := a.creds.InstallPeer(ctx, info); err != nil {
		// Not fatal: sync to the leader matters only after a switchover.
		a.log.Warn("could not install the standby's sync credentials", "error", err)
	}
	pub, err := a.creds.EnsureKeyPair()
	if err != nil {
		return resp, fmt.Errorf("sync key pair: %w", err)
	}
	hostKey, err := a.creds.HostKey()
	if err != nil {
		a.log.Warn("this node's sync host key is unknown; the standby cannot sync to it after a switchover", "error", err)
	}
	a.log.Info("standby registered", "standby", req.NodeID, "slot", slot)
	return api.JoinResponse{
		NodeID:              a.cfg.NodeID,
		Epoch:               st.Epoch,
		APIAddress:          a.advertiseAPI(),
		PostgresAddress:     a.cfg.Postgres.AdvertiseAddress,
		ReplicationPassword: pw,
		SyncTarget:          a.advertiseSync(),
		SyncPublicKey:       pub,
		SyncHostKey:         hostKey,
		ProtocolVersion:     api.ProtocolVersion,
	}, nil
}

// oldLeaderStateWait is how long a takeover keeps trying to read the old
// leader's state before it refuses, and oldLeaderStateRetry how often. A
// variable so tests need not wait.
var (
	oldLeaderStateWait  = time.Minute
	oldLeaderStateRetry = 2 * time.Second
)

// serveSwitchoverPromote is POST /v1/switchover/promote on the standby.
func (a *Agent) serveSwitchoverPromote(w http.ResponseWriter, r *http.Request) {
	var req api.SwitchoverPromoteRequest
	if !api.DecodeJSON(w, r, &req) {
		return
	}
	st, err := a.SwitchoverPromote(r.Context(), req)
	if err != nil {
		var he *api.Error
		if errors.As(err, &he) && he.Code != "" {
			api.WriteErrorCode(w, httpStatus(err), he.Code, err.Error())
			return
		}
		api.WriteError(w, httpStatus(err), err.Error())
		return
	}
	api.WriteJSON(w, http.StatusOK, st)
}

// refuseTakeover is a refusal of a switchover takeover made before anything
// was changed. It carries api.CodeTakeoverRefused, on which the old leader
// resumes, so it must never be returned once promotion has begun.
func refuseTakeover(format string, args ...any) error {
	return &api.Error{Status: http.StatusConflict, Code: api.CodeTakeoverRefused, Message: fmt.Sprintf(format, args...)}
}

// SwitchoverPromote takes over leadership from the peer in a planned
// switchover: wait until the old leader's final WAL position is replayed,
// promote Postgres, persist leader at the next epoch, and create the old
// leader's slot so it can follow without a rebuild.
func (a *Agent) SwitchoverPromote(ctx context.Context, req api.SwitchoverPromoteRequest) (api.NodeState, error) {
	if err := a.acquire(ctx, "switchover takeover"); err != nil {
		return api.NodeState{}, err
	}
	defer a.release()
	log := a.log.With("op", "switchover takeover", "from", req.FromNodeID)

	st := a.lead.Current()
	_, info := a.peerClient()
	switch {
	case st.Role != leadership.RoleStandby:
		// Not coded as a takeover refusal: a node that is not a standby
		// may be a leader, and the old leader must not resume beside it.
		return api.NodeState{}, refuse("this node is %s, not a standby", st.Role)
	case req.Epoch != st.Epoch:
		return api.NodeState{}, refuseTakeover("the switchover is for epoch %d but this node is at epoch %d", req.Epoch, st.Epoch)
	case info == nil || info.NodeID != req.FromNodeID:
		return api.NodeState{}, refuseTakeover("%q is not this node's registered peer", req.FromNodeID)
	}
	lsn, err := postgres.ParseLSN(req.LSN)
	if err != nil {
		return api.NodeState{}, &api.Error{Status: http.StatusBadRequest, Message: err.Error()}
	}
	pg := a.postgres()
	log.Info("waiting to replay the old leader's final WAL", "lsn", lsn)
	wctx, cancel := context.WithTimeout(ctx, replayWait)
	err = pg.WaitReplayed(wctx, lsn)
	cancel()
	if err != nil {
		return api.NodeState{}, refuseTakeover("not caught up with the old leader: %v; not promoting", err)
	}

	// Defence in depth: the request says the old leader has given up; check
	// that it has, right before creating a second writer. It is waiting for
	// this answer, so it must be able to answer.
	// Nothing serves while it waits, so one failed contact is not worth
	// giving up for: keep trying for a while before refusing.
	peer, _ := a.peerClient()
	old, err := peer.State(ctx)
	for deadline := time.Now().Add(oldLeaderStateWait); err != nil && ctx.Err() == nil && time.Now().Before(deadline); {
		log.Warn("cannot read the old leader's state yet; trying again", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(oldLeaderStateRetry):
		}
		old, err = peer.State(ctx)
	}
	switch {
	case err != nil:
		return api.NodeState{}, refuseTakeover("cannot read the old leader's state (%v); not promoting", err)
	case old.NodeID != req.FromNodeID:
		return api.NodeState{}, refuseTakeover("the peer answers as %q, not %q; not promoting", old.NodeID, req.FromNodeID)
	case old.Role != string(leadership.RoleDemoting) || old.SynapseRunning || old.PostgresWritable:
		return api.NodeState{}, refuseTakeover("the old leader has not given up leadership (role %s, synapse running %v, "+
			"postgres writable %v); not promoting", old.Role, old.SynapseRunning, old.PostgresWritable)
	}

	// The takeover completes even if the old leader stops waiting.
	ctx = context.WithoutCancel(ctx)
	log.Info("promoting Postgres")
	if err := pg.Promote(ctx); err != nil {
		return api.NodeState{}, fmt.Errorf("promote Postgres: %w", err)
	}
	// The configuration may name a synchronous standby from an earlier
	// era; the old leader is not streaming yet, so writes would block.
	if err := pg.SetSynchronous(ctx, ""); err != nil {
		return api.NodeState{}, fmt.Errorf("turn synchronous replication off: %w", err)
	}
	nst, err := a.lead.Promote(req.Epoch)
	if err != nil {
		return api.NodeState{}, err
	}
	a.mu.Lock()
	a.confirmedEpoch = nst.Epoch
	a.mu.Unlock()
	a.noteState(nst)
	log.Info("took over: this node is leader", "epoch", nst.Epoch)
	if err := pg.EnsureSlot(ctx, postgres.SlotName(req.FromNodeID)); err != nil {
		log.Warn("could not create the old leader's slot yet; reconcile retries", "error", err)
	}
	a.refreshPG(ctx)
	return a.nodeState(), nil
}

// httpStatus picks the response status for an operation error.
func httpStatus(err error) int {
	var ce *ConfirmationRequiredError
	if errors.As(err, &ce) {
		return StatusConfirmationRequired
	}
	var he *api.Error
	if errors.As(err, &he) && he.Status >= 400 && he.Status < 600 {
		return he.Status
	}
	return http.StatusInternalServerError
}

func remoteHost(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return ""
	}
	return host
}

// completeHost fills in an empty or unspecified host in addr.
func completeHost(addr, host string) string {
	if addr == "" || host == "" {
		return addr
	}
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	if ip := net.ParseIP(h); h == "" || (ip != nil && ip.IsUnspecified()) {
		return net.JoinHostPort(host, p)
	}
	return addr
}
