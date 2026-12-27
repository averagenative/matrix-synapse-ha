package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/fencing"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// Bounds on waits inside operations.
const (
	streamWait = 2 * time.Minute
	replayWait = 2 * time.Minute
)

// ConfirmationRequiredError means the operation would discard data or
// bypass a safety check, and the request did not confirm it. Prompt says
// exactly what will happen; the CLI shows it, asks, and retries with the
// confirmation set. Nothing was changed.
type ConfirmationRequiredError struct {
	Operation string
	// Field is the request field that gives the confirmation, as named in
	// JSON ("confirm", "overwrite", ...). The control API returns it as the
	// error code.
	Field  string
	Prompt string
}

func (e *ConfirmationRequiredError) Error() string {
	return e.Operation + ": confirmation required: " + e.Prompt
}

// StatusConfirmationRequired is the control API status for a
// ConfirmationRequiredError; the body's error is the prompt.
const StatusConfirmationRequired = http.StatusPreconditionRequired

// refuse is an error for an operation that cannot run in the node's state.
// Nothing was changed.
func refuse(format string, args ...any) error {
	return &api.Error{Status: http.StatusConflict, Message: fmt.Sprintf(format, args...)}
}

// takeoverRefused reports whether err is the standby's answer that it did
// not take over and remains a standby.
func takeoverRefused(err error) bool {
	var he *api.Error
	return errors.As(err, &he) && he.Code == api.CodeTakeoverRefused
}

// resumeAfterRefusal makes this node leader again, at the next epoch, after
// the standby refused a switchover takeover. This node holds every committed
// transaction and stopped cleanly, so nothing is lost.
//
// The order is what keeps a second writer out. First this node persists
// leader at the new epoch, without starting anything: from here a promote on
// the peer sees a reachable leader and must fence it. Then it has the peer
// adopt that epoch as a standby. The peer handles that under its own
// operation lock, so a promote that began there before this node was leader
// again has finished by the time the peer answers, and shows as a leader at
// this epoch. Only on the answer "standby, at the new epoch, no writer" does
// this node start Postgres and Synapse. On any other answer, or none, it
// goes back to demoting and leaves the decision to the operator.
//
// It also serves a switchover that failed before the standby was asked to
// take over at all: the standby is then certainly still a standby, and the
// same confirmation applies. what says which of the two happened.
func (a *Agent) resumeAfterRefusal(ctx context.Context, log *slog.Logger, res SwitchoverResult, st leadership.State,
	peerID string, peer PeerClient, what string, cause error, noLeader func(string, error) (SwitchoverResult, error),
) (SwitchoverResult, error) {
	log.Warn(what+"; the standby did not promote, resuming leadership here", "error", cause)
	nst, err := a.lead.Promote(st.Epoch)
	if err != nil {
		return noLeader("resume leadership", fmt.Errorf("%s (%w) and this node could not resume: %w", what, cause, err))
	}
	a.noteState(nst)
	standDown := func(why error) (SwitchoverResult, error) {
		if _, derr := a.lead.BeginDemote(); derr != nil {
			log.Error("standing down after a failed resume", "error", derr)
		}
		a.noteState(a.lead.Current())
		return noLeader("resume leadership", fmt.Errorf("%s (%w) and this node could not confirm with %s that it is safe to resume: %w",
			what, cause, peerID, why))
	}
	ns, err := peer.Demote(ctx, api.DemoteRequest{Epoch: nst.Epoch, Reason: "the old leader resumes after a refused switchover takeover"})
	switch {
	case err != nil:
		return standDown(err)
	case ns.Role != string(leadership.RoleStandby) || ns.Epoch != nst.Epoch || ns.SynapseRunning || ns.PostgresWritable:
		return standDown(fmt.Errorf("%s reports %s at epoch %d (synapse running %v, postgres writable %v)",
			peerID, ns.Role, ns.Epoch, ns.SynapseRunning, ns.PostgresWritable))
	}
	a.mu.Lock()
	a.confirmedEpoch = nst.Epoch
	a.mu.Unlock()
	res.Epoch = nst.Epoch
	log.Info("resumed: this node is leader again", "epoch", nst.Epoch)
	a.resumeSync()
	if err := a.reconcile(ctx); err != nil {
		log.Error("restoring service after resuming", "error", err)
		return res, fmt.Errorf("%w: %s: %w; %s is leader again at epoch %d, but restoring service failed: %w; the agent keeps trying",
			ErrResumed, what, cause, st.NodeID, nst.Epoch, err)
	}
	return res, fmt.Errorf("%w: %s: %w; %s is leader again at epoch %d and Synapse was restarted",
		ErrResumed, what, cause, st.NodeID, nst.Epoch)
}

// --- init --------------------------------------------------------------------

// InitRequest makes an uninitialised node the first leader.
type InitRequest struct {
	// Confirm allows the Postgres restart that some prerequisites need.
	Confirm bool `json:"confirm"`
}

// InitResult reports a completed init.
type InitResult struct {
	NodeID string `json:"node_id"`
	Epoch  uint64 `json:"epoch"`
	// Token is the cluster token the standby needs to join.
	Token string `json:"token"`
	// JoinCommand is what to run on the second node.
	JoinCommand string `json:"join_command"`
	// Applied lists the Postgres prerequisites that were fixed.
	Applied           []string `json:"applied,omitempty"`
	PostgresRestarted bool     `json:"postgres_restarted"`
	SynapseRunning    bool     `json:"synapse_running"`
	Warnings          []string `json:"warnings,omitempty"`
}

// Init turns the existing single-node deployment into the first cluster
// node, at epoch 1. It makes no change when a check fails.
func (a *Agent) Init(ctx context.Context, req InitRequest) (InitResult, error) {
	if err := a.refuseInAutoMode(RouteInit); err != nil {
		return InitResult{}, err
	}
	var res InitResult
	if err := a.acquire(ctx, "init"); err != nil {
		return res, err
	}
	defer a.release()
	log := a.log.With("op", "init")

	if err := a.requireUninitialized(); err != nil {
		return res, err
	}
	if err := a.checkManagedContainers(ctx); err != nil {
		return res, err
	}
	pg := a.postgres()
	running, err := pg.Running(ctx)
	if err != nil {
		return res, refuse("cannot find the Postgres container: %v", err)
	}
	if !running {
		return res, refuse("Postgres must be running for init; start it with your compose file and retry")
	}
	opts := postgres.CheckOptions{MaxSlotWALKeepSize: a.cfg.Replication.MaxSlotWALKeepSize}
	pre, err := pg.CheckPrereqs(ctx, opts)
	if err != nil {
		return res, fmt.Errorf("check Postgres prerequisites: %w", err)
	}
	if bad := pre.Unfixable(); len(bad) > 0 {
		return res, refuse("Postgres is not ready for replication and synha cannot fix it; nothing was changed:\n%s", describeChecks(bad))
	}
	if pre.NeedsRestart() && !req.Confirm {
		return res, &ConfirmationRequiredError{Operation: "init", Field: "confirm", Prompt: fmt.Sprintf(
			"These Postgres settings need a restart to take effect:\n%s\n"+
				"init will stop Synapse, restart Postgres, and then start Synapse again under synha.",
			describeChecks(restartChecks(pre)))}
	}

	// Secrets: generated once, reused on a retry.
	token, err := readSecret(a.cfg.ClusterTokenFile)
	if err != nil {
		return res, err
	}
	if token == "" {
		if token, err = api.GenerateToken(); err != nil {
			return res, err
		}
		if err := writeSecret(a.cfg.ClusterTokenFile, token); err != nil {
			return res, err
		}
		log.Info("generated the cluster token", "file", a.cfg.ClusterTokenFile)
	}
	pw, err := readSecret(a.cfg.Postgres.ReplicationPasswordFile)
	if err != nil {
		return res, err
	}
	if pw == "" {
		if pw, err = randomSecret(); err != nil {
			return res, err
		}
		if err := writeSecret(a.cfg.Postgres.ReplicationPasswordFile, pw); err != nil {
			return res, err
		}
		log.Info("generated the replication password", "file", a.cfg.Postgres.ReplicationPasswordFile)
	}
	if _, err := a.creds.EnsureKeyPair(); err != nil {
		return res, fmt.Errorf("create sync key pair: %w", err)
	}
	if err := a.creds.EnsureSentinel(); err != nil {
		res.Warnings = append(res.Warnings, "sync sentinel not created: "+err.Error())
	}

	// Apply, with a manager that knows the replication password.
	pg = a.setReplicationPassword(pw)
	if pre, err = pg.CheckPrereqs(ctx, opts); err != nil {
		return res, fmt.Errorf("check Postgres prerequisites: %w", err)
	}
	for _, c := range pre.Failed() {
		res.Applied = append(res.Applied, c.Name)
	}
	restart, err := pg.ApplyPrereqs(ctx, pre)
	if err != nil {
		return res, fmt.Errorf("apply Postgres prerequisites: %w", err)
	}
	// The role check passes for an existing role whatever its password;
	// make sure it is the one in the password file the standby will get.
	if err := pg.EnsureReplicationRole(ctx); err != nil {
		return res, fmt.Errorf("set the replication role's password: %w", err)
	}
	if restart {
		if !req.Confirm {
			return res, &ConfirmationRequiredError{Operation: "init", Field: "confirm", Prompt: "Postgres must be restarted to apply the replication settings; " +
				"init will stop Synapse and restart Postgres."}
		}
		log.Info("stopping Synapse to restart Postgres")
		if err := a.gate.Stop(ctx); err != nil {
			return res, fmt.Errorf("stop Synapse before restarting Postgres: %w", err)
		}
		log.Info("restarting Postgres")
		if err := pg.Stop(ctx); err != nil {
			return res, fmt.Errorf("restart Postgres: %w", err)
		}
		if err := pg.Start(ctx); err != nil {
			return res, fmt.Errorf("restart Postgres: %w", err)
		}
		res.PostgresRestarted = true
	}
	if pre, err = pg.CheckPrereqs(ctx, opts); err != nil {
		return res, fmt.Errorf("re-check Postgres prerequisites: %w", err)
	}
	if bad := pre.Failed(); len(bad) > 0 {
		return res, fmt.Errorf("the Postgres prerequisites still fail after applying them; the node was not initialised:\n%s", describeChecks(bad))
	}

	st, err := a.lead.Init()
	if err != nil {
		return res, err
	}
	log.Info("initialised: this node is leader", "epoch", st.Epoch)
	a.setCluster(token, nil)
	if err := a.reconcile(ctx); err != nil {
		res.Warnings = append(res.Warnings, "first reconcile: "+err.Error())
	}
	res.NodeID, res.Epoch, res.Token = st.NodeID, st.Epoch, token
	peerAddr := a.advertiseAPI()
	if config.IsWildcardHost(peerAddr) {
		_, port, _ := net.SplitHostPort(peerAddr)
		peerAddr = "<this node's private address>:" + port
		res.Warnings = append(res.Warnings, "listen.advertise is not set and listen.peer binds every interface: "+
			"put this node's private address in the join command, and set listen.advertise")
	}
	res.JoinCommand = fmt.Sprintf("synha join --peer %s --token %s", peerAddr, token)
	res.SynapseRunning = a.gate.Status().Running
	return res, nil
}

func describeChecks(cs []postgres.Check) string {
	lines := make([]string, len(cs))
	for i, c := range cs {
		lines[i] = fmt.Sprintf("  - %s: %s", c.Name, c.Detail)
	}
	return strings.Join(lines, "\n")
}

func restartChecks(p postgres.Prereqs) []postgres.Check {
	var out []postgres.Check
	for _, c := range p.Failed() {
		if c.Fix == postgres.FixRestart {
			out = append(out, c)
		}
	}
	return out
}

func (a *Agent) requireUninitialized() error {
	if err := a.lead.LoadError(); err != nil {
		return refuse("the state file exists but cannot be used (%v); refusing to overwrite it. "+
			"Fix or remove it only if you are sure this node holds no cluster state", err)
	}
	if st := a.lead.Current(); st.Role != leadership.RoleUninitialized {
		return refuse("this node already has cluster state (role %s, epoch %d); nothing was changed", st.Role, st.Epoch)
	}
	return nil
}

// checkManagedContainers verifies that only synha will start Synapse and
// Postgres.
func (a *Agent) checkManagedContainers(ctx context.Context) error {
	if err := a.checkAutoStart(ctx, "Synapse", a.synapseRef); err != nil {
		return err
	}
	return a.checkAutoStart(ctx, "Postgres", a.postgresRef)
}

// checkAutoStart refuses a container that the engine could start or restart
// on its own.
func (a *Agent) checkAutoStart(ctx context.Context, what string, r engine.Ref) error {
	ct, err := a.eng.Find(ctx, r)
	if err != nil {
		return refuse("cannot find the %s container: %v", what, err)
	}
	if auto, why := a.eng.AutoStart(ct); auto {
		return refuse("the %s container %s would be started by something other than synha: %s. "+
			"Set `restart: \"no\"` on the %s service in your compose file and recreate the container; nothing was changed",
			what, ct.Name, why, what)
	}
	return nil
}

// --- join --------------------------------------------------------------------

// JoinRequest adds this node to a cluster as the standby.
type JoinRequest struct {
	// Peer is the leader's peer API address.
	Peer string `json:"peer"`
	// Token is the cluster token printed by init.
	Token string `json:"token"`
	// Overwrite allows replacing an existing database in the Postgres data
	// directory.
	Overwrite bool `json:"overwrite"`
}

// JoinResult reports a completed join.
type JoinResult struct {
	NodeID    string   `json:"node_id"`
	Leader    string   `json:"leader"`
	Epoch     uint64   `json:"epoch"`
	Streaming bool     `json:"streaming"`
	Warnings  []string `json:"warnings,omitempty"`
}

// Join makes this uninitialised node the leader's standby.
func (a *Agent) Join(ctx context.Context, req JoinRequest) (JoinResult, error) {
	if err := a.refuseInAutoMode(RouteJoin); err != nil {
		return JoinResult{}, err
	}
	var res JoinResult
	if err := a.acquire(ctx, "join"); err != nil {
		return res, err
	}
	defer a.release()
	log := a.log.With("op", "join", "leader", req.Peer)

	if req.Peer == "" || req.Token == "" {
		return res, &api.Error{Status: http.StatusBadRequest, Message: "join needs the leader's address and the cluster token"}
	}
	if err := a.requireUninitialized(); err != nil {
		return res, err
	}

	// Nothing on this node changes until the leader has accepted the token
	// and every local check has passed.
	client := a.newPeer(req.Peer, req.Token)
	ls, err := client.State(ctx)
	if err != nil {
		var he *api.Error
		if errors.As(err, &he) && he.Status == http.StatusUnauthorized {
			return res, refuse("the leader at %s rejected the cluster token; nothing was changed", req.Peer)
		}
		return res, refuse("cannot reach the leader at %s: %v; nothing was changed", req.Peer, err)
	}
	switch {
	case ls.ProtocolVersion != api.ProtocolVersion:
		return res, refuse("the leader speaks protocol %d and this node %d; install the same synha version on both", ls.ProtocolVersion, api.ProtocolVersion)
	case ls.NodeID == a.cfg.NodeID:
		return res, refuse("the node at %s has the same node ID (%s) as this one; node IDs must differ", req.Peer, ls.NodeID)
	case ls.Role != string(leadership.RoleLeader):
		return res, refuse("node %s at %s is %s, not leader; join the leader", ls.NodeID, req.Peer, ls.Role)
	}
	if err := a.checkManagedContainers(ctx); err != nil {
		return res, err
	}
	pg := a.postgres()
	empty, err := pg.DataDirEmpty(ctx)
	if err != nil {
		return res, fmt.Errorf("inspect the Postgres data directory: %w", err)
	}
	if !empty && !req.Overwrite {
		return res, &ConfirmationRequiredError{Operation: "join", Field: "overwrite", Prompt: "The Postgres data directory on this node already contains a database. " +
			"join deletes it and replaces it with a copy of the leader's database. Everything in it will be lost."}
	}
	pub, err := a.creds.EnsureKeyPair()
	if err != nil {
		return res, fmt.Errorf("create sync key pair: %w", err)
	}
	hostKey, err := a.creds.HostKey()
	if err != nil {
		res.Warnings = append(res.Warnings, "the leader cannot pin this node's sync host key, so sync to this node will fail after a switchover: "+err.Error())
	}

	// A standby never runs Synapse.
	log.Info("stopping Synapse: this node becomes a standby")
	if err := a.gate.Stop(ctx); err != nil {
		return res, fmt.Errorf("stop Synapse: %w", err)
	}

	log.Info("registering with the leader")
	resp, err := client.Join(ctx, api.JoinRequest{
		NodeID:          a.cfg.NodeID,
		APIAddress:      a.advertiseAPI(),
		PostgresAddress: a.cfg.Postgres.AdvertiseAddress,
		SyncTarget:      a.advertiseSync(),
		SyncPublicKey:   pub,
		SyncHostKey:     hostKey,
		ProtocolVersion: api.ProtocolVersion,
	})
	if err != nil {
		return res, fmt.Errorf("register with the leader: %w", err)
	}
	if resp.ReplicationPassword == "" || resp.PostgresAddress == "" || resp.Epoch == 0 {
		return res, errors.New("the leader's join response is incomplete")
	}
	primary, err := primaryAt(resp.PostgresAddress)
	if err != nil {
		return res, err
	}

	// Store secrets and the peer.
	if err := writeSecret(a.cfg.ClusterTokenFile, req.Token); err != nil {
		return res, err
	}
	if err := writeSecret(a.cfg.Postgres.ReplicationPasswordFile, resp.ReplicationPassword); err != nil {
		return res, err
	}
	info := PeerInfo{
		NodeID:          resp.NodeID,
		APIAddress:      req.Peer,
		PostgresAddress: resp.PostgresAddress,
		SyncTarget:      resp.SyncTarget,
		SyncPublicKey:   resp.SyncPublicKey,
		SyncHostKey:     resp.SyncHostKey,
		UpdatedAt:       a.now().UTC(),
	}
	if err := a.registry.Save(info); err != nil {
		return res, err
	}
	a.setCluster(req.Token, &info)
	if err := a.creds.InstallPeer(ctx, info); err != nil {
		return res, fmt.Errorf("install the leader's sync credentials: %w", err)
	}

	// Build the replica.
	pg = a.setReplicationPassword(resp.ReplicationPassword)
	if err := pg.Stop(ctx); err != nil {
		return res, fmt.Errorf("stop Postgres for the base backup: %w", err)
	}
	slot := postgres.SlotName(a.cfg.NodeID)
	log.Info("taking a base backup from the leader", "slot", slot)
	if err := pg.BaseBackup(ctx, primary, slot, req.Overwrite); err != nil {
		return res, fmt.Errorf("base backup: %w", err)
	}
	if err := pg.Start(ctx); err != nil {
		return res, fmt.Errorf("start Postgres as a replica: %w", err)
	}
	wctx, cancel := context.WithTimeout(ctx, streamWait)
	err = pg.WaitStreaming(wctx)
	cancel()
	if err != nil {
		return res, fmt.Errorf("wait for streaming: %w", err)
	}
	if err := a.creds.EnsureSentinel(); err != nil {
		res.Warnings = append(res.Warnings, "sync sentinel not created: "+err.Error())
	}
	st, err := a.lead.Join(resp.Epoch)
	if err != nil {
		return res, err
	}
	log.Info("joined: this node is a standby", "epoch", st.Epoch)
	if err := a.reconcile(ctx); err != nil {
		res.Warnings = append(res.Warnings, "first reconcile: "+err.Error())
	}
	res.NodeID, res.Leader, res.Epoch, res.Streaming = st.NodeID, resp.NodeID, st.Epoch, true
	return res, nil
}

// --- switchover ----------------------------------------------------------------

// SwitchoverRequest moves leadership to the standby with no data loss.
type SwitchoverRequest struct{}

// SwitchoverResult reports a completed switchover.
type SwitchoverResult struct {
	OldLeader string   `json:"old_leader"`
	NewLeader string   `json:"new_leader"`
	Epoch     uint64   `json:"epoch"`
	FinalLSN  string   `json:"final_lsn"`
	Warnings  []string `json:"warnings,omitempty"`
}

// ErrNoLeader wraps a switchover failure after the point of no return.
var ErrNoLeader = errors.New("no node is leader")

// ErrResumed wraps a switchover that the standby refused and from which the
// old leader resumed: the switchover did not happen, and service is back
// where it was, at the next epoch.
var ErrResumed = errors.New("the old leader resumed")

// Switchover hands leadership to the standby (D7, D15). Before the point of
// no return a failure restores Synapse here; after it, the node never
// serves again on its own and the operator recovers with promote.
func (a *Agent) Switchover(ctx context.Context, _ SwitchoverRequest) (SwitchoverResult, error) {
	if a.am != nil && !a.am.witness {
		return a.autoSwitchover(ctx)
	}
	if err := a.refuseInAutoMode(RouteSwitchover); err != nil {
		return SwitchoverResult{}, err
	}
	var res SwitchoverResult
	if err := a.acquire(ctx, "switchover"); err != nil {
		return res, err
	}
	defer a.release()
	log := a.log.With("op", "switchover")

	st := a.lead.Current()
	if st.Role != leadership.RoleLeader {
		return res, refuse("this node is %s; run switchover on the leader", st.Role)
	}
	peer, info := a.peerClient()
	if peer == nil {
		return res, refuse("no standby has joined; there is nothing to switch over to")
	}
	res.OldLeader, res.NewLeader = st.NodeID, info.NodeID

	// Preflight: nothing is touched until it passes.
	ps, err := peer.State(ctx)
	if err != nil {
		return res, refuse("preflight: cannot reach the standby %s: %v; Synapse keeps running here", info.NodeID, err)
	}
	if ps.NodeID != info.NodeID {
		return res, refuse("preflight: the peer answers as %q, but %q is registered", ps.NodeID, info.NodeID)
	}
	if ps.Role != string(leadership.RoleStandby) || ps.Epoch != st.Epoch {
		return res, refuse("preflight: the peer is %s at epoch %d, not a standby at epoch %d", ps.Role, ps.Epoch, st.Epoch)
	}
	pg := a.postgres()
	pst, err := pg.Status(ctx)
	if err != nil {
		return res, refuse("preflight: cannot read Postgres status: %v", err)
	}
	if !pst.Running || pst.InRecovery {
		return res, refuse("preflight: Postgres here is not a running primary")
	}
	slot := postgres.SlotName(info.NodeID)
	rep, ok := pst.Replica(slot)
	if !ok || rep.State != "streaming" {
		return res, refuse("preflight: the standby is not streaming (connected: %v, state: %q); Synapse keeps running here", ok, rep.State)
	}
	if rep.LagBytes < 0 || rep.LagBytes > a.cfg.Replication.SwitchoverMaxLagBytes {
		return res, refuse("preflight: the standby is %d bytes behind, more than replication.switchover_max_lag_bytes (%d)",
			rep.LagBytes, a.cfg.Replication.SwitchoverMaxLagBytes)
	}
	a.mu.Lock()
	syncer, syncErr := a.syncer, a.syncErr
	a.mu.Unlock()
	if syncer == nil {
		return res, refuse("preflight: file sync to the standby is not set up (%s); a switchover needs a final sync", errString(syncErr))
	}

	// Before the point of no return: any failure restores service here.
	log.Info("pausing sync and stopping Synapse")
	a.pauseSync()
	abort := func(step string, cause error) (SwitchoverResult, error) {
		log.Warn("switchover aborted before the point of no return; restoring service here", "step", step, "error", cause)
		a.resumeSync()
		if err := a.reconcile(ctx); err != nil {
			log.Error("restoring service after the abort", "error", err)
			return res, fmt.Errorf("switchover aborted at %s: %w; restoring Synapse here also failed: %w", step, cause, err)
		}
		return res, fmt.Errorf("switchover aborted at %s, %s is still leader and Synapse was restarted: %w", step, st.NodeID, cause)
	}
	a.withdraw(ctx)
	if err := a.gate.Stop(ctx); err != nil {
		return abort("stop Synapse", err)
	}
	log.Info("final file sync")
	// A temporary name resolution failure is tried again, briefly
	// (finalSync, D55); any other failure aborts.
	if err := finalSync(ctx, syncer, log); err != nil {
		return abort("final sync", err)
	}

	// Point of no return.
	if _, err := a.lead.BeginDemote(); err != nil {
		return abort("persist demoting", err)
	}
	a.noteState(a.lead.Current())
	log.Warn("switchover: past the point of no return; this node is demoting")
	noLeader := func(step string, cause error) (SwitchoverResult, error) {
		log.Error("switchover failed after the point of no return", "step", step, "error", cause)
		a.resumeSync()
		return res, fmt.Errorf("%w: switchover failed at %s after the point of no return: %w. "+
			"Check `synha status` on both nodes, then run `synha promote` on this node (it holds every committed transaction) "+
			"or on %s", ErrNoLeader, step, cause, info.NodeID)
	}
	// Until the standby has been asked to take over it is certainly still a
	// standby, so a failure up to that point is undone here: this node
	// resumes, after the standby confirms that it stands by.
	unasked := func(step string, cause error) (SwitchoverResult, error) {
		return a.resumeAfterRefusal(ctx, log, res, st, info.NodeID, peer,
			"switchover failed at "+step+" before the standby was asked to take over", cause, noLeader)
	}
	if err := pg.Stop(ctx); err != nil {
		a.refreshPG(ctx)
		return unasked("stop Postgres", err)
	}
	// The standby checks this node's reported state before it promotes.
	a.refreshPG(ctx)
	cd, err := pg.ControlData(ctx)
	if err != nil {
		return unasked("read the control file", err)
	}
	if !cd.CleanShutdown() {
		return unasked("read the control file", fmt.Errorf("the database did not shut down cleanly (state %q)", cd.State))
	}
	res.FinalLSN = cd.Checkpoint.String()

	log.Info("asking the standby to take over", "final_lsn", res.FinalLSN)
	ns, err := peer.SwitchoverPromote(ctx, api.SwitchoverPromoteRequest{FromNodeID: st.NodeID, Epoch: st.Epoch, LSN: res.FinalLSN})
	if err != nil {
		// The answer may have been lost after the peer took over.
		if again, serr := peer.State(ctx); serr == nil && again.Role == string(leadership.RoleLeader) && again.Epoch > st.Epoch {
			log.Warn("the takeover request failed but the standby is leader; continuing", "error", err)
			ns = again
		} else if takeoverRefused(err) {
			return a.resumeAfterRefusal(ctx, log, res, st, info.NodeID, peer, "switchover refused by "+info.NodeID, err, noLeader)
		} else {
			return noLeader("standby takeover", err)
		}
	}
	if ns.Role != string(leadership.RoleLeader) || ns.Epoch <= st.Epoch {
		return noLeader("standby takeover", fmt.Errorf("the standby reports %s at epoch %d", ns.Role, ns.Epoch))
	}
	res.Epoch = ns.Epoch
	nst, _, err := a.lead.Observe(ns.Epoch)
	if err != nil {
		log.Error("adopt the new epoch", "error", err)
	} else {
		a.noteState(nst)
	}
	a.resumeSync()

	// Follow the new primary without a rebuild: the shutdown was clean and
	// the standby replayed all of it.
	primary, err := primaryAt(info.PostgresAddress)
	if err == nil {
		log.Info("following the new primary")
		err = pg.Follow(ctx, primary, postgres.SlotName(st.NodeID))
	}
	if err != nil {
		return res, fmt.Errorf("%s is now leader at epoch %d, but this node could not follow it: %w; run `synha rejoin` here",
			info.NodeID, ns.Epoch, err)
	}
	if _, err := a.lead.BecomeStandby(ns.Epoch); err != nil {
		return res, fmt.Errorf("%s is now leader at epoch %d, but recording this node as standby failed: %w; run `synha rejoin` here",
			info.NodeID, ns.Epoch, err)
	}
	log.Info("switchover complete", "new_leader", info.NodeID, "epoch", ns.Epoch)
	if err := a.reconcile(ctx); err != nil {
		res.Warnings = append(res.Warnings, "reconcile: "+err.Error())
	}
	return res, nil
}

// --- promote -------------------------------------------------------------------

// PromoteRequest makes this node the leader.
type PromoteRequest struct {
	// Confirm is the operator's agreement to the promotion after seeing
	// the lag. Every promote that changes anything needs it.
	Confirm bool `json:"confirm"`
	// ConfirmOldLeaderDown is the operator's statement that the old leader
	// is not running, needed when it cannot be reached. It implies Confirm.
	ConfirmOldLeaderDown bool `json:"confirm_old_leader_down"`
}

// PromoteResult reports a promote.
type PromoteResult struct {
	// NothingToDo is set when the node was already leader.
	NothingToDo bool   `json:"nothing_to_do,omitempty"`
	Message     string `json:"message"`
	NodeID      string `json:"node_id"`
	Epoch       uint64 `json:"epoch"`
	// OldLeader is how the previous leader was dealt with.
	OldLeader string `json:"old_leader,omitempty"`
	// LastContact is when the peer last answered.
	LastContact *time.Time `json:"last_contact,omitempty"`
	// ReplayAge is how old the last replayed transaction was at promotion.
	ReplayAge string `json:"replay_age,omitempty"`
	// LagBytesAtLastContact is how far behind this node was the last time
	// the peer answered, or -1 when unknown.
	LagBytesAtLastContact int64 `json:"lag_bytes_at_last_contact"`
	SynapseRunning        bool  `json:"synapse_running"`
	// PeerNeedsRejoin is set when the old leader will not follow this node
	// by itself: it was demoted or may be running, and `synha rejoin` on it
	// is the way back.
	PeerNeedsRejoin bool     `json:"peer_needs_rejoin,omitempty"`
	Warnings        []string `json:"warnings,omitempty"`
}

// Promote makes this standby or demoting node the leader (D15), fencing
// the old leader first (D5 rule 3). It refuses to take over from a
// reachable leader unless this node is an up-to-date streaming replica of
// it, and it asks the operator to confirm every promotion that changes
// anything.
// confirmSilent keeps trying to reach a peer that did not answer, for the
// declare-down window, and returns the first observation in which it did,
// or the last silent one. Promote calls it before it accepts the operator's
// word that the peer is down.
func (a *Agent) confirmSilent(ctx context.Context, o observation) observation {
	silent := func(o observation) bool { return o.peerKnown && !o.peer.Reachable && !o.peerAnswered }
	if !silent(o) || a.downWindow <= 0 {
		return o
	}
	every := min(declareDownEvery, a.downWindow/4)
	a.log.Info("the peer does not answer; trying again before accepting that it is down",
		"op", "promote", "window", a.downWindow.String(), "error", errString(o.peerErr))
	deadline := time.Now().Add(a.downWindow)
	for time.Now().Before(deadline) {
		t := time.NewTimer(every)
		select {
		case <-ctx.Done():
			t.Stop()
			return o
		case <-t.C:
		}
		if o = a.observe(ctx, true); !silent(o) {
			a.log.Info("the peer answered after all; it is not down", "op", "promote")
			return o
		}
	}
	return o
}

func (a *Agent) Promote(ctx context.Context, req PromoteRequest) (PromoteResult, error) {
	if a.am != nil && !a.am.witness {
		return a.autoPromote(ctx, req)
	}
	if err := a.refuseInAutoMode(RoutePromote); err != nil {
		return PromoteResult{}, err
	}
	res := PromoteResult{NodeID: a.cfg.NodeID, LagBytesAtLastContact: -1}
	if err := a.acquire(ctx, "promote"); err != nil {
		return res, err
	}
	defer a.release()
	log := a.log.With("op", "promote")

	st := a.lead.Current()
	if st.Role == leadership.RoleLeader {
		res.NothingToDo, res.Epoch = true, st.Epoch
		res.Message = fmt.Sprintf("this node is already leader at epoch %d; nothing to do", st.Epoch)
		return res, nil
	}

	o := a.observe(ctx, true)
	if req.ConfirmOldLeaderDown {
		o = a.confirmSilent(ctx, o)
	}
	if o.peerKnown && !o.peer.Reachable && o.peerAnswered {
		return res, refuse("the peer answered but could not report its state (%v); it is up, so it cannot be declared down. "+
			"Fix that first; nothing was changed", o.peerErr)
	}
	d := fencing.CheckPromote(st, o.peer, o.record, req.ConfirmOldLeaderDown)
	a.fillLag(ctx, &res)
	newEpoch := d.ClusterEpoch + 1

	demote := false
	switch d.Action {
	case fencing.PromoteRefuse:
		return res, refuse("%s; nothing was changed", d.Reason)
	case fencing.PromoteNeedConfirmation:
		return res, &ConfirmationRequiredError{Operation: "promote", Field: "confirm_old_leader_down",
			Prompt: a.downPrompt(d, res, o)}
	case fencing.PromoteDemotePeer:
		// Taking over from a running leader discards whatever this node
		// has not received. Only an up-to-date streaming replica may.
		lag, problem := a.replicaLag(ctx, o.peerState)
		if problem != "" {
			how := "reachable"
			if o.peerState.Healthy {
				how = "healthy"
			}
			return res, refuse("leader %[1]s is %[2]s and this node is not an up-to-date replica of it (%[3]s); "+
				"promoting now would discard the leader's newer data. For a planned move run `synha switchover` on %[1]s; "+
				"to bring this node back run `synha rejoin` here. Nothing was changed.", o.peer.NodeID, how, problem)
		}
		if !req.Confirm {
			return res, &ConfirmationRequiredError{Operation: "promote", Field: "confirm",
				Prompt: a.takeoverPrompt(o, lag, res, newEpoch)}
		}
		demote = true
		res.OldLeader = "demoted"
		res.PeerNeedsRejoin = true
	case fencing.PromoteProceed:
		switch {
		case o.peer.Reachable:
			if !req.Confirm {
				return res, &ConfirmationRequiredError{Operation: "promote", Field: "confirm",
					Prompt: a.peerNotLeaderPrompt(o, res, newEpoch)}
			}
			res.OldLeader = "peer is not leader"
			if o.peerState.SynapseRunning || o.peerState.PostgresWritable {
				// Not leader, but it has a writer running: fence it too.
				demote = true
				res.OldLeader = "peer fenced"
			}
			res.PeerNeedsRejoin = demote || o.peer.Role == leadership.RoleDemoting
		default:
			// The operator declared the old leader down, which is also the
			// confirmation of the promotion.
			res.OldLeader = "declared down by the operator"
			res.PeerNeedsRejoin = true
			log.Warn("operator override: promoting without fencing the old leader",
				"check", "promotion fence", "time", a.now().UTC().Format(time.RFC3339),
				"role", st.Role, "epoch", st.Epoch, "peer_error", errString(o.peerErr),
				"last_contact", describeTime(a.lastContact()))
		}
	}

	if demote {
		peer, _ := a.peerClient()
		if peer == nil {
			return res, refuse("the peer must be demoted but no peer is registered")
		}
		log.Info("demoting the peer", "peer", o.peer.NodeID, "epoch", newEpoch)
		ns, err := peer.Demote(ctx, api.DemoteRequest{Epoch: newEpoch, Reason: "synha promote on " + a.cfg.NodeID})
		if err != nil {
			return res, refuse("could not demote %s: %v; nothing was changed here", o.peer.NodeID, err)
		}
		down := !ns.SynapseRunning && !ns.PostgresWritable
		if o.peer.Role == leadership.RoleLeader {
			down = down && !ns.PostgresRunning
		}
		if !down {
			return res, refuse("%s did not confirm that Synapse and Postgres are stopped (synapse running: %v, postgres running: %v); "+
				"nothing was changed here", ns.NodeID, ns.SynapseRunning, ns.PostgresRunning)
		}
	}

	pg := a.postgres()
	running, err := pg.Running(ctx)
	if err != nil {
		return res, err
	}
	if !running {
		log.Info("starting Postgres")
		if err := pg.Start(ctx); err != nil {
			return res, fmt.Errorf("start Postgres: %w", err)
		}
	}
	inRec, err := pg.InRecovery(ctx)
	if err != nil {
		return res, err
	}
	if inRec {
		if pst, err := pg.Status(ctx); err == nil && pst.ReceiveLSN > 0 {
			log.Info("letting received WAL finish replaying", "receive_lsn", pst.ReceiveLSN)
			wctx, cancel := context.WithTimeout(ctx, replayWait)
			if err := pg.WaitReplayed(wctx, pst.ReceiveLSN); err != nil {
				res.Warnings = append(res.Warnings, "not all received WAL was replayed before promotion: "+err.Error())
			}
			cancel()
			if pst.ReplayAge >= 0 {
				res.ReplayAge = pst.ReplayAge.Round(time.Second).String()
			}
		}
		log.Info("promoting Postgres")
		if err := pg.Promote(ctx); err != nil {
			return res, fmt.Errorf("promote Postgres: %w", err)
		}
	}
	if err := pg.SetSynchronous(ctx, ""); err != nil {
		return res, fmt.Errorf("turn synchronous replication off: %w", err)
	}
	nst, err := a.lead.Promote(d.ClusterEpoch)
	if err != nil {
		return res, err
	}
	a.mu.Lock()
	a.confirmedEpoch = nst.Epoch
	a.mu.Unlock()
	log.Warn("promoted: this node is leader", "epoch", nst.Epoch, "old_leader", res.OldLeader)
	if _, info := a.peerClient(); info != nil {
		if err := pg.EnsureSlot(ctx, postgres.SlotName(info.NodeID)); err != nil {
			res.Warnings = append(res.Warnings, "could not create the peer's replication slot: "+err.Error())
		}
	}
	if err := a.reconcile(ctx); err != nil {
		res.Warnings = append(res.Warnings, "reconcile: "+err.Error())
	}
	res.Epoch = nst.Epoch
	res.SynapseRunning = a.gate.Status().Running
	res.Message = fmt.Sprintf("this node is leader at epoch %d", nst.Epoch)
	return res, nil
}

// replicaLag reports how far this node's replay position is behind the
// peer's reported WAL position. problem is non-empty, and says what was
// found, unless this node is a running, streaming replica whose lag is
// known and within replication.switchover_max_lag_bytes.
func (a *Agent) replicaLag(ctx context.Context, peer api.NodeState) (lag int64, problem string) {
	pst, err := a.postgres().Status(ctx)
	switch {
	case err != nil:
		return -1, "cannot read the local Postgres status: " + err.Error()
	case !pst.Running:
		return -1, "Postgres is stopped here"
	case !pst.InRecovery:
		return -1, "Postgres here is a primary, not a replica"
	case !pst.Streaming:
		return -1, "Postgres here is a replica that is not streaming from the leader" + prefixedWith(": ", pst.StreamingNote())
	}
	theirs, err := postgres.ParseLSN(peer.WALPosition)
	if peer.WALPosition == "" || err != nil {
		return -1, "the leader did not report its WAL position, so the lag is unknown"
	}
	if theirs > pst.ReplayLSN {
		lag = int64(theirs - pst.ReplayLSN) //nolint:gosec // WAL distances are far below 2^63
	}
	if limit := a.cfg.Replication.SwitchoverMaxLagBytes; lag > limit {
		return lag, fmt.Sprintf("it is %d bytes behind, more than replication.switchover_max_lag_bytes (%d)", lag, limit)
	}
	return lag, ""
}

// syncNote says what file sync has not copied from the peer.
func syncNote(peer api.NodeState, known bool) string {
	when := "unknown"
	if known && !peer.LastMediaSync.IsZero() {
		when = peer.LastMediaSync.UTC().Format(time.RFC3339)
	}
	return fmt.Sprintf("Files uploaded on %s since its last successful media sync (%s) are not copied here: "+
		"unlike `synha switchover`, promote runs no final file sync.", orDefault(peer.NodeID, "the old leader"), when)
}

func (a *Agent) takeoverPrompt(o observation, lag int64, res PromoteResult, newEpoch uint64) string {
	var b strings.Builder
	health := "reachable"
	if o.peerState.Healthy {
		health = "healthy"
	}
	fmt.Fprintf(&b, "The %s leader %s will be stopped and this node takes over as leader at epoch %d.\n",
		health, o.peer.NodeID, newEpoch)
	fmt.Fprintf(&b, "This node is %d bytes of WAL behind it", lag)
	if res.ReplayAge != "" {
		fmt.Fprintf(&b, " (last replayed transaction committed %s ago)", res.ReplayAge)
	}
	b.WriteString("; the leader's remaining WAL is replayed here before promotion.\n")
	b.WriteString(syncNote(o.peerState, true) + "\n")
	fmt.Fprintf(&b, "%s then stays out of service as `demoting`, with Synapse and Postgres stopped. It does not follow "+
		"this node by itself: run `synha rejoin` on it to make it a standby.\n", o.peer.NodeID)
	fmt.Fprintf(&b, "For a planned move, `synha switchover` on %s is the right command.", o.peer.NodeID)
	return b.String()
}

func (a *Agent) peerNotLeaderPrompt(o observation, res PromoteResult, newEpoch uint64) string {
	var b strings.Builder
	ps := o.peerState
	fmt.Fprintf(&b, "Peer %s is %s at epoch %d, not leader. This node becomes leader at epoch %d.\n",
		o.peer.NodeID, ps.Role, ps.Epoch, newEpoch)
	if ps.SynapseRunning || ps.PostgresWritable {
		b.WriteString("The peer still runs Synapse or a writable database; it is stopped first.\n")
	}
	if res.LagBytesAtLastContact >= 0 {
		fmt.Fprintf(&b, "Lag behind the peer at last contact: %d bytes.\n", res.LagBytesAtLastContact)
	} else {
		b.WriteString("Lag behind the peer: unknown.\n")
	}
	if res.ReplayAge != "" {
		fmt.Fprintf(&b, "The last transaction replayed here committed %s ago.\n", res.ReplayAge)
	}
	switch {
	case ps.SynapseRunning || ps.PostgresWritable:
		b.WriteString("Database changes the peer has and this node lacks are lost. Once it is stopped it stays out of " +
			"service until you run `synha rejoin` on it.\n")
	case ps.Role == string(leadership.RoleDemoting):
		b.WriteString("The peer is out of service until you run `synha rejoin` on it.\n")
	}
	b.WriteString(syncNote(ps, true))
	return b.String()
}

func (a *Agent) lastContact() time.Time {
	a.mu.Lock()
	t := a.contact.at
	p := a.peer
	a.mu.Unlock()
	if p != nil && p.LastContact().After(t) {
		t = p.LastContact()
	}
	return t
}

func (a *Agent) fillLag(ctx context.Context, res *PromoteResult) {
	if t := a.lastContact(); !t.IsZero() {
		res.LastContact = &t
	}
	a.mu.Lock()
	if !a.contact.at.IsZero() {
		res.LagBytesAtLastContact = a.contact.lagBytes
	}
	a.mu.Unlock()
	if pst, err := a.postgres().Status(ctx); err == nil && pst.Running && pst.InRecovery && pst.ReplayAge >= 0 {
		res.ReplayAge = pst.ReplayAge.Round(time.Second).String()
	}
}

func (a *Agent) downPrompt(d fencing.PromoteDecision, res PromoteResult, o observation) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s.\n", d.Reason)
	if o.peerErr != nil {
		fmt.Fprintf(&b, "Peer error: %v\n", o.peerErr)
	}
	if res.LastContact != nil {
		fmt.Fprintf(&b, "Last contact with the old leader: %s (%s ago).\n",
			res.LastContact.UTC().Format(time.RFC3339), a.now().Sub(*res.LastContact).Round(time.Second))
	} else {
		b.WriteString("This agent has never been in contact with the old leader.\n")
	}
	if res.LagBytesAtLastContact >= 0 {
		fmt.Fprintf(&b, "At that time this node was %d bytes of WAL behind.\n", res.LagBytesAtLastContact)
	}
	if res.ReplayAge != "" {
		fmt.Fprintf(&b, "The last transaction replayed here committed %s ago; anything the old leader committed later is lost.\n", res.ReplayAge)
	}
	a.mu.Lock()
	last, known := a.contact.state, !a.contact.at.IsZero()
	a.mu.Unlock()
	b.WriteString(syncNote(last, known) + "\n")
	fmt.Fprintf(&b, "This node becomes leader at epoch %d. If the old leader is still running, both nodes serve "+
		"until it can reach this one again. Power it off or isolate it first.\n", d.ClusterEpoch+1)
	b.WriteString("When the old leader comes back it stands down at the higher epoch and stays out of service until you " +
		"run `synha rejoin` on it, which discards any database changes it has that this node lacks.")
	return b.String()
}

// --- rejoin --------------------------------------------------------------------

// RejoinRequest brings a former leader back as a standby.
type RejoinRequest struct {
	// Confirm allows discarding local database changes the leader lacks.
	Confirm bool `json:"confirm"`
}

// RejoinResult reports a completed rejoin.
type RejoinResult struct {
	Method    string   `json:"method"`
	Leader    string   `json:"leader"`
	Epoch     uint64   `json:"epoch"`
	Streaming bool     `json:"streaming"`
	Warnings  []string `json:"warnings,omitempty"`
}

// Rejoin makes this non-leader node a streaming standby of the current
// leader, discarding local changes the leader does not have.
func (a *Agent) Rejoin(ctx context.Context, req RejoinRequest) (RejoinResult, error) {
	if a.am != nil && !a.am.witness {
		return a.autoRejoin(ctx, req)
	}
	if err := a.refuseInAutoMode(RouteRejoin); err != nil {
		return RejoinResult{}, err
	}
	var res RejoinResult
	if err := a.acquire(ctx, "rejoin"); err != nil {
		return res, err
	}
	defer a.release()
	log := a.log.With("op", "rejoin")

	st := a.lead.Current()
	switch st.Role {
	case leadership.RoleLeader:
		return res, refuse("this node is leader; use `synha switchover` to hand leadership over")
	case leadership.RoleUninitialized:
		return res, refuse("this node is not part of a cluster; use `synha join`")
	}
	peer, info := a.peerClient()
	if peer == nil {
		return res, refuse("no peer is registered; nothing was changed")
	}
	ps, err := peer.State(ctx)
	if err != nil {
		return res, refuse("cannot reach the leader %s: %v; nothing was changed", info.NodeID, err)
	}
	switch {
	case ps.NodeID != info.NodeID:
		return res, refuse("the peer answers as %q, but %q is registered; nothing was changed", ps.NodeID, info.NodeID)
	case ps.Role != string(leadership.RoleLeader):
		return res, refuse("the peer %s is %s, not leader; no leader is reachable, nothing was changed", ps.NodeID, ps.Role)
	case ps.Epoch < st.Epoch:
		return res, refuse("the peer is leader at epoch %d, lower than this node's epoch %d; nothing was changed", ps.Epoch, st.Epoch)
	}
	res.Leader = ps.NodeID
	if !req.Confirm {
		return res, &ConfirmationRequiredError{Operation: "rejoin", Field: "confirm", Prompt: fmt.Sprintf(
			"This node becomes a standby of %s (leader at epoch %d). Any database changes on this node that %s does not have "+
				"will be discarded: synha rewinds the database with pg_rewind, or replaces it with a full copy of the leader's "+
				"if rewind fails. Media files the leader lacks are deleted by the next sync.", ps.NodeID, ps.Epoch, ps.NodeID)}
	}
	primary, err := primaryAt(info.PostgresAddress)
	if err != nil {
		return res, err
	}

	a.withdraw(ctx)
	if err := a.gate.Stop(ctx); err != nil {
		return res, fmt.Errorf("stop Synapse: %w", err)
	}
	pg := a.postgres()
	log.Info("rejoining as a replica", "leader", ps.NodeID)
	method, err := pg.Rejoin(ctx, primary, postgres.SlotName(a.cfg.NodeID))
	if err != nil {
		return res, fmt.Errorf("rebuild the database as a replica: %w", err)
	}
	res.Method = string(method)
	wctx, cancel := context.WithTimeout(ctx, streamWait)
	err = pg.WaitStreaming(wctx)
	cancel()
	if err != nil {
		return res, fmt.Errorf("wait for streaming: %w", err)
	}
	if err := a.creds.EnsureSentinel(); err != nil {
		res.Warnings = append(res.Warnings, "sync sentinel: "+err.Error())
	}
	nst, err := a.lead.BecomeStandby(ps.Epoch)
	if err != nil {
		return res, err
	}
	log.Info("rejoined as standby", "epoch", nst.Epoch, "method", method)
	if err := a.reconcile(ctx); err != nil {
		res.Warnings = append(res.Warnings, "reconcile: "+err.Error())
	}
	res.Epoch, res.Streaming = nst.Epoch, true
	return res, nil
}

// --- forced start ----------------------------------------------------------------

// StartRequest starts Synapse on a leader that is waiting for start
// confirmation.
type StartRequest struct {
	// Force bypasses start confirmation. It is required.
	Force bool `json:"force"`
}

// StartResult reports a forced start.
type StartResult struct {
	SynapseRunning bool   `json:"synapse_running"`
	Fence          string `json:"fence"`
	Message        string `json:"message"`
}

// Start bypasses start confirmation on a leader whose peer cannot be
// reached. It never overrides evidence of a higher epoch or a conflict.
func (a *Agent) Start(ctx context.Context, req StartRequest) (StartResult, error) {
	if err := a.refuseInAutoMode(RouteStart); err != nil {
		return StartResult{}, err
	}
	var res StartResult
	if err := a.acquire(ctx, "start"); err != nil {
		return res, err
	}
	defer a.release()

	st := a.lead.Current()
	if st.Role != leadership.RoleLeader {
		return res, refuse("this node is %s, not leader; only a leader can be started", st.Role)
	}
	if !req.Force {
		return res, &ConfirmationRequiredError{Operation: "start", Field: "force", Prompt: "Starting Synapse without confirmation bypasses the check that no other node " +
			"holds a higher epoch. If the peer was promoted while this node was down, both nodes will serve. " +
			"Continue only if you know the peer was not promoted."}
	}
	a.mu.Lock()
	a.forceStart = true
	a.mu.Unlock()
	a.log.Warn("operator override requested: start confirmation will be bypassed",
		"check", "start confirmation", "time", a.now().UTC().Format(time.RFC3339), "role", st.Role, "epoch", st.Epoch)
	err := a.reconcile(ctx)
	a.mu.Lock()
	a.forceStart = false
	f := a.fence
	a.mu.Unlock()
	res.SynapseRunning = a.gate.Status().Running
	res.Fence = f.decision.Action.String()
	res.Message = f.decision.Reason
	if !f.passed {
		return res, refuse("Synapse was not started: %s", f.decision.Reason)
	}
	if err != nil {
		return res, err
	}
	return res, nil
}
