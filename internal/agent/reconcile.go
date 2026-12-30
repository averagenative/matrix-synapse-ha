package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/fencing"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/traffic"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// wRole holds the warning about a role that needs the operator.
const wRole = "role"

// ReconcileOnce runs one reconcile tick, waiting for any operation in
// progress to finish first.
func (a *Agent) ReconcileOnce(ctx context.Context) error {
	if a.am != nil {
		return errors.New("auto mode runs AutoOnce, not the manual reconcile")
	}
	if err := a.acquire(ctx, ""); err != nil {
		return err
	}
	defer a.release()
	return a.reconcile(ctx)
}

// reconcile converges the node to its role. The caller holds the semaphore.
func (a *Agent) reconcile(ctx context.Context) error {
	st := a.lead.Current()
	a.noteState(st)

	if st.Role == leadership.RoleUninitialized {
		if err := a.lead.LoadError(); err != nil {
			// Possibly a former member whose state was lost: never serve.
			a.warn.set(wState, "the state file is unusable, so Synapse is kept down: "+err.Error())
			a.receiveSet(0, false, 0)
			a.withdraw(ctx)
			a.dropStartToken("the state file is unusable")
			gst, gerr := a.gate.Reconcile(ctx, synapse.Conditions{})
			a.synapseWarnings(gst, gerr)
			return gerr
		}
		// Never part of a cluster: hands off every container.
		a.warn.clear(wState)
		return nil
	}
	a.warn.clear(wState)
	a.checkPostgresAutoStart(ctx)

	switch st.Role {
	case leadership.RoleLeader:
		return a.reconcileLeader(ctx, st)
	case leadership.RoleStandby:
		return a.reconcileStandby(ctx, st)
	case leadership.RoleDemoting:
		return a.reconcileDemoting(ctx, st)
	}
	return fmt.Errorf("unknown role %q", st.Role)
}

// noteState resets what depends on the role and epoch when they change.
func (a *Agent) noteState(st leadership.State) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if st.Role == a.lastState.Role && st.Epoch == a.lastState.Epoch {
		return
	}
	a.lastState = st
	a.fence.valid = false // look again after every change
	a.fence.passed = false
	a.forceStart = false
	a.pgHold = ""
	a.pushSince = time.Time{} // a new term, if it is one that pushes
	if st.Role != leadership.RoleLeader || a.confirmedEpoch != st.Epoch {
		a.confirmedEpoch = 0
	}
}

// --- leader ------------------------------------------------------------------

func (a *Agent) reconcileLeader(ctx context.Context, st leadership.State) error {
	var errs []error
	a.warn.clear(wRole)
	// D40: a leader takes no pushes (its start guard waits for one to end).
	a.receiveSet(0, false, 0)
	// D42: once it takes pushes again, it keeps what they delete.
	a.rescueServed(true)

	running, err := a.synapseRunning(ctx)
	if err != nil {
		errs = append(errs, err)
	}
	o := a.observe(ctx, false)

	a.mu.Lock()
	confirmed := a.confirmedEpoch == st.Epoch
	force := a.forceStart
	a.mu.Unlock()

	var d fencing.Decision
	var checked string
	switch {
	case !o.peerKnown:
		d = fencing.Decision{Action: fencing.Serve,
			Reason: "no standby has joined, so no other node can hold a higher epoch"}
		checked = "none"
	case running || confirmed:
		d = fencing.CheckRunning(st, o.peer, o.record)
		checked = "running"
		if d.Reason == "" {
			d.Reason = "no higher epoch observed"
		}
	default:
		d = fencing.CheckStart(st, o.peer, o.record, fencing.Policy(a.cfg.Fencing.OnUnconfirmedStart))
		checked = "start"
	}

	if d.Action == fencing.Demote {
		a.setFence(d, checked, false, false)
		return errors.Join(append(errs, a.selfDemote(ctx, d.Epoch, d.Reason))...)
	}

	forced := false
	if d.Action == fencing.Wait && !d.Conflict && force && checked == "start" {
		a.log.Warn("operator override: start confirmation bypassed",
			"check", "start confirmation",
			"time", a.now().UTC().Format(time.RFC3339),
			"role", st.Role, "epoch", st.Epoch,
			"peer_reachable", o.peer.Reachable, "peer_error", errString(o.peerErr),
			"reason", d.Reason)
		d = fencing.Decision{Action: fencing.Serve, Unconfirmed: true,
			Reason: "start confirmation bypassed by the operator (synha start --force): " + d.Reason}
		forced = true
	}
	pass := d.Action == fencing.Serve
	a.setFence(d, checked, pass, forced)
	if pass && !confirmed {
		if d.Unconfirmed && !forced {
			a.log.Warn("starting Synapse although leadership was not confirmed",
				"reason", d.Reason, "setting", "fencing.on_unconfirmed_start")
		}
		a.mu.Lock()
		a.confirmedEpoch = st.Epoch
		a.forceStart = false
		a.mu.Unlock()
	}

	writable := false
	if pass {
		w, err := a.ensurePrimary(ctx)
		if err != nil {
			errs = append(errs, err)
		}
		writable = w
	}

	// Term: a new epoch ends the start back-off (D54).
	cond := synapse.Conditions{Leader: true, FencePassed: pass, PostgresWritable: writable, StartGuard: a.manualStartGuard(st.Epoch),
		Term: st.Epoch}
	if !cond.Allowed() {
		// Withdraw before the gate stops Synapse, and no token (D33).
		a.withdraw(ctx)
		a.dropStartToken("Synapse may not run here")
		a.warn.clear(wSequences)
	}
	gst, gerr := a.gate.Reconcile(ctx, cond)
	a.synapseWarnings(gst, gerr)
	if gerr != nil {
		errs = append(errs, gerr)
	}
	// Routable, not Healthy (D48): see autoTick.
	if cond.Allowed() && gst.Routable {
		a.announce(ctx, st)
	} else {
		a.withdraw(ctx)
	}

	snap := a.refreshPG(ctx)
	if writable {
		if err := a.maintainReplication(ctx, snap); err != nil {
			errs = append(errs, err)
		}
	} else {
		a.warn.clear(wReplication)
	}
	a.syncWarnings()
	return errors.Join(errs...)
}

// selfDemote gives up leadership because a higher epoch exists. The order
// makes a crash at any point leave a node that is durably not leader:
// persist demoting, withdraw, stop Synapse, stop Postgres.
func (a *Agent) selfDemote(ctx context.Context, epoch uint64, reason string) error {
	a.log.Warn("superseded: giving up leadership", "higher_epoch", epoch, "reason", reason)
	st, _, err := a.lead.Observe(epoch)
	a.cancelSync()
	a.dropStartToken("superseded")
	if err != nil {
		// The demotion is not durable, but this node must still stop
		// serving now. The next tick tries to persist again.
		a.withdraw(ctx)
		return errors.Join(fmt.Errorf("persist demotion: %w", err), a.gate.Stop(ctx))
	}
	a.noteState(st)
	a.withdraw(ctx)
	var errs []error
	if err := a.gate.Stop(ctx); err != nil {
		errs = append(errs, fmt.Errorf("stop Synapse: %w", err))
	}
	// Stop Postgres even if Synapse could not be stopped: a Synapse without
	// a database cannot write.
	if err := a.postgres().Stop(ctx); err != nil {
		errs = append(errs, fmt.Errorf("stop Postgres: %w", err))
	}
	a.refreshPG(ctx)
	a.warn.set(wRole, fmt.Sprintf("this node was superseded by epoch %d and gave up leadership; "+
		"run `synha rejoin` to make it a standby of the current leader", epoch))
	a.warn.clear(wFence)
	return errors.Join(errs...)
}

// ensurePrimary starts Postgres if needed and promotes it if it is still in
// recovery after an interrupted promotion. It reports whether Postgres is a
// writable primary.
func (a *Agent) ensurePrimary(ctx context.Context) (bool, error) {
	pg := a.postgres()
	snap := a.refreshPG(ctx)
	if snap.err != nil {
		return false, snap.err
	}
	inRecovery := snap.status.InRecovery
	if !snap.status.Running {
		a.log.Info("starting Postgres")
		if err := pg.Start(ctx); err != nil {
			return false, fmt.Errorf("start Postgres: %w", err)
		}
		r, err := pg.InRecovery(ctx)
		if err != nil {
			return false, err
		}
		inRecovery = r
	}
	if inRecovery {
		a.log.Warn("Postgres is in recovery on the leader; promoting it to finish an interrupted promotion")
		if err := pg.Promote(ctx); err != nil {
			return false, fmt.Errorf("promote Postgres: %w", err)
		}
	}
	w, err := pg.Writable(ctx)
	if err != nil {
		return false, err
	}
	if !w {
		a.warn.set(wPostgres, "Postgres on the leader is running but not writable (default_transaction_read_only?)")
	}
	return w, nil
}

// maintainReplication keeps the standby's slot in place and turns
// synchronous replication on once the standby streams, if configured. The
// configured value is authoritative in both directions: when
// replication.synchronous is off and Postgres still names a synchronous
// standby (left by an earlier configuration), it is cleared. A standby that
// merely drops out never turns synchronous replication off; only the
// configuration does.
func (a *Agent) maintainReplication(ctx context.Context, snap pgSnapshot) error {
	var errs []error
	if !a.cfg.Replication.Synchronous && snap.err == nil && snap.status.Running && snap.status.SynchronousNames != "" {
		a.log.Info("turning synchronous replication off: replication.synchronous is false",
			"was", snap.status.SynchronousNames)
		if err := a.postgres().SetSynchronous(ctx, ""); err != nil {
			errs = append(errs, err)
		}
		snap.status.SynchronousNames = ""
	}
	if err := a.maintainSlotAndSync(ctx, snap); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (a *Agent) maintainSlotAndSync(ctx context.Context, snap pgSnapshot) error {
	_, info := a.peerClient()
	if info == nil {
		a.warn.clear(wReplication)
		return nil
	}
	if snap.err != nil {
		return snap.err
	}
	pg := a.postgres()
	st := snap.status
	slot := postgres.SlotName(info.NodeID)
	var errs []error
	if !hasSlot(st.Slots, slot) {
		a.log.Info("creating the standby's replication slot", "slot", slot)
		if err := pg.EnsureSlot(ctx, slot); err != nil {
			errs = append(errs, err)
		}
	}
	msgs := st.Warnings(slot)
	if a.cfg.Replication.Synchronous && st.SynchronousNames == "" {
		if r, ok := st.Replica(slot); ok && r.State == "streaming" {
			a.log.Info("turning synchronous replication on", "standby", slot)
			if err := pg.SetSynchronous(ctx, slot); err != nil {
				errs = append(errs, err)
			}
		} else {
			msgs = append(msgs, "synchronous replication is configured (replication.synchronous) but not yet in effect: "+
				"it is turned on once the standby streams")
		}
	}
	a.warn.setAll(wReplication, msgs)
	return errors.Join(errs...)
}

func hasSlot(slots []postgres.Slot, name string) bool {
	for _, s := range slots {
		if s.Name == name {
			return true
		}
	}
	return false
}

// --- standby and demoting -----------------------------------------------------

func (a *Agent) reconcileStandby(ctx context.Context, st leadership.State) error {
	var errs []error
	a.warn.clear(wRole)
	a.clearLeaderState(ctx)
	a.dropStartToken("this node is a standby")
	recvGen := a.receiveGen()
	gst, gerr := a.gate.Reconcile(ctx, synapse.Conditions{})
	a.synapseWarnings(gst, gerr)
	if gerr != nil {
		errs = append(errs, gerr)
	}
	// D40: a standby whose Synapse is known stopped takes the leader's
	// pushes; a start guard closes them again.
	a.receiveSet(recvGen, gerr == nil && !gst.Running, st.Epoch)
	if err := a.adoptHigherEpoch(ctx, st); err != nil {
		errs = append(errs, err)
	}
	if err := a.keepReplica(ctx, a.refreshPG(ctx)); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (a *Agent) reconcileDemoting(ctx context.Context, st leadership.State) error {
	var errs []error
	a.warn.set(wRole, "this node is demoting: it has given up leadership and is not yet a standby; "+
		"run `synha rejoin` to make it a standby, or `synha promote` to make it leader again")
	a.clearLeaderState(ctx)
	a.dropStartToken("this node is demoting")
	a.receiveSet(0, false, 0)
	a.rescueServed(true) // D42: it was leader
	gst, gerr := a.gate.Reconcile(ctx, synapse.Conditions{})
	a.synapseWarnings(gst, gerr)
	if gerr != nil {
		errs = append(errs, gerr)
	}
	if err := a.adoptHigherEpoch(ctx, st); err != nil {
		errs = append(errs, err)
	}
	snap := a.refreshPG(ctx)
	if snap.err == nil && snap.status.Running && !snap.status.InRecovery {
		a.log.Warn("stopping Postgres: a demoting node must not have a writable primary")
		if err := a.postgres().Stop(ctx); err != nil {
			errs = append(errs, fmt.Errorf("stop Postgres: %w", err))
		}
		a.refreshPG(ctx)
	}
	return errors.Join(errs...)
}

// clearLeaderState withdraws and stops pushing files: a node that is not
// leader neither serves nor syncs.
func (a *Agent) clearLeaderState(ctx context.Context) {
	a.cancelSync()
	a.withdraw(ctx)
	a.mu.Lock()
	a.fence.passed = false
	a.mu.Unlock()
	a.warn.clear(wFence)
	a.warn.clear(wOverride)
	a.warn.clear(wSync)
}

// adoptHigherEpoch records a higher epoch the peer reports.
func (a *Agent) adoptHigherEpoch(ctx context.Context, st leadership.State) error {
	o := a.observe(ctx, false)
	if !o.peer.Reachable || o.peer.Epoch <= st.Epoch {
		return nil
	}
	a.log.Info("adopting the peer's higher epoch", "epoch", o.peer.Epoch, "peer_role", o.peer.Role)
	nst, _, err := a.lead.Observe(o.peer.Epoch)
	if err != nil {
		return fmt.Errorf("adopt epoch %d: %w", o.peer.Epoch, err)
	}
	a.noteState(nst)
	return nil
}

// keepReplica keeps a standby's Postgres running as a replica, and never as
// a writable primary.
func (a *Agent) keepReplica(ctx context.Context, snap pgSnapshot) error {
	pg := a.postgres()
	switch {
	case snap.err != nil:
		return snap.err
	case snap.status.Running && !snap.status.InRecovery:
		return a.holdPrimary(ctx, "Postgres on this standby was a writable primary, so it was stopped. "+
			"This follows an interrupted promotion. Run `synha promote` to make this node leader, "+
			"or `synha rejoin` to make it a standby again")
	case !snap.status.Running:
		a.mu.Lock()
		hold := a.pgHold
		a.mu.Unlock()
		if hold != "" {
			a.warn.set(wAnomaly, hold)
			return nil
		}
		// Do not start a database that would come up writable.
		cd, err := pg.ControlData(ctx)
		if err != nil {
			return fmt.Errorf("read the Postgres control file: %w", err)
		}
		if !strings.Contains(cd.State, "recovery") {
			msg := fmt.Sprintf("Postgres on this standby is stopped and was last a primary (control file state %q), "+
				"so it is not started. Run `synha rejoin` to rebuild it as a replica, or `synha promote`", cd.State)
			a.mu.Lock()
			a.pgHold = msg
			a.mu.Unlock()
			a.warn.set(wAnomaly, msg)
			return nil
		}
		a.log.Info("starting Postgres as a replica")
		if err := pg.Start(ctx); err != nil {
			return fmt.Errorf("start Postgres: %w", err)
		}
		inRec, err := pg.InRecovery(ctx)
		if err != nil {
			return err
		}
		if !inRec {
			return a.holdPrimary(ctx, "Postgres on this standby started as a writable primary, so it was stopped. "+
				"Run `synha rejoin` to rebuild it as a replica, or `synha promote`")
		}
		a.warn.clear(wAnomaly)
		snap = a.refreshPG(ctx)
	}
	a.warn.clear(wAnomaly)
	if snap.status.Running && !snap.status.Streaming {
		a.warn.set(wReplication, "this standby is not streaming from the leader and is falling behind"+
			prefixedWith(": ", snap.status.StreamingNote()))
	} else {
		a.warn.clear(wReplication)
	}
	return nil
}

func (a *Agent) holdPrimary(ctx context.Context, msg string) error {
	a.log.Error("stopping Postgres: a standby must not have a writable primary", "detail", msg)
	a.mu.Lock()
	a.pgHold = msg
	a.mu.Unlock()
	a.warn.set(wAnomaly, msg)
	err := a.postgres().Stop(ctx)
	a.refreshPG(ctx)
	if err != nil {
		return fmt.Errorf("stop Postgres: %w", err)
	}
	return nil
}

// --- observation --------------------------------------------------------------

// fencePeer returns who to ask about higher epochs. known is false only when
// no peer can exist: none is registered and the node is in its first epoch,
// so no leadership change (which needs a joined standby) has happened.
func (a *Agent) fencePeer() (client PeerClient, expectID string, known bool, problem error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.peer != nil {
		return a.peer, a.peerInfo.NodeID, true, nil
	}
	st := a.lead.Current()
	if a.peerLoadErr == nil && st.Epoch <= 1 {
		return nil, "", false, nil
	}
	problem = a.peerLoadErr
	if problem == nil {
		problem = fmt.Errorf("no peer is registered in %s although the epoch is %d", a.registry.Path(), st.Epoch)
	}
	if a.cfg.Peer.Address != "" {
		// Fall back to the bootstrap address rather than trusting the gap.
		return a.newPeer(a.cfg.Peer.Address, a.token), "", true, problem
	}
	return nil, "", true, problem
}

// observe asks the peer and the leader record for their epochs, at most
// once per fencing.poll_interval unless fresh is set.
func (a *Agent) observe(ctx context.Context, fresh bool) observation {
	a.mu.Lock()
	if !fresh && a.fence.valid && a.now().Sub(a.fence.obs.at) < a.cfg.Fencing.PollInterval {
		o := a.fence.obs
		a.mu.Unlock()
		return o
	}
	a.mu.Unlock()

	o := observation{at: a.now()}
	client, expect, known, problem := a.fencePeer()
	o.peerKnown = known
	switch {
	case client != nil:
		st, err := client.State(ctx)
		switch {
		case err != nil:
			o.peerErr = err
			o.peerAnswered = !api.IsUnreachable(err)
		case st.NodeID == a.cfg.NodeID:
			o.peerErr = fmt.Errorf("the peer address answers as this node (%s)", st.NodeID)
		case expect != "" && st.NodeID != expect:
			o.peerErr = fmt.Errorf("the peer answers as node %q, but %q is registered", st.NodeID, expect)
		default:
			o.peer = fencing.Peer{Reachable: true, NodeID: st.NodeID, Role: leadership.Role(st.Role), Epoch: st.Epoch}
			o.peerState = st
		}
	case known:
		o.peerErr = problem
	}
	if l, err := a.traffic.ReadLeader(ctx); err == nil {
		o.record = fencing.Record{Readable: true, Independent: a.traffic.Independent(), NodeID: l.NodeID, Epoch: l.Epoch}
	} else if !errors.Is(err, traffic.ErrNoRecord) {
		o.recordErr = err
	}

	a.mu.Lock()
	a.fence.obs = o
	a.fence.valid = true
	if o.peer.Reachable {
		a.contact = contactRecord{at: o.at, state: o.peerState, lagBytes: lagBytes(o.peerState, a.pgSnap)}
	}
	last := a.contact.at
	a.mu.Unlock()

	a.peerWarnings(o, last, problem)
	return o
}

// lagBytes is how far the local replay position is behind the peer's WAL
// position, or -1 when either is unknown.
func lagBytes(peer api.NodeState, snap pgSnapshot) int64 {
	if snap.err != nil || !snap.status.Running || !snap.status.InRecovery || peer.WALPosition == "" {
		return -1
	}
	theirs, err := postgres.ParseLSN(peer.WALPosition)
	if err != nil || theirs < snap.status.ReplayLSN {
		return -1
	}
	return int64(theirs - snap.status.ReplayLSN) //nolint:gosec // WAL distances are far below 2^63
}

func (a *Agent) peerWarnings(o observation, last time.Time, problem error) {
	a.warn.set(wPeerRegistry, errString(problem))
	if !o.peerKnown {
		a.warn.clear(wPeer)
		a.warn.clear(wPeerVersion)
		return
	}
	if !o.peer.Reachable {
		_, info := a.peerClient()
		name := "the peer"
		if info != nil {
			name = fmt.Sprintf("peer %s at %s", info.NodeID, info.APIAddress)
		}
		a.warn.set(wPeer, fmt.Sprintf("%s is unreachable (last contact %s): %s", name, describeTime(last), errString(o.peerErr)))
		return
	}
	a.warn.clear(wPeer)
	switch ps := o.peerState; {
	case ps.ProtocolVersion != api.ProtocolVersion:
		a.warn.set(wPeerVersion, fmt.Sprintf("the peer speaks protocol %d and this node %d; upgrade both nodes to the same synha version",
			ps.ProtocolVersion, api.ProtocolVersion))
	case ps.Version != "" && ps.Version != version.Version:
		a.warn.set(wPeerVersion, fmt.Sprintf("the peer runs synha %s and this node %s", ps.Version, version.Version))
	default:
		a.warn.clear(wPeerVersion)
	}
}

func (a *Agent) setFence(d fencing.Decision, checked string, passed, forced bool) {
	a.mu.Lock()
	a.fence.decision = d
	a.fence.checked = checked
	a.fence.passed = passed
	a.fence.forced = forced
	a.fence.at = a.now()
	a.mu.Unlock()

	switch {
	case d.Action == fencing.Wait && d.Conflict:
		a.warn.set(wFence, "leadership conflict: "+d.Reason)
	case d.Action == fencing.Wait:
		a.warn.set(wFence, "Synapse is not started: "+d.Reason+
			"; it starts once the peer answers, or run `synha start --force` if you know the peer was not promoted")
	case d.Conflict:
		a.warn.set(wFence, "leadership conflict: "+d.Reason)
	case d.Unconfirmed:
		a.warn.set(wFence, "serving without confirmed leadership: "+d.Reason)
	default:
		a.warn.clear(wFence)
	}
	if forced {
		a.warn.set(wOverride, fmt.Sprintf("start confirmation was bypassed by the operator at %s", a.now().UTC().Format(time.RFC3339)))
	}
}

// --- helpers ------------------------------------------------------------------

func (a *Agent) refreshPG(ctx context.Context) pgSnapshot {
	st, err := a.postgres().Status(ctx)
	snap := pgSnapshot{at: a.now(), status: st, err: err}
	a.mu.Lock()
	a.pgSnap = snap
	a.mu.Unlock()
	if err != nil {
		a.warn.set(wPostgres, "cannot read Postgres status: "+err.Error())
	} else {
		a.warn.clear(wPostgres)
	}
	return snap
}

func (a *Agent) synapseRunning(ctx context.Context) (bool, error) {
	ct, err := a.eng.Find(ctx, a.synapseRef)
	if err != nil {
		return false, fmt.Errorf("locate Synapse container: %w", err)
	}
	return ct.Running, nil
}

func (a *Agent) synapseWarnings(gst synapse.Status, err error) {
	if gst.Misconfigured != "" {
		a.warn.set(wMisconfigured, "the Synapse container is misconfigured: "+gst.Misconfigured+
			". Set `restart: \"no\"` on the Synapse service and recreate the container; synha will not start it until then")
	} else {
		a.warn.clear(wMisconfigured)
	}
	if err != nil {
		a.warn.set(wSynapse, err.Error())
	} else {
		a.warn.clear(wSynapse)
	}
	a.warn.set(wStartBackoff, startBackoffText(gst))
}

// startBackoffText is the warning for starts of Synapse that failed in a row
// (D54); "" when none did, or when Synapse may not run here.
func startBackoffText(gs synapse.Status) string {
	if gs.StartFailures < 1 {
		return ""
	}
	times := fmt.Sprintf("%d times in a row", gs.StartFailures)
	if gs.StartFailures == 1 {
		times = "once"
	}
	s := fmt.Sprintf("Synapse failed to start %s (the last time: %s)", times, gs.StartFailure)
	switch {
	case !gs.NextStart.IsZero():
		s += "; the agent starts it again at " + gs.NextStart.UTC().Format(time.RFC3339)
	case gs.Running:
		s += "; it was started again at " + describeTime(gs.LastStart) + " and has not passed a health check yet"
	}
	return s + ". The time between starts doubles from 5 s to at most 60 s with each failure, and the count ends when " +
		"Synapse passes a health check or this node's leadership changes; the Synapse container's log says why it failed"
}

// startBackoffNote adds the start back-off (D54) to a problem that says
// Synapse is not running; "" when no start is held back.
func startBackoffNote(gs synapse.Status) string {
	if gs.NextStart.IsZero() {
		return ""
	}
	return fmt.Sprintf(" (%s; the next start is at %s)", synapse.FailedStarts(gs.StartFailures),
		gs.NextStart.UTC().Format(time.RFC3339))
}

// checkPostgresAutoStart warns when the engine would start the Postgres
// container on its own. A Postgres that restarts by itself on a former
// leader comes up as a writable primary without the agent deciding so. A
// container that cannot be found is left to the Postgres status check.
func (a *Agent) checkPostgresAutoStart(ctx context.Context) {
	ct, err := a.eng.Find(ctx, a.postgresRef)
	if err != nil {
		a.warn.clear(wPGMisconfigured)
		return
	}
	if auto, why := a.eng.AutoStart(ct); auto {
		a.warn.set(wPGMisconfigured, "the Postgres container "+ct.Name+" is misconfigured: "+why+
			". Set `restart: \"no\"` on the Postgres service and recreate the container; the engine could start it as a writable primary without synha deciding")
		return
	}
	a.warn.clear(wPGMisconfigured)
}

// Only the leader pushes, so only it can be behind: in auto mode a node that
// is not the leader still has the times of the pushes it made when it was.
// Manual mode calls this on the leader only.
func (a *Agent) syncWarnings() {
	role := autoRoleLeader
	if a.am != nil {
		a.am.mu.Lock()
		role = a.am.role
		a.am.mu.Unlock()
	}
	a.mu.Lock()
	s, serr, info := a.syncer, a.syncErr, a.peerInfo
	// pushSince is kept while the role is unknown: a lost answer from
	// Patroni must not put off the warning of a leader that is behind.
	switch {
	case role == autoRoleStandby:
		a.pushSince = time.Time{}
	case role == autoRoleLeader && a.pushSince.IsZero():
		a.pushSince = a.now()
	}
	since := a.pushSince
	a.mu.Unlock()
	switch {
	case info == nil:
		a.warn.clear(wSync)
	case s == nil:
		a.warn.set(wSync, "file sync is not set up: "+errString(serr))
	case role != autoRoleLeader:
		a.warn.clear(wSync)
	default:
		st := s.Status()
		// Staleness is measured from when this node began to push at the
		// earliest, not from a push of an earlier term.
		if since.After(st.Since) {
			st.Since = since
		}
		a.warn.set(wSync, st.Warning(a.now(), a.cfg.Sync.WarnAfter))
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func describeTime(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return t.UTC().Format(time.RFC3339)
}
