package agent

// Operator commands in auto mode (D16): switchover, promote (a Patroni
// failover) and rejoin (a Patroni reinitialize). Patroni moves the lock; the
// auto loop does the rest, as it does for a move Patroni makes on its own.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// Variables so that tests need not wait.
var (
	// autoServeWait bounds waiting, after Patroni has moved the lock, for the
	// new leader to serve: a claim over an unreleased record waits a lease
	// plus two seconds on top of Patroni's own time.
	autoServeWait = 3 * time.Minute
	// autoRejoinWait bounds waiting for a rebuilt replica to stream.
	autoRejoinWait = 10 * time.Minute
	// autoOpPoll is how often an operation looks while it waits.
	autoOpPoll = time.Second
)

// autoSwitchover hands leadership to the other data node with no Synapse
// overlap and no lease wait: stop Synapse here, run a final file sync, mark
// the leader record released, then ask Patroni for a switchover. Until
// Patroni has accepted, any failure resumes service here.
func (a *Agent) autoSwitchover(ctx context.Context) (SwitchoverResult, error) {
	var res SwitchoverResult
	if err := a.acquire(ctx, "switchover"); err != nil {
		return res, err
	}
	held := true
	defer func() {
		if held {
			a.release()
		}
	}()
	if why := a.storeLostWhy(); why != "" {
		return res, refuse("the coordination store is held as lost (%s); restore the cluster first (runbook \"Restore after losing etcd entirely\")", why)
	}
	log := a.log.With("op", "switchover")
	self := a.cfg.NodeID
	other, ok := a.cfg.OtherData()
	if !ok {
		return res, refuse("auto.members lists no other data node to switch over to")
	}
	res.OldLeader, res.NewLeader = self, other.NodeID
	pc, ec, err := a.autoClients()
	if err != nil {
		return res, refuse("the cluster material is not usable: %v", err)
	}
	v := a.askPatroni(ctx, pc)
	a.serveStep(ctx, a.patroniEvent(v))
	if !v.leader {
		return res, refuse("this node is not the lock-holding primary (%s); run `synha switchover` on the leader", v.why)
	}
	sv := a.readStore(ctx, ec)
	a.serveRead(ctx, sv)
	st := a.serveStatus()
	switch {
	case !sv.ok():
		return res, refuse("the store cannot be read (%v); nothing was changed", sv.err)
	case sv.notHolder(self) != "":
		return res, refuse("%s; nothing was changed", sv.notHolder(self))
	case st.WaitLeft > 0:
		// The wait is owed to the leader before this one, whose Synapse may
		// still run: nothing may cut it short (C2).
		return res, refuse("this node took the leader record over from a leader that did not release it and waits %s more "+
			"before it serves, so that the old leader's Synapse has certainly stopped; try again after that", st.WaitLeft.Round(time.Second))
	case !st.Serving:
		return res, refuse("this node does not serve yet (%s); try again when `synha status` shows it serving", st.Why)
	}
	cl, cerr := a.autoRefreshCluster(ctx, pc, true)
	if why := handoverBlocker(cl, cerr, other.NodeID, a.cfg.Auto.Patroni.MaximumLagOnFailover); why != "" {
		return res, refuse("%s cannot take over: %s; nothing was changed", other.NodeID, why)
	}
	a.mu.Lock()
	syncer := a.syncer
	a.mu.Unlock()

	resume := func(step string, cause error) (SwitchoverResult, error) {
		a.resumeSync()
		a.autoResume(ctx, "switchover aborted before Patroni moved the lock; serving here again")
		log.Warn("switchover aborted", "step", step, "error", cause)
		return res, fmt.Errorf("switchover aborted at %s, %s keeps the lock and Synapse is started here again: %w", step, self, cause)
	}

	// 1. Give the record up, with no claim while Patroni moves the lock, and
	// stop Synapse. The machine releases the record once Synapse is
	// confirmed stopped (rule 4): the other node then starts without a
	// wait, once Patroni gives it the lock.
	log.Info("stopping Synapse for the switchover", "to", other.NodeID)
	a.serveStep(ctx, serve.GiveUp{Why: "switchover to " + other.NodeID, HoldUntil: a.serveClock().Mono + autoHandoverWait})
	a.pauseSync()
	if gst, gerr := a.autoStopAndWithdraw(ctx, "switchover to "+other.NodeID); gerr != nil {
		a.synapseWarnings(gst, gerr)
		return resume("stop Synapse", gerr)
	}
	// 2. The last files. A temporary name resolution failure is tried
	// again, briefly (finalSync, D55); any other failure resumes here.
	if syncer != nil {
		log.Info("final file sync")
		if err := finalSync(ctx, syncer, log); err != nil {
			return resume("final sync", err)
		}
	} else {
		res.Warnings = append(res.Warnings, "file sync is not configured, so no final sync ran: "+a.syncInactive())
	}
	// The WAL position with Synapse down; Patroni's shutdown checkpoint
	// follows it.
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	if ps, err := a.postgres().Status(qctx); err == nil && ps.Running && !ps.InRecovery {
		res.FinalLSN = ps.CurrentLSN.String()
	} else {
		res.FinalLSN = "unknown"
	}
	cancel()
	// 3. Released, or the switchover is not asked for.
	if st := a.serveStatus(); st.Standing != "released" {
		if st.Standing == "gone" {
			a.resumeSync()
			return res, fmt.Errorf("the leader record changed during the switchover; see `synha status`")
		}
		a.serveRun(ctx, []serve.Action{serve.ReadStore{}})
		if st = a.serveStatus(); st.Standing != "released" {
			return resume("release the leader record", fmt.Errorf("the record is %s, not released", orDefault(st.Standing, "not held")))
		}
	}
	// 4. Patroni moves the lock.
	log.Info("asking Patroni for the switchover", "to", other.NodeID)
	// The record is released: a client that goes away now must not turn
	// Patroni's answer into a lost one.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.switchoverTimeout())
	err = pc.Switchover(sctx, self, other.NodeID)
	cancel()
	asked := time.Now()
	var refused *patroni.APIError
	lost := ""
	switch {
	case errors.As(err, &refused) && switchoverRefused(refused):
		return resume("Patroni switchover", err)
	case err != nil:
		lost = fmt.Sprintf(" (its answer to the request was lost: %v)", err)
		res.Warnings = append(res.Warnings, fmt.Sprintf("Patroni's answer to the switchover was lost (%v); waiting for the outcome", err))
	}
	a.resumeSync()
	// The loop runs again from here: Patroni no longer reports this node,
	// and the other node's agent takes over.
	held = false
	a.release()

	// 5. Wait for the other node to serve.
	deadline := time.Now().Add(autoServeWait)
	for {
		sv = a.readStore(ctx, ec)
		if sv.ok() && sv.recFound && sv.recErr == nil && sv.rec.Node == other.NodeID && !sv.rec.Released {
			res.Epoch = sv.rec.Epoch
			if st, ok := a.peerServing(ctx); ok {
				log.Info("switchover complete", "leader", other.NodeID, "epoch", st.Epoch)
				return res, nil
			}
		}
		if sv.ok() && sv.lockFound && sv.lockHolder == self && !a.serveStatus().Holding {
			// Only Patroni's own word that it still leads here says the
			// switchover did not happen; while it stops Postgres it may still
			// be handing the lock over.
			if v := a.evalPatroni(ctx, pc); v.leader {
				return res, fmt.Errorf("the switchover to %s did not happen: Patroni still reports %s as the lock-holding running "+
					"primary %s after it was asked%s. %s serves again now, without a wait (its leader record is its own); nothing "+
					"else was changed. See `synha status` and Patroni's log on %s, then run `synha switchover` again",
					other.NodeID, self, time.Since(asked).Round(time.Second), lost, self, self)
			}
		}
		if time.Now().After(deadline) {
			res.Warnings = append(res.Warnings, fmt.Sprintf("%s did not report serving within %s; see `synha status` on it", other.NodeID, autoServeWait))
			return res, nil
		}
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-time.After(autoOpPoll):
		}
	}
}

// peerServing asks the other data node's agent whether it serves.
func (a *Agent) peerServing(ctx context.Context) (stateEpoch, bool) {
	peer, _ := a.peerClient()
	if peer == nil {
		// No peer API: the record naming it is the best evidence.
		return stateEpoch{}, true
	}
	pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	st, err := peer.State(pctx)
	if err != nil {
		return stateEpoch{}, false
	}
	return stateEpoch{Epoch: st.Epoch}, st.Role == autoRoleLeader && st.SynapseRunning && st.SynapseHealthy
}

type stateEpoch struct{ Epoch uint64 }

func (a *Agent) syncInactive() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.syncErr != nil {
		return a.syncErr.Error()
	}
	return "no peer is registered"
}

// autoPromote asks Patroni for a failover to this node, for when no member
// holds the lock although this node is a replica (Patroni withheld the
// promotion, for example over maximum_lag_on_failover, or because another
// node reserved a newer timeline, D49). It needs quorum and the operator's
// confirmation after seeing the lag; on another node's reservation it
// publishes the operator's acceptance of it first, which the pre_promote hook
// reads (auto_promote_accept.go).
func (a *Agent) autoPromote(ctx context.Context, req PromoteRequest) (PromoteResult, error) {
	self := a.cfg.NodeID
	res := PromoteResult{NodeID: self, LagBytesAtLastContact: -1}
	if err := a.acquire(ctx, "promote"); err != nil {
		return res, err
	}
	held := true
	defer func() {
		if held {
			a.release()
		}
	}()
	if why := a.storeLostWhy(); why != "" {
		return res, refuse("the coordination store is held as lost (%s); restore the cluster first (runbook \"Restore after losing etcd entirely\")", why)
	}
	if h, _ := a.tlHoldNow(); h != nil {
		// D45: as D36 (iv), the hold ends here or with `synha rejoin`.
		return a.tlPromoteHeld(ctx, req, res, *h)
	}
	if ls := a.lapseStatus(); ls != nil {
		// D36: the hold of a node whose lock lapsed ends here only.
		if !req.Confirm && !req.ConfirmOldLeaderDown {
			what := orDefault(ls.Stale, "another node may have served since")
			return res, &ConfirmationRequiredError{Operation: "promote", Field: "confirm", Prompt: fmt.Sprintf(
				"This node's leader lock lapsed while it was gone (%s). Its database may lack what that node accepted, which is "+
					"lost if %s leads now. Its Postgres is held stopped. End the hold and let %s lead?", what, self, self)}
		}
		accepted := a.lapseAccept()
		res.Message = fmt.Sprintf("ended the hold of %s after its lock lapsed (accepted: %s); its Postgres starts at the next tick, "+
			"and Patroni takes the lock if no other member does; run `synha promote --yes` again if this node stays a replica",
			self, accepted)
		return res, nil
	}
	pc, ec, err := a.autoClients()
	if err != nil {
		return res, refuse("the cluster material is not usable: %v", err)
	}
	if v := a.askPatroni(ctx, pc); v.leader {
		res.NothingToDo, res.Message, res.Epoch = true, "this node already holds the leader lock", a.serveStatus().Epoch
		return res, nil
	}
	qctx, cancel := context.WithTimeout(ctx, autoStatusTimeout)
	q := etcdgw.Summarise(ec.Status(qctx))
	cancel()
	if !q.HasQuorum {
		return res, refuse("the coordination store has no quorum (%d of %d members healthy): no node can take the leader lock, "+
			"and a promotion without one would risk two primaries; bring back a second member first", q.Healthy, q.Total)
	}
	sv := a.readStore(ctx, ec)
	switch {
	case !sv.ok():
		return res, refuse("the store cannot be read (%v); nothing was changed", sv.err)
	case sv.lockFound && sv.lockHolder != self:
		return res, refuse("%s holds the leader lock; to move leadership here run `synha switchover` on %s", sv.lockHolder, sv.lockHolder)
	}
	if sv.recFound && sv.recErr == nil {
		res.OldLeader = sv.rec.Node
	}
	cl, cerr := a.autoRefreshCluster(ctx, pc, true)
	if cerr != nil {
		return res, refuse("Patroni's view of the cluster is not available: %v", cerr)
	}
	m, ok := findMember(cl, self)
	if !ok || !isReplicaRole(m.Role) {
		return res, refuse("Patroni does not list this node as a replica (%s); it cannot be promoted", orDefault(m.Role, "not listed"))
	}
	res.LagBytesAtLastContact = m.LagBytes
	acc := a.promoteAcceptanceOf(sv)
	if !req.Confirm && !req.ConfirmOldLeaderDown {
		lag := "an unknown amount"
		if m.LagBytes >= 0 {
			lag = fmt.Sprintf("%d bytes", m.LagBytes)
		}
		return res, &ConfirmationRequiredError{Operation: "promote", Field: "confirm", Prompt: fmt.Sprintf(
			"No member holds the leader lock. This node's replica is %s behind the last leader (%s); transactions it has not "+
				"received are lost.%s Promote %s?", lag, orDefault(res.OldLeader, "unknown"), newerReservationPrompt(acc, m.Timeline), self)}
	}
	if acc != nil {
		// Published whether or not the reservation is above this node's
		// timeline now: the hook compares it with the timeline Postgres
		// replays on, which Patroni's view only approximates.
		if err := a.publishPromoteAcceptance(ctx, acc); err != nil {
			return res, refuse("could not publish the acceptance of the timeline reservation %d in this node's record (%v), which the "+
				"pre_promote hook reads (D49); nothing was changed", acc.Timeline, err)
		}
	}
	a.log.Warn("asking Patroni for a failover to this node", "op", "promote", "lag_bytes", m.LagBytes)
	fctx, cancel := context.WithTimeout(ctx, a.switchoverTimeout())
	err = pc.Failover(fctx, self)
	cancel()
	var unknown *patroni.APIError
	switch {
	case err != nil && errors.As(err, &unknown) && !switchoverRefused(unknown):
		// Patroni waited for the result and saw none yet: after a refused
		// promotion it holds back for ttl, and the failover can still happen.
		res.Warnings = append(res.Warnings, fmt.Sprintf("Patroni did not confirm the failover in time (%v); waiting for it", err))
	case err != nil:
		return res, fmt.Errorf("the failover to %s failed: %w", self, err)
	}
	held = false
	a.release()
	deadline := time.Now().Add(autoServeWait)
	for {
		gs := a.gate.Status()
		st := a.serveStatus()
		if st.Serving && gs.Running && gs.Healthy {
			res.Epoch, res.SynapseRunning = st.Epoch, true
			res.Message = fmt.Sprintf("Patroni promoted %s and it serves at epoch %d", self, st.Epoch)
			return res, nil
		}
		if time.Now().After(deadline) {
			res.Epoch = st.Epoch
			if v := a.askPatroni(ctx, pc); !v.leader {
				res.Message = fmt.Sprintf("Patroni has not promoted %s", self)
				res.Warnings = append(res.Warnings, "this node is not the leader "+autoServeWait.String()+" after the failover "+
					"request; `synha status` says why Patroni withholds it, and the Postgres log shows any refusal of the "+
					"pre_promote hook")
				return res, nil
			}
			res.Message = fmt.Sprintf("Patroni promoted %s; Synapse is not serving yet", self)
			res.Warnings = append(res.Warnings, "Synapse did not report healthy within "+autoServeWait.String()+"; see `synha status`")
			return res, nil
		}
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-time.After(autoOpPoll):
		}
	}
}

// autoRejoin asks Patroni to rebuild this replica from the leader (POST
// /reinitialize), for a replica that cannot catch up by itself. On a node
// held for a timeline collision (D45) it starts the stopped Postgres
// container first, the hold in the node record (the pre_promote hook refuses
// a promotion while it is there), and asks at once. The rejoin completes,
// ending Led and the hold, when this node streams from the leader on the
// leader's timeline (rejoinDone): here, or on a later tick.
func (a *Agent) autoRejoin(ctx context.Context, req RejoinRequest) (RejoinResult, error) {
	self := a.cfg.NodeID
	res := RejoinResult{Method: "patroni reinitialize"}
	if err := a.acquire(ctx, "rejoin"); err != nil {
		return res, err
	}
	held := true
	defer func() {
		if held {
			a.release()
		}
	}()
	if why := a.storeLostWhy(); why != "" {
		return res, refuse("the coordination store is held as lost (%s); restore the cluster first (runbook \"Restore after losing etcd entirely\")", why)
	}
	pc, ec, err := a.autoClients()
	if err != nil {
		return res, refuse("the cluster material is not usable: %v", err)
	}
	if v := a.askPatroni(ctx, pc); v.leader || v.holdsLock {
		return res, refuse("this node holds the leader lock; it is the database the other node rebuilds from, not one to rebuild")
	}
	sv := a.readStore(ctx, ec)
	switch {
	case !sv.ok():
		return res, refuse("the store cannot be read (%v); nothing was changed", sv.err)
	case !sv.lockFound:
		return res, refuse("no member holds the leader lock, so there is no leader to rebuild this node from")
	case sv.lockHolder == self:
		return res, refuse("the store shows this node holding the leader lock; it cannot be rebuilt")
	}
	res.Leader = sv.lockHolder
	if sv.recFound && sv.recErr == nil {
		res.Epoch = sv.rec.Epoch
	}
	hold, _ := a.tlHoldNow()
	if !req.Confirm {
		prompt := fmt.Sprintf("Patroni deletes this node's database and copies it again from %s; changes here that %s does not have are lost. Continue?",
			res.Leader, res.Leader)
		if hold != nil {
			prompt = fmt.Sprintf("This node is held for a timeline collision (D45): it led on timeline %d, and %s led on timeline %d after "+
				"it. Its Postgres container is started, and Patroni deletes this node's database at once and copies it again from %s; "+
				"the writes only this node had are lost. Continue?", hold.Timeline, hold.Leader, hold.Timeline, res.Leader)
		}
		return res, &ConfirmationRequiredError{Operation: "rejoin", Field: "confirm", Prompt: prompt}
	}
	// From here until it completes, the rejoin keeps a held container
	// running and the detection quiet (auto_tlhold.go).
	a.autoNote(func(s *autoStateDisk) { s.Rejoining = a.now().UTC() })
	undo := func() { a.autoNote(func(s *autoStateDisk) { s.Rejoining, s.RejoinReinit = time.Time{}, time.Time{} }) }
	if hold != nil {
		if err := a.publishNodeRecord(ctx); err != nil {
			undo()
			return res, refuse("could not publish the hold in this node's record (%v), which the pre_promote hook relies on while the "+
				"container runs; nothing was started", err)
		}
		if err := a.tlRejoinStart(ctx, pc); err != nil {
			undo()
			return res, err
		}
	}
	a.log.Warn("asking Patroni to rebuild this replica from the leader", "op", "rejoin", "leader", res.Leader, "held", hold != nil)
	reinitAt, cancelled, err := a.reinitialize(ctx, pc, hold != nil)
	if err != nil {
		undo()
		return res, fmt.Errorf("the rebuild did not start: %w", err)
	}
	if cancelled != "" {
		res.Warnings = append(res.Warnings, "Patroni was "+cancelled+"; the rejoin cancelled it and copies the database instead")
	}
	a.autoNote(func(s *autoStateDisk) { s.RejoinReinit = reinitAt })
	held = false
	a.release()
	deadline := time.Now().Add(autoRejoinWait)
	for {
		cl, cerr := a.autoRefreshCluster(ctx, pc, true)
		st, perr := a.postgres().Status(ctx)
		if rejoinDone(self, cl, cerr, st, perr, reinitAt) {
			res.Streaming = true
			a.tlRejoined(ctx, cl.Leader)
			return res, nil
		}
		if time.Now().After(deadline) {
			res.Warnings = append(res.Warnings, "the replica does not stream yet after "+autoRejoinWait.String()+
				"; Patroni may still be copying the database, see `synha status`")
			return res, nil
		}
		select {
		case <-ctx.Done():
			return res, ctx.Err()
		case <-time.After(5 * autoOpPoll):
		}
	}
}

// tlRejoinStart starts the Postgres container a timeline hold keeps stopped,
// for a rejoin, and waits for Patroni to answer.
func (a *Agent) tlRejoinStart(ctx context.Context, pc PatroniClient) error {
	sctx, cancel := context.WithTimeout(ctx, tlRejoinStartWait)
	defer cancel()
	ct, err := a.eng.Find(sctx, a.postgresRef)
	if err != nil {
		return fmt.Errorf("find the Postgres container: %w", err)
	}
	if !ct.Running {
		if err := a.eng.Start(sctx, ct.ID); err != nil {
			return fmt.Errorf("start the Postgres container: %w", err)
		}
		a.log.Warn("started the Postgres container of this node, held for a timeline collision (D45), for the rejoin")
	}
	for {
		if v := a.askPatroni(sctx, pc); v.asked && v.err == nil {
			return nil
		}
		select {
		case <-sctx.Done():
			return fmt.Errorf("no answer from Patroni within %s after the Postgres container started", tlRejoinStartWait)
		case <-time.After(5 * autoOpPoll):
		}
	}
}

// reinitialize asks Patroni to reinitialize; retry: until it accepts or
// tlRejoinStartWait passes (a Patroni that just started may refuse while it
// starts Postgres), else one try. It returns when the accepted request was
// sent: the rebuilt database's postmaster starts after it.
//
// Patroni refuses a reinitialize without force while it runs pg_rewind
// ("running pg_rewind from <leader> already in progress"), and a rewind whose
// source is gone without a reset waits until its connection gives up (D52).
// On that refusal it asks once more at once with force, which makes Patroni
// stop pg_rewind first: the operator confirmed that this node's database is
// deleted and copied again, which also discards what the rewind did. It then
// returns the action it cancelled. Other refusals (a reinitialize already
// running, a start of Postgres) are not forced.
func (a *Agent) reinitialize(ctx context.Context, pc PatroniClient, retry bool) (time.Time, string, error) {
	deadline := time.Now().Add(tlRejoinStartWait)
	for {
		at := a.now().UTC()
		rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := pc.Reinitialize(rctx, false)
		cancel()
		if err == nil {
			return at, "", nil
		}
		if running, ok := rewindRunning(err); ok {
			a.log.Warn("Patroni runs pg_rewind and refuses the reinitialization; asking again with force, which stops the rewind",
				"op", "rejoin", "refusal", err)
			at = a.now().UTC()
			rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			err = pc.Reinitialize(rctx, true)
			cancel()
			if err == nil {
				return at, running, nil
			}
		}
		if !retry || time.Now().After(deadline) {
			return time.Time{}, "", err
		}
		a.log.Info("Patroni does not accept the reinitialization yet; asking again", "error", err)
		select {
		case <-ctx.Done():
			return time.Time{}, "", ctx.Err()
		case <-time.After(5 * autoOpPoll):
		}
	}
}

// rewindRunning reports whether err is Patroni 4.1.5's refusal of a
// reinitialize without force because its running task is a rewind
// (Ha.reinitialize: "<action> already in progress", HTTP 503, with the
// action "running pg_rewind from <leader>"), and returns that action.
func rewindRunning(err error) (string, bool) {
	var ae *patroni.APIError
	if !errors.As(err, &ae) || ae.Status != http.StatusServiceUnavailable {
		return "", false
	}
	action, ok := strings.CutSuffix(ae.Message, " already in progress")
	if !ok || !strings.HasPrefix(action, "running pg_rewind from ") {
		return "", false
	}
	return action, true
}

// tlPromoteHeld ends a timeline hold (D45) on the operator's word: this node
// leads with its own database, and what the node it collided with accepted
// is lost. Only while no other member holds the lock: while one does,
// `synha rejoin` is the way.
func (a *Agent) tlPromoteHeld(ctx context.Context, req PromoteRequest, res PromoteResult, h auto.TimelineHold) (PromoteResult, error) {
	self := a.cfg.NodeID
	_, ec, err := a.autoClients()
	if err != nil {
		return res, refuse("the cluster material is not usable: %v", err)
	}
	sv := a.readStore(ctx, ec)
	switch {
	case !sv.ok():
		return res, refuse("the store cannot be read (%v); nothing was changed", sv.err)
	case sv.lockFound && sv.lockHolder != self:
		return res, refuse("this node is held for a timeline collision (D45), and %s holds the leader lock: run `synha rejoin` here "+
			"to copy its database. `synha promote --yes` ends the hold only while no member holds the lock (%s lost)",
			sv.lockHolder, h.Leader)
	}
	if !req.Confirm && !req.ConfirmOldLeaderDown {
		return res, &ConfirmationRequiredError{Operation: "promote", Field: "confirm", Prompt: fmt.Sprintf(
			"This node is held for a timeline collision (D45): it led on timeline %[1]d, and %[2]s led on timeline %[1]d after it "+
				"(epoch %[3]d). Letting this node lead keeps its own database and loses every write %[2]s accepted since it took over, "+
				"at epoch %[3]d and after. Its Postgres container starts, and Patroni takes the lock if no other member does. End the "+
				"hold and let %[4]s lead?", h.Timeline, h.Leader, h.Epoch, self)}
	}
	a.autoNote(func(s *autoStateDisk) { s.TimelineHold, s.Rejoining, s.RejoinReinit = nil, time.Time{}, time.Time{} })
	a.log.Error("THE TIMELINE HOLD ENDS ON THE OPERATOR'S WORD (`synha promote --yes`): this node may lead with its own database; "+
		"what the other node accepted since it took over is lost", "timeline", h.Timeline, "other", h.Leader, "epoch", h.Epoch)
	a.housekeepSoon.Store(true)
	if err := a.publishNodeRecord(ctx); err != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf("the node record still shows the hold (%v), and the pre_promote hook refuses "+
			"a promotion until the housekeeping loop publishes it, within 15 s", err))
	}
	sctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if ct, err := a.eng.Find(sctx, a.postgresRef); err != nil {
		res.Warnings = append(res.Warnings, "the Postgres container was not found to start it: "+err.Error())
	} else if !ct.Running {
		if err := a.eng.Start(sctx, ct.ID); err != nil {
			res.Warnings = append(res.Warnings, "the Postgres container did not start: "+err.Error())
		}
	}
	res.Message = fmt.Sprintf("ended the timeline hold of %s (accepted: losing what %s accepted at epoch %d and after); its Postgres "+
		"container is started, and Patroni takes the lock if no other member does; run `synha promote --yes` again if this node "+
		"stays a replica", self, h.Leader, h.Epoch)
	return res, nil
}
