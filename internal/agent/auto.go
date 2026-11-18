package agent

// Automatic mode (design D11 to D16): Patroni holds a leader lock in etcd and
// owns Postgres; this loop runs Synapse where the lock is and nowhere else.
//
// Every tick asks the local Patroni first. A node is leader only when Patroni
// says, in the same tick, that it holds the leader lock AND is the primary AND
// its state is running. Any other answer, an error or no answer at all is
// "not leader": withdraw from the traffic backend, then stop Synapse. That is
// tried on every tick, whatever started Synapse.
//
// A leader serves only under an epoch it has confirmed in the store during the
// current leadership term (D14): the leader record names this node, or this
// node wrote itself into it with a compare-and-swap. A new term always starts
// Synapse as a fresh process: when a claim is needed, Synapse is stopped before
// the write, so a Synapse that ran through someone else's term (and holds
// their stale caches) never carries on under the new epoch.
//
// The loop never starts, stops, promotes or reconfigures Postgres: Patroni does
// that. It only asks Postgres whether it accepts writes.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// AutoStateFileName is the auto loop's own state file in the state directory.
// The manual-mode leadership state file is never written in auto mode.
const AutoStateFileName = "auto-state.json"

const autoStateSchemaVersion = 1

// Every step a tick waits on is bounded, so that a slow store, Patroni or
// engine holds back the next look at Patroni only briefly: Synapse has to be
// down within the margin the lock timing leaves (D15).
// autoQueryTimeout bounds one question to the local Patroni or Postgres. A
// variable so tests of a hanging Patroni need not wait.
var autoQueryTimeout = 2 * time.Second

const (
	// autoStoreTimeout bounds a read or a write of the leader record while
	// this node is not serving under a confirmed epoch.
	autoStoreTimeout = 3 * time.Second
	// A serving leader re-reads the leader record this often, waiting at
	// most autoRecheckTimeout; a standby reads it as often to keep its
	// epoch floor current.
	autoRecheckEvery   = 10 * time.Second
	autoRecheckTimeout = time.Second
	// autoTrafficTimeout bounds an announcement or a withdrawal.
	autoTrafficTimeout = 5 * time.Second
	// autoClusterEvery is how often a leader refreshes Patroni's view of
	// the cluster, for file sync.
	autoClusterEvery = 5 * time.Second
	// autoPeerEvery is how often the peer registry and the cluster token are
	// read again while either is missing (enrolment writes them).
	autoPeerEvery = 10 * time.Second
	// autoHandoverBackoff is the least time between two handover requests,
	// and autoHandoverWait how long Synapse is kept down after one while
	// Patroni moves the lock.
	autoHandoverBackoff = 5 * time.Minute
	autoHandoverWait    = time.Minute
	// autoSwitchoverTimeout bounds the switchover request of a handover.
	autoSwitchoverTimeout = 30 * time.Second
	// etcdRequestTimeout bounds one request to one etcd endpoint.
	etcdRequestTimeout = time.Second
)

// Roles in auto and witness modes, as status and the peer API report them.
const (
	// autoRoleLeader: Patroni reports this node the lock-holding running
	// primary. Whether it serves also depends on its epoch being confirmed.
	autoRoleLeader = "leader"
	// autoRoleStandby: Patroni answers and this node is not the
	// lock-holding running primary.
	autoRoleStandby = "standby"
	// autoRoleUnknown: Patroni does not answer, or cannot be asked.
	autoRoleUnknown = "unknown"
	autoRoleWitness = "witness"
)

func isAutoMode(mode string) bool { return mode == config.ModeAuto || mode == config.ModeWitness }

// --- the loop --------------------------------------------------------------------

// runAuto is Run in auto and witness modes.
func (a *Agent) runAuto(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	witness := a.am.witness
	a.log.Info("agent starting", "version", version.Version, "mode", a.cfg.Mode, "cluster", a.cfg.Auto.Cluster,
		"epoch", a.lead.Current().Epoch)

	var wg sync.WaitGroup
	errc := make(chan error, 3)
	serve := func(name string, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(); err != nil && ctx.Err() == nil {
				errc <- fmt.Errorf("%s: %w", name, err)
			}
		}()
	}
	serve("control socket", func() error {
		return api.ServeUnix(ctx, a.cfg.Listen.Control, a.autoControlHandler(a.ControlHandler()))
	})
	if !witness {
		serve("peer API", func() error { return api.Serve(ctx, a.cfg.Listen.Peer, a.PeerHandler()) })
		if s, ok := a.traffic.(interface {
			Serve(context.Context, string) error
		}); ok && a.cfg.Traffic.Backend == config.TrafficProxy {
			serve("traffic endpoint", func() error { return s.Serve(ctx, a.cfg.Traffic.Proxy.Listen) })
		}
	}

	wg.Add(1)
	go func() { defer wg.Done(); a.autoLoop(ctx) }()
	if !witness {
		wg.Add(1)
		go func() { defer wg.Done(); a.syncLoop(ctx) }()
	}

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
		a.log.Error("agent stopping", "error", err)
	}
	cancel()
	wg.Wait()
	if !witness {
		closePostgres(a.postgres())
	}
	a.log.Info("agent stopped; containers left as they are")
	return err
}

func (a *Agent) autoLoop(ctx context.Context) {
	interval := a.cfg.Auto.Patroni.PollInterval
	if interval <= 0 {
		interval = time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		if a.opsWaiting.Load() == 0 && a.autoTickWatched(ctx, interval) {
			// The lock went away while the tick ran: tick again at once,
			// which stops Synapse.
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// autoTickWatched runs one tick while, on a leader, a watcher keeps asking
// Patroni every interval. A tick can take seconds (a hanging health check, a
// slow store); if Patroni stops reporting the lock meanwhile, the watcher
// cancels the tick so that the next one stops Synapse without waiting for it.
// It reports whether that happened.
func (a *Agent) autoTickWatched(ctx context.Context, interval time.Duration) (lost bool) {
	tctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var interrupted atomic.Bool
	done := make(chan struct{})
	var wg sync.WaitGroup
	if !a.am.witness {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(interval)
			defer t.Stop()
			for {
				select {
				case <-done:
					return
				case <-t.C:
				}
				a.am.mu.Lock()
				active, pc := a.am.term.active, a.am.patroni
				a.am.mu.Unlock()
				if !active || pc == nil {
					continue
				}
				if v := a.evalPatroni(tctx, pc); !v.leader && tctx.Err() == nil {
					a.log.Warn("Patroni stopped reporting this node as the lock-holding primary during a tick; interrupting it",
						"reason", v.why)
					interrupted.Store(true)
					cancel()
					return
				}
			}
		}()
	}
	err := a.AutoOnce(tctx)
	// Cancel first, so that a watcher waiting on Patroni does not hold up
	// the loop; an answer it gets after this does not count.
	cancel()
	close(done)
	wg.Wait()
	lost = interrupted.Load()
	if err != nil && ctx.Err() == nil && !lost {
		a.log.Warn("auto tick", "error", err)
	}
	return lost && ctx.Err() == nil
}

// AutoOnce runs one tick of the auto loop (or the witness loop), waiting for
// any operation in progress to finish first.
func (a *Agent) AutoOnce(ctx context.Context) error {
	if a.am == nil {
		return errors.New("the node is not in auto or witness mode")
	}
	if err := a.acquire(ctx, ""); err != nil {
		return err
	}
	defer a.release()
	if err := ctx.Err(); err != nil {
		return err
	}
	if a.am.witness {
		a.witnessTick()
		return nil
	}
	return a.autoTick(ctx)
}

// autoTick is one tick on a data node. The caller holds the semaphore.
func (a *Agent) autoTick(ctx context.Context) error {
	a.autoReloadPeer()
	pc, ec, err := a.autoClients()
	if err != nil {
		return a.autoNotLeader(ctx, nil, autoRoleUnknown, "the cluster material is not usable: "+err.Error())
	}
	v := a.askPatroni(ctx, pc)
	if err := ctx.Err(); err != nil {
		// The agent is stopping, which leaves every container as it is;
		// a failed question is no news about the lock.
		return err
	}
	if !v.leader {
		return a.autoNotLeader(ctx, ec, v.role, v.why)
	}
	return a.autoLeader(ctx, pc, ec)
}

// askPatroni asks the local Patroni whether this node is the lock-holding
// running primary. Anything but a clear yes is no.
func (a *Agent) askPatroni(ctx context.Context, pc PatroniClient) patroniView {
	v := a.evalPatroni(ctx, pc)
	a.am.mu.Lock()
	a.am.view = v
	a.am.mu.Unlock()
	if v.err != nil {
		a.warn.set(wAutoPatroni, v.why+"; Synapse is kept down")
	} else {
		a.warn.clear(wAutoPatroni)
	}
	if v.err == nil && v.status.Paused {
		a.warn.set(wAutoPaused, "Patroni is paused (maintenance mode): it neither fails over nor demotes a primary that loses the store "+
			"until it is resumed (`patronictl resume`)")
	} else {
		a.warn.clear(wAutoPaused)
	}
	return v
}

// evalPatroni asks Patroni and judges the answers, without recording them.
func (a *Agent) evalPatroni(ctx context.Context, pc PatroniClient) patroniView {
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	defer cancel()
	v := patroniView{at: a.now(), asked: true, role: autoRoleUnknown}
	holds, lerr := pc.HoldsLeaderLock(qctx)
	st, serr := pc.Status(qctx)
	v.status, v.holdsLock = st, holds && lerr == nil
	switch {
	case lerr != nil || serr != nil:
		v.err = errors.Join(lerr, serr)
		v.why = "Patroni does not answer: " + v.err.Error()
	case st.Name != "" && st.Name != a.cfg.NodeID:
		v.err = fmt.Errorf("the Patroni API at %s answers as member %q, not as this node %q; check auto.patroni.url",
			a.cfg.PatroniURL(), st.Name, a.cfg.NodeID)
		v.why = v.err.Error()
	case st.Scope != "" && st.Scope != a.cfg.Auto.Cluster:
		v.err = fmt.Errorf("the Patroni API at %s belongs to cluster %q, not %q; check auto.patroni.url",
			a.cfg.PatroniURL(), st.Scope, a.cfg.Auto.Cluster)
		v.why = v.err.Error()
	case !holds:
		v.role = autoRoleStandby
		v.why = fmt.Sprintf("Patroni reports that this node does not hold the leader lock (role %s, state %s)",
			orDefault(st.Role, "unknown"), orDefault(st.State, "unknown"))
	case !st.IsPrimary():
		v.role = autoRoleStandby
		v.why = fmt.Sprintf("Patroni reports that this node holds the leader lock but its role is %s, not primary",
			orDefault(st.Role, "unknown"))
	case st.State != "running":
		v.role = autoRoleStandby
		v.why = fmt.Sprintf("Patroni reports that this node holds the leader lock as primary but its state is %q, not running",
			st.State)
	default:
		v.leader, v.role = true, autoRoleLeader
	}
	return v
}

// autoNotLeader makes sure a node that is not the lock-holding primary does
// not serve: stop pushing files, withdraw, stop Synapse, in that order. It
// never touches Postgres.
func (a *Agent) autoNotLeader(ctx context.Context, ec EtcdClient, role, why string) error {
	am := a.am
	am.mu.Lock()
	was := am.term
	am.term = autoTerm{}
	am.role, am.why = role, why
	am.mu.Unlock()
	if was.active {
		a.log.Warn("this node is no longer the lock-holding primary; stopping Synapse",
			"reason", why, "epoch", was.epoch, "confirmed", was.confirmed)
	}
	a.cancelSync()
	a.autoWithdraw(ctx)
	gst, gerr := a.autoStopSynapse(ctx)
	a.synapseWarnings(gst, gerr)
	a.warn.clear(wAutoEpoch)
	a.warn.clear(wAutoHandover)
	a.warn.clear(wAutoPGAccepts)
	a.warn.clear(wSync)
	_ = a.autoSave(func(s *autoStateDisk) { s.Role = role })
	if ec != nil {
		a.autoObserveRecord(ctx, ec)
	}
	if gerr != nil {
		return fmt.Errorf("stop Synapse: %w", gerr)
	}
	return nil
}

// autoObserveRecord reads the leader record now and then on a node that is
// not serving, to keep the epoch floor current.
func (a *Agent) autoObserveRecord(ctx context.Context, ec EtcdClient) {
	am := a.am
	am.mu.Lock()
	due := am.recordAt.IsZero() || a.now().Sub(am.recordAt) >= autoRecheckEvery
	if due {
		am.recordAt = a.now()
	}
	am.mu.Unlock()
	if !due {
		return
	}
	rctx, cancel := context.WithTimeout(ctx, autoRecheckTimeout)
	rec, _, found, err := readLeaderRecord(rctx, ec, leaderKey(a.cfg.Auto.Cluster))
	cancel()
	if err == nil && found {
		a.autoNoteHighest(rec.Epoch)
	}
}

// autoLeader runs a tick on a node that Patroni reports as the lock-holding
// running primary.
func (a *Agent) autoLeader(ctx context.Context, pc PatroniClient, ec EtcdClient) error {
	am := a.am
	gs := a.gate.Status()
	am.mu.Lock()
	begun := !am.term.active
	if begun {
		am.term = autoTerm{active: true, since: a.now(), restartBase: gs.Restarts, why: "not confirmed yet"}
	}
	am.role, am.why = autoRoleLeader, ""
	am.mu.Unlock()
	if begun {
		a.log.Info("Patroni reports this node holds the leader lock as the running primary")
	}
	_ = a.autoSave(func(s *autoStateDisk) { s.Role = autoRoleLeader })

	// 1. The epoch (D14).
	epoch, confirmed := a.autoConfirmEpoch(ctx, ec)
	// 2. Postgres accepts writes.
	writable := confirmed && a.autoWritable(ctx)
	am.mu.Lock()
	pending := a.now().Before(am.handover.pendingUntil)
	am.mu.Unlock()
	cond := synapse.Conditions{Leader: true, FencePassed: confirmed && !pending, PostgresWritable: writable}

	if cond.Allowed() {
		// The gate may start Synapse now. The steps above can take seconds,
		// so ask Patroni once more first.
		if now := a.gate.Status(); !now.Running || !now.Healthy {
			if v := a.askPatroni(ctx, pc); !v.leader {
				return a.autoNotLeader(ctx, ec, v.role, v.why)
			}
		}
	} else {
		a.cancelSync()
		a.autoWithdraw(ctx)
	}
	// 3. Synapse, with the manual leader's health supervision.
	gctx, cancel := context.WithTimeout(ctx, a.gateBudget())
	gst, gerr := a.gate.Reconcile(gctx, cond)
	cancel()
	a.synapseWarnings(gst, gerr)
	if err := ctx.Err(); err != nil {
		// Interrupted (the lock went away mid-tick) or stopping: announce
		// nothing on what this tick saw.
		return err
	}
	// 4. Announce only once Synapse is healthy.
	if cond.Allowed() && gst.Running && gst.Healthy {
		a.autoAnnounce(ctx, epoch)
	} else {
		a.autoWithdraw(ctx)
	}
	// 5. File sync follows from mayPush; the cluster view gates it.
	_, _ = a.autoRefreshCluster(ctx, pc, false)
	if cond.Allowed() {
		a.autoHandover(ctx, pc, gst)
	}
	a.syncWarnings()
	return gerr
}

// gateBudget bounds a gate call: a stop and its verification, plus a start or
// a health check.
func (a *Agent) gateBudget() time.Duration {
	return a.cfg.Synapse.StopTimeout + 20*time.Second
}

func (a *Agent) autoStopSynapse(ctx context.Context) (synapse.Status, error) {
	sctx, cancel := context.WithTimeout(ctx, a.gateBudget())
	defer cancel()
	return a.gate.Reconcile(sctx, synapse.Conditions{})
}

func (a *Agent) autoWithdraw(ctx context.Context) {
	tctx, cancel := context.WithTimeout(ctx, autoTrafficTimeout)
	defer cancel()
	a.withdraw(tctx)
}

func (a *Agent) autoAnnounce(ctx context.Context, epoch uint64) {
	tctx, cancel := context.WithTimeout(ctx, autoTrafficTimeout)
	defer cancel()
	a.announce(tctx, leadership.State{NodeID: a.cfg.NodeID, Role: leadership.RoleLeader, Epoch: epoch})
}

// autoWritable asks Postgres whether it accepts writes. It never changes it.
func (a *Agent) autoWritable(ctx context.Context) bool {
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	defer cancel()
	w, err := a.postgres().Writable(qctx)
	switch {
	case err != nil:
		a.warn.set(wAutoPGAccepts, "Patroni reports this node primary, but Postgres could not be checked ("+err.Error()+"), so Synapse is kept down")
		return false
	case !w:
		a.warn.set(wAutoPGAccepts, "Patroni reports this node primary, but Postgres does not accept writes, so Synapse is kept down")
		return false
	}
	a.warn.clear(wAutoPGAccepts)
	return true
}

// autoConfirmEpoch returns the epoch this node serves under and whether it is
// confirmed in the store in this term.
//
// A leader that has confirmed its epoch re-reads the record now and then. If
// the store cannot be read it keeps serving on Patroni's word: Patroni holds
// the lock in the same store and demotes Postgres when it cannot renew it,
// and this loop stops Synapse as soon as Patroni says so. If the record has
// changed (another node or another epoch), this term's confirmation is void:
// Synapse is stopped and the node claims a new epoch.
func (a *Agent) autoConfirmEpoch(ctx context.Context, ec EtcdClient) (uint64, bool) {
	am := a.am
	key := leaderKey(a.cfg.Auto.Cluster)
	am.mu.Lock()
	t := am.term
	am.mu.Unlock()

	if t.confirmed {
		if a.now().Sub(t.verifiedAt) < autoRecheckEvery {
			return t.epoch, true
		}
		rctx, cancel := context.WithTimeout(ctx, autoRecheckTimeout)
		rec, _, found, err := readLeaderRecord(rctx, ec, key)
		cancel()
		switch {
		case err != nil && !errors.Is(err, errBadRecord):
			am.mu.Lock()
			am.term.verifiedAt = a.now()
			am.mu.Unlock()
			a.warn.set(wAutoEpoch, fmt.Sprintf("the leader record cannot be read (%v); this node keeps serving at epoch %d "+
				"because Patroni reports that it holds the leader lock, and Patroni demotes it if it loses the store", err, t.epoch))
			return t.epoch, true
		case err == nil && found && rec.Node == a.cfg.NodeID && rec.Epoch == t.epoch:
			am.mu.Lock()
			am.term.verifiedAt = a.now()
			am.mu.Unlock()
			a.warn.clear(wAutoEpoch)
			return t.epoch, true
		}
		a.log.Error("the leader record changed while this node served; stopping Synapse and claiming a new epoch",
			"record", describeRecord(rec, found), "error", errString(err), "epoch", t.epoch)
		if err == nil && found {
			a.autoNoteHighest(rec.Epoch)
		}
		am.mu.Lock()
		am.term.confirmed = false
		am.mu.Unlock()
	}
	return a.autoClaim(ctx, ec, key)
}

// autoClaim confirms this node's epoch: adopt the record when it already
// names this node at or above the floor, otherwise stop Synapse and write
// {self, epoch+1} with a compare-and-swap on the revision read.
func (a *Agent) autoClaim(ctx context.Context, ec EtcdClient, key string) (uint64, bool) {
	am := a.am
	self := a.cfg.NodeID
	rctx, cancel := context.WithTimeout(ctx, autoStoreTimeout)
	rec, rev, found, rerr := readLeaderRecord(rctx, ec, key)
	cancel()
	valid := rerr == nil && found
	switch {
	case errors.Is(rerr, errBadRecord):
		// Overwritten below with a compare-and-swap on its revision.
		a.log.Warn("the leader record is not valid; it is replaced", "error", rerr)
	case rerr != nil:
		return a.autoUnconfirmed(fmt.Sprintf("the leader record cannot be read (%v); Synapse is not started "+
			"until this node's epoch is confirmed in the store", rerr))
	case found:
		a.autoNoteHighest(rec.Epoch)
	}
	am.mu.Lock()
	floor := am.floorLocked()
	am.mu.Unlock()

	if valid && rec.Node == self && rec.Epoch >= floor {
		// This node's own claim: an agent restart, or a write whose outcome
		// was unknown.
		if err := a.autoConfirmed(rec.Epoch); err != nil {
			return a.autoUnconfirmed(fmt.Sprintf("the leader record names this node at epoch %d, but the epoch could not be "+
				"recorded locally (%v); Synapse is not started", rec.Epoch, err))
		}
		a.log.Info("the leader record names this node", "epoch", rec.Epoch)
		return rec.Epoch, true
	}

	// A new term. Whatever runs now must not carry on under the new epoch.
	a.cancelSync()
	a.autoWithdraw(ctx)
	if gst, gerr := a.autoStopSynapse(ctx); gerr != nil {
		a.synapseWarnings(gst, gerr)
		return a.autoUnconfirmed("Synapse could not be stopped before claiming a new epoch: " + gerr.Error())
	}
	next := max(rec.Epoch, floor) + 1
	val, merr := json.Marshal(leaderRecord{Node: self, Epoch: next})
	if merr != nil {
		return a.autoUnconfirmed("encode the leader record: " + merr.Error())
	}
	expect := int64(0)
	if found {
		expect = rev
	}
	// A write whose outcome is unknown may have used this epoch.
	a.autoNoteHighest(next)
	wctx, cancel := context.WithTimeout(ctx, autoStoreTimeout)
	ok, err := ec.PutIfRevision(wctx, key, val, expect)
	cancel()
	switch {
	case err != nil:
		return a.autoUnconfirmed(fmt.Sprintf("writing epoch %d to the leader record failed and its outcome is unknown (%v); "+
			"the record is read again on the next tick", next, err))
	case !ok:
		return a.autoUnconfirmed(fmt.Sprintf("the leader record changed before epoch %d could be written (another node wrote it); "+
			"it is read again on the next tick", next))
	}
	if err := a.autoConfirmed(next); err != nil {
		return a.autoUnconfirmed(fmt.Sprintf("epoch %d was written to the store but could not be recorded locally (%v); "+
			"Synapse is not started", next, err))
	}
	a.log.Info("claimed the leader record", "epoch", next, "previous", describeRecord(rec, valid))
	return next, true
}

// autoConfirmed records the confirmed epoch, durably first.
func (a *Agent) autoConfirmed(epoch uint64) error {
	if err := a.autoSave(func(s *autoStateDisk) {
		s.Role, s.Epoch, s.Highest = autoRoleLeader, epoch, max(s.Highest, epoch)
	}); err != nil {
		return err
	}
	am := a.am
	am.mu.Lock()
	am.term.confirmed, am.term.epoch, am.term.verifiedAt, am.term.why = true, epoch, a.now(), ""
	am.mu.Unlock()
	a.warn.clear(wAutoEpoch)
	return nil
}

func (a *Agent) autoUnconfirmed(why string) (uint64, bool) {
	am := a.am
	am.mu.Lock()
	am.term.confirmed, am.term.why = false, why
	am.mu.Unlock()
	a.warn.set(wAutoEpoch, why)
	return 0, false
}

// autoRefreshCluster returns Patroni's view of the cluster, asking again when
// the cached one is older than autoClusterEvery or force is set.
func (a *Agent) autoRefreshCluster(ctx context.Context, pc PatroniClient, force bool) (patroni.Cluster, error) {
	am := a.am
	am.mu.Lock()
	if !force && !am.clusterAt.IsZero() && a.now().Sub(am.clusterAt) < autoClusterEvery {
		cl, err := am.cluster, am.clusterErr
		am.mu.Unlock()
		return cl, err
	}
	am.mu.Unlock()
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	cl, err := pc.Cluster(qctx)
	cancel()
	am.mu.Lock()
	am.cluster, am.clusterErr, am.clusterAt = cl, err, a.now()
	am.mu.Unlock()
	return cl, err
}
