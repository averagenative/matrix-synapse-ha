package agent

// Automatic mode (design D11 to D23): Patroni holds a leader lock in etcd and
// owns Postgres; this loop runs Synapse where the lock is and nowhere else.
//
// Every poll asks the local Patroni once (GET /leader) and reads, in one
// linearizable etcd transaction, synha's leader record and Patroni's leader
// key. A node starts Synapse only when Patroni says, in that poll, that it
// holds the lock AND is the primary AND its state is running, and the store
// does not name another lock holder.
//
// What stops Synapse (D20, D23):
//   - An explicit "no": Patroni answers that this node does not hold the lock
//     or is not a running primary, or the store shows the lock held by another
//     node or by none, or the leader record names another node or epoch.
//     Synapse is stopped at once.
//   - The serving lease: every read that finds the record naming this node at
//     its epoch extends a deadline to the read's start plus auto.serve_lease.
//     A guard goroutine, independent of the tick, stops Synapse before the
//     deadline when no further read confirms it. A Patroni or store error is
//     "unknown" and rides on the lease, so a blip does not restart Synapse.
//
// A node that takes the record over from another node that did not release
// it waits a lease plus two seconds before it starts Synapse: the old leader
// can only have extended its lease with a read that began before the claim
// was acknowledged, so its Synapse is stopped by then (D20).
//
// The loop never promotes or reconfigures Postgres: Patroni does that. It
// asks Postgres whether it accepts writes, and as the database's software
// watchdog (D21, auto_fence.go) it kills the Postgres container when the lock
// has moved on while the database may still accept writes.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// AutoStateFileName is the auto loop's own state file in the state directory.
// The manual-mode leadership state file is never written in auto mode.
const AutoStateFileName = "auto-state.json"

const autoStateSchemaVersion = 1

// autoQueryTimeout bounds one question to the local Patroni or Postgres. A
// variable so tests of a hanging Patroni need not wait.
var autoQueryTimeout = 2 * time.Second

const (
	// autoStoreTimeout bounds one read or write of the store.
	autoStoreTimeout = 2 * time.Second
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
	// etcdRequestTimeout bounds one request to one etcd endpoint.
	etcdRequestTimeout = time.Second
	// autoYesFresh is how old Patroni's last yes may be when the engine is
	// asked to start Synapse (P2).
	autoYesFresh = 3 * time.Second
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
		// The guard enforces the serving lease and the database deadline
		// whatever the tick is doing.
		wg.Add(1)
		go func() { defer wg.Done(); a.autoGuard(ctx) }()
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
			// Patroni said no while the tick ran: tick again at once.
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// autoTickWatched runs one tick while, on a node that serves or claims, a
// watcher keeps asking Patroni every interval. A tick can take seconds (a
// hanging health check, a slow store); if Patroni says no meanwhile, the
// watcher ends the lease, which makes the guard stop Synapse at once, and
// cancels the tick. It reports whether that happened.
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
				if v := a.evalPatroni(tctx, pc); v.no && tctx.Err() == nil {
					a.log.Warn("Patroni stopped reporting this node as the lock-holding primary during a tick; stopping Synapse",
						"reason", v.why)
					a.leaseRevoke("Patroni: " + v.why)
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
	a.autoFenceRestartPending(ctx)
	pc, ec, err := a.autoClients()
	if err != nil {
		return a.autoNotLeader(ctx, nil, storeView{}, autoRoleUnknown, "the cluster material is not usable: "+err.Error())
	}
	v, sv := a.autoPoll(ctx, pc, ec)
	if err := ctx.Err(); err != nil {
		// The agent is stopping, which leaves every container as it is; or
		// the watcher interrupted this tick and the next one acts.
		return err
	}
	notHolder := sv.notHolder(a.cfg.NodeID)
	if notHolder != "" {
		// Wake the guard first: it stops Synapse while the watchdog below
		// looks at Postgres.
		a.leaseRevoke(notHolder)
	}
	// The watchdog acts on what this poll saw, whoever serves.
	a.autoFence(ctx, v, sv, "poll")
	a.autoCheckPatroniConfig(ctx, pc)
	if why := notHolder; why != "" {
		// The store's word overrides Patroni's: a hung Patroni can still
		// answer yes after its lock has gone (D20, finding 2).
		role := autoRoleStandby
		if v.leader {
			a.log.Error("Patroni answers that this node holds the leader lock, but the store says otherwise", "store", why)
		}
		// The lock has left this node: a handover from here is over.
		a.autoHandoverDone()
		return a.autoNotLeader(ctx, ec, sv, role, why)
	}
	switch {
	case v.leader:
		return a.autoLeader(ctx, pc, ec, sv)
	case v.no:
		a.autoHandoverDone()
		return a.autoNotLeader(ctx, ec, sv, v.role, v.why)
	}
	return a.autoUnknown(ctx, ec, v, sv)
}

// autoPoll asks Patroni and reads the store, in parallel.
func (a *Agent) autoPoll(ctx context.Context, pc PatroniClient, ec EtcdClient) (patroniView, storeView) {
	var v patroniView
	var sv storeView
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); sv = a.readStore(ctx, ec) }()
	v = a.askPatroni(ctx, pc)
	wg.Wait()
	a.am.mu.Lock()
	a.am.store = sv
	a.am.mu.Unlock()
	if sv.err == nil && sv.recFound && sv.recErr == nil {
		a.autoNoteHighest(sv.rec.Epoch)
	}
	return v, sv
}

// askPatroni asks the local Patroni whether this node is the lock-holding
// running primary, and records the answer.
func (a *Agent) askPatroni(ctx context.Context, pc PatroniClient) patroniView {
	v := a.evalPatroni(ctx, pc)
	a.am.mu.Lock()
	a.am.view = v
	if v.leader {
		a.am.lastYes = v.at
	}
	if v.err == nil && !a.am.pcfg.at.IsZero() && a.am.pcfg.err == nil && v.status.Paused != a.am.pcfg.cfg.Paused {
		// Pause mode changed: read the dynamic configuration again now
		// rather than in a few minutes.
		a.am.pcfg.due = true
	}
	a.am.mu.Unlock()
	a.holdPostgres(v)
	if v.err != nil && !v.no {
		a.warn.set(wAutoPatroni, v.why+"; Synapse keeps running only as long as the serving lease is confirmed in the store")
	} else if v.err != nil {
		a.warn.set(wAutoPatroni, v.why+"; Synapse is kept down")
	} else {
		a.warn.clear(wAutoPatroni)
	}
	if v.err == nil && v.status.Paused {
		a.warn.set(wAutoPaused, "Patroni is paused (maintenance mode): it neither fails over nor demotes a primary that loses the store "+
			"until it is resumed (`patronictl resume`); Synapse here still stops when the store does not confirm this node's lease")
	} else {
		a.warn.clear(wAutoPaused)
	}
	return v
}

// holdPostgres uses Patroni's answer, which the loop has anyway, to keep the
// agent from querying a Postgres that Patroni reports not running: every
// query attempt is an exec in the container, and on Podman each failed one
// leaves helper processes behind for minutes. When Patroni reports Postgres
// running again, queries resume at once. No answer from Patroni changes
// nothing. The watchdog's probe does not depend on this (auto_fence.go).
func (a *Agent) holdPostgres(v patroniView) {
	pg, ok := a.postgres().(interface {
		Hold(string)
		Resume()
	})
	if !ok || !v.asked || v.status.State == "" || v.status.Name != a.cfg.NodeID {
		return
	}
	if v.status.State == "running" {
		pg.Resume()
		return
	}
	pg.Hold(fmt.Sprintf("Patroni reports Postgres %s", v.status.State))
}

// evalPatroni asks Patroni once (GET /leader) and judges the answer, without
// recording it. A transport error, a timeout or an answer that is not a
// status document is unknown; anything else is an explicit yes or no.
func (a *Agent) evalPatroni(ctx context.Context, pc PatroniClient) patroniView {
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	defer cancel()
	v := patroniView{at: a.now(), asked: true, role: autoRoleUnknown}
	ans, err := pc.Leader(qctx)
	st := ans.Status
	v.status, v.holdsLock = st, ans.Holds && err == nil
	no := func(why string) {
		v.no, v.role, v.why = true, autoRoleStandby, why
	}
	switch {
	case err != nil:
		v.err = err
		v.why = "Patroni does not answer: " + err.Error()
	case st.Name != a.cfg.NodeID:
		v.err = fmt.Errorf("the Patroni API at %s answers as member %q, not as this node %q; check auto.patroni.url",
			a.cfg.PatroniURL(), st.Name, a.cfg.NodeID)
		no(v.err.Error())
		v.role = autoRoleUnknown
	case st.Scope != "" && st.Scope != a.cfg.Auto.Cluster:
		v.err = fmt.Errorf("the Patroni API at %s belongs to cluster %q, not %q; check auto.patroni.url",
			a.cfg.PatroniURL(), st.Scope, a.cfg.Auto.Cluster)
		no(v.err.Error())
		v.role = autoRoleUnknown
	case !ans.Holds:
		no(fmt.Sprintf("Patroni reports that this node does not hold the leader lock (role %s, state %s)",
			orDefault(st.Role, "unknown"), orDefault(st.State, "unknown")))
	case !st.IsPrimary():
		no(fmt.Sprintf("Patroni reports that this node holds the leader lock but its role is %s, not primary",
			orDefault(st.Role, "unknown")))
	case st.State != "running":
		no(fmt.Sprintf("Patroni reports that this node holds the leader lock as primary but its state is %q, not running",
			st.State))
	default:
		v.leader, v.role = true, autoRoleLeader
	}
	return v
}

// --- the store -------------------------------------------------------------------

// storeView is one linearizable read of synha's leader record and Patroni's
// leader key.
type storeView struct {
	// at is when the read began: a lease counts from there.
	at  time.Time
	err error
	// The leader record. recErr is errBadRecord for a value that is not a
	// record.
	rec      leaderRecord
	recRev   int64
	recFound bool
	recErr   error
	// Patroni's leader key.
	lockFound  bool
	lockHolder string
	lockLease  int64
	// lockTTL is the lock's remaining life, read after the key when this
	// node holds it, -1 when the lease has expired; ttlErr when it could not
	// be read.
	ttlKnown bool
	ttl      time.Duration
	ttlErr   error
}

func (sv storeView) ok() bool { return !sv.at.IsZero() && sv.err == nil }

// notHolder says why the store shows that self does not hold Patroni's lock,
// or "" when it holds it or the store could not be read.
func (sv storeView) notHolder(self string) string {
	switch {
	case !sv.ok():
		return ""
	case !sv.lockFound:
		return "the store shows no member holding Patroni's leader lock"
	case sv.lockHolder != self:
		return fmt.Sprintf("the store shows Patroni's leader lock held by %s", sv.lockHolder)
	}
	return ""
}

// recordNames reports whether the record names self at epoch, not released.
func (sv storeView) recordNames(self string, epoch uint64) bool {
	return sv.ok() && sv.recFound && sv.recErr == nil && sv.rec.Node == self && sv.rec.Epoch == epoch && !sv.rec.Released
}

func (a *Agent) readStore(ctx context.Context, ec EtcdClient) storeView {
	sv := storeView{at: a.now()}
	recKey, lockKey := leaderKey(a.cfg.Auto.Cluster), patroniLeaderKey(a.cfg.Auto.Cluster)
	rctx, cancel := context.WithTimeout(ctx, autoStoreTimeout)
	defer cancel()
	kvs, err := ec.GetKeys(rctx, recKey, lockKey)
	if err != nil {
		sv.err = err
		return sv
	}
	if kv, ok := kvs[recKey]; ok {
		sv.recFound, sv.recRev = true, kv.ModRevision
		sv.rec, sv.recErr = parseLeaderRecord(kv.Value)
	}
	if kv, ok := kvs[lockKey]; ok {
		sv.lockFound, sv.lockHolder, sv.lockLease = true, strings.TrimSpace(string(kv.Value)), kv.Lease
	}
	if sv.lockFound && sv.lockHolder == a.cfg.NodeID && sv.lockLease != 0 {
		ttl, err := ec.LeaseTimeToLive(rctx, sv.lockLease)
		switch {
		case err != nil:
			sv.ttlErr = err
		case ttl < 0:
			sv.ttlKnown, sv.ttl = true, -1
		default:
			sv.ttlKnown, sv.ttl = true, time.Duration(ttl)*time.Second
		}
	}
	return sv
}

// --- not leader ------------------------------------------------------------------

// autoNotLeader makes sure a node that is not the lock-holding primary does
// not serve: end the lease, stop Synapse and withdraw (at the same time),
// stop pushing files; then mark the record released. It never touches
// Postgres.
func (a *Agent) autoNotLeader(ctx context.Context, ec EtcdClient, sv storeView, role, why string) error {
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
	a.leaseRevoke(why)
	a.cancelSync()
	gst, gerr := a.autoStopAndWithdraw(ctx, why)
	a.synapseWarnings(gst, gerr)
	a.warn.clear(wAutoEpoch)
	a.warn.clear(wAutoHandover)
	a.warn.clear(wAutoPGAccepts)
	a.warn.clear(wSync)
	a.warn.clear(wAutoWait)
	_ = a.autoSave(func(s *autoStateDisk) { s.Role = role })
	if gerr != nil {
		return fmt.Errorf("stop Synapse: %w", gerr)
	}
	if ec != nil && !gst.Running {
		a.autoRelease(ctx, ec, sv)
	}
	return nil
}

// autoStopAndWithdraw stops Synapse and withdraws from the traffic backend at
// the same time (finding 13). The stop does not end with ctx.
func (a *Agent) autoStopAndWithdraw(ctx context.Context, why string) (synapse.Status, error) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); a.autoWithdraw(context.WithoutCancel(ctx)) }()
	gst, gerr := a.autoStopSynapse(ctx, why)
	wg.Wait()
	return gst, gerr
}

// autoRelease marks the record released when it names this node at an epoch
// that is not released yet, Synapse is stopped, and no earlier holder's lease
// can still run (ownWaitDone): the next claimant then needs no wait.
func (a *Agent) autoRelease(ctx context.Context, ec EtcdClient, sv storeView) {
	self := a.cfg.NodeID
	if !sv.ok() || !sv.recFound || sv.recErr != nil || sv.rec.Node != self || sv.rec.Released {
		return
	}
	am := a.am
	am.mu.Lock()
	done := am.released == sv.rec.Epoch
	am.mu.Unlock()
	if done {
		return
	}
	if !a.ownWaitDone(sv.rec.Epoch) {
		// A claim's wait is not over: an earlier holder's Synapse may still
		// run, and a release would let the next claimant start at once.
		return
	}
	if err := a.releaseRecord(ctx, ec, sv.rec, sv.recRev); err != nil {
		a.log.Warn("could not mark the leader record released; the next leader waits a serving lease before it starts Synapse",
			"epoch", sv.rec.Epoch, "error", err)
	}
}

// releaseRecord writes rec as released, compared on its revision. The caller
// has confirmed that Synapse is stopped.
func (a *Agent) releaseRecord(ctx context.Context, ec EtcdClient, rec leaderRecord, rev int64) error {
	rec.Released = true
	val, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	key := leaderKey(a.cfg.Auto.Cluster)
	wctx, cancel := context.WithTimeout(ctx, autoStoreTimeout)
	ok, err := ec.PutIf(wctx, key, val, etcdgw.ModIs(key, rev))
	cancel()
	switch {
	case err != nil:
		return err
	case !ok:
		return errors.New("the record changed before it could be marked released")
	}
	a.am.mu.Lock()
	a.am.released = rec.Epoch
	a.am.mu.Unlock()
	a.log.Info("marked the leader record released: Synapse is stopped here", "epoch", rec.Epoch)
	return nil
}

// autoUnknown is a tick in which Patroni gave no answer. A serving leader
// keeps serving on its lease, which the store read renews when the record and
// Patroni's lock still name this node; nothing is started.
func (a *Agent) autoUnknown(ctx context.Context, ec EtcdClient, v patroniView, sv storeView) error {
	am := a.am
	am.mu.Lock()
	t := am.term
	am.mu.Unlock()
	if !t.active || !t.confirmed {
		// Not serving under a confirmed epoch: as for a no, but quietly.
		return a.autoNotLeader(ctx, ec, sv, autoRoleUnknown, v.why)
	}
	switch {
	case sv.recordNames(a.cfg.NodeID, t.epoch):
		a.leaseRenew(t.epoch, sv.at)
	case sv.ok():
		// The record moved on: an explicit no.
		return a.autoNotLeader(ctx, ec, sv, autoRoleUnknown, "the leader record now names "+describeRecord(sv.rec, sv.recFound))
	}
	am.mu.Lock()
	am.role, am.why = autoRoleUnknown, v.why
	am.mu.Unlock()
	if !a.leaseValid() {
		// The guard stops Synapse at the end of the lease; the tick does
		// too, whichever comes first.
		a.cancelSync()
		_, why := a.leaseOver()
		gst, gerr := a.autoStopAndWithdraw(ctx, "Patroni does not answer and the serving lease has ended: "+why)
		a.synapseWarnings(gst, gerr)
		return gerr
	}
	return nil
}

// --- leader ---------------------------------------------------------------------

// autoLeader runs a tick on a node that Patroni reports as the lock-holding
// running primary.
func (a *Agent) autoLeader(ctx context.Context, pc PatroniClient, ec EtcdClient, sv storeView) error {
	am := a.am
	gs := a.gate.Status()
	am.mu.Lock()
	begun := !am.term.active
	if begun {
		am.term = autoTerm{active: true, since: a.now(), restartBase: gs.Restarts, why: "not confirmed yet"}
		am.pcfg.due = true
	}
	am.role, am.why = autoRoleLeader, ""
	am.mu.Unlock()
	if begun {
		a.log.Info("Patroni reports this node holds the leader lock as the running primary")
	}
	_ = a.autoSave(func(s *autoStateDisk) { s.Role = autoRoleLeader })

	// 1. The epoch and the serving lease (D14, D20).
	epoch, confirmed := a.autoConfirmEpoch(ctx, ec, sv)
	now := a.now()
	am.mu.Lock()
	pending := now.Before(am.handover.pendingUntil)
	waitLeft := am.lease.waitLeft(now)
	am.mu.Unlock()
	a.waitWarning(waitLeft)

	// 2. Postgres: a start needs an explicit "accepts writes"; a running
	// Synapse is stopped only on an explicit "read-only" (D23).
	running := gs.Running
	writable := false
	if confirmed {
		w, known := a.autoWritable(ctx)
		writable = w || (running && !known)
	}
	cond := synapse.Conditions{Leader: true, FencePassed: confirmed && !pending && waitLeft == 0 && a.leaseValid(),
		PostgresWritable: writable, StartGuard: a.autoStartGuard}
	if !cond.Allowed() {
		cond.Why = a.notServingWhy(confirmed, pending, waitLeft, writable)
	}

	if cond.Allowed() {
		// The gate may start Synapse now. The steps above can take seconds,
		// so ask Patroni once more first.
		if now := a.gate.Status(); !now.Running || !now.Healthy {
			// An unknown answer changes nothing: the start guard requires a
			// fresh yes, and a running Synapse rides on its lease.
			if v := a.askPatroni(ctx, pc); v.no {
				return a.autoNotLeader(ctx, ec, a.storeNow(), v.role, v.why)
			}
		}
	}
	if !cond.Allowed() {
		a.cancelSync()
		a.autoWithdraw(ctx)
	}
	// 3. Synapse, with the manual leader's health supervision.
	gctx, cancel := context.WithTimeout(ctx, a.gateBudget())
	gst, gerr := a.gate.Reconcile(gctx, cond)
	cancel()
	if errors.Is(gerr, synapse.ErrStartRefused) {
		a.log.Info("Synapse not started", "reason", gerr)
		gerr = nil
	}
	a.synapseWarnings(gst, gerr)
	if err := ctx.Err(); err != nil {
		// Interrupted (Patroni said no mid-tick) or stopping: announce
		// nothing on what this tick saw.
		return err
	}
	// 4. Announce only once Synapse is healthy.
	if cond.Allowed() && gst.Running && gst.Healthy && a.leaseValid() {
		a.autoAnnounce(ctx, epoch)
	} else {
		a.autoWithdraw(ctx)
	}
	// 5. File sync follows from mayPush; the cluster view gates it.
	_, _ = a.autoRefreshCluster(ctx, pc, false)
	if cond.Allowed() {
		a.autoHandover(ctx, pc, ec, gst)
	}
	a.syncWarnings()
	return gerr
}

// notServingWhy says, for the log and status, why a lock-holding primary does
// not run Synapse in this tick.
func (a *Agent) notServingWhy(confirmed, pending bool, waitLeft time.Duration, writable bool) string {
	am := a.am
	am.mu.Lock()
	why := am.term.why
	am.mu.Unlock()
	switch {
	case !confirmed:
		return "this node's epoch is not confirmed in the store: " + orDefault(why, "not checked yet")
	case pending:
		return "a handover to the other data node is in progress"
	case waitLeft > 0:
		return fmt.Sprintf("waiting %s more for the previous leader's serving lease to end", waitLeft.Round(time.Second))
	}
	if over, lwhy := a.leaseOver(); over {
		return "the serving lease has ended: " + lwhy
	}
	if !writable {
		return "Postgres answers that it does not accept writes, or could not be checked while Synapse is down"
	}
	return "not allowed"
}

// leaseOver reports whether the lease is over now, and why.
func (a *Agent) leaseOver() (bool, string) {
	a.am.mu.Lock()
	l := a.am.lease
	a.am.mu.Unlock()
	if l.epoch == 0 && l.revoked == "" {
		return true, "no serving lease"
	}
	return l.over(a.now(), a.stopBudget())
}

// storeNow is the last store read.
func (a *Agent) storeNow() storeView {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return a.am.store
}

// gateBudget bounds a gate call: a stop and its verification, plus a start or
// a health check.
func (a *Agent) gateBudget() time.Duration {
	return a.cfg.Synapse.StopTimeout + 20*time.Second
}

// autoStopSynapse stops Synapse through the gate, which logs why. The stop
// does not end with ctx (finding 10): it is bounded by the gate's own budget.
func (a *Agent) autoStopSynapse(ctx context.Context, why string) (synapse.Status, error) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.gateBudget())
	defer cancel()
	return a.gate.Reconcile(sctx, synapse.Conditions{Why: why})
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
// known is false when Postgres could not be asked.
func (a *Agent) autoWritable(ctx context.Context) (writable, known bool) {
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	defer cancel()
	w, err := a.postgres().Writable(qctx)
	switch {
	case err != nil:
		a.warn.set(wAutoPGAccepts, "Patroni reports this node primary, but Postgres could not be checked ("+err.Error()+
			"); a stopped Synapse is not started until it answers")
		return false, false
	case !w:
		a.warn.set(wAutoPGAccepts, "Patroni reports this node primary, but Postgres does not accept writes, so Synapse is kept down")
		return false, true
	}
	a.am.mu.Lock()
	a.am.writableYes = a.now()
	a.am.fence.sawPrimary = true
	a.am.mu.Unlock()
	a.warn.clear(wAutoPGAccepts)
	return true, true
}

// autoConfirmEpoch returns the epoch this node serves under and whether it is
// confirmed in the store in this term, from this tick's read of the store.
//
// A confirmed leader renews its serving lease when the record still names it
// at its epoch. If the store cannot be read it keeps serving on the lease it
// has, which the guard ends in time. If the record has changed (another node,
// another epoch, released), this term's confirmation is void: Synapse is
// stopped first, and then the node claims a new epoch.
func (a *Agent) autoConfirmEpoch(ctx context.Context, ec EtcdClient, sv storeView) (uint64, bool) {
	am := a.am
	self := a.cfg.NodeID
	am.mu.Lock()
	t := am.term
	pending := a.now().Before(am.handover.pendingUntil)
	am.mu.Unlock()

	if t.confirmed {
		switch {
		case !sv.ok():
			a.warn.set(wAutoEpoch, fmt.Sprintf("the leader record cannot be read (%v); this node keeps serving at epoch %d "+
				"only until its serving lease ends", sv.err, t.epoch))
			return t.epoch, true
		case sv.recordNames(self, t.epoch):
			a.leaseRenew(t.epoch, sv.at)
			a.warn.clear(wAutoEpoch)
			return t.epoch, true
		}
		// Changed: stop first, then persist and claim (finding 11).
		a.log.Error("the leader record changed while this node served; stopping Synapse",
			"record", describeRecord(sv.rec, sv.recFound), "error", errString(sv.recErr), "epoch", t.epoch)
		a.leaseRevoke("the leader record changed to " + describeRecord(sv.rec, sv.recFound))
		am.mu.Lock()
		am.term.confirmed = false
		am.mu.Unlock()
		a.cancelSync()
		if gst, gerr := a.autoStopAndWithdraw(ctx, "the leader record changed to "+describeRecord(sv.rec, sv.recFound)); gerr != nil {
			a.synapseWarnings(gst, gerr)
			return a.autoUnconfirmed("Synapse could not be stopped after the leader record changed: " + gerr.Error())
		}
		if sv.rec.Node == self && sv.rec.Released {
			// Released by an operation of this node (a switchover or a
			// handover); the next claim needs no wait.
			a.log.Info("the leader record is released; claiming a new epoch")
		}
	}
	if pending {
		return a.autoUnconfirmed("a handover to the other data node is in progress; no new epoch is claimed until it ends")
	}
	return a.autoClaim(ctx, ec, sv)
}

// autoClaim confirms this node's epoch from the store read sv: adopt the
// record when it names this node at or above the floor and is not released,
// otherwise stop Synapse and claim {self, epoch+1} in one transaction that
// compares the record's revision and that Patroni's leader key names this
// node (finding 7).
func (a *Agent) autoClaim(ctx context.Context, ec EtcdClient, sv storeView) (uint64, bool) {
	am := a.am
	self := a.cfg.NodeID
	key := leaderKey(a.cfg.Auto.Cluster)
	rec, valid := sv.rec, sv.recFound && sv.recErr == nil
	switch {
	case !sv.ok():
		return a.autoUnconfirmed(fmt.Sprintf("the leader record cannot be read (%v); Synapse is not started "+
			"until this node's epoch is confirmed in the store", sv.err))
	case errors.Is(sv.recErr, errBadRecord):
		a.log.Warn("the leader record is not valid; it is replaced", "error", sv.recErr)
	}
	am.mu.Lock()
	floor := am.floorLocked()
	pc := am.pendingClaim
	am.mu.Unlock()

	if valid && rec.Node == self && rec.Epoch >= floor && !rec.Released {
		// This node's own record: an agent restart, or a write whose outcome
		// was unknown.
		a.autoAdopt(ctx, rec.Epoch, sv.at, pc)
		return rec.Epoch, true
	}

	// A new term. Whatever runs now must not carry on under the new epoch.
	a.leaseRevoke("claiming a new epoch")
	a.cancelSync()
	if gst, gerr := a.autoStopAndWithdraw(ctx, "a new epoch is claimed over "+describeRecord(rec, sv.recFound)+
		", and nothing that ran before may carry on under it"); gerr != nil {
		a.synapseWarnings(gst, gerr)
		return a.autoUnconfirmed("Synapse could not be stopped before claiming a new epoch: " + gerr.Error())
	}
	next := max(rec.Epoch, floor) + 1
	val, merr := json.Marshal(leaderRecord{Node: self, Epoch: next})
	if merr != nil {
		return a.autoUnconfirmed("encode the leader record: " + merr.Error())
	}
	// The claimant waits unless nothing can be serving under the record it
	// replaces: none, released, or this node's own with its wait over.
	released := valid && rec.Released
	ownDone := valid && rec.Node == self && a.ownWaitDone(rec.Epoch)
	needWait := sv.recFound && !released && !ownDone
	expect := int64(0)
	if sv.recFound {
		expect = sv.recRev
	}
	// A write whose outcome is unknown may have used this epoch.
	a.autoNoteHighest(next)
	am.mu.Lock()
	am.pendingClaim = &pendingClaim{epoch: next, needWait: needWait}
	am.mu.Unlock()
	begin := a.now()
	wctx, cancel := context.WithTimeout(ctx, autoStoreTimeout)
	ok, err := ec.PutIf(wctx, key, val, etcdgw.ModIs(key, expect),
		etcdgw.ValueIs(patroniLeaderKey(a.cfg.Auto.Cluster), []byte(self)))
	cancel()
	acked := a.now()
	switch {
	case err != nil:
		return a.autoUnconfirmed(fmt.Sprintf("writing epoch %d to the leader record failed and its outcome is unknown (%v); "+
			"the record is read again on the next tick", next, err))
	case !ok:
		am.mu.Lock()
		am.pendingClaim = nil
		am.mu.Unlock()
		return a.autoUnconfirmed(fmt.Sprintf("the leader record changed, or Patroni's leader key no longer names this node, "+
			"before epoch %d could be written; both are read again on the next tick", next))
	}
	var waitUntil time.Time
	if needWait {
		waitUntil = acked.Add(a.cfg.Auto.ServeLease + config.ServeLeaseSlack)
	}
	a.autoConfirmed(next, begin, waitUntil)
	a.log.Info("claimed the leader record", "epoch", next, "previous", describeRecord(rec, valid),
		"wait", a.durationUntil(waitUntil))
	if needWait {
		a.log.Warn("the previous leader did not release the record: Synapse is started only after its serving lease has certainly ended",
			"previous", describeRecord(rec, valid), "wait", a.durationUntil(waitUntil))
	}
	return next, true
}

// autoAdopt confirms the record that already names this node at epoch,
// read at readAt. A record this process did not write or adopt before may
// stem from a claim whose wait an earlier agent process had not finished,
// so unless Synapse already runs, it is not started before a lease plus two
// seconds after this process began.
func (a *Agent) autoAdopt(ctx context.Context, epoch uint64, readAt time.Time, pc *pendingClaim) {
	am := a.am
	am.mu.Lock()
	until, known := am.claims[epoch]
	am.mu.Unlock()
	if !known {
		switch {
		case pc != nil && pc.epoch == epoch:
			// This process's own write, whose answer was lost: it took
			// effect before this read began.
			if pc.needWait {
				until = a.now().Add(a.cfg.Auto.ServeLease + config.ServeLeaseSlack)
			}
		case !a.synapseRunningNow(ctx):
			until = am.procStart.Add(a.cfg.Auto.ServeLease + config.ServeLeaseSlack)
			if !a.now().Before(until) {
				until = time.Time{}
			}
		}
		a.log.Info("the leader record names this node", "epoch", epoch, "wait", a.durationUntil(until))
	}
	a.autoConfirmed(epoch, readAt, until)
}

// synapseRunningNow asks the engine, not the gate's last look: the gate has
// not looked yet when a new agent process adopts its record.
func (a *Agent) synapseRunningNow(ctx context.Context) bool {
	fctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.synapseRef)
	return err == nil && ct.Running
}

// autoConfirmed records the confirmed epoch and starts its lease from begin;
// waitUntil is when Synapse may start. A failure to write the local state
// file after the store holds the epoch is a warning (finding 12): the file is
// only a floor against the store losing its data.
func (a *Agent) autoConfirmed(epoch uint64, begin, waitUntil time.Time) {
	if err := a.autoSave(func(s *autoStateDisk) {
		s.Role, s.Epoch, s.Highest = autoRoleLeader, epoch, max(s.Highest, epoch)
	}); err != nil {
		a.log.Error("the confirmed epoch could not be written to the local state file; serving anyway", "epoch", epoch, "error", err)
		a.warn.set(wAutoState, fmt.Sprintf("epoch %d is confirmed in the store but could not be written to the local state file (%v); "+
			"this node serves, but if the store lost its data the next epoch could repeat one used before", epoch, err))
	}
	am := a.am
	am.mu.Lock()
	am.term.confirmed, am.term.epoch, am.term.verifiedAt, am.term.why = true, epoch, begin, ""
	am.claims[epoch] = waitUntil
	am.pendingClaim = nil
	am.mu.Unlock()
	a.leaseStart(epoch, begin, waitUntil)
	a.warn.clear(wAutoEpoch)
}

func (a *Agent) autoUnconfirmed(why string) (uint64, bool) {
	am := a.am
	am.mu.Lock()
	am.term.confirmed, am.term.why = false, why
	am.mu.Unlock()
	a.warn.set(wAutoEpoch, why)
	return 0, false
}

// ownWaitDone reports whether no holder before this node's record at epoch
// can still be serving: this process claimed or adopted it and its wait is
// over, or it is older than this process and a lease plus two seconds have
// passed since this process started.
func (a *Agent) ownWaitDone(epoch uint64) bool {
	am := a.am
	now := a.now()
	am.mu.Lock()
	until, known := am.claims[epoch]
	start := am.procStart
	am.mu.Unlock()
	if known {
		return !now.Before(until)
	}
	return !now.Before(start.Add(a.cfg.Auto.ServeLease + config.ServeLeaseSlack))
}

func (a *Agent) durationUntil(t time.Time) time.Duration {
	if t.IsZero() {
		return 0
	}
	return max(t.Sub(a.now()), 0).Round(100 * time.Millisecond)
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
