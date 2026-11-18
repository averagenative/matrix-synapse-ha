package agent

// Automatic mode (design D11 to D23): Patroni holds a leader lock in etcd and
// owns Postgres; this loop runs Synapse where the lock is and nowhere else.
//
// Every poll asks the local Patroni once (GET /leader) and reads, in one
// linearizable etcd transaction, synha's leader record and Patroni's leader
// key. A node starts Synapse only when Patroni has said, within the last 3 s,
// that it holds the lock AND is the primary AND its state is running, Postgres
// has answered within 3 s that it accepts writes, and the node serves under a
// record it claimed itself while a fresh read showed Patroni's lock held by
// this node (asked again right before the start when an answer would be too
// old).
//
// Whether Synapse may run is decided by one pure state machine
// (internal/serve, D32), which holds the leader record this node wrote, its
// wait, its lease and the doubt over writes and starts. This loop only
// translates: Patroni's answers, the store's reads, Postgres's answers and
// what the gate finds become its events, and its actions (claim, release,
// read, start, stop, persist) are carried out (auto_serve.go). In short:
//   - An explicit "no" (Patroni, or the store's lock held by another node or
//     by none, or the record replaced) gives the record up: Synapse stops at
//     once, and the record is released when that is safe.
//   - The serving lease: every read that shows this node's record extends a
//     deadline to the read's start plus auto.serve_lease; the lease guard, a
//     goroutine of its own, stops Synapse before it when nothing renews it. A
//     Patroni or store error is "unknown" and rides on the lease.
//   - A claim over a record that was not released waits a lease plus two
//     seconds (D20), also over this node's own record of an earlier process.
//   - A lost store (auto_store.go) holds Synapse and Postgres down until an
//     operator acknowledges the restored store.
//
// The loop never promotes or reconfigures Postgres: Patroni does that. It
// asks Postgres whether it accepts writes, and as the database's software
// watchdog (D21, auto_fence.go) it kills the Postgres container when the lock
// has moved on while the database may still accept writes.

import (
	"context"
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
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
	"github.com/averagenative/matrix-synapse-ha/internal/version"
)

// AutoStateFileName is the auto loop's own state file in the state directory.
// The manual-mode leadership state file is never written in auto mode.
const AutoStateFileName = "auto-state.json"

const autoStateSchemaVersion = 2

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
				active, pc := a.am.role == autoRoleLeader, a.am.patroni
				a.am.mu.Unlock()
				if !active || pc == nil {
					continue
				}
				if v := a.evalPatroni(tctx, pc); v.no && tctx.Err() == nil {
					a.log.Warn("Patroni stopped reporting this node as the lock-holding primary during a tick; stopping Synapse",
						"reason", v.why)
					a.serveStep(ctx, a.patroniEvent(v))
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
		a.setRole(autoRoleUnknown, "the cluster material is not usable: "+err.Error())
		_, gerr := a.serveSynapse(ctx)
		return gerr
	}
	v, sv := a.autoPoll(ctx, pc, ec)
	if err := ctx.Err(); err != nil {
		// The agent is stopping, which leaves every container as it is; or
		// the watcher interrupted this tick and the next one acts.
		return err
	}
	// The store's read, then Patroni's answer: an explicit no from either
	// gives the record up and wakes the lease guard before the watchdog
	// below looks at Postgres. The store's word comes first: a hung Patroni
	// can still answer yes after its lock has gone (D24).
	a.serveStep(ctx, a.readEvent(sv))
	a.serveStep(ctx, a.patroniEvent(v))
	if v.leader && sv.notHolder(a.cfg.NodeID) != "" {
		a.log.Error("Patroni answers that this node holds the leader lock, but the store says otherwise",
			"store", sv.notHolder(a.cfg.NodeID))
	}
	// The watchdog acts on what this poll saw, whoever serves.
	a.autoFence(ctx, v, sv, "poll")
	if why := a.storeLostWhy(); why != "" {
		// The store is not the one this node confirmed (auto_store.go).
		return a.autoStoreLost(ctx, why)
	}
	switch {
	case sv.notHolder(a.cfg.NodeID) != "":
		a.setRole(autoRoleStandby, sv.notHolder(a.cfg.NodeID))
	case v.leader:
		a.setRole(autoRoleLeader, "")
		_ = a.autoSave(func(s *autoStateDisk) { s.Role = autoRoleLeader })
	default:
		a.setRole(v.role, v.why)
		_ = a.autoSave(func(s *autoStateDisk) { s.Role = v.role })
	}
	a.autoCheckPatroniConfig(ctx, pc)
	// Postgres is asked while this node holds a record it may serve under:
	// a start needs its "accepts writes", a running Synapse stops on its
	// explicit "read-only" (D23).
	if a.serveStatus().Standing == "active" {
		a.serveWritable(ctx)
	}
	gst, gerr := a.serveSynapse(ctx)
	if err := ctx.Err(); err != nil {
		// Interrupted (Patroni said no mid-tick) or stopping: announce
		// nothing on what this tick saw.
		return err
	}
	st := a.serveStatus()
	if st.Serving && gst.Running && gst.Healthy {
		a.autoAnnounce(ctx, st.Epoch)
	} else {
		a.autoWithdraw(ctx)
	}
	a.serveWarnings(st, sv)
	if v.leader {
		// File sync follows from mayPush; the cluster view gates it.
		_, _ = a.autoRefreshCluster(ctx, pc, false)
	}
	if st.Serving {
		a.autoHandover(ctx, pc, gst)
	}
	a.syncWarnings()
	return gerr
}

// setRole records the role and why for status.
func (a *Agent) setRole(role, why string) {
	a.am.mu.Lock()
	was := a.am.role
	a.am.role, a.am.why = role, why
	a.am.mu.Unlock()
	if was == autoRoleLeader && role != autoRoleLeader {
		a.log.Warn("this node is no longer the lock-holding primary", "reason", why)
	} else if was != autoRoleLeader && role == autoRoleLeader {
		a.log.Info("Patroni reports this node holds the leader lock as the running primary")
		// A new term: Patroni's dynamic configuration is checked now.
		a.am.mu.Lock()
		a.am.pcfg.due = true
		a.am.mu.Unlock()
	}
}

// serveWarnings shows the machine's view in status.
func (a *Agent) serveWarnings(st serve.Status, sv storeView) {
	a.waitWarning(st.WaitLeft)
	a.am.mu.Lock()
	leader := a.am.role == autoRoleLeader
	a.am.mu.Unlock()
	switch {
	case st.Standing == "active" && !sv.ok():
		a.warn.set(wAutoEpoch, fmt.Sprintf("the leader record cannot be read (%v); this node keeps serving at epoch %d "+
			"only until its serving lease ends", sv.err, st.Epoch))
	case st.Serving || !leader:
		a.warn.clear(wAutoEpoch)
	default:
		a.warn.set(wAutoEpoch, "this node holds the leader lock but does not serve: "+st.Why)
	}
	if st.Standing != "active" {
		a.warn.clear(wAutoPGAccepts)
	}
	if !st.Serving {
		a.warn.clear(wSync)
	}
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
	if mm := (*etcdgw.ClusterMismatchError)(nil); errors.As(sv.err, &mm) && !a.am.witness {
		a.clusterChanged(ctx, ec, mm)
	} else if sv.ok() {
		a.warn.clear(wAutoStoreOther)
	}
	a.am.mu.Lock()
	a.am.store = sv
	a.am.mu.Unlock()
	if sv.err == nil && sv.recFound && sv.recErr == nil {
		a.autoNoteSeen(sv.rec.Epoch)
	}
	return v, sv
}

// askPatroni asks the local Patroni whether this node is the lock-holding
// running primary, and records the answer.
func (a *Agent) askPatroni(ctx context.Context, pc PatroniClient) patroniView {
	v := a.evalPatroni(ctx, pc)
	a.am.mu.Lock()
	a.am.view = v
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
	case st.State == "unknown":
		// HTTP 200 with state "unknown": Patroni holds the lock, but its REST
		// thread could not query Postgres (D32). Not an answer about the
		// lock: a running Synapse rides its lease, a start waits for a yes.
		v.err = errors.New("the Patroni API holds the leader lock but could not query Postgres (state unknown)")
		v.why = "Patroni does not answer: " + v.err.Error()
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
	clk serve.Clock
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

func (a *Agent) readStore(ctx context.Context, ec EtcdClient) storeView {
	// Only the confirmed store's answers count (auto_store.go), unless an
	// acknowledgement of another store is reading it.
	a.am.mu.Lock()
	accepting := a.am.accepting
	a.am.mu.Unlock()
	if !accepting {
		ec.SetCluster(a.acceptedCluster())
	}
	sv := storeView{at: a.now()}
	if !a.am.witness {
		sv.clk = a.serveClockAt(sv.at)
	}
	recKey, lockKey := leaderKey(a.cfg.Auto.Cluster), patroniLeaderKey(a.cfg.Auto.Cluster)
	rctx, cancel := context.WithTimeout(ctx, autoStoreTimeout)
	defer cancel()
	kvs, hdr, err := ec.GetKeysAt(rctx, recKey, lockKey)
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
	if a.storeIdentity(&sv, hdr); sv.err != nil {
		return sv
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

// --- stopping and traffic ---------------------------------------------------------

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

// gateBudget bounds a gate call: a stop and its verification, plus a start or
// a health check.
func (a *Agent) gateBudget() time.Duration {
	return a.cfg.Synapse.StopTimeout + 20*time.Second
}

// autoStopSynapse stops Synapse through the gate, which logs why, and tells
// the machine what it found. The stop does not end with ctx (finding 10): it
// is bounded by the gate's own budget.
func (a *Agent) autoStopSynapse(ctx context.Context, why string) (synapse.Status, error) {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.gateBudget())
	defer cancel()
	s := a.serveState()
	seq := s.StartSeq()
	gst, gerr := a.gate.Reconcile(sctx, synapse.Conditions{Why: why, StopAnyway: s.InDoubt(a.serveClock())})
	if gst.Found {
		a.serveStep(ctx, serve.Synapse{Running: gst.Running, Seq: seq})
	}
	return gst, gerr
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
	a.am.fence.sawPrimary = true
	a.am.mu.Unlock()
	a.warn.clear(wAutoPGAccepts)
	return true, true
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
