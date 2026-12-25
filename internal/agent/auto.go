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
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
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
	// autoYesFresh is how old Patroni's last yes may be when the engine is
	// asked to start Synapse (P2).
	autoYesFresh = 3 * time.Second
	// watchRenewAfter is how old the serving lease's last confirmation may
	// be, at the least, before the tick's watcher reads the store itself
	// (autoTickWatched, renewAfter).
	watchRenewAfter = 2 * time.Second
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
	if !witness && a.cfg.Auto.Etcd.PlaceLeader != config.PlaceOff {
		// Before any goroutine that may read it (status).
		a.am.place = a.newPlacer()
	}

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
		wg.Add(1)
		go func() { defer wg.Done(); a.diskLoop(ctx) }()
	}

	wg.Add(1)
	go func() { defer wg.Done(); a.autoLoop(ctx) }()
	if !witness {
		wg.Add(1)
		go func() { defer wg.Done(); a.syncLoop(ctx) }()
		wg.Add(1)
		go func() { defer wg.Done(); a.rescueLoop(ctx) }()
		if p := a.am.place; p != nil {
			wg.Add(1)
			go func() { defer wg.Done(); p.run(ctx) }()
		}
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
// watcher keeps asking Patroni every interval and keeps the serving lease
// confirmed. A tick can take seconds (a hanging health check, an engine that
// answers slowly while a container restarts in a loop, a slow store, a slow
// state file write); if Patroni says no meanwhile, the watcher ends the
// lease, which makes the guard stop Synapse at once, and cancels the tick. It
// reports whether that happened.
//
// The lease's timing budget (design.md, D35), with the defaults
// (auto.serve_lease L = 20 s, synapse.stop_timeout 5 s: the guard begins the
// stop ceil(5 s) + 2 s = 7 s before the lease's end, so one confirmation lets
// Synapse run M = 13 s; poll interval I = 1 s):
//   - The tick reads the store every poll interval, at the same time as it
//     asks Patroni. A read has the budget B = (M - 2I - 0.5 s) / 3 = 3.5 s
//     (config.StoreReadBudget), so that a read that answers at the end of
//     its budget, then one that fails after its whole budget, then one that
//     answers at the end of its budget, each a poll interval after the last,
//     still renew the lease before the stop: 3B + 2I + 0.5 s <= M. The lease
//     counts from the read's start (D20), so a slow read never lengthens it.
//   - Within a read the client overlaps its attempts (etcdgw): the next
//     member is asked when none has answered within B/4 (875 ms), or at once
//     when one fails, and an attempt that is still waiting is never
//     abandoned before B. A member that refuses costs nothing, one that
//     hangs costs B/4, and one that answers slowly is not cut short. The
//     client asks the member that answered last first and one that failed in
//     the last 10 s last.
//   - The renewal does not wait for a slow tick. Once the last confirmation
//     is renewAfter (max(2I, 2 s) = 2 s) old the watcher reads the store
//     itself, at the same time as it asks Patroni, and a read that shows this
//     node's record confirms the lease as the tick's own would (the machine
//     takes reads out of order). On a slow link that is often beside the
//     tick's own read, a second chance against a lost packet. A watcher
//     round is at most max(Patroni's answer (autoQueryTimeout, 2 s), B),
//     started at least every I, so the inequality above holds for its reads
//     too (renewAfter <= B + I).
//     What is left beyond one failed read is for an unreadable store: an
//     etcd leader election (linearizable reads fail until it ends, up to
//     2 x the 5 s election timeout) is ridden out with the reads' answers.
//   - A read that shows the record replaced or the lock elsewhere is an
//     explicit no, acted on at once like Patroni's.
func (a *Agent) autoTickWatched(ctx context.Context, interval time.Duration) (lost bool) {
	tctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var interrupted atomic.Bool
	done := make(chan struct{})
	var wg sync.WaitGroup
	if !a.am.witness {
		renewAfter := a.renewAfter(interval)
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
				active, pc, ec := a.am.role == autoRoleLeader, a.am.patroni, a.am.etcd
				a.am.mu.Unlock()
				if !active || pc == nil {
					continue
				}
				// The renewal's read and Patroni's question at the same
				// time, as in the tick: neither waits for the other.
				var renewLost atomic.Bool
				var rw sync.WaitGroup
				if ec != nil {
					rw.Add(1)
					go func() {
						defer rw.Done()
						renewLost.Store(a.watchRenew(ctx, tctx, ec, renewAfter))
					}()
				}
				if v := a.evalPatroni(tctx, pc); v.no && tctx.Err() == nil {
					a.log.Warn("Patroni stopped reporting this node as the lock-holding primary during a tick; stopping Synapse",
						"reason", v.why)
					a.serveStep(ctx, a.patroniEvent(v))
					// The role becomes Patroni's, as the tick would set it,
					// so that this watcher rests until a tick finds this node
					// the lock holder again. Otherwise, while the tick is
					// slower than the interval (an unreadable store takes the
					// whole read budget), every tick would be interrupted
					// here before its watchdog and its role, and the node
					// would report itself the leader for as long (run auto2,
					// LeaderIsolated).
					a.setRole(v.role, v.why)
					interrupted.Store(true)
					cancel()
					rw.Wait()
					return
				}
				rw.Wait()
				if renewLost.Load() {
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

// watchRenew is the watcher's renewal: when this node holds its record
// active and the last confirmation is at least after old (the tick has not
// read the store since: a slow step holds it), it reads the store, with
// rctx, and gives the read to the machine, which renews the lease on a read
// that shows the record and acts on one that shows it replaced or the lock
// elsewhere. A read that fails changes nothing (the lease rides on, as it
// does for the tick's). It reports whether the read took the record from
// this node, so that the watcher interrupts the tick.
func (a *Agent) watchRenew(ctx, rctx context.Context, ec EtcdClient, after time.Duration) (lost bool) {
	if st := a.serveStatus(); st.Standing != "active" || st.ConfirmedAgo < after {
		return false
	}
	sv := a.readStore(rctx, ec)
	if !sv.ok() || rctx.Err() != nil {
		return false
	}
	a.serveRead(ctx, sv)
	// The read's own word, not just the standing: the tick may have given
	// the record up meanwhile for a reason of its own.
	why := sv.notHolder(a.cfg.NodeID)
	if st := a.serveStatus(); why != "" || st.Standing == "gone" {
		if why == "" {
			why = st.Why
		}
		a.log.Warn("the store took the leader record from this node during a tick; stopping Synapse", "reason", why)
		return true
	}
	a.log.Debug("renewed the serving lease while the tick is held up")
	return false
}

// tickTrace times the steps of one tick, on the real clock, so that a slow
// tick says in the log where its time went.
type tickTrace struct {
	start, last time.Time
	slow        []string
}

const (
	// slowTick is how long a tick may take before the log says so, and
	// slowStep how long a step must take to be named.
	slowTick = 3 * time.Second
	slowStep = 300 * time.Millisecond
)

func newTickTrace() *tickTrace {
	now := time.Now()
	return &tickTrace{start: now, last: now}
}

// step ends the step called name.
func (t *tickTrace) step(name string) {
	now := time.Now()
	if d := now.Sub(t.last); d >= slowStep {
		t.slow = append(t.slow, name+" "+d.Round(10*time.Millisecond).String())
	}
	t.last = now
}

func (t *tickTrace) done(a *Agent) {
	if d := time.Since(t.start); d >= slowTick {
		st := a.serveStatus()
		a.log.Warn("a tick took long; the watcher keeps the serving lease confirmed meanwhile", "took", d.Round(10*time.Millisecond),
			"slow_steps", strings.Join(t.slow, ", "), "lease_confirmed_ago", st.ConfirmedAgo.Round(100*time.Millisecond))
	}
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
	tr := newTickTrace()
	defer tr.done(a)
	a.autoReloadPeer()
	// A lapse is noticed before the poll: this tick's answer from Patroni
	// must not count as a yes (D36).
	a.lapseNotice()
	a.autoFenceRestartPending(ctx)
	pc, ec, err := a.autoClients()
	tr.step("setup")
	if err != nil {
		a.setRole(autoRoleUnknown, "the cluster material is not usable: "+err.Error())
		_, gerr := a.serveSynapse(ctx)
		return gerr
	}
	v, sv := a.autoPoll(ctx, pc, ec)
	a.lapseNoteLeader(v)
	a.lapseResolve(ctx, pc, sv)
	v = a.lapseFilter(v)
	tr.step("poll")
	if err := ctx.Err(); err != nil {
		// The agent is stopping, which leaves every container as it is; or
		// the watcher interrupted this tick and the next one acts.
		return err
	}
	// A demoting primary's shutdown that would outlast the lock is cut
	// short (D50), beside the serving machine, which may be stopping
	// Synapse on the same answer meanwhile.
	cutWait := a.demoteCapStart(ctx, v, sv)
	// The store's read, then Patroni's answer: an explicit no from either
	// gives the record up and wakes the lease guard before the watchdog
	// below looks at Postgres. The store's word comes first: a hung Patroni
	// can still answer yes after its lock has gone (D24).
	a.serveRead(ctx, sv)
	a.serveStep(ctx, a.patroniEvent(v))
	tr.step("serving machine")
	if v.leader && sv.notHolder(a.cfg.NodeID) != "" {
		a.log.Error("Patroni answers that this node holds the leader lock, but the store says otherwise",
			"store", sv.notHolder(a.cfg.NodeID))
	}
	cutWait()
	// The watchdog acts on what this poll saw, whoever serves.
	a.autoFence(ctx, v, sv, "poll")
	tr.step("database watchdog")
	// A container killed for a full data volume (D37): kept stopped until
	// another node holds the lock; and the backstop for a stop that hangs.
	a.diskHoldStep(ctx, sv)
	a.diskBackstop(ctx, v)
	tr.step("data volume hold")
	// A timeline collision the reservation did not prevent (D45).
	a.tlHoldTick(ctx, pc, v, sv)
	tr.step("timeline hold")
	// No leader because Patroni defers to a replica behind this node's
	// newer timeline (D53).
	a.standoffTick(ctx, pc, v, sv)
	tr.step("standoff")
	// A hung walreceiver here, a replica that does not stream from here
	// (D45).
	a.walrcvTick(ctx, pc, v)
	a.replicaStreamTick(ctx, pc, v)
	tr.step("streams")
	if why := a.storeLostWhy(); why != "" {
		// The store is not the one this node confirmed (auto_store.go).
		return a.autoStoreLost(ctx, why)
	}
	switch {
	case sv.notHolder(a.cfg.NodeID) != "":
		a.setRole(autoRoleStandby, sv.notHolder(a.cfg.NodeID))
	case v.leader:
		a.setRole(autoRoleLeader, "")
		a.autoNote(func(s *autoStateDisk) { s.Role = autoRoleLeader })
	default:
		a.setRole(v.role, v.why)
		a.autoNote(func(s *autoStateDisk) { s.Role = v.role })
	}
	a.autoCheckPatroniConfig(ctx, pc)
	tr.step("Patroni configuration")
	// Postgres is asked while this node holds a record it may serve under:
	// a start needs its "accepts writes", a running Synapse stops on its
	// explicit "read-only" (D23).
	if a.serveStatus().Standing == "active" {
		a.serveWritable(ctx)
		tr.step("Postgres accepts writes")
	}
	gst, gerr := a.serveSynapse(ctx)
	tr.step("Synapse gate")
	if err := ctx.Err(); err != nil {
		// Interrupted (Patroni said no mid-tick) or stopping: announce
		// nothing on what this tick saw.
		return err
	}
	st := a.serveStatus()
	// Routable, not Healthy (D48): one failed probe of a Synapse that has
	// answered since its start does not withdraw the leader; the restart
	// after HealthFailures failures does. The lease is checked on every
	// request by the traffic backend and ends the announcement at once.
	if st.Serving && gst.Routable {
		a.autoAnnounce(ctx, st.Epoch)
	} else {
		a.autoWithdraw(ctx)
	}
	tr.step("traffic")
	a.serveWarnings(st, sv)
	if v.leader {
		// File sync follows from mayPush; the cluster view gates it.
		_, _ = a.autoRefreshCluster(ctx, pc, false)
		tr.step("Patroni cluster")
	}
	if st.Serving {
		a.autoHandover(ctx, pc, gst)
		if a.serveStatus().Serving {
			a.autoDiskStepDown(ctx, pc)
		}
		tr.step("handover")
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
	sv.seenBefore = a.am.disk.Seen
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
	a.am.startingSince = nextStartingSince(a.am.startingSince, v, a.cfg.NodeID)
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
	why := fmt.Sprintf("Patroni reports Postgres %s", v.status.State)
	if a.diskIsFull() {
		why += "; its data volume is full, and Postgres needs room to start (D37)"
	}
	pg.Hold(why)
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
	// record; recVal is the value exactly as read (a claim compares it, D34).
	rec      leaderRecord
	recRev   int64
	recFound bool
	recErr   error
	recVal   []byte
	// Patroni's leader key, with its mod revision (D36 deletes it by
	// compare-and-swap).
	lockFound  bool
	lockHolder string
	lockLease  int64
	lockRev    int64
	// lockTTL is the lock's remaining life, read after the key when this
	// node holds it, -1 when the lease has expired; ttlErr when it could not
	// be read.
	ttlKnown bool
	ttl      time.Duration
	ttlErr   error
	// The timeline reservation (auto.TimelineKey, D45), read in the same
	// transaction: a revision this node has not seen that names it is its
	// own hook's reservation (auto_tlhold.go).
	counterFound bool
	counterVal   []byte
	counterRev   int64
	// failoverPending: Patroni's failover key, read in the same transaction,
	// names a switchover or failover that is not done (D50); failoverVal is
	// its value.
	failoverPending bool
	failoverVal     string
	// seenBefore is the highest leader-record epoch this node knew before
	// this read (autoPoll; 0 for reads outside the loop).
	seenBefore uint64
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
	rctx, cancel := context.WithTimeout(ctx, a.storeBudget())
	defer cancel()
	// The time-to-live of the lock's lease, when the last read showed this
	// node holding it, is asked at the same time as the keys: on a slow
	// link the two round trips overlap. It counts only if the keys show the
	// same lease. Asked after the read's start, it can only make the
	// deadline earlier than the lease's real end, never later.
	type ttlAnswer struct {
		ttl int64
		err error
	}
	var ttlCh chan ttlAnswer
	lease := a.am.lockLease.Load()
	if lease != 0 {
		ttlCh = make(chan ttlAnswer, 1)
		go func() {
			ttl, err := ec.LeaseTimeToLive(rctx, lease)
			ttlCh <- ttlAnswer{ttl, err}
		}()
	}
	start := time.Now()
	counterKey, failoverKey := auto.TimelineKey(a.cfg.Auto.Cluster), patroniFailoverKey(a.cfg.Auto.Cluster)
	kvs, hdr, err := ec.GetKeysAt(rctx, recKey, lockKey, counterKey, failoverKey)
	a.recordRead(start, err)
	if err != nil {
		sv.err = err
		return sv
	}
	if kv, ok := kvs[failoverKey]; ok {
		sv.failoverVal = string(kv.Value)
		sv.failoverPending = patroniFailoverPending(kv.Value)
	}
	if kv, ok := kvs[recKey]; ok {
		sv.recFound, sv.recRev, sv.recVal = true, kv.ModRevision, kv.Value
		sv.rec, sv.recErr = parseLeaderRecord(kv.Value)
	}
	if kv, ok := kvs[lockKey]; ok {
		sv.lockFound, sv.lockHolder, sv.lockLease, sv.lockRev = true, strings.TrimSpace(string(kv.Value)), kv.Lease, kv.ModRevision
	}
	if kv, ok := kvs[counterKey]; ok {
		sv.counterFound, sv.counterVal, sv.counterRev = true, kv.Value, kv.ModRevision
	}
	if a.storeIdentity(&sv, hdr); sv.err != nil {
		return sv
	}
	if sv.lockFound && sv.lockHolder == a.cfg.NodeID && sv.lockLease != 0 {
		a.am.lockLease.Store(sv.lockLease)
		var ttl int64
		var err error
		if ttlCh != nil && lease == sv.lockLease {
			r := <-ttlCh
			ttl, err = r.ttl, r.err
		} else {
			ttl, err = ec.LeaseTimeToLive(rctx, sv.lockLease)
		}
		switch {
		case err != nil:
			sv.ttlErr = err
		case ttl < 0:
			sv.ttlKnown, sv.ttl = true, -1
		default:
			sv.ttlKnown, sv.ttl = true, time.Duration(ttl)*time.Second
		}
	} else {
		a.am.lockLease.Store(0)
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
