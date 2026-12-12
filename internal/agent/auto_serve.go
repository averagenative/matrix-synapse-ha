package agent

// The agent's side of the serving machine (internal/serve, design D32). This
// file translates: what the agent learns becomes the machine's events, and
// the machine's actions are carried out here, their results fed back. It
// decides nothing about serving. Every Step's actions are carried out, so a
// write the machine counts as in flight is always answered (past the bound
// on rounds of actions, as not sent). A release is sent only while the state
// file holds the machine's current state (rule 4: the give-up is on disk
// first).

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
	"github.com/averagenative/matrix-synapse-ha/internal/synapse"
)

const (
	// servePersistEvery is how often a renewed confirmation is written.
	servePersistEvery = 5 * time.Second
	// serveRounds bounds how many rounds of actions one event leads to.
	serveRounds = 16
)

// procBootClock reads the boot ID and the boot clock (CLOCK_BOOTTIME, which
// counts suspend) from /proc.
func procBootClock() (string, time.Duration, error) {
	id, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", 0, err
	}
	raw, err := os.ReadFile("/proc/uptime")
	if err != nil {
		return "", 0, err
	}
	f := strings.Fields(string(raw))
	if len(f) == 0 {
		return "", 0, errors.New("/proc/uptime is empty")
	}
	secs, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return "", 0, fmt.Errorf("/proc/uptime: %w", err)
	}
	bid := strings.TrimSpace(string(id))
	if bid == "" {
		return "", 0, errors.New("the boot ID is empty")
	}
	return bid, time.Duration(secs * float64(time.Second)), nil
}

func (a *Agent) serveParams() serve.Params {
	return serve.Params{Node: a.cfg.NodeID, Lease: a.cfg.Auto.ServeLease, Slack: config.ServeLeaseSlack,
		StopBudget: a.stopBudget(), StartMargin: startMargin, Fresh: autoYesFresh, TokenMargin: startTokenMargin,
		PersistEvery: servePersistEvery, ManualFloor: a.am.manualEpoch}
}

// serveClockAt is t on the machine's clocks: its monotonic clock counts from
// the process's start.
func (a *Agent) serveClockAt(t time.Time) serve.Clock {
	now := a.now()
	c := serve.Clock{Mono: t.Sub(a.am.procStart), Wall: t.Round(0)}
	if id, up, err := a.boot(); err == nil {
		c.Boot = serve.Boot{ID: id, Up: up - now.Sub(t)}
	}
	return c
}

func (a *Agent) serveClock() serve.Clock { return a.serveClockAt(a.now()) }

// queryClock is now, for queries (status, the peer API, the file push). It
// reads the boot clock like serveClock: the lease ends on it too, so a query
// without it could call serving what the lease guard stops.
func (a *Agent) queryClock() serve.Clock { return a.serveClock() }

// monoTime is the machine's monotonic time m as a time of a.now().
func (a *Agent) monoTime(m time.Duration) time.Time { return a.am.procStart.Add(m) }

// serveStart starts the machine with the persisted state and what the
// engine reports of Synapse (rule 5).
func (a *Agent) serveStart() {
	am := a.am
	am.sm = serve.New(a.serveParams())
	// Before anything else, the start token an earlier process may have left
	// is deleted (D33): once it is gone, no start brings Synapse up, so what
	// the engine reports after it is all there is.
	ev := serve.Start{TokenGone: true}
	if err := a.deleteStartToken(); err != nil {
		ev.TokenGone = false
		ev.TokenBoot, _ = a.startTokenBoot()
		a.log.Error("the start token of the previous agent process could not be deleted; a start may bring Synapse up "+
			"until it is deleted or its time has passed", "error", err, "boot_until", ev.TokenBoot.Up, "boot_id", ev.TokenBoot.ID)
	}
	running := true // unknown counts as running: it is stopped unless kept
	fctx, cancel := context.WithTimeout(context.Background(), autoQueryTimeout)
	if ct, err := a.eng.Find(fctx, a.synapseRef); err == nil {
		running = ct.Running
	}
	cancel()
	var tok [6]byte
	_, _ = rand.Read(tok[:])
	ev.Disk, ev.Token, ev.SynapseRunning = am.disk.Serve, hex.EncodeToString(tok[:]), running
	acts := a.serveApply(ev)
	if st := a.serveState().Status(a.serveClock()); st.Kept {
		a.log.Info("Synapse runs under this node's record of the previous agent process; it is kept on that record's lease "+
			"while the record is claimed again", "epoch", st.Rec.Epoch)
	}
	a.serveRun(context.Background(), acts)
}

// serveState is the machine's state now.
func (a *Agent) serveState() serve.State {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return a.am.sm
}

// serveApply steps the machine. Its actions are the caller's to carry out.
func (a *Agent) serveApply(ev serve.Event) []serve.Action {
	now := a.serveClock()
	a.am.mu.Lock()
	var acts []serve.Action
	a.am.sm, acts = serve.Step(a.am.sm, now, ev)
	a.am.mu.Unlock()
	return acts
}

// serveStep steps the machine and carries out what follows.
func (a *Agent) serveStep(ctx context.Context, ev serve.Event) {
	a.serveRun(ctx, a.serveApply(ev))
}

// serveRun carries out actions in order, feeding their results back.
//
// After a write whose answer was lost, the machine reads and, when the read
// does not show it, writes again (rule 2), which settles the first. Against a
// store that answers no write, that was a write per round, each a new epoch
// in doubt, eight a second. So after a second lost write the run reads no
// more: the machine writes again after the next tick's read.
func (a *Agent) serveRun(ctx context.Context, acts []serve.Action) {
	lost := 0
	write := func(op uint64, rec serve.Record, rev int64, claim bool) serve.Wrote {
		w := a.serveWrite(ctx, op, rec, rev, claim)
		if w.Result == serve.InDoubt {
			lost++
		}
		return w
	}
	for round := 0; len(acts) > 0 && round < serveRounds; round++ {
		var next []serve.Action
		persisted := true
		for _, act := range acts {
			switch x := act.(type) {
			case serve.Persist:
				persisted = a.servePersist() == nil
			case serve.Claim:
				next = append(next, a.serveApply(write(x.Op, x.Record, x.Rev, true))...)
			case serve.Release:
				// The give-up is on disk before the release (rule 4): it was
				// written in an earlier step, and is written again here when
				// that write failed (a no-op when the file is current).
				w := serve.Wrote{Op: x.Op, Result: serve.NotSent}
				if persisted && a.servePersist() == nil {
					w = write(x.Op, x.Record, x.Rev, false)
				}
				next = append(next, a.serveApply(w)...)
			case serve.ReadStore:
				if lost >= 2 {
					continue
				}
				if ec := a.etcdClient(); ec != nil {
					next = append(next, a.serveApply(a.readEvent(a.readStore(ctx, ec)))...)
				}
			case serve.StopSynapse:
				a.log.Info("Synapse must not run here", "reason", x.Why)
				a.kickGuard()
			case serve.CancelStart:
				a.cancelStart()
			case serve.DeleteToken:
				next = append(next, a.serveApply(a.serveDeleteToken(x.Gen))...)
			}
		}
		acts = next
	}
	if len(acts) == 0 {
		return
	}
	// The round limit: a write the machine counts as in flight is answered
	// as not sent, so that it does not wait for an answer that never comes;
	// the next read leads to the next write. What else is left is done.
	a.log.Warn("the serving machine's actions were cut short after too many rounds; the next tick goes on", "rounds", serveRounds)
	for _, act := range acts {
		switch x := act.(type) {
		case serve.Claim:
			a.serveApply(serve.Wrote{Op: x.Op, Result: serve.NotSent})
		case serve.Release:
			a.serveApply(serve.Wrote{Op: x.Op, Result: serve.NotSent})
		case serve.StopSynapse:
			a.log.Info("Synapse must not run here", "reason", x.Why)
			a.kickGuard()
		case serve.CancelStart:
			a.cancelStart()
		case serve.DeleteToken:
			// Answered, or no start would be granted again.
			a.serveApply(a.serveDeleteToken(x.Gen))
		}
	}
	_ = a.servePersist()
}

// serveDeleteToken deletes the start token and tells the machine how it went.
func (a *Agent) serveDeleteToken(gen uint64) serve.TokenDeleted {
	if err := a.deleteStartToken(); err != nil {
		a.log.Error("could not delete Synapse's start token; trying again in a second", "error", err)
		a.warn.set(wStartTokenDel, "Synapse's start token could not be deleted ("+err.Error()+"); until it is, or its time has "+
			"passed, a start may still bring Synapse up, so nothing is released or claimed")
		return serve.TokenDeleted{Gen: gen}
	}
	a.warn.clear(wStartTokenDel)
	return serve.TokenDeleted{Gen: gen, OK: true}
}

// servePersist writes the machine's current disk state.
func (a *Agent) servePersist() error {
	return a.autoSave(func(s *autoStateDisk) { s.Serve = a.serveState().Disk() })
}

func (a *Agent) etcdClient() EtcdClient {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return a.am.etcd
}

func (a *Agent) cancelStart() {
	a.am.mu.Lock()
	cancel := a.am.startCancel
	a.am.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// serveWrite writes a claim (with the compare that Patroni's lock names this
// node) or a release, by compare-and-swap on rev.
func (a *Agent) serveWrite(ctx context.Context, op uint64, rec serve.Record, rev int64, claim bool) serve.Wrote {
	w := serve.Wrote{Op: op, Result: serve.NotSent}
	ec := a.etcdClient()
	val, err := json.Marshal(rec)
	if ec == nil || err != nil {
		return w
	}
	key := leaderKey(a.cfg.Auto.Cluster)
	cmps := []etcdgw.Compare{etcdgw.ModIs(key, rev)}
	if claim {
		cmps = append(cmps, etcdgw.ValueIs(patroniLeaderKey(a.cfg.Auto.Cluster), []byte(a.cfg.NodeID)))
	}
	// The write is not cut short by the tick: an answer is worth more than
	// a doubt.
	wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.storeBudget())
	ok, h, err := ec.PutIfAt(wctx, key, val, cmps...)
	cancel()
	what := "claim of epoch"
	if !claim {
		what = "release of epoch"
	}
	switch {
	case err != nil && etcdgw.NotApplied(err):
		// etcd refused it (the NOSPACE alarm, say), or it never had a
		// connection: certainly not applied, so not in doubt (rule 2). It
		// is tried again after the next read.
		a.log.Warn("the leader record's "+what+" was not applied; it is tried again after the next read", "epoch", rec.Epoch, "error", err)
	case err != nil:
		w.Result = serve.InDoubt
		a.log.Warn("the answer to the leader record's "+what+" was lost; the record is read again", "epoch", rec.Epoch, "error", err)
	case !ok:
		w.Result = serve.Rejected
		a.log.Info("the leader record's "+what+" was refused: the record changed, or Patroni's lock no longer names this node",
			"epoch", rec.Epoch)
	default:
		w.Result, w.Rev = serve.Acked, h.Revision
		if claim {
			a.log.Info("claimed the leader record", "epoch", rec.Epoch, "revision", h.Revision)
			a.housekeepSoon.Store(true)
		} else {
			a.log.Info("marked the leader record released: Synapse is stopped here", "epoch", rec.Epoch)
		}
	}
	return w
}

// readEvent is a read of the store as the machine sees it.
func (a *Agent) readEvent(sv storeView) serve.Read {
	r := serve.Read{At: sv.clk, OK: sv.ok()}
	if !r.OK {
		return r
	}
	r.Found, r.Rev = sv.recFound, sv.recRev
	if sv.recFound && sv.recErr == nil {
		r.Valid, r.Rec = true, sv.rec
	}
	if sv.lockFound {
		r.Lock = sv.lockHolder
	}
	return r
}

// patroniEvent is Patroni's answer as the machine sees it.
func (a *Agent) patroniEvent(v patroniView) serve.Patroni {
	e := serve.Patroni{At: a.serveClockAt(v.at), Why: v.why}
	switch {
	case v.leader:
		e.Answer = serve.Yes
	case v.no:
		// Still the lock's holder (stopping Postgres for a switchover, say):
		// a give-up's hold goes on until the lock leaves.
		e.Answer, e.Holds = serve.No, v.holdsLock && v.status.Name == a.cfg.NodeID
	}
	return e
}

// serveWritable asks Postgres whether it accepts writes and tells the
// machine: only an explicit "read-only" is a no (D23).
func (a *Agent) serveWritable(ctx context.Context) {
	at := a.serveClock()
	w, known := a.autoWritable(ctx)
	e := serve.Postgres{At: at}
	switch {
	case w:
		e.Answer = serve.Yes
	case known:
		e.Answer = serve.No
	}
	a.serveStep(ctx, e)
}

// serveSynapse brings the Synapse container in line with the machine, and
// tells the machine what the gate found.
func (a *Agent) serveSynapse(ctx context.Context) (synapse.Status, error) {
	now := a.serveClock()
	s := a.serveState()
	may := s.MayRun(now)
	seq := s.StartSeq()
	cond := synapse.Conditions{Leader: may, FencePassed: may, PostgresWritable: may, StartGuard: a.autoStartGuard,
		StopAnyway: s.NeedStop(now)}
	if !may {
		cond.Why = s.WhyNot(now)
		a.cancelSync()
		a.autoWithdraw(ctx)
	}
	gctx, cancel := context.WithTimeout(ctx, a.gateBudget())
	gst, gerr := a.gate.Reconcile(gctx, cond)
	cancel()
	if errors.Is(gerr, synapse.ErrStartRefused) {
		a.log.Info("Synapse not started", "reason", gerr)
		gerr = nil
	}
	if gst.Found {
		a.serveStep(ctx, serve.Synapse{Running: gst.Running, Seq: seq})
	}
	a.synapseWarnings(gst, gerr)
	return gst, gerr
}

// autoStartGuard is the gate's start guard: the machine decides (MayStart),
// after Postgres and Patroni are asked again when their answers would be too
// old by the time both have answered (C6, P6). The start is on disk before
// it is made (rule 4); its context ends at the lease's stop or on a cancel.
func (a *Agent) autoStartGuard(ctx context.Context) (context.Context, func(error), error) {
	// D33: only a container that runs the start gate keeps a start that the
	// engine carries out late, or that another made, from running Synapse.
	if problem, err := a.synapseStartGate(ctx); err != nil || problem != "" {
		if err != nil {
			return nil, nil, fmt.Errorf("the Synapse container's start gate could not be checked: %w", err)
		}
		a.warn.set(wStartGate, startGateMessage(problem, true))
		return nil, nil, errors.New("the Synapse container does not run synha's start gate: " + problem)
	}
	a.warn.clear(wStartGate)
	a.refreshStartAnswers(ctx)
	var allow *serve.AllowStart
	for _, act := range a.serveApply(serve.StartRequest{}) {
		switch x := act.(type) {
		case serve.AllowStart:
			allow = &x
		case serve.RefuseStart:
			return nil, nil, errors.New(x.Why)
		}
	}
	if allow == nil {
		return nil, nil, errors.New("the serving machine did not answer the start request")
	}
	if err := a.servePersist(); err != nil {
		a.serveStep(ctx, serve.StartResult{Op: allow.Op, NotSent: true})
		return nil, nil, fmt.Errorf("the start could not be recorded in the local state file: %w", err)
	}
	// The token last, right before the engine is asked (D33).
	if err := a.writeStartToken(allow.NotAfter, allow.BootUntil, allow.Epoch, allow.Nonce); err != nil {
		a.warn.set(wStartToken, "Synapse's start token could not be written ("+err.Error()+"), so Synapse is not started")
		a.serveStep(ctx, serve.StartResult{Op: allow.Op, NotSent: true})
		return nil, nil, err
	}
	a.warn.clear(wStartToken)
	sctx, cancel := context.WithDeadline(ctx, a.monoTime(allow.Until))
	a.am.mu.Lock()
	a.am.startCancel = cancel
	a.am.mu.Unlock()
	var once sync.Once
	return sctx, func(err error) {
		once.Do(func() {
			cancel()
			a.am.mu.Lock()
			a.am.startCancel = nil
			a.am.mu.Unlock()
			a.serveStep(context.WithoutCancel(ctx), serve.StartResult{Op: allow.Op, Started: err == nil})
		})
	}, nil
}

// refreshStartAnswers asks Postgres and then Patroni again when their last
// answers would be older than the machine accepts by the time both have
// answered. Postgres first: Patroni's yes counts from the start of its ask.
func (a *Agent) refreshStartAnswers(ctx context.Context) {
	limit := max(autoYesFresh-autoQueryTimeout, 0)
	if _, pg := a.serveState().AnswerAge(a.serveClock()); pg > limit {
		a.serveWritable(ctx)
	}
	if yes, _ := a.serveState().AnswerAge(a.serveClock()); yes > limit {
		a.am.mu.Lock()
		pc := a.am.patroni
		a.am.mu.Unlock()
		if pc != nil {
			a.serveStep(ctx, a.patroniEvent(a.askPatroni(ctx, pc)))
		}
	}
}

// serveStatus is the machine's view now.
func (a *Agent) serveStatus() serve.Status { return a.serveState().Status(a.queryClock()) }

// autoResume ends a give-up's hold, so that this node claims again at its
// next tick (over its own released record, without a wait).
func (a *Agent) autoResume(ctx context.Context, log string) {
	a.serveStep(ctx, serve.Resume{})
	a.log.Warn(log)
}
