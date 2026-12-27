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
	am.mu.Lock()
	am.sm, am.rec, am.wcmp = serve.New(a.serveParams()), recMirror{}, writeCompare{}
	am.mu.Unlock()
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
// A read is fed with serveReadApply, and a write's answer with
// serveApplyVal, which keep the leader record's value beside the machine.
func (a *Agent) serveApply(ev serve.Event) []serve.Action { return a.serveApplyVal(ev, nil) }

// serveApplyVal steps the machine, and keeps in step with it what its
// compare-and-swap writes compare (D34): val is the leader record's value as
// read, with a Read, or as written, with an acknowledged Wrote. The value a
// claim or a release compares is taken when the machine decides the write,
// in the same step: a read stepped later cannot change it.
func (a *Agent) serveApplyVal(ev serve.Event, val []byte) []serve.Action {
	now := a.serveClock()
	am := a.am
	am.mu.Lock()
	defer am.mu.Unlock()
	var acts []serve.Action
	am.sm, acts = serve.Step(am.sm, now, ev)
	a.publishLease(am.sm, now)
	switch e := ev.(type) {
	case serve.Start:
		am.rec.started = true
	case serve.Read:
		am.rec.read(e, val)
	case serve.Wrote:
		if e.Op == am.wcmp.op {
			if e.Result == serve.Acked {
				am.rec.wrote(e.Rev, val)
			}
			am.wcmp = writeCompare{}
		}
	}
	for _, act := range acts {
		switch x := act.(type) {
		case serve.Claim:
			am.wcmp = am.rec.claimCompare(x)
		case serve.Release:
			am.wcmp = am.rec.releaseCompare(x)
		}
	}
	return acts
}

// serveReadApply steps the machine with a read of the store.
func (a *Agent) serveReadApply(sv storeView) []serve.Action {
	val := sv.recVal
	if sv.recFound && val == nil {
		val = []byte{} // an empty value is a value
	}
	return a.serveApplyVal(a.readEvent(sv), val)
}

// serveRead steps the machine with a read of the store and carries out what
// follows.
func (a *Agent) serveRead(ctx context.Context, sv storeView) { a.serveRun(ctx, a.serveReadApply(sv)) }

// recMirror is the serving machine's newest read of the leader record, as
// serve.State keeps it, with the record's exact value: the machine takes
// what a read stands for only from a read begun no earlier than the one
// before (serve.go, onRead), and an acknowledged write of this node stands
// for the record at its revision, the read's start unchanged (onWrote). A
// claim compares the revision of that read (0: no record), so here it
// compares the value too.
type recMirror struct {
	// started: the machine has had its Start (it ignores every event before).
	started bool
	have    bool
	at      time.Duration // the read's start on the machine's monotonic clock
	found   bool
	rev     int64
	val     []byte
	// known: val is the value at rev. A read stepped without its value
	// (serveApply) leaves it unknown, and no claim on rev is sent.
	known bool
}

func (m *recMirror) read(r serve.Read, val []byte) {
	if !m.started || !r.OK || m.have && r.At.Mono < m.at {
		return
	}
	*m = recMirror{started: true, have: true, at: r.At.Mono, found: r.Found, rev: r.Rev}
	if r.Found {
		m.val, m.known = append([]byte{}, val...), val != nil
	}
}

func (m *recMirror) wrote(rev int64, val []byte) {
	m.found, m.rev, m.val, m.known = true, rev, append([]byte{}, val...), val != nil
}

// writeCompare is the leader record's value a write decided as op compares
// besides the record's revision; ok false: none can be named, and the write
// is not sent.
type writeCompare struct {
	op  uint64
	val []byte
	ok  bool
	why string
}

// claimCompare: a claim on a revision above 0 compares the value of the read
// it was decided on, the machine's newest. When the mirror does not hold
// that revision's value, the two disagree, and the claim is not sent.
func (m recMirror) claimCompare(c serve.Claim) writeCompare {
	w := writeCompare{op: c.Op, ok: true}
	switch {
	case c.Rev == 0:
	case !m.found || m.rev != c.Rev:
		w.ok = false
		w.why = fmt.Sprintf("the claim compares revision %d, but the newest read this agent kept is of revision %d (found %v)",
			c.Rev, m.rev, m.found)
	case !m.known:
		w.ok = false
		w.why = fmt.Sprintf("the value of revision %d, which the claim compares, was not kept", c.Rev)
	default:
		w.val = m.val
	}
	return w
}

// releaseCompare: a release compares this node's own record, unreleased. The
// value kept from the newest read when that is the record at the release's
// revision (the exact bytes there, also when an earlier process wrote
// them); otherwise the record as this agent writes it, which etcd then
// refuses when it holds anything else (Rejected, not a loop of not sent).
func (m recMirror) releaseCompare(r serve.Release) writeCompare {
	own := r.Record
	own.Released = false
	if m.found && m.known && m.rev == r.Rev {
		if got, err := parseLeaderRecord(m.val); err == nil && got == own {
			return writeCompare{op: r.Op, val: m.val, ok: true}
		}
	}
	val, err := json.Marshal(own)
	if err != nil {
		return writeCompare{op: r.Op, why: "the record cannot be encoded: " + err.Error()}
	}
	return writeCompare{op: r.Op, val: val, ok: true}
}

// writeCompareFor is the value the write op compares.
func (a *Agent) writeCompareFor(op uint64) writeCompare {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	if w := a.am.wcmp; w.op == op {
		return w
	}
	return writeCompare{op: op, why: fmt.Sprintf("no compare value was kept for write %d", op)}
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
	write := func(op uint64, rec serve.Record, rev int64, claim bool) []serve.Action {
		w, val := a.serveWrite(ctx, op, rec, rev, claim)
		if w.Result == serve.InDoubt {
			lost++
		}
		return a.serveApplyVal(w, val)
	}
	for round := 0; len(acts) > 0 && round < serveRounds; round++ {
		var next []serve.Action
		for _, act := range acts {
			switch x := act.(type) {
			case serve.Persist:
				// Handed to the state file's writer; what depends on it
				// waits for it below, the guards never do (G1).
				a.serveNote()
			case serve.Claim:
				// The claim's epoch (Highest) goes on disk before the claim,
				// as before D41, when this wrote the file itself here, but
				// waiting at most autoSaveWait. A write that fails or does
				// not return in time does not stop the claim (D23, a loud
				// warning; the model sends it after a failed Persist too,
				// fPersistFail): after a restart the record it wrote is
				// another process's, so the node claims above it and waits
				// a full W (scenarioRestartDuringTheWait).
				if err := a.servePersist(); err != nil {
					a.log.Warn("the claim's epoch is not on disk before the claim; claiming anyway (D23)",
						"epoch", x.Record.Epoch, "error", err)
				}
				next = append(next, write(x.Op, x.Record, x.Rev, true)...)
			case serve.Release:
				// The give-up is on disk before the release (rule 4): this
				// waits, at most autoSaveWait, until the file holds the
				// current state, and writes it again when an earlier write
				// failed.
				if a.servePersist() == nil {
					next = append(next, write(x.Op, x.Record, x.Rev, false)...)
				} else {
					next = append(next, a.serveApply(serve.Wrote{Op: x.Op, Result: serve.NotSent})...)
				}
			case serve.ReadStore:
				if lost >= 2 {
					continue
				}
				if ec := a.etcdClient(); ec != nil {
					next = append(next, a.serveReadApply(a.readStore(ctx, ec))...)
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
	a.serveNote()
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

// serveNote hands the machine's current disk state to the state file's
// writer, without waiting.
func (a *Agent) serveNote() {
	a.autoNote(func(s *autoStateDisk) { s.Serve = a.serveState().Disk() })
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
// node) or a release, by compare-and-swap on rev and, above revision 0, on
// the record's value there (D34): a restore that reuses revisions can put
// another record at rev, and a write decided on one record must not land on
// another. It returns the answer and, when acknowledged, the value written.
func (a *Agent) serveWrite(ctx context.Context, op uint64, rec serve.Record, rev int64, claim bool) (serve.Wrote, []byte) {
	w := serve.Wrote{Op: op, Result: serve.NotSent}
	ec := a.etcdClient()
	val, err := json.Marshal(rec)
	if ec == nil || err != nil {
		return w, nil
	}
	key := leaderKey(a.cfg.Auto.Cluster)
	cmps := []etcdgw.Compare{etcdgw.ModIs(key, rev)}
	if rev != 0 {
		wc := a.writeCompareFor(op)
		if !wc.ok {
			// The mirror of the machine's read disagrees with the machine: a
			// bug, not a state of the store. Nothing is sent; the machine
			// reads again and decides again.
			a.log.Error("BUG: the leader record's write was not sent, because the value it must compare is not known; it is "+
				"decided again after the next read", "epoch", rec.Epoch, "revision", rev, "claim", claim, "why", wc.why)
			return w, nil
		}
		cmps = append(cmps, etcdgw.ValueIs(key, wc.val))
	}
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
		return w, val
	}
	return w, nil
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
	// Term: the record's epoch; a new one ends the start back-off (D54).
	cond := synapse.Conditions{Leader: may, FencePassed: may, PostgresWritable: may, StartGuard: a.autoStartGuard,
		StopAnyway: s.NeedStop(now), Term: s.Status(now).Epoch}
	if !may {
		cond.Why = s.WhyNot(now)
		a.cancelSync()
		a.autoWithdraw(ctx)
		a.warn.clear(wSequences)
	} else {
		// D42: once it takes pushes again, it keeps what they delete.
		a.rescueServed(true)
	}
	recvGen := a.receiveGen()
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
	// D40: a node that may not serve and whose Synapse is known stopped
	// takes the other node's pushes; the start guard closes them again.
	a.am.mu.Lock()
	seen := a.am.disk.Seen
	a.am.mu.Unlock()
	a.receiveSet(recvGen, !may && gerr == nil && !gst.Running, seen)
	return gst, gerr
}

// autoStartGuard is the gate's start guard: Synapse's sequences are written
// to the WAL (D38), then the machine decides (MayStart), after Postgres and
// Patroni are asked again when their answers would be too old by the time
// both have answered (C6, P6). The start is on disk before it is made (rule
// 4); its context ends at the lease's stop or on a cancel.
func (a *Agent) autoStartGuard(ctx context.Context) (context.Context, func(error), error) {
	// D33: only a container that runs the start gate keeps a start that the
	// engine carries out late, or that another made, from running Synapse.
	ct, err := a.eng.Find(ctx, a.synapseRef)
	if err != nil {
		return nil, nil, fmt.Errorf("the Synapse container's start gate could not be checked: %w", err)
	}
	if problem := startGateProblem(ct, a.cfg.Synapse.StartTokenDir); problem != "" {
		a.warn.set(wStartGate, startGateMessage(problem, true))
		return nil, nil, errors.New("the Synapse container does not run synha's start gate: " + problem)
	}
	a.warn.clear(wStartGate)
	// D39: only a container whose gate watches the serving lease stops a
	// Synapse whose lease has ended without the engine.
	if problem := leaseWatcherProblem(ct, a.cfg.Synapse.LeaseDir); problem != "" {
		a.warn.set(wLeaseWatcher, leaseWatcherMessage(problem))
		return nil, nil, errors.New("the Synapse container does not run synha's lease watcher: " + problem)
	}
	a.warn.clear(wLeaseWatcher)
	// D38: the stream positions Synapse will read, in the WAL for the other
	// node, before the answers are made fresh for the machine's decision.
	if err := a.logSequences(ctx); err != nil {
		return nil, nil, err
	}
	// D40: no push from the other node writes into this node once its
	// Synapse starts. Before the answers are made fresh: the wait for a push
	// to stop can take a second or two.
	endRecv, err := a.receiveClose()
	if err != nil {
		return nil, nil, err
	}
	granted := false
	defer func() {
		if !granted {
			endRecv()
		}
	}()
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
	// The lease the start was granted under in the file before the gate
	// looks for it (D39), then the token, right before the engine is asked
	// (D33).
	if err := a.flushLease(); err != nil {
		a.serveStep(ctx, serve.StartResult{Op: allow.Op, NotSent: true})
		return nil, nil, err
	}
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
	granted = true
	return sctx, func(err error) {
		once.Do(func() {
			cancel()
			a.am.mu.Lock()
			a.am.startCancel = nil
			a.am.mu.Unlock()
			a.serveStep(context.WithoutCancel(ctx), serve.StartResult{Op: allow.Op, Started: err == nil})
			endRecv()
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
