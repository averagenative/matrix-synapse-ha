package serve_test

// The transitions and checks of the model checker for the serve machine
// (design D32): two machines driven against the world of model_world_test.go.
// The search itself is in model_search_test.go. The canonical encoding does
// not change when the whole world is shifted in time, so bounded budgets (F
// faults, K moves of Patroni's lock, G operator commands) give a finite
// state space: the exhaustive search covers every trace of any length within
// the budgets, and ends when no new state is left (or at a limit, which it
// reports).
//
// Reduction: while one agent has deliveries due and nothing else that touches
// it is enabled, only that agent's transitions are explored (an ample set:
// they touch only that agent's state, do not change which Synapse is up or
// what the store holds, and time cannot advance until they are done). The
// checks are written so that those steps are invisible to them: S2 and S3
// look at the agent's own machine only against facts that its own store
// writes change (and those disable the reduction), and S1's excuses are
// world facts that change only at unit boundaries, restarts, engine events
// and store restores, never in an agent's own steps. Further, a world and its mirror
// image (a and b exchanged) are one state, and the machine's reasons in words
// are encoded only as empty or not (model_world_test.go).
//
// The checks, from the invariant and the world (never from serve.go):
//
//	S1   two Synapses never run at once, but for the excuses (excuse)
//	S2   a node does not get to run within W of its claim committing over the other's unreleased record
//	S3   a release in the store (written since any restore) never while its node's Synapse runs or may start
//	     (a stale release landing on a record a restore gave its revision again is one: commit compares values, D34)
//	S3b  a release never commits within W of its node's claim over the other's unreleased record
//	S4   claims' epochs grow, but for rule 5's claim over the node's own record at its epoch
//	L1   with the faults over and a node holding the lock, it serves within liveBound units
//	L2   ... and the healthy continuation reaches no fixed point where it does not
//	L3   no more than maxSteps transitions within one unit (a livelock)

import (
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

type config struct {
	name   string
	b      bounds
	faults uint32 // the fault kinds allowed
	F      int    // faults per trace
	K      int    // moves of Patroni's lock per trace
	G      int    // operator commands (GiveUp, Resume) per trace
	mk     func(serve.Params) machine
	// revOnly: the store compares a write's revision only, not the record's
	// value (the bug D34's value compare closes; TestModelFindsMutations).
	revOnly bool
	roots   []*world
	// milestones a scenario must reach (tags of transitions, in order).
	milestones []string
	liveness   bool
	// rawObs: the driver takes observations while a start is in flight (the
	// real one does not: the gate serializes them).
	rawObs bool
	// noSymmetry: a world and its mirror image are different states.
	noSymmetry bool
	// masks: root causes already found and reported, kept out of the search
	// by the driver so that it can find others.
	masks map[string]bool
	// caps, when set, bounds the faults of each kind (the pair sweep);
	// nodeCaps, when set, the faults of each node-bound kind on each node (a
	// split of the sweep, which turns node symmetry off).
	caps     *[nFaults]uint8
	nodeCaps *[nFaults][2]uint8
	// after, when set: a fault of kind f may strike only once one of kind
	// after[f] has (-1: any time); the order split of the sweep.
	after *[nFaults]int8
	// moveAt, when set: Patroni's lock moves only when exactly that many
	// faults have struck (the lock-move position split of the sweep).
	moveAt *int
	// windows, when set: the fault that makes the count base+1 may strike
	// only in a unit T of its window (the time splits of the sweep; at most
	// one window per base). Until it strikes, the encoding keeps where now is
	// against the window (model_split_test.go says why that is exact).
	windows []window
	// opWindows, when set: the operator command that makes the count base+1
	// may be given only in a unit T of its window (the operator time split
	// of the sweep; at most one window per base), kept in the encoding as
	// windows are.
	opWindows []window
	// onState, when set, sees every new state (the split cross-check).
	onState func(w *world)
	// plant, when set, sees every transition (from, to) and may arm a
	// planted bug in to (world.plant) or report it (to.viol): the
	// repetition rule's parity mutants (model_repeat_test.go). Nil in every
	// real search; world.plant is encoded only when it is set.
	plant func(from, to *world)
	// noOrder: the encoding without its order bits (opOrder), as it was
	// before 2026-12-17; only TestModelFindsResumeOrder, to show what they
	// find.
	noOrder bool
	// reportMismatch: the caller fails the test on the report's mismatch
	// (searcher.checkKey) itself, as the sweep does; otherwise search panics.
	reportMismatch bool
	// stop at the first violation (mutation checks).
	first     bool
	maxStates int
	maxDepth  int
	// stopAt: the search stops then (the sweep's worker schedule), zero none.
	stopAt time.Time
	// pause: a file whose existence stops the search (the sweep's pause
	// file), checked every second; empty none.
	pause     string
	tableBits int
	workers   int
	timeout   time.Duration
	// growth: a file for the search's growth, a line a minute (the sweep's).
	growth string
}

// window is a fault's time window (config.windows): the fault that makes
// the count base+1 strikes in a unit T with lo <= T <= hi (hi -1: no end);
// or an operator command's (config.opWindows), with the commands' count.
type window struct{ base, lo, hi int }

// in: the next fault (command) may come now, at T with n struck (given), as
// far as the window is concerned.
func (wnd window) in(n, T int) bool {
	return n != wnd.base || T >= wnd.lo && (wnd.hi < 0 || T <= wnd.hi)
}

type succ struct {
	w     *world
	label string
}

// --- transitions ---------------------------------------------------------------------

// successors are w's next worlds, in a fixed order (traces replay by index).
// all: every enabled transition, without the reduction (scripts).
func (md *model) successors(w *world, lab bool) []succ { return md.succs(w, lab, false) }

func (md *model) succs(w *world, lab, all bool) []succ {
	var out []succ
	amp := -1
	for i := range w.n {
		if !all && md.localDue(w, i) && !md.ownGlobal(w, i) {
			amp = i
			break
		}
	}
	if amp >= 0 {
		md.locals(w, amp, lab, &out)
	} else {
		for i := range w.n {
			md.locals(w, i, lab, &out)
		}
		md.globals(w, lab, &out)
	}
	for _, s := range out {
		s.w.steps = w.steps + 1
	}
	if amp < 0 && md.advanceOK(w) {
		nw := w.clone()
		md.advance(nw)
		nw.steps = 0
		nw.tags = append(nw.tags, "advance")
		out = append(out, succ{nw, fmt.Sprintf("--- T=%d", nw.T)})
	}
	if md.cfg.plant != nil {
		for _, s := range out {
			md.cfg.plant(w, s.w)
		}
	}
	return out
}

// maxSteps bounds the transitions within one unit: more is a livelock (the
// agents or the store keep acting while time stands still).
const maxSteps = 300

func (md *model) newX(w *world, i int, lab bool) *x {
	return &x{md: md, w: w.clone(), lab: lab, node: i, crashAt: -1, failAt: -1, tokFailAt: -1}
}

func (md *model) emit(out *[]succ, t *x, desc string) {
	l := ""
	if t.lab {
		l = names[t.node] + ": " + desc
		if s := t.label(); s != "" {
			l += ": " + s
		}
	}
	*out = append(*out, succ{t.w, l})
}

func (md *model) faulted(t *x, f fault) {
	t.w.faults++
	t.w.fk[f]++
	t.w.fkn[f][t.node]++
	t.tag(faultNames[f])
	t.logf("FAULT %s", faultNames[f])
}

// variants runs f, an agent step of node i, plainly and with the faults that
// can strike in it: a crash before any of its actions or after all of them, a
// failed Persist.
func (md *model) variants(w *world, i int, lab bool, out *[]succ, desc string, f func(t *x)) {
	t := md.newX(w, i, lab)
	f(t)
	md.emit(out, t, desc)
	nacts, npers := t.nacts, t.npers
	if md.canOn(w, fCrash, i) {
		for k := 0; k <= nacts; k++ {
			t := md.newX(w, i, lab)
			t.crashAt = k
			f(t)
			if !t.dead {
				t.logf("CRASH")
				md.crash(t.w, i)
			}
			md.faulted(t, fCrash)
			md.emit(out, t, desc)
		}
	}
	if md.canOn(w, fPersistFail, i) {
		for j := 0; j < npers; j++ {
			t := md.newX(w, i, lab)
			t.failAt = j
			f(t)
			md.faulted(t, fPersistFail)
			md.emit(out, t, desc)
		}
	}
	if md.canOn(w, fTokenFail, i) {
		for j, op := range t.tokOps {
			for _, written := range []bool{false, true} {
				if written && op != 'w' {
					continue
				}
				t := md.newX(w, i, lab)
				t.tokFailAt, t.tokWritten = j, written
				f(t)
				md.faulted(t, fTokenFail)
				md.emit(out, t, desc)
			}
		}
	}
}

func (md *model) locals(w *world, i int, lab bool, out *[]succ) {
	if !w.live(i) {
		return
	}
	n := &w.n[i]
	now := w.clock(i)
	for j, it := range n.inbox {
		if !n.deliverable(it, w.T) {
			continue
		}
		md.variants(w, i, lab, out, "delivers", func(t *x) { md.deliver(t, j) })
	}
	if md.guardNeeded(w, i, now) {
		t := md.newX(w, i, lab)
		md.issueStop(t.w, i)
		t.w.n[i].guarded = true
		t.tag("guard")
		if t.lab {
			t.logf("the guard stops Synapse (%s)", n.m.WhyNot(now))
		}
		md.emit(out, t, "guard")
	}
	if md.startNeeded(w, i, now) {
		md.variants(w, i, lab, out, "start", func(t *x) { t.tag("start-request"); t.step(serve.StartRequest{}) })
	}
	if md.cancelNeeded(w, i, now) {
		md.variants(w, i, lab, out, "start deadline", func(t *x) {
			n := &t.w.n[i]
			s := n.start
			n.late = append(n.late, elate{deadline: s.issued + md.b.Ds, errT: t.w.T})
			n.start = nil
			t.tag("start-cancelled")
			t.logf("the start is cancelled at its deadline")
			t.step(serve.StartResult{Op: s.op})
		})
	}
	if w.ops < md.cfg.G && md.opInWindows(w) {
		t := md.newX(w, i, lab)
		t.w.ops++
		if !n.gaveUp {
			t.w.n[i].gaveUp = true
			t.tag("giveup")
			t.step(serve.GiveUp{Why: "switchover", HoldUntil: now.Mono + time.Duration(md.b.Hold)*unit})
		} else {
			t.w.n[i].gaveUp, t.w.n[i].demoting = false, false
			t.tag("resume")
			t.step(serve.Resume{})
		}
		md.emit(out, t, "operator")
	}
}

// ownNonce: nonce was written by node i's process proc.
func ownNonce(i, proc int, nonce string) bool { return strings.HasPrefix(nonce, token(i, proc)+".") }

// deliver hands inbox item j to the machine, with the driver's own checks.
func (md *model) deliver(t *x, j int) {
	w, i := t.w, t.node
	n := &w.n[i]
	it := n.inbox[j]
	n.inbox = slices.Delete(n.inbox, j, j+1)
	wr := n.write
	if it.kind == 'w' {
		n.write = nil
	}
	if it.tick {
		// The tick goes on: Patroni and Postgres after its read, the
		// observation after them (when there is one).
		switch it.kind {
		case 'r':
			n.tick = 'p'
			if !slices.ContainsFunc(n.inbox, func(it item) bool { return it.tick && it.kind == 'p' }) {
				n.tick = 'o'
			}
		case 'p':
			n.tick = 'o'
		}
		if n.tick == 'o' && !slices.ContainsFunc(n.inbox, func(it item) bool { return it.tick && it.kind == 'o' }) || it.kind == 'o' {
			n.tick = 0
		}
	}
	t.tag("deliver-" + string(it.kind))
	if it.kind == 'o' && !md.cfg.rawObs {
		// The gate looks now; while a start is in flight it is busy with
		// it, and this tick has no observation.
		it.evs = nil
		if n.start == nil {
			it.evs = []serve.Event{serve.Synapse{Running: w.running(i), Seq: n.m.StartSeq()}}
		}
	}
	for _, ev := range it.evs {
		if t.dead {
			return
		}
		switch v := ev.(type) {
		case serve.Read:
			if v.OK {
				// The driver holds the store as lost when the read shows no
				// record, or an older one, than a read that ended before this
				// one began; that read reaches the machine as failed.
				if v.Found && v.Valid && v.Rec.Epoch < it.seen || !v.Found && it.seen > 0 {
					if n.m.Disk().Lost == "" {
						t.tag("store-lost")
					}
					t.step(serve.StoreLost{Why: "the record is gone or older than one this node saw"})
					ev = serve.Read{At: v.At}
					break
				}
				if v.Found && v.Valid {
					n.seen = max(n.seen, v.Rec.Epoch)
					if !v.Rec.Released && ownNonce(i, n.proc, v.Rec.Nonce) {
						n.conf = max(n.conf, it.sent)
					}
				}
			}
		case serve.Wrote:
			if it.claim && v.Result == serve.Acked {
				n.conf = max(n.conf, it.sent)
			}
		case serve.Synapse:
			n.sawUp = v.Running
		case serve.StartResult:
			n.sawUp = v.Started
		case serve.Stopped:
			n.sawUp = false
		}
		if r, ok := ev.(serve.Read); ok && r.OK && (!n.lr.have || r.At.Mono >= n.lr.at) {
			// The machine takes what a read stands for from its newest one.
			n.lr = lastRead{have: true, at: r.At.Mono, found: r.Found, rev: r.Rev, rec: r.Rec}
		}
		if v, ok := ev.(serve.Wrote); ok && it.kind == 'w' && v.Result == serve.Acked && wr != nil && wr.op == v.Op {
			// An acknowledged write of its own stands for the record at its
			// revision (the machine's read becomes it; the read's time stays).
			n.lr.found, n.lr.rev, n.lr.rec = true, v.Rev, wr.rec
		}
		t.step(ev)
	}
	if !t.dead && n.readWanted && n.outstanding() == 0 {
		n.readWanted = false
		w.sendRead(i)
	}
}

// poll begins the unit's tick: the store's read and Patroni's answer are
// asked at once, and stepped in that order when both are in, then the
// observation of the engine (the gate's, not taken while a start is in
// flight). A faulty answer from Patroni is not part of the sequence: the
// tick's watcher can step a no at any time. When the last tick still waits
// for its read, this unit has none.
func (md *model) poll(t *x, pa serve.Answer, faulty bool) {
	w, i := t.w, t.node
	n := &w.n[i]
	n.polled = true
	if n.tick != 0 {
		t.logf("the last tick still runs")
		return
	}
	now := w.clock(i)
	pg := serve.No
	if n.pleader {
		pg = serve.Yes
	}
	n.tick = 'r'
	// Holds: Patroni still holds the lock (a no while it demotes for a
	// switchover, or the patroni-no fault while it leads).
	pat := serve.Patroni{Answer: pa, At: now, Why: "not the leader", Holds: pa != serve.Yes && w.lock == i}
	n.inbox = append(n.inbox, item{evs: []serve.Event{pat, serve.Postgres{Answer: pg, At: now}},
		due: w.T, kind: 'p', sent: w.T, tick: !faulty})
	// The observation is taken when the gate looks, at the tick's end; in
	// raw mode, when the tick begins (it may then be stepped after a start
	// granted since).
	var obs []serve.Event
	if md.cfg.rawObs {
		obs = []serve.Event{serve.Synapse{Running: w.running(i), Seq: n.m.StartSeq()}}
	}
	n.inbox = append(n.inbox, item{evs: obs, due: w.T, kind: 'o', sent: w.T, tick: true})
	n.reads = append(n.reads, rreq{at: now, sent: w.T, seen: n.seen, tick: true})
	t.tag("poll")
	t.logf("polls: Patroni %s", ans(pa))
	t.step(serve.Tick{})
}

func (md *model) globals(w *world, lab bool, out *[]succ) {
	b := md.b
	for i := range w.n {
		n := &w.n[i]
		// The agent's poll, and the faults that strike at a unit's start.
		if w.live(i) && !n.polled {
			normal := serve.No
			if n.pleader && !n.demoting {
				normal = serve.Yes
			}
			t := md.newX(w, i, lab)
			md.poll(t, normal, false)
			md.emit(out, t, "poll")
			if n.gaveUp && n.pleader && !n.demoting && w.lock == i && n.tick == 0 {
				// A switchover asked after the give-up: Patroni demotes, and
				// from now answers no while it still holds the lock, until
				// the lock moves (not a fault).
				t := md.newX(w, i, lab)
				t.w.n[i].demoting = true
				t.logf("Patroni demotes for the switchover")
				md.poll(t, serve.No, false)
				md.emit(out, t, "poll")
			}
			if md.canOn(w, fPatUnknown, i) && n.tick == 0 {
				t := md.newX(w, i, lab)
				md.faulted(t, fPatUnknown)
				md.poll(t, serve.Unknown, true)
				md.emit(out, t, "poll")
			}
			if n.pleader && md.canOn(w, fPatNo, i) && n.tick == 0 {
				t := md.newX(w, i, lab)
				md.faulted(t, fPatNo)
				md.poll(t, serve.No, true)
				md.emit(out, t, "poll")
			}
			if md.canOn(w, fCrash, i) {
				t := md.newX(w, i, lab)
				md.faulted(t, fCrash)
				md.crash(t.w, i)
				md.emit(out, t, "crash")
			}
			if md.canOn(w, fReboot, i) {
				t := md.newX(w, i, lab)
				md.faulted(t, fReboot)
				md.crash(t.w, i)
				nn := &t.w.n[i]
				nn.up, nn.upBy, nn.start, nn.late, nn.stop = false, 0, nil, nil, nil
				nn.boot, nn.bootOff, nn.pleader, nn.demoting = nn.boot+1, 10-w.T, false, false
				md.emit(out, t, "reboot")
			}
			if md.canOn(w, fFreeze, i) {
				for _, d := range b.Freeze {
					t := md.newX(w, i, lab)
					md.faulted(t, fFreeze)
					t.w.n[i].frozenTo = w.T + d
					t.logf("the agent is frozen for %d", d)
					md.emit(out, t, "freeze")
				}
			}
			if md.canOn(w, fSuspend, i) {
				for _, d := range b.Suspend {
					t := md.newX(w, i, lab)
					md.faulted(t, fSuspend)
					t.w.n[i].suspTo = w.T + d
					t.logf("the node is suspended for %d", d)
					md.emit(out, t, "suspend")
				}
			}
			if md.canOn(w, fWallStep, i) {
				for _, d := range b.WallStep {
					t := md.newX(w, i, lab)
					md.faulted(t, fWallStep)
					t.w.n[i].wallOff += d
					t.logf("the wall clock steps %+d", d)
					md.poll(t, normal, false)
					md.emit(out, t, "poll")
				}
			}
		}
		// The store linearizes node i's reads.
		for k, r := range n.reads {
			if w.T < r.sent {
				continue
			}
			t := md.newX(w, i, lab)
			md.lin(t, k, false, w.T)
			md.emit(out, t, "store")
			if r.sent+b.Dr > w.T && md.canOn(w, fSlowRead, i) {
				t := md.newX(w, i, lab)
				md.faulted(t, fSlowRead)
				md.lin(t, k, false, r.sent+b.Dr)
				md.emit(out, t, "store")
			}
			if md.canOn(w, fReadFail, i) {
				t := md.newX(w, i, lab)
				md.faulted(t, fReadFail)
				md.lin(t, k, true, max(w.T, r.sent+b.Dr))
				md.emit(out, t, "store")
			}
		}
		// The store evaluates node i's write.
		if wr := n.write; wr != nil && !wr.evald && w.T >= wr.sent {
			late := max(w.T, wr.sent+b.Dw)
			t := md.newX(w, i, lab)
			md.eval(t, w.T, false, false)
			md.emit(out, t, "store")
			if !wr.slow && md.canOn(w, fSlowWrite, i) {
				t := md.newX(w, i, lab)
				md.faulted(t, fSlowWrite)
				t.w.n[i].write.slow = true
				if t.lab {
					t.logf("the store is slow with %s: it is evaluated up to T=%d", recStr(wr.rec), wr.sent+b.Dw)
				}
				md.emit(out, t, "store")
			}
			if md.canOn(w, fWriteLost, i) {
				t := md.newX(w, i, lab)
				md.faulted(t, fWriteLost)
				md.eval(t, late, true, false)
				md.emit(out, t, "store")
			}
			if md.canOn(w, fWriteStray, i) {
				t := md.newX(w, i, lab)
				md.faulted(t, fWriteStray)
				nn := &t.w.n[i]
				x := nn.write
				x.evald = true
				t.w.strays = append(t.w.strays, stray{node: i, release: x.release, rec: x.rec, rev: x.rev, sent: x.sent, want: x.want})
				nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.Wrote{Op: x.op, Result: serve.InDoubt}}, due: late, kind: 'w',
					sent: x.sent, claim: !x.release})
				if t.lab {
					t.logf("the store has not evaluated %s yet; its answer is lost", recStr(x.rec))
				}
				md.emit(out, t, "store")
			}
			if md.canOn(w, fWriteRefused, i) {
				// The store refuses it before or at its apply, on every
				// member alike (etcdgw.NotApplied): nothing is written, and
				// the agent reports it as not sent.
				t := md.newX(w, i, lab)
				md.faulted(t, fWriteRefused)
				nn := &t.w.n[i]
				x := nn.write
				x.evald = true
				nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.Wrote{Op: x.op, Result: serve.NotSent}}, due: w.T, kind: 'w',
					sent: x.sent, claim: !x.release})
				if t.lab {
					t.logf("the store refuses %s (not applied: no space); its answer is NotSent", recStr(x.rec))
				}
				md.emit(out, t, "store")
			}
			if md.canOn(w, fWriteRejOK, i) {
				probe := w.clone()
				if md.commit(probe, i, wr.release, wr.rec, wr.rev, wr.want) {
					t := md.newX(w, i, lab)
					md.faulted(t, fWriteRejOK)
					md.eval(t, w.T, false, true)
					md.emit(out, t, "store")
				}
			}
		}
		md.engine(w, i, lab, out)
		if !w.running(i) && !w.suspended(i) && md.canOn(w, fOpStart, i) {
			// The operator starts the container: Synapse comes up in it only
			// with a valid token (D33).
			t := md.newX(w, i, lab)
			md.faulted(t, fOpStart)
			nn := &t.w.n[i]
			if md.tokenValid(t.w, i) {
				nn.up, nn.upBy = true, 'o'
				t.logf("an operator starts Synapse")
			} else {
				t.logf("an operator starts Synapse's container; without a valid token it does not start Synapse")
			}
			md.emit(out, t, "operator")
		}
		if !n.alive {
			t := md.newX(w, i, lab)
			t.tag("restart")
			md.restart(t, false)
			md.emit(out, t, "restart")
			if n.tokOn && md.canOn(w, fTokenFail, i) {
				t := md.newX(w, i, lab)
				t.tag("restart")
				md.faulted(t, fTokenFail)
				md.restart(t, true)
				md.emit(out, t, "restart")
			}
		}
	}
	for j, s := range w.strays {
		if w.T < s.sent {
			continue
		}
		t := md.newX(w, s.node, lab)
		t.w.strays = slices.Delete(t.w.strays, j, j+1)
		if md.commit(t.w, s.node, s.release, s.rec, s.rev, s.want) {
			t.tag("stray-commit")
			if t.lab {
				t.logf("its earlier write %s on rev %d commits now", recStr(s.rec), s.rev)
			}
		} else {
			if t.lab {
				t.logf("its earlier write %s on rev %d is evaluated now and fails", recStr(s.rec), s.rev)
			}
		}
		md.emit(out, t, "store")
	}
	if w.moves < md.cfg.K && (md.cfg.moveAt == nil || w.faults == *md.cfg.moveAt) {
		var targets []int
		if w.lock >= 0 {
			targets = []int{-1, 1 - w.lock}
		} else {
			targets = []int{0, 1}
		}
		for _, to := range targets {
			for _, hung := range []bool{false, true} {
				if hung && (w.lock < 0 || !w.n[w.lock].pleader || !md.canOn(w, fPatHung, w.lock)) {
					continue
				}
				nw := w.clone()
				t := &x{md: md, w: nw, lab: lab, node: max(w.lock, 0), crashAt: -1, failAt: -1}
				nw.moves++
				if w.lock >= 0 {
					nw.n[w.lock].pleader, nw.n[w.lock].demoting = hung, false
				}
				if hung {
					md.faulted(t, fPatHung)
				}
				nw.lock = to
				if to >= 0 {
					nw.n[to].pleader = true
				}
				nw.tags = append(nw.tags, "lock:"+lockName(to))
				l := ""
				if lab {
					l = fmt.Sprintf("env: Patroni's lock moves from %q to %q", lockName(w.lock), lockName(to))
					if hung {
						l += " (the old leader's Patroni hangs, answering yes)"
					}
				}
				*out = append(*out, succ{nw, l})
			}
		}
	}
	if w.st.hasPrev && md.can(w, fRestore) {
		t := md.newX(w, 0, lab)
		md.faulted(t, fRestore)
		st := &t.w.st
		if st.found && !st.rec.Released {
			n := &t.w.n[nodeIndex(st.rec.Node)]
			n.erasedTo = max(n.erasedTo, w.T+md.W())
		}
		// When the last commit released the record the store goes back to,
		// the restore undoes that release in the store only: its holder
		// stopped serving under the record when it released it.
		st.undone = st.prevUndone || st.found && st.rec.Released && st.prevFound && !st.prevRec.Released &&
			st.rec.Node == st.prevRec.Node && st.rec.Epoch == st.prevRec.Epoch && st.rec.Nonce == st.prevRec.Nonce
		st.found, st.rec, st.rev, st.next = st.prevFound, st.prevRec, st.prevRev, st.prevRev+1
		if !st.found {
			st.rev = 0
		}
		st.hasPrev, st.restored, st.sinceRestore, st.prevUndone = false, true, false, false
		// Writes the old store had not yet committed die with it. A write a
		// node has sent and the store not yet evaluated (wnode.write) is
		// evaluated by the restored store, where revisions come again: it
		// commits only on the record it was decided on (commit, D34).
		t.w.strays = nil
		t.logf("env: the store is restored to its previous record")
		md.emit(out, t, "store")
	}
}

// engine adds node i's engine transitions: a start or a stop completing, a
// start whose client is gone carried out, and their faults.
func (md *model) engine(w *world, i int, lab bool, out *[]succ) {
	n := &w.n[i]
	if w.suspended(i) {
		return
	}
	if s := n.start; s != nil && w.T >= s.issued {
		t := md.newX(w, i, lab)
		nn := &t.w.n[i]
		// The container starts; Synapse in it only with a valid token.
		if !nn.up && md.tokenValid(t.w, i) {
			nn.up, nn.upBy = true, 'g'
			t.tag("synapse-up")
			t.logf("the engine starts Synapse (op %d)", s.op)
		} else if !nn.up {
			t.logf("the engine starts the container (op %d); without a valid token Synapse does not start", s.op)
		}
		nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op, Started: true}}, due: w.T, kind: 's', sent: w.T})
		nn.start = nil
		md.emit(out, t, "engine")
		if md.canOn(w, fStartFail, i) {
			t := md.newX(w, i, lab)
			md.faulted(t, fStartFail)
			nn := &t.w.n[i]
			nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op}}, due: w.T, kind: 's', sent: w.T})
			nn.start = nil
			md.emit(out, t, "engine")
		}
		if md.canOn(w, fStartSlow, i) {
			t := md.newX(w, i, lab)
			md.faulted(t, fStartSlow)
			nn := &t.w.n[i]
			nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op}}, due: w.T, kind: 's', sent: w.T})
			// The doubt window is [error, error + D): the last unit the
			// engine may carry the start out in is error + D - 1.
			nn.late = append(nn.late, elate{deadline: w.T + md.b.D - 1, errT: w.T, slow: true})
			nn.start = nil
			t.logf("the start returns an error; the engine may still carry it out until T=%d", w.T+md.b.D-1)
			md.emit(out, t, "engine")
		}
	}
	for j, l := range n.late {
		t := md.newX(w, i, lab)
		nn := &t.w.n[i]
		t.tag("late-start")
		if !nn.up && md.tokenValid(t.w, i) {
			nn.up, nn.upBy = true, 'l'
			t.tag("synapse-up")
			t.logf("the engine carries out a start whose client is gone")
		} else {
			t.logf("the engine carries out a start whose client is gone; without a valid token Synapse does not start")
		}
		nn.late = slices.Delete(nn.late, j, j+1)
		md.emit(out, t, "engine")
		if !l.slow && md.canOn(w, fStartSlow, i) {
			t := md.newX(w, i, lab)
			md.faulted(t, fStartSlow)
			t.w.n[i].late[j] = elate{deadline: l.errT + md.b.D - 1, errT: l.errT, slow: true}
			t.logf("the engine may carry out that start until T=%d", l.errT+md.b.D-1)
			md.emit(out, t, "engine")
		}
	}
	if s := n.stop; s != nil && w.T >= s.issued {
		t := md.newX(w, i, lab)
		nn := &t.w.n[i]
		nn.up, nn.upBy = false, 0
		if s.proc == nn.proc && nn.alive && s.report {
			nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.Stopped{Seq: s.seq}}, due: w.T, kind: 'x', sent: s.issued})
		}
		nn.stop = nil
		t.tag("synapse-down")
		t.logf("the engine stops Synapse")
		md.emit(out, t, "engine")
		if md.canOn(w, fStopFail, i) {
			t := md.newX(w, i, lab)
			md.faulted(t, fStopFail)
			nn := &t.w.n[i]
			nn.stop = nil
			// An excused Synapse whose stop failed is stopped at the guard's
			// next look: its excuse lasts that much longer.
			again := w.T + 1 + md.b.St
			if nn.missed && w.T <= nn.deadEnd {
				nn.deadEnd = max(nn.deadEnd, again)
			}
			if w.T < nn.erasedTo {
				nn.erasedTo = max(nn.erasedTo, again+1)
			}
			md.emit(out, t, "engine")
		}
	}
}

// lin linearizes node i's read k now, its answer due at due.
func (md *model) lin(t *x, k int, fail bool, due int) {
	w, i := t.w, t.node
	n := &w.n[i]
	r := n.reads[k]
	n.reads = slices.Delete(n.reads, k, k+1)
	ev := serve.Read{At: r.at, OK: !fail}
	if !fail && w.st.found {
		ev.Found, ev.Valid, ev.Rec, ev.Rev = true, true, w.st.rec, w.st.rev
	}
	if !fail {
		ev.Lock = lockName(w.lock)
	}
	n.inbox = append(n.inbox, item{evs: []serve.Event{ev}, due: due, kind: 'r', sent: r.sent, seen: r.seen, tick: r.tick})
	t.tag("lin")
	if t.lab {
		t.logf("the store answers its read (due T=%d): %s", due, evStr(ev, w.clock(i)))
	}
}

func (md *model) eval(t *x, due int, lost, rejOK bool) {
	w, i := t.w, t.node
	n := &w.n[i]
	wr := n.write
	wr.evald = true
	ok := md.commit(w, i, wr.release, wr.rec, wr.rev, wr.want)
	res := serve.Wrote{Op: wr.op, Result: serve.Rejected}
	if ok {
		res.Result, res.Rev = serve.Acked, w.st.rev
	}
	if lost {
		res = serve.Wrote{Op: wr.op, Result: serve.InDoubt}
	}
	if rejOK {
		res = serve.Wrote{Op: wr.op, Result: serve.Rejected}
	}
	n.inbox = append(n.inbox, item{evs: []serve.Event{res}, due: due, kind: 'w', sent: wr.sent, claim: !wr.release})
	t.tag("eval")
	if t.lab {
		t.logf("the store evaluates %s on rev %d: committed %v; answer %s due T=%d", recStr(wr.rec), wr.rev, ok, evStr(res, w.clock(i)), due)
	}
}

// --- checks --------------------------------------------------------------------------

// excuse says why node i's Synapse may overlap the other's:
//
//	dead-or-frozen-past-lease  its agent was dead, frozen or suspended past its lease's stop point
//	                           with Synapse up or a start pending (D20: a frozen agent stops nothing),
//	                           until one tick and a stop after it came back
//	store-restored             a restore of the store erased its unreleased record R, which a node that
//	                           never saw it cannot tell (D24): until W after the restore. Its agent, which
//	                           cannot know of the restore before its next read, serves and starts
//	                           Synapse under R's lease, confirmed by a read or claim that began before
//	                           the restore, as it would without one (found by the pair sweep, wall-step
//	                           + store-restore: an excuse that ended when Synapse was down with no start
//	                           pending missed a restart under that lease); the lease ends by L - SB after
//	                           the restore and the stop follows within St, so W, the bound D20 gives the
//	                           holder of a record a claim replaced (danger), covers it
//
// A failed stop extends an excuse by one more try. Excuses are world facts
// that change only at unit boundaries, restarts, engine events and store
// restores, never in an agent's own steps (see the reduction). An excuse
// does not ask the machine: a Synapse that its machine says may run,
// overlapping an excused one, is not reported while the excuse lasts.
func (md *model) excuse(w *world, i int) string {
	n := &w.n[i]
	switch {
	case n.missed && w.T <= n.deadEnd:
		return "dead-or-frozen-past-lease"
	case w.T < n.erasedTo:
		return "store-restored"
	}
	return ""
}

// check looks at the world after a transition. It returns a violation, or
// the excuse an overlap of the two Synapses used.
func (md *model) check(w *world) (string, string) {
	if w.viol != "" {
		return w.viol, ""
	}
	if w.steps > maxSteps {
		return fmt.Sprintf("L3: more than %d transitions at T=%d without time passing (a livelock)", maxSteps, w.T), ""
	}
	var exc string
	if w.running(0) && w.running(1) {
		e0, e1 := md.excuse(w, 0), md.excuse(w, 1)
		if e0 == "" && e1 == "" {
			return fmt.Sprintf("S1: Synapse runs on a and on b at T=%d", w.T), ""
		}
		exc = e0 + e1
		if e0 != "" && e1 != "" {
			exc = e0
		}
	}
	for i := range w.n {
		if w.live(i) && w.T < w.danger[1-i] && w.n[i].m.MayRun(w.clock(i)) {
			return fmt.Sprintf("S2: %s may run at T=%d, but %s's replaced lease may run until T=%d", names[i], w.T, names[1-i], w.danger[1-i]), ""
		}
	}
	// A record the store was restored to is not anyone's release. A release
	// committed since is (the store's value compare keeps a stale one off a
	// record a restore gave its revision again: the K0G1 crash +
	// store-restore trace, TestModelScenarioStaleReleaseAfterARestore).
	if st := &w.st; st.found && st.rec.Released && (!st.restored || st.sinceRestore) {
		h := nodeIndex(st.rec.Node)
		n := &w.n[h]
		if (n.start != nil || len(n.late) > 0) && md.tokenValid(w, h) || n.up {
			return fmt.Sprintf("S3: the store holds %s while %s's Synapse runs or a start of it is in doubt", recStr(st.rec), names[h]), ""
		}
	}
	return "", exc
}

// --- liveness ------------------------------------------------------------------------

// liveBound is the bound of L1: a hold or a start's doubt, then a claim's
// wait, then a lease's worth of slack for the reads, writes and starts.
func (md *model) liveBound() int { return max(md.b.Hold, md.b.D) + md.W() + md.b.L + 4 }

// heal is w with the faults over and a healthy environment: node h holds
// Patroni's lock (unless one does) and Patroni answers truly on both nodes,
// frozen agents and suspended nodes run again, writes in doubt never commit,
// starts whose client is gone are not carried out.
func (md *model) heal(w *world, h int) *world {
	w = w.clone()
	w.faults, w.moves, w.ops = md.cfg.F, md.cfg.K, md.cfg.G
	w.strays = nil
	if w.lock < 0 {
		w.lock = h
	}
	for i := range w.n {
		n := &w.n[i]
		n.pleader, n.demoting = i == w.lock, false
		n.late = nil
		if n.frozenTo > w.T || n.suspTo > w.T {
			n.frozenTo, n.suspTo = min(n.frozenTo, w.T), min(n.suspTo, w.T)
			if n.alive {
				md.revive(w, i)
			}
		}
	}
	return w
}

// prompt carries out one healthy transition, the first enabled in a fixed
// order, each without delay; false when only time can advance.
func (md *model) prompt(w *world) (*world, bool) {
	for i := range w.n {
		n := &w.n[i]
		switch {
		case !n.alive:
			t := md.newX(w, i, false)
			md.restart(t, false)
			return t.w, true
		case w.live(i) && !n.polled:
			t := md.newX(w, i, false)
			pa := serve.No
			if n.pleader && !n.demoting {
				pa = serve.Yes
			}
			md.poll(t, pa, false)
			return t.w, true
		case len(n.reads) > 0:
			t := md.newX(w, i, false)
			md.lin(t, 0, false, w.T)
			return t.w, true
		case n.write != nil && !n.write.evald && (!n.write.slow || w.T >= n.write.sent+md.b.Dw):
			t := md.newX(w, i, false)
			md.eval(t, w.T, false, false)
			return t.w, true
		}
	}
	// The engine and the agents' deliveries are the same transitions as in
	// the search, taken without faults.
	var out []succ
	for i := range w.n {
		if !w.suspended(i) && (w.n[i].start != nil || w.n[i].stop != nil) {
			md.engine(w, i, false, &out)
			for _, s := range out {
				if !slices.Contains(s.w.tags, names[i]+":late-start") {
					return s.w, true
				}
			}
			out = out[:0]
		}
		md.locals(w, i, false, &out)
		if len(out) > 0 {
			return out[0].w, true
		}
	}
	return w, false
}

type liveResult struct {
	units int // units until node h serves; -1 never within the bound
	stuck bool
	why   string
}

// serving: node h's Synapse runs and its agent says it may.
func (md *model) serving(w *world, h int) bool {
	return w.running(h) && w.live(h) && w.n[h].m.MayRun(w.clock(h))
}

// healthy is md without faults or commands: the healthy continuation's model.
func (md *model) healthy() *model {
	return &model{b: md.b, cfg: &config{mk: md.cfg.mk, rawObs: md.cfg.rawObs, masks: md.cfg.masks}}
}

// live runs the healthy continuation of w for node h.
func (md *model) live(w *world, h int, cache *lcache) liveResult {
	bound := md.liveBound()
	w = md.heal(w, h)
	h = w.lock
	md2 := md.healthy()
	var keys []uint64
	seen := map[uint64]bool{}
	remember := func(total int) {
		for j, k := range keys {
			cache.put(k, total-j)
		}
	}
	for u := 0; u <= bound+md.b.H+2; u++ {
		if lost(w, h) {
			// The store lost its record (a restore): only an operator ends
			// that (D24).
			return liveResult{units: -2}
		}
		for {
			if md.serving(w, h) {
				remember(u)
				return liveResult{units: u}
			}
			nw, ok := md2.prompt(w)
			if !ok {
				break
			}
			w = nw
		}
		if md.serving(w, h) {
			remember(u)
			return liveResult{units: u}
		}
		k := md.key(w) ^ uint64(h+1)*0x9e3779b97f4a7c15
		if d, ok := cache.get(k); ok && d >= 0 {
			remember(u + d)
			return liveResult{units: u + d}
		}
		if seen[k] {
			return liveResult{units: -1, stuck: true, why: md.summary(w)}
		}
		seen[k] = true
		keys = append(keys, k)
		if !md2.advanceOK(w) {
			panic("model: the healthy continuation left an obligation: " + md.summary(w))
		}
		// Past the bound it keeps going, to tell a slow recovery from a
		// stuck one.
		md2.advance(w)
	}
	return liveResult{units: -1, why: md.summary(w)}
}

// lost: node h holds the store as lost, which only an operator ends (D24).
func lost(w *world, h int) bool {
	n := &w.n[h]
	if n.alive {
		return n.m.Disk().Lost != ""
	}
	return n.disk.Lost != ""
}

// track advances a scenario's milestones.
func (md *model) track(w *world) {
	ms := md.cfg.milestones
	for _, t := range w.tags {
		if w.prog < len(ms) && t == ms[w.prog] {
			w.prog++
		}
	}
}

// --- traces and reports ------------------------------------------------------------------

// replay is the world at the end of path (root index, then choices), with
// every transition described.
func (rep *report) replay(path []uint16) (*world, string) {
	md := rep.md
	w := rep.cfg.roots[path[0]]
	var b strings.Builder
	fmt.Fprintf(&b, "    T=%d start: %s\n", w.T, md.summary(w))
	for _, c := range path[1:] {
		ss := md.successors(w, true)
		if int(c) >= len(ss) {
			fmt.Fprintf(&b, "    (replay diverged)\n")
			break
		}
		s := ss[c]
		w = s.w
		md.track(w)
		if strings.HasPrefix(s.label, "---") {
			fmt.Fprintf(&b, "    %s  %s\n", s.label, md.summary(w))
			continue
		}
		fmt.Fprintf(&b, "    T=%d %s\n", w.T, s.label)
	}
	fmt.Fprintf(&b, "    end: %s\n", md.summary(w))
	return w, b.String()
}

func (rep *report) String() string {
	var b strings.Builder
	c := rep.cfg
	var fs []string
	for f := fault(0); f < nFaults; f++ {
		if c.faults&(1<<f) != 0 {
			fs = append(fs, faultNames[f])
		}
	}
	state := "complete: every state within the budgets explored"
	switch {
	case !strings.HasPrefix(rep.mode, "exhaustive"):
		state = fmt.Sprintf("sampled: %d walks", rep.walks)
	case rep.stopped != "":
		state = "INCOMPLETE, stopped at " + rep.stopped
	case rep.truncated > 0:
		state = fmt.Sprintf("INCOMPLETE, %d states past the depth cap not explored", rep.truncated)
	}
	fmt.Fprintf(&b, "%s, %s: %d states, depth %d transitions, T up to %d units; %s; %s, heap peak %d MB",
		c.name, rep.mode, rep.states, rep.depth, rep.maxT, state, rep.elapsed.Round(time.Millisecond), rep.heapMax>>20)
	if rep.tableBits > 0 {
		fmt.Fprintf(&b, ", visited table 2^%d slots (%d MB)", rep.tableBits, (8<<rep.tableBits)>>20)
	}
	fmt.Fprintf(&b, "\n  budgets: %d faults of [%s], %d lock moves, %d operator commands; L=%d slack=%d SB=%d St=%d D=%d hold=%d\n",
		c.F, strings.Join(fs, " "), c.K, c.G, c.b.L, c.b.S, c.b.SB, c.b.St, c.b.D, c.b.Hold)
	var ms []string
	for k, on := range c.masks {
		if on {
			ms = append(ms, k)
		}
	}
	if len(ms) > 0 {
		sort.Strings(ms)
		fmt.Fprintf(&b, "  MASKED (reported root causes kept out by the driver): %s\n", strings.Join(ms, ", "))
	}
	var ex []string
	for k, v := range rep.excuses {
		ex = append(ex, fmt.Sprintf("%s %d", k, v))
	}
	sort.Strings(ex)
	if len(ex) == 0 {
		ex = []string{"none"}
	}
	fmt.Fprintf(&b, "  excused overlaps (states): %s\n", strings.Join(ex, ", "))
	if c.liveness {
		fmt.Fprintf(&b, "  liveness: %d end-of-unit checks, %d held as lost (operator needed), slowest recovery %d units (bound %d)\n",
			rep.liveChecks, rep.liveLost, rep.liveMax, rep.md.liveBound())
	}
	if rep.restoreS4 > 0 {
		fmt.Fprintf(&b, "  epochs reused after a store restore (S4, informational): %d states\n", rep.restoreS4)
	}
	if len(c.milestones) > 0 {
		fmt.Fprintf(&b, "  scenario milestones %v reached in %d states\n", c.milestones, rep.covered)
	}
	keys := make([]string, 0, len(rep.viol))
	for k := range rep.viol {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := rep.viol[k]
		fmt.Fprintf(&b, "  VIOLATION %s (%d states; shortest trace %d transitions)\n", v.msg, v.n, len(v.path)-1)
	}
	return b.String()
}

func (rep *report) traces() string {
	var b strings.Builder
	keys := make([]string, 0, len(rep.viol))
	for k := range rep.viol {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := rep.viol[k]
		_, tr := rep.replay(v.path)
		fmt.Fprintf(&b, "  trace to %s\n%s", v.msg, tr)
		if v.tail != "" {
			fmt.Fprintf(&b, "    healthy continuation ends at: %s\n", v.tail)
		}
	}
	return b.String()
}

// --- roots ---------------------------------------------------------------------------

// fresh is a new cluster: no record, Patroni's lock with lock (or none), both
// agents just started with empty state files, Synapse down.
func (md *model) fresh(lock int) *world {
	w := &world{lock: lock}
	w.st.next = 1
	for i := range w.n {
		n := &w.n[i]
		n.boot, n.bootOff, n.pleader = 1, 5000, i == lock
		n.conf, n.deadEnd = -1000, -1000
	}
	for i := range w.n {
		t := md.newX(w, i, false)
		md.restart(t, false)
		w = t.w
	}
	w.tags = nil
	return w
}

// settled runs w healthily, h holding the lock, until h serves, then extra
// units more.
func (md *model) settled(w *world, h int, extra int) *world {
	md2 := md.healthy()
	w = w.clone()
	w.lock = h
	for i := range w.n {
		w.n[i].pleader = i == h
	}
	served := -1
	for u := 0; u < 4*md.W()+md.b.D; u++ {
		for {
			nw, ok := md2.prompt(w)
			if !ok {
				break
			}
			w = nw
		}
		if served < 0 && md.serving(w, h) {
			served = u
		}
		if served >= 0 && u >= served+extra {
			break
		}
		md2.advance(w)
	}
	if !md.serving(w, h) {
		panic("model: the root does not serve: " + md.summary(w))
	}
	w.tags, w.viol = nil, ""
	return w
}

// --- configuration from the environment ------------------------------------------------

func envInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}
