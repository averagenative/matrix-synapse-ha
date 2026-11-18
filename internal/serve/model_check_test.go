package serve_test

// An explicit-state model checker for the serve machine (design D32): two
// machines driven against the world of model_world_test.go, every
// interleaving, breadth first, with a visited set over a canonical encoding
// of the whole world. The encoding does not change when the whole world is
// shifted in time, so a bounded number of faults gives a finite state space:
// the search covers every trace of any length with at most F faults, K moves
// of Patroni's lock and G operator commands, and ends when no new state is
// left (or at a state or time limit, which it reports).
//
// Reduction: while one agent has deliveries due and nothing else that touches
// it is enabled, only that agent's transitions are explored (an ample set: they
// touch only that agent's state, do not change which Synapse is up or what the
// store holds, and time cannot advance until they are done). The checks below
// are written so that they are not affected by the order of those steps.

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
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
	roots  []*world
	// milestones a scenario must reach (tags of transitions, in order).
	milestones []string
	liveness   bool
	// stop at the first violation (mutation checks).
	first     bool
	maxStates int
	timeout   time.Duration
}

type succ struct {
	w     *world
	label string
}

// --- transitions ---------------------------------------------------------------------

func (md *model) successors(w *world, lab bool) []succ {
	var out []succ
	amp := -1
	for i := range w.n {
		if md.localDue(w, i) && !md.ownGlobal(w, i) {
			amp = i
			break
		}
	}
	if amp >= 0 {
		md.locals(w, amp, lab, &out)
		return out
	}
	for i := range w.n {
		md.locals(w, i, lab, &out)
	}
	md.globals(w, lab, &out)
	if md.advanceOK(w) {
		nw := w.clone()
		md.advance(nw)
		nw.tags = append(nw.tags, "advance")
		out = append(out, succ{nw, fmt.Sprintf("--- T=%d", nw.T)})
	}
	return out
}

func (md *model) newX(w *world, i int, lab bool) *x {
	return &x{md: md, w: w.clone(), lab: lab, node: i, crashAt: -1, failAt: -1}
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
	if md.can(w, fCrash) {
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
	if md.can(w, fPersistFail) {
		for j := 0; j < npers; j++ {
			t := md.newX(w, i, lab)
			t.failAt = j
			f(t)
			md.faulted(t, fPersistFail)
			md.emit(out, t, desc)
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
		if it.due > w.T {
			continue
		}
		md.variants(w, i, lab, out, "delivers", func(t *x) { md.deliver(t, j) })
	}
	if md.guardNeeded(w, i, now) {
		t := md.newX(w, i, lab)
		md.issueStop(t.w, i)
		t.logf("the guard stops Synapse (%s)", n.m.WhyNot(now))
		md.emit(out, t, "guard")
	}
	if md.startNeeded(w, i, now) {
		md.variants(w, i, lab, out, "start", func(t *x) { t.step(serve.StartRequest{}) })
	}
	if md.cancelNeeded(w, i, now) {
		md.variants(w, i, lab, out, "start deadline", func(t *x) {
			n := &t.w.n[i]
			s := n.start
			n.late = append(n.late, elate{deadline: s.issued + md.b.Ds, errT: t.w.T})
			n.start = nil
			t.logf("the start is cancelled at its deadline")
			t.step(serve.StartResult{Op: s.op})
		})
	}
	if w.ops < md.cfg.G {
		t := md.newX(w, i, lab)
		t.w.ops++
		if !n.gaveUp {
			t.w.n[i].gaveUp = true
			t.tag("giveup")
			t.step(serve.GiveUp{Why: "switchover", HoldUntil: now.Mono + time.Duration(md.b.Hold)*unit})
		} else {
			t.w.n[i].gaveUp = false
			t.tag("resume")
			t.step(serve.Resume{})
		}
		md.emit(out, t, "operator")
	}
}

// deliver hands inbox item j to the machine, with the driver's own checks.
func (md *model) deliver(t *x, j int) {
	w, i := t.w, t.node
	n := &w.n[i]
	it := n.inbox[j]
	n.inbox = slices.Delete(n.inbox, j, j+1)
	switch it.kind {
	case 'r':
		n.read = nil
	case 'w':
		n.write = nil
	}
	t.tag("deliver-" + string(it.kind))
	for _, ev := range it.evs {
		if t.dead {
			return
		}
		switch v := ev.(type) {
		case serve.Read:
			// The driver holds the store as lost when a read shows the record
			// gone or older than an epoch this node knows existed (D24).
			if d := n.m.Disk(); v.OK && d.Lost == "" &&
				(v.Found && v.Valid && v.Rec.Epoch < d.Highest || !v.Found && d.Known) {
				t.tag("store-lost")
				t.step(serve.StoreLost{Why: "the record is gone or older than one this node knew"})
			}
		case serve.Synapse:
			n.sawUp = v.Running
		case serve.StartResult:
			n.sawUp = v.Started
		case serve.Stopped:
			n.sawUp = false
		}
		t.step(ev)
	}
	if !t.dead && n.read == nil && n.readWanted {
		n.readWanted = false
		n.read = &rreq{at: w.clock(i), sent: w.T}
	}
}

func (md *model) poll(t *x, pa serve.Answer) {
	w, i := t.w, t.node
	n := &w.n[i]
	n.polled = true
	now := w.clock(i)
	pg := serve.No
	if n.pleader {
		pg = serve.Yes
	}
	n.inbox = append(n.inbox,
		item{evs: []serve.Event{serve.Patroni{Answer: pa, At: now, Why: "not the leader"}, serve.Postgres{Answer: pg, At: now}}, due: w.T, kind: 'p'},
		item{evs: []serve.Event{serve.Synapse{Running: w.running(i), Seq: n.m.StartSeq()}}, due: w.T, kind: 'o'})
	if n.read == nil {
		n.read = &rreq{at: now, sent: w.T}
	} else {
		n.readWanted = true
	}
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
			if n.pleader {
				normal = serve.Yes
			}
			t := md.newX(w, i, lab)
			md.poll(t, normal)
			md.emit(out, t, "poll")
			if md.can(w, fPatUnknown) {
				t := md.newX(w, i, lab)
				md.faulted(t, fPatUnknown)
				md.poll(t, serve.Unknown)
				md.emit(out, t, "poll")
			}
			if n.pleader && md.can(w, fPatNo) {
				t := md.newX(w, i, lab)
				md.faulted(t, fPatNo)
				md.poll(t, serve.No)
				md.emit(out, t, "poll")
			}
			if md.can(w, fCrash) {
				t := md.newX(w, i, lab)
				md.faulted(t, fCrash)
				md.crash(t.w, i)
				md.emit(out, t, "crash")
			}
			if md.can(w, fReboot) {
				t := md.newX(w, i, lab)
				md.faulted(t, fReboot)
				md.crash(t.w, i)
				nn := &t.w.n[i]
				nn.up, nn.upBy, nn.start, nn.late, nn.stop = false, 0, nil, nil, nil
				nn.boot, nn.bootOff, nn.pleader = nn.boot+1, 10-w.T, false
				md.emit(out, t, "reboot")
			}
			if md.can(w, fFreeze) {
				for _, d := range b.Freeze {
					t := md.newX(w, i, lab)
					md.faulted(t, fFreeze)
					t.w.n[i].frozenTo = w.T + d
					t.logf("the agent is frozen for %d", d)
					md.emit(out, t, "freeze")
				}
			}
			if md.can(w, fSuspend) {
				for _, d := range b.Suspend {
					t := md.newX(w, i, lab)
					md.faulted(t, fSuspend)
					t.w.n[i].suspTo = w.T + d
					t.logf("the node is suspended for %d", d)
					md.emit(out, t, "suspend")
				}
			}
			if md.can(w, fWallStep) {
				for _, d := range b.WallStep {
					t := md.newX(w, i, lab)
					md.faulted(t, fWallStep)
					t.w.n[i].wallOff += d
					t.logf("the wall clock steps %+d", d)
					md.poll(t, normal)
					md.emit(out, t, "poll")
				}
			}
		}
		// The store linearizes node i's read.
		if r := n.read; r != nil && !r.done && w.T >= r.sent {
			dues := []int{w.T}
			if r.sent+b.Dr > w.T {
				dues = append(dues, r.sent+b.Dr)
			}
			for _, due := range dues {
				t := md.newX(w, i, lab)
				md.lin(t, false, due)
				md.emit(out, t, "store")
			}
			if md.can(w, fReadFail) {
				t := md.newX(w, i, lab)
				md.faulted(t, fReadFail)
				md.lin(t, true, max(w.T, r.sent+b.Dr))
				md.emit(out, t, "store")
			}
		}
		// The store evaluates node i's write.
		if wr := n.write; wr != nil && !wr.evald && w.T >= wr.sent {
			late := max(w.T, wr.sent+b.Dw)
			dues := []int{w.T}
			if late > w.T {
				dues = append(dues, late)
			}
			for _, due := range dues {
				t := md.newX(w, i, lab)
				md.eval(t, due, false, false)
				md.emit(out, t, "store")
			}
			if md.can(w, fWriteLost) {
				t := md.newX(w, i, lab)
				md.faulted(t, fWriteLost)
				md.eval(t, late, true, false)
				md.emit(out, t, "store")
			}
			if md.can(w, fWriteStray) {
				t := md.newX(w, i, lab)
				md.faulted(t, fWriteStray)
				nn := &t.w.n[i]
				x := nn.write
				x.evald = true
				t.w.strays = append(t.w.strays, stray{node: i, release: x.release, rec: x.rec, rev: x.rev, sent: x.sent})
				nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.Wrote{Op: x.op, Result: serve.InDoubt}}, due: late, kind: 'w'})
				t.logf("the store has not evaluated %s yet; its answer is lost", recStr(x.rec))
				md.emit(out, t, "store")
			}
			if md.can(w, fWriteRejOK) {
				probe := w.clone()
				if md.commit(probe, i, wr.release, wr.rec, wr.rev) {
					t := md.newX(w, i, lab)
					md.faulted(t, fWriteRejOK)
					md.eval(t, w.T, false, true)
					md.emit(out, t, "store")
				}
			}
		}
		// The engine.
		if !w.suspended(i) {
			if s := n.start; s != nil && w.T >= s.issued {
				t := md.newX(w, i, lab)
				nn := &t.w.n[i]
				if !nn.up {
					nn.up, nn.upBy = true, 'g'
				}
				nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op, Started: true}}, due: w.T, kind: 's'})
				nn.start = nil
				t.tag("synapse-up")
				t.logf("the engine starts Synapse (op %d)", s.op)
				md.emit(out, t, "engine")
				if md.can(w, fStartFail) {
					t := md.newX(w, i, lab)
					md.faulted(t, fStartFail)
					nn := &t.w.n[i]
					nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op}}, due: w.T, kind: 's'})
					nn.start = nil
					md.emit(out, t, "engine")
				}
				if md.can(w, fStartSlow) {
					t := md.newX(w, i, lab)
					md.faulted(t, fStartSlow)
					nn := &t.w.n[i]
					nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op}}, due: w.T, kind: 's'})
					nn.late = append(nn.late, elate{deadline: w.T + b.D, errT: w.T, slow: true})
					nn.start = nil
					t.logf("the start returns an error; the engine may still carry it out until T=%d", w.T+b.D)
					md.emit(out, t, "engine")
				}
			}
			for j, l := range n.late {
				t := md.newX(w, i, lab)
				nn := &t.w.n[i]
				if !nn.up {
					nn.up, nn.upBy = true, 'g'
				}
				nn.late = slices.Delete(nn.late, j, j+1)
				t.tag("synapse-up")
				t.logf("the engine carries out a start whose client is gone")
				md.emit(out, t, "engine")
				if !l.slow && md.can(w, fStartSlow) {
					t := md.newX(w, i, lab)
					md.faulted(t, fStartSlow)
					t.w.n[i].late[j] = elate{deadline: l.errT + b.D, errT: l.errT, slow: true}
					t.logf("the engine may carry out that start until T=%d", l.errT+b.D)
					md.emit(out, t, "engine")
				}
			}
			if s := n.stop; s != nil && w.T >= s.issued {
				t := md.newX(w, i, lab)
				nn := &t.w.n[i]
				nn.up, nn.upBy = false, 0
				if s.proc == nn.proc && nn.alive {
					nn.inbox = append(nn.inbox, item{evs: []serve.Event{serve.Stopped{Seq: s.seq}}, due: w.T, kind: 'x'})
				}
				nn.stop = nil
				t.tag("synapse-down")
				t.logf("the engine stops Synapse")
				md.emit(out, t, "engine")
				if md.can(w, fStopFail) {
					t := md.newX(w, i, lab)
					md.faulted(t, fStopFail)
					t.w.n[i].stop = nil
					md.emit(out, t, "engine")
				}
			}
		}
		if !w.running(i) && !w.suspended(i) && md.can(w, fOpStart) {
			t := md.newX(w, i, lab)
			md.faulted(t, fOpStart)
			nn := &t.w.n[i]
			nn.up, nn.upBy, nn.opStartT = true, 'o', w.T
			t.logf("an operator starts Synapse")
			md.emit(out, t, "operator")
		}
		if !n.alive {
			t := md.newX(w, i, lab)
			t.tag("restart")
			md.restart(t)
			md.emit(out, t, "restart")
		}
	}
	for j, s := range w.strays {
		if w.T < s.sent {
			continue
		}
		t := md.newX(w, s.node, lab)
		t.w.strays = slices.Delete(t.w.strays, j, j+1)
		if md.commit(t.w, s.node, s.release, s.rec, s.rev) {
			t.tag("stray-commit")
			t.logf("its earlier write %s on rev %d commits now", recStr(s.rec), s.rev)
		} else {
			t.logf("its earlier write %s on rev %d is evaluated now and fails", recStr(s.rec), s.rev)
		}
		md.emit(out, t, "store")
	}
	if w.moves < md.cfg.K {
		var targets []int
		if w.lock >= 0 {
			targets = []int{-1, 1 - w.lock}
		} else {
			targets = []int{0, 1}
		}
		for _, to := range targets {
			for _, hung := range []bool{false, true} {
				if hung && (w.lock < 0 || !w.n[w.lock].pleader || !md.can(w, fPatHung)) {
					continue
				}
				nw := w.clone()
				t := &x{md: md, w: nw, lab: lab, node: max(w.lock, 0), crashAt: -1, failAt: -1}
				nw.moves++
				if w.lock >= 0 {
					nw.n[w.lock].pleader = hung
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
			st.lostHolder = nodeIndex(st.rec.Node)
		}
		st.found, st.rec, st.rev, st.next = st.prevFound, st.prevRec, st.prevRev, st.prevRev+1
		if !st.found {
			st.rev = 0
		}
		st.hasPrev, st.restored = false, true
		t.logf("env: the store is restored to its previous record")
		md.emit(out, t, "store")
	}
}

func (md *model) lin(t *x, fail bool, due int) {
	w, i := t.w, t.node
	n := &w.n[i]
	r := n.read
	r.done = true
	ev := serve.Read{At: r.at, OK: !fail}
	if !fail && w.st.found {
		ev.Found, ev.Valid, ev.Rec, ev.Rev = true, true, w.st.rec, w.st.rev
	}
	if !fail {
		ev.Lock = lockName(w.lock)
	}
	n.inbox = append(n.inbox, item{evs: []serve.Event{ev}, due: due, kind: 'r'})
	t.logf("the store answers its read (due T=%d): %s", due, evStr(ev, w.clock(i)))
}

func (md *model) eval(t *x, due int, lost, rejOK bool) {
	w, i := t.w, t.node
	n := &w.n[i]
	wr := n.write
	wr.evald = true
	ok := md.commit(w, i, wr.release, wr.rec, wr.rev)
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
	n.inbox = append(n.inbox, item{evs: []serve.Event{res}, due: due, kind: 'w'})
	t.logf("the store evaluates %s on rev %d: committed %v; answer %s due T=%d", recStr(wr.rec), wr.rev, ok, evStr(res, w.clock(i)), due)
}

// --- checks --------------------------------------------------------------------------

// check looks at the world after a transition. It returns a violation, or
// the excuse an overlap of the two Synapses used: 'd' a dead, frozen or
// just-revived agent's Synapse, 'o' one an operator started; 'r' a released
// record over an operator's Synapse.
func (md *model) check(w *world) (string, byte) {
	if w.viol != "" {
		return w.viol, 0
	}
	var exc byte
	if w.running(0) && w.running(1) {
		var ex [2]byte
		for i := range w.n {
			n := &w.n[i]
			switch {
			case !w.live(i) || w.T <= n.liveSince+md.b.St+1:
				ex[i] = 'd'
			case n.upBy == 'o' && w.T <= n.opStartT+md.b.St+2:
				ex[i] = 'o'
			}
		}
		if ex[0] == 0 && ex[1] == 0 {
			return fmt.Sprintf("S1: Synapse runs on a and on b at T=%d", w.T), 0
		}
		exc = max(ex[0], ex[1])
	}
	for i := range w.n {
		if w.live(i) && w.T < w.danger[1-i] && w.n[i].m.MayRun(w.clock(i)) {
			return fmt.Sprintf("S2: %s may run at T=%d, but %s's replaced lease may run until T=%d", names[i], w.T, names[1-i], w.danger[1-i]), 0
		}
	}
	if st := &w.st; st.found && st.rec.Released {
		h := nodeIndex(st.rec.Node)
		n := &w.n[h]
		if n.start != nil || len(n.late) > 0 || n.up && n.upBy == 'g' {
			return fmt.Sprintf("S3: the store holds %s while %s's Synapse runs or a start of it is in doubt", recStr(st.rec), names[h]), 0
		}
		if n.up {
			exc = 'r'
		}
	}
	return "", exc
}

// --- liveness ------------------------------------------------------------------------

// heal is w with the faults over and a healthy environment: node h holds
// Patroni's lock and Patroni answers truly on both nodes, frozen agents and
// suspended nodes run again, writes in doubt never commit.
func (md *model) heal(w *world, h int) *world {
	w = w.clone()
	w.faults, w.moves, w.ops = md.cfg.F, md.cfg.K, md.cfg.G
	w.strays = nil
	if w.lock < 0 {
		w.lock = h
	}
	for i := range w.n {
		n := &w.n[i]
		n.pleader = i == w.lock
		if n.frozenTo > w.T || n.suspTo > w.T {
			n.frozenTo, n.suspTo = min(n.frozenTo, w.T), min(n.suspTo, w.T)
			n.liveSince = w.T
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
			md.restart(t)
			return t.w, true
		case w.live(i) && !n.polled:
			t := md.newX(w, i, false)
			pa := serve.No
			if n.pleader {
				pa = serve.Yes
			}
			md.poll(t, pa)
			return t.w, true
		case n.read != nil && !n.read.done:
			t := md.newX(w, i, false)
			md.lin(t, false, w.T)
			return t.w, true
		case n.write != nil && !n.write.evald:
			t := md.newX(w, i, false)
			md.eval(t, w.T, false, false)
			return t.w, true
		}
	}
	// The engine and the agents' deliveries are the same transitions as in
	// the search, taken without faults.
	var out []succ
	for i := range w.n {
		if !w.suspended(i) && (w.n[i].start != nil || len(w.n[i].late) > 0 || w.n[i].stop != nil) {
			md.globalsEngine(w, i, &out)
			if len(out) > 0 {
				return out[0].w, true
			}
		}
		md.locals(w, i, false, &out)
		if len(out) > 0 {
			return out[0].w, true
		}
	}
	return w, false
}

// globalsEngine is the plain engine transitions of node i (no faults).
func (md *model) globalsEngine(w *world, i int, out *[]succ) {
	saved := *md.cfg
	md2 := &model{b: md.b, cfg: &saved}
	md2.cfg.faults = 0
	var all []succ
	md2.globals(w, false, &all)
	for _, s := range all {
		if slices.Contains(s.w.tags, names[i]+":synapse-up") || slices.Contains(s.w.tags, names[i]+":synapse-down") {
			*out = append(*out, s)
			return
		}
	}
}

type liveResult struct {
	units int // units until node h serves; -1 never within the bound
	stuck bool
	why   string
}

type liveMemo struct {
	mu sync.Mutex
	m  map[uint64]int
}

// serving: node h's Synapse runs and its agent says it may.
func (md *model) serving(w *world, h int) bool {
	return w.running(h) && w.live(h) && w.n[h].m.MayRun(w.clock(h))
}

// live runs the healthy continuation of w for node h.
func (md *model) live(w *world, h int, memo *liveMemo) liveResult {
	bound := 2*md.W() + 6
	w = md.heal(w, h)
	h = w.lock
	md2 := &model{b: md.b, cfg: &config{F: md.cfg.F, K: md.cfg.K, G: md.cfg.G, mk: md.cfg.mk}}
	var keys []uint64
	seen := map[uint64]bool{}
	for u := 0; u <= bound+md.b.H+2; u++ {
		for {
			nw, ok := md2.prompt(w)
			if !ok {
				break
			}
			w = nw
			if md.serving(w, h) {
				md.remember(memo, keys, u)
				return liveResult{units: u}
			}
		}
		if md.serving(w, h) {
			md.remember(memo, keys, u)
			return liveResult{units: u}
		}
		k := md.key(w) ^ uint64(h+1)*0x9e3779b97f4a7c15
		memo.mu.Lock()
		d, ok := memo.m[k]
		memo.mu.Unlock()
		if ok && d >= 0 {
			md.remember(memo, keys, u+d)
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

func (md *model) remember(memo *liveMemo, keys []uint64, total int) {
	memo.mu.Lock()
	for j, k := range keys {
		memo.m[k] = total - j
	}
	memo.mu.Unlock()
}

// --- the search ----------------------------------------------------------------------

type violation struct {
	id   int32
	msg  string
	n    int
	tail string // for liveness: the healthy continuation's end
}

type report struct {
	cfg        *config
	states     int
	depth      int
	maxT       int
	complete   bool
	stopped    string
	elapsed    time.Duration
	viol       map[string]*violation
	excuses    map[byte]int
	covered    int
	liveChecks int
	liveLost   int
	liveMax    int
	restoreS4  int
	parent     []int32
	choice     []uint16
	md         *model
}

type entry struct {
	id int32
	w  *world
}

type result struct {
	key  uint64
	w    *world
	viol string
	exc  byte
	adv  bool
}

func search(cfg *config) *report {
	md := &model{b: cfg.b, cfg: cfg}
	rep := &report{cfg: cfg, md: md, viol: map[string]*violation{}, excuses: map[byte]int{}}
	start := time.Now()
	visited := make(map[uint64]int32, 1<<16)
	var frontier []entry
	for _, r := range cfg.roots {
		k := md.key(r)
		if _, ok := visited[k]; ok {
			continue
		}
		id := int32(len(rep.parent))
		visited[k] = id
		rep.parent = append(rep.parent, -1)
		rep.choice = append(rep.choice, 0)
		frontier = append(frontier, entry{id, r})
	}
	memo := &liveMemo{m: map[uint64]int{}}
	workers := runtime.GOMAXPROCS(0)
	for depth := 0; len(frontier) > 0; depth++ {
		rep.depth = depth
		res := make([][]result, len(frontier))
		var wg sync.WaitGroup
		chunk := (len(frontier) + workers - 1) / workers
		for lo := 0; lo < len(frontier); lo += chunk {
			hi := min(lo+chunk, len(frontier))
			wg.Add(1)
			go func(lo, hi int) {
				defer wg.Done()
				for k := lo; k < hi; k++ {
					for _, s := range md.successors(frontier[k].w, false) {
						md.track(s.w)
						v, e := md.check(s.w)
						res[k] = append(res[k], result{key: md.key(s.w), w: s.w, viol: v, exc: e,
							adv: slices.Contains(s.w.tags, "advance")})
					}
				}
			}(lo, hi)
		}
		wg.Wait()
		var next, ends []entry
		for k, rs := range res {
			for c, r := range rs {
				if _, ok := visited[r.key]; ok {
					continue
				}
				id := int32(len(rep.parent))
				visited[r.key] = id
				rep.parent = append(rep.parent, frontier[k].id)
				rep.choice = append(rep.choice, uint16(c))
				rep.maxT = max(rep.maxT, r.w.T)
				if r.exc != 0 {
					rep.excuses[r.exc]++
				}
				if slices.Contains(r.w.tags, "S4-after-restore") {
					rep.restoreS4++
				}
				if len(cfg.milestones) > 0 && r.w.prog == len(cfg.milestones) {
					rep.covered++
				}
				if r.viol != "" {
					p := r.viol[:strings.IndexByte(r.viol, ':')]
					if v := rep.viol[p]; v == nil {
						rep.viol[p] = &violation{id: id, msg: r.viol, n: 1}
					} else {
						v.n++
					}
					if cfg.first {
						rep.states = len(rep.parent)
						rep.elapsed = time.Since(start)
						rep.stopped = "first violation"
						return rep
					}
					continue
				}
				e := entry{id, r.w}
				next = append(next, e)
				if r.adv && cfg.liveness {
					ends = append(ends, e)
				}
			}
		}
		if cfg.liveness && len(ends) > 0 {
			rep.liveness(md, ends, memo, workers)
		}
		frontier = next
		if cfg.maxStates > 0 && len(rep.parent) >= cfg.maxStates {
			rep.stopped = fmt.Sprintf("state limit %d", cfg.maxStates)
			break
		}
		if cfg.timeout > 0 && time.Since(start) > cfg.timeout {
			rep.stopped = fmt.Sprintf("time limit %s", cfg.timeout)
			break
		}
	}
	rep.complete = rep.stopped == ""
	rep.states = len(rep.parent)
	rep.elapsed = time.Since(start)
	return rep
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

func (rep *report) liveness(md *model, ends []entry, memo *liveMemo, workers int) {
	type lr struct {
		id  int32
		r   liveResult
		h   int
		ok  bool
		why string
	}
	out := make([][]lr, len(ends))
	var wg sync.WaitGroup
	chunk := (len(ends) + workers - 1) / workers
	for lo := 0; lo < len(ends); lo += chunk {
		hi := min(lo+chunk, len(ends))
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for k := lo; k < hi; k++ {
				w := ends[k].w
				hs := []int{w.lock}
				if w.lock < 0 {
					hs = []int{0, 1}
				}
				for _, h := range hs {
					if lost(w, h) {
						out[k] = append(out[k], lr{id: ends[k].id, h: h, ok: true, r: liveResult{units: -2}})
						continue
					}
					r := md.live(w, h, memo)
					out[k] = append(out[k], lr{id: ends[k].id, r: r, h: h, ok: r.units >= 0 && r.units <= 2*md.W()+6})
				}
			}
		}(lo, hi)
	}
	wg.Wait()
	for _, rs := range out {
		for _, r := range rs {
			rep.liveChecks++
			if r.r.units == -2 {
				rep.liveLost++
				continue
			}
			rep.liveMax = max(rep.liveMax, r.r.units)
			if r.ok {
				continue
			}
			p, msg := "L1", fmt.Sprintf("L1: with faults over and %s holding the lock, %s does not serve within %d units", names[r.h], names[r.h], 2*md.W()+6)
			if r.r.stuck {
				p, msg = "L2", fmt.Sprintf("L2: with faults over and %s holding the lock, the world reaches a fixed point where %s never serves", names[r.h], names[r.h])
			} else if r.r.units > 0 {
				msg += fmt.Sprintf(" (it does after %d)", r.r.units)
			}
			if v := rep.viol[p]; v == nil {
				rep.viol[p] = &violation{id: r.id, msg: msg, n: 1, tail: r.r.why}
			} else {
				v.n++
			}
		}
	}
}

// lost: node h holds the store as lost, which only an operator ends (D24).
func lost(w *world, h int) bool {
	n := &w.n[h]
	if n.alive {
		return n.m.Disk().Lost != ""
	}
	return n.disk.Lost != ""
}

// trace replays the path to state id, with every transition described.
func (rep *report) trace(id int32) string {
	var path []int32
	for p := id; p >= 0; p = rep.parent[p] {
		path = append(path, p)
	}
	slices.Reverse(path)
	md := rep.md
	// The root is the root whose id is path[0].
	w := rep.cfg.roots[0]
	for j, r := range rep.cfg.roots {
		if int32(j) == path[0] {
			w = r
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "    T=%d start: %s\n", w.T, md.summary(w))
	for _, p := range path[1:] {
		ss := md.successors(w, true)
		c := int(rep.choice[p])
		if c >= len(ss) {
			fmt.Fprintf(&b, "    (replay diverged)\n")
			break
		}
		s := ss[c]
		w = s.w
		if strings.HasPrefix(s.label, "---") {
			fmt.Fprintf(&b, "    %s  %s\n", s.label, md.summary(w))
			continue
		}
		fmt.Fprintf(&b, "    T=%d %s\n", w.T, s.label)
	}
	fmt.Fprintf(&b, "    end: %s\n", md.summary(w))
	return b.String()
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
	state := "complete (no new state left)"
	if !rep.complete {
		state = "stopped at " + rep.stopped
	}
	fmt.Fprintf(&b, "%s: %d states, depth %d transitions, T up to %d units, %s, %s\n", c.name, rep.states, rep.depth, rep.maxT, state, rep.elapsed.Round(time.Millisecond))
	fmt.Fprintf(&b, "  budgets: %d faults of [%s], %d lock moves, %d operator commands; L=%d slack=%d SB=%d D=%d\n",
		c.F, strings.Join(fs, " "), c.K, c.G, c.b.L, c.b.S, c.b.SB, c.b.D)
	fmt.Fprintf(&b, "  excused overlaps (states): dead/frozen/just-revived agent %d, operator start %d; released over an operator's Synapse %d\n",
		rep.excuses['d'], rep.excuses['o'], rep.excuses['r'])
	if c.liveness {
		fmt.Fprintf(&b, "  liveness: %d end-of-unit states checked, %d held as lost (operator needed), slowest recovery %d units (bound %d)\n",
			rep.liveChecks, rep.liveLost, rep.liveMax, 2*rep.md.W()+6)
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
		fmt.Fprintf(&b, "  VIOLATION %s (%d states)\n", v.msg, v.n)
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
		fmt.Fprintf(&b, "  trace to %s\n%s", v.msg, rep.trace(v.id))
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
	w.st.next, w.st.lostHolder = 1, -1
	for i := range w.n {
		n := &w.n[i]
		n.boot, n.bootOff, n.pleader = 1, 5000, i == lock
		n.opStartT = -1000
	}
	for i := range w.n {
		t := md.newX(w, i, false)
		md.restart(t)
		w = t.w
		w.n[i].liveSince = -1000
	}
	w.tags = nil
	return w
}

// settled runs w healthily, h holding the lock, until h serves, then extra
// units more.
func (md *model) settled(w *world, h int, extra int) *world {
	md2 := &model{b: md.b, cfg: &config{mk: md.cfg.mk}}
	w = w.clone()
	w.lock = h
	for i := range w.n {
		w.n[i].pleader = i == h
	}
	served := -1
	for u := 0; u < 4*md.W(); u++ {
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
