package serve_test

// Scripted scenarios: the shapes of the bugs the earlier reviews found,
// played step by step through the model's own transitions (every invariant
// checked at every step), then every continuation from there explored with
// the scenario's faults. A script picks a transition by its tags (and a part
// of its label); it fails when the world offers none, so a script that no
// longer reaches its shape says so.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

type script struct {
	t    *testing.T
	md   *model // the scenario's faults and budgets
	calm *model // no faults, no moves, no commands
	w    *world
	log  []string
	// expect: the violation the script is to reach ("" none, "*" any).
	expect string
	got    string
}

func newScript(t *testing.T, b bounds, root func(md *model) *world) *script {
	t.Helper()
	cfg := &config{name: t.Name(), b: b, faults: allFaults(), F: 99, K: 99, G: 99, mk: newPlain, noSymmetry: true}
	md := &model{b: b, cfg: cfg}
	s := &script{t: t, md: md, calm: &model{b: b, cfg: &config{mk: newPlain}}}
	s.w = root(md)
	s.w.faults, s.w.moves, s.w.ops = 0, 0, 0
	if s.w.n[0].polled || s.w.n[1].polled {
		// Begin at a unit's start, where every fault can strike.
		s.tick()
	}
	return s
}

func (s *script) note(l string) {
	s.log = append(s.log, fmt.Sprintf("T=%d %s", s.w.T, l))
}

func (s *script) fail(format string, args ...any) {
	s.t.Helper()
	s.t.Fatalf("%s\n  script so far:\n    %s\n  world: %s", fmt.Sprintf(format, args...), strings.Join(s.log, "\n    "), s.md.summary(s.w))
}

// checkNow checks the invariants; a violation fails the script unless it is
// the one expected.
func (s *script) checkNow() {
	s.t.Helper()
	v, _ := s.md.check(s.w)
	if v == "" {
		return
	}
	if s.expect == "*" || s.expect != "" && strings.HasPrefix(v, s.expect) {
		if s.got == "" {
			s.got = v
			s.note("VIOLATION (expected): " + v)
		}
		return
	}
	s.fail("violation: %s", v)
}

// do takes the first transition whose tags include all of tags (a tag
// "label:x" matches a transition whose label contains x, "end:x" one whose
// label ends with x).
func (s *script) do(tags ...string) {
	s.t.Helper()
	ss := s.md.succs(s.w, true, true)
	for _, c := range ss {
		if matches(c, tags) {
			s.w = c.w
			s.note(c.label)
			s.checkNow()
			return
		}
	}
	var avail []string
	for _, c := range ss {
		avail = append(avail, fmt.Sprintf("%v %s", c.w.tags, c.label))
	}
	s.fail("no transition with %v; the world offers:\n    %s", tags, strings.Join(avail, "\n    "))
}

func matches(c succ, tags []string) bool {
	for _, t := range tags {
		if l, ok := strings.CutPrefix(t, "label:"); ok {
			if !strings.Contains(c.label, l) {
				return false
			}
			continue
		}
		if l, ok := strings.CutPrefix(t, "end:"); ok {
			if !strings.HasSuffix(c.label, l) {
				return false
			}
			continue
		}
		if !slices.Contains(c.w.tags, t) {
			return false
		}
	}
	return true
}

// settle takes healthy transitions until only time can advance.
func (s *script) settle() {
	s.t.Helper()
	for k := 0; ; k++ {
		if k > 1000 {
			s.fail("settle does not end")
		}
		nw, ok := s.calm.prompt(s.w)
		if !ok {
			return
		}
		s.w = nw
		if envInt("SYNHA_MODEL_DEBUG", 0) != 0 {
			s.note(fmt.Sprintf("settle: %v %s", nw.tags, s.md.summary(nw)))
		}
		s.checkNow()
	}
}

// tick settles, then lets one unit pass.
func (s *script) tick() {
	s.t.Helper()
	s.settle()
	if !s.calm.advanceOK(s.w) {
		s.fail("time cannot advance")
	}
	s.w = s.w.clone()
	s.calm.advance(s.w)
	s.note(fmt.Sprintf("--- T=%d %s", s.w.T, s.md.summary(s.w)))
	s.checkNow()
}

// next lets one unit pass without settling first: the transitions left in
// this unit are not taken (time may advance past them).
func (s *script) next() {
	s.t.Helper()
	if !s.calm.advanceOK(s.w) {
		s.fail("time cannot advance")
	}
	s.w = s.w.clone()
	s.calm.advance(s.w)
	s.note(fmt.Sprintf("--- T=%d %s", s.w.T, s.md.summary(s.w)))
	s.checkNow()
}

// until takes healthy steps, and lets time pass, until cond holds (checked
// after every step), for at most units units.
func (s *script) until(what string, units int, cond func(w *world) bool) {
	s.t.Helper()
	for u := 0; !cond(s.w); {
		if nw, ok := s.calm.prompt(s.w); ok {
			s.w = nw
			s.checkNow()
			continue
		}
		if u >= units {
			s.fail("%s did not happen within %d units", what, units)
		}
		u++
		s.w = s.w.clone()
		s.calm.advance(s.w)
		s.note(fmt.Sprintf("--- T=%d %s", s.w.T, s.md.summary(s.w)))
		s.checkNow()
	}
}

// explore searches every continuation of the scripted world with faults
// (more of them: extra on top of those the script used), lock moves and
// commands, and fails on any violation.
func (s *script) explore(faults uint32, extra, K, G int, timeout time.Duration) *report {
	s.t.Helper()
	if testing.Short() {
		s.t.Skip("model checker: the search of the script's continuations (the script itself ran)")
	}
	cfg := &config{name: s.t.Name() + " (every continuation)", b: s.md.b, faults: faults, F: s.w.faults + extra,
		K: s.w.moves + K, G: s.w.ops + G, mk: newPlain, liveness: true, tableBits: 24, timeout: timeout, masks: masks()}
	root := s.w.clone()
	root.tags, root.viol = nil, ""
	cfg.roots = []*world{root}
	rep := search(cfg)
	logReport(s.t, rep)
	if len(rep.viol) > 0 {
		s.t.Errorf("violations in the continuations of the script:\n    %s", strings.Join(s.log, "\n    "))
	}
	return rep
}

// serves: node i's Synapse runs and its machine says it may.
func serves(i int) func(w *world) bool {
	return func(w *world) bool { return w.running(i) && w.live(i) && w.n[i].m.MayRun(w.clock(i)) }
}

func bServing(md *model) *world { return md.settled(md.fresh(1), 1, 3) }
func aServing(md *model) *world { return md.settled(md.fresh(0), 0, 3) }

// both runs a scenario at the scaled durations, exploring every
// continuation, and at the real ones (one unit a second), scripted only.
func both(t *testing.T, sc func(t *testing.T, b bounds, explore bool)) {
	t.Run("scaled", func(t *testing.T) { sc(t, scaled, true) })
	t.Run("real durations", func(t *testing.T) { sc(t, realBounds, false) })
}

func longFreeze(b bounds) string { return fmt.Sprintf("label:frozen for %d", b.Freeze[1]) }

// --- the scenarios ----------------------------------------------------------------

// C1 (round two): b leads and its agent is frozen, Synapse running; a takes
// the lock, its claim commits but the answer is lost, Patroni gives a no,
// then yes again, and a claims again. a must not start before W after its
// claim committed over b's unreleased record.
func TestModelScenarioLostClaimAnswerBlipReclaim(t *testing.T) { both(t, scenarioLostClaimAnswer) }

func scenarioLostClaimAnswer(t *testing.T, b bounds, explore bool) {
	s := newScript(t, b, bServing)
	s.do("b:freeze", longFreeze(b))
	s.do("lock:a")
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p", "a:claim-sent")
	s.do("a:write-lost", "a:commit")
	commit := s.w.T
	s.settle()
	s.tick()
	s.do("a:poll", "a:patroni-no")
	s.settle()
	s.tick()
	s.until("a serves", 3*s.md.W(), serves(0))
	if s.w.T < commit+s.md.W() {
		s.fail("a serves at T=%d, before W after its claim committed at T=%d", s.w.T, commit)
	}
	if explore {
		s.explore(menu(fPatNo, fPatUnknown, fReadFail, fWriteLost, fWriteStray, fCrash), 1, 0, 0, 30*time.Second)
	}
}

// C2: a switchover asked on a during its wait, then refused (Resume): the
// wait is not shortened.
func TestModelScenarioSwitchoverDuringTheWait(t *testing.T) { both(t, scenarioSwitchoverDuringTheWait) }

func scenarioSwitchoverDuringTheWait(t *testing.T, b bounds, explore bool) {
	s := newScript(t, b, bServing)
	s.do("lock:a", "b:patroni-hung")
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p", "a:claim-sent")
	s.do("a:eval", "a:commit")
	commit := s.w.T
	s.settle()
	s.tick()
	s.do("a:giveup")
	s.settle()
	s.tick()
	s.do("a:resume")
	s.until("a serves", 3*s.md.W()+s.md.b.Hold, serves(0))
	if s.w.T < commit+s.md.W() {
		s.fail("a serves at T=%d, before W after its claim committed at T=%d", s.w.T, commit)
	}
	if explore {
		s.explore(menu(fPatHung, fReadFail, fCrash, fWriteLost), 1, 0, 0, 30*time.Second)
	}
}

// F2 (round three): a gives up, stops Synapse and sends its release; the
// release's answer is lost before the store evaluated it; a reads again; the
// release commits after that read. Nothing may then serve under the
// released record, and the next claim needs no wait only if the release
// truly holds.
func TestModelScenarioReleaseCommitsAfterTheNextRead(t *testing.T) {
	s := newScript(t, scaled, aServing)
	s.do("a:poll", "a:patroni-no")
	s.until("a sends its release", 2*s.md.W(), func(w *world) bool { return w.n[0].write != nil && w.n[0].write.release })
	s.do("a:write-stray")
	s.tick()
	// The lost answer, then the read it asks for, then the release commits.
	s.do("a:deliver-w")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:stray-commit")
	s.settle()
	s.explore(menu(fPatNo, fWriteStray, fWriteLost, fReadFail, fCrash), 1, 0, 0, 30*time.Second)
}

// F1: a "no" from Patroni (the tick's watcher) that comes in between the
// poll and the start: a's claim is slow to be answered, and the next tick's
// answer is a no. Every order of the no against the claim's answer, the
// start and its result is explored.
func TestModelScenarioNoBeforeTheStart(t *testing.T) {
	s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p", "a:claim-sent")
	s.do("a:slow-write")
	s.tick()
	s.do("a:poll", "a:patroni-no")
	s.explore(menu(fPatNo, fPatUnknown, fWriteLost, fCrash, fPersistFail), 1, 0, 0, 30*time.Second)
}

// A restart of a during its wait, with the persist of the wait's end and
// without it (a crash right before it): the wait is carried, or a new claim
// waits a full W again.
func TestModelScenarioRestartDuringTheWait(t *testing.T) { both(t, scenarioRestartDuringTheWait) }

func scenarioRestartDuringTheWait(t *testing.T, b bounds, explore bool) {
	for _, before := range []bool{true, false} {
		t.Run(fmt.Sprintf("crash before the persist %v", before), func(t *testing.T) {
			s := newScript(t, b, bServing)
			s.do("b:freeze", longFreeze(b))
			s.do("lock:a")
			s.do("a:poll")
			s.do("a:lin")
			s.do("a:deliver-r")
			s.do("a:deliver-p", "a:claim-sent")
			s.do("a:eval", "a:commit")
			commit := s.w.T
			if before {
				s.do("a:deliver-w", "a:crash", "label:CRASH before Persist")
			} else {
				s.do("a:deliver-w", "a:crash", "label:; CRASH; FAULT")
			}
			s.do("a:restart")
			s.until("a serves", 4*s.md.W(), serves(0))
			if s.w.T < commit+s.md.W() {
				s.fail("a serves at T=%d, before W after its claim committed at T=%d", s.w.T, commit)
			}
			if explore {
				s.explore(menu(fCrash, fReadFail, fPersistFail, fOpStart), 1, 0, 0, 30*time.Second)
			}
		})
	}
}

// The store restored to an older record: a serves after a failover from b,
// then the store goes back to b's record. Nobody may serve under the old
// record while a's may still run, and a holds the store as lost.
func TestModelScenarioStoreRestored(t *testing.T) {
	s := newScript(t, scaled, func(md *model) *world { return md.settled(bServing(md), 0, 3) })
	s.do("a:store-restore")
	s.tick()
	s.tick()
	s.explore(menu(fCrash, fReadFail, fPatHung), 1, 1, 0, 30*time.Second)
}

// --- found by the search ------------------------------------------------------------

// A start that returned an error is in doubt for D (the engine may still
// carry it out). Meanwhile Patroni's lock leaves the node, which gives up;
// the lease guard stops Synapse once a unit, and each stop confirms it down.
// The engine carries the start out inside the window, after the window's
// last stop. When the window is over, the machine releases its record on
// that "down", learnt before the start was carried out, while Synapse runs
// (S3; another node may then claim the released record without a wait and
// start, S1). Found by the exhaustive search with one start-slow fault and
// one lock move; reported to the machine's author.
func TestModelScenarioLateStartAfterTheLastStop(t *testing.T) {
	s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p", "a:claim-sent")
	s.do("a:eval", "a:commit")
	s.do("a:deliver-w")
	s.do("a:start-request")
	s.do("a:start-slow")
	errT := s.w.T
	s.do("a:deliver-s")
	s.do("lock:")
	// Up to the window's last unit: every unit the guard stops Synapse.
	for s.w.T < errT+s.md.b.D-1 {
		s.tick()
	}
	s.settle()
	s.do("a:late-start")
	for range 3 {
		s.tick()
	}
	if envInt("SYNHA_MODEL_DEBUG", 0) != 0 {
		t.Logf("%s", strings.Join(s.log, "\n"))
	}
}

// A start of a returns an error and is in doubt for D (30 s in reality);
// Patroni's lock moves to b, which claims over a's record (not released) and
// waits W (22 s); a stops its Synapse. Inside its doubt window the engine
// carries a's failed start out, after the lease guard's last look; b's wait
// ends and b starts before a's guard has stopped that Synapse again: two
// Synapses run (S1), for up to a guard period and a stop. The machine cannot
// stop the engine; W would have to outlast the doubt window (D > SB + S
// here, as in reality). Found by the exhaustive search with one start-slow
// fault and one lock move; reported (design).
func TestModelScenarioLateStartAfterTheWait(t *testing.T) {
	s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p", "a:claim-sent")
	s.do("a:eval", "a:commit")
	s.do("a:deliver-w")
	s.do("a:start-request")
	s.do("a:start-slow")
	s.do("a:deliver-s")
	s.do("lock:b")
	s.do("b:poll")
	s.do("b:lin")
	s.do("b:deliver-r")
	s.do("b:deliver-p", "b:claim-sent")
	s.do("b:eval", "b:commit")
	commit := s.w.T
	for s.w.T < commit+s.md.W()-1 {
		s.tick()
	}
	s.settle()
	s.do("a:late-start")
	s.tick()
	s.do("b:poll")
	s.do("b:lin")
	s.do("b:deliver-r")
	s.do("b:deliver-p")
	s.do("b:deliver-o")
	s.do("b:start-request")
	s.do("b:synapse-up")
	s.settle()
}

// D33's start token after a backward wall step. a's first start returns an
// error (the engine may still carry it out, start-slow); its token is
// deleted; a second start works, under a token valid to the lease's stop at
// that grant. That time passes, a gives up and releases. Then the wall clock
// steps back a lease, and the engine carries the first start out. Found by
// the exhaustive search (start-slow, wall-step, one lock move): the machine
// forgot an expired token without deleting it and the container checked the
// wall clock only, so Synapse came up under a released record (S3). Fixed:
// the token carries a boot-clock deadline that the container checks too,
// and an expired token is deleted. Synapse must stay down.
func TestModelScenarioStaleTokenAfterAWallStep(t *testing.T) {
	s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p", "a:claim-sent")
	s.do("a:eval", "a:commit")
	s.do("a:deliver-w")
	s.do("a:start-request")
	s.do("a:start-slow")
	s.settle()
	s.until("the time of a's second start's token", 12, func(w *world) bool { return w.T >= 5 })
	s.settle()
	// The lock leaves after a's tick: a forgets the token at its next step,
	// as its time has passed, before it learns that it gives up.
	s.do("lock:")
	s.until("a releases", 4, func(w *world) bool { return w.st.found && w.st.rec.Released })
	s.tick()
	s.do("a:poll", "a:wall-step", "label:steps -7")
	s.do("a:late-start")
	if s.w.n[0].up {
		s.fail("a start carried out after a backward wall step brought Synapse up under the old token")
	}
	s.settle()
}

// The pair sweep's trace wall-step + store-restore (split a, wall step
// first, lock move after one fault; serve.go 0963a334), replayed step by
// step. a claims epoch 1 over no record and is granted a start; at T=1 its
// wall clock steps +7, so the lease of its claim (confirmed at T=0) has
// ended on the wall clock and the guard stops Synapse; the read a's poll
// sent after the step shows a's record, which renews the lease from that
// read's start (D20). Then Patroni's lock moves to b and the store is
// restored to "no record": b, which has never known a record, claims epoch 1
// with no wait (rule 3, a new cluster), and at T=2 a, which cannot know of
// the restore, starts Synapse again under its renewed lease. Both run. The
// overlap is the documented limit of a live restore (D24): a's record was
// erased while a's lease on it, confirmed before the restore, still ran. The
// model's excuse first ended when a's Synapse was down with no start pending
// (at T=2's start), so it reported a's restart within that lease as S1.
func TestModelScenarioRestartUnderAnErasedRecord(t *testing.T) {
	for _, restore := range []bool{true, false} {
		t.Run(fmt.Sprintf("restore %v", restore), func(t *testing.T) {
			s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
			s.do("b:poll")
			s.do("b:lin")
			s.do("b:deliver-r")
			s.do("b:deliver-p")
			s.do("b:deliver-o")
			s.do("a:poll")
			s.do("a:lin")
			s.do("a:deliver-r")
			s.do("a:deliver-p", "a:claim-sent")
			s.do("a:deliver-o")
			s.do("a:eval", "a:commit")
			s.do("a:deliver-w")
			s.do("a:start-request")
			s.next()
			s.do("a:poll", "a:wall-step", "label:steps +7")
			s.do("a:lin")
			s.do("label:a: engine: the engine starts the container (op 2)")
			s.do("a:guard")
			s.do("a:deliver-r")
			if a := s.w.n[0]; !a.m.MayRun(s.w.clock(0)) {
				s.fail("the read sent after the wall step did not renew a's lease: %s", a.m.WhyNot(s.w.clock(0)))
			}
			s.do("a:deliver-p")
			s.do("a:deliver-o")
			s.do("a:deliver-s")
			s.do("lock:b")
			s.do("b:poll")
			if restore {
				s.do("a:store-restore")
			}
			s.do("b:lin")
			s.do("b:deliver-r")
			s.do("b:deliver-p", "b:claim-sent")
			s.do("b:deliver-o")
			s.do("b:eval", "b:commit")
			s.do("b:deliver-w")
			if !restore {
				// b's claim over a's unreleased record owes W: b may not run
				// before a's lease has ended, and a's restart is safe.
				if b := s.w.n[1]; b.m.MayRun(s.w.clock(1)) {
					s.fail("b may run right after its claim over a's unreleased record")
				}
				s.next()
				s.do("a:synapse-down")
				s.do("a:deliver-x")
				s.do("a:start-request")
				s.do("a:synapse-up")
				s.until("a's lease ends", 8, func(w *world) bool { return !w.n[0].up })
				return
			}
			s.do("b:start-request")
			s.next()
			s.do("a:synapse-down")
			s.do("a:deliver-x")
			s.do("a:start-request")
			s.do("a:synapse-up")
			s.do("b:synapse-up")
			if v, exc := s.md.check(s.w); v != "" || exc != "store-restored" {
				s.fail("both run at T=%d: violation %q, excuse %q; want the overlap excused as store-restored", s.w.T, v, exc)
			}
			// The excuse ends with a's lease on the erased record: a's
			// Synapse is stopped well before W after the restore.
			s.until("a's Synapse stops", s.md.W(), func(w *world) bool { return !w.n[0].up })
		})
	}
}

// The pair sweep's trace write-stray + store-restore (K1, G0; serve.go
// 8699bd6a), replayed step by step. a claims epoch 1 and is granted a
// start; Patroni's lock moves to b, a's start is cancelled, its token
// deleted, and a releases its record. b reads the release and claims epoch
// 2 over it with no wait. Then the store is restored to a's record before
// the release, and b's claim, not yet evaluated, is left in flight (its
// answer lost). b reads a's record unreleased and claims epoch 3 over it,
// which owes W; that claim commits. The world held a's lease as running
// until W after b's second claim (S2), but a's own release had landed: its
// Synapse was down, no start of it was in doubt, and it never serves under
// that record again. Then, as the store compared revisions only, the claim
// in flight committed on the revision the restore reused, over b's own
// epoch 3, and b could run under it at once; since D34's value compare it
// was decided on a's released record, not on epoch 3, and never lands.
// Whether the store was restored or not, b's Synapse may run with no
// overlap.
func TestModelScenarioClaimOverAnUndoneRelease(t *testing.T) {
	s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p", "a:claim-sent")
	s.do("b:poll")
	s.do("a:eval", "a:commit")
	s.do("a:deliver-w")
	s.do("a:start-request")
	s.do("b:lin")
	s.do("b:deliver-r")
	s.do("b:deliver-p")
	s.do("b:deliver-o")
	s.do("a:deliver-o")
	s.do("lock:b")
	s.next()
	s.do("a:poll")
	s.do("a:lin")
	s.do("a:deliver-r")
	s.do("a:deliver-p")
	s.do("a:deliver-s", "a:token-delete", "end:[DeleteToken(gen 1)]")
	s.do("a:deliver-k")
	s.do("label:Release(")
	s.do("a:eval", "a:commit")
	s.do("a:deliver-w")
	s.do("b:poll")
	s.do("b:lin")
	s.do("b:deliver-r")
	s.do("b:deliver-p", "b:claim-sent")
	s.do("b:deliver-o")
	s.do("a:store-restore")
	if !s.w.st.undone {
		s.fail("the restore undid a's release, and the world does not know it")
	}
	s.do("b:write-stray")
	s.next()
	s.do("b:deliver-w")
	s.do("b:poll")
	s.do("b:lin")
	s.do("b:deliver-r", "b:claim-sent")
	s.do("b:eval", "b:commit")
	if s.w.danger[0] > s.w.T {
		s.fail("b's claim over a's released record left a danger until T=%d", s.w.danger[0])
	}
	if c, ok := s.offers("stray-commit"); ok {
		s.fail("b's claim decided on a's released record lands on epoch 3, at the revision the restore reused: %s", c)
	}
	// a never serves under the record it released: every continuation,
	// with one more fault of any kind, is safe.
	s.explore(allFaults(), 1, 0, 0, 60*time.Second)
}

// offers: a transition the world offers now with the tag, and its label.
func (s *script) offers(tag string) (string, bool) {
	for _, c := range s.md.succs(s.w, true, true) {
		if slices.ContainsFunc(c.w.tags, func(t string) bool { return strings.HasSuffix(t, tag) }) {
			return c.label, true
		}
	}
	return "", false
}

// The pair sweep's trace crash + store-restore (K0, G1, split a; serve.go
// 07455be1c468a20d), replayed step by step. a claims epoch 1; the operator
// gives a up before the claim's answer comes, so the answer brings a's
// release at once (on revision 1), with nothing persisted of revision 1.
// The store is restored to no record (revision 0) while the release is
// still a's write in flight; a crashes, which leaves the release in the
// network, and the hold dies with the process. a's new process finds no
// record on its disk and none in the store, claims epoch 2, which commits on
// revision 1 again, and is allowed to start. A store that compared revisions
// only then committed the old release over epoch 2: the store held a's
// released record while a's Synapse started (S3). The store compares the
// record's value too (D34): the release was decided on epoch 1 and never
// lands, and every continuation is safe.
func TestModelScenarioStaleReleaseAfterARestore(t *testing.T) {
	replay := func(s *script) {
		s.do("a:poll")
		s.do("a:lin")
		s.do("a:deliver-r")
		s.do("a:deliver-p", "a:claim-sent")
		s.do("a:giveup")
		s.do("a:eval", "a:commit")
		s.do("a:deliver-w", "a:release-sent")
		s.do("a:store-restore")
		s.do("a:deliver-o", "a:crash")
		s.do("a:restart")
		s.do("a:poll")
		s.do("a:lin")
		s.do("a:deliver-r")
		s.do("a:deliver-p", "a:claim-sent")
		s.do("a:eval", "a:commit")
		s.do("a:deliver-w")
		s.do("a:start-request")
		if len(s.w.strays) != 1 || !s.w.strays[0].release || s.w.strays[0].rev != s.w.st.rev || s.w.st.rec.Nonce == s.w.strays[0].rec.Nonce {
			s.fail("not the shape of the trace: a's old release in the network, on the revision of a's new record")
		}
	}
	t.Run("the store compares the value", func(t *testing.T) {
		s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
		replay(s)
		if c, ok := s.offers("stray-commit"); ok {
			s.fail("a's release decided on epoch 1 lands on epoch 2: %s", c)
		}
		rep := s.explore(menu(fCrash, fRestore), 0, 0, 0, 60*time.Second)
		if !rep.complete {
			t.Errorf("the continuations' search did not complete: %s", rep.stopped)
		}
	})
	t.Run("the store compares the revision only", func(t *testing.T) {
		s := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
		s.md.cfg.revOnly = true
		replay(s)
		s.expect = "S3"
		s.do("a:stray-commit")
		if !strings.HasPrefix(s.got, "S3") {
			s.fail("the old release landed without S3: %q", s.got)
		}
	})
}

// EtcdNoSpace (degraded run deg5): a switchover gives a's record up and
// stops Synapse, the store refuses the release (etcd's NOSPACE alarm: not
// applied), and the switchover aborts and resumes. a serves again under the
// same record, at the same epoch, once a read begun after the resume shows
// it (rule 4's exception), and every continuation, with one more fault of
// any kind and a lock move, is safe.
func TestModelScenarioResumeAfterARefusedRelease(t *testing.T) {
	s := newScript(t, scaled, aServing)
	epoch := s.w.st.rec.Epoch
	s.do("a:giveup")
	s.until("a's Synapse stops and its release is sent", 3, func(w *world) bool {
		return w.n[0].write != nil && w.n[0].write.release && !w.n[0].write.evald
	})
	s.do("a:write-refused")
	s.do("a:deliver-w")
	s.do("a:resume")
	if a := s.w.n[0]; a.m.MayRun(s.w.clock(0)) {
		s.fail("a may run right at the resume, before a read shows its record")
	}
	s.until("a may run again", 3, func(w *world) bool { return w.n[0].m.MayRun(w.clock(0)) })
	if s.w.st.rec.Epoch != epoch || s.w.st.rec.Node != "a" || s.w.st.rec.Released {
		s.fail("a serves again under %s, not under its record at epoch %d", recStr(s.w.st.rec), epoch)
	}
	if envInt("SYNHA_MODEL_SCRIPT_ONLY", 0) == 0 {
		s.explore(allFaults(), 1, 1, 0, 90*time.Second)
	}
}

// The same switchover, but the release's answer is lost (it may land
// later): the resume does not serve again under the record, and every
// continuation, with a lock move, is safe (the mutation
// release-doubt-as-notsent is this, with the doubt taken as not applied).
func TestModelScenarioResumeWithTheReleaseInDoubt(t *testing.T) {
	s := newScript(t, scaled, aServing)
	s.do("a:giveup")
	s.until("a's Synapse stops and its release is sent", 3, func(w *world) bool {
		return w.n[0].write != nil && w.n[0].write.release && !w.n[0].write.evald
	})
	s.do("a:write-stray")
	s.until("the lost answer is delivered", 3, func(w *world) bool { return w.n[0].write == nil })
	s.do("a:resume")
	if envInt("SYNHA_MODEL_SCRIPT_ONLY", 0) == 0 {
		s.explore(menu(fReadFail, fWriteLost, fWriteStray, fWriteRefused, fPatNo), 1, 1, 0, 90*time.Second)
	}
}

// A suspend of the whole node a, which its monotonic clock does not see,
// while Patroni's lock moves to b (a's Patroni hangs, answering yes); at the
// resume a's wall clock steps back as far, and a's read fails. On the
// monotonic and the wall clock a's lease still runs, while b, after its
// wait, serves: before the lease ended on the boot clock too (which counts
// suspend and is never stepped), a's machine let its Synapse run on, past
// the excuse for a suspended node, and would have granted starts (the
// mutation lease-no-boot is that machine). Every continuation with another
// failed read is explored.
func TestModelScenarioSuspendThenBackwardWallStep(t *testing.T) {
	s := newScript(t, scaled, aServing)
	s.tick()
	s.do("a:suspend", "label:suspended for 9")
	s.do("lock:b", "a:patroni-hung")
	for !s.w.live(0) {
		s.tick()
	}
	s.do("a:poll", "a:wall-step", "label:steps -7")
	s.do("a:read-fail")
	if a := s.w.n[0]; a.m.MayRun(s.w.clock(0)) {
		s.fail("a may run after a suspend past its lease: %s", s.md.summary(s.w))
	}
	s.explore(menu(fReadFail), 1, 0, 0, 30*time.Second)
}
