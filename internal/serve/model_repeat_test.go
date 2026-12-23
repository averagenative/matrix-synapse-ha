package serve_test

// The repetition rule: level 9 (the operator time split) for the first
// fault's last rest.
//
// Level 9 splits a job by the unit its first operator command is given in:
// windows before the job's first-fault unit N, then by unit from N on, and a
// rest split again until opUnitsMax units past N. For R, the last first-fault
// rest of level 8 (a job .../first-at=L+ with L = timeUnitsLate: the first
// fault strikes at L or later, or never), that split does not end at 2^28:
// R's commands from L on go on as long as the fault-free run does. Under the
// rule (repetition), level 9 gives R only the command windows before L
// (opBefore: timeUnits units each from unit 0), and coverage counts R covered
// only if those jobs and the jobs first-at=L-P, ..., first-at=L-1 beside it
// (repSiblings) are covered, recursively. This is the proof that nothing is
// lost, with the premises it needs; each premise is checked, not assumed.
//
// Definitions. The events of a path are its transitions that raise the
// fault count, the command count or the lock-move count; the others are
// quiet. Q(T) is the set of worlds the paths without events reach in unit T
// (every interleaving within the unit, no reduction), as their full
// encodings, own and mirror, under the job's model without windows. D is
// the set of R's paths that R's new children leave out: those whose first
// command comes in a unit C >= L. R's first fault comes at L or later too,
// so a path in D has no event before unit M = min(C, F) >= L (F: its first
// fault's unit, infinite if none).
//
// P1 (the quiet world repeats): Q(T+P) = Q(T) for every T >= N, with N+P <= L
// and P <= timeUnits. quietCheck computes Q unit by unit to 2L+timeUnits for
// the exact config of the job (bounds and horizon, root, faults, caps, node
// caps, order, masks; windows aside) and finds the smallest such P and its
// N. TestModelSweep runs it for every config a job of the pass can have
// (repetitionPrecheck) before the rule is used, and fails the pass if it
// does not hold, unless an earlier check of the same pass by the same test
// binary passed (cachedPrecheck); repetition requires it for the job, and
// computes it for the job's config either way. Beyond 2L+timeUnits by
// induction: Q(T+1) is what the quiet transitions make of Q(T), and those
// depend on the encoding alone (P2, P3).
//
// P2 (time enters the encoding only through the windows): every time a
// world holds is written against now (model_horizon_test.go). T itself is
// not written, only the windows' counters (lo-T, hi-T), and Q is computed
// without windows. The node clocks are written against the node's own mono,
// wall and boot clocks (monoT, wallT, bootT; the machine's and the state
// file's times, the token's), the inboxes, reads, writes, starts, stops,
// strays, danger and the excuses' ends against T. The one absolute value is
// another boot's uptime (bootT writes it as it is, enc.abs counts it), which
// only a reboot makes; and a wall step makes the wall horizon's merges
// depend on the search order (TestModelSearchOrder, 2026-12-15). So the rule
// requires a pair with neither kind (absTimeKinds: a checked condition in
// repetition), and TestRepetitionAbsoluteTime checks, for every other kind,
// that searches with it write no absolute uptime and step no wall, and that
// a reboot does write one and a wall step does step (the checks see them).
// quietCheck also checks the consequence for the job's config: the worlds
// one event of the job's makes of Q(N) and of Q(N+P), and those after it to
// the end of the unit (repeatFuture), have the same encodings; with a
// reboot they do not (TestRepetitionQuiet).
//
// P3 (every event is counted, and only events are gated): quietCheck checks
// at every quiet world it reaches that the config without windows and with
// F = G = K = 0, the config with the job's budgets and no windows, and the
// config with every window closed have the same quiet successors, and that
// every other successor raises exactly one count by one. Lock moves are
// events no level splits by time: the rule requires K = 0. (In K1G0 level 9
// does not apply at all, for want of commands: its first-at=128+ jobs stay
// leaves, and the rule never applies there.)
//
// P4 (the covering jobs exist and are searched): the jobs first-at=u, u in
// [L-P, L-1], are R's siblings, of its parent's level-8 split (the first
// fault's units from L-timeUnits to L-1, and R); repSiblings builds them as
// refine does (TestRepetitionRule compares). coverage counts R covered
// only if its own children (the command windows before L) and those
// siblings are, recursively, and names the siblings in R's line; a job open
// anywhere below keeps R open.
//
// Claim: for every path π in D and every world x on π from its first event
// on, a covering job reaches a world with x's encoding (windows aside), so
// a violation on π (S1-S4, L1-L3 are functions of the encoding) is found by
// a covering job. Proof: let d be the multiple of P with M' = M - d in
// [L-P, L-1]; M' >= N (P1). π's quiet prefix reaches, in unit M, the world y
// its first event is taken from; y's encoding is in Q(M) = Q(M') (P1), so a
// quiet path reaches, in unit M', a world y' with y's encoding, in every
// job (no window gates a quiet transition: P3). From y' take π's
// transitions after y, each d units earlier: each is enabled and gives a
// world with its counterpart's encoding (P2), as far as the windows allow,
// which they do:
//   (i) the first event is a fault (F = M, C >= F): the fault comes at M',
//       the command at C-d >= M'. The sibling first-at=M' allows both: its
//       first-fault window is M', it has no command window, and its
//       second-fault window is R's, which repetition requires to be a rest
//       from a unit <= L-P or to close before L (the second fault comes at
//       M' or later, or, in D, never).
//  (ii) the first event is the command (C = M < F): the command comes at M',
//       a first fault at F-d > M' or never. If F-d >= L, or no fault, R's own
//       child whose window holds M' allows it (R's first-fault rest). If
//       F-d < L, the sibling first-at=F-d (F-d in [M'+1, L-1]) does: its
//       command comes before its first fault.
// With two commands (K0G2) the rule is the same for the first command: the
// second comes after it and moves with it. ∎
//
// The tests: TestRepetitionRule (where the rule applies, R's children, its
// siblings against refine, its coverage, each condition that turns it off),
// TestRepetitionSplitsBefore (R's jobs partition the commands before L),
// TestRepetitionQuiet (P1 on the leaf; planted drifts break it; a reboot
// breaks P2's check), TestRepetitionAbsoluteTime (P2 for every kind),
// TestRepetitionPrecheck, and, opt in, TestRepetitionCrossCheck: the rule on
// small searches with L moved down, state by state, with planted mutants
// seen only with the first fault at an even or an odd unit.

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash/maphash"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// repeatBoundary: the first unit of the rest the rule is for, level 8's last
// first-fault rest (first-at=128+).
const repeatBoundary = timeUnitsLate

// repeatFuture: how many units past Q(N) and Q(N+P) quietCheck follows them,
// one event included, to compare their futures (P2); repeatFutureMax bounds
// the worlds it follows (more: the premise is not checked, the rule does not
// apply).
const (
	repeatFuture    = 0
	repeatFutureMax = 4_000_000
)

// absTimeKinds: the fault kinds the rule never applies with (P2): a reboot
// makes a boot whose uptime the encoding writes as it is; a wall step makes
// the wall horizon's merges depend on the search order.
var absTimeKinds = menu(fReboot, fWallStep)

// moves: how many lock moves the job's pass searches (its key is
// pair/Kk/Gg/...), -1 when the key does not say.
func (j sweepJob) moves() int {
	parts := strings.SplitN(j.key, "/", 4)
	var k int
	if len(parts) < 2 {
		return -1
	}
	if _, err := fmt.Sscanf(parts[1], "K%d", &k); err != nil {
		return -1
	}
	return k
}

// opBefore: the command windows before unit lo, timeUnits units each from
// unit 0 (the last ends at lo-1).
func opBefore(lo int) []window {
	var out []window
	for x := 0; x < lo; x += timeUnits {
		out = append(out, window{base: 0, lo: x, hi: min(x+timeUnits, lo) - 1})
	}
	return out
}

// repetition says whether the repetition rule applies to j, with the quiet
// world's period that makes it exact; or why not. Every premise about j is
// checked here: R is level 8's last first-fault rest (P4: its siblings
// exist), the pass has commands and no lock moves (P3), the pair no kind
// that puts absolute time in the key (P2), the quiet world of j's config
// repeats early enough (P1, P2, P3: quietFor), and j's other windows let a
// path move P units earlier.
func repetition(j sweepJob) (*quietResult, string) {
	w0 := j.win(0)
	switch {
	case j.level != levelLate:
		return nil, "not a job of level 8"
	case w0 == nil || w0.hi >= 0 || w0.lo < repeatBoundary:
		return nil, "not the first fault's last rest"
	case !strings.HasSuffix(j.key, fmt.Sprintf("/first-at=%d+", w0.lo)):
		return nil, "its key does not end in its first-fault rest"
	case j.commands() == 0:
		return nil, "no operator commands"
	case j.moves() != 0:
		return nil, "P3: lock moves are events no time split covers"
	case menu(j.pair[0], j.pair[1])&absTimeKinds != 0:
		return nil, "P2: a kind of the pair puts absolute time in the key"
	case len(j.opWins) > 0:
		return nil, "it has command windows"
	}
	q := quietFor(j.config(0, j.commands()))
	switch {
	case q.err != "":
		return nil, q.err
	case q.N+q.P > w0.lo || q.P > timeUnits:
		return nil, fmt.Sprintf("P1: the quiet period %d from unit %d does not fit before unit %d", q.P, q.N, w0.lo)
	}
	for _, w := range j.wins {
		// The sweep searched with this expression as written; it stays so (lint QF1001 only suggests a rewrite).
		if w.base != 0 && !(w.hi < 0 && w.lo <= w0.lo-q.P || w.hi >= 0 && w.hi < w0.lo) { //nolint:staticcheck // QF1001: kept as the sweep ran it
			return nil, fmt.Sprintf("the window %+v does not let a path move %d units earlier", w, q.P)
		}
	}
	return q, ""
}

// repSiblings: the jobs beside j, its parent's level-8 split, whose first
// fault strikes in one of the P units before j's rest: first-at=L-P, ...,
// first-at=L-1 (P4).
func repSiblings(j sweepJob, P int) []sweepJob {
	w0 := j.win(0)
	parent := strings.TrimSuffix(j.key, fmt.Sprintf("/first-at=%d+", w0.lo))
	var out []sweepJob
	for u := w0.lo - P; u < w0.lo; u++ {
		k := j
		k.wins = append(slices.DeleteFunc(slices.Clone(j.wins), func(x window) bool { return x.base == 0 }),
			window{base: 0, lo: u, hi: u})
		k.key = parent + fmt.Sprintf("/first-at=%d", u)
		out = append(out, k)
	}
	return out
}

// quietResult is what quietCheck found for one config.
type quietResult struct {
	N, P int    // Q(T+P) = Q(T) for every T from N to maxT-P; P 0: none
	maxT int    // the last unit computed
	err  string // the premise that does not hold, "" none
	// sizes: |Q(T)| for each unit T; future: how many worlds the futures
	// check followed from each side.
	sizes  []int
	future int
	// Q: the sets themselves, by encoding, when the caller asked to keep
	// them (the tests).
	Q []map[string]*world
}

// rawEnc is w's full encoding under md (swap: its mirror image's), with an
// encoder of its own (no cache); abs: how many absolute times it wrote.
func rawEnc(md *model, w *world, swap bool) (b []byte, abs int) {
	e := &enc{h: time.Duration(md.b.H) * unit, T: w.T, swap: swap}
	md.encode(e, w)
	return e.b, e.abs
}

func sameKeys[V any](a, b map[string]V) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

// quietCheck computes Q(T) for cfg's model without windows from the sweep's
// root (fresh(0)), unit by unit to 2L+timeUnits, and checks the premises P1
// (the smallest period P <= timeUnits with N+P <= L), P2 (the futures of
// Q(N) and Q(N+P) agree) and P3 (only counted events are gated) for it.
// keep: keep the sets (Q).
func quietCheck(cfg *config, L int, keep bool) *quietResult {
	q := &quietResult{maxT: 2*L + timeUnits}
	strip := func(c config) *config {
		c.windows, c.opWindows, c.roots, c.onState, c.plant = nil, nil, nil, nil, nil
		return &c
	}
	full := strip(*cfg) // the job's budgets, no windows
	mf := &model{b: full.b, cfg: full}
	none := strip(*cfg) // no events at all: Q's own model and encoding
	none.F, none.G, none.K = 0, 0, 0
	mq := &model{b: none.b, cfg: none}
	shut := strip(*cfg) // every event's window closed (no window gates a move)
	shut.windows = []window{{base: 0, lo: 1 << 30, hi: -1}}
	shut.opWindows = []window{{base: 0, lo: 1 << 30, hi: -1}}
	shut.K = 0
	ms := &model{b: shut.b, cfg: shut}
	key := func(w *world) string {
		own, _ := rawEnc(mq, w, false)
		mir, _ := rawEnc(mq, w, true)
		return fmt.Sprintf("%d:", len(own)) + string(own) + string(mir)
	}
	keys := func(ss []succ, keep func(s *world) bool) map[string]bool {
		out := map[string]bool{}
		for _, s := range ss {
			if keep(s.w) {
				out[key(s.w)] = true
			}
		}
		return out
	}
	// p3: w's successors without events, with the job's budgets, and with
	// every window closed.
	p3 := func(w *world, quiet []succ) string {
		counts := func(x *world) [3]int { return [3]int{x.faults - w.faults, x.ops - w.ops, x.moves - w.moves} }
		for _, s := range quiet {
			if counts(s.w) != [3]int{} {
				return "a transition of the config without events counts an event"
			}
		}
		want := keys(quiet, func(*world) bool { return true })
		all := mf.succs(w, false, true)
		for _, s := range all {
			switch counts(s.w) {
			case [3]int{}, [3]int{1, 0, 0}, [3]int{0, 1, 0}, [3]int{0, 0, 1}:
			default:
				return fmt.Sprintf("a transition changes the counts by %v", counts(s.w))
			}
		}
		if !sameKeys(want, keys(all, func(x *world) bool { return counts(x) == [3]int{} })) {
			return "the quiet successors change with the events allowed"
		}
		if !sameKeys(want, keys(ms.succs(w, false, true), func(*world) bool { return true })) {
			return "with every window closed, the successors are not the quiet ones"
		}
		return ""
	}
	front := []*world{mq.fresh(0)}
	var sets []map[string]*world
	checked := map[string]bool{}
	for T := 0; T <= q.maxT; T++ {
		seen := map[string]*world{}
		var stack []*world
		for _, w := range front {
			if k := key(w); seen[k] == nil {
				seen[k] = w
				stack = append(stack, w)
			}
		}
		var next []*world
		nextSeen := map[string]bool{}
		for len(stack) > 0 {
			w := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			ss := mq.succs(w, false, true)
			if k := key(w); !checked[k] {
				// P3, once for each encoding.
				checked[k] = true
				if why := p3(w, ss); why != "" {
					q.err = fmt.Sprintf("P3 at unit %d: %s", T, why)
					return q
				}
			}
			for _, s := range ss {
				k := key(s.w)
				switch {
				case s.w.T > w.T:
					if !nextSeen[k] {
						nextSeen[k] = true
						next = append(next, s.w)
					}
				case seen[k] == nil:
					seen[k] = s.w
					stack = append(stack, s.w)
				}
			}
		}
		sets = append(sets, seen)
		q.sizes = append(q.sizes, len(seen))
		front = next
	}
	if keep {
		q.Q = sets
	}
	for P := 1; P <= timeUnits && q.P == 0; P++ {
		N := -1
		for T := q.maxT - P; T >= 0 && sameKeys(sets[T], sets[T+P]); T-- {
			N = T
		}
		if N >= 0 && N+P <= L {
			q.N, q.P = N, P
		}
	}
	if q.P == 0 {
		q.err = fmt.Sprintf("P1: no quiet period of at most %d units from a unit N with N+P <= %d (to unit %d)",
			timeUnits, L, q.maxT)
		return q
	}
	// P2's consequence: what one event of the job's makes of Q(N) and of
	// Q(N+P), and the transitions after it within repeatFuture units, have
	// the same encodings.
	seed1, seed2 := maphash.MakeSeed(), maphash.MakeSeed()
	future := func(T int) (map[[2]uint64]bool, bool) {
		seen := map[[2]uint64]bool{}
		var stack []*world
		for _, w := range sets[T] {
			stack = append(stack, w)
		}
		for len(stack) > 0 {
			w := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for _, s := range mf.succs(w, false, true) {
				if s.w.T > T+repeatFuture || s.w.faults+s.w.ops+s.w.moves > 1 {
					continue
				}
				k := key(s.w)
				h := [2]uint64{maphash.String(seed1, k), maphash.String(seed2, k)}
				if !seen[h] {
					seen[h] = true
					stack = append(stack, s.w)
					if len(seen) > repeatFutureMax {
						return nil, false
					}
				}
			}
		}
		return seen, true
	}
	a, okA := future(q.N)
	b, okB := future(q.N + q.P)
	switch {
	case !okA || !okB:
		q.err = fmt.Sprintf("P2: the futures check followed more than %d worlds", repeatFutureMax)
	case len(a) != len(b):
		q.err = fmt.Sprintf("P2: the futures of Q(%d) and Q(%d) differ (%d and %d worlds)", q.N, q.N+q.P, len(a), len(b))
	default:
		for h := range a {
			if !b[h] {
				q.err = fmt.Sprintf("P2: the futures of Q(%d) and Q(%d) differ", q.N, q.N+q.P)
				break
			}
		}
	}
	q.future = len(a)
	return q
}

// quietMemo holds quietCheck's findings for the sweep's configs, by
// quietFingerprint (one computation per config and process).
var quietMemo = struct {
	sync.Mutex
	m map[string]*quietEntry
}{m: map[string]*quietEntry{}}

type quietEntry struct {
	once sync.Once
	q    *quietResult
}

// quietFingerprint is everything of a sweep job's config but its windows
// (the machine is always newPlain).
func quietFingerprint(c *config) string {
	moveAt := -1
	if c.moveAt != nil {
		moveAt = *c.moveAt
	}
	var ms []string
	for m, on := range c.masks {
		if on {
			ms = append(ms, m)
		}
	}
	sort.Strings(ms)
	return fmt.Sprintf("%+v|%x|%d,%d,%d|%v|%v|%v|%d|%v|%v,%v,%v,%v", c.b, c.faults, c.F, c.K, c.G, c.caps, c.nodeCaps,
		c.after, moveAt, ms, c.liveness, c.revOnly, c.rawObs, c.noSymmetry)
}

// quietFor is quietCheck(cfg, repeatBoundary) for a sweep job's config,
// computed once.
func quietFor(cfg *config) *quietResult {
	k := quietFingerprint(cfg)
	quietMemo.Lock()
	e := quietMemo.m[k]
	if e == nil {
		e = &quietEntry{}
		quietMemo.m[k] = e
	}
	quietMemo.Unlock()
	e.once.Do(func() { e.q = quietCheck(cfg, repeatBoundary, false) })
	return e.q
}

// repetitionPrecheck runs quietFor, on as many workers, for every config a
// job of the pass can have that the rule may be applied to (each pair's jobs
// to level 5: the node, order, horizon, move and wall-horizon splits; the
// time splits only add windows): the periods found, one line each, and an
// error naming a config for which a premise fails.
func repetitionPrecheck(ps [][2]fault, moves, ops, workers int, key func([2]fault) string) ([]string, error) {
	if ops == 0 || moves != 0 {
		return []string{fmt.Sprintf("the repetition rule does not apply in a pass with K%d, G%d", moves, ops)}, nil
	}
	jobs := precheckJobs(ps, moves, key)
	start := time.Now()
	qs := make([]*quietResult, len(jobs))
	var wg sync.WaitGroup
	next := make(chan int)
	for range max(workers, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				qs[i] = quietFor(jobs[i].config(moves, ops))
			}
		}()
	}
	for i := range jobs {
		next <- i
	}
	close(next)
	wg.Wait()
	found := map[string][]string{}
	for i, j := range jobs {
		q := qs[i]
		if q.err != "" {
			return nil, fmt.Errorf("%s: %s", j.key, q.err)
		}
		f := fmt.Sprintf("quiet period %d from unit %d (|Q| %d, futures %d)", q.P, q.N, q.sizes[len(q.sizes)-1], q.future)
		found[f] = append(found[f], j.key)
	}
	lines := []string{fmt.Sprintf("the repetition rule's premises hold for the %d configs of %d pairs (%d workers, %.0fs):",
		len(jobs), len(ps), max(workers, 1), time.Since(start).Seconds())}
	for f, ks := range found {
		lines = append(lines, fmt.Sprintf("%s: %d configs (%s ...)", f, len(ks), ks[0]))
	}
	slices.Sort(lines[1:])
	return lines, nil
}

// precheckJobs: the jobs whose configs repetitionPrecheck checks: each of
// the pairs ps without a kind in absTimeKinds, its jobs to level 5.
func precheckJobs(ps [][2]fault, moves int, key func([2]fault) string) []sweepJob {
	var jobs []sweepJob
	for _, p := range ps {
		if menu(p[0], p[1])&absTimeKinds != 0 {
			continue
		}
		pj := []sweepJob{pairJob(p, key(p))}
		for i := 0; i < len(pj); i++ {
			pj = append(pj, refine(pj[i], moves, levelWallH)...)
		}
		jobs = append(jobs, pj...)
	}
	return jobs
}

// precheckFunc is repetitionPrecheck's signature (the tests plant others).
type precheckFunc func(ps [][2]fault, moves, ops, workers int, key func([2]fault) string) ([]string, error)

// precheckCacheTag begins the first line of a precheck file written with
// its key (cachedPrecheck).
const precheckCacheTag = "repetition-precheck-key"

// precheckCacheKey is what an earlier precheck must match to be trusted:
// the test binary's SHA-256 (serve.go, the model and the check, all of the
// code), the pass (K, G), the pairs' keys in order, the fingerprints of the
// configs the check would compute (quietFingerprint: anything outside the
// code that shapes them), and the value-compare assert switch (asserts
// panic in the check). desc says it in short.
func precheckCacheKey(bin string, ps [][2]fault, moves, ops int, key func([2]fault) string) (k, desc string) {
	h := sha256.New()
	fmt.Fprintf(h, "%s\nbinary %s\nK%d G%d\nassert %q\n", precheckCacheTag, bin, moves, ops, os.Getenv("SYNHA_MODEL_VALUECMP_ASSERT"))
	for _, p := range ps {
		fmt.Fprintf(h, "pair %s\n", key(p))
	}
	jobs := precheckJobs(ps, moves, key)
	for _, j := range jobs {
		fmt.Fprintf(h, "config %s\n", quietFingerprint(j.config(moves, ops)))
	}
	b := bin
	if len(b) > 16 {
		b = b[:16]
	}
	return hex.EncodeToString(h.Sum(nil)), fmt.Sprintf("test binary sha256 %s, K%d G%d, %d pairs, %d configs", b, moves, ops, len(ps), len(jobs))
}

// testBinarySHA256: the SHA-256 of the running test binary.
func testBinarySHA256() (string, error) {
	p, err := os.Executable()
	if err != nil {
		return "", err
	}
	f, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// cachedPrecheck is check (repetitionPrecheck) for the pass, unless file
// holds an earlier check's lines under the same key (precheckCacheKey: the
// same test binary, pass, pairs and configs; its first line): then those
// lines, not checked again, and a note that names the file trusted. A check
// that fails returns its error and writes nothing; one that passes writes
// file (key first, then its lines; written whole, then renamed). bin ""
// (the binary could not be read) checks, and writes a file no later pass
// trusts. The rule never takes its period from the file: repetition
// computes the job's own (quietFor).
func cachedPrecheck(file, bin string, ps [][2]fault, moves, ops, workers int, key func([2]fault) string,
	check precheckFunc) (lines []string, note string, err error) {
	k, desc := precheckCacheKey(bin, ps, moves, ops, key)
	why := "the test binary could not be read"
	if bin != "" {
		b, rerr := os.ReadFile(file)
		switch ls := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n"); {
		case rerr != nil:
			why = "no earlier check (" + filepath.Base(file) + " cannot be read)"
		case !strings.HasPrefix(ls[0], "# "+precheckCacheTag+" "):
			why = "the earlier check's file has no key"
		case len(strings.Fields(ls[0])) < 3 || strings.Fields(ls[0])[2] != k:
			why = "the earlier check's key is another"
		case len(ls) < 2:
			why = "the earlier check's file has no lines after its key"
		default:
			return ls[1:], fmt.Sprintf("the repetition rule's premises: trusted %s, an earlier check under the same key "+
				"(%s...: %s), not checked again", file, k[:16], strings.TrimPrefix(ls[0], "# "+precheckCacheTag+" "+k+" ")), nil
		}
	}
	if lines, err = check(ps, moves, ops, workers, key); err != nil {
		return nil, "", err
	}
	head := fmt.Sprintf("# not trusted later: %s", why)
	if bin != "" {
		head = fmt.Sprintf("# %s %s %s, written %s", precheckCacheTag, k, desc, time.Now().UTC().Format(time.RFC3339))
	}
	note = fmt.Sprintf("the repetition rule's premises: checked (%s); written to %s", why, file)
	tmp := file + ".tmp"
	if werr := os.WriteFile(tmp, []byte(head+"\n"+strings.Join(lines, "\n")+"\n"), 0o644); werr != nil {
		note += fmt.Sprintf(" failed (%v)", werr)
	} else if werr := os.Rename(tmp, file); werr != nil {
		note += fmt.Sprintf(" failed (%v)", werr)
	}
	return lines, note, nil
}

// --- planted bugs the rule's checks must see -----------------------------------------

// drift is the plain machine with a planted drift: it keeps the last
// monotonic time it saw, as it is, in its encoding (absolute time in the
// key), or that time capped at settle, a drift that ends then: the quiet
// world does not repeat, or only from settle on.
type drift struct {
	in     machine
	last   time.Duration
	settle time.Duration
}

func driftMachine(settle time.Duration) func(serve.Params) machine {
	return func(p serve.Params) machine { return drift{in: newPlain(p), settle: settle} }
}

func (m drift) Step(now serve.Clock, e serve.Event) (machine, []serve.Action) {
	in, acts := m.in.Step(now, e)
	m.in, m.last = in, now.Mono
	if m.settle > 0 {
		m.last = min(m.last, m.settle)
	}
	return m, acts
}

func (m drift) MayRun(now serve.Clock) bool   { return m.in.MayRun(now) }
func (m drift) MayStart(now serve.Clock) bool { return m.in.MayStart(now) }
func (m drift) NeedStop(now serve.Clock) bool { return m.in.NeedStop(now) }
func (m drift) InDoubt(now serve.Clock) bool  { return m.in.InDoubt(now) }
func (m drift) StartSeq() uint64              { return m.in.StartSeq() }
func (m drift) Disk() serve.Persisted         { return m.in.Disk() }
func (m drift) WhyNot(now serve.Clock) string { return m.in.WhyNot(now) }
func (m drift) encode(e *enc)                 { m.in.encode(e); e.i(int64(m.last)) }

// parityPlant plants a bug seen only when a path's first event is a fault
// taken from a quiet world in the phase given (its own encoding under mq is
// one only units of one parity have, from N on) and a command comes after
// it: the command reports PLANT. So it is visible only with the first event
// at a unit of that parity, and only on paths the rule moves to a sibling
// (case i of the proof).
func parityPlant(mq *model, phase map[string]bool) func(from, to *world) {
	return func(from, to *world) {
		switch {
		case from.faults == 0 && from.ops == 0 && from.moves == 0 && to.faults == 1 && to.ops == 0:
			if own, _ := rawEnc(mq, from, false); phase[string(own)] {
				to.plant = 1
			}
		case from.plant == 1 && to.ops > from.ops && to.viol == "":
			to.viol = fmt.Sprintf("PLANT: a command at T=%d after a first fault in the planted phase", to.T)
		}
	}
}

// phases: the own encodings (under mq) of the quiet worlds only units of
// each parity have, from unit N on (q kept; period 2).
func phases(mq *model, q *quietResult) [2]map[string]bool {
	own := func(T int) map[string]bool {
		out := map[string]bool{}
		for _, w := range q.Q[T] {
			b, _ := rawEnc(mq, w, false)
			out[string(b)] = true
		}
		return out
	}
	var out [2]map[string]bool
	for k := range 2 {
		T := q.N + (q.N+k)%2 // the first unit >= N of parity k
		mine, other := own(T), own(T+1)
		out[k] = map[string]bool{}
		for e := range mine {
			if !other[e] {
				out[k][e] = true
			}
		}
	}
	return out
}

// --- tests ---------------------------------------------------------------------------

// repLeaf is the K0G1 job the rule was made for (2026-12-17): the last
// first-fault rest under patroni-no+store-restore split=a, first=patroni-no.
const repLeaf = "patroni-no+store-restore/K0/G1/split=a/first=patroni-no/H=11/first-at=16+/first-at=32+/first-at=48+/" +
	"first-at=64+/second-at=80+/first-at=80+/first-at=96+/first-at=112+/first-at=128+"

// TestRepetitionRule: where the rule applies and what it makes of the tree:
// the leaf it was made for gets the command windows before its rest and
// nothing from it on, its siblings are refine's, and it is covered only
// with them; the conditions keep it off where a premise fails.
func TestRepetitionRule(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	R := jobByKey(t, repLeaf, 0)
	q, why := repetition(R)
	if q == nil {
		t.Fatalf("%s: the rule does not apply: %s", R.key, why)
	}
	t.Logf("%s: quiet period %d from unit %d (|Q| %v ..., futures %d worlds)", R.key, q.P, q.N, q.sizes[:min(len(q.sizes), 24)], q.future)
	kids := refine(R, 0, sweepLevels)
	if len(kids) != repeatBoundary/timeUnits {
		t.Fatalf("%s: %d refinements, want %d", R.key, len(kids), repeatBoundary/timeUnits)
	}
	for i, k := range kids {
		o := k.opWin(0)
		if want := fmt.Sprintf("%s/op-at=%d-%d", R.key, i*timeUnits, i*timeUnits+timeUnits-1); k.key != want || o == nil ||
			o.lo != i*timeUnits || o.hi != i*timeUnits+timeUnits-1 || !slices.Equal(k.wins, R.wins) || k.level != levelOpAt {
			t.Errorf("refinement %d: %s %+v, want %s", i, k.key, k.opWins, want)
		}
	}
	// The siblings are refine's jobs of R's parent, field for field.
	parent := jobByKey(t, strings.TrimSuffix(R.key, "/first-at=128+"), 0)
	byKey := map[string]sweepJob{}
	for _, k := range refine(parent, 0, sweepLevels) {
		byKey[k.key] = k
	}
	if r, ok := byKey[R.key]; !ok || r.level != R.level || !slices.Equal(r.wins, R.wins) {
		t.Fatalf("%s is not among its parent's refinements", R.key)
	}
	sibs := repSiblings(R, q.P)
	if len(sibs) != q.P {
		t.Fatalf("%d siblings, want %d", len(sibs), q.P)
	}
	for _, s := range sibs {
		r, ok := byKey[s.key]
		if !ok || r.pair != s.pair || r.level != s.level || r.h != s.h || !eqPtr(r.nodeCaps, s.nodeCaps) ||
			!eqPtr(r.after, s.after) || !eqPtr(r.moveAt, s.moveAt) || !slices.Equal(r.wins, s.wins) ||
			!slices.Equal(r.opWins, s.opWins) {
			t.Errorf("sibling %+v, refine's %+v", s, r)
		}
		if _, why := repetition(s); why == "" {
			t.Errorf("%s: the rule applies to a sibling", s.key)
		}
	}
	// Coverage: R INCOMPLETE is covered only when its children and the
	// siblings are; an open sibling, or one with an open refinement, keeps
	// it open.
	const hash = "h"
	recs := map[string]sweepRecord{}
	rec := func(key, status string) {
		recs[key] = sweepRecord{hash: hash, pair: key, status: status, line: len(recs)}
	}
	cov := func() (string, string) {
		st, how := coverage(R, recs, hash, 0, sweepLevels)
		return sweepCoverage[st], strings.Join(how, " ")
	}
	rec(R.key, "INCOMPLETE")
	for _, k := range kids {
		rec(k.key, "complete")
	}
	if st, how := cov(); st != "open" || !strings.Contains(how, sibs[0].key+"=open") {
		t.Errorf("children complete, siblings not run: %s (%s)", st, how)
	}
	for _, s := range sibs {
		rec(s.key, "complete")
	}
	st, how := cov()
	if st != "COVERED" || !strings.Contains(how, "by repetition") || !strings.Contains(how, sibs[len(sibs)-1].key+"=COVERED") {
		t.Errorf("children and siblings complete: %s (%s)", st, how)
	}
	t.Logf("covered: %s", how)
	last := sibs[len(sibs)-1]
	rec(last.key, "INCOMPLETE")
	if st, how := cov(); st != "open" {
		t.Errorf("%s INCOMPLETE, its refinements not run: %s (%s)", last.key, st, how)
	}
	for _, k := range refine(last, 0, sweepLevels) {
		rec(k.key, "complete")
	}
	if st, how := cov(); st != "COVERED" {
		t.Errorf("%s INCOMPLETE, its refinements complete: %s (%s)", last.key, st, how)
	}
	rec(kids[len(kids)-1].key, "INCOMPLETE")
	for _, k := range refine(kids[len(kids)-1], 0, sweepLevels) {
		rec(k.key, "complete")
	}
	if st, how := cov(); st != "COVERED" {
		t.Errorf("%s INCOMPLETE, its units complete: %s (%s)", kids[len(kids)-1].key, st, how)
	}
	// Where a premise fails the rule is off and level 9 splits as before.
	off := func(name string, j sweepJob, want string) {
		t.Helper()
		if q, why := repetition(j); q != nil || !strings.Contains(why, want) {
			t.Errorf("%s: rule %v (%q), want off for %q", name, q != nil, why, want)
		}
	}
	k1 := R
	k1.key = strings.Replace(R.key, "/K0/", "/K1/", 1)
	off("K1", k1, "P3")
	if kids := opSplit(k1); len(kids) != len(opBefore(repeatBoundary))+timeUnits+1 {
		t.Errorf("K1: level 9 gives %d jobs, want the split before the rule", len(kids))
	}
	g0 := R
	g0.key = strings.Replace(R.key, "/G1/", "/G0/", 1)
	off("G0", g0, "no operator commands")
	for _, p := range [][2]fault{{fReboot, fPatNo}, {fWallStep, fRestore}} {
		j := R
		j.pair, j.key = p, pairName(p)+R.key[strings.Index(R.key, "/"):]
		off(pairName(p), j, "P2")
	}
	late := R
	late.wins = append(slices.DeleteFunc(slices.Clone(R.wins), func(w window) bool { return w.base == 1 }),
		window{base: 1, lo: repeatBoundary - q.P + 1, hi: -1})
	off("second-fault rest past L-P", late, "does not let a path move")
	closed := R
	closed.wins = append(slices.DeleteFunc(slices.Clone(R.wins), func(w window) bool { return w.base == 1 }),
		window{base: 1, lo: 127, hi: 127})
	if q, why := repetition(closed); q == nil {
		t.Errorf("a second-fault window that closes before L: rule off (%s)", why)
	}
	early := parent
	off("first-at=112+", early, "not the first fault's last rest")
	// A pass without the rule's level: R is a leaf, deferred.
	if kids := refine(R, 0, levelLate); len(kids) != 0 {
		t.Errorf("levels to 8: %d refinements", len(kids))
	}
}

// TestRepetitionSplitsBefore: under the rule, R's level-9 jobs partition
// the commands before its rest (each unit before L in exactly one, by unit
// again when INCOMPLETE), and none admits a command from L on: those are
// the siblings' (TestRepetitionCrossCheck).
func TestRepetitionSplitsBefore(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	R := jobByKey(t, repLeaf, 0)
	var walk func(j sweepJob, depth int) int
	admitted := map[int]int{}
	walk = func(j sweepJob, depth int) int {
		kids := refine(j, 0, sweepLevels)
		if len(kids) == 0 {
			o := j.opWin(0)
			if o == nil || o.hi < 0 || o.hi >= repeatBoundary {
				t.Fatalf("%s: a leaf with command window %+v", j.key, o)
			}
			for x := o.lo; x <= o.hi; x++ {
				admitted[x]++
			}
			return 1
		}
		if depth > 3 {
			t.Fatalf("%s: too deep", j.key)
		}
		n := 0
		for _, k := range kids {
			n += walk(k, depth+1)
		}
		return n
	}
	// Each window of R's split again by unit (as when INCOMPLETE).
	leaves := 0
	for _, k := range refine(R, 0, sweepLevels) {
		units := refine(k, 0, sweepLevels)
		if len(units) != timeUnits {
			t.Fatalf("%s: %d units", k.key, len(units))
		}
		for _, u := range units {
			leaves += walk(u, 2)
		}
	}
	for x := range repeatBoundary + timeUnits {
		want := 0
		if x < repeatBoundary {
			want = 1
		}
		if admitted[x] != want {
			t.Errorf("unit %d in %d leaves, want %d", x, admitted[x], want)
		}
	}
	t.Logf("%s: %d unit leaves cover units 0 to %d once each", R.key, leaves, repeatBoundary-1)
}

// TestRepetitionQuiet: quietCheck on the rule's leaf's config finds the
// period; the planted drifts break P1 (one never settles, one settles past
// L); a reboot pair's futures differ (P2's check sees absolute time).
func TestRepetitionQuiet(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	R := jobByKey(t, repLeaf, 0)
	cfg := R.config(0, 1)
	start := time.Now()
	q := quietCheck(cfg, repeatBoundary, false)
	if q.err != "" || q.P == 0 {
		t.Fatalf("%s: %s", R.key, q.err)
	}
	t.Logf("%s: period %d from unit %d, |Q| %v ... %d; futures %d worlds (%.1fs)", R.key, q.P, q.N,
		q.sizes[:min(24, len(q.sizes))], q.sizes[len(q.sizes)-1], q.future, time.Since(start).Seconds())
	md := &model{b: cfg.b, cfg: cfg}
	root := md.fresh(0)
	monoAt := func(T int) time.Duration { return time.Duration(T+root.n[0].monoOff) * unit }
	for _, c := range []struct {
		name   string
		settle time.Duration
	}{{"drift", 0}, {"drift that settles at unit 150", monoAt(150)}, {"drift that settles at unit 120", monoAt(120)}} {
		d := *cfg
		d.mk = driftMachine(c.settle)
		dq := quietCheck(&d, repeatBoundary, false)
		t.Logf("%s: %q (period %d from %d)", c.name, dq.err, dq.P, dq.N)
		switch {
		case c.settle == monoAt(120) && dq.err != "":
			t.Errorf("%s: %s, want the period from about unit 120", c.name, dq.err)
		case c.settle != monoAt(120) && !strings.HasPrefix(dq.err, "P1"):
			t.Errorf("%s: P1 holds (period %d from %d)", c.name, dq.P, dq.N)
		}
	}
	rb := jobByKey(t, "reboot+patroni-no/K0/G1", 0)
	rq := quietCheck(rb.config(0, 1), repeatBoundary, false)
	t.Logf("reboot+patroni-no/K0/G1: %q (period %d from %d)", rq.err, rq.P, rq.N)
	if !strings.HasPrefix(rq.err, "P2") {
		t.Errorf("reboot+patroni-no: the futures check does not see the reboot's absolute uptime: %q", rq.err)
	}
}

// TestRepetitionAbsoluteTime (P2): searches with each fault kind but those
// of absTimeKinds write no absolute time into any key and step no wall; a
// reboot writes one, a wall step steps (the checks see them).
func TestRepetitionAbsoluteTime(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	for f := fault(0); f < nFaults; f++ {
		t.Run(faultNames[f], func(t *testing.T) {
			cfg := &config{name: faultNames[f], b: scaled, faults: menu(f), F: 2, G: 1, mk: newPlain, liveness: true,
				tableBits: 20, workers: 1, maxStates: 300_000, timeout: 60 * time.Second, masks: masks()}
			md := &model{b: cfg.b, cfg: cfg}
			root := md.fresh(0)
			cfg.roots = []*world{root}
			var mu sync.Mutex
			abs, stepped, n := 0, 0, 0
			cfg.onState = func(w *world) {
				_, a := rawEnc(md, w, false)
				s := 0
				for i := range w.n {
					if w.n[i].wallOff != root.n[i].wallOff {
						s = 1
					}
				}
				mu.Lock()
				abs, stepped, n = abs+min(a, 1), stepped+s, n+1
				mu.Unlock()
			}
			rep := search(cfg)
			t.Logf("%d states (complete %v): %d with an absolute time in the key, %d with a wall stepped", n, rep.complete, abs, stepped)
			switch {
			case menu(f)&absTimeKinds == 0 && (abs > 0 || stepped > 0):
				t.Errorf("%s puts absolute time in the key or steps a wall: add it to absTimeKinds", faultNames[f])
			case f == fReboot && abs == 0:
				t.Errorf("a reboot wrote no absolute uptime: the check does not see it")
			case f == fWallStep && stepped == 0:
				t.Errorf("no wall stepped: the check does not see it")
			}
		})
	}
}

// partMarks marks, for each key of the whole job, which parts reached it
// (a bit each); sharded like keySet.
type partMarks struct {
	sh [nKeyShards]struct {
		mu sync.Mutex
		m  map[uint64]uint32
	}
}

// marksFrom takes the keys of s (which it empties, shard by shard).
func marksFrom(s *keyShards) *partMarks {
	p := &partMarks{}
	for i := range s {
		m := make(map[uint64]uint32, len(s[i].keys))
		for k := range s[i].keys {
			m[k] = 0
		}
		p.sh[i].m, s[i].keys = m, nil
	}
	return p
}

func (p *partMarks) mark(k uint64, bit uint32) {
	sh := &p.sh[k%nKeyShards]
	sh.mu.Lock()
	if v, ok := sh.m[k]; ok {
		sh.m[k] = v | bit
	}
	sh.mu.Unlock()
}

// missing: the whole's keys no part of mask reached.
func (p *partMarks) missing(mask uint32) int {
	n := 0
	for i := range p.sh {
		for _, v := range p.sh[i].m {
			if v&mask == 0 {
				n++
			}
		}
	}
	return n
}

// TestRepetitionCrossCheck: the rule on small searches from a fresh
// cluster (horizon 11, as the leaf it was made for), with the boundary L
// moved down to N+P and N+P+1 (both parities of the first sibling): every
// state of R = first-at=L+ (exact keys, and coarse ones with a horizon 3
// shorter) is reached by R's command windows before L or by the siblings
// first-at=L-P, ..., L-1, and the siblings are needed (each of them, for a
// kind that can strike in any unit); the planted parity mutants (a bug seen
// only when the first event is a fault at an even, or an odd, unit and a
// command follows) are found by the reduced tree, each only by the sibling
// of its parity.
func TestRepetitionCrossCheck(t *testing.T) {
	if os.Getenv("SYNHA_MODEL_REPCHECK") == "" {
		t.Skip("opt in with SYNHA_MODEL_REPCHECK=1")
	}
	workers := envInt("SYNHA_MODEL_REPCHECK_WORKERS", 2)
	timeout := time.Duration(envInt("SYNHA_MODEL_REPCHECK_SECONDS", 600)) * time.Second
	// any: the faults can strike in any unit (each sibling is needed, and
	// each parity mutant is visible in R); onA: on node a only.
	type small struct {
		name     string
		faults   uint32
		F, G     int
		any, onA bool
	}
	smalls := []small{
		{"crash/F1/G1", menu(fCrash), 1, 1, true, false},
		{"store-restore/F1/G1", menu(fRestore), 1, 1, true, false},
		{"token-fail/F1/G2/a", menu(fTokenFail), 1, 2, false, true},
		{"read-fail/F1/G2/a", menu(fReadFail), 1, 2, true, true},
		{"crash+token-fail/F2/G1/a", menu(fCrash, fTokenFail), 2, 1, true, true},
	}
	if s := os.Getenv("SYNHA_MODEL_REPCHECK_SMALL"); s != "" {
		smalls = slices.DeleteFunc(smalls, func(c small) bool { return !strings.Contains(","+s+",", ","+c.name+",") })
	}
	for _, c := range smalls {
		t.Run(c.name, func(t *testing.T) {
			b := scaled
			b.H = b.shortHorizon()
			base := func(wins, opWins []window) *config {
				cfg := &config{name: c.name, b: b, faults: c.faults, F: c.F, G: c.G, mk: newPlain, liveness: true,
					tableBits: 25, workers: workers, timeout: timeout, masks: masks(), windows: wins, opWindows: opWins}
				if c.onA {
					nc := new([nFaults][2]uint8)
					for f := fault(0); f < nFaults; f++ {
						nc[f] = [2]uint8{2, 2}
						if c.faults&(1<<f) != 0 {
							nc[f] = [2]uint8{1, 0}
						}
					}
					cfg.nodeCaps = nc
				}
				if c.F > 1 {
					caps := new([nFaults]uint8)
					for f := fault(0); f < nFaults; f++ {
						if c.faults&(1<<f) != 0 {
							caps[f] = 1
						}
					}
					cfg.caps = caps
				}
				md := &model{b: cfg.b, cfg: cfg}
				cfg.roots = []*world{md.fresh(0)}
				return cfg
			}
			q := quietCheck(base(nil, nil), repeatBoundary, true)
			if q.err != "" {
				t.Fatalf("%s", q.err)
			}
			t.Logf("quiet period %d from unit %d (|Q| %v ...; futures %d worlds)", q.P, q.N, q.sizes[:min(20, len(q.sizes))], q.future)
			mu := &model{b: b, cfg: base(nil, nil)}
			cb := b
			cb.H -= 3
			mc := &model{b: cb, cfg: base(nil, nil)}
			for _, L := range []int{q.N + q.P, q.N + q.P + 1} {
				R := []window{{base: 0, lo: L, hi: -1}}
				if c.F > 1 {
					// A second-fault rest from L-P: the earliest the rule
					// allows.
					R = append(R, window{base: 1, lo: L - q.P, hi: -1})
				}
				with := func(w0 window) []window {
					return append(slices.DeleteFunc(slices.Clone(R), func(x window) bool { return x.base == 0 }), w0)
				}
				wholeKS := newKeySet()
				wc := base(R, nil)
				wc.onState = wholeKS.hook(mu, mc)
				rep := search(wc)
				if !rep.complete || len(rep.viol) > 0 {
					t.Fatalf("L=%d: R did not complete (%s, %d states) or found %v", L, rep.stopped, rep.states, rep.viol)
				}
				exact, coarse := marksFrom(&wholeKS.exact), marksFrom(&wholeKS.coarse)
				wholeKS = nil
				type part struct {
					name       string
					wins, opWs []window
				}
				var parts []part
				for _, o := range opBefore(L) {
					parts = append(parts, part{fmt.Sprintf("op-at=%d-%d", o.lo, o.hi), R, []window{o}})
				}
				for u := L - q.P; u < L; u++ {
					parts = append(parts, part{fmt.Sprintf("first-at=%d", u), with(window{base: 0, lo: u, hi: u}), nil})
				}
				var sum int64
				for i, p := range parts {
					pc := base(p.wins, p.opWs)
					bit := uint32(1) << i
					pc.onState = func(w *world) { exact.mark(mu.key(w), bit); coarse.mark(mc.key(w), bit) }
					r := search(pc)
					if !r.complete || len(r.viol) > 0 {
						t.Fatalf("L=%d: %s did not complete (%s) or found %v", L, p.name, r.stopped, r.viol)
					}
					sum += r.states
				}
				all := uint32(1)<<len(parts) - 1
				em, cm := exact.missing(all), coarse.missing(all)
				t.Logf("L=%d (%s parity): R %d states; %d parts %d states; R's exact keys missing %d, coarse keys missing %d",
					L, map[bool]string{true: "even", false: "odd"}[L%2 == 0], rep.states, len(parts), sum, em, cm)
				if em != 0 || cm != 0 {
					t.Errorf("L=%d: the reduced tree misses R's states: %d exact keys, %d coarse keys", L, em, cm)
				}
				sibs := uint32(0)
				for i, p := range parts {
					if !strings.HasPrefix(p.name, "first-at=") {
						continue
					}
					sibs |= 1 << i
					e, cc := exact.missing(all&^(1<<i)), coarse.missing(all&^(1<<i))
					t.Logf("L=%d: without %s: exact keys missing %d, coarse %d", L, p.name, e, cc)
					if e == 0 && c.any {
						t.Errorf("L=%d: %s is not needed: the check would not see a sibling left out", L, p.name)
					}
				}
				if e := exact.missing(all &^ sibs); e == 0 {
					t.Errorf("L=%d: the siblings are not needed: the check would not see them left out", L)
				} else {
					t.Logf("L=%d: without the siblings: exact keys missing %d", L, e)
				}
				// The planted parity mutants.
				if q.P != 2 {
					t.Logf("period %d: no parity mutants", q.P)
					continue
				}
				mq := &model{b: b, cfg: base(nil, nil)}
				ph := phases(mq, q)
				for k, name := range []string{"even", "odd"} {
					if len(ph[k]) == 0 {
						t.Errorf("no quiet world only %s units have", name)
						continue
					}
					run := func(wins, opWs []window) string {
						pc := base(wins, opWs)
						pc.plant, pc.first = parityPlant(mq, ph[k]), true
						r := search(pc)
						for _, v := range r.viol {
							return v.msg
						}
						if !r.complete {
							t.Fatalf("a %s-mutant search did not complete (%s)", name, r.stopped)
						}
						return ""
					}
					if v := run(R, nil); !strings.HasPrefix(v, "PLANT") {
						if c.any {
							t.Errorf("L=%d: R does not find the %s mutant (%q)", L, name, v)
						} else {
							t.Logf("L=%d: the %s mutant is not visible in R (%q): no fault strikes from that phase", L, name, v)
						}
						continue
					}
					var by []string
					for _, p := range parts {
						if v := run(p.wins, p.opWs); v != "" {
							by = append(by, p.name)
						}
					}
					t.Logf("L=%d: the %s mutant (%d phase worlds) found by %v", L, name, len(ph[k]), by)
					want := fmt.Sprintf("first-at=%d", L-q.P+(L-q.P+k)%2) // the sibling of parity k
					if !slices.Equal(by, []string{want}) {
						t.Errorf("L=%d: the %s mutant found by %v, want %s alone", L, name, by, want)
					}
				}
			}
		})
	}
}

// TestRepetitionPrecheck: the sweep's check of the premises for a pass,
// on one pair (each of its configs to level 5) and a pair it leaves out.
func TestRepetitionPrecheck(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	ps := [][2]fault{{fPatNo, fRestore}, {fWallStep, fPatNo}}
	key := func(p [2]fault) string { return pairName(p) + "/K0/G1" }
	lines, err := repetitionPrecheck(ps, 0, 1, 2, key)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range lines {
		t.Log(l)
	}
	// patroni-no+store-restore's job, its 2 node splits, 4 order splits
	// and 4 short horizons; none of wall-step+patroni-no's.
	if !strings.Contains(lines[0], "for the 11 configs of 2 pairs") {
		t.Errorf("want the 11 configs of patroni-no+store-restore, not wall-step's: %s", lines[0])
	}
	if lines, err := repetitionPrecheck(ps, 1, 0, 2, key); err != nil || len(lines) != 1 || !strings.Contains(lines[0], "does not apply") {
		t.Errorf("K1G0: %v %v", lines, err)
	}
}

// TestRepetitionPrecheckCache: cachedPrecheck checks once, then trusts its
// file and names it; another test binary, pass (K, G), pair list, pair
// order or pair key, the value-compare assert switch, a file without a key
// (as before the cache) or with a cut one, and a binary that cannot be read
// all check again; a failed check returns its error and writes nothing. And
// with the real check, on one pair: the trusted lines are the checked ones.
func TestRepetitionPrecheckCache(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "repetition-K0G1-x.txt")
	calls, fail := 0, false
	check := func(ps [][2]fault, moves, ops, workers int, key func([2]fault) string) ([]string, error) {
		calls++
		if fail {
			return nil, fmt.Errorf("planted: a premise does not hold")
		}
		return []string{fmt.Sprintf("check %d: %d pairs, K%d G%d", calls, len(ps), moves, ops), "quiet period 1 from unit 2"}, nil
	}
	ps := [][2]fault{{fPatNo, fRestore}, {fCrash, fPatNo}}
	key := func(p [2]fault) string { return pairName(p) + "/K0/G1" }
	run := func(what, bin string, ps [][2]fault, moves, ops int, key func([2]fault) string, wantCheck bool, want string) []string {
		t.Helper()
		before := calls
		lines, note, err := cachedPrecheck(file, bin, ps, moves, ops, 2, key, check)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if checked := calls > before; checked != wantCheck {
			t.Errorf("%s: checked %v, want %v (%s)", what, checked, wantCheck, note)
		}
		if !strings.Contains(note, want) {
			t.Errorf("%s: the note %q does not say %q", what, note, want)
		}
		t.Logf("%s: %s", what, note)
		return lines
	}
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	l1 := run("first", a, ps, 0, 1, key, true, "no earlier check")
	l2 := run("again", a, ps, 0, 1, key, false, "trusted "+file)
	if !slices.Equal(l1, l2) {
		t.Errorf("the trusted lines %q are not the checked ones %q", l2, l1)
	}
	run("another test binary", b, ps, 0, 1, key, true, "key is another")
	run("the first binary again", a, ps, 0, 1, key, true, "key is another")
	run("again", a, ps, 0, 1, key, false, "trusted")
	run("a pair fewer", a, ps[:1], 0, 1, key, true, "key is another")
	run("both pairs", a, ps, 0, 1, key, true, "key is another")
	run("the pairs in another order", a, [][2]fault{ps[1], ps[0]}, 0, 1, key, true, "key is another")
	run("both pairs", a, ps, 0, 1, key, true, "key is another")
	run("another pair key", a, ps, 0, 1, func(p [2]fault) string { return pairName(p) + "/K0/G1/x" }, true, "key is another")
	run("K0 G2", a, ps, 0, 2, key, true, "key is another")
	run("K0 G1", a, ps, 0, 1, key, true, "key is another")
	t.Setenv("SYNHA_MODEL_VALUECMP_ASSERT", "1")
	run("value-compare asserts on", a, ps, 0, 1, key, true, "key is another")
	t.Setenv("SYNHA_MODEL_VALUECMP_ASSERT", "")
	run("asserts off", a, ps, 0, 1, key, true, "key is another")
	run("again", a, ps, 0, 1, key, false, "trusted")
	for _, c := range []struct{ body, want string }{
		{"the repetition rule's premises hold for the 11 configs of 2 pairs\n", "has no key"},
		{"# " + precheckCacheTag + "\nquiet period 1 from unit 2\n", "has no key"},
		{"# " + precheckCacheTag + " \nquiet period 1 from unit 2\n", "key is another"},
		{"# " + precheckCacheTag + " " + strings.Repeat("0", 64) + "\n", "key is another"},
		{"", "has no key"},
		{"# " + precheckCacheTag + " " + func() string { k, _ := precheckCacheKey(a, ps, 0, 1, key); return k }() + " cut\n", "no lines after its key"},
	} {
		if err := os.WriteFile(file, []byte(c.body), 0o644); err != nil {
			t.Fatal(err)
		}
		run(fmt.Sprintf("a file %q", c.body), a, ps, 0, 1, key, true, c.want)
	}
	run("the binary cannot be read", "", ps, 0, 1, key, true, "could not be read")
	run("readable again", a, ps, 0, 1, key, true, "has no key")
	run("again", a, ps, 0, 1, key, false, "trusted")
	// A failed check: its error, and the file as it was.
	was, _ := os.ReadFile(file)
	fail = true
	if _, _, err := cachedPrecheck(file, b, ps, 0, 1, 2, key, check); err == nil || !strings.Contains(err.Error(), "planted") {
		t.Errorf("a failed check: error %v", err)
	}
	if now, _ := os.ReadFile(file); string(now) != string(was) {
		t.Errorf("a failed check changed the file:\n%s", now)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if _, _, err := cachedPrecheck(file, a, ps, 0, 1, 2, key, check); err == nil {
		t.Errorf("a failed check without a file: no error")
	}
	if _, err := os.Stat(file); !os.IsNotExist(err) {
		t.Errorf("a failed check wrote %s (%v)", file, err)
	}
	fail = false
	if ls, _ := filepath.Glob(filepath.Join(dir, "*.tmp")); len(ls) != 0 {
		t.Errorf("left behind: %v", ls)
	}

	// The test binary's hash, and the real check on one pair.
	h1, err1 := testBinarySHA256()
	h2, err2 := testBinarySHA256()
	if err1 != nil || err2 != nil || len(h1) != 64 || h1 != h2 {
		t.Fatalf("the test binary's sha256: %q %v, %q %v", h1, err1, h2, err2)
	}
	t.Logf("the test binary's sha256: %s", h1)
	if testing.Short() {
		return
	}
	file = filepath.Join(dir, "repetition-real.txt")
	ps = ps[:1]
	start := time.Now()
	l1, n1, err := cachedPrecheck(file, h1, ps, 0, 1, 2, key, repetitionPrecheck)
	t1 := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	start = time.Now()
	l2, n2, err := cachedPrecheck(file, h1, ps, 0, 1, 2, key, repetitionPrecheck)
	t2 := time.Since(start)
	if err != nil || !slices.Equal(l1, l2) || !strings.Contains(n2, "trusted "+file) || !strings.Contains(l1[0], "11 configs of 1 pairs") {
		t.Errorf("the real check: %v\n  checked %q: %q\n  trusted %q: %q", err, n1, l1, n2, l2)
	}
	t.Logf("the real check on %s: checked in %s, trusted in %s:\n  %s\n  %s", pairName(ps[0]), t1.Round(time.Millisecond),
		t2.Round(time.Millisecond), n2, strings.Join(l2, "\n  "))
}
