package serve_test

// The sweep's time splits (levels 6 to 9 of model_sweep_test.go): a search
// is split by the unit in which its first fault strikes, and under a window
// of the first fault, by the unit of the second; level 8 splits a first
// fault's rest window again under a second-fault window; level 9 splits a
// pass with operator commands by the unit of the first command, and under
// one unit for it, by the unit of the second. They cost no memory.
//
// Why they are exact. A split only takes transitions out: a fault that would
// make the count base+1 outside its window (config.windows, model.can; every
// fault transition is guarded by can or canOn). It changes no successor of a
// transition it keeps, nor anything the reductions decide by: the ample set
// (localDue, ownGlobal) and time's advance (advanceOK) look at the state
// alone, never at which faults are allowed; the checks look at the states
// and transitions; the liveness check runs on its own fault-free model. So a
// sub-job's reduced graph is the unsplit search's reduced graph with some
// fault edges taken out. Each path of the unsplit graph from the root keeps
// all its edges in the sub-job whose window holds the unit of its fault
// number base+1, and a path on which that fault never strikes keeps them in
// every sub-job; the windows of one split cover every unit from the first
// at which that fault can strike (unit 0 at a fresh root; for the second
// fault, the first fault's window's first unit), with no gap. So no
// behaviour is dropped, and a sub-job adds none (it only takes edges out).
//
// The sub-jobs merge states by their own encoding, so that must hold what
// the guard depends on. The unsplit encoding is exact for everything else
// (time is encoded relative to now, the encoding does not change when the
// whole world is shifted in time). The guard depends on now only while the
// fault count is the window's base; then the encoding holds the units until
// the window opens (lo-T, at least 0) and until it closes (hi-T, at least
// -1), which fix the guard now and at every later unit, since time moves one
// unit per advance. These counters are exact, never capped by the horizon
// H, so the shorter horizons' arguments (levels 3 and 5) still hold; once the fault
// has struck, the window plays no part and nothing more is encoded. Node
// symmetry stays exact: the guard treats the nodes alike.
//
// So the sub-jobs together reach exactly the unsplit search's states and
// run every check on each; a violation the unsplit search can reach, some
// sub-job reaches. A nested split (level 7) is the same argument applied to
// a sub-job's graph with base 1, and level 8 the same again with base 0 or 1
// on a sub-job's graph that has both windows (the window it does not split
// is kept, so it takes out the same edges in every sub-job).
//
// Level 9 is the same argument for the operator command
// (config.opWindows): its one transition is guarded by opInWindows besides
// the command count, the reductions and the checks never look at which
// commands are allowed (the healthy model of the liveness check has none),
// and while the command count is a window's base the encoding holds the
// same two exact counters. The command windows of one split cover every
// unit from the first at which that command can be given (unit 0 under the
// time windows, which do not constrain commands; for the second, the
// first's window's first unit), with no gap; the fault windows are kept, so
// they take out the same edges in every sub-job. The guard treats the nodes
// alike, so node symmetry stays exact.
//
// TestModelSplitCrossCheck tests that claim: on searches small enough to
// complete, the states the sub-jobs reach are the unsplit search's, for
// single, re-split and nested windows, of faults and of commands; and the
// sub-jobs find each planted mutant the unsplit search finds, with the same
// kind of violation (release-doubt-as-notsent/resume-searched is the mutant
// with a command searched).
//
// The states are compared by the unsplit search's encoding with the short
// horizon (bounds.shortHorizon), not by its own. With a wall step the set of
// encodings a search reaches depends on which of two merged states it
// explores (found 2026-12-11: wall-step/F1/G1 unsplit, 4 workers against 1,
// 9 and in another run 135 of 8.2M encodings on each side): the horizon
// merges stored wall times more than H units old, a backward step brings
// them within H again, and the two representatives' successors then encode
// differently, though they behave alike (bounds.wallHorizon's argument).
// With one step such states differ only in wall times more than H - 7 old,
// past the short horizon, so the coarser key merges them, while a window that
// dropped or added behaviour shows (deadRule, model_horizon_test.go, is the
// key that is exact about which values no decision reads). The exact encodings' differences are logged; with
// SYNHA_MODEL_SPLITCHECK_NOISE=1 the unsplit search is run again with one
// worker to show how far they differ between two orders of one search.
//
// Opt in: SYNHA_MODEL_SPLITCHECK=1 (_WORKERS default 2, _SECONDS a search's
// limit, _SMALL a subset of the small searches by name, _SHAPES only the
// shapes whose name contains it, _MUTATIONS=0 to skip them).

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// timeSplits are the windows of one time split for the fault that makes the
// count base+1, from unit lo on: one window per unit for n units, then one
// for the rest.
func timeSplits(base, lo, n int) []window {
	var out []window
	for k := range n {
		out = append(out, window{base: base, lo: lo + k, hi: lo + k})
	}
	return append(out, window{base: base, lo: lo + n, hi: -1})
}

// keySet collects the keys of the states a search reaches under two
// models' encodings: exact (the unsplit search's) and coarse (the same
// with the short horizon). Sharded by key, so that workers rarely wait.
type keySet struct {
	exact, coarse keyShards
}

const nKeyShards = 64

type keyShards [nKeyShards]struct {
	mu   sync.Mutex
	keys map[uint64]struct{}
}

func (s *keyShards) add(k uint64) {
	sh := &s[k%nKeyShards]
	sh.mu.Lock()
	sh.keys[k] = struct{}{}
	sh.mu.Unlock()
}

// set is every key (after the searches).
func (s *keyShards) set() map[uint64]struct{} {
	out := map[uint64]struct{}{}
	for i := range s {
		for k := range s[i].keys {
			out[k] = struct{}{}
		}
	}
	return out
}

func newKeySet() *keySet {
	k := &keySet{}
	for i := range nKeyShards {
		k.exact[i].keys = map[uint64]struct{}{}
		k.coarse[i].keys = map[uint64]struct{}{}
	}
	return k
}

func (k *keySet) hook(exact, coarse *model) func(w *world) {
	return func(w *world) {
		k.exact.add(exact.key(w))
		k.coarse.add(coarse.key(w))
	}
}

// setDiff: how many of a's keys b lacks, and of b's a lacks.
func setDiff(a, b map[uint64]struct{}) (int, int) {
	onlyA, onlyB := 0, 0
	for k := range a {
		if _, ok := b[k]; !ok {
			onlyA++
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			onlyB++
		}
	}
	return onlyA, onlyB
}

// opShapes are the operator-command window sets the cross-check tries (level
// 9's shapes), from a root at unit T0 with o0 commands given, g more to
// come: the next command by unit (n units, then the rest); before a unit N
// in two windows (one of them a unit), then by unit, then the rest; the
// rest split again; with two commands to come, the second by unit under
// each window of the first.
func opShapes(T0, o0, g int) map[string][][]window {
	one := func(n int) [][]window {
		var out [][]window
		for _, w := range timeSplits(o0, T0, n) {
			out = append(out, []window{w})
		}
		return out
	}
	before := func(N, n int) [][]window {
		out := [][]window{{{base: o0, lo: T0, hi: N - 2}}, {{base: o0, lo: N - 1, hi: N - 1}}}
		for _, w := range timeSplits(o0, N, n) {
			out = append(out, []window{w})
		}
		return out
	}
	resplit := func(n int) [][]window {
		var out [][]window
		for _, w := range timeSplits(o0, T0, n) {
			if w.hi >= 0 {
				out = append(out, []window{w})
				continue
			}
			for _, r := range timeSplits(o0, w.lo, n) {
				out = append(out, []window{r})
			}
		}
		return out
	}
	m := map[string][][]window{
		"command by unit, 10 units then the rest":        one(10),
		"command before N as two windows, 3 units, rest": before(T0+3, 3),
		"command, the rest split again (2+2+1)":          resplit(2),
	}
	if g >= 2 {
		var out [][]window
		for _, w := range timeSplits(o0, T0, 2) {
			for _, s := range timeSplits(o0+1, w.lo, 2) {
				out = append(out, []window{w, s})
			}
		}
		m["second command under each first window (3x3)"] = out
	}
	return m
}

// splitShapes are the window sets the cross-check tries, each a list of
// sub-jobs, from a root at unit T0 with f0 faults: the first fault by unit
// (n units, then the rest); the rest split again; the second fault by unit
// under each first-fault window (level 7's shape, also under the rest); and
// that with level 8's splits.
func splitShapes(T0, f0 int) map[string][][]window {
	one := func(n int) [][]window {
		var out [][]window
		for _, w := range timeSplits(f0, T0, n) {
			out = append(out, []window{w})
		}
		return out
	}
	resplit := func(n int) [][]window {
		var out [][]window
		for _, w := range timeSplits(f0, T0, n) {
			if w.hi >= 0 {
				out = append(out, []window{w})
				continue
			}
			for _, r := range timeSplits(f0, w.lo, n) {
				out = append(out, []window{r})
			}
		}
		return out
	}
	nested := func(n int) [][]window {
		var out [][]window
		for _, w := range timeSplits(f0, T0, n) {
			for _, s := range timeSplits(f0+1, w.lo, n) {
				out = append(out, []window{w, s})
			}
		}
		return out
	}
	// late: level 8's shape on nested(n): under the first fault's rest, a
	// second-fault window of one unit splits the first fault's rest by unit
	// again (that window kept); under a first window of one unit, the second
	// fault's rest is split again.
	late := func(n int) [][]window {
		var out [][]window
		for _, w := range timeSplits(f0, T0, n) {
			for _, s := range timeSplits(f0+1, w.lo, n) {
				switch {
				case w.hi < 0 && s.hi >= 0:
					for _, r := range timeSplits(f0, w.lo, n) {
						out = append(out, []window{s, r})
					}
				case w.hi >= 0 && s.hi < 0:
					for _, r := range timeSplits(f0+1, s.lo, n) {
						out = append(out, []window{w, r})
					}
				default:
					out = append(out, []window{w, s})
				}
			}
		}
		return out
	}
	return map[string][][]window{
		"first fault, 10 units then the rest":        one(10),
		"first fault, the rest split again (2+2+1)":  resplit(2),
		"second fault under each first window (3x3)": nested(2),
		"late: level 8 under the 3x3 (17 sub-jobs)":  late(2),
	}
}

func TestModelSplitCrossCheck(t *testing.T) {
	if os.Getenv("SYNHA_MODEL_SPLITCHECK") == "" {
		t.Skip("opt in with SYNHA_MODEL_SPLITCHECK=1")
	}
	workers := envInt("SYNHA_MODEL_SPLITCHECK_WORKERS", 2)
	timeout := time.Duration(envInt("SYNHA_MODEL_SPLITCHECK_SECONDS", 120)) * time.Second
	shapeNames := func(m map[string][][]window) []string {
		var ks []string
		for k := range m {
			if f := os.Getenv("SYNHA_MODEL_SPLITCHECK_SHAPES"); f != "" && !strings.Contains(k, f) {
				continue
			}
			ks = append(ks, k)
		}
		slices.Sort(ks)
		return ks
	}

	// 1. State coverage on small searches from a fresh cluster.
	type small struct {
		name    string
		faults  uint32
		F, K, G int
		caps    bool
	}
	smalls := []small{
		{"commands/F0/G2", 0, 0, 0, 2, false},
		{"crash/F1/G2", menu(fCrash), 1, 0, 2, false},
		{"write-refused/F1/G2", menu(fWriteRefused), 1, 0, 2, false},
		{"wall-step/F1/G1", menu(fWallStep), 1, 0, 1, false},
		{"wall-step+write-refused/F2/G0", menu(fWallStep, fWriteRefused), 2, 0, 0, true},
		{"crash+write-refused/F2/G0", menu(fCrash, fWriteRefused), 2, 0, 0, true},
		{"store-restore+write-refused/F2/G0", menu(fRestore, fWriteRefused), 2, 0, 0, true},
		{"token-fail+patroni-hung/F2/K1/G0", menu(fTokenFail, fPatHung), 2, 1, 0, true},
	}
	if s := os.Getenv("SYNHA_MODEL_SPLITCHECK_SMALL"); s != "" {
		var keep []small
		for _, c := range smalls {
			if strings.Contains(","+s+",", ","+c.name+",") {
				keep = append(keep, c)
			}
		}
		smalls = keep
	}
	for _, c := range smalls {
		t.Run("states/"+c.name, func(t *testing.T) {
			base := func() *config {
				cfg := &config{name: c.name, b: scaled, faults: c.faults, F: c.F, K: c.K, G: c.G, mk: newPlain,
					liveness: true, tableBits: 24, workers: workers, timeout: timeout, masks: masks()}
				if c.caps {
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
			ucfg := base()
			mu := &model{b: ucfg.b, cfg: ucfg}
			cb := ucfg.b
			cb.H = cb.shortHorizon()
			mc := &model{b: cb, cfg: ucfg}
			wholeKS := newKeySet()
			ucfg.onState = wholeKS.hook(mu, mc)
			rep := search(ucfg)
			if !rep.complete {
				t.Skipf("the unsplit search did not complete (%s, %d states)", rep.stopped, rep.states)
			}
			if len(rep.viol) > 0 {
				t.Fatalf("the unsplit search found violations: %v", rep.viol)
			}
			whole := struct{ exact, coarse map[uint64]struct{} }{wholeKS.exact.set(), wholeKS.coarse.set()}
			wholeKS = nil
			t.Logf("unsplit: %d states, %d exact keys, %d coarse keys, max T %d", rep.states, len(whole.exact),
				len(whole.coarse), rep.maxT)
			if os.Getenv("SYNHA_MODEL_SPLITCHECK_NOISE") != "" {
				again := newKeySet()
				c1 := base()
				c1.workers = 1
				c1.onState = again.hook(mu, mc)
				if r := search(c1); !r.complete {
					t.Fatalf("the unsplit search with 1 worker did not complete (%s)", r.stopped)
				}
				ea, eb := setDiff(whole.exact, again.exact.set())
				ca, cb := setDiff(whole.coarse, again.coarse.set())
				t.Logf("unsplit, %d workers against 1: exact keys differ %d/%d, coarse keys %d/%d", workers, ea, eb, ca, cb)
				if ca != 0 || cb != 0 {
					t.Errorf("the coarse keys of one search depend on its order: %d/%d", ca, cb)
				}
			}
			shapes := map[string][][]window{}
			if c.F > 0 {
				shapes = splitShapes(0, 0)
			}
			opWins := map[string]bool{}
			if c.G > 0 {
				for name, ws := range opShapes(0, 0, c.G) {
					shapes[name] = ws
					opWins[name] = true
				}
			}
			for _, name := range shapeNames(shapes) {
				union := newKeySet()
				var sum int64
				for _, ws := range shapes[name] {
					s := base()
					if opWins[name] {
						s.opWindows = ws
					} else {
						s.windows = ws
					}
					s.onState = union.hook(mu, mc)
					r := search(s)
					if !r.complete {
						t.Fatalf("%s: sub-job %v did not complete (%s)", name, ws, r.stopped)
					}
					if len(r.viol) > 0 {
						t.Errorf("%s: sub-job %v found violations the unsplit search did not: %v", name, ws, r.viol)
					}
					sum += r.states
				}
				ux, uc := union.exact.set(), union.coarse.set()
				em, ee := setDiff(whole.exact, ux)
				missing, extra := setDiff(whole.coarse, uc)
				t.Logf("%s: %d sub-jobs, %d states in all; coarse keys %d, missing %d, extra %d; exact keys %d, missing %d, extra %d",
					name, len(shapes[name]), sum, len(uc), missing, extra, len(ux), em, ee)
				if missing != 0 || extra != 0 {
					t.Errorf("%s: the sub-jobs' states differ from the unsplit search's: %d missing, %d extra",
						name, missing, extra)
				}
			}
		})
	}

	// 2. Planted mutations: the sub-jobs of each shape (from the mutant's
	// root) find each mutant the unsplit search finds, with the same kind
	// of violation.
	if os.Getenv("SYNHA_MODEL_SPLITCHECK_MUTATIONS") == "0" {
		return
	}
	kind := func(v string) string {
		if i := strings.IndexByte(v, ':'); i > 0 {
			return v[:i]
		}
		return v
	}
	n := 0
	for _, tc := range mutationCases() {
		if tc.safe {
			continue
		}
		n++
		t.Run("mutation/"+tc.name(), func(t *testing.T) {
			plain, root := mutationSearch(t, tc, workers, timeout, nil)
			if root == nil {
				t.Skipf("found by the script: %s", plain)
			}
			if plain == "" {
				t.Fatalf("the unsplit search found nothing")
			}
			if tc.F == 0 && tc.G == 0 {
				t.Skipf("no fault or command searched (%s found without one)", kind(plain))
			}
			shapes := map[string][][]window{}
			if tc.F > 0 {
				shapes = splitShapes(root.T, root.faults)
			}
			opWins := map[string]bool{}
			if tc.G > 0 {
				for name, ws := range opShapes(root.T, root.ops, tc.G) {
					shapes[name] = ws
					opWins[name] = true
				}
			}
			for _, name := range shapeNames(shapes) {
				var got []string
				found := false
				for _, ws := range shapes[name] {
					v, _ := mutationSearch(t, tc, workers, timeout, func(c *config) {
						if opWins[name] {
							c.opWindows = ws
						} else {
							c.windows = ws
						}
					})
					if v == "" {
						continue
					}
					got = append(got, kind(v))
					if kind(v) == kind(plain) {
						found = true
						break
					}
				}
				if found {
					t.Logf("%s: %s found by a sub-job", name, kind(plain))
				} else {
					t.Errorf("%s: unsplit %q; the %d sub-jobs found %v", name, kind(plain), len(shapes[name]), got)
				}
			}
		})
	}
	t.Logf("%d planted mutants tried", n)
}

// mutationSearch is runMutation with a change to the search's config; it
// returns the violation found ("" none) and the root (nil: the script
// found it).
func mutationSearch(t *testing.T, tc mutationCase, workers int, timeout time.Duration, mod func(*config)) (string, *world) {
	t.Helper()
	s := newScript(t, scaled, tc.root)
	s.md.cfg.mk, s.calm.cfg.mk, s.expect = mutation(tc.kind), mutation(tc.kind), "*"
	// As in runMutation: store-revision-only plants the store, not the
	// machine.
	revOnly := tc.kind == "store-revision-only"
	s.md.cfg.revOnly, s.calm.cfg.revOnly = revOnly, revOnly
	for i := range s.w.n {
		if s.w.n[i].alive {
			s.w.n[i].m = s.md.wrap(s.w.n[i].m)
		}
	}
	if tc.prefix != nil {
		tc.prefix(s)
	}
	if s.got != "" {
		return s.got, nil
	}
	root := s.w.clone()
	root.tags, root.viol, root.steps = nil, "", 0
	cfg := &config{name: "mutation " + tc.kind, b: scaled, faults: tc.faults, F: root.faults + tc.F, K: root.moves + tc.K,
		G: root.ops + tc.G, mk: mutation(tc.kind), revOnly: revOnly, first: true, liveness: true, tableBits: 23, workers: workers,
		timeout: timeout, masks: masks()}
	cfg.roots = []*world{root}
	if mod != nil {
		mod(cfg)
	}
	rep := search(cfg)
	for _, v := range rep.viol {
		return v.msg, root
	}
	return "", root
}

// TestSweepRefineLevels: the sweep's refinement tree to level 8, time
// splits included: the chain of first jobs for a few pair shapes, the
// windows the time splits set, and that no key repeats (level 9:
// TestSweepOpSplitsPartition).
func TestSweepRefineLevels(t *testing.T) {
	units := func(name string, lo, n int) string {
		var ks []string
		for k := range n {
			ks = append(ks, fmt.Sprintf("%s=%d", name, lo+k))
		}
		return strings.Join(append(ks, fmt.Sprintf("%s=%d+", name, lo+n)), " ")
	}
	// chain follows the job named by pick at each step (its last part).
	chain := func(p [2]fault, moves, ops int, pick []string) []string {
		j := pairJob(p, fmt.Sprintf("p/K%d/G%d", moves, ops))
		var out []string
		for i := 0; ; i++ {
			kids := refine(j, moves, levelLate)
			if len(kids) == 0 {
				return out
			}
			if i == 40 {
				t.Fatalf("%v: a chain of 40 refinements does not end: %s", p, j.key)
			}
			var ks []string
			next := kids[0]
			for _, k := range kids {
				part := strings.TrimPrefix(k.key, j.key+"/")
				ks = append(ks, part)
				if i < len(pick) && part == pick[i] {
					next = k
				}
			}
			out = append(out, fmt.Sprintf("%d:%s", kids[0].level, strings.Join(ks, " ")))
			j = next
		}
	}
	ws := [2]fault{fWallStep, fWriteRefused}
	sr := [2]fault{fRestore, fWriteRefused}
	whKey := fmt.Sprintf("H=%d", sweepWallH)
	wh := "5:" + whKey
	for _, c := range []struct {
		name       string
		p          [2]fault
		moves, ops int
		pick       []string
		want       []string
	}{
		{"wall-step K0G2, first unit", ws, 0, 2, nil, []string{
			"1:split=aa split=ab split=ba split=bb", "2:first=wall-step first=write-refused", wh,
			"6:" + units("first-at", 0, 16), "7:" + units("second-at", 0, 16)}},
		{"wall-step K0G2, rest", ws, 0, 2, []string{"split=aa", "first=write-refused", whKey, "first-at=16+", "first-at=32+",
			"first-at=48+", "first-at=64+", "second-at=80+"}, []string{
			"1:split=aa split=ab split=ba split=bb", "2:first=wall-step first=write-refused", wh,
			"6:" + units("first-at", 0, 16), "6:" + units("first-at", 16, 16), "6:" + units("first-at", 32, 16),
			"6:" + units("first-at", 48, 16), "7:" + units("second-at", 64, 16),
			"8:" + units("first-at", 64, 16), "8:" + units("second-at", 80, 16)}},
		{"wall-step K0G2, second rest", ws, 0, 2, []string{"split=aa", "first=write-refused", whKey, "first-at=3",
			"second-at=19+", "second-at=35+", "second-at=51+", "second-at=67+"}, []string{
			"1:split=aa split=ab split=ba split=bb", "2:first=wall-step first=write-refused", wh,
			"6:" + units("first-at", 0, 16), "7:" + units("second-at", 3, 16), "7:" + units("second-at", 19, 16),
			"7:" + units("second-at", 35, 16), "7:" + units("second-at", 51, 16), "8:" + units("second-at", 67, 16)}},
		{"wall-step K0G2, late rests to the end", ws, 0, 2, []string{"split=aa", "first=write-refused", whKey, "first-at=16+",
			"first-at=32+", "first-at=48+", "first-at=64+", "second-at=66", "first-at=80+", "first-at=96+", "first-at=112+",
			"first-at=128+"}, []string{
			"1:split=aa split=ab split=ba split=bb", "2:first=wall-step first=write-refused", wh,
			"6:" + units("first-at", 0, 16), "6:" + units("first-at", 16, 16), "6:" + units("first-at", 32, 16),
			"6:" + units("first-at", 48, 16), "7:" + units("second-at", 64, 16), "8:" + units("first-at", 64, 16),
			"8:" + units("first-at", 80, 16), "8:" + units("first-at", 96, 16), "8:" + units("first-at", 112, 16)}},
		{"store-restore K0G2", sr, 0, 2, []string{"split=a", "first=store-restore"}, []string{
			"1:split=a split=b", "2:first=store-restore first=write-refused",
			fmt.Sprintf("3:H=%d", scaled.shortHorizon()), "6:" + units("first-at", 0, 16), "7:" + units("second-at", 0, 16)}},
		{"wall-step K1G0", ws, 1, 0, nil, []string{
			"1:split=aa split=ab split=ba split=bb", "2:first=wall-step first=write-refused",
			"4:move-after=0 move-after=1 move-after=2", wh, "6:" + units("first-at", 0, 16), "7:" + units("second-at", 0, 16)}},
	} {
		got := chain(c.p, c.moves, c.ops, c.pick)
		if !slices.Equal(got, c.want) {
			t.Errorf("%s:\n got %q\nwant %q", c.name, got, c.want)
		}
	}

	// The windows the time splits set, and unique keys over a deep tree.
	j := pairJob(ws, "p/K0/G2")
	seen := map[string]bool{}
	var walk func(j sweepJob, depth int)
	walk = func(j sweepJob, depth int) {
		if seen[j.key] {
			t.Fatalf("key %s twice", j.key)
		}
		seen[j.key] = true
		for _, w := range j.wins {
			if w.hi >= 0 && w.hi != w.lo || w.base < 0 || w.base > 1 {
				t.Fatalf("%s: window %+v", j.key, w)
			}
		}
		if depth == 0 {
			return
		}
		for _, k := range refine(j, 0, sweepLevels) {
			walk(k, depth-1)
		}
	}
	walk(j, 5)
	t.Logf("%d jobs in the tree to depth 5, no key twice", len(seen))
	check := func(key string, want []window) {
		t.Helper()
		var k sweepJob
		var find func(j sweepJob, depth int) bool
		find = func(j sweepJob, depth int) bool {
			if j.key == key {
				k = j
				return true
			}
			if depth == 0 || !strings.HasPrefix(key, j.key+"/") {
				return false
			}
			for _, c := range refine(j, 0, sweepLevels) {
				if find(c, depth-1) {
					return true
				}
			}
			return false
		}
		if !find(j, 16) {
			t.Fatalf("no job %s", key)
		}
		if !slices.Equal(k.wins, want) {
			t.Errorf("%s: windows %+v, want %+v", key, k.wins, want)
		}
	}
	pre := "p/K0/G2/split=aa/first=write-refused/" + whKey
	for _, k := range refine(pairJob(ws, "p/K0/G2"), 0, 4) {
		for _, k2 := range refine(k, 0, 4) {
			if kids := refine(k2, 0, 4); len(kids) > 0 {
				t.Errorf("SYNHA_MODEL_SWEEP_LEVELS=4: %s still splits into %s ...", k2.key, kids[0].key)
			}
		}
	}
	check(pre+"/first-at=5", []window{{0, 5, 5}})
	check(pre+"/first-at=16+", []window{{0, 16, -1}})
	check(pre+"/first-at=16+/first-at=20", []window{{0, 20, 20}})
	check(pre+"/first-at=16+/first-at=32+", []window{{0, 32, -1}})
	check(pre+"/first-at=5/second-at=7", []window{{0, 5, 5}, {1, 7, 7}})
	check(pre+"/first-at=5/second-at=21+", []window{{0, 5, 5}, {1, 21, -1}})
	check(pre+"/first-at=5/second-at=21+/second-at=30", []window{{0, 5, 5}, {1, 30, 30}})
	// Level 8: the second fault's window is kept, the first's split again.
	late := pre + "/first-at=16+/first-at=32+/first-at=48+/first-at=64+"
	check(late+"/second-at=66/first-at=65", []window{{1, 66, 66}, {0, 65, 65}})
	check(late+"/second-at=66/first-at=80+", []window{{1, 66, 66}, {0, 80, -1}})
	check(late+"/second-at=80+/first-at=70/second-at=96+", []window{{0, 70, 70}, {1, 96, -1}})
	check(pre+"/first-at=5/second-at=21+/second-at=37+/second-at=53+/second-at=69+/second-at=85+",
		[]window{{0, 5, 5}, {1, 85, -1}})
}

// eqPtr: both nil, or both set to equal values.
func eqPtr[T comparable](a, b *T) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

// sameRest: a and b are alike but for key, level and windows.
func sameRest(a, b sweepJob) bool {
	return eqPtr(a.nodeCaps, b.nodeCaps) && eqPtr(a.after, b.after) && eqPtr(a.moveAt, b.moveAt) && a.h == b.h &&
		a.pair == b.pair
}

// TestSweepTimeSplitsPartition: the time splits (levels 6 to 8) partition
// their job, levels 1 to 7 are as they were before level 8, and the
// refinement tree ends. Over the whole tree of two pairs (patroni-no+
// store-restore K1G0, the pair of the leaf level 8 was made for, and
// wall-step+write-refused K0G2), for every job:
//
//   - the refinements up to level 7 are the same jobs (keys, levels,
//     windows) with level 8 as without it, so no key changes its meaning
//     and no recorded row is run again; level 8 refines only jobs that
//     levels 6 and 7 leave whole, and keys never repeat;
//   - a split by time changes one fault's window (base k) and nothing else
//     (the other window, node caps, order, horizon, move split are the
//     job's), and for every unit x below a bound past every window's
//     bounds, exactly one sub-job's window admits x when the job's does,
//     none when it does not, by window.in (the model's own guard); past the
//     bound, exactly one sub-job, a rest window, admits every unit. The
//     second fault's units are those from the first fault's window's first
//     unit on (it cannot strike earlier). With the job's other window kept,
//     that is: each trace in which the fault of base k strikes is in exactly
//     one sub-job, a trace in which it never strikes in all of them;
//   - for every split with a window at or past timeUnitsMax, the same on
//     the traces themselves: every (first unit, second unit) pair, with
//     "never" for each, against both windows at once;
//   - every level-8 split lowers phi, the sum over the job's rest windows
//     below timeUnitsLate of the 16-unit rounds left to timeUnitsLate, by
//     at least 1 (phi is at most 8 when level 8 begins, so a chain of level-8
//     splits is at most 8 long; the walk also fails at once on a longer one);
//   - every leaf has one unit for each fault, or a rest window from
//     timeUnitsLate on that cannot be split (the first fault's, or the
//     second's under one first unit): such a leaf is open if it does not
//     complete (TestSweepLateLeafOpen).
//
// The tree is walked to level 8; with level 9 every job is refined as
// without it, but for leaves of a pass with operator commands, which level 9
// splits by the commands' units (TestSweepOpSplitsPartition).
func TestSweepTimeSplitsPartition(t *testing.T) {
	phi := func(j sweepJob) int {
		n := 0
		for _, w := range j.wins {
			if w.hi < 0 && w.lo < timeUnitsLate {
				n += (timeUnitsLate - w.lo + timeUnits - 1) / timeUnits
			}
		}
		return n
	}
	// units: the units at which the fault of base k may strike under j's
	// windows, as far as they are concerned.
	admits := func(j sweepJob, k, x int) bool {
		if w := j.win(k); w != nil && !w.in(k, x) {
			return false
		}
		if w0 := j.win(0); k == 1 && w0 != nil && x < w0.lo {
			return false
		}
		return true
	}
	// trace: j's windows admit a trace whose first fault strikes at a and
	// second at b (-1: never; b >= a when both strike).
	trace := func(j sweepJob, a, b int) bool {
		return (a < 0 || admits(j, 0, a)) && (b < 0 || admits(j, 1, b))
	}
	same := func(a, b []sweepJob) bool {
		if len(a) != len(b) {
			return false
		}
		for i := range a {
			if a[i].key != b[i].key || a[i].level != b[i].level || !slices.Equal(a[i].wins, b[i].wins) || !sameRest(a[i], b[i]) {
				return false
			}
		}
		return true
	}
	others := func(j sweepJob, k int) []window {
		return slices.DeleteFunc(slices.Clone(j.wins), func(w window) bool { return w.base == k })
	}
	for _, c := range []struct {
		p          [2]fault
		moves, ops int
	}{{[2]fault{fPatNo, fRestore}, 1, 0}, {[2]fault{fWallStep, fWriteRefused}, 0, 2}} {
		root := pairJob(c.p, fmt.Sprintf("%s/K%d/G%d", pairName(c.p), c.moves, c.ops))
		seen, traced := map[string]bool{}, map[string]bool{}
		var jobs, splits, late, late64, twoD, leaves, maxChain int
		var walk func(j sweepJob, chain int)
		walk = func(j sweepJob, chain int) {
			if seen[j.key] {
				t.Fatalf("key %s twice", j.key)
			}
			seen[j.key] = true
			if jobs++; jobs > 1_000_000 {
				t.Fatalf("%s: over %d jobs: the tree does not end", root.key, jobs)
			}
			kids := refine(j, c.moves, levelLate)
			old := refine(j, c.moves, levelSecondAt)
			if len(old) > 0 && !same(old, kids) {
				t.Fatalf("%s: refined differently with level 8: %s ..., before %s ...", j.key, kids[0].key, old[0].key)
			}
			// Level 9 changes no job levels 1 to 8 split, and splits a
			// leaf of theirs only in a pass with commands.
			if all := refine(j, c.moves, sweepLevels); len(kids) > 0 && !same(all, kids) {
				t.Fatalf("%s: refined differently with level 9: %s ...", j.key, all[0].key)
			} else if len(kids) == 0 && len(all) > 0 && (c.ops == 0 || all[0].level != levelOpAt) {
				t.Fatalf("%s: a leaf of levels 1 to 8 split into %s (level %d)", j.key, all[0].key, all[0].level)
			}
			if len(kids) == 0 {
				leaves++
				w0, w1 := j.win(0), j.win(1)
				switch {
				case w0 == nil || w1 == nil:
					t.Fatalf("%s: a leaf without both time windows", j.key)
				case w0.hi >= 0 && w1.hi >= 0:
				case w0.hi < 0 && w0.lo >= timeUnitsLate:
				case w0.hi >= 0 && w1.hi < 0 && w1.lo >= timeUnitsLate:
				default:
					t.Fatalf("%s: a leaf with windows %+v", j.key, j.wins)
				}
				return
			}
			if kids[0].level == levelLate {
				late++
				if len(old) > 0 {
					t.Fatalf("%s: level 8 for a job level 7 splits", j.key)
				}
				// A fixed bound, not one from the constants: it fails
				// fast when level 8 does not end.
				if chain++; chain > 8 {
					t.Fatalf("%s: a chain of %d level-8 splits", j.key, chain)
				}
				maxChain = max(maxChain, chain)
			}
			// Which fault's window the split changes (-1: none), and a
			// bound past every window's bounds.
			k := -1
			lim := 2
			for _, w := range j.wins {
				lim = max(lim, w.lo+2, w.hi+2)
			}
			for _, kid := range kids {
				if !strings.HasPrefix(kid.key, j.key+"/") || strings.Contains(kid.key[len(j.key)+1:], "/") {
					t.Fatalf("%s: sub-job %s is not one step under it", j.key, kid.key)
				}
				for _, w := range kid.wins {
					lim = max(lim, w.lo+2, w.hi+2)
				}
				for b := 0; b <= 1; b++ {
					if w, kw := j.win(b), kid.win(b); (w == nil) != (kw == nil) || w != nil && *w != *kw {
						if k >= 0 && k != b {
							t.Fatalf("%s: sub-jobs change both windows", j.key)
						}
						k = b
					}
				}
			}
			if k < 0 {
				if kids[0].level >= levelFirstAt {
					t.Fatalf("%s: a time split that changes no window", j.key)
				}
				for _, kid := range kids {
					if !slices.Equal(kid.wins, j.wins) {
						t.Fatalf("%s: %s changes the windows", j.key, kid.key)
					}
				}
			} else {
				splits++
				rests := 0
				for _, kid := range kids {
					if !slices.Equal(others(kid, k), others(j, k)) || !sameRest(kid, j) {
						t.Fatalf("%s: %s changes more than the window of base %d", j.key, kid.key, k)
					}
					if w := kid.win(k); w.hi < 0 {
						rests++
						if w.lo >= lim {
							t.Fatalf("%s: rest window %+v past the bound %d", j.key, *w, lim)
						}
					} else if w.hi >= lim {
						t.Fatalf("%s: window %+v past the bound %d", j.key, *w, lim)
					}
				}
				if rests != 1 {
					t.Fatalf("%s: %d rest windows among its sub-jobs, want 1", j.key, rests)
				}
				for x := 0; x <= lim; x++ {
					n := 0
					for _, kid := range kids {
						if admits(kid, k, x) {
							n++
						}
					}
					if want := map[bool]int{true: 1, false: 0}[admits(j, k, x)]; n != want {
						t.Fatalf("%s: unit %d of base %d in %d sub-jobs, want %d", j.key, x, k, n, want)
					}
				}
				if kids[0].level == levelLate {
					if p := phi(j); p > 2*((timeUnitsLate-timeUnitsMax)/timeUnits) {
						t.Fatalf("%s: phi %d at level 8", j.key, p)
					}
					for _, kid := range kids {
						if phi(kid) >= phi(j) {
							t.Fatalf("%s: phi %d, sub-job %s phi %d", j.key, phi(j), kid.key, phi(kid))
						}
					}
				}
				past := func(s sweepJob) bool {
					return slices.ContainsFunc(s.wins, func(w window) bool { return w.lo >= timeUnitsMax })
				}
				// The sub-jobs' windows follow from the job's level and
				// windows alone: each such split is checked on traces once.
				sig := fmt.Sprint(j.level, j.wins)
				if (past(j) || slices.ContainsFunc(kids, past)) && !traced[sig] {
					traced[sig] = true
					late64++
					for a := -1; a <= lim; a++ {
						for b := -1; b <= lim; b++ {
							if a < 0 && b >= 0 || b >= 0 && b < a {
								continue
							}
							n := 0
							for _, kid := range kids {
								if trace(kid, a, b) {
									n++
								}
							}
							want := 0
							if trace(j, a, b) {
								want = 1
								if k == 0 && a < 0 || k == 1 && b < 0 {
									want = len(kids)
								}
							}
							if n != want {
								t.Fatalf("%s: trace (%d, %d) in %d sub-jobs, want %d", j.key, a, b, n, want)
							}
							twoD++
						}
					}
				}
			}
			for _, kid := range kids {
				walk(kid, chain)
			}
		}
		walk(root, 0)
		if late == 0 || late64 == 0 {
			t.Fatalf("%s: no level-8 split (%d) or none past %d (%d)", root.key, late, timeUnitsMax, late64)
		}
		t.Logf("%s: %d jobs, %d leaves; %d time splits partition their job (%d distinct ones with a window from %d on, "+
			"checked on %d traces); %d level-8 splits, chains of them at most %d long",
			root.key, jobs, leaves, splits, late64, timeUnitsMax, twoD, late, maxChain)
	}
}

// TestSweepLateLeafOpen: a leaf with one unit for each fault, and one whose
// rest starts at timeUnitsLate, are open when they do not complete, never
// covered; and the leaf level 8 was made for (patroni-no+store-restore,
// first-at=64+/second-at=66) is covered when the jobs level 8 splits it into
// complete, open while one of them is missing or does not complete.
func TestSweepLateLeafOpen(t *testing.T) {
	const hash = "h"
	pre := "patroni-no+store-restore/K1/G0/split=a/first=patroni-no/H=11/move-after=2/first-at=16+/first-at=32+/first-at=48+/first-at=64+"
	leaf := jobByKey(t, pre+"/second-at=66", 1)
	kids := refine(leaf, 1, sweepLevels)
	if len(kids) != timeUnits+1 || kids[0].level != levelLate || kids[0].key != leaf.key+"/first-at=64" ||
		kids[timeUnits].key != leaf.key+"/first-at=80+" {
		t.Fatalf("%s: refined into %d jobs (%v ...)", leaf.key, len(kids), kids[0].key)
	}
	cov := func(j sweepJob, recs map[string]sweepRecord) (int, []string) {
		return coverage(j, recs, hash, 1, sweepLevels)
	}
	recs := map[string]sweepRecord{}
	rec := func(key, status string) {
		recs[key] = sweepRecord{hash: hash, pair: key, status: status, line: len(recs)}
	}
	rec(leaf.key, "INCOMPLETE")
	if st, how := cov(leaf, recs); st != sweepOpen {
		t.Errorf("%s INCOMPLETE, its refinements not run: %s (%v)", leaf.key, sweepCoverage[st], how)
	}
	for _, k := range kids {
		rec(k.key, "complete")
	}
	if st, how := cov(leaf, recs); st != sweepCovered {
		t.Errorf("every refinement complete: %s (%v)", sweepCoverage[st], how)
	}
	// One unit for each fault, and it does not complete: open, nothing left.
	one := kids[1] // first-at=65 under second-at=66
	if len(refine(one, 1, sweepLevels)) != 0 {
		t.Fatalf("%s: has refinements", one.key)
	}
	rec(one.key, "INCOMPLETE")
	st, how := cov(leaf, recs)
	if st != sweepOpen || !strings.Contains(strings.Join(how, " "), one.key+" (INCOMPLETE, nothing left to split)") {
		t.Errorf("%s INCOMPLETE: %s (%v), want open with nothing left to split", one.key, sweepCoverage[st], how)
	}
	// A rest from timeUnitsLate on, INCOMPLETE: open too.
	j := kids[timeUnits]
	for i := 0; j.win(0).lo < timeUnitsLate; i++ {
		ks := refine(j, 1, sweepLevels)
		if i == 8 || len(ks) == 0 {
			t.Fatalf("%s: %d rests on, %d refinements", j.key, i, len(ks))
		}
		j = ks[len(ks)-1]
	}
	if j.key != leaf.key+"/first-at=80+/first-at=96+/first-at=112+/first-at=128+" || len(refine(j, 1, sweepLevels)) != 0 {
		t.Fatalf("%s: want the last rest, a leaf", j.key)
	}
	recs = map[string]sweepRecord{j.key: {hash: hash, pair: j.key, status: "INCOMPLETE"}}
	if st, how := cov(j, recs); st != sweepOpen || !strings.Contains(strings.Join(how, " "), "nothing left to split") {
		t.Errorf("%s INCOMPLETE: %s (%v), want open with nothing left to split", j.key, sweepCoverage[st], how)
	}
}

// TestSweepOpSplitsPartition: level 9, the operator time split, partitions
// its job and ends. For leaves of the time levels in passes with operator
// commands (the K0G1 leaf it was made for, one with no unit before its
// first fault, one under a first-fault rest from timeUnitsLate, a K0G2
// leaf), over the whole tree below each:
//
//   - only a job that levels 1 to 8 leave whole is split by level 9, and a
//     job of a pass without commands never is;
//   - a split changes one command window (base k) and nothing else (the
//     time windows, node caps, order, horizon, move split are the job's),
//     and for every unit x up to a bound past every window, exactly one
//     sub-job admits a command of base k at x when the job does, none when
//     it does not, by window.in (the model's own guard); past the bound,
//     exactly one sub-job, a rest window, admits every unit. The second
//     command's units are those from the first's window's first unit on.
//     Units are checked at and next to every window bound (between two
//     bounds no window's answer changes);
//   - the same on the traces themselves: every (first command's unit,
//     second's) pair, with "never" for each, against both windows at once:
//     a trace whose command of base k is given is in exactly one sub-job,
//     one where it never is in all of them;
//   - every split lowers psi, the width less one of a window before N plus
//     the 16-unit rounds a rest window has left to N + opUnitsMax (to the
//     first command's unit + opUnitsMax for the second), summed over the
//     job's command windows, or adds a window of a base the job has none
//     of (at most one per command); so the tree ends;
//   - every leaf has one unit for each command, or a rest window from
//     opUnitsMax past its start that cannot be split: such a leaf is open
//     if it does not complete (TestSweepOpLeafOpen).
func TestSweepOpSplitsPartition(t *testing.T) {
	psi := func(j sweepJob) int {
		n := 0
		w0 := j.win(0)
		for _, o := range j.opWins {
			switch start := w0.lo; {
			case o.hi > o.lo:
				n += o.hi - o.lo
			case o.hi < 0:
				if o.base == 1 {
					start = j.opWin(0).lo
				}
				if left := start + opUnitsMax - o.lo; left > 0 {
					n += (left + timeUnits - 1) / timeUnits
				}
			}
		}
		return n
	}
	admits := func(j sweepJob, k, x int) bool {
		if o := j.opWin(k); o != nil && !o.in(k, x) {
			return false
		}
		if o0 := j.opWin(0); k == 1 && o0 != nil && x < o0.lo {
			return false
		}
		return true
	}
	trace := func(j sweepJob, a, b int) bool {
		return (a < 0 || admits(j, 0, a)) && (b < 0 || admits(j, 1, b))
	}
	others := func(j sweepJob, k int) []window {
		return slices.DeleteFunc(slices.Clone(j.opWins), func(w window) bool { return w.base == k })
	}
	for _, c := range []struct {
		key        string
		moves, ops int
	}{
		{"patroni-no+store-restore/K0/G1/split=a/first=patroni-no/H=11/first-at=16+/first-at=30/second-at=32", 0, 1},
		{"patroni-no+store-restore/K0/G1/split=a/first=patroni-no/H=11/first-at=0/second-at=2", 0, 1},
		{"wall-step+write-refused/K0/G2/split=aa/first=write-refused/H=12/first-at=16+/first-at=32+/first-at=48+/" +
			"first-at=64+/second-at=66/first-at=80+/first-at=96+/first-at=112+/first-at=128+", 0, 2},
		{"wall-step+write-refused/K0/G2/split=aa/first=write-refused/H=12/first-at=5/second-at=7", 0, 2},
	} {
		leaf := jobByKey(t, c.key, c.moves)
		if len(refine(leaf, c.moves, levelLate)) != 0 {
			t.Fatalf("%s: levels 1 to 8 still split it", leaf.key)
		}
		// The same leaf in a pass without commands: never split.
		if g0 := strings.Replace(c.key, fmt.Sprintf("/G%d/", c.ops), "/G0/", 1); true {
			if kids := refine(jobByKey(t, g0, c.moves), c.moves, sweepLevels); len(kids) != 0 {
				t.Fatalf("%s: split by level 9 into %s ...", g0, kids[0].key)
			}
		}
		seen := map[string]bool{}
		var jobs, splits, leaves, traces int
		var walk func(j sweepJob)
		walk = func(j sweepJob) {
			if seen[j.key] {
				t.Fatalf("key %s twice", j.key)
			}
			seen[j.key] = true
			if jobs++; jobs > 100_000 {
				t.Fatalf("%s: over %d jobs: the tree does not end", leaf.key, jobs)
			}
			kids := refine(j, c.moves, sweepLevels)
			if len(kids) == 0 {
				leaves++
				o0, o1 := j.opWin(0), j.opWin(1)
				w0 := j.win(0)
				switch {
				case o0 == nil:
					t.Fatalf("%s: a leaf without a command window", j.key)
				case o0.hi < 0 && o0.lo >= w0.lo+opUnitsMax:
				case o0.hi == o0.lo && c.ops == 1:
				case o0.hi == o0.lo && o1 != nil && (o1.hi == o1.lo || o1.lo >= o0.lo+opUnitsMax):
				default:
					t.Fatalf("%s: a leaf with command windows %+v", j.key, j.opWins)
				}
				return
			}
			splits++
			k := -1
			lim := 2
			for _, w := range append(slices.Clone(j.wins), j.opWins...) {
				lim = max(lim, w.lo+2, w.hi+2)
			}
			for _, kid := range kids {
				if kid.level != levelOpAt {
					t.Fatalf("%s: sub-job %s of level %d", j.key, kid.key, kid.level)
				}
				if !strings.HasPrefix(kid.key, j.key+"/") || strings.Contains(kid.key[len(j.key)+1:], "/") {
					t.Fatalf("%s: sub-job %s is not one step under it", j.key, kid.key)
				}
				if !slices.Equal(kid.wins, j.wins) || !sameRest(kid, j) {
					t.Fatalf("%s: %s changes more than a command window", j.key, kid.key)
				}
				for _, w := range kid.opWins {
					lim = max(lim, w.lo+2, w.hi+2)
				}
				for b := 0; b <= 1; b++ {
					if w, kw := j.opWin(b), kid.opWin(b); (w == nil) != (kw == nil) || w != nil && *w != *kw {
						if k >= 0 && k != b {
							t.Fatalf("%s: sub-jobs change both command windows", j.key)
						}
						k = b
					}
				}
			}
			if k < 0 {
				t.Fatalf("%s: a command split that changes no window", j.key)
			}
			rests := 0
			for _, kid := range kids {
				if !slices.Equal(others(kid, k), others(j, k)) {
					t.Fatalf("%s: %s changes more than the command window of base %d", j.key, kid.key, k)
				}
				if p, q := psi(kid), psi(j); j.opWin(k) != nil && p >= q {
					t.Fatalf("%s: psi %d, sub-job %s psi %d", j.key, q, kid.key, p)
				}
				if w := kid.opWin(k); w.hi < 0 {
					rests++
				}
			}
			if o := j.opWin(k); o == nil || o.hi < 0 {
				if rests != 1 {
					t.Fatalf("%s: %d rest windows among its sub-jobs, want 1", j.key, rests)
				}
			} else if rests != 0 {
				t.Fatalf("%s: a closed window split into %d rests", j.key, rests)
			}
			// Admission is the same between two window bounds: the units at
			// and next to every bound, and the bound past them, stand for
			// all units.
			pts := []int{-1, 0, lim}
			for _, s := range append(slices.Clone(kids), j) {
				for _, w := range append(slices.Clone(s.opWins), s.wins...) {
					pts = append(pts, w.lo-1, w.lo, w.lo+1)
					if w.hi >= 0 {
						pts = append(pts, w.hi-1, w.hi, w.hi+1)
					}
				}
			}
			slices.Sort(pts)
			pts = slices.Compact(slices.DeleteFunc(pts, func(x int) bool { return x < -1 }))
			for _, x := range pts {
				if x < 0 {
					continue
				}
				n := 0
				for _, kid := range kids {
					if admits(kid, k, x) {
						n++
					}
				}
				if want := map[bool]int{true: 1, false: 0}[admits(j, k, x)]; n != want {
					t.Fatalf("%s: unit %d of command %d in %d sub-jobs, want %d", j.key, x, k, n, want)
				}
			}
			for _, a := range pts {
				for _, b := range pts {
					if c.ops < 2 && b >= 0 || a < 0 && b >= 0 || b >= 0 && b < a {
						continue
					}
					n := 0
					for _, kid := range kids {
						if trace(kid, a, b) {
							n++
						}
					}
					want := 0
					if trace(j, a, b) {
						want = 1
						if k == 0 && a < 0 || k == 1 && b < 0 {
							want = len(kids)
						}
					}
					if n != want {
						t.Fatalf("%s: trace (%d, %d) in %d sub-jobs, want %d", j.key, a, b, n, want)
					}
					traces++
				}
			}
			for _, kid := range kids {
				walk(kid)
			}
		}
		walk(leaf)
		t.Logf("%s: %d jobs, %d leaves; %d command splits partition their job (%d traces checked)",
			leaf.key, jobs, leaves, splits, traces)
	}
}

// TestSweepOpLeafOpen: the K0G1 leaf level 9 was made for is open while its
// level-9 jobs are missing or one does not complete, covered when all
// complete; a job with one unit for the command, INCOMPLETE, is open with
// nothing left to split; and so is the last rest.
func TestSweepOpLeafOpen(t *testing.T) {
	const hash = "h"
	leaf := jobByKey(t, "patroni-no+store-restore/K0/G1/split=a/first=patroni-no/H=11/first-at=16+/first-at=30/second-at=32", 0)
	kids := refine(leaf, 0, sweepLevels)
	if len(kids) != timeUnits+3 || kids[0].key != leaf.key+"/op-at=0-15" || kids[1].key != leaf.key+"/op-at=16-29" ||
		kids[2].key != leaf.key+"/op-at=30" || kids[timeUnits+2].key != leaf.key+"/op-at=46+" {
		t.Fatalf("%s: refined into %d jobs (%v ...)", leaf.key, len(kids), kids[0].key)
	}
	cov := func(j sweepJob, recs map[string]sweepRecord) (int, []string) {
		return coverage(j, recs, hash, 0, sweepLevels)
	}
	recs := map[string]sweepRecord{}
	rec := func(key, status string) {
		recs[key] = sweepRecord{hash: hash, pair: key, status: status, line: len(recs)}
	}
	rec(leaf.key, "INCOMPLETE")
	if st, how := cov(leaf, recs); st != sweepOpen {
		t.Errorf("%s INCOMPLETE, its refinements not run: %s (%v)", leaf.key, sweepCoverage[st], how)
	}
	for _, k := range kids {
		rec(k.key, "complete")
	}
	if st, how := cov(leaf, recs); st != sweepCovered {
		t.Errorf("every refinement complete: %s (%v)", sweepCoverage[st], how)
	}
	one := kids[6] // op-at=34
	if len(refine(one, 0, sweepLevels)) != 0 {
		t.Fatalf("%s: has refinements", one.key)
	}
	rec(one.key, "INCOMPLETE")
	st, how := cov(leaf, recs)
	if st != sweepOpen || !strings.Contains(strings.Join(how, " "), one.key+" (INCOMPLETE, nothing left to split)") {
		t.Errorf("%s INCOMPLETE: %s (%v), want open with nothing left to split", one.key, sweepCoverage[st], how)
	}
	// A window before N, INCOMPLETE: split again by unit.
	before := refine(kids[1], 0, sweepLevels)
	if len(before) != 14 || before[0].key != kids[1].key+"/op-at=16" || before[13].key != kids[1].key+"/op-at=29" {
		t.Fatalf("%s: refined into %d jobs (%v ...)", kids[1].key, len(before), before[0].key)
	}
	// The rest, to the last one: open when it does not complete.
	j := kids[timeUnits+2]
	for i := 0; j.opWin(0).lo < j.win(0).lo+opUnitsMax; i++ {
		ks := refine(j, 0, sweepLevels)
		if i == 8 || len(ks) == 0 {
			t.Fatalf("%s: %d rests on, %d refinements", j.key, i, len(ks))
		}
		j = ks[len(ks)-1]
	}
	if j.key != leaf.key+"/op-at=46+/op-at=62+/op-at=78+/op-at=94+" || len(refine(j, 0, sweepLevels)) != 0 {
		t.Fatalf("%s: want the last rest, a leaf", j.key)
	}
	recs = map[string]sweepRecord{j.key: {hash: hash, pair: j.key, status: "INCOMPLETE"}}
	if st, how := cov(j, recs); st != sweepOpen || !strings.Contains(strings.Join(how, " "), "nothing left to split") {
		t.Errorf("%s INCOMPLETE: %s (%v), want open with nothing left to split", j.key, sweepCoverage[st], how)
	}
}
