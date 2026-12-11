package serve_test

// The sweep's time splits (levels 6 and 7 of model_sweep_test.go): a search
// is split by the unit in which its first fault strikes, and under a window
// of the first fault, by the unit of the second. They cost no memory.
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
// a sub-job's graph with base 1.
//
// TestModelSplitCrossCheck tests that claim: on searches small enough to
// complete, the states the sub-jobs reach are the unsplit search's, for
// single, re-split and nested windows; and the sub-jobs find each planted
// mutant the unsplit search finds, with the same kind of violation.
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

// splitShapes are the window sets the cross-check tries, each a list of
// sub-jobs, from a root at unit T0 with f0 faults: the first fault by unit
// (n units, then the rest); the rest split again; and the second fault by
// unit under each first-fault window (level 7's shape, also under the rest).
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
	return map[string][][]window{
		"first fault, 10 units then the rest":        one(10),
		"first fault, the rest split again (2+2+1)":  resplit(2),
		"second fault under each first window (3x3)": nested(2),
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
			shapes := splitShapes(0, 0)
			for _, name := range shapeNames(shapes) {
				union := newKeySet()
				var sum int64
				for _, ws := range shapes[name] {
					s := base()
					s.windows = ws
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
			if tc.F == 0 {
				t.Skipf("no fault searched (%s found without one)", kind(plain))
			}
			shapes := splitShapes(root.T, root.faults)
			for _, name := range shapeNames(shapes) {
				var got []string
				found := false
				for _, ws := range shapes[name] {
					v, _ := mutationSearch(t, tc, workers, timeout, func(c *config) { c.windows = ws })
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
		G: root.ops + tc.G, mk: mutation(tc.kind), first: true, liveness: true, tableBits: 23, workers: workers,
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

// TestSweepRefineLevels: the sweep's refinement tree, time splits included:
// the chain of first jobs for a few pair shapes, the windows the time
// splits set, and that no key repeats.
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
			kids := refine(j, moves, sweepLevels)
			if len(kids) == 0 {
				return out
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
			"6:" + units("first-at", 48, 16), "7:" + units("second-at", 64, 16)}},
		{"wall-step K0G2, second rest", ws, 0, 2, []string{"split=aa", "first=write-refused", whKey, "first-at=3",
			"second-at=19+", "second-at=35+", "second-at=51+", "second-at=67+"}, []string{
			"1:split=aa split=ab split=ba split=bb", "2:first=wall-step first=write-refused", wh,
			"6:" + units("first-at", 0, 16), "7:" + units("second-at", 3, 16), "7:" + units("second-at", 19, 16),
			"7:" + units("second-at", 35, 16), "7:" + units("second-at", 51, 16)}},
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
		if !find(j, 8) {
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
}
