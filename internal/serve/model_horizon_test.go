package serve_test

// The encoding's horizon against wall-clock steps (bounds.wallHorizon): the
// checks that the sweep's horizons are exact for its wall steps, a
// cross-check of the shorter horizon for one step against the full one, and
// the source property the WaitUntil part of the argument rests on.

import (
	"fmt"
	"go/ast"
	"go/parser"
	gotoken "go/token"
	"hash/maphash"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// deadRule makes the dead-value-insensitive key: the encoding, with every
// stored value that no decision can read any more, in any continuation,
// written as "dead" or left out. The stored wall times it treats so
// (bounds.wallHorizon says why):
//   - a wall time at least L - SB + k*back old (k: the wall steps that can
//     still strike the node): past every threshold for good;
//   - Persisted.LostAt: never compared;
//   - Persisted.WaitUntil a units ahead, when a - k*fwd + its Confirmed's
//     boot age >= L - SB - M, or its Confirmed is of another boot or none:
//     rule 5's age test fails before it is read.
//
// And the uptime of a boot-clock time of another boot than the node's (or
// of none), which it leaves out (the boot ID stays): serve.go reads a Boot's
// uptime only once its ID is now's (token.expired, leaseStop.left,
// leaseOver, the start token's due time, keepable), and so does the world's
// start token (tokenValid); a node's boot IDs never repeat, and no Boot
// leaves its node.
//
// The exact key merges states too, and the search keeps the first of them
// it meets, so its exact keys (and its count) depend on its order wherever
// a value the key merged can come back:
//   - a stored wall time merged as old or far, brought back within H by a
//     wall step (bounds.wallHorizon);
//   - absolute time: every time is written against now, so states a shift
//     in time apart share a key, but another boot's uptime is written as it
//     is (bootT), and after a reboot the uptimes of the old boot (the
//     persisted confirmation's and wait's, the start token's) show when
//     they were written.
//
// States with equal keys under the rule differ only in values no decision
// reads, so they behave alike; two exact searches of one config reach the
// same set of these keys, whatever their horizons and orders
// (TestModelWallHorizonCrossCheck for horizons, TestModelSearchOrder for
// orders). Merging more than that (dropping behaviour) shows as keys one
// search lacks.
type deadRule struct {
	past time.Duration // a past wall time at least this old is dead (the node being encoded)
	fwd  time.Duration // how far forward steps can still move the node's wall clock
	life time.Duration // L - SB - M: rule 5's age limit
	// uptimes: write another boot's uptimes after all (the rule without its
	// boot part, for TestModelSearchOrder to show it is needed).
	uptimes bool
}

// at sets the rule for node i of w.
func (d *deadRule) at(md *model, w *world, i int) {
	k := remWallSteps(md.cfg, w, i)
	back, fwd := 0, 0
	for _, s := range md.b.WallStep {
		back, fwd = max(back, -s), max(fwd, s)
	}
	d.past = time.Duration(md.b.L-md.b.SB+k*back) * unit
	d.fwd = time.Duration(k*fwd) * unit
	d.life = time.Duration(md.b.L-md.b.SB-md.b.M) * unit
}

func (d *deadRule) pastDead(age time.Duration) bool { return age >= d.past }

// deadDisk encodes a Persisted wall time the rule treats on its own.
func (e *enc) deadDisk(which uint8, p *serve.Persisted) {
	switch which {
	case diskLost:
		e.b = append(e.b, 6)
	case diskWait:
		w := p.WaitUntil.Wall
		c := p.Confirmed
		switch a := w.Sub(e.wall); {
		case w.IsZero():
			e.b = append(e.b, 0)
		case c.Wall.IsZero() || c.Boot.ID == "" || c.Boot.ID != e.boot.ID ||
			a > 0 && a-e.dead.fwd+(e.boot.Up-c.Boot.Up) >= e.dead.life:
			e.b = append(e.b, 6)
		default:
			e.wallT(w)
		}
	}
}

// deadKey is w's dead-value-insensitive key (with node symmetry, as key).
func (md *model) deadKey(w *world) uint64 { return md.deadKeyBy(w, deadRule{}) }

// deadKeyBy is deadKey with the rule's switches as in d.
func (md *model) deadKeyBy(w *world, d deadRule) uint64 {
	h := func(swap bool) uint64 {
		r := d
		e := enc{h: time.Duration(md.b.H) * unit, T: w.T, swap: swap, dead: &r}
		md.encode(&e, w)
		return maphash.Bytes(hashSeed, e.b)
	}
	k := h(false)
	if len(md.cfg.milestones) == 0 && !md.cfg.noSymmetry && md.cfg.nodeCaps == nil {
		k = min(k, h(true))
	}
	return k
}

// TestModelWallHorizon: the horizons the pair sweep searches at are exact for
// the wall steps each search can make, by bounds.wallHorizon's rule and
// bounds.shortHorizon's (for the other clocks): every job of the three passes
// to the wall horizon level (the time splits after it change no horizon),
// so that search never raises one there; and the scripted bounds.
func TestModelWallHorizon(t *testing.T) {
	// The rule's values for the scaled bounds (L - SB = 5, M = 1, steps of
	// 7): max(5 + 7k, 3 + 7k).
	for k, want := range []int{5, 12, 19} {
		if got := scaled.wallHorizon(k); got != want {
			t.Errorf("scaled.wallHorizon(%d) = %d, want %d", k, got, want)
		}
	}
	if h := realBounds.wallHorizon(2); h > realBounds.H {
		t.Errorf("real bounds: two wall steps need a horizon of %d, H is %d", h, realBounds.H)
	}
	if want := max(scaled.shortHorizon(), scaled.wallHorizon(1)); sweepWallH != want || sweepWallH >= scaled.H {
		t.Errorf("the wall horizon level searches at %d; one step needs %d, the full horizon is %d", sweepWallH, want, scaled.H)
	}
	jobs, short := 0, 0
	for _, mo := range [][2]int{{1, 0}, {0, 1}, {0, 2}} {
		var walk func(j sweepJob)
		walk = func(j sweepJob) {
			jobs++
			cfg := j.config(mo[0], mo[1])
			k := wallSteps(cfg)
			need := max(scaled.shortHorizon(), scaled.wallHorizon(k))
			if cfg.b.H < need {
				t.Errorf("%s: H %d, but %d wall steps need %d", j.key, cfg.b.H, k, need)
			}
			if cfg.b.H == sweepWallH && sweepWallH != scaled.shortHorizon() {
				short++
				if k != 1 {
					t.Errorf("%s: at the one-step wall horizon with %d wall steps", j.key, k)
				}
			}
			for _, c := range refine(j, mo[0], levelWallH) {
				walk(c)
			}
		}
		for _, p := range sweepPairs() {
			walk(pairJob(p, fmt.Sprintf("%s/K%d/G%d", pairName(p), mo[0], mo[1])))
		}
	}
	if short == 0 {
		t.Errorf("no job at the one-step wall horizon %d", sweepWallH)
	}
	t.Logf("%d jobs to level %d, %d at H=%d; none needs a longer horizon", jobs, levelWallH, short, sweepWallH)
}

// TestModelWaitUntilWrittenWithConfirmed: in serve.go, every function that
// writes Persisted.Confirmed writes Persisted.WaitUntil, and the other way
// round, and every Persisted literal names both or neither (the WaitUntil
// part of bounds.wallHorizon's argument).
func TestModelWaitUntilWrittenWithConfirmed(t *testing.T) {
	fset := gotoken.NewFileSet()
	f, err := parser.ParseFile(fset, "serve.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	// written: the field among Confirmed and WaitUntil that an assignment's
	// left side is, or is inside of.
	written := func(x ast.Expr) string {
		for {
			s, ok := x.(*ast.SelectorExpr)
			if !ok {
				return ""
			}
			if n := s.Sel.Name; n == "Confirmed" || n == "WaitUntil" {
				return n
			}
			x = s.X
		}
	}
	funcs := 0
	for _, d := range f.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok || fd.Body == nil {
			continue
		}
		got := map[string]gotoken.Pos{}
		ast.Inspect(fd.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.AssignStmt:
				for _, l := range x.Lhs {
					if w := written(l); w != "" {
						got[w] = l.Pos()
					}
				}
			case *ast.IncDecStmt:
				if w := written(x.X); w != "" {
					got[w] = x.Pos()
				}
			case *ast.CompositeLit:
				if id, ok := x.Type.(*ast.Ident); ok && id.Name == "Persisted" {
					has := map[string]bool{}
					for _, el := range x.Elts {
						if kv, ok := el.(*ast.KeyValueExpr); ok {
							if k, ok := kv.Key.(*ast.Ident); ok {
								has[k.Name] = true
							}
						}
					}
					if has["Confirmed"] != has["WaitUntil"] {
						t.Errorf("%s: a Persisted literal with only one of Confirmed and WaitUntil", fset.Position(x.Pos()))
					}
				}
			}
			return true
		})
		c, cok := got["Confirmed"]
		w, wok := got["WaitUntil"]
		switch {
		case cok && !wok:
			t.Errorf("%s: %s writes Confirmed and not WaitUntil", fset.Position(c), fd.Name.Name)
		case wok && !cok:
			t.Errorf("%s: %s writes WaitUntil and not Confirmed", fset.Position(w), fd.Name.Name)
		case cok:
			funcs++
		}
	}
	if funcs == 0 {
		t.Errorf("no function of serve.go writes Confirmed and WaitUntil (the test no longer sees them)")
	}
	t.Logf("%d functions write both", funcs)
}

// TestModelWallHorizonCrossCheck: searches with one wall step at the one-step
// wall horizon reach the same states as at the full horizon, compared by the
// dead-value-insensitive key (deadRule; the exact keys of one search depend
// on its order, bounds.wallHorizon); and the planted bug only a revived
// expired wall time exposes (lease-no-boot/step-searched) is found at both.
// Opt in: SYNHA_MODEL_WALLCHECK=1 (_WORKERS default 2, _SECONDS a search's
// limit, _SMALL a subset of the searches by name).
func TestModelWallHorizonCrossCheck(t *testing.T) {
	if os.Getenv("SYNHA_MODEL_WALLCHECK") == "" {
		t.Skip("opt in with SYNHA_MODEL_WALLCHECK=1")
	}
	workers := envInt("SYNHA_MODEL_WALLCHECK_WORKERS", 2)
	timeout := time.Duration(envInt("SYNHA_MODEL_WALLCHECK_SECONDS", 300)) * time.Second
	hs := []int{scaled.H, sweepWallH}
	type small struct {
		name    string
		faults  uint32
		F, K, G int
		caps    bool
	}
	smalls := []small{
		{"wall-step/F1/G1", menu(fWallStep), 1, 0, 1, false},
		{"wall-step+write-refused/F2/G0", menu(fWallStep, fWriteRefused), 2, 0, 0, true},
	}
	only := os.Getenv("SYNHA_MODEL_WALLCHECK_SMALL")
	for _, c := range smalls {
		if only != "" && !strings.Contains(","+only+",", ","+c.name+",") {
			continue
		}
		t.Run("states/"+c.name, func(t *testing.T) {
			var sets []map[uint64]struct{}
			for _, h := range hs {
				cfg := &config{name: c.name, b: scaled, faults: c.faults, F: c.F, K: c.K, G: c.G, mk: newPlain,
					liveness: true, tableBits: 24, workers: workers, timeout: timeout, masks: masks()}
				cfg.b.H = h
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
				if k := wallSteps(cfg); k != 1 {
					t.Fatalf("%d wall steps, not one", k)
				}
				if _, note := searchModel(cfg); note != "" {
					t.Fatalf("H=%d: the search would raise its horizon (%s)", h, note)
				}
				// The key: the dead-value-insensitive one, at the shorter
				// horizon (exact for the other clocks: shortHorizon).
				kb := cfg.b
				kb.H = sweepWallH
				km := &model{b: kb, cfg: cfg}
				ks := &keyShards{}
				for i := range ks {
					ks[i].keys = map[uint64]struct{}{}
				}
				cfg.onState = func(w *world) { ks.add(km.deadKey(w)) }
				rep := search(cfg)
				if !rep.complete {
					t.Skipf("H=%d: the search did not complete (%s, %d states)", h, rep.stopped, rep.states)
				}
				if len(rep.viol) > 0 {
					t.Fatalf("H=%d: violations: %v", h, rep.viol)
				}
				set := ks.set()
				t.Logf("H=%d: %d states, %d keys, max T %d, %s", h, rep.states, len(set), rep.maxT, rep.elapsed.Round(time.Millisecond))
				sets = append(sets, set)
			}
			only20, only12 := setDiff(sets[0], sets[1])
			t.Logf("keys only at H=%d: %d, only at H=%d: %d", hs[0], only20, hs[1], only12)
			if only20 != 0 || only12 != 0 {
				t.Errorf("the searches at H=%d and H=%d reach different states: %d only at %d, %d only at %d",
					hs[0], hs[1], only20, hs[0], only12, hs[1])
			}
		})
	}

	t.Run("mutation/lease-no-boot/step-searched", func(t *testing.T) {
		var tc *mutationCase
		for _, c := range mutationCases() {
			if c.name() == "lease-no-boot/step-searched" {
				tc = &c
			}
		}
		if tc == nil {
			t.Fatal("no case lease-no-boot/step-searched")
		}
		for _, h := range hs {
			v, root := mutationSearch(t, *tc, workers, timeout, func(c *config) {
				c.b.H = h
				// One wall step and one failed read, as in a pair's job.
				c.caps = new([nFaults]uint8)
				c.caps[fWallStep], c.caps[fReadFail] = 1, 1
				if k := wallSteps(c); k != 1 {
					t.Fatalf("%d wall steps, not one", k)
				}
				if _, note := searchModel(c); note != "" {
					t.Fatalf("H=%d: the search would raise its horizon (%s)", h, note)
				}
			})
			switch {
			case root == nil:
				t.Fatalf("the script found it: %s", v)
			case v == "":
				t.Errorf("H=%d: the planted bug was not found", h)
			default:
				t.Logf("H=%d: found %s", h, v)
			}
		}
	})
}
