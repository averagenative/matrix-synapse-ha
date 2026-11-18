package serve_test

// Entry points of the model checker (model_world_test.go, model_check_test.go,
// model_search_test.go). Always under a memory cap:
//
//	(ulimit -v 6000000; go test ./internal/serve/ -run Model -v)
//
// The default bounds finish in well under the package's five minutes, with a
// fixed visited table of 2^24 slots (128 MB). Deeper runs, opt in:
//
//	SYNHA_MODEL_FAULTS, SYNHA_MODEL_MOVES, SYNHA_MODEL_OPS   the budgets (default 2, 2, 1)
//	SYNHA_MODEL_TABLE_BITS   visited table size, 2^bits slots of 8 bytes (default 24, at most 28)
//	SYNHA_MODEL_MINUTES      the exhaustive search's time limit (default 3)
//	SYNHA_MODEL_STATES       a state limit (default none but the table's)
//	SYNHA_MODEL_WALK_STEPS   random walk steps (default 2e6), SYNHA_MODEL_SEED its seed
//	SYNHA_MODEL_MAX_HEAP_GB  the heap guard (model_memguard_test.go, default 3)
//
// A run that stops at a limit says INCOMPLETE and how far it got.

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

func tableBits() int { return min(max(envInt("SYNHA_MODEL_TABLE_BITS", 24), 16), 28) }

func exhaustiveConfig() *config {
	cfg := &config{name: "exhaustive", b: scaled, faults: allFaults() &^ menu(fWriteRejOK), F: 2, K: 2, G: 1,
		mk: newPlain, liveness: true, tableBits: tableBits(), timeout: 3 * time.Minute}
	cfg.F = envInt("SYNHA_MODEL_FAULTS", cfg.F)
	cfg.K = envInt("SYNHA_MODEL_MOVES", cfg.K)
	cfg.G = envInt("SYNHA_MODEL_OPS", cfg.G)
	cfg.maxStates = envInt("SYNHA_MODEL_STATES", 0)
	cfg.timeout = time.Duration(envInt("SYNHA_MODEL_MINUTES", int(cfg.timeout/time.Minute))) * time.Minute
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0)}
	return cfg
}

func logReport(t *testing.T, rep *report) {
	t.Helper()
	t.Log("\n" + rep.String())
	if len(rep.viol) > 0 {
		t.Log("\n" + rep.traces())
	}
}

// TestModelExhaustive explores every interleaving of a fresh cluster's
// bring-up and failovers within the fault budget.
func TestModelExhaustive(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	cfg := exhaustiveConfig()
	rep := search(cfg)
	logReport(t, rep)
	if len(rep.viol) > 0 {
		t.Errorf("the model found %d kinds of violation", len(rep.viol))
	}
}

// TestModelRandomWalk walks long random paths with more faults than the
// exhaustive search can afford: sampled, fixed memory.
func TestModelRandomWalk(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	cfg := &config{name: "random walk", b: scaled, faults: allFaults() &^ menu(fWriteRejOK), F: 5, K: 4, G: 2,
		mk: newPlain, liveness: true, timeout: time.Minute}
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0), md.fresh(-1)}
	seed := uint64(envInt("SYNHA_MODEL_SEED", int(time.Now().UnixNano()%1_000_000)))
	rep := walk(cfg, seed, int64(envInt("SYNHA_MODEL_WALK_STEPS", 2_000_000)), 0.03, 4000)
	logReport(t, rep)
	if len(rep.viol) > 0 {
		t.Errorf("the random walk (seed %d) found %d kinds of violation", seed, len(rep.viol))
	}
}

// --- mutations: the model must find a bug planted in the machine ------------------

type mutant struct {
	in   machine
	kind string
	p    serve.Params
	keep bool
}

func mutation(kind string) func(serve.Params) machine {
	return func(p serve.Params) machine { return mutant{in: newPlain(p), kind: kind, p: p} }
}

func noWall(c serve.Clock) serve.Clock { c.Wall = time.Time{}; return c }

func (m mutant) Step(now serve.Clock, e serve.Event) (machine, []serve.Action) {
	switch m.kind {
	case "skip-wait":
		// The wait after an acknowledged claim is counted from W earlier.
		if w, ok := e.(serve.Wrote); ok && w.Result == serve.Acked {
			now.Mono -= m.p.Lease + m.p.Slack
		}
	case "keep-on-restart":
		// A Synapse found running at start is kept, unconditionally.
		if s, ok := e.(serve.Start); ok && s.SynapseRunning {
			s.SynapseRunning, e, m.keep = false, s, true
		}
	case "forget-start-error", "release-ignores-doubt":
		// A start that returned an error is taken as never made.
		if r, ok := e.(serve.StartResult); ok && !r.Started && !r.NotSent {
			r.NotSent, e = true, r
		}
	case "forget-persisted-doubt":
		// A start in flight at the last process's end is forgotten.
		if s, ok := e.(serve.Start); ok {
			s.Disk.StartInDoubt, e = false, s
		}
	case "lease-mono-only":
		// The lease is kept on the monotonic clock only.
		now = noWall(now)
		switch v := e.(type) {
		case serve.Read:
			v.At, e = noWall(v.At), v
		case serve.Patroni:
			v.At, e = noWall(v.At), v
		case serve.Postgres:
			v.At, e = noWall(v.At), v
		}
	case "indoubt-as-rejected":
		if w, ok := e.(serve.Wrote); ok && w.Result == serve.InDoubt {
			w.Result, e = serve.Rejected, w
		}
	}
	in, acts := m.in.Step(now, e)
	m.in = in
	return m, acts
}

func (m mutant) q(now serve.Clock) serve.Clock {
	if m.kind == "lease-mono-only" {
		return noWall(now)
	}
	return now
}

func (m mutant) MayRun(now serve.Clock) bool   { return m.keep || m.in.MayRun(m.q(now)) }
func (m mutant) MayStart(now serve.Clock) bool { return m.in.MayStart(m.q(now)) }
func (m mutant) NeedStop(now serve.Clock) bool { return !m.keep && m.in.NeedStop(m.q(now)) }
func (m mutant) StartSeq() uint64              { return m.in.StartSeq() }
func (m mutant) Disk() serve.Persisted         { return m.in.Disk() }
func (m mutant) WhyNot(now serve.Clock) string {
	if m.keep {
		return ""
	}
	return m.in.WhyNot(m.q(now))
}
func (m mutant) encode(e *enc) { m.in.encode(e); e.bit(m.keep) }

// TestModelFindsMutations plants one bug at a time and requires the search to
// find a violation; it is the model's check on itself.
func TestModelFindsMutations(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	for _, tc := range []struct {
		kind   string
		faults uint32
		F, K   int
	}{
		{kind: "skip-wait", faults: menu(fReadFail, fPatHung, fCrash), F: 2, K: 1},
		{kind: "keep-on-restart", faults: menu(fCrash), F: 1, K: 1},
		{kind: "forget-start-error", faults: menu(fStartFail, fStartSlow, fPatNo), F: 2, K: 1},
		{kind: "forget-persisted-doubt", faults: menu(fCrash, fStartSlow), F: 2, K: 1},
		{kind: "lease-mono-only", faults: menu(fSuspend, fReadFail), F: 2, K: 1},
		{kind: "indoubt-as-rejected", faults: menu(fWriteLost, fWriteStray, fPatNo, fReadFail, fCrash), F: 2, K: 1},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			cfg := &config{name: "mutation " + tc.kind, b: scaled, faults: tc.faults, F: tc.F, K: tc.K,
				mk: mutation(tc.kind), first: true, liveness: true, tableBits: 22, timeout: 40 * time.Second}
			md := &model{b: cfg.b, cfg: cfg}
			cfg.roots = []*world{md.fresh(0)}
			rep := search(cfg)
			logReport(t, rep)
			if len(rep.viol) == 0 {
				t.Errorf("the model did not find the planted bug %q", tc.kind)
			}
		})
	}
}

// TestModelEncodingSeesTheMachine guards the canonical encoding against a
// change of the machine's state that it cannot see: two machines that
// answer differently must encode differently.
func TestModelEncodingSeesTheMachine(t *testing.T) {
	md := &model{b: scaled, cfg: &config{mk: newPlain}}
	w := md.fresh(0)
	w2 := md.settled(w, 0, 0)
	if md.key(w) == md.key(w2) {
		t.Fatal("a serving and a fresh world encode the same")
	}
	// The state is walked by reflection; it must have no kinds the encoder
	// cannot handle (a map, a func, an interface).
	var walk func(reflect.Type, string)
	walk = func(ty reflect.Type, path string) {
		switch ty {
		case durType, timeType, bootType, paramsType:
			return
		}
		switch ty.Kind() {
		case reflect.Map, reflect.Func, reflect.Chan, reflect.Interface, reflect.UnsafePointer:
			t.Errorf("serve.State has a %s at %s: the model's encoding cannot see it", ty.Kind(), path)
		case reflect.Pointer, reflect.Slice:
			walk(ty.Elem(), path+"[]")
		case reflect.Struct:
			for j := 0; j < ty.NumField(); j++ {
				walk(ty.Field(j).Type, path+"."+ty.Field(j).Name)
			}
		}
	}
	walk(reflect.TypeOf(serve.State{}), "State")
	// Shift invariance: a serving world in its steady state encodes the same
	// one unit later, so the search's state space is finite.
	w3 := md.settled(w2, 0, 2*md.W())
	w4 := md.settled(w3, 0, 2)
	if md.key(w3) != md.key(w4) {
		t.Errorf("a steady world encodes differently a unit later:\n%s\n%s", md.summary(w3), md.summary(w4))
	}
	if !strings.Contains(md.summary(w2), "may run") {
		t.Fatalf("the settled world does not serve: %s", md.summary(w2))
	}
}
