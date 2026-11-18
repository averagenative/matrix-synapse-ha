package serve_test

// Entry points of the model checker (model_world_test.go, model_check_test.go).
//
//	go test ./internal/serve/ -run Model -v
//
// SYNHA_MODEL_DEPTH raises the bounds of TestModelExhaustive: 0 (default,
// a few minutes at most), 1 (three faults), 2 (three faults, three lock
// moves, two operator commands); SYNHA_MODEL_FAULTS, SYNHA_MODEL_MOVES,
// SYNHA_MODEL_OPS, SYNHA_MODEL_STATES and SYNHA_MODEL_MINUTES override each
// bound.

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

func exhaustiveConfig() *config {
	depth := envInt("SYNHA_MODEL_DEPTH", 0)
	cfg := &config{name: "exhaustive", b: scaled, faults: allFaults() &^ menu(fWriteRejOK), F: 2, K: 2, G: 1,
		mk: newPlain, liveness: true, maxStates: 40_000_000, timeout: 4 * time.Minute}
	switch depth {
	case 1:
		cfg.F, cfg.timeout = 3, 60*time.Minute
	case 2:
		cfg.F, cfg.K, cfg.G, cfg.timeout, cfg.faults = 3, 3, 2, 240*time.Minute, allFaults()
	}
	cfg.F = envInt("SYNHA_MODEL_FAULTS", cfg.F)
	cfg.K = envInt("SYNHA_MODEL_MOVES", cfg.K)
	cfg.G = envInt("SYNHA_MODEL_OPS", cfg.G)
	cfg.maxStates = envInt("SYNHA_MODEL_STATES", cfg.maxStates)
	cfg.timeout = time.Duration(envInt("SYNHA_MODEL_MINUTES", int(cfg.timeout/time.Minute))) * time.Minute
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0)}
	return cfg
}

// TestModelExhaustive explores every interleaving of a fresh cluster's
// bring-up and failovers within the fault budget.
func TestModelExhaustive(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	cfg := exhaustiveConfig()
	rep := search(cfg)
	t.Log("\n" + rep.String())
	if len(rep.viol) > 0 {
		t.Log("\n" + rep.traces())
		t.Errorf("the model found %d kinds of violation", len(rep.viol))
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
	case "forget-start-error":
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
	case "release-ignores-doubt":
		// A start that returned an error never holds the release back, and
		// is never stopped: the doubt window is zero.
		if r, ok := e.(serve.StartResult); ok && !r.Started && !r.NotSent {
			r.NotSent, e = true, r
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
		// safe: the mutation is not a bug in this design (see the comment).
		safe bool
	}{
		{kind: "skip-wait", faults: menu(fReadFail, fPatHung, fCrash), F: 2, K: 1},
		{kind: "keep-on-restart", faults: menu(fCrash), F: 1, K: 1},
		{kind: "forget-start-error", faults: menu(fStartFail, fStartSlow, fPatNo), F: 2, K: 1},
		{kind: "forget-persisted-doubt", faults: menu(fCrash, fStartSlow), F: 2, K: 1},
		{kind: "lease-mono-only", faults: menu(fSuspend, fReadFail), F: 2, K: 1},
		// A write in doubt taken as rejected: never served under, and a
		// later landing only makes the node claim again with a full wait;
		// rule 2's doubt bookkeeping is for liveness, not safety.
		{kind: "indoubt-as-rejected", faults: menu(fWriteLost, fWriteStray, fPatNo, fReadFail), F: 2, K: 1, safe: true},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			cfg := &config{name: "mutation " + tc.kind, b: scaled, faults: tc.faults, F: tc.F, K: tc.K,
				mk: mutation(tc.kind), first: !tc.safe, maxStates: 20_000_000, timeout: 3 * time.Minute}
			md := &model{b: cfg.b, cfg: cfg}
			cfg.roots = []*world{md.fresh(0)}
			rep := search(cfg)
			t.Log("\n" + rep.String())
			switch {
			case tc.safe && len(rep.viol) > 0:
				t.Log("\n" + rep.traces())
				t.Errorf("a mutation held to be safe has a violation")
			case !tc.safe && len(rep.viol) == 0:
				t.Errorf("the model did not find the planted bug %q", tc.kind)
			case !tc.safe:
				t.Log("found:\n" + rep.traces())
			}
		})
	}
}

// --- directed scenarios: the bugs of the earlier reviews -----------------------------

func scenarioConfig(name string, b bounds, faults uint32, F, K, G int, milestones ...string) *config {
	return &config{name: name, b: b, faults: faults, F: F, K: K, G: G, mk: newPlain, liveness: true,
		milestones: milestones, maxStates: 20_000_000, timeout: 3 * time.Minute}
}

// TestModelScenarios explores every interleaving of each earlier bug's shape
// with only its faults, so that each is covered whatever the main search's
// bound; each must reach its milestones and hold every property.
func TestModelScenarios(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	sc := func(b bounds) (*model, *world, *world) {
		md := &model{b: b, cfg: &config{mk: newPlain}}
		bServes := md.settled(md.fresh(1), 1, 3)
		aServes := md.settled(md.fresh(0), 0, 3)
		return md, bServes, aServes
	}
	for _, tc := range []struct {
		cfg  *config
		root func(md *model, bServes, aServes *world) *world
	}{
		{
			// Round two, C1: b leads and cannot be reached; a takes the lock,
			// its claim's answer is lost, Patroni gives a no or no answer,
			// and a claims again.
			cfg: scenarioConfig("C1 lost claim answer, Patroni blip, re-claim", scaled,
				menu(fWriteLost, fWriteStray, fPatNo, fPatUnknown, fPatHung, fReadFail), 3, 1, 0,
				"lock:a", "a:claim-sent", "a:write-lost", "a:patroni-no", "a:claim-sent"),
			root: func(md *model, b, a *world) *world { return b },
		},
		{
			// C2: a switchover on a during its wait, refused (Resume).
			cfg: scenarioConfig("C2 switchover during the wait, refused", scaled,
				menu(fPatHung, fReadFail), 2, 1, 2,
				"lock:a", "a:commit", "a:giveup", "a:resume"),
			root: func(md *model, b, a *world) *world { return b },
		},
		{
			// Round three, F2: a release whose answer is lost commits after
			// the node's next read.
			cfg: scenarioConfig("F2 release answer lost, commits after the next read", scaled,
				menu(fPatNo, fWriteStray, fWriteLost, fReadFail, fPatHung), 3, 1, 0,
				"a:patroni-no", "a:release-sent", "a:write-stray", "a:deliver-r", "a:stray-commit"),
			root: func(md *model, b, a *world) *world { return a },
		},
		{
			// F1: a no between a poll and the lease start, at bring-up.
			cfg: scenarioConfig("F1 a no between the poll and the lease start", scaled,
				menu(fPatNo, fPatUnknown, fWriteLost), 2, 0, 0,
				"a:claim-sent", "a:patroni-no", "a:deliver-w"),
			root: func(md *model, b, a *world) *world { return md.fresh(0) },
		},
		{
			// A restart of a during its wait, with and without the last
			// Persist (crash before or after each action), and an operator
			// starting Synapse with the agent.
			cfg: scenarioConfig("restart during the wait", scaled,
				menu(fCrash, fOpStart, fReadFail, fPatHung), 3, 1, 0,
				"lock:a", "a:claim-sent", "a:crash", "a:restart"),
			root: func(md *model, b, a *world) *world { return b },
		},
		{
			// The store restored to an older record.
			cfg: scenarioConfig("store restored to an older record", scaled,
				menu(fRestore, fReadFail, fPatHung, fCrash), 2, 2, 0,
				"a:store-restore"),
			root: func(md *model, b, a *world) *world {
				// a serves at epoch 2 after a failover from b: the store's
				// previous record is b's.
				w := md.settled(b, 0, 3)
				return w
			},
		},
	} {
		t.Run(tc.cfg.name, func(t *testing.T) {
			md, b, a := sc(tc.cfg.b)
			_ = md
			tc.cfg.roots = []*world{tc.root(&model{b: tc.cfg.b, cfg: tc.cfg}, b, a)}
			rep := search(tc.cfg)
			t.Log("\n" + rep.String())
			if len(rep.viol) > 0 {
				t.Log("\n" + rep.traces())
				t.Errorf("violation in scenario %q", tc.cfg.name)
			}
			if rep.covered == 0 {
				t.Errorf("scenario %q never reached its milestones %v", tc.cfg.name, tc.cfg.milestones)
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
	if !strings.Contains(os.Getenv("SYNHA_MODEL_DEBUG"), "x") {
		return
	}
	t.Log(md.summary(w2))
}
