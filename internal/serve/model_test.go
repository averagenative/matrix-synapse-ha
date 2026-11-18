package serve_test

// Entry points of the model checker (model_world_test.go, model_check_test.go,
// model_search_test.go, model_scenario_test.go). Always under a memory cap:
//
//	(ulimit -v 6000000; go test ./internal/serve/ -run Model -v)
//
// The default run (about three minutes for the package, a heap under
// 1.2 GB) is three complete exhaustive searches (exhaustivePlan), the
// scripted scenarios with every continuation searched, the mutation checks
// and a random walk. Deeper runs, opt in:
//
//	SYNHA_MODEL_DEPTH        1: every fault kind with a failover, one search each (half an hour, 2 GB);
//	                         2: two faults of every kind with a failover, as far as the time limit allows
//	SYNHA_MODEL_FAULTS, _MOVES, _OPS, _MENU   one search with these budgets (and fault kinds, comma separated)
//	SYNHA_MODEL_TABLE_BITS   visited table size, 2^bits slots of 8 bytes (default 26 = 512 MB, at most 28)
//	SYNHA_MODEL_MINUTES      each exhaustive search's time limit (default 3; 6 at depth 1, 60 at depth 2)
//	SYNHA_MODEL_STATES       a state limit (default none but the table's)
//	SYNHA_MODEL_FIRST        stop at the first violation
//	SYNHA_MODEL_NOMASK       masks of reported root causes to turn off ("all", or names)
//	SYNHA_MODEL_WALK_STEPS   random walk steps (default 1e7), _WALK_SECONDS its time (15), _SEED its seed
//	SYNHA_MODEL_RAW_OBS      1: run TestModelRawObservations
//	SYNHA_MODEL_PROGRESS     print the search's progress every ten seconds (and SYNHA_MODEL_HEAPPROF a heap profile)
//	SYNHA_MODEL_MAX_HEAP_GB  the heap guard (model_memguard_test.go, default 3)
//
// A run that stops at a limit says INCOMPLETE and how far it got.

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

func tableBits(def int) int { return min(max(envInt("SYNHA_MODEL_TABLE_BITS", def), 16), 28) }

// cheapFaults are the fault kinds whose search with a failover is small
// enough for the default run (a few million states each); every kind has a
// search of its own at SYNHA_MODEL_DEPTH=1.
var cheapFaults = menu(fReadFail, fWriteLost, fSlowWrite, fPatUnknown, fPatHung, fPersistFail, fStopFail)

// exhaustivePlan is the list of exhaustive searches of a run: by
// SYNHA_MODEL_DEPTH (0, the default, inside five minutes; 1, every fault kind
// with a failover, about half an hour; 2, two faults of every kind with a
// failover, as far as SYNHA_MODEL_MINUTES allows), or one search set by
// SYNHA_MODEL_FAULTS, _MOVES, _OPS and _MENU.
func exhaustivePlan() []*config {
	mk := func(name string, faults uint32, F, K, G int) *config {
		return &config{name: name, b: scaled, faults: faults, F: F, K: K, G: G, mk: newPlain, liveness: true,
			tableBits: tableBits(26), timeout: 3 * time.Minute}
	}
	var plan []*config
	_, custom := os.LookupEnv("SYNHA_MODEL_FAULTS")
	for _, v := range []string{"SYNHA_MODEL_MOVES", "SYNHA_MODEL_OPS", "SYNHA_MODEL_MENU"} {
		if _, ok := os.LookupEnv(v); ok {
			custom = true
		}
	}
	switch {
	case custom:
		c := mk("custom", allFaults(), envInt("SYNHA_MODEL_FAULTS", 1), envInt("SYNHA_MODEL_MOVES", 1), envInt("SYNHA_MODEL_OPS", 0))
		if m := os.Getenv("SYNHA_MODEL_MENU"); m != "" {
			c.faults = faultMenu(m)
		}
		plan = append(plan, c)
	case envInt("SYNHA_MODEL_DEPTH", 0) == 1:
		plan = append(plan, mk("two lock moves and an operator command", 0, 0, 2, 1),
			mk("one lock move and an operator command", 0, 0, 1, 1))
		for f := fault(0); f < nFaults; f++ {
			plan = append(plan, mk("one "+faultNames[f]+" fault and a failover", menu(f), 1, 1, 0))
		}
		for _, c := range plan {
			// The largest of these pass 2^26 states: 1 GB of table, and
			// time for it.
			c.tableBits, c.timeout = tableBits(27), 6*time.Minute
		}
	case envInt("SYNHA_MODEL_DEPTH", 0) >= 2:
		c := mk("two faults of every kind and a failover", allFaults(), 2, 1, 0)
		c.tableBits, c.timeout = tableBits(27), 60*time.Minute
		plan = append(plan, c)
	default:
		plan = append(plan,
			mk("bring-up and a failover", 0, 0, 1, 0),
			mk("one fault of every kind and an operator command", allFaults(), 1, 0, 1),
			mk("one fault of the cheaper kinds and a failover", cheapFaults, 1, 1, 0))
	}
	for _, c := range plan {
		c.maxStates = envInt("SYNHA_MODEL_STATES", 0)
		c.timeout = time.Duration(envInt("SYNHA_MODEL_MINUTES", int(c.timeout/time.Minute))) * time.Minute
		c.first = envInt("SYNHA_MODEL_FIRST", 0) != 0
		c.masks = masks()
		md := &model{b: c.b, cfg: c}
		c.roots = []*world{md.fresh(0)}
	}
	return plan
}

// masks are the root causes found and reported but not yet fixed, which the
// search keeps out. SYNHA_MODEL_NOMASK names masks to turn off (comma
// separated; "all" for every one).
func masks() map[string]bool {
	m := map[string]bool{}
	for _, name := range strings.Split(os.Getenv("SYNHA_MODEL_NOMASK"), ",") {
		switch name = strings.TrimSpace(name); name {
		case "all":
			return nil
		case "":
		default:
			delete(m, name)
		}
	}
	return m
}

// faultMenu is the faults named in a comma-separated list.
func faultMenu(list string) uint32 {
	var m uint32
	for _, name := range strings.Split(list, ",") {
		for f := fault(0); f < nFaults; f++ {
			if faultNames[f] == strings.TrimSpace(name) {
				m |= 1 << f
			}
		}
	}
	return m
}

func logReport(t *testing.T, rep *report) {
	t.Helper()
	t.Log("\n" + rep.String())
	if len(rep.viol) > 0 {
		t.Log("\n" + rep.traces())
	}
}

// TestModelExhaustive explores every interleaving of a fresh cluster's
// bring-up and failovers within each search's budgets.
func TestModelExhaustive(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	for _, cfg := range exhaustivePlan() {
		t.Run(cfg.name, func(t *testing.T) {
			rep := search(cfg)
			logReport(t, rep)
			if len(rep.viol) > 0 {
				t.Errorf("the model found %d kinds of violation", len(rep.viol))
			}
		})
	}
}

// TestModelRandomWalk walks long random paths with more faults than the
// exhaustive search can afford: sampled, fixed memory.
func TestModelRandomWalk(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	cfg := &config{name: "random walk", b: scaled, faults: allFaults() &^ menu(fWriteRejOK), F: 5, K: 4, G: 2,
		mk: newPlain, liveness: true, masks: masks(),
		timeout: time.Duration(envInt("SYNHA_MODEL_WALK_SECONDS", 15)) * time.Second}
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0), md.fresh(-1)}
	seed := uint64(envInt("SYNHA_MODEL_SEED", int(time.Now().UnixNano()%1_000_000)))
	rep := walk(cfg, seed, int64(envInt("SYNHA_MODEL_WALK_STEPS", 10_000_000)), 0.03, 4000)
	logReport(t, rep)
	if len(rep.viol) > 0 {
		t.Errorf("the random walk (seed %d) found %d kinds of violation", seed, len(rep.viol))
	}
}

// --- mutations: the model must find a bug planted in the machine ------------------

type mutant struct {
	in      machine
	kind    string
	p       serve.Params
	keep    bool
	lastRev int64 // the revision the last claim compared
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
			s.SynapseRunning, m.keep = false, true
			e = s
		}
	case "forget-start-error", "release-ignores-doubt":
		// A start that returned an error is taken as never made.
		if r, ok := e.(serve.StartResult); ok && !r.Started && !r.NotSent {
			r.NotSent = true
			e = r
		}
	case "forget-persisted-doubt":
		// A start in flight at the last process's end is forgotten.
		if s, ok := e.(serve.Start); ok {
			s.Disk.StartInDoubt = false
			e = s
		}
	case "lease-mono-only":
		// The lease is kept on the monotonic clock only: the reads and
		// answers that confirm it carry no wall time.
		switch v := e.(type) {
		case serve.Read:
			v.At = noWall(v.At)
			e = v
		case serve.Patroni:
			v.At = noWall(v.At)
			e = v
		case serve.Postgres:
			v.At = noWall(v.At)
			e = v
		}
	case "indoubt-as-rejected":
		if w, ok := e.(serve.Wrote); ok && w.Result == serve.InDoubt {
			w.Result = serve.Rejected
			e = w
		}
	case "ignore-token-delete-failure":
		// A start token's failed delete is taken as done.
		if d, ok := e.(serve.TokenDeleted); ok && !d.OK {
			d.OK = true
			e = d
		}
	case "token-gone-on-restart":
		// At start, an earlier process's token is taken as gone, whether
		// the delete worked or not.
		if s, ok := e.(serve.Start); ok && !s.TokenGone {
			s.TokenGone = true
			e = s
		}
	case "indoubt-as-acked":
		// A write whose answer was lost is taken as written.
		if w, ok := e.(serve.Wrote); ok && w.Result == serve.InDoubt {
			w.Result, w.Rev = serve.Acked, m.lastRev+1
			e = w
		}
	}
	in, acts := m.in.Step(now, e)
	m.in = in
	out := acts[:0:0]
	for _, a := range acts {
		if c, ok := a.(serve.Claim); ok {
			m.lastRev = c.Rev
		}
		if _, ok := a.(serve.StopSynapse); ok && m.keep {
			// Kept, unconditionally: never stopped.
			continue
		}
		out = append(out, a)
	}
	return m, out
}

func (m mutant) q(now serve.Clock) serve.Clock { return now }

func (m mutant) MayRun(now serve.Clock) bool   { return m.keep || m.in.MayRun(m.q(now)) }
func (m mutant) MayStart(now serve.Clock) bool { return m.in.MayStart(m.q(now)) }
func (m mutant) NeedStop(now serve.Clock) bool { return !m.keep && m.in.NeedStop(m.q(now)) }
func (m mutant) InDoubt(now serve.Clock) bool  { return m.in.InDoubt(m.q(now)) }
func (m mutant) StartSeq() uint64              { return m.in.StartSeq() }
func (m mutant) Disk() serve.Persisted         { return m.in.Disk() }
func (m mutant) WhyNot(now serve.Clock) string {
	if m.keep {
		return ""
	}
	return m.in.WhyNot(m.q(now))
}
func (m mutant) encode(e *enc) { m.in.encode(e); e.bit(m.keep); e.i(m.lastRev) }

// TestModelFindsMutations plants one bug at a time and requires the search to
// find a violation; it is the model's check on itself. Each starts from a
// script (model_scenario_test.go) that reaches the shape its bug needs, with
// the plain machine; the mutant then takes over both nodes, and every
// continuation with the given faults is searched.
func TestModelFindsMutations(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	for _, tc := range mutationCases() {
		t.Run(tc.kind, func(t *testing.T) {
			found, _ := runMutation(t, tc, scaled, 0, 20*time.Second)
			switch {
			case tc.safe && found != "":
				t.Errorf("a mutation held to be safe has a violation: %s", found)
			case !tc.safe && found == "":
				t.Errorf("the model did not find the planted bug %q", tc.kind)
			}
		})
	}
}

// mutationCase is one planted bug: the mutant, a root and a scripted prefix
// that reach the shape it needs, and the faults searched from there.
type mutationCase struct {
	kind   string
	root   func(md *model) *world
	prefix func(s *script)
	faults uint32
	F, K   int // more of them than the prefix used
	// safe: not a bug in this design; the search must find nothing.
	safe bool
}

func mutationCases() []mutationCase {
	fresh := func(md *model) *world { return md.fresh(0) }
	claimAndStart := func(s *script) {
		s.do("a:poll")
		s.do("a:lin")
		s.do("a:deliver-r")
		s.do("a:deliver-p", "a:claim-sent")
		s.do("a:eval", "a:commit")
		s.do("a:deliver-w")
	}
	return []mutationCase{
		{kind: "skip-wait", root: aServing, prefix: func(s *script) {
			s.do("a:freeze", "label:frozen for 9")
			s.do("lock:b")
		}},
		{kind: "keep-on-restart", root: aServing, prefix: func(s *script) {
			s.do("a:crash")
			s.do("lock:b")
		}},
		// A start that returned an error taken as never made: its token
		// (D33) is still deleted before anything counts Synapse down, and a
		// start carried out late finds no token.
		{kind: "forget-start-error", root: fresh, prefix: func(s *script) {
			claimAndStart(s)
			s.do("a:start-request")
			s.do("a:start-slow")
		}, K: 1, safe: true},
		{kind: "ignore-token-delete-failure", root: fresh, prefix: func(s *script) {
			claimAndStart(s)
			s.do("a:start-request")
			s.do("a:start-slow")
		}, faults: menu(fTokenFail), F: 1, K: 1},
		// An earlier process's token taken as gone at a restart whose delete
		// failed: the token's boot deadline (the lease's stop at its grant)
		// cannot move, and a release needs a new claim whose wait outlasts
		// it, so no start can come up under a released record. It was found
		// only through the stale token of TestModelScenarioStaleTokenAfterAWallStep,
		// before the boot deadline.
		{kind: "token-gone-on-restart", root: fresh, safe: true, prefix: func(s *script) {
			claimAndStart(s)
			s.do("a:start-request", "a:crash", "label:; CRASH; FAULT")
			s.do("a:restart", "a:token-fail")
			s.do("a:start-slow")
		}, faults: menu(fWallStep), F: 1, K: 1},
		{kind: "lease-mono-only", root: aServing, prefix: func(s *script) {
			s.tick() // a renews its lease under the mutant
			s.do("a:suspend", "label:suspended for 9")
			s.do("lock:b", "a:patroni-hung")
		}, faults: menu(fReadFail), F: 2},
		{kind: "indoubt-as-acked", root: fresh, prefix: func(s *script) {
			s.do("a:poll")
			s.do("a:lin")
			s.do("a:deliver-r")
			s.do("a:deliver-p", "a:claim-sent")
			s.do("a:write-stray")
		}, K: 1},
		// A write whose answer was lost taken as refused: a claim that
		// landed unbeknown is never served under (rule 1), and the next
		// claim over it waits a full W; a release that landed unbeknown only
		// releases a record whose Synapse is down. It costs liveness (a
		// wait), not safety.
		{kind: "indoubt-as-rejected", root: fresh, faults: menu(fWriteLost, fWriteStray, fPatNo), F: 2, K: 1, safe: true},
	}
}

// runMutation plants tc's bug, runs its prefix and searches every
// continuation with bounds b; it returns the first violation found ("" none)
// and the search's report (nil when the prefix found it).
func runMutation(t *testing.T, tc mutationCase, b bounds, workers int, timeout time.Duration) (string, *report) {
	t.Helper()
	s := newScript(t, scaled, tc.root)
	// The mutant from here on, for restarts in the prefix too; a violation
	// the prefix reaches is found.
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
		t.Logf("found by the script: %s", s.got)
		return s.got, nil
	}
	root := s.w.clone()
	root.tags, root.viol, root.steps = nil, "", 0
	cfg := &config{name: "mutation " + tc.kind, b: b, faults: tc.faults, F: root.faults + tc.F, K: root.moves + tc.K,
		G: root.ops, mk: mutation(tc.kind), first: !tc.safe, liveness: true, tableBits: 23, workers: workers,
		timeout: timeout, masks: masks()}
	cfg.roots = []*world{root}
	rep := search(cfg)
	logReport(t, rep)
	for _, v := range rep.viol {
		return v.msg, rep
	}
	return "", rep
}

// wrap puts a running plain machine under the config's mutation.
func (md *model) wrap(m machine) machine {
	if p, ok := m.(plain); ok {
		if mm, ok := md.cfg.mk(serve.Params{}).(mutant); ok {
			mm.in, mm.p = p, md.b.params("")
			return mm
		}
	}
	return m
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
	w3 := md.settled(w2, 0, 2*md.W()+md.b.H)
	w4 := md.settled(w3, 0, 2)
	if md.key(w3) != md.key(w4) {
		t.Errorf("a steady world encodes differently a unit later:\n%s\n%s", md.summary(w3), md.summary(w4))
	}
	if !strings.Contains(md.summary(w2), "may run") {
		t.Fatalf("the settled world does not serve: %s", md.summary(w2))
	}
}

// TestModelRawObservations drives the machine with observations taken while
// a start is in flight, which the doc comment of serve.Synapse allows ("begun
// when StartSeq was Seq") and the agent's gate never produces (it serializes
// observations and starts). Opt in: SYNHA_MODEL_RAW_OBS=1.
func TestModelRawObservations(t *testing.T) {
	if envInt("SYNHA_MODEL_RAW_OBS", 0) == 0 {
		t.Skip("opt in with SYNHA_MODEL_RAW_OBS=1")
	}
	cfg := &config{name: "raw observations", b: scaled, faults: menu(fPatNo, fStartSlow, fStartFail), F: 1, K: 1, G: 1,
		mk: newPlain, rawObs: true, first: true, tableBits: 23, timeout: time.Minute, masks: masks()}
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0)}
	rep := search(cfg)
	logReport(t, rep)
	if len(rep.viol) > 0 {
		t.Errorf("observations taken during a start break the machine")
	}
}
