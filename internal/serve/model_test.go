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
	lastRev int64  // the revision the last claim compared
	relOp   uint64 // the op of the last release
}

func mutation(kind string) func(serve.Params) machine {
	return func(p serve.Params) machine { return mutant{in: newPlain(p), kind: kind, p: p} }
}

func noWall(c serve.Clock) serve.Clock { c.Wall = time.Time{}; return c }

func noBoot(c serve.Clock) serve.Clock { c.Boot = serve.Boot{}; return c }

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
		// answers that confirm it carry no wall or boot time.
		switch v := e.(type) {
		case serve.Read:
			v.At = noBoot(noWall(v.At))
			e = v
		case serve.Patroni:
			v.At = noBoot(noWall(v.At))
			e = v
		case serve.Postgres:
			v.At = noBoot(noWall(v.At))
			e = v
		}
	case "lease-no-boot":
		// The lease is kept on the monotonic and the wall clock, as before
		// it ended on the boot clock too: the reads that confirm it carry no
		// boot time.
		if v, ok := e.(serve.Read); ok {
			v.At = noBoot(v.At)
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
	case "release-doubt-as-notsent":
		// A release whose answer was lost is taken as certainly not
		// applied (as a write the store refused): a resume then serves
		// again under a record whose release may still land.
		if w, ok := e.(serve.Wrote); ok && w.Result == serve.InDoubt && w.Op == m.relOp {
			w.Result = serve.NotSent
			e = w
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
		if r, ok := a.(serve.Release); ok {
			m.relOp = r.Op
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
func (m mutant) encode(e *enc) { m.in.encode(e); e.bit(m.keep); e.i(m.lastRev); e.u(m.relOp) }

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
		t.Run(tc.name(), func(t *testing.T) {
			found, _ := runMutation(t, tc, scaled, 0, 20*time.Second)
			switch {
			case tc.safe && found != "":
				t.Errorf("a mutation held to be safe has a violation: %s", found)
			case !tc.safe && found == "":
				t.Errorf("the model did not find the planted bug %q", tc.name())
			case !tc.safe && !strings.HasPrefix(found, tc.by):
				t.Errorf("the planted bug %q was found by another check than %s: %s", tc.name(), tc.by, found)
			}
			if tc.needs != 0 {
				without := tc
				without.faults, without.safe = tc.faults&^tc.needs, true
				v, rep := runMutation(t, without, scaled, 0, 60*time.Second)
				switch {
				case v != "":
					t.Errorf("found without the faults the bug needs, too: %s", v)
				case rep == nil || !rep.complete:
					t.Errorf("the search without the faults the bug needs did not complete")
				}
			}
		})
	}
}

// mutationCase is one planted bug: the mutant, a root and a scripted prefix
// that reach the shape it needs, and the faults searched from there.
type mutationCase struct {
	kind    string
	root    func(md *model) *world
	prefix  func(s *script)
	faults  uint32
	F, K, G int // more of them than the prefix used
	// safe: not a bug in this design; the search must find nothing.
	safe bool
	// variant: another case of the same mutant (its subtest kind/variant).
	variant string
	// needs: faults without which the search must find nothing (a check
	// that the bug is found only along the path the case is for).
	needs uint32
	// by: the check that must find it (a prefix of the violation), if any.
	by string
}

func (tc mutationCase) name() string {
	if tc.variant != "" {
		return tc.kind + "/" + tc.variant
	}
	return tc.kind
}

func mutationCases() []mutationCase {
	fresh := func(md *model) *world { return md.fresh(0) }
	// releaseInFlight: a claims, gives its record up as it commits, and
	// sends the release.
	releaseInFlight := func(s *script) {
		s.do("a:poll")
		s.do("a:lin")
		s.do("a:deliver-r")
		s.do("a:deliver-p", "a:claim-sent")
		s.do("a:giveup")
		s.do("a:eval", "a:commit")
		s.do("a:deliver-w", "a:release-sent")
	}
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
		// A suspend that the monotonic clock does not see, then a backward
		// wall step at the resume and a read that fails: the monotonic and
		// the wall clock both leave a's lease running while b, after its
		// wait, serves (found while triaging the wall-step + store-restore
		// trace; the lease ends on the boot clock too since).
		{kind: "lease-no-boot", root: aServing, prefix: func(s *script) {
			s.tick() // a renews its lease under the mutant
			s.do("a:suspend", "label:suspended for 9")
			s.do("lock:b", "a:patroni-hung")
			for !s.w.live(0) {
				s.tick()
			}
			s.do("a:poll", "a:wall-step", "label:steps -7")
			s.do("a:read-fail")
		}, faults: menu(fReadFail), F: 1},
		// The same, with the step left to the search: a's lease has run
		// out on the wall clock while a was suspended (its monotonic clock
		// stood still), and only a step back brings it back. The path to the
		// bug goes through an expired stored wall time that comes back under
		// its threshold, which bounds.wallHorizon is about; without wall
		// steps the search finds nothing.
		{kind: "lease-no-boot", variant: "step-searched", root: aServing, prefix: func(s *script) {
			s.tick()
			s.do("a:suspend", "label:suspended for 9")
			s.do("lock:b", "a:patroni-hung")
			for !s.w.live(0) {
				s.tick()
			}
		}, faults: menu(fReadFail, fWallStep), F: 2, needs: menu(fWallStep)},
		// Rule 4's exception (EtcdNoSpace): a switchover's release whose
		// answer was lost, taken as not applied, lets the resume serve again
		// under a record whose release lands later.
		{kind: "release-doubt-as-notsent", root: aServing, prefix: func(s *script) {
			s.do("a:giveup")
			s.until("a's release is sent", 3, func(w *world) bool {
				return w.n[0].write != nil && w.n[0].write.release && !w.n[0].write.evald
			})
			s.do("a:write-stray")
			s.until("the lost answer is delivered", 3, func(w *world) bool { return w.n[0].write == nil })
			s.do("a:resume")
		}},
		// The same with the resume left to the search: an operator command
		// at any unit (the mutant for the sweep's operator time split,
		// TestModelSplitCrossCheck).
		{kind: "release-doubt-as-notsent", variant: "resume-searched", root: aServing, prefix: func(s *script) {
			s.do("a:giveup")
			s.until("a's release is sent", 3, func(w *world) bool {
				return w.n[0].write != nil && w.n[0].write.release && !w.n[0].write.evald
			})
			s.do("a:write-stray")
			s.until("the lost answer is delivered", 3, func(w *world) bool { return w.n[0].write == nil })
		}, G: 1},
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
		// The store compares a write's revision only, not the record's
		// value (as before D34's value compare): after a restore reuses
		// revisions, a's release sent before it, left in the network by a
		// crash, lands on the record a's next process claimed on the same
		// revision, while that process starts Synapse (the pair sweep's
		// crash + store-restore trace, TestModelScenarioStaleReleaseAfterARestore).
		// The bug is not in the machine: the mutant is the plain machine,
		// the store is planted (config.revOnly). The prefix makes the
		// restore, with the release in flight, and leaves the crash to the
		// search: without it a's release is evaluated by the restored
		// store, where it fails, before a claims again (needs). (A crash
		// before the restore does not do it: writes in the network die
		// with the old store.) Searching the restore too found the bug
		// only by chance of the search's order: not in 20 s on one CPU.
		{kind: "store-revision-only", root: fresh, prefix: func(s *script) {
			releaseInFlight(s)
			s.do("a:store-restore")
		}, faults: menu(fCrash), F: 1, needs: menu(fCrash), by: "S3"},
		// Without a restore revisions are never reused, and a's release
		// left in the network by a crash never lands on a later record.
		{kind: "store-revision-only", variant: "no-restore", root: fresh, prefix: releaseInFlight,
			faults: menu(fCrash), F: 1, safe: true},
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
		t.Logf("found by the script: %s", s.got)
		return s.got, nil
	}
	root := s.w.clone()
	root.tags, root.viol, root.steps = nil, "", 0
	cfg := &config{name: "mutation " + tc.kind, b: b, faults: tc.faults, F: root.faults + tc.F, K: root.moves + tc.K,
		G: root.ops + tc.G, mk: mutation(tc.kind), revOnly: revOnly, first: !tc.safe, liveness: true, tableBits: 23, workers: workers,
		timeout: timeout, masks: masks(), noSymmetry: envInt("SYNHA_MODEL_NOSYM", 0) != 0}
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

// TestModelMirrorIsTheSwappedEncoding checks the premise of node symmetry:
// a world reached by a script and the world its mirror image reaches (a and
// b exchanged, from the mirrored root) encode as each other's swap, at every
// step. Symmetry merges a world with its mirror; that is sound only when the
// swapped encoding is the mirror world's own encoding (every name the
// machine and the world hold is exchanged, and the per-node parts trade
// places). Steps are tags separated by "|"; "next" lets a unit pass.
func TestModelMirrorIsTheSwappedEncoding(t *testing.T) {
	// The store's transitions (a restore) are a world's, tagged with a.
	mirror := strings.NewReplacer("a:store-restore", "a:store-restore", "a:", "b:", "b:", "a:", "lock:a", "lock:b", "lock:b", "lock:a")
	scripts := map[string][]string{
		// The write-stray + store-restore trace (8699bd6a), but for the
		// commit of b's claim in flight, which the store's value compare
		// refuses since (D34; TestModelScenarioClaimOverAnUndoneRelease).
		"claim over an undone release": {
			"a:poll", "a:lin", "a:deliver-r", "a:deliver-p|a:claim-sent", "b:poll", "a:eval|a:commit", "a:deliver-w",
			"a:start-request", "b:lin", "b:deliver-r", "b:deliver-p", "b:deliver-o", "a:deliver-o", "lock:b", "next",
			"a:poll", "a:lin", "a:deliver-r", "a:deliver-p", "a:deliver-s|a:token-delete|end:[DeleteToken(gen 1)]",
			"a:deliver-k", "label:Release(", "a:eval|a:commit", "a:deliver-w", "b:poll", "b:lin", "b:deliver-r",
			"b:deliver-p|b:claim-sent", "b:deliver-o", "a:store-restore", "b:write-stray", "next", "b:deliver-w",
			"b:poll", "b:lin", "b:deliver-r|b:claim-sent", "b:eval|b:commit", "b:lin", "b:deliver-r",
		},
		// The wall-step + store-restore trace (0963a334).
		"restart under an erased record": {
			"b:poll", "b:lin", "b:deliver-r", "b:deliver-p", "b:deliver-o", "a:poll", "a:lin", "a:deliver-r",
			"a:deliver-p|a:claim-sent", "a:deliver-o", "a:eval|a:commit", "a:deliver-w", "a:start-request", "next",
			"a:poll|a:wall-step|label:steps +7", "a:lin", "label:a: engine: the engine starts the container (op 2)",
			"a:guard", "a:deliver-r", "a:deliver-p", "a:deliver-o", "a:deliver-s", "lock:b", "b:poll", "a:store-restore",
			"b:lin", "b:deliver-r", "b:deliver-p|b:claim-sent", "b:deliver-o", "b:eval|b:commit", "b:deliver-w",
			"b:start-request", "next", "a:synapse-down", "a:deliver-x", "a:start-request", "a:synapse-up", "b:synapse-up",
		},
	}
	for name, steps := range scripts {
		t.Run(name, func(t *testing.T) {
			s0 := newScript(t, scaled, func(md *model) *world { return md.fresh(0) })
			s1 := newScript(t, scaled, func(md *model) *world { return md.fresh(1) })
			s0.expect, s1.expect = "*", "*" // the overlap at the end is excused
			check := func(after string) {
				t.Helper()
				if s0.md.hash(s0.w, true) != s1.md.hash(s1.w, false) || s0.md.hash(s0.w, false) != s1.md.hash(s1.w, true) {
					t.Fatalf("after %q the mirror world does not encode as the swap:\n  %s\n  %s", after, s0.md.summary(s0.w), s1.md.summary(s1.w))
				}
			}
			check("the root")
			for _, st := range steps {
				if st == "next" {
					s0.next()
					s1.next()
				} else {
					s0.do(strings.Split(st, "|")...)
					s1.do(strings.Split(mirror.Replace(st), "|")...)
				}
				check(st)
			}
		})
	}
}
