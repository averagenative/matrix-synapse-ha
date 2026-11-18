package serve_test

// The pair sweep: complete two-fault coverage by decomposition. A trace with
// at most two faults uses at most two fault kinds, so one exhaustive search
// per unordered pair of kinds {A, B} (A = B included), each allowing at most
// one fault of A and one of B (two of A when A = B), together cover "two
// faults of any kinds" with the same lock moves and operator commands, when
// every pair's search completes.
//
// Opt in, one sweep process at a time, under a memory cap:
//
//	(ulimit -v 5000000; SYNHA_MODEL_SWEEP=<dir> SYNHA_MODEL_MAX_HEAP_GB=4 \
//	  nice -n 15 go test ./internal/serve/ -run TestModelSweep -timeout 0 -v)
//
// Each pair's result is appended to <dir>/results.tsv as it finishes, with
// the hash of serve.go it ran against; a pair already recorded for the
// current hash is skipped, so the sweep resumes after an interruption. Pairs
// whose results are for another hash (stale) run first, the most recently
// recorded first; then the pairs never run, in a fixed order, the
// historically dangerous kinds first. When serve.go changes during the
// sweep, the test stops (its binary is of the old code); run it again. A
// pair that does not complete is split by the node each fault strikes. When
// every pair of the dangerous kinds (and its splits) has a result for the
// current hash it writes <dir>/milestone-dangerous-K<m>G<o>, and when every
// pair has, <dir>/done-K<m>G<o>.
//
//	SYNHA_MODEL_SWEEP_MOVES, _OPS     lock moves and operator commands per pair (default 1, 0)
//	SYNHA_MODEL_SWEEP_MINUTES         a pair's time limit (default 15)
//	SYNHA_MODEL_SWEEP_BITS            its visited table, 2^bits slots (default 27, at most 27)
//	SYNHA_MODEL_SWEEP_WORKERS         workers (default 8)
//	SYNHA_MODEL_SWEEP_MAX             stop after this many jobs (default all)
//	SYNHA_MODEL_SWEEP_STOP            1: stop after a job that found a violation, and at the milestone
//	                                  (every pair of the dangerous kinds, and its splits, has a result)
//	SYNHA_MODEL_SWEEP_FIRST           fault kinds whose pairs run first (comma separated)
//	SYNHA_MODEL_SWEEP_DEFER           fault kinds whose pairs run last

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// sweepDanger are the kinds that broke the machine before, run against each
// other first.
var sweepDanger = []fault{fWriteLost, fWriteStray, fCrash, fReboot, fStartFail, fStartSlow, fTokenFail,
	fWallStep, fPatNo, fPatHung, fRestore}

// sweepPairs is every unordered pair of fault kinds, in the sweep's order.
func sweepPairs() [][2]fault {
	var rest []fault
	for f := fault(0); f < nFaults; f++ {
		if !slices.Contains(sweepDanger, f) {
			rest = append(rest, f)
		}
	}
	var out [][2]fault
	for i, a := range sweepDanger {
		for _, b := range sweepDanger[i:] {
			out = append(out, [2]fault{a, b})
		}
	}
	for _, a := range sweepDanger {
		for _, b := range rest {
			out = append(out, [2]fault{a, b})
		}
	}
	for i, a := range rest {
		for _, b := range rest[i:] {
			out = append(out, [2]fault{a, b})
		}
	}
	return out
}

func pairName(p [2]fault) string { return faultNames[p[0]] + "+" + faultNames[p[1]] }

// serveHash is the hash of the machine's source as it is now.
func serveHash(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("serve.go")
	if err != nil {
		t.Fatalf("reading serve.go: %v", err)
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:8])
}

type sweepRecord struct {
	at     time.Time
	hash   string
	pair   string
	status string
	line   int
}

// sweepResults reads the results file: the latest record of each pair.
func sweepResults(t *testing.T, path string) map[string]sweepRecord {
	t.Helper()
	out := map[string]sweepRecord{}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return out
	}
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for n := 0; sc.Scan(); n++ {
		fs := strings.Split(sc.Text(), "\t")
		if len(fs) < 3 || strings.HasPrefix(fs[0], "#") {
			continue
		}
		at, _ := time.Parse(time.RFC3339, fs[0])
		st := ""
		if len(fs) > 4 {
			st = fs[4]
		}
		out[fs[2]] = sweepRecord{at: at, hash: fs[1], pair: fs[2], status: st, line: n}
	}
	return out
}

// allFresh: every job has a result for hash.
func allFresh(recs map[string]sweepRecord, hash string, jobs []sweepJob) bool {
	for _, j := range jobs {
		if recs[j.key].hash != hash {
			return false
		}
	}
	return true
}

func TestModelSweep(t *testing.T) {
	dir := os.Getenv("SYNHA_MODEL_SWEEP")
	if dir == "" {
		t.Skip("opt in with SYNHA_MODEL_SWEEP=<results directory>")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	results := filepath.Join(dir, "results.tsv")
	hash := serveHash(t)
	moves, ops := envInt("SYNHA_MODEL_SWEEP_MOVES", 1), envInt("SYNHA_MODEL_SWEEP_OPS", 0)
	limit := time.Duration(envInt("SYNHA_MODEL_SWEEP_MINUTES", 15)) * time.Minute
	bits := min(max(envInt("SYNHA_MODEL_SWEEP_BITS", 27), 16), 27)
	workers := envInt("SYNHA_MODEL_SWEEP_WORKERS", 8)
	key := func(p [2]fault) string { return fmt.Sprintf("%s/K%d/G%d", pairName(p), moves, ops) }

	recs := sweepResults(t, results)
	f, err := os.OpenFile(results, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if len(recs) == 0 {
		fmt.Fprintf(f, "# time\tserve.go\tpair/moves/ops[/split]\tstates\tresult\twhy\tviolations\tseconds\theap MB\tdepth\tmax T\tmasks\n")
	}
	maxJobs := envInt("SYNHA_MODEL_SWEEP_MAX", 0)
	ran := 0
	// run runs the jobs not recorded for this hash, stale ones first; false
	// when the sweep stops (serve.go changed, or the job limit).
	run := func(jobs []sweepJob) bool {
		var stale, never []sweepJob
		for _, j := range jobs {
			switch r, ok := recs[j.key]; {
			case !ok:
				never = append(never, j)
			case r.hash != hash:
				stale = append(stale, j)
			}
		}
		sort.SliceStable(stale, func(i, k int) bool { return recs[stale[i].key].line > recs[stale[k].key].line })
		todo := append(stale, never...)
		t.Logf("serve.go %s: %d of %d jobs to run (%d stale, %d never run)", hash, len(todo), len(jobs), len(stale), len(never))
		for _, j := range todo {
			if h := serveHash(t); h != hash {
				t.Logf("serve.go changed (%s, this binary is of %s): stopping; run the sweep again", h, hash)
				return false
			}
			if maxJobs > 0 && ran >= maxJobs {
				t.Logf("stopped after %d jobs (SYNHA_MODEL_SWEEP_MAX)", maxJobs)
				return false
			}
			ran++
			line := runSweepJob(t, dir, hash, j, moves, ops, bits, workers, limit)
			if _, err := fmt.Fprintln(f, line); err != nil {
				t.Fatal(err)
			}
			_ = f.Sync()
			recs = sweepResults(t, results)
			t.Logf("%s", line)
			if envInt("SYNHA_MODEL_SWEEP_STOP", 0) != 0 && !strings.Contains(line, "\tnone\t") {
				t.Logf("stopping at a violation (SYNHA_MODEL_SWEEP_STOP)")
				return false
			}
		}
		return true
	}
	// The groups, in order: pairs of the kinds named first (to rerun what a
	// change touched), the dangerous kinds against each other, the rest;
	// then, in the same order, the pairs with a deferred kind. Each group's
	// pairs run, then the splits of those that did not complete.
	firstKinds := faultMenu(os.Getenv("SYNHA_MODEL_SWEEP_FIRST"))
	deferKinds := faultMenu(os.Getenv("SYNHA_MODEL_SWEEP_DEFER"))
	has := func(m uint32, p [2]fault) bool { return m&(1<<p[0]|1<<p[1]) != 0 }
	danger := func(p [2]fault) bool { return slices.Contains(sweepDanger, p[0]) && slices.Contains(sweepDanger, p[1]) }
	var groups [5][][2]fault
	for _, p := range sweepPairs() {
		g := 2
		switch {
		case has(firstKinds, p):
			g = 0
		case has(deferKinds, p) && danger(p):
			g = 3
		case has(deferKinds, p):
			g = 4
		case danger(p):
			g = 1
		}
		groups[g] = append(groups[g], p)
	}
	splitsOf := func(ps [][2]fault) []sweepJob {
		var out []sweepJob
		for _, p := range ps {
			if r := recs[key(p)]; r.hash == hash && r.status != "complete" {
				out = append(out, splitJobs(p, key(p))...)
			}
		}
		return out
	}
	// recorded: every job of the pairs ps (and of their splits) has a result
	// for hash, complete or not.
	recorded := func(ps [][2]fault) bool {
		var jobs []sweepJob
		for _, p := range ps {
			jobs = append(jobs, pairJob(p, key(p)))
		}
		return allFresh(recs, hash, jobs) && allFresh(recs, hash, splitsOf(ps))
	}
	var dangerous [][2]fault
	for _, p := range sweepPairs() {
		if danger(p) {
			dangerous = append(dangerous, p)
		}
	}
	pass := fmt.Sprintf("K%dG%d", moves, ops)
	for _, g := range groups {
		var jobs []sweepJob
		for _, p := range g {
			jobs = append(jobs, pairJob(p, key(p)))
		}
		if !run(jobs) || !run(splitsOf(g)) {
			return
		}
		marker := filepath.Join(dir, "milestone-dangerous-"+pass)
		if b, _ := os.ReadFile(marker); strings.TrimSpace(string(b)) != hash && recorded(dangerous) {
			_ = os.WriteFile(marker, []byte(hash+"\n"), 0o644)
			t.Logf("milestone: every pair of the dangerous kinds (and its splits) has a result for serve.go %s", hash)
			if envInt("SYNHA_MODEL_SWEEP_STOP", 0) != 0 {
				return
			}
		}
	}
	if serveHash(t) == hash && recorded(sweepPairs()) {
		_ = os.WriteFile(filepath.Join(dir, "done-"+pass), []byte(hash+"\n"), 0o644)
		t.Logf("every pair and split has a result for serve.go %s", hash)
	}
}

// sweepJob is one search of the sweep: a pair of fault kinds, and for a
// split, the faults each node may take.
type sweepJob struct {
	key      string
	pair     [2]fault
	nodeCaps *[nFaults][2]uint8
}

func pairJob(p [2]fault, key string) sweepJob { return sweepJob{key: key, pair: p} }

// nodeBound: a fault of kind f strikes one node (a store restore does not).
func nodeBound(f fault) bool { return f != fRestore }

// splitJobs splits a pair by the node each fault strikes: four ways for two
// node-bound kinds, three for a kind with itself (both on a, both on b, one
// on each), two when only one kind is node-bound, none when neither is.
func splitJobs(p [2]fault, key string) []sweepJob {
	var out []sweepJob
	add := func(desc string, set func(c *[nFaults][2]uint8)) {
		c := new([nFaults][2]uint8)
		for f := range c {
			c[f] = [2]uint8{2, 2}
		}
		set(c)
		out = append(out, sweepJob{key: key + "/split=" + desc, pair: p, nodeCaps: c})
	}
	a, b := p[0], p[1]
	switch {
	case a == b && nodeBound(a):
		add("aa", func(c *[nFaults][2]uint8) { c[a] = [2]uint8{2, 0} })
		add("bb", func(c *[nFaults][2]uint8) { c[a] = [2]uint8{0, 2} })
		add("ab", func(c *[nFaults][2]uint8) { c[a] = [2]uint8{1, 1} })
	case nodeBound(a) && nodeBound(b):
		for _, x := range []int{0, 1} {
			for _, y := range []int{0, 1} {
				add(names[x]+names[y], func(c *[nFaults][2]uint8) {
					c[a], c[b] = [2]uint8{}, [2]uint8{}
					c[a][x], c[b][y] = 1, 1
				})
			}
		}
	case nodeBound(a) || nodeBound(b):
		g := a
		if !nodeBound(a) {
			g = b
		}
		for _, x := range []int{0, 1} {
			add(names[x], func(c *[nFaults][2]uint8) { c[g] = [2]uint8{}; c[g][x] = 1 })
		}
	}
	return out
}

// runSweepJob runs one job and returns its result line.
func runSweepJob(t *testing.T, dir, hash string, j sweepJob, moves, ops, bits, workers int, limit time.Duration) string {
	t.Helper()
	p := j.pair
	caps := new([nFaults]uint8)
	caps[p[0]]++
	caps[p[1]]++
	cfg := &config{name: j.key, b: scaled, faults: menu(p[0], p[1]), F: 2, K: moves, G: ops, caps: caps, nodeCaps: j.nodeCaps,
		mk: newPlain, liveness: true, tableBits: bits, workers: workers, timeout: limit, masks: masks()}
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0)}
	runtime.GC()
	debug.FreeOSMemory()
	rep := search(cfg)
	status, why := "complete", "-"
	if !rep.complete {
		status, why = "INCOMPLETE", rep.stopped
		if why == "" {
			why = fmt.Sprintf("%d states past the depth cap", rep.truncated)
		}
	}
	var vs []string
	for k, v := range rep.viol {
		vs = append(vs, fmt.Sprintf("%s(%d)", k, v.n))
	}
	sort.Strings(vs)
	viol := "none"
	if len(vs) > 0 {
		viol = strings.Join(vs, ",")
		tr := filepath.Join(dir, fmt.Sprintf("trace-%s-%s.txt", strings.NewReplacer("/", "-", "=", "-").Replace(j.key), hash))
		if err := os.WriteFile(tr, []byte(rep.String()+"\n"+rep.traces()), 0o644); err != nil {
			t.Errorf("writing %s: %v", tr, err)
		}
		t.Errorf("%s: %s (trace in %s)", j.key, viol, tr)
	}
	var ms []string
	for k, on := range cfg.masks {
		if on {
			ms = append(ms, k)
		}
	}
	sort.Strings(ms)
	return strings.Join([]string{time.Now().UTC().Format(time.RFC3339), hash, j.key, strconv.FormatInt(rep.states, 10),
		status, why, viol, strconv.Itoa(int(rep.elapsed.Seconds())), strconv.FormatUint(rep.heapMax>>20, 10),
		strconv.Itoa(rep.depth), strconv.Itoa(rep.maxT), strings.Join(ms, ",")}, "\t")
}
