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
// Each job's result is appended to <dir>/results.tsv as it finishes, with
// the hash of serve.go it ran against and the reductions it used; a job
// already recorded for the current hash is skipped, so the sweep resumes
// after an interruption. Jobs whose results are for another hash (stale) run
// first, the most recently recorded first; then those never run, in a fixed
// order, the historically dangerous kinds first. When serve.go changes during
// the sweep, the test stops (its binary is of the old code); run it again.
//
// A job that does not complete is refined, each step an exact split or an
// exact reduction, until one completes or nothing is left:
//  1. by the node each fault strikes (node symmetry off);
//  2. by which of the two kinds strikes first;
//  3. with the shorter horizon of bounds.shortHorizon, when neither kind is
//     a wall-clock step (exact by the argument there, cross-checked by
//     TestModelHorizonCrossCheck);
//  4. by how many faults have struck when Patroni's lock moves (0, 1, 2);
//  5. with the horizon one wall step needs (sweepWallH, 12), when one kind
//     is a wall-clock step and the other is not (exact by bounds.wallHorizon
//     and bounds.shortHorizon, checked by TestModelWallHorizon and
//     cross-checked by TestModelWallHorizonCrossCheck);
//  6. by the unit the first fault strikes in: one job for each of the
//     units 0 to timeUnits-1, and one for the rest; a job for the rest that
//     does not complete is split again the same way from its first unit,
//     while that is below timeUnitsMax;
//  7. under a first-fault window that cannot be split further, by the unit
//     the second fault strikes in, the same way, from the window's first
//     unit;
//  8. past timeUnitsMax, only a job levels 6 and 7 leave whole (its windows
//     are each one unit or a rest from timeUnitsMax on): the first fault's
//     rest window by unit again, its second-fault window kept; under a
//     first-fault window of one unit, the second fault's rest window; each
//     the same way, while the rest's first unit is below timeUnitsLate. A
//     job with one unit for each fault, or whose rest starts at
//     timeUnitsLate or later, is not split again: if it does not complete,
//     its pair is open;
//  9. in a pass with operator commands, only a job levels 1 to 8 leave
//     whole: by the unit the first command is given in (opSplit): the units
//     before the first fault's window in windows of timeUnits units from
//     unit 0, one job for each of the timeUnits units from its first unit
//     on, one for the rest; a window before it that does not complete, by
//     unit; a rest window by unit again while it starts less than
//     opUnitsMax units past the first fault's; under one unit for the
//     first command, by the unit of the second the same way. A job with one
//     unit for each command, or whose rest is past that, is not split
//     again: if it does not complete, its pair is open.
//
// Levels 6 to 9 cost no memory and are exact: model_split_test.go says why,
// and TestModelSplitCrossCheck checks it; TestSweepTimeSplitsPartition and
// TestSweepOpSplitsPartition check that the windows of each split partition
// its job's.
//
// A pair is covered when its job completes or every job it was refined into
// is covered. <dir>/coverage-K<m>G<o>-<hash>.txt says which pairs are, by
// what. When every pair of the dangerous kinds has a result (refinements
// included, none deferred: SYNHA_MODEL_SWEEP_LEVELS) it writes
// <dir>/milestone-dangerous-K<m>G<o>, and when every pair has,
// <dir>/done-K<m>G<o>.
//
//	SYNHA_MODEL_SWEEP_MOVES, _OPS     lock moves and operator commands per pair (default 1, 0)
//	SYNHA_MODEL_SWEEP_SET             "dangerous": only the pairs of the dangerous kinds; "with:k1,k2": only
//	                                  the pairs with one of those kinds (give it a directory of its own)
//	SYNHA_MODEL_SWEEP_MINUTES         a job's time limit (default 15)
//	SYNHA_MODEL_SWEEP_BITS            its visited table, 2^bits slots (default 27, at most 28: 2 GB,
//	                                  with SYNHA_MODEL_MAX_HEAP_GB=5); each result row records it
//	SYNHA_MODEL_SWEEP_WORKERS         workers (default 8)
//	SYNHA_MODEL_SWEEP_SCHEDULE        1: workers by the local clock instead (sweepWorkers)
//	SYNHA_MODEL_SWEEP_MAX             stop after this many jobs (default all)
//	SYNHA_MODEL_SWEEP_STOP            1: stop after a job that found a violation, and at the milestone
//	SYNHA_MODEL_SWEEP_LEVELS          refine no further than this level (default and at most sweepLevels:
//	                                  all); a pass run with fewer can be run again with more, and only the
//	                                  new refinements run. Until then the jobs left open only for want of
//	                                  those levels are DEFERRED: never covered, and the pass ends with
//	                                  "deferred past level" instead of "every pair and refinement"
//	SYNHA_MODEL_SWEEP_PRESPLIT        a job whose last this many searched siblings did not complete is not
//	                                  searched but split at once (presplit; default 2, 0: off): its row says
//	                                  SKIPPED, with 0 states, and it is refined like an INCOMPLETE job
//	SYNHA_MODEL_SWEEP_FIRST           fault kinds whose pairs run first (comma separated)
//	SYNHA_MODEL_SWEEP_DEFER           fault kinds whose pairs run last
//	SYNHA_MODEL_SWEEP_LAST            pairs (kind+kind, comma separated) that run after all the others,
//	                                  whatever their kinds (FIRST and DEFER order the rest)
//	SYNHA_MODEL_SWEEP_PAUSE           a pause file: while it exists no job starts, and a job running when
//	                                  it appears stops within about a second and is not recorded (it
//	                                  runs again); the test then ends with "sweep paused", and the
//	                                  driver (.notes/model-sweep/sweep-all.sh) waits for the file to go.
//	                                  The file holds the sweep only while it is fresh (pauseHolds:
//	                                  changed in the last pauseStale, 10 minutes, or a guarded-run.sh
//	                                  process is alive); a stale one is ignored, and the driver
//	                                  removes it. Its owner keeps a long pause by touching it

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
	"sync"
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

// sweepSkipped is the result of a job presplit did not search.
const sweepSkipped = "SKIPPED"

// presplit says why job j is not searched but split at once, or "": its
// last after searched siblings (its parent's other refinements with a
// result for hash, SKIPPED ones aside, in the order they were recorded)
// all ended INCOMPLETE, so it would most likely fill the table too, and the
// states it explored before that would be thrown away when it is split. A
// time window's siblings are its neighbours in time, which fill the table
// alike (2026-12-13: 44 of 44 such predictions on serve.go 07455be1's K1G0
// rows were right, 1 of 1 in its write-refused pass was wrong, at the cost
// of splitting a 37M-state job that completed).
//
// It is sound because a job's result covers something only when the job
// completes: an INCOMPLETE job, and so a SKIPPED one, is covered only when
// every job it is refined into is (coverage), and those hold all its
// traces (model_split_test.go). Only a job with refinements within the
// pass's levels is skipped: a SKIPPED job is never a leaf with nothing left
// to split, and never DEFERRED. A pair's own job (level 0) is never skipped.
func presplit(recs map[string]sweepRecord, hash string, j sweepJob, moves, maxLevel, after int) string {
	if after <= 0 || j.level == 0 || len(refine(j, moves, maxLevel)) == 0 {
		return ""
	}
	parent := j.key[:strings.LastIndex(j.key, "/")+1]
	var sibs []sweepRecord
	for k, r := range recs {
		if k != j.key && r.hash == hash && r.status != sweepSkipped && strings.HasPrefix(k, parent) &&
			!strings.Contains(k[len(parent):], "/") {
			sibs = append(sibs, r)
		}
	}
	if len(sibs) < after {
		return ""
	}
	sort.Slice(sibs, func(a, b int) bool { return sibs[a].line < sibs[b].line })
	for _, r := range sibs[len(sibs)-after:] {
		if r.status != "INCOMPLETE" {
			return ""
		}
	}
	return fmt.Sprintf("not searched: its last %d searched siblings did not complete, so it is split at once "+
		"and its refinements run instead (SYNHA_MODEL_SWEEP_PRESPLIT)", after)
}

// skippedLine is the results row of a job presplit did not search: result
// SKIPPED, 0 states, 0 seconds, and why. No violation is claimed for it
// ("none": nothing was searched); its refinements search its traces.
func skippedLine(hash string, j sweepJob, why string, bits int) string {
	return strings.Join([]string{time.Now().UTC().Format(time.RFC3339), hash, j.key, "0", sweepSkipped, why, "none",
		"0", "0", "0", "0", "-", j.reductions(), "0", fmt.Sprintf("2^%d", bits), sweepModel}, "\t")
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
	bits := min(max(envInt("SYNHA_MODEL_SWEEP_BITS", 27), 16), 28)
	workers := envInt("SYNHA_MODEL_SWEEP_WORKERS", 8)
	pause := os.Getenv("SYNHA_MODEL_SWEEP_PAUSE")
	maxLevel := min(max(envInt("SYNHA_MODEL_SWEEP_LEVELS", sweepLevels), 0), sweepLevels)
	key := func(p [2]fault) string { return fmt.Sprintf("%s/K%d/G%d", pairName(p), moves, ops) }

	recs := sweepResults(t, results)
	f, err := os.OpenFile(results, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if len(recs) == 0 {
		fmt.Fprintf(f, "# time\tserve.go\tpair/moves/ops[/refinements]\tstates\tresult\twhy\tviolations\tseconds\theap MB\tdepth\tmax T\tmasks\treductions\tworkers\ttable\tmodel\n")
	}
	maxJobs := envInt("SYNHA_MODEL_SWEEP_MAX", 0)
	presplitAfter := envInt("SYNHA_MODEL_SWEEP_PRESPLIT", 2)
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
		for k := 0; k < len(todo); k++ {
			j := todo[k]
			if h := serveHash(t); h != hash {
				t.Logf("serve.go changed (%s, this binary is of %s): stopping; run the sweep again", h, hash)
				return false
			}
			if held, note := pauseState(pause); held {
				t.Logf("sweep paused (%s exists) before %s", pause, j.key)
				return false
			} else if note != "" {
				t.Logf("%s before %s", note, j.key)
			}
			if why := presplit(recs, hash, j, moves, maxLevel, presplitAfter); why != "" {
				line := skippedLine(hash, j, why, bits)
				if _, err := fmt.Fprintln(f, line); err != nil {
					t.Fatal(err)
				}
				_ = f.Sync()
				recs = sweepResults(t, results)
				t.Logf("%s: %s %s", j.key, sweepSkipped, why)
				continue
			}
			if maxJobs > 0 && ran >= maxJobs {
				t.Logf("stopped after %d jobs (SYNHA_MODEL_SWEEP_MAX)", maxJobs)
				return false
			}
			ran++
			n, stopAt := workers, time.Time{}
			if envInt("SYNHA_MODEL_SWEEP_SCHEDULE", 0) != 0 {
				n, stopAt = sweepWorkers(time.Now(), limit)
				t.Logf("%s: %d workers (load average %.1f)", j.key, n, loadAverage())
			}
			line, stopped := runSweepJob(t, dir, hash, j, moves, ops, bits, n, limit, stopAt, pause)
			switch stopped {
			case scheduleStop:
				// Stopped by the schedule: run it again with fewer workers.
				t.Logf("%s: stopped at the end of the night's schedule; again with fewer workers", j.key)
				todo = append(todo, j)
				continue
			case pauseStop:
				t.Logf("sweep paused (%s exists): %s stopped, not recorded; it runs again", pause, j.key)
				return false
			}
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
	has := func(m uint32, p [2]fault) bool { return m&(1<<p[0]|1<<p[1]) != 0 }
	danger := func(p [2]fault) bool { return slices.Contains(sweepDanger, p[0]) && slices.Contains(sweepDanger, p[1]) }
	set := os.Getenv("SYNHA_MODEL_SWEEP_SET")
	with, only := strings.CutPrefix(set, "with:")
	var all [][2]fault
	for _, p := range sweepPairs() {
		switch {
		case set == "dangerous" && !danger(p):
		case only && !has(faultMenu(with), p):
		default:
			all = append(all, p)
		}
	}
	groups, err := sweepGroups(all, os.Getenv("SYNHA_MODEL_SWEEP_FIRST"), os.Getenv("SYNHA_MODEL_SWEEP_DEFER"),
		os.Getenv("SYNHA_MODEL_SWEEP_LAST"))
	if err != nil {
		t.Fatal(err)
	}
	if maxLevel >= levelOpAt {
		// The repetition rule's premises, for every config of the pass,
		// before any job is refined by it (model_repeat_test.go).
		n := workers
		if envInt("SYNHA_MODEL_SWEEP_SCHEDULE", 0) != 0 {
			n, _ = sweepWorkers(time.Now(), limit)
		}
		// An earlier check of the same pass by the same test binary is
		// trusted (cachedPrecheck); the log names its file.
		bin, berr := testBinarySHA256()
		if berr != nil {
			t.Logf("the test binary cannot be read (%v): no earlier precheck is trusted", berr)
		}
		file := filepath.Join(dir, fmt.Sprintf("repetition-K%dG%d-%s.txt", moves, ops, hash))
		lines, note, err := cachedPrecheck(file, bin, all, moves, ops, n, key, repetitionPrecheck)
		if err != nil {
			t.Fatalf("the repetition rule's premises do not hold: %v", err)
		}
		t.Log(note)
		for _, l := range lines {
			t.Log(l)
		}
	}
	// tree is every job the pairs ps lead to given the results so far: the
	// pairs' jobs and the refinements of those that did not complete.
	incomplete := func(j sweepJob) bool { r := recs[j.key]; return r.hash == hash && r.status != "complete" }
	levels := func(ps [][2]fault) [][]sweepJob {
		var lv [][]sweepJob
		var frontier []sweepJob
		for _, p := range ps {
			frontier = append(frontier, pairJob(p, key(p)))
		}
		for len(frontier) > 0 {
			lv = append(lv, frontier)
			var next []sweepJob
			for _, j := range frontier {
				if incomplete(j) {
					next = append(next, refine(j, moves, maxLevel)...)
				}
			}
			frontier = next
		}
		return lv
	}
	recorded := func(ps [][2]fault) bool {
		for _, l := range levels(ps) {
			if !allFresh(recs, hash, l) {
				return false
			}
		}
		return true
	}
	// deferred counts the jobs of the pairs ps left open only for want of the
	// levels past maxLevel, and the refinements of theirs this pass does not
	// make.
	deferred := func(ps [][2]fault) (int, int) {
		n, kids := 0, 0
		for _, l := range levels(ps) {
			for _, j := range l {
				if r := recs[j.key]; r.hash == hash && r.status != "complete" && len(refine(j, moves, maxLevel)) == 0 {
					if k := len(refine(j, moves, sweepLevels)); k > 0 {
						n, kids = n+1, kids+k
					}
				}
			}
		}
		return n, kids
	}
	noneDeferred := func(ps [][2]fault) bool { n, _ := deferred(ps); return n == 0 }
	var dangerous [][2]fault
	for _, p := range all {
		if danger(p) {
			dangerous = append(dangerous, p)
		}
	}
	pass := fmt.Sprintf("K%dG%d", moves, ops)
	for _, g := range groups {
		for depth := 0; ; depth++ {
			lv := levels(g)
			if depth >= len(lv) {
				break
			}
			if !run(lv[depth]) {
				writeCoverage(t, dir, pass, hash, all, recs, moves, maxLevel, key)
				return
			}
		}
		writeCoverage(t, dir, pass, hash, all, recs, moves, maxLevel, key)
		marker := filepath.Join(dir, "milestone-dangerous-"+pass)
		if b, _ := os.ReadFile(marker); len(dangerous) > 0 && strings.TrimSpace(string(b)) != hash && recorded(dangerous) &&
			noneDeferred(dangerous) {
			_ = os.WriteFile(marker, []byte(hash+"\n"), 0o644)
			t.Logf("milestone: every pair of the dangerous kinds (and its refinements) has a result for serve.go %s", hash)
			if envInt("SYNHA_MODEL_SWEEP_STOP", 0) != 0 {
				return
			}
		}
	}
	if serveHash(t) == hash && recorded(all) {
		if n, kids := deferred(all); n > 0 {
			// Not done: the driver runs these pairs again with more levels.
			t.Logf("every pair and refinement to level %d has a result for serve.go %s; %d jobs deferred past level %d "+
				"(%d refinements not run; DEFERRED in coverage-%s-%s.txt)", maxLevel, hash, n, maxLevel, kids, pass, hash)
			return
		}
		_ = os.WriteFile(filepath.Join(dir, "done-"+pass), []byte(hash+"\n"), 0o644)
		t.Logf("every pair and refinement has a result for serve.go %s", hash)
	}
}

// A pair's coverage: covered (its job, or every job it was refined into,
// recursively, completed); deferred (not covered, and every job left open is
// open only because the pass stops short of the levels that would split it:
// sweepDeferred); or open.
const (
	sweepCovered = iota
	sweepDeferred
	sweepOpen
)

var sweepCoverage = [...]string{"COVERED", "DEFERRED", "open"}

// coverage says how pair p is covered (sweepCovered, ...), with how: the jobs
// that completed, and those still open or deferred.
func coverage(j sweepJob, recs map[string]sweepRecord, hash string, moves, maxLevel int) (int, []string) {
	r, ok := recs[j.key]
	switch {
	case !ok || r.hash != hash:
		return sweepOpen, []string{j.key + " (not run)"}
	case r.status == "complete":
		return sweepCovered, []string{j.key}
	}
	kids := refine(j, moves, maxLevel)
	if len(kids) == 0 {
		if maxLevel < sweepLevels && len(refine(j, moves, sweepLevels)) > 0 {
			return sweepDeferred, []string{j.key + fmt.Sprintf(" (DEFERRED: INCOMPLETE, its refinements past level %d not in this pass)", maxLevel)}
		}
		return sweepOpen, []string{j.key + " (INCOMPLETE, nothing left to split)"}
	}
	st := sweepCovered
	var how []string
	for _, k := range kids {
		s, h := coverage(k, recs, hash, moves, maxLevel)
		st = max(st, s)
		how = append(how, h...)
	}
	if q, _ := repetition(j); q != nil && kids[0].level == levelOpAt {
		// The repetition rule: j's paths with the first command from its
		// rest on are covered by its siblings (model_repeat_test.go, P4).
		var sibs []string
		for _, sib := range repSiblings(j, q.P) {
			s, _ := coverage(sib, recs, hash, moves, maxLevel)
			st = max(st, s)
			sibs = append(sibs, sib.key+"="+sweepCoverage[s])
		}
		how = append(how, fmt.Sprintf("%s (by repetition, quiet period %d from unit %d: needs %s)", j.key, q.P, q.N,
			strings.Join(sibs, " ")))
	}
	return st, how
}

// writeCoverage writes <dir>/coverage-<pass>-<hash>.txt: each pair, covered
// or not, and the jobs that make it so.
func writeCoverage(t *testing.T, dir, pass, hash string, ps [][2]fault, recs map[string]sweepRecord, moves, maxLevel int,
	key func([2]fault) string) {
	t.Helper()
	var b strings.Builder
	var n [len(sweepCoverage)]int
	for _, p := range ps {
		st, how := coverage(pairJob(p, key(p)), recs, hash, moves, maxLevel)
		n[st]++
		fmt.Fprintf(&b, "%s\t%s\t%s\n", key(p), sweepCoverage[st], strings.Join(how, " "))
	}
	head := fmt.Sprintf("# serve.go %s, pass %s: %d of %d pairs covered (exhaustive, under the reductions recorded in results.tsv)\n",
		hash, pass, n[sweepCovered], len(ps))
	if n[sweepDeferred] > 0 {
		head += fmt.Sprintf("# %d pairs DEFERRED: not covered; refined only to level %d in this pass (SYNHA_MODEL_SWEEP_LEVELS)\n",
			n[sweepDeferred], maxLevel)
	}
	_ = os.WriteFile(filepath.Join(dir, "coverage-"+pass+"-"+hash+".txt"), []byte(head+b.String()), 0o644)
}

// sweepGroups orders the pairs ps of a pass into its groups, which run in
// order: the pairs of the kinds named first (to rerun what a change
// touched), the dangerous kinds against each other, the rest; then, in the
// same order, the pairs with a deferred kind; then the pairs named last
// (kind+kind, either order), whatever their kinds. Each group's pairs run,
// then the refinements of those that did not complete, level by level; so a
// pair named last runs after every job of the others, refinements included.
// A name in last that is no pair is an error.
func sweepGroups(ps [][2]fault, first, deferred, last string) ([6][][2]fault, error) {
	var groups [6][][2]fault
	firstKinds, deferKinds := faultMenu(first), faultMenu(deferred)
	lastPairs := map[string]bool{}
	for _, name := range strings.Split(last, ",") {
		if name = strings.TrimSpace(name); name == "" {
			continue
		}
		found := false
		for _, p := range sweepPairs() {
			if name == pairName(p) || name == pairName([2]fault{p[1], p[0]}) {
				lastPairs[pairName(p)], found = true, true
			}
		}
		if !found {
			return groups, fmt.Errorf("SYNHA_MODEL_SWEEP_LAST: %q is no pair of fault kinds", name)
		}
	}
	has := func(m uint32, p [2]fault) bool { return m&(1<<p[0]|1<<p[1]) != 0 }
	danger := func(p [2]fault) bool { return slices.Contains(sweepDanger, p[0]) && slices.Contains(sweepDanger, p[1]) }
	for _, p := range ps {
		g := 2
		switch {
		case lastPairs[pairName(p)]:
			g = 5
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
	return groups, nil
}

// sweepJob is one search of the sweep: a pair of fault kinds and the
// refinements it is under (level: the last refinement step taken, 0 none).
type sweepJob struct {
	key      string
	pair     [2]fault
	level    int
	nodeCaps *[nFaults][2]uint8
	after    *[nFaults]int8
	h        int      // the encoding's horizon, 0: the bounds'
	moveAt   *int     // the lock-move position split
	wins     []window // the time splits (levels 6 and 7), one window per base
	opWins   []window // the operator time split (level 9), one window per base
}

// win is the job's time window for the fault that makes the count base+1,
// nil none.
func (j sweepJob) win(base int) *window {
	for i := range j.wins {
		if j.wins[i].base == base {
			return &j.wins[i]
		}
	}
	return nil
}

// opWin is the job's window for the operator command that makes the count
// base+1, nil none.
func (j sweepJob) opWin(base int) *window {
	for i := range j.opWins {
		if j.opWins[i].base == base {
			return &j.opWins[i]
		}
	}
	return nil
}

// commands: how many operator commands the job's pass searches (its key
// is pair/Kk/Gg/...), 0 when the key does not say.
func (j sweepJob) commands() int {
	parts := strings.SplitN(j.key, "/", 4)
	var g int
	if len(parts) < 3 {
		return 0
	}
	if _, err := fmt.Sscanf(parts[2], "G%d", &g); err != nil {
		return 0
	}
	return g
}

func pairJob(p [2]fault, key string) sweepJob { return sweepJob{key: key, pair: p} }

// nodeBound: a fault of kind f strikes one node (a store restore does not).
func nodeBound(f fault) bool { return f != fRestore }

// The time splits (levels 6 to 8): timeUnits jobs of one unit each, then
// one for the rest, split again the same way while its first unit is below
// timeUnitsMax (levels 6 and 7), or timeUnitsLate (level 8, only for jobs
// levels 6 and 7 leave whole). The searches of the sweep reach units up to
// about 100 (max T); past the point where the fault-free run repeats itself,
// a rest window holds the same behaviour wherever it starts, so splitting it
// again would not end: timeUnitsLate ends it.
const (
	timeUnits     = 16
	timeUnitsMax  = 64
	timeUnitsLate = 128
)

// The refinement levels (refine), and their number.
const (
	levelNode = 1 + iota
	levelOrder
	levelShortH
	levelMove
	levelWallH
	levelFirstAt
	levelSecondAt
	levelLate
	levelOpAt
	sweepLevels = levelOpAt
)

// The operator time split (level 9), for a job no time level splits any
// more in a pass with operator commands: by the unit the first command is
// given in, against the first fault's first unit N (the job's first-fault
// window starts there): the units before N in windows of timeUnits units
// from unit 0, each by unit again if it does not complete; one job for each
// of the timeUnits units from N on, one for the rest, a rest by unit again
// while it starts less than opUnitsMax units past N; with two commands,
// under one unit for the first, by the unit of the second the same way
// from that unit on. Measured 2026-12-16 (one worker, 2^28) on the leaf it
// was made for, patroni-no+store-restore/K0/G1/split=a/first=patroni-no/
// H=11/first-at=16+/first-at=30/second-at=32 (INCOMPLETE): its 18 jobs with
// the units before N as one window all complete, 418.9M states in all
// (before N 154.4M, units N to N+15 2.2M to 33.1M each, the rest 9.9M).
const opUnitsMax = 64

// sweepWallH is the horizon of the wall horizon level: what the other clocks
// need (shortHorizon, 11) and what one wall step needs (wallHorizon(1),
// L - SB + 7 = 12): 12 for the scaled bounds.
var sweepWallH = max(scaled.shortHorizon(), scaled.wallHorizon(1))

// refine is what a job that did not complete is split into: the first step
// past its level, up to maxLevel, that applies (a time split's job for the
// rest can be split again at its own level).
func refine(j sweepJob, moves, maxLevel int) []sweepJob {
	from := j.level + 1
	if j.level >= levelFirstAt {
		from = j.level
	}
	for lvl := from; lvl <= maxLevel; lvl++ {
		var out []sweepJob
		switch lvl {
		case levelNode:
			out = splitJobs(j)
		case levelOrder:
			out = orderJobs(j)
		case levelShortH:
			if j.pair[0] != fWallStep && j.pair[1] != fWallStep {
				k := j
				k.key, k.h = j.key+fmt.Sprintf("/H=%d", scaled.shortHorizon()), scaled.shortHorizon()
				out = []sweepJob{k}
			}
		case levelMove:
			for n := 0; moves > 0 && n <= 2; n++ {
				k := j
				k.key, k.moveAt = j.key+fmt.Sprintf("/move-after=%d", n), &n
				out = append(out, k)
			}
		case levelWallH:
			// One wall step at most (two only in wall-step+wall-step, which
			// needs 19 of the 20).
			if (j.pair[0] == fWallStep) != (j.pair[1] == fWallStep) && j.h == 0 && sweepWallH < scaled.H {
				k := j
				k.key, k.h = j.key+fmt.Sprintf("/H=%d", sweepWallH), sweepWallH
				out = []sweepJob{k}
			}
		case levelFirstAt:
			switch w := j.win(0); {
			case w == nil:
				out = timeJobs(j, 0, 0, "first-at")
			case w.hi < 0 && w.lo < timeUnitsMax:
				out = timeJobs(j, 0, w.lo, "first-at")
			}
		case levelSecondAt:
			// Under a first-fault window of one unit, or a rest that is
			// not split again: the second fault comes no earlier.
			w0 := j.win(0)
			if w0 == nil || w0.hi < 0 && w0.lo < timeUnitsMax {
				break
			}
			switch w := j.win(1); {
			case w == nil:
				out = timeJobs(j, 1, w0.lo, "second-at")
			case w.hi < 0 && w.lo < timeUnitsMax:
				out = timeJobs(j, 1, w.lo, "second-at")
			}
		case levelOpAt:
			out = opSplit(j)
		case levelLate:
			// Reached only by a job of level 7 or 8 that the level before
			// leaves whole (levels 6 and 7 always split a job of a lower
			// level), so no job's refinement below changes: each window is
			// one unit or a rest from timeUnitsMax on. The first fault's
			// rest first, keeping the second's window; then, under one
			// first unit, the second fault's rest.
			w0, w1 := j.win(0), j.win(1)
			if j.level < levelSecondAt || w0 == nil || w1 == nil {
				break
			}
			switch {
			case w0.hi < 0 && w0.lo < timeUnitsLate:
				out = timeJobs(j, 0, w0.lo, "first-at")
			case w0.hi >= 0 && w1.hi < 0 && w1.lo < timeUnitsLate:
				out = timeJobs(j, 1, w1.lo, "second-at")
			}
		}
		if len(out) > 0 {
			for i := range out {
				out[i].level = lvl
			}
			return out
		}
	}
	return nil
}

// opSplit is level 9's split of j (nil: none applies). Only a job with a
// first-fault window reaches it (level 6 gives one to every job).
func opSplit(j sweepJob) []sweepJob {
	g, w0 := j.commands(), j.win(0)
	if g == 0 || w0 == nil {
		return nil
	}
	o0, o1 := j.opWin(0), j.opWin(1)
	switch {
	case o0 == nil:
		// The units before N in windows of timeUnits from unit 0 (the
		// last one ends at N-1), then by unit from N on, and the rest.
		var out []sweepJob
		for _, wnd := range opBefore(w0.lo) {
			out = append(out, opJob(j, wnd))
		}
		if q, _ := repetition(j); q != nil {
			// The repetition rule (model_repeat_test.go): the first
			// fault's last rest gets no command window from N on; the
			// jobs first-at=N-P to N-1 beside it cover those (coverage).
			return out
		}
		return append(out, opJobs(j, 0, w0.lo)...)
	case o0.hi > o0.lo:
		// A window of more than one unit, before N: by unit.
		var out []sweepJob
		for x := o0.lo; x <= o0.hi; x++ {
			out = append(out, opJob(j, window{base: 0, lo: x, hi: x}))
		}
		return out
	case o0.hi < 0:
		if o0.lo < w0.lo+opUnitsMax {
			return opJobs(j, 0, o0.lo)
		}
	case g >= 2:
		// One unit for the first command: the second comes no earlier.
		switch {
		case o1 == nil:
			return opJobs(j, 1, o0.lo)
		case o1.hi < 0 && o1.lo < o0.lo+opUnitsMax:
			return opJobs(j, 1, o1.lo)
		}
	}
	return nil
}

// opJobs: one job for each of the timeUnits units from lo on in which the
// command that makes the count base+1 may be given, one for the rest.
func opJobs(j sweepJob, base, lo int) []sweepJob {
	var out []sweepJob
	for _, wnd := range timeSplits(base, lo, timeUnits) {
		out = append(out, opJob(j, wnd))
	}
	return out
}

// opJob is j with the command window wnd (in place of its window of that
// base), named after it: op-at (the first command) or second-op-at, then
// the unit, the first unit and "+" for a rest, or the first and the last.
func opJob(j sweepJob, wnd window) sweepJob {
	k := j
	k.opWins = append(slices.DeleteFunc(slices.Clone(j.opWins), func(x window) bool { return x.base == wnd.base }), wnd)
	name := "op-at"
	if wnd.base == 1 {
		name = "second-op-at"
	}
	switch {
	case wnd.hi < 0:
		k.key = j.key + fmt.Sprintf("/%s=%d+", name, wnd.lo)
	case wnd.hi == wnd.lo:
		k.key = j.key + fmt.Sprintf("/%s=%d", name, wnd.lo)
	default:
		k.key = j.key + fmt.Sprintf("/%s=%d-%d", name, wnd.lo, wnd.hi)
	}
	return k
}

// timeJobs splits job j by the unit the fault that makes the count base+1
// strikes in, from unit lo on (it cannot strike earlier): one job for each
// of the next timeUnits units, one for the rest. Traces where that fault
// never strikes are in all of them.
func timeJobs(j sweepJob, base, lo int, name string) []sweepJob {
	var out []sweepJob
	for _, wnd := range timeSplits(base, lo, timeUnits) {
		k := j
		k.wins = append(slices.DeleteFunc(slices.Clone(j.wins), func(x window) bool { return x.base == base }), wnd)
		if wnd.hi < 0 {
			k.key = j.key + fmt.Sprintf("/%s=%d+", name, wnd.lo)
		} else {
			k.key = j.key + fmt.Sprintf("/%s=%d", name, wnd.lo)
		}
		out = append(out, k)
	}
	return out
}

// splitJobs splits a job by the node each fault strikes: four ways for two
// node-bound kinds, three for a kind with itself (both on a, both on b, one
// on each), two when only one kind is node-bound, none when neither is.
func splitJobs(j sweepJob) []sweepJob {
	var out []sweepJob
	add := func(desc string, set func(c *[nFaults][2]uint8)) {
		c := new([nFaults][2]uint8)
		for f := range c {
			c[f] = [2]uint8{2, 2}
		}
		set(c)
		k := j
		k.key, k.nodeCaps = j.key+"/split="+desc, c
		out = append(out, k)
	}
	a, b := j.pair[0], j.pair[1]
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

// orderJobs splits a job of two different kinds by which strikes first: in
// one, the second kind's fault may strike only after the first kind's has,
// in the other the reverse. Traces with one fault or none are in both.
func orderJobs(j sweepJob) []sweepJob {
	a, b := j.pair[0], j.pair[1]
	if a == b {
		return nil
	}
	var out []sweepJob
	for _, first := range []fault{a, b} {
		second := a
		if first == a {
			second = b
		}
		after := new([nFaults]int8)
		for f := range after {
			after[f] = -1
		}
		after[second] = int8(first)
		k := j
		k.key, k.after = j.key+"/first="+faultNames[first], after
		out = append(out, k)
	}
	return out
}

// reductions says how a job's search was reduced: the encoding's horizon,
// node symmetry, and the ample sets (always); splits are in its key.
func (j sweepJob) reductions() string {
	h := scaled.H
	if j.h > 0 {
		h = j.h
	}
	sym := "symmetry"
	if j.nodeCaps != nil {
		sym = "no-symmetry"
	}
	return fmt.Sprintf("H=%d,%s,ample-sets,reasons-by-emptiness", h, sym)
}

// sweepWorkers is the sweep's worker count by the local clock when a job
// begins (the user's workstation, where other work runs: 12 from midnight to
// 09:00, the start of the user's workday, and 4 otherwise), and when a job
// begun now must stop to make way for the day: at 09:00, unless it would
// have less than 10 minutes left by its limit then (zero: no stop).
func sweepWorkers(now time.Time, limit time.Duration) (int, time.Time) {
	now = now.Local()
	if now.Hour() >= 9 {
		return 4, time.Time{}
	}
	morning := time.Date(now.Year(), now.Month(), now.Day(), 9, 0, 0, 0, now.Location())
	if now.Add(limit).Sub(morning) < 10*time.Minute {
		return 12, time.Time{}
	}
	return 12, morning
}

// loadAverage is the one-minute load average (/proc/loadavg); unreadable
// counts as high.
func loadAverage() float64 {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 99
	}
	f := strings.Fields(string(b))
	if len(f) == 0 {
		return 99
	}
	v, err := strconv.ParseFloat(f[0], 64)
	if err != nil {
		return 99
	}
	return v
}

// pauseStale is how long after its last change the pause file stops
// holding the sweep, unless a guarded-run.sh process is alive (a container
// run, which the file guards for as long as it runs). The owner of a longer
// pause touches the file. Without this, a pause file its owner forgot held
// the sweep a whole night (2026-12-11 17:58 to 12-12 08:54).
const pauseStale = 10 * time.Minute

// paused: the pause file is set, exists and holds the sweep (pauseHolds).
func paused(path string) bool {
	held, _ := pauseState(path)
	return held
}

// pauseState: whether the pause file holds the sweep, and when it exists
// but does not (it is stale) a note that says whose it is and how old.
func pauseState(path string) (bool, string) {
	if path == "" {
		return false, ""
	}
	st, err := os.Stat(path)
	if err != nil {
		return false, ""
	}
	age := time.Since(st.ModTime())
	if pauseHolds(age, guardedRunAlive) {
		return true, ""
	}
	owner := "unknown"
	if b, err := os.ReadFile(path); err == nil {
		if s := strings.TrimSpace(string(b[:min(len(b), 40)])); s != "" {
			owner = s
		}
	}
	return false, fmt.Sprintf("ignoring stale PAUSE (owner %s, age %d min)", owner, int(age.Minutes()))
}

// pauseHolds: a pause file last changed age ago holds the sweep: it is
// fresh, or a guarded run is alive (alive is called only for a stale file).
func pauseHolds(age time.Duration, alive func() bool) bool {
	return age < pauseStale || alive()
}

// guardedRunAlive: a process whose command line names guarded-run.sh
// exists. The answer is kept for ten seconds (the search asks every second
// while a stale file is there).
func guardedRunAlive() bool {
	guardCache.Lock()
	defer guardCache.Unlock()
	if time.Since(guardCache.at) < 10*time.Second {
		return guardCache.alive
	}
	guardCache.at, guardCache.alive = time.Now(), false
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		if b, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline")); err == nil &&
			strings.Contains(string(b), "guarded-run.sh") {
			guardCache.alive = true
			break
		}
	}
	return guardCache.alive
}

var guardCache struct {
	sync.Mutex
	at    time.Time
	alive bool
}

// config is the search a job runs, but for the run's own settings (table,
// workers, limits).
func (j sweepJob) config(moves, ops int) *config {
	p := j.pair
	caps := new([nFaults]uint8)
	caps[p[0]]++
	caps[p[1]]++
	b := scaled
	if j.h > 0 {
		b.H = j.h
	}
	return &config{name: j.key, b: b, faults: menu(p[0], p[1]), F: 2, K: moves, G: ops, caps: caps, nodeCaps: j.nodeCaps,
		after: j.after, moveAt: j.moveAt, windows: j.wins, opWindows: j.opWins, mk: newPlain, liveness: true, masks: masks()}
}

// runSweepJob runs one job and returns its result line, or, when the
// schedule (scheduleStop) or the pause file (pauseStop) stopped it, why
// (nothing to record). A job the pause file stopped after it found a
// violation is recorded, incomplete, with the violation.
func runSweepJob(t *testing.T, dir, hash string, j sweepJob, moves, ops, bits, workers int, limit time.Duration,
	stopAt time.Time, pause string) (string, string) {
	t.Helper()
	cfg := j.config(moves, ops)
	cfg.tableBits, cfg.workers, cfg.timeout, cfg.stopAt, cfg.pause = bits, workers, limit, stopAt, pause
	cfg.reportMismatch = true
	name := strings.NewReplacer("/", "-", "=", "-").Replace(j.key)
	if err := os.MkdirAll(filepath.Join(dir, "growth"), 0o755); err == nil {
		cfg.growth = filepath.Join(dir, "growth", fmt.Sprintf("%s-%s.tsv", name, hash))
	}
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0)}
	runtime.GC()
	debug.FreeOSMemory()
	rep := search(cfg)
	if rep.mismatch != "" {
		// No row: the job is not complete, nor INCOMPLETE for want of room.
		t.Fatalf("%s: %s", j.key, rep.mismatch)
	}
	if rep.stopped == scheduleStop || rep.stopped == pauseStop && len(rep.viol) == 0 {
		return "", rep.stopped
	}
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
		tr := filepath.Join(dir, fmt.Sprintf("trace-%s-%s.txt", name, hash))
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
		strconv.Itoa(rep.depth), strconv.Itoa(rep.maxT), strings.Join(ms, ","), j.reductions(), strconv.Itoa(workers), fmt.Sprintf("2^%d", bits),
		sweepModel}, "\t"), ""
}

// sweepModel names the model's rules in each result row (its last column),
// where serve.go's hash alone does not tell them apart: "store-value", the
// store compares a write's revision and the record's value (D34, from
// 2026-12-15). A row without it is of the store that compared the revision
// only; such rows of pairs that a restore can reach a reused revision in
// were moved out (superseded-revonly.tsv beside results.tsv), the others
// stand (they behave the same under both stores). "resume-order": the
// encoding writes the order of a resumed record's confirmation and resume
// when both are past H (opOrder, from 2026-12-17). A row without it with
// G < 2 stands (no Resume, so no record has reconfirm set and the keys are
// the same bytes); such rows with G >= 2 were moved out
// (superseded-resumeorder.tsv beside results.tsv).
const sweepModel = "store-value,resume-order"

// TestModelHorizonCrossCheck checks the shorter horizon (bounds.shortHorizon)
// against the full one: each planted mutant without wall steps must be found
// with the same kind of violation at both, and each small pair search that
// completes at both must give the same verdict. Results go to
// <dir>/xcheck.tsv. Opt in: SYNHA_MODEL_XCHECK=<dir>; SYNHA_MODEL_XCHECK_WORKERS
// (default 2), _SECONDS a search's limit (default 50), _PAIRS the pairs
// ("a+b,c+d", default a few small ones).
func TestModelHorizonCrossCheck(t *testing.T) {
	dir := os.Getenv("SYNHA_MODEL_XCHECK")
	if dir == "" {
		t.Skip("opt in with SYNHA_MODEL_XCHECK=<results directory>")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, "xcheck.tsv"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	hash := serveHash(t)
	workers := envInt("SYNHA_MODEL_XCHECK_WORKERS", 2)
	limit := time.Duration(envInt("SYNHA_MODEL_XCHECK_SECONDS", 50)) * time.Second
	hs := []int{scaled.H, scaled.shortHorizon()}
	kind := func(v string) string {
		if i := strings.IndexByte(v, ':'); i > 0 {
			return v[:i]
		}
		return v
	}
	record := func(name string, h int, rep *report, viol string) {
		st, n := "found-by-script", int64(0)
		if rep != nil {
			st, n = "complete", rep.states
			if !rep.complete {
				st = "INCOMPLETE " + rep.stopped
			}
		}
		if viol == "" {
			viol = "none"
		}
		fmt.Fprintf(f, "%s\t%s\t%s\tH=%d\t%d\t%s\t%s\n", time.Now().UTC().Format(time.RFC3339), hash, name, h, n, st, kind(viol))
	}
	for _, tc := range mutationCases() {
		if tc.safe || tc.faults&(1<<fWallStep) != 0 {
			continue
		}
		var got []string
		for _, h := range hs {
			b := scaled
			b.H = h
			v, rep := runMutation(t, tc, b, workers, limit)
			record("mutation "+tc.kind, h, rep, v)
			got = append(got, kind(v))
		}
		if got[0] == "" || got[0] != got[1] {
			t.Errorf("mutation %s: %q at H=%d, %q at H=%d", tc.kind, got[0], hs[0], got[1], hs[1])
		}
	}
	pairs := os.Getenv("SYNHA_MODEL_XCHECK_PAIRS")
	if pairs == "" {
		pairs = "patroni-hung+stop-fail,patroni-hung+patroni-hung,persist-fail+patroni-unknown"
	}
	for _, name := range strings.Split(pairs, ",") {
		ks := strings.Split(name, "+")
		if len(ks) != 2 || faultMenu(ks[0]) == 0 || faultMenu(ks[1]) == 0 {
			t.Fatalf("bad pair %q", name)
		}
		p := [2]fault{}
		for i, k := range ks {
			for x := fault(0); x < nFaults; x++ {
				if faultNames[x] == k {
					p[i] = x
				}
			}
		}
		var verdicts []string
		complete := true
		for _, h := range hs {
			j := pairJob(p, name)
			if h != scaled.H {
				j.h = h
			}
			line, _ := runSweepJob(t, dir, hash, j, 1, 0, 27, workers, limit, time.Time{}, "")
			fs := strings.Split(line, "\t")
			fmt.Fprintf(f, "%s\t%s\t%s\tH=%d\t%s\t%s\t%s\n", fs[0], hash, "pair "+name, h, fs[3], fs[4], fs[6])
			complete = complete && fs[4] == "complete"
			var ks []string
			for _, v := range strings.Split(fs[6], ",") {
				ks = append(ks, kind(strings.SplitN(v, "(", 2)[0]))
			}
			verdicts = append(verdicts, strings.Join(ks, ","))
		}
		if complete && verdicts[0] != verdicts[1] {
			t.Errorf("pair %s: %s at H=%d, %s at H=%d", name, verdicts[0], hs[0], verdicts[1], hs[1])
		}
	}
}

// TestSweepGroups checks the order of a pass's pairs: a pair named last
// (SYNHA_MODEL_SWEEP_LAST) runs after all the others even when one of its
// kinds is named first, and only that pair moves.
func TestSweepGroups(t *testing.T) {
	var dangerous [][2]fault
	for _, p := range sweepPairs() {
		if slices.Contains(sweepDanger, p[0]) && slices.Contains(sweepDanger, p[1]) {
			dangerous = append(dangerous, p)
		}
	}
	names := func(ps [][2]fault) []string {
		var out []string
		for _, p := range ps {
			out = append(out, pairName(p))
		}
		return out
	}
	base, err := sweepGroups(dangerous, "wall-step,store-restore", "", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, last := range []string{"patroni-no+store-restore", " store-restore+patroni-no "} {
		g, err := sweepGroups(dangerous, "wall-step,store-restore", "", last)
		if err != nil {
			t.Fatal(err)
		}
		if got := names(g[5]); !slices.Equal(got, []string{"patroni-no+store-restore"}) {
			t.Errorf("last %q: last group %v, want patroni-no+store-restore alone", last, got)
		}
		want := slices.DeleteFunc(slices.Clone(base[0]), func(p [2]fault) bool { return pairName(p) == "patroni-no+store-restore" })
		if !slices.Equal(g[0], want) || !slices.Equal(g[1], base[1]) || len(g[2])+len(g[3])+len(g[4]) != 0 {
			t.Errorf("last %q: the other pairs moved: first %v, dangerous %v", last, names(g[0]), names(g[1]))
		}
		n := 0
		for _, ps := range g {
			n += len(ps)
		}
		if n != 66 {
			t.Errorf("last %q: %d pairs in the groups, want 66", last, n)
		}
	}
	if len(base[0]) != 21 || len(base[1]) != 45 {
		t.Errorf("first wall-step,store-restore: %d first and %d dangerous, want 21 and 45", len(base[0]), len(base[1]))
	}
	if _, err := sweepGroups(dangerous, "", "", "patroni-no+no-such-kind"); err == nil {
		t.Error("an unknown pair in SYNHA_MODEL_SWEEP_LAST is no error")
	}
	// Kind-level defer (what a driver can do without LAST): every pair with
	// patroni-no but those with a first kind runs after the others.
	g, _ := sweepGroups(dangerous, "wall-step", "patroni-no", "")
	if len(g[0]) != 11 || len(g[3]) != 10 || len(g[1]) != 45 {
		t.Errorf("first wall-step, defer patroni-no: groups %d/%d/%d, want 11 first, 45 dangerous, 10 deferred", len(g[0]), len(g[1]), len(g[3]))
	}
}

func TestSweepWorkers(t *testing.T) {
	day := func(h, m int) time.Time { return time.Date(2026, 11, 18, h, m, 0, 0, time.Local) }
	morning := day(9, 0)
	for _, c := range []struct {
		at   time.Time
		n    int
		stop time.Time
	}{
		{day(13, 0), 4, time.Time{}},
		{day(23, 59), 4, time.Time{}},
		{day(0, 30), 12, time.Time{}}, // done by its limit long before 09:00
		{day(8, 50), 12, time.Time{}}, // 5 minutes left at 09:00: it may finish
		{day(8, 55), 12, morning},     // 10 minutes left: it stops at 09:00
		{day(8, 0), 12, time.Time{}},
		{day(9, 0), 4, time.Time{}},
	} {
		n, stop := sweepWorkers(c.at, 15*time.Minute)
		if n != c.n || !stop.Equal(c.stop) {
			t.Errorf("at %s: %d workers, stop %v; want %d, %v", c.at.Format("15:04"), n, stop, c.n, c.stop)
		}
	}
}

// TestModelGrowthLog: a search given a growth file writes its header and a
// last line whose states are the search's.
func TestModelGrowthLog(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	path := filepath.Join(t.TempDir(), "growth.tsv")
	cfg := &config{name: "growth", b: scaled, faults: menu(fCrash, fCrash), F: 1, mk: newPlain, tableBits: 20,
		workers: 2, timeout: 30 * time.Second, masks: masks(), growth: path}
	md := &model{b: cfg.b, cfg: cfg}
	cfg.roots = []*world{md.fresh(0)}
	rep := search(cfg)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) < 2 || !strings.HasPrefix(lines[0], "# growth: minutes\tstates\tnew states\tseen share") {
		t.Fatalf("growth file:\n%s", b)
	}
	fs := strings.Split(lines[len(lines)-1], "\t")
	if len(fs) != 6 {
		t.Fatalf("last line %q: want 6 fields", lines[len(lines)-1])
	}
	if share, err := strconv.ParseFloat(fs[3], 64); err != nil || share <= 0 || share >= 1 {
		t.Errorf("last line %q: seen share %q, want one in (0, 1)", lines[len(lines)-1], fs[3])
	}
	if n, _ := strconv.ParseInt(fs[1], 10, 64); rep.complete && n != rep.states || n <= 0 {
		t.Errorf("last line %q: states %d, the search's %d (complete %v)", lines[len(lines)-1], n, rep.states, rep.complete)
	}
	t.Logf("%d states, complete %v; growth file:\n%s", rep.states, rep.complete, b)
}

// TestModelSweepPause: the sweep's pause file. A search begun with the file
// there stops at once; a job running when it appears stops within seconds
// and is not recorded; the sweep starts no job while it exists; without it
// the same sweep records its job (so "nothing recorded" is not vacuous).
func TestModelSweepPause(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	dir := t.TempDir()
	pause := filepath.Join(dir, "PAUSE")
	touch := func() {
		if err := os.WriteFile(pause, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rows := func() int {
		n := 0
		for _, r := range sweepResults(t, filepath.Join(dir, "results.tsv")) {
			if r.hash != "" {
				n++
			}
		}
		return n
	}
	hash := serveHash(t)
	// A job that runs for well over ten seconds at 2^22 slots with two
	// workers (it fills the table after millions of states).
	j := pairJob([2]fault{fWallStep, fWriteRefused}, "wall-step+write-refused/K0/G2")

	touch()
	start := time.Now()
	line, stopped := runSweepJob(t, dir, hash, j, 0, 2, 22, 2, time.Minute, time.Time{}, pause)
	if stopped != pauseStop || line != "" || time.Since(start) > 5*time.Second {
		t.Fatalf("begun with the pause file: stopped %q, line %q after %s; want %q at once", stopped, line,
			time.Since(start), pauseStop)
	}

	t.Setenv("SYNHA_MODEL_SWEEP", dir)
	t.Setenv("SYNHA_MODEL_SWEEP_SET", "with:write-refused")
	t.Setenv("SYNHA_MODEL_SWEEP_FIRST", "wall-step")
	t.Setenv("SYNHA_MODEL_SWEEP_MOVES", "0")
	t.Setenv("SYNHA_MODEL_SWEEP_OPS", "2")
	t.Setenv("SYNHA_MODEL_SWEEP_WORKERS", "2")
	t.Setenv("SYNHA_MODEL_SWEEP_MINUTES", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_BITS", "22")
	t.Setenv("SYNHA_MODEL_SWEEP_STOP", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_PAUSE", pause)

	// The file there: no job starts.
	start = time.Now()
	TestModelSweep(t)
	if n := rows(); n != 0 || time.Since(start) > 5*time.Second {
		t.Fatalf("sweep with the pause file there: %d rows after %s; want none at once", n, time.Since(start))
	}

	// The file appears 2 s into the first job: it stops, nothing recorded.
	if err := os.Remove(pause); err != nil {
		t.Fatal(err)
	}
	timer := time.AfterFunc(2*time.Second, touch)
	defer timer.Stop()
	start = time.Now()
	TestModelSweep(t)
	took := time.Since(start)
	if n := rows(); n != 0 || took < 2*time.Second || took > 8*time.Second {
		t.Fatalf("pause file 2 s into a job: %d rows after %s; want none, stopped 1-6 s after it appeared", n, took)
	}

	// Without the file the same sweep records its first job (the table at
	// 2^16 so that it ends at once, full).
	if err := os.Remove(pause); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SYNHA_MODEL_SWEEP_BITS", "16")
	t.Setenv("SYNHA_MODEL_SWEEP_MAX", "1")
	TestModelSweep(t)
	recs := sweepResults(t, filepath.Join(dir, "results.tsv"))
	if r, ok := recs[j.key]; rows() != 1 || !ok || r.hash != hash {
		t.Fatalf("without the pause file: %d rows, %s: %+v; want that job recorded", rows(), j.key, r)
	}
}

// TestModelSweepPauseStale: a pause file holds the sweep only while it is
// fresh (changed in the last pauseStale) or a guarded run is alive; a stale
// one is ignored, with a note naming its owner and age, and the sweep
// records its job as if the file were not there.
func TestModelSweepPauseStale(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	calls := 0
	alive := func(v bool) func() bool { return func() bool { calls++; return v } }
	for _, c := range []struct {
		age   time.Duration
		alive bool
		want  bool
	}{
		{0, false, true},
		{pauseStale - time.Second, false, true},
		{pauseStale, false, false},
		{3 * time.Hour, false, false},
		{pauseStale, true, true},
		{15 * time.Hour, true, true},
	} {
		calls = 0
		if got := pauseHolds(c.age, alive(c.alive)); got != c.want {
			t.Errorf("pauseHolds(%s, guarded run %v) = %v, want %v", c.age, c.alive, got, c.want)
		}
		if c.age < pauseStale && calls != 0 {
			t.Errorf("pauseHolds(%s) looked for a guarded run; a fresh file needs no look", c.age)
		}
	}

	dir := t.TempDir()
	pause := filepath.Join(dir, "PAUSE")
	if err := os.WriteFile(pause, []byte("etcd-fix4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if held, note := pauseState(pause); !held || note != "" {
		t.Fatalf("fresh pause file: held %v, note %q; want held, no note", held, note)
	}
	old := time.Now().Add(-pauseStale - 90*time.Second)
	if err := os.Chtimes(pause, old, old); err != nil {
		t.Fatal(err)
	}
	if guardedRunAlive() {
		t.Skip("a guarded-run.sh process is alive: a stale pause file holds the sweep now, as it should")
	}
	held, note := pauseState(pause)
	if want := "ignoring stale PAUSE (owner etcd-fix4, age 11 min)"; held || note != want {
		t.Fatalf("stale pause file: held %v, note %q; want not held, %q", held, note, want)
	}

	// A search begun with the stale file there is not stopped by it (it runs
	// to its 3 s limit; TestModelSweepPause: a fresh one stops it at once).
	hash := serveHash(t)
	j := pairJob([2]fault{fWallStep, fWriteRefused}, "wall-step+write-refused/K0/G2")
	start := time.Now()
	line, stopped := runSweepJob(t, t.TempDir(), hash, j, 0, 2, 22, 2, 3*time.Second, time.Time{}, pause)
	if stopped == pauseStop || line == "" || time.Since(start) < 2500*time.Millisecond {
		t.Fatalf("search begun with a stale pause file: stopped %q, line %q after %s; want it to run to its limit",
			stopped, line, time.Since(start))
	}

	// The sweep with the stale file there records its job (the table at 2^16
	// so that it ends at once, full).
	t.Setenv("SYNHA_MODEL_SWEEP", dir)
	t.Setenv("SYNHA_MODEL_SWEEP_SET", "with:write-refused")
	t.Setenv("SYNHA_MODEL_SWEEP_FIRST", "wall-step")
	t.Setenv("SYNHA_MODEL_SWEEP_MOVES", "0")
	t.Setenv("SYNHA_MODEL_SWEEP_OPS", "2")
	t.Setenv("SYNHA_MODEL_SWEEP_WORKERS", "2")
	t.Setenv("SYNHA_MODEL_SWEEP_MINUTES", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_BITS", "16")
	t.Setenv("SYNHA_MODEL_SWEEP_MAX", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_STOP", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_PAUSE", pause)
	TestModelSweep(t)
	if r, ok := sweepResults(t, filepath.Join(dir, "results.tsv"))[j.key]; !ok || r.hash != hash {
		t.Fatalf("with a stale pause file: %s: %+v; want that job recorded", j.key, r)
	}
}
