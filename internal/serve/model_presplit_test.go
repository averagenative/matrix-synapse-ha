package serve_test

// Tests of the sweep's presplit (model_sweep_test.go): a job whose last
// searched siblings did not complete is recorded SKIPPED and split at once.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// jobByKey: the sweep job with this key, rebuilt by refining its pair's job
// along the key.
func jobByKey(t *testing.T, key string, moves int) sweepJob {
	t.Helper()
	parts := strings.SplitN(key, "/", 4)
	base := strings.Join(parts[:3], "/")
	for _, p := range sweepPairs() {
		if pairName(p)+base[strings.Index(base, "/"):] != base {
			continue
		}
		j := pairJob(p, base)
		for j.key != key {
			found := false
			for _, k := range refine(j, moves, sweepLevels) {
				if strings.HasPrefix(key, k.key) && (len(key) == len(k.key) || key[len(k.key)] == '/') {
					j, found = k, true
					break
				}
			}
			if !found {
				t.Fatalf("%s: no refinement of %s leads there", key, j.key)
			}
		}
		return j
	}
	t.Fatalf("%s: no such pair", key)
	return sweepJob{}
}

// TestSweepPresplitRule: when presplit skips a job, and when not.
func TestSweepPresplitRule(t *testing.T) {
	const hash, old = "h", "old"
	pair := "patroni-hung+write-refused/K0/G2"
	top := jobByKey(t, pair, 0)
	kids := refine(top, 0, sweepLevels) // split=aa, ab, ba, bb
	if len(kids) != 4 {
		t.Fatalf("%s: %d refinements, want the 4 node splits", pair, len(kids))
	}
	rec := func(recs map[string]sweepRecord, key, h, status string) {
		recs[key] = sweepRecord{hash: h, pair: key, status: status, line: len(recs)}
	}
	start := func() map[string]sweepRecord {
		recs := map[string]sweepRecord{}
		rec(recs, pair, hash, "INCOMPLETE")
		return recs
	}
	skip := func(recs map[string]sweepRecord, j sweepJob, maxLevel, after int) bool {
		return presplit(recs, hash, j, 0, maxLevel, after) != ""
	}

	recs := start()
	if skip(recs, kids[0], sweepLevels, 2) || skip(recs, top, sweepLevels, 2) {
		t.Errorf("no sibling searched: skipped")
	}
	rec(recs, kids[0].key, hash, "INCOMPLETE")
	if skip(recs, kids[1], sweepLevels, 2) {
		t.Errorf("one sibling did not complete: skipped")
	}
	rec(recs, kids[1].key, hash, "INCOMPLETE")
	if !skip(recs, kids[2], sweepLevels, 2) {
		t.Errorf("the last 2 searched siblings did not complete: not skipped")
	}
	if skip(recs, kids[2], sweepLevels, 0) || skip(recs, kids[2], sweepLevels, 3) {
		t.Errorf("SYNHA_MODEL_SWEEP_PRESPLIT 0 or 3 with 2 such siblings: skipped")
	}
	rec(recs, kids[2].key, hash, sweepSkipped)
	if !skip(recs, kids[3], sweepLevels, 2) {
		t.Errorf("after a SKIPPED sibling (not counted) and 2 that did not complete: not skipped")
	}

	recs = start()
	rec(recs, kids[0].key, hash, "INCOMPLETE")
	rec(recs, kids[1].key, hash, "complete")
	if skip(recs, kids[2], sweepLevels, 2) {
		t.Errorf("the last searched sibling completed: skipped")
	}
	rec(recs, kids[2].key, hash, "INCOMPLETE")
	if skip(recs, kids[3], sweepLevels, 2) {
		t.Errorf("of the last 2 searched siblings one completed: skipped")
	}

	recs = start()
	rec(recs, kids[0].key, hash, "complete")
	rec(recs, kids[1].key, hash, "INCOMPLETE")
	rec(recs, kids[2].key, hash, "INCOMPLETE")
	if !skip(recs, kids[3], sweepLevels, 2) {
		t.Errorf("the last 2 searched siblings did not complete, an earlier one did: not skipped")
	}

	recs = start()
	rec(recs, kids[0].key, old, "INCOMPLETE")
	rec(recs, kids[1].key, old, "INCOMPLETE")
	if skip(recs, kids[2], sweepLevels, 2) {
		t.Errorf("siblings of another serve.go: skipped")
	}

	// A job with nothing to split within the pass's levels is searched: in
	// a pass to level 1 (its refinements DEFERRED), and a leaf.
	recs = start()
	rec(recs, kids[0].key, hash, "INCOMPLETE")
	rec(recs, kids[1].key, hash, "INCOMPLETE")
	if skip(recs, kids[2], levelNode, 2) {
		t.Errorf("in a pass to level %d (its refinements past it): skipped", levelNode)
	}
	base := "patroni-no+store-restore/K1/G0/split=a/first=patroni-no/H=11/move-after=2/first-at=1"
	leaves := refine(jobByKey(t, base, 1), 1, sweepLevels)
	recs = map[string]sweepRecord{}
	rec(recs, leaves[0].key, hash, "INCOMPLETE")
	rec(recs, leaves[1].key, hash, "INCOMPLETE")
	if len(refine(leaves[2], 1, sweepLevels)) != 0 {
		t.Fatalf("%s: has refinements; want a leaf", leaves[2].key)
	}
	if presplit(recs, hash, leaves[2], 1, sweepLevels, 2) != "" {
		t.Errorf("a leaf (%s): skipped", leaves[2].key)
	}
	// A window's siblings are its own parent's refinements only: first-at=1
	// is no sibling of first-at=16+/first-at=17.
	w := jobByKey(t, "patroni-no+store-restore/K1/G0/split=a/first=patroni-no/H=11/move-after=2/first-at=16+/first-at=18", 1)
	recs = map[string]sweepRecord{}
	rec(recs, base, hash, "INCOMPLETE")
	rec(recs, "patroni-no+store-restore/K1/G0/split=a/first=patroni-no/H=11/move-after=2/first-at=2", hash, "INCOMPLETE")
	if presplit(recs, hash, w, 1, sweepLevels, 2) != "" {
		t.Errorf("%s: skipped for its parent's siblings", w.key)
	}
}

// TestSweepPresplitCoverage: a SKIPPED job never covers anything itself; a
// pair with one is covered only when every job it was refined into
// completes, and the coverage names those jobs, never the SKIPPED one.
func TestSweepPresplitCoverage(t *testing.T) {
	const hash = "h"
	pair := "patroni-hung+write-refused/K0/G2"
	top := jobByKey(t, pair, 0)
	const maxLevel = levelOrder
	recs := map[string]sweepRecord{}
	rec := func(key, status string) {
		recs[key] = sweepRecord{hash: hash, pair: key, status: status, line: len(recs)}
	}
	rec(pair, "INCOMPLETE")
	kids := refine(top, 0, maxLevel)
	var leaves []string
	for i, k := range kids {
		rec(k.key, map[bool]string{true: "INCOMPLETE", false: sweepSkipped}[i < 2])
		for _, g := range refine(k, 0, maxLevel) {
			leaves = append(leaves, g.key)
		}
	}
	check := func(want int, what string) []string {
		t.Helper()
		st, how := coverage(top, recs, hash, 0, maxLevel)
		if st != want {
			t.Errorf("%s: %s, want %s (%v)", what, sweepCoverage[st], sweepCoverage[want], how)
		}
		for _, h := range how {
			for _, k := range kids[2:] {
				if strings.Fields(h)[0] == k.key {
					t.Errorf("%s: the coverage names the SKIPPED job %s", what, k.key)
				}
			}
		}
		return how
	}
	check(sweepOpen, "SKIPPED jobs, their refinements not run")
	for _, l := range leaves {
		rec(l, "complete")
	}
	if how := check(sweepCovered, "every refinement complete"); len(how) != len(leaves) {
		t.Errorf("covered by %d jobs, want the %d refinements: %v", len(how), len(leaves), how)
	}
	delete(recs, leaves[len(leaves)-1])
	check(sweepOpen, "one refinement of a SKIPPED job not run")
	rec(leaves[len(leaves)-1], "INCOMPLETE")
	if _, how := coverage(top, recs, hash, 0, maxLevel); !strings.Contains(strings.Join(how, " "), "DEFERRED") {
		t.Errorf("a refinement INCOMPLETE at the pass's last level: %v, want it DEFERRED", how)
	}
	// Never complete: the SKIPPED job itself, whatever its refinements.
	for _, k := range kids[2:] {
		if st, _ := coverage(k, map[string]sweepRecord{k.key: recs[k.key]}, hash, 0, maxLevel); st == sweepCovered {
			t.Errorf("%s alone: COVERED", k.key)
		}
	}
}

// TestModelSweepPresplit: a sweep with a table so small that every job fills
// it records SKIPPED rows only where the rule says, with 0 states; run again,
// it searches no recorded job a second time and runs the SKIPPED jobs'
// refinements.
func TestModelSweepPresplit(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	dir := t.TempDir()
	t.Setenv("SYNHA_MODEL_SWEEP", dir)
	t.Setenv("SYNHA_MODEL_SWEEP_SET", "with:write-refused")
	t.Setenv("SYNHA_MODEL_SWEEP_FIRST", "patroni-hung")
	t.Setenv("SYNHA_MODEL_SWEEP_MOVES", "0")
	t.Setenv("SYNHA_MODEL_SWEEP_OPS", "2")
	t.Setenv("SYNHA_MODEL_SWEEP_WORKERS", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_MINUTES", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_BITS", "16")
	t.Setenv("SYNHA_MODEL_SWEEP_MAX", "30")
	t.Setenv("SYNHA_MODEL_SWEEP_STOP", "1")
	t.Setenv("SYNHA_MODEL_SWEEP_PAUSE", "")
	t.Setenv("SYNHA_MODEL_SWEEP_PRESPLIT", "2")
	hash := serveHash(t)
	type row struct {
		f    []string
		line int
	}
	read := func() []row {
		b, err := os.ReadFile(filepath.Join(dir, "results.tsv"))
		if err != nil {
			t.Fatal(err)
		}
		var rows []row
		for n, l := range strings.Split(string(b), "\n") {
			if f := strings.Split(l, "\t"); len(f) >= 15 && !strings.HasPrefix(l, "#") {
				rows = append(rows, row{f, n})
			}
		}
		return rows
	}
	parentOf := func(key string) string { return key[:strings.LastIndex(key, "/")] }

	TestModelSweep(t)
	first := read()
	skipped := map[string]bool{}
	for i, r := range first {
		key, status := r.f[2], r.f[4]
		if status != sweepSkipped {
			continue
		}
		skipped[key] = true
		if r.f[1] != hash || r.f[3] != "0" || !strings.HasPrefix(r.f[5], "not searched:") || r.f[6] != "none" || r.f[7] != "0" ||
			len(r.f) != 16 || r.f[15] != sweepModel {
			t.Errorf("SKIPPED row %q: want this serve.go, 0 states, why \"not searched: ...\", violations none, 0 s, "+
				"model %s (column 16, as in a searched row)", r.f, sweepModel)
		}
		j := jobByKey(t, key, 0)
		if j.level == 0 || len(refine(j, 0, sweepLevels)) == 0 {
			t.Errorf("%s SKIPPED: a pair's own job or a leaf", key)
		}
		// Its last 2 searched siblings, before it, did not complete.
		var sibs []string
		for _, s := range first[:i] {
			if parentOf(s.f[2]) == parentOf(key) && s.f[4] != sweepSkipped {
				sibs = append(sibs, s.f[4])
			}
		}
		if len(sibs) < 2 || sibs[len(sibs)-1] != "INCOMPLETE" || sibs[len(sibs)-2] != "INCOMPLETE" {
			t.Errorf("%s SKIPPED after searched siblings %v", key, sibs)
		}
	}
	searched := 0
	for _, r := range first {
		if r.f[4] != sweepSkipped {
			searched++
		}
	}
	if len(skipped) == 0 || searched != 30 {
		t.Fatalf("first run: %d SKIPPED rows, %d searched; want some SKIPPED, 30 searched (SYNHA_MODEL_SWEEP_MAX)",
			len(skipped), searched)
	}

	// Again: nothing recorded is searched again, and the refinements of the
	// SKIPPED jobs run.
	t.Setenv("SYNHA_MODEL_SWEEP_MAX", "80")
	TestModelSweep(t)
	second := read()
	seen := map[string]int{}
	for _, r := range second {
		seen[r.f[2]]++
	}
	for k, n := range seen {
		if n != 1 {
			t.Errorf("%s: %d rows; want 1 (nothing recorded runs again)", k, n)
		}
	}
	kidsRun := 0
	for _, r := range second[len(first):] {
		if skipped[parentOf(r.f[2])] {
			kidsRun++
		}
	}
	if kidsRun == 0 {
		t.Errorf("second run: no refinement of the %d SKIPPED jobs ran", len(skipped))
	}
	t.Logf("first run: %d rows (%d SKIPPED); second run: %d more, %d of them refinements of SKIPPED jobs",
		len(first), len(skipped), len(second)-len(first), kidsRun)
}
