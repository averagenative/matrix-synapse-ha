package serve_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestModelKeySelfCheck: the search's sampled key self-check
// (searcher.checkKey) catches a wrong key. With every encoding taken from the
// cache spoiled (mcPoison), a search, with symmetry and without, halts with
// the mismatch and both encodings and is not complete, and search panics
// unless its caller takes the mismatch on itself; unspoiled, there is none. A
// sweep with the spoiled cache fails its test and writes no row (run in a
// child process, as the sweep's own test).
func TestModelKeySelfCheck(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	poison := func(b []byte) {
		if len(b) > 0 {
			b[0] ^= 0x80
		}
	}
	if dir := os.Getenv("SYNHA_MODEL_KEYCHECK_CHILD"); dir != "" {
		mcPoison = poison
		defer func() { mcPoison = nil }()
		for k, v := range map[string]string{"SYNHA_MODEL_SWEEP": dir, "SYNHA_MODEL_SWEEP_SET": "with:write-refused",
			"SYNHA_MODEL_SWEEP_FIRST": "patroni-hung", "SYNHA_MODEL_SWEEP_MOVES": "0", "SYNHA_MODEL_SWEEP_OPS": "2",
			"SYNHA_MODEL_SWEEP_WORKERS": "1", "SYNHA_MODEL_SWEEP_MINUTES": "1", "SYNHA_MODEL_SWEEP_BITS": "16",
			"SYNHA_MODEL_SWEEP_MAX": "3", "SYNHA_MODEL_SWEEP_STOP": "1", "SYNHA_MODEL_SWEEP_PAUSE": ""} {
			t.Setenv(k, v)
		}
		TestModelSweep(t)
		return
	}

	var pair sweepJob
	for _, p := range sweepPairs() {
		if pairName(p) == "wall-step+store-restore" {
			pair = pairJob(p, "wall-step+store-restore/K1/G0")
		}
	}
	split := refine(pair, 1, sweepLevels)[0]
	for _, j := range []sweepJob{pair, split} {
		for _, spoiled := range []bool{false, true} {
			cfg := j.config(1, 0)
			cfg.tableBits, cfg.workers, cfg.maxStates, cfg.timeout, cfg.reportMismatch = 20, 2, 150000, 2*time.Minute, true
			md := &model{b: cfg.b, cfg: cfg}
			if md.symmetric() != (j.key == pair.key) {
				t.Fatalf("%s: symmetric %v", j.key, md.symmetric())
			}
			cfg.roots = []*world{md.fresh(0)}
			if spoiled {
				mcPoison = poison
			}
			rep := search(cfg)
			mcPoison = nil
			switch {
			case !spoiled && rep.mismatch != "":
				t.Errorf("%s: a mismatch without a spoiled cache:\n%s", j.key, rep.mismatch)
			case spoiled && (!strings.Contains(rep.mismatch, "key self-check failed") ||
				!strings.Contains(rep.mismatch, "key's encoding") || rep.complete || rep.stopped != "key self-check failed"):
				t.Errorf("%s: with a spoiled cache: complete %v, stopped %q, mismatch %q", j.key, rep.complete, rep.stopped, rep.mismatch)
			}
			t.Logf("%s, spoiled %v: %d states, stopped %q", j.key, spoiled, rep.states, rep.stopped)
		}
	}
	// Without reportMismatch, search panics.
	func() {
		cfg := pair.config(1, 0)
		cfg.tableBits, cfg.workers, cfg.maxStates, cfg.timeout = 20, 1, 150000, 2*time.Minute
		md := &model{b: cfg.b, cfg: cfg}
		cfg.roots = []*world{md.fresh(0)}
		mcPoison = poison
		defer func() {
			mcPoison = nil
			if r := recover(); r == nil || !strings.Contains(r.(string), "key self-check failed") {
				t.Errorf("search with a spoiled cache: panic %v, want the self-check's", r)
			}
		}()
		search(cfg)
	}()

	// The sweep, in a child process: it fails, and no row is written.
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestModelKeySelfCheck$", "-test.v", "-test.count=1")
	cmd.Env = append(os.Environ(), "SYNHA_MODEL_KEYCHECK_CHILD="+dir)
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "key self-check failed") || !strings.Contains(string(out), "--- FAIL") {
		t.Errorf("the sweep with a spoiled cache: exit %v, output:\n%s", err, out)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "results.tsv"))
	for _, l := range strings.Split(string(b), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			t.Errorf("the failed sweep wrote a row: %s", l)
		}
	}
	t.Logf("the sweep with a spoiled cache failed (%v) and wrote no row", err)
}
