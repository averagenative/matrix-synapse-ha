package serve_test

import (
	"bytes"
	"fmt"
	"hash/maphash"
	"sync"
	"testing"
	"time"
)

// TestModelKeyIsTheEncoding checks the search's key against encode itself.
// model.key encodes each node's part once and makes the mirror image's from
// it (encodeBoth), and takes the encodings of machines it wrote before from
// its cache (enc.machine); for every state of a few small searches, of pairs
// that put names in records, locks, boot IDs and strays, its encodings must be
// encode's without and with swap, byte for byte, with a cold cache and with
// the search's own (warm) one, and key the smaller of their hashes; hash, with
// the cache, must be encode's hash.
func TestModelKeyIsTheEncoding(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	jobs := []struct {
		pair       string
		moves, ops int
	}{
		{"crash+reboot", 1, 1},
		{"wall-step+store-restore", 1, 0},
		{"write-stray+store-restore", 0, 2},
		{"patroni-hung+write-refused", 0, 2},
		{"start-slow+token-fail", 1, 1},
		{"wall-step+patroni-no", 1, 1},
	}
	states := envInt("SYNHA_MODEL_KEY_STATES", 200000)
	for _, jb := range jobs {
		t.Run(jb.pair, func(t *testing.T) {
			var j sweepJob
			for _, p := range sweepPairs() {
				if pairName(p) == jb.pair {
					j = pairJob(p, fmt.Sprintf("%s/K%d/G%d", jb.pair, jb.moves, jb.ops))
				}
			}
			if j.key == "" {
				t.Fatalf("no pair %s", jb.pair)
			}
			cfg := j.config(jb.moves, jb.ops)
			cfg.tableBits, cfg.workers, cfg.maxStates, cfg.timeout = 20, 1, states, 2*time.Minute
			md, _ := searchModel(cfg)
			cfg.roots = []*world{md.fresh(0)}
			var mu sync.Mutex
			var n, bad int
			cfg.onState = func(w *world) {
				ref := func(swap bool) []byte {
					e := &enc{h: time.Duration(md.b.H) * unit, T: w.T, swap: swap}
					md.encode(e, w)
					return e.b
				}
				own, mirror := ref(false), ref(true)
				// hash, which takes machines from the cache too, and leaves
				// in it encodings without the names' places (enc.flips),
				// which encodeBoth must not take for its own.
				h0, h1 := md.hash(w, false), md.hash(w, true)
				cold := &enc{mc: &mcache{}}
				warm := encs.Get().(*enc)
				defer encs.Put(warm)
				mu.Lock()
				defer mu.Unlock()
				n++
				if (h0 != maphash.Bytes(hashSeed, own) || h1 != maphash.Bytes(hashSeed, mirror)) && bad < 3 {
					bad++
					t.Errorf("state %d: hash is not encode's: %s", n, md.summary(w))
				}
				for _, e := range []*enc{cold, warm} {
					o, m := md.encodeBoth(e, w)
					if (!bytes.Equal(o, own) || !bytes.Equal(m, mirror)) && bad < 3 {
						bad++
						t.Errorf("state %d: encodeBoth (cache cold %v) differs from encode:\n  own    %x\n  encode %x\n  mirror %x\n  swap   %x\n%s",
							n, e == cold, o, own, m, mirror, md.summary(w))
					}
				}
				if k := md.key(w); k != min(maphash.Bytes(hashSeed, own), maphash.Bytes(hashSeed, mirror)) && bad < 3 {
					bad++
					t.Errorf("state %d: key is not the smaller hash of encode's: %s", n, md.summary(w))
				}
			}
			rep := search(cfg)
			if n < states/2 {
				t.Errorf("only %d states checked (%s)", n, rep.stopped)
			}
			t.Logf("%d states: encodeBoth and key agree with encode", n)
		})
	}
}
