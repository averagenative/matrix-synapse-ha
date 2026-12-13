package serve_test

// The search of the model checker, with bounded memory.
//
// Exhaustive mode is a parallel depth-first search. Each worker keeps only
// its current path: a stack of frames, each holding the children of its
// state that were new when it was expanded. A child is entered in the visited
// table when it is generated, so no state is expanded twice and every state
// entered is expanded (unless the depth cap cuts it off, which the report
// says). Idle workers take tasks that busy workers split off the bottom of
// their stacks; a task carries its path from the root as choice indices, so
// a violation's trace is replayed from the root.
//
// The visited table holds 64-bit hashes of the canonical encoding
// (model_world_test.go) in a fixed-size open-addressing table (hash
// compaction): its memory is fixed when the search starts, and when it is
// full the search stops and reports itself incomplete. Two states whose
// hashes collide count as one, so a state can be missed: with n states the
// chance of any collision is about n*n/2^65 (below 1e-5 for 2^25 states).
//
// Random mode walks single paths from the root, choosing among successors at
// random with a seed, with fault budgets of its own: fixed memory, no
// visited set, no completeness claim.

import (
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// --- the visited table -------------------------------------------------------------

type vtable struct {
	slots []atomic.Uint64
	mask  uint64
	used  atomic.Int64
	limit int64
}

// spare is the table of the last search that ended, kept for the next one
// of its size. The sweep runs its jobs one after another in one process
// under ulimit -v, and a fresh table each time did not always reuse the old
// one's address space: a sweep process died allocating its second 2^27
// table (1 GB) with 2.8 GB of heap mapped.
var spare struct {
	sync.Mutex
	t *vtable
}

func newTable(bits int) *vtable {
	n := 1 << bits
	spare.Lock()
	t := spare.t
	spare.t = nil
	spare.Unlock()
	if t != nil && len(t.slots) == n {
		clear(t.slots)
		t.used.Store(0)
		return t
	}
	runtime.GC()
	return &vtable{slots: make([]atomic.Uint64, n), mask: uint64(n - 1), limit: int64(n) / 10 * 8}
}

// release keeps t for the next search; no one may use it any more.
func (t *vtable) release() {
	spare.Lock()
	spare.t = t
	spare.Unlock()
}

func mix(h uint64) uint64 {
	h ^= h >> 31
	h *= 0x7fb5d329728ea185
	h ^= h >> 27
	h *= 0x81dadef4bc2dd44d
	h ^= h >> 33
	return h
}

// add enters h: added when it was not there; full when the table is at its
// load limit and h could not be entered.
func (t *vtable) add(h uint64) (added, full bool) {
	if h == 0 {
		h = 1
	}
	for i := mix(h) & t.mask; ; i = (i + 1) & t.mask {
		switch v := t.slots[i].Load(); v {
		case h:
			return false, false
		case 0:
			if t.used.Load() >= t.limit {
				return false, true
			}
			if t.slots[i].CompareAndSwap(0, h) {
				t.used.Add(1)
				return true, false
			}
			if t.slots[i].Load() == h {
				return false, false
			}
		}
	}
}

// --- the liveness cache ----------------------------------------------------------------

// lcache is a direct-mapped cache of liveness results: the high 48 bits of a
// state's hash and 16 bits of value in one word. A lost entry costs only time.
type lcache struct {
	slots []atomic.Uint64
	mask  uint64
}

func newCache(bits int) *lcache {
	return &lcache{slots: make([]atomic.Uint64, 1<<bits), mask: 1<<bits - 1}
}

func (c *lcache) get(h uint64) (int, bool) {
	v := c.slots[mix(h)&c.mask].Load()
	if v == 0 || v>>16 != h>>16 {
		return 0, false
	}
	return int(v&0xffff) - 1, true
}

func (c *lcache) put(h uint64, units int) {
	c.slots[mix(h)&c.mask].Store(h>>16<<16 | uint64(units+1)&0xffff)
}

// --- the exhaustive search ----------------------------------------------------------------

type kid struct {
	w *world
	c uint16
}

type frame struct {
	w    *world
	c    uint16 // the choice that led here from the frame below
	kids []kid
	next int
}

type task struct {
	w    *world
	path []uint16
}

type violation struct {
	msg  string
	n    int
	path []uint16
	tail string // for liveness: the healthy continuation's end
	T    int
}

type report struct {
	cfg      *config
	md       *model
	mode     string
	states   int64
	depth    int
	maxT     int
	complete bool
	stopped  string
	elapsed  time.Duration
	viol     map[string]*violation
	// excuses counts the states whose overlap of two Synapses was excused,
	// by excuse.
	excuses    map[string]int64
	covered    int64
	liveChecks int64
	liveLost   int64
	liveMax    int
	restoreS4  int64
	truncated  int64
	heapMax    uint64
	tableBits  int
	walks      int64
	steps      int64
	// mismatch: the key self-check failed (searcher.checkKey), with both
	// encodings; the report is then never complete.
	mismatch string
}

type searcher struct {
	cfg   *config
	md    *model
	vis   *vtable
	live  *lcache
	start time.Time

	mu       sync.Mutex
	cond     *sync.Cond
	queue    []task
	idle     int
	workers  int
	done     bool
	stop     atomic.Bool
	why      string
	idleN    atomic.Int32
	qlen     atomic.Int32
	maxDepth atomic.Int64
	// all are the workers' tallies (the growth log reads their tried).
	all []*counts

	rep *report
	// debugT: SYNHA_MODEL_DEBUG_T, read once (reading it for each state
	// cost a lookup and an error to throw away).
	debugT int
	// mismatch: the first failed key self-check (checkKey).
	mismatch string
}

// keyCheckShift: checkKey sees the worlds whose key's top 12 bits are 0,
// about 1 in 4096 (by the key, so the same ones in every run).
const keyCheckShift = 52

// checkKey recomputes world w's key with encode alone (plainKey: none of
// key's fast paths, encodeBoth and the cache of enc.machine and enc.disk),
// and when it is not k, the key the search computed, it halts the search
// with both encodings: a wrong key merges distinct states without a trace.
func (s *searcher) checkKey(w *world, k uint64) {
	pk, own, mirror := s.md.plainKey(w)
	if pk == k {
		return
	}
	fown, fmirror := s.md.fastEncoding(w)
	msg := fmt.Sprintf("key self-check failed: the search's key %016x is not encode's %016x, at T=%d: %s\n"+
		"  key's encoding         %x\n  encode's               %x\n  key's mirror encoding  %x\n  encode's with swap     %x",
		k, pk, w.T, s.md.summary(w), fown, own, fmirror, mirror)
	s.mu.Lock()
	if s.mismatch == "" {
		s.mismatch = msg
	}
	s.mu.Unlock()
	s.halt("key self-check failed")
}

// counts are a worker's tallies, merged at the end.
type counts struct {
	// tried: successors looked up in the visited table, new or not.
	tried                                                       atomic.Int64
	states, covered, liveChecks, liveLost, restoreS4, truncated int64
	depth, maxT, liveMax                                        int
	excuses                                                     map[string]int64
	viol                                                        map[string]*violation
}

func (s *searcher) halt(why string) {
	s.mu.Lock()
	if s.why == "" {
		s.why = why
	}
	s.done = true
	s.stop.Store(true)
	s.cond.Broadcast()
	s.mu.Unlock()
}

// get waits for a task; false when the search is over.
func (s *searcher) get() (task, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.done {
			return task{}, false
		}
		if n := len(s.queue); n > 0 {
			t := s.queue[n-1]
			s.queue = s.queue[:n-1]
			s.qlen.Store(int32(len(s.queue)))
			return t, true
		}
		s.idle++
		s.idleN.Store(int32(s.idle))
		if s.idle == s.workers {
			s.done = true
			s.cond.Broadcast()
			return task{}, false
		}
		s.cond.Wait()
		s.idle--
		s.idleN.Store(int32(s.idle))
	}
}

// hungry: some worker waits for work.
func (s *searcher) hungry() bool { return s.idleN.Load() > 0 && s.qlen.Load() == 0 }

func (s *searcher) give(ts []task) {
	s.mu.Lock()
	s.queue = append(s.queue, ts...)
	s.qlen.Store(int32(len(s.queue)))
	s.cond.Broadcast()
	s.mu.Unlock()
}

// searchModel is the model a search of cfg runs on: H raised to what its wall
// steps need (wallHorizon), with a note for its report when it was; never in
// the pair sweep (TestModelWallHorizon).
func searchModel(cfg *config) (*model, string) {
	md := &model{b: cfg.b, cfg: cfg}
	if k := wallSteps(cfg); md.b.H < md.b.wallHorizon(k) {
		md.b.H = md.b.wallHorizon(k)
		return md, fmt.Sprintf(", horizon %d for %d wall steps", md.b.H, k)
	}
	return md, ""
}

func search(cfg *config) *report {
	md, note := searchModel(cfg)
	mode := "exhaustive" + note
	bits := cfg.tableBits
	if bits == 0 {
		bits = 24
	}
	rep := &report{cfg: cfg, md: md, mode: mode, viol: map[string]*violation{}, excuses: map[string]int64{}, tableBits: bits}
	defer softLimit(int64(8) << bits)()
	s := &searcher{cfg: cfg, md: md, vis: newTable(bits), live: newCache(20), start: time.Now(), rep: rep,
		debugT: envInt("SYNHA_MODEL_DEBUG_T", 0)}
	s.cond = sync.NewCond(&s.mu)
	s.workers = cfg.workers
	if s.workers <= 0 {
		s.workers = min(runtime.GOMAXPROCS(0), 16)
	}
	all := make([]*counts, s.workers)
	for j, r := range cfg.roots {
		if added, _ := s.vis.add(md.key(r)); added {
			s.queue = append(s.queue, task{w: r, path: []uint16{uint16(j)}})
		}
	}
	heap := watchHeap(&rep.heapMax)
	if os.Getenv("SYNHA_MODEL_PROGRESS") != "" {
		go s.progress()
	}
	var wg sync.WaitGroup
	for k := range s.workers {
		c := &counts{excuses: map[string]int64{}, viol: map[string]*violation{}}
		all[k] = c
		c.states = 0
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.work(c)
		}()
	}
	s.all = all
	growthStop, growthDone := make(chan struct{}), make(chan struct{})
	if cfg.growth != "" {
		go s.growthLog(cfg.growth, growthStop, growthDone)
	} else {
		close(growthDone)
	}
	if cfg.timeout > 0 || !cfg.stopAt.IsZero() || cfg.pause != "" {
		go func() {
			var limit <-chan time.Time
			if cfg.timeout > 0 {
				t := time.NewTimer(cfg.timeout)
				defer t.Stop()
				limit = t.C
			}
			for n := 0; ; n++ {
				select {
				case <-limit:
					s.halt(fmt.Sprintf("time limit %s", cfg.timeout))
					return
				case <-time.After(100 * time.Millisecond):
					if !cfg.stopAt.IsZero() && !time.Now().Before(cfg.stopAt) {
						s.halt(scheduleStop)
						return
					}
					if n%10 == 0 && paused(cfg.pause) {
						s.halt(pauseStop)
						return
					}
					s.mu.Lock()
					d := s.done
					s.mu.Unlock()
					if d {
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(growthStop)
	<-growthDone
	heap()
	s.vis.release()
	rep.states = int64(len(cfg.roots))
	for _, c := range all {
		rep.states += c.states
		rep.covered += c.covered
		rep.liveChecks += c.liveChecks
		rep.liveLost += c.liveLost
		rep.restoreS4 += c.restoreS4
		rep.truncated += c.truncated
		rep.depth = max(rep.depth, c.depth)
		rep.maxT = max(rep.maxT, c.maxT)
		rep.liveMax = max(rep.liveMax, c.liveMax)
		for k, v := range c.excuses {
			rep.excuses[k] += v
		}
		for k, v := range c.viol {
			if r := rep.viol[k]; r == nil {
				rep.viol[k] = v
			} else {
				r.n += v.n
				if len(v.path) < len(r.path) {
					r.path, r.msg, r.tail, r.T = v.path, v.msg, v.tail, v.T
				}
			}
		}
	}
	rep.stopped = s.why
	rep.complete = s.why == "" && rep.truncated == 0
	rep.elapsed = time.Since(s.start)
	if rep.mismatch = s.mismatch; rep.mismatch != "" {
		rep.complete = false
		if !cfg.reportMismatch {
			panic("model: " + rep.mismatch)
		}
	}
	return rep
}

// growthLog writes the search's growth to path, a line a minute and one at
// the end: the minutes, the states so far, the new states since the line
// before, the share of the successors looked up since then that were seen
// already, the depth and the shared queue. The sweep keeps one a job, to
// judge whether a larger table would let a job that filled its table finish:
// new states a minute stay flat to the end (the workers search depth first),
// while the seen share climbs toward 1 as the search nears its end.
func (s *searcher) growthLog(path string, stop <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	f, err := os.Create(path)
	if err != nil {
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "# %s: minutes\tstates\tnew states\tseen share\tdepth\tqueue\n", s.cfg.name)
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	var last, lastTried int64
	sample := func() {
		n, tried := s.vis.used.Load(), int64(0)
		for _, c := range s.all {
			tried += c.tried.Load()
		}
		seen := 0.0
		if d := tried - lastTried; d > 0 {
			seen = 1 - float64(n-last)/float64(d)
		}
		s.mu.Lock()
		q := len(s.queue)
		s.mu.Unlock()
		fmt.Fprintf(f, "%.1f\t%d\t%d\t%.3f\t%d\t%d\n", time.Since(s.start).Minutes(), n, n-last, seen, s.maxDepth.Load(), q)
		last, lastTried = n, tried
	}
	for {
		select {
		case <-t.C:
			sample()
		case <-stop:
			sample()
			return
		}
	}
}

// progress prints the search's progress every ten seconds (SYNHA_MODEL_PROGRESS).
func (s *searcher) progress() {
	var m runtime.MemStats
	for {
		time.Sleep(10 * time.Second)
		s.mu.Lock()
		d := s.done
		s.mu.Unlock()
		if d {
			return
		}
		runtime.ReadMemStats(&m)
		inuse := m.HeapInuse
		runtime.GC()
		runtime.ReadMemStats(&m)
		s.mu.Lock()
		q := len(s.queue)
		s.mu.Unlock()
		fmt.Fprintf(os.Stderr, "model %s: %s, %d states, depth %d, heap %d MB, live after GC %d MB, queue %d, idle %d\n", s.cfg.name,
			time.Since(s.start).Round(time.Second), s.vis.used.Load(), s.maxDepth.Load(), inuse>>20, m.HeapAlloc>>20, q, s.idleN.Load())
		if p := os.Getenv("SYNHA_MODEL_HEAPPROF"); p != "" {
			if f, err := os.Create(p); err == nil {
				_ = pprof.WriteHeapProfile(f)
				_ = f.Close()
			}
		}
	}
}

// softLimit sets the runtime's soft memory limit to a search's fixed table
// and 768 MB for everything else, so that the collector keeps the garbage of
// the search's high allocation rate down; it returns the restore.
func softLimit(table int64) func() {
	prev := debug.SetMemoryLimit(table + 768<<20)
	return func() { debug.SetMemoryLimit(prev) }
}

// watchHeap samples the heap until the returned function is called.
func watchHeap(max_ *uint64) func() {
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var m runtime.MemStats
		for {
			runtime.ReadMemStats(&m)
			*max_ = max(*max_, m.HeapInuse)
			select {
			case <-stop:
				return
			case <-time.After(200 * time.Millisecond):
			}
		}
	}()
	return func() { close(stop); wg.Wait() }
}

func pathOf(prefix []uint16, stack []frame, extra ...uint16) []uint16 {
	p := slices.Clone(prefix)
	for _, f := range stack[1:] {
		p = append(p, f.c)
	}
	return append(p, extra...)
}

// scheduleStop is the reason a search stopped at config.stopAt.
const scheduleStop = "the sweep's worker schedule"

// pauseStop is the reason a search stopped because config.pause holds the
// sweep (paused: it exists and is fresh).
const pauseStop = "the sweep's pause file"

// keepWindow is how many frames at the top of a stack keep their children's
// worlds; deeper frames keep the choice indices only and regenerate the
// worlds (successors are deterministic) when the search returns to them.
const keepWindow = 16

// regen fills in the worlds of f's remaining children.
func (s *searcher) regen(f *frame) {
	if f.next >= len(f.kids) || f.kids[f.next].w != nil {
		return
	}
	ss := s.md.successors(f.w, false)
	for j := f.next; j < len(f.kids); j++ {
		w := ss[f.kids[j].c].w
		s.md.track(w)
		f.kids[j].w = w
	}
}

func (s *searcher) work(c *counts) {
	cfg := s.cfg
	maxDepth := cfg.maxDepth
	if maxDepth <= 0 {
		maxDepth = 4000
	}
	for {
		t, ok := s.get()
		if !ok {
			return
		}
		stack := []frame{{w: t.w}}
		stack[0].kids = s.expand(c, t.w, t.path, stack)
		for len(stack) > 0 && !s.stop.Load() {
			top := &stack[len(stack)-1]
			if top.next == len(top.kids) {
				stack[len(stack)-1] = frame{}
				stack = stack[:len(stack)-1]
				continue
			}
			s.regen(top)
			k := top.kids[top.next]
			top.kids[top.next].w = nil
			top.next++
			if len(stack) >= maxDepth {
				c.truncated++
				continue
			}
			// Split work off the bottom of the stack for idle workers.
			if s.hungry() {
				for j := range stack {
					f := &stack[j]
					if f.next < len(f.kids) {
						s.regen(f)
						var ts []task
						base := pathOf(t.path, stack[:j+1])
						for _, kk := range f.kids[f.next:] {
							ts = append(ts, task{w: kk.w, path: append(slices.Clone(base), kk.c)})
						}
						f.kids, f.next = nil, 0
						s.give(ts)
						break
					}
				}
			}
			stack = append(stack, frame{w: k.w, c: k.c})
			if d := len(stack) - 1 - keepWindow; d >= 0 {
				f := &stack[d]
				for j := f.next; j < len(f.kids); j++ {
					f.kids[j].w = nil
				}
			}
			n := &stack[len(stack)-1]
			n.kids = s.expand(c, k.w, t.path, stack)
			if d := len(t.path) + len(stack) - 1; d > c.depth {
				c.depth = d
				if int64(d) > s.maxDepth.Load() {
					s.maxDepth.Store(int64(d))
				}
			}
		}
	}
}

// expand generates w's successors, enters them in the visited table, checks
// the new ones, and returns those to explore.
func (s *searcher) expand(c *counts, w *world, prefix []uint16, stack []frame) []kid {
	md, cfg := s.md, s.cfg
	var out []kid
	succs := md.successors(w, false)
	var seen []*world // visited before: given back to worldPool at the end
	defer func() {
		for _, nw := range seen {
			// Only a world no other successor shares, so none kept it
			// (each successor is a clone of its own, but this does not
			// rely on it).
			n := 0
			for _, sc := range succs {
				if sc.w == nw {
					n++
				}
			}
			if n == 1 {
				worldPool.Put(nw)
			}
		}
	}()
	for j, sc := range succs {
		nw := sc.w
		md.track(nw)
		c.tried.Add(1)
		k := md.key(nw)
		if k>>keyCheckShift == 0 {
			s.checkKey(nw, k)
		}
		added, full := s.vis.add(k)
		if full {
			s.halt(fmt.Sprintf("the visited table is full (2^%d slots)", s.rep.tableBits))
			return nil
		}
		if !added {
			seen = append(seen, nw)
			continue
		}
		c.states++
		if cfg.onState != nil {
			cfg.onState(nw)
		}
		c.maxT = max(c.maxT, nw.T)
		if dbgT := s.debugT; dbgT > 0 && nw.T >= dbgT {
			_, tr := s.rep.replay(pathOf(prefix, stack, uint16(j)))
			panic(fmt.Sprintf("DEBUG state at T=%d:\n%s", nw.T, tr))
		}
		if cfg.maxStates > 0 && s.vis.used.Load() >= int64(cfg.maxStates) {
			s.halt(fmt.Sprintf("state limit %d", cfg.maxStates))
		}
		if slices.Contains(nw.tags, "S4-after-restore") {
			c.restoreS4++
		}
		if len(cfg.milestones) > 0 && nw.prog == len(cfg.milestones) {
			c.covered++
		}
		v, exc := md.check(nw)
		if exc != "" {
			c.excuses[exc]++
		}
		if v != "" {
			c.record(v, pathOf(prefix, stack, uint16(j)), "", nw.T)
			if cfg.first {
				s.halt("first violation")
			}
			continue
		}
		if cfg.liveness && slices.Contains(nw.tags, "advance") {
			s.liveness(c, nw, pathOf(prefix, stack, uint16(j)))
		}
		out = append(out, kid{w: nw, c: uint16(j)})
	}
	return out
}

func (c *counts) record(msg string, path []uint16, tail string, T int) {
	p := msg[:strings.IndexByte(msg, ':')]
	if v := c.viol[p]; v == nil {
		c.viol[p] = &violation{msg: msg, n: 1, path: path, tail: tail, T: T}
	} else {
		v.n++
		if len(path) < len(v.path) {
			v.msg, v.path, v.tail, v.T = msg, path, tail, T
		}
	}
}

func (s *searcher) liveness(c *counts, w *world, path []uint16) {
	md := s.md
	hs := []int{w.lock}
	if w.lock < 0 {
		hs = []int{0, 1}
	}
	for _, h := range hs {
		c.liveChecks++
		if lost(w, h) {
			c.liveLost++
			continue
		}
		r := md.live(w, h, s.live)
		if r.units == -2 {
			c.liveLost++
			continue
		}
		if r.units >= 0 {
			c.liveMax = max(c.liveMax, r.units)
		}
		if r.units >= 0 && r.units <= md.liveBound() {
			continue
		}
		msg := fmt.Sprintf("L1: with faults over and %s holding the lock, %s does not serve within %d units", names[h], names[h], md.liveBound())
		switch {
		case r.stuck:
			msg = fmt.Sprintf("L2: with faults over and %s holding the lock, the world reaches a fixed point where %s never serves", names[h], names[h])
		case r.units > 0:
			msg += fmt.Sprintf(" (it does after %d)", r.units)
		}
		c.record(msg, path, r.why, w.T)
		if s.cfg.first {
			s.halt("first violation")
		}
	}
}

// --- random walks ------------------------------------------------------------------------

// walk runs random walks from the roots until the time or step budget is
// spent. Each walk has the config's fault budgets; faults are chosen with
// probability pFault at each step where one is enabled.
func walk(cfg *config, seed uint64, steps int64, pFault float64, maxLen int) *report {
	md, note := searchModel(cfg)
	rep := &report{cfg: cfg, md: md, mode: fmt.Sprintf("random (seed %d)", seed) + note, viol: map[string]*violation{}, excuses: map[string]int64{}}
	defer softLimit(0)()
	start := time.Now()
	workers := cfg.workers
	if workers <= 0 {
		workers = min(runtime.GOMAXPROCS(0), 12)
	}
	cache := newCache(18)
	all := make([]*counts, workers)
	var budget atomic.Int64
	budget.Store(steps)
	var walks atomic.Int64
	var stop atomic.Bool
	heap := watchHeap(&rep.heapMax)
	var wg sync.WaitGroup
	for k := range workers {
		c := &counts{excuses: map[string]int64{}, viol: map[string]*violation{}}
		all[k] = c
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(k)))
			s := &searcher{cfg: cfg, md: md, live: cache, debugT: envInt("SYNHA_MODEL_DEBUG_T", 0)}
			for !stop.Load() && budget.Load() > 0 && (cfg.timeout <= 0 || time.Since(start) < cfg.timeout) {
				walks.Add(1)
				j := rng.IntN(len(cfg.roots))
				w := cfg.roots[j]
				path := []uint16{uint16(j)}
				for n := 0; n < maxLen; n++ {
					ss := md.successors(w, false)
					if len(ss) == 0 {
						break
					}
					var plain, faulty []int
					for i, sc := range ss {
						if sc.w.faults > w.faults {
							faulty = append(faulty, i)
						} else {
							plain = append(plain, i)
						}
					}
					var i int
					if len(faulty) > 0 && (len(plain) == 0 || rng.Float64() < pFault) {
						i = faulty[rng.IntN(len(faulty))]
					} else {
						i = plain[rng.IntN(len(plain))]
					}
					w = ss[i].w
					path = append(path, uint16(i))
					md.track(w)
					c.states++
					c.maxT = max(c.maxT, w.T)
					c.depth = max(c.depth, len(path)-1)
					v, exc := md.check(w)
					if exc != "" {
						c.excuses[exc]++
					}
					if v != "" {
						c.record(v, slices.Clone(path), "", w.T)
						if cfg.first {
							stop.Store(true)
						}
						break
					}
					if cfg.liveness && slices.Contains(w.tags, "advance") && rng.IntN(4) == 0 {
						s.liveness(c, w, slices.Clone(path))
					}
				}
				budget.Add(-int64(len(path)))
			}
		}()
	}
	wg.Wait()
	heap()
	for _, c := range all {
		rep.states += c.states
		rep.liveChecks += c.liveChecks
		rep.liveLost += c.liveLost
		rep.depth = max(rep.depth, c.depth)
		rep.maxT = max(rep.maxT, c.maxT)
		rep.liveMax = max(rep.liveMax, c.liveMax)
		for k, v := range c.excuses {
			rep.excuses[k] += v
		}
		for k, v := range c.viol {
			if r := rep.viol[k]; r == nil {
				rep.viol[k] = v
			} else {
				r.n += v.n
				if len(v.path) < len(r.path) {
					r.path, r.msg, r.tail, r.T = v.path, v.msg, v.tail, v.T
				}
			}
		}
	}
	rep.walks = walks.Load()
	rep.steps = rep.states
	rep.elapsed = time.Since(start)
	rep.stopped = "sampled"
	return rep
}
