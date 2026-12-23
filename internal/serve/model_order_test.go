package serve_test

// The order a search visits states in, against the states it reaches.

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unsafe"
)

// TestModelSearchOrder: two exact searches of one job in two orders reach
// the same set of dead-value-insensitive keys (deadRule), though their exact
// keys and counts differ (deadRule says why); and, for the default job,
// without the rule's boot part (another boot's uptimes) they do not, so the
// check can tell.
//
// Each search is a one-worker DFS that visits states as search does with one
// worker (every new successor enters the table when its parent is expanded;
// then the first of them is explored): the first takes each world's
// successors in their order, and must count what search counts with one
// worker; the second takes them reversed (SYNHA_MODEL_ORDERCHECK_ORDER:
// reverse, or seed:N for a shuffle seeded by N and the parent's key). Where
// the dead keys differ it prints, for a few exact keys one search lacks, the
// first step out of the other's set: the two searches' worlds for its source
// state (equal keys) where they differ, and the step's successors.
//
// Opt in: SYNHA_MODEL_ORDERCHECK=1 (_JOBS: pair jobs, comma separated;
// default reboot+patroni-hung/K1/G0, about two minutes with one worker,
// whose orders differ in about 3% of their exact keys; _BITS: the tables'
// size, default 24).
func TestModelSearchOrder(t *testing.T) {
	if os.Getenv("SYNHA_MODEL_ORDERCHECK") == "" {
		t.Skip("opt in with SYNHA_MODEL_ORDERCHECK=1")
	}
	const defaultJob = "reboot+patroni-hung/K1/G0"
	jobs := os.Getenv("SYNHA_MODEL_ORDERCHECK_JOBS")
	if jobs == "" {
		jobs = defaultJob
	}
	order := os.Getenv("SYNHA_MODEL_ORDERCHECK_ORDER")
	if order == "" {
		order = "reverse"
	}
	bits := envInt("SYNHA_MODEL_ORDERCHECK_BITS", 24)
	for _, key := range strings.Split(jobs, ",") {
		t.Run(key, func(t *testing.T) {
			j, moves, ops := pairJobByKey(t, key)
			cfg := j.config(moves, ops)
			cfg.workers, cfg.tableBits = 1, bits
			root := (&model{b: cfg.b, cfg: cfg}).fresh(0)
			cfg.roots = []*world{root}
			md, _ := searchModel(cfg)
			rep := search(cfg)
			if !rep.complete || len(rep.viol) > 0 {
				t.Fatalf("search: complete %v (%s), violations %v", rep.complete, rep.stopped, rep.viol)
			}
			a, b := orderSearch(t, md, root, "natural", bits), orderSearch(t, md, root, order, bits)
			if int64(len(a.keys)) != rep.states {
				t.Fatalf("the DFS in order counts %d states, search with one worker %d: it no longer visits as search does",
					len(a.keys), rep.states)
			}
			for _, r := range []*orderRun{a, b} {
				t.Logf("%-8s %d states, %d dead keys (%d with another boot's uptimes), depth %d, max T %d",
					r.name, len(r.keys), len(r.dead), len(r.uptimes), r.depth, r.maxT)
			}
			ea, eb := sortedDiff(a.exact, b.exact)
			da, db := sortedDiff(a.dead, b.dead)
			ua, ub := sortedDiff(a.uptimes, b.uptimes)
			t.Logf("exact keys only %s %d, only %s %d; dead keys %d, %d; with another boot's uptimes %d, %d",
				a.name, ea, b.name, eb, da, db, ua, ub)
			if da != 0 || db != 0 {
				t.Errorf("the two orders reach different dead keys: %d only %s, %d only %s", da, a.name, db, b.name)
				orderDiagnose(t, md, root, a, b)
				orderDiagnose(t, md, root, b, a)
			}
			if key == defaultJob && ua == 0 && ub == 0 {
				t.Errorf("without its boot part the rule still gives both orders the same keys: the check cannot tell")
			}
		})
	}
}

// pairJobByKey: the unsplit pair job pair/Kk/Gg.
func pairJobByKey(t *testing.T, key string) (sweepJob, int, int) {
	t.Helper()
	parts := strings.Split(key, "/")
	var moves, ops int
	if len(parts) != 3 {
		t.Fatalf("%s: not pair/K/G", key)
	}
	if _, err := fmt.Sscanf(parts[1]+" "+parts[2], "K%d G%d", &moves, &ops); err != nil {
		t.Fatalf("%s: %v", key, err)
	}
	for _, p := range sweepPairs() {
		if pairName(p) == parts[0] {
			return pairJob(p, key), moves, ops
		}
	}
	t.Fatalf("%s: no such pair", key)
	return sweepJob{}, 0, 0
}

// orderRun is one search's states, numbered as found (0: the root), with
// their keys and how they were reached, and its sorted key sets.
type orderRun struct {
	name                 string
	keys, deads, upts    []uint64 // by state
	parent               []int32
	choice               []uint16
	depth, maxT          int
	exact, dead, uptimes []uint64 // sorted sets
}

func orderPerm(mode string, n int, parentKey uint64, buf []int) []int {
	buf = buf[:0]
	for j := range n {
		buf = append(buf, j)
	}
	switch {
	case mode == "natural":
	case mode == "reverse":
		slices.Reverse(buf)
	case strings.HasPrefix(mode, "seed:"):
		seed, err := strconv.ParseUint(mode[len("seed:"):], 10, 64)
		if err != nil {
			panic("order " + mode)
		}
		r := rand.New(rand.NewPCG(seed, parentKey))
		r.Shuffle(n, func(a, b int) { buf[a], buf[b] = buf[b], buf[a] })
	default:
		panic("order " + mode)
	}
	return buf
}

func orderSearch(t *testing.T, md *model, root *world, mode string, bits int) *orderRun {
	r := &orderRun{name: mode}
	vis := newTable(bits)
	defer vis.release()
	enter := func(w *world, k uint64, parent int32, choice uint16) {
		r.keys = append(r.keys, k)
		r.deads = append(r.deads, md.deadKey(w))
		r.upts = append(r.upts, md.deadKeyBy(w, deadRule{uptimes: true}))
		r.parent = append(r.parent, parent)
		r.choice = append(r.choice, choice)
		r.maxT = max(r.maxT, w.T)
	}
	rk := md.key(root)
	vis.add(rk)
	enter(root, rk, -1, 0)
	type frame struct {
		ids    []int32
		worlds []*world
		next   int
	}
	var perm []int
	expand := func(w *world, id int32) frame {
		var f frame
		ss := md.successors(w, false)
		perm = orderPerm(mode, len(ss), r.keys[id], perm)
		for _, j := range perm {
			nw := ss[j].w
			md.track(nw)
			k := md.key(nw)
			added, full := vis.add(k)
			if full {
				t.Fatalf("%s: the table is full", mode)
			}
			if !added {
				continue
			}
			enter(nw, k, id, uint16(j))
			if v, _ := md.check(nw); v != "" {
				continue
			}
			f.ids = append(f.ids, int32(len(r.keys)-1))
			f.worlds = append(f.worlds, nw)
		}
		return f
	}
	stack := []frame{expand(root, 0)}
	for len(stack) > 0 {
		top := &stack[len(stack)-1]
		if top.next == len(top.ids) {
			stack = stack[:len(stack)-1]
			continue
		}
		id, w := top.ids[top.next], top.worlds[top.next]
		top.worlds[top.next] = nil
		top.next++
		if len(stack) >= 4000 {
			t.Fatalf("%s: deeper than search goes", mode)
		}
		stack = append(stack, expand(w, id))
		r.depth = max(r.depth, len(stack)-1)
	}
	set := func(ks []uint64) []uint64 {
		s := slices.Clone(ks)
		slices.Sort(s)
		return slices.Clip(slices.Compact(s))
	}
	r.exact, r.dead, r.uptimes = set(r.keys), set(r.deads), set(r.upts)
	return r
}

// sortedDiff: how many of a are not in b, and of b not in a (sorted sets).
func sortedDiff(a, b []uint64) (int, int) {
	i, j, oa, ob := 0, 0, 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			i++
			j++
		case a[i] < b[j]:
			oa++
			i++
		default:
			ob++
			j++
		}
	}
	return oa + len(a) - i, ob + len(b) - j
}

func sortedHas(s []uint64, k uint64) bool { _, ok := slices.BinarySearch(s, k); return ok }

// path: the choices from the root to state id.
func (r *orderRun) path(id int) []uint16 {
	var p []uint16
	for ; id > 0; id = int(r.parent[id]) {
		p = append(p, r.choice[id])
	}
	slices.Reverse(p)
	return p
}

func (r *orderRun) state(k uint64) int { return slices.Index(r.keys, k) }

func orderReplay(md *model, root *world, p []uint16) *world {
	w := root
	for _, c := range p {
		w = md.successors(w, false)[c].w
		md.track(w)
	}
	return w
}

// orderDiagnose prints, for a few states of x whose dead key y lacks, the
// first step out of y's exact keys: where the two searches' worlds for its
// source state differ, and where the step's successors do.
func orderDiagnose(t *testing.T, md *model, root *world, x, y *orderRun) {
	done := map[int]bool{}
	for id := 1; id < len(x.keys) && len(done) < 3; id++ {
		if sortedHas(y.dead, x.deads[id]) {
			continue
		}
		c := id
		for !sortedHas(y.exact, x.keys[x.parent[c]]) {
			c = int(x.parent[c])
		}
		src := int(x.parent[c])
		if done[src] {
			continue
		}
		done[src] = true
		wx := orderReplay(md, root, x.path(src))
		wy := orderReplay(md, root, y.path(y.state(x.keys[src])))
		_, ox, _ := md.plainKey(wx)
		_, oy, my := md.plainKey(wy)
		swap := my != nil && !bytes.Equal(ox, oy) && bytes.Equal(ox, my)
		t.Logf("only %s: state %d; the step out of %s's keys is from state %d (T=%d; %s's has T=%d, mirror %v)",
			x.name, id, y.name, src, wx.T, y.name, wy.T, swap)
		for _, l := range worldDiff(wx, wy, swap) {
			t.Logf("  source: %s", l)
		}
		ss := md.successors(wx, false)
		cx := ss[x.choice[c]].w
		md.track(cx)
		// The other search's step: the successor of its world whose
		// encoding agrees with cx's longest.
		_, ocx, _ := md.plainKey(cx)
		var cy *world
		best := -1
		for _, s := range md.successors(wy, false) {
			md.track(s.w)
			_, o, m := md.plainKey(s.w)
			if swap {
				o = m
			}
			n := 0
			for n < min(len(o), len(ocx)) && o[n] == ocx[n] {
				n++
			}
			if n > best {
				cy, best = s.w, n
			}
		}
		if cy == nil {
			continue
		}
		t.Logf("  step %d of %d; encodings agree for %d of %d bytes", x.choice[c], len(ss), best, len(ocx))
		for _, l := range worldDiff(cx, cy, swap) {
			t.Logf("  successor: %s", l)
		}
	}
}

// worldDiff: the fields of the state where a and b differ (b mirrored: node
// i of a against node 1-i of b, names with a and b exchanged).
func worldDiff(a, b *world, swap bool) []string {
	d := &fieldDiff{swap: swap, seen: map[[2]uintptr]bool{}}
	va, vb := reflect.ValueOf(a).Elem(), reflect.ValueOf(b).Elem()
	for i := range va.NumField() {
		switch name := va.Type().Field(i).Name; {
		case name == "viol" || name == "tags" || name == "steps" || name == "prog":
		case name == "n":
			for j := range 2 {
				k := j
				if swap {
					k = 1 - j
				}
				d.walk(fmt.Sprintf("n[%d]", j), va.Field(i).Index(j), vb.Field(i).Index(k), 0)
			}
		case swap && (name == "lock" || name == "danger" || name == "fkn" || name == "strays"):
			// indexed by node: left out of a mirrored comparison
		default:
			d.walk(name, va.Field(i), vb.Field(i), 0)
		}
	}
	return d.out
}

type fieldDiff struct {
	out  []string
	swap bool
	seen map[[2]uintptr]bool
}

func (d *fieldDiff) add(path, f string, args ...any) {
	if len(d.out) < 40 {
		d.out = append(d.out, path+": "+fmt.Sprintf(f, args...))
	}
}

// readable lets an unexported addressable value be read as an interface.
func readable(v reflect.Value) reflect.Value {
	if v.CanAddr() && !v.CanInterface() {
		return reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem()
	}
	return v
}

func (d *fieldDiff) walk(path string, a, b reflect.Value, depth int) {
	if len(d.out) >= 40 || depth > 40 {
		return
	}
	if a.Type() != b.Type() {
		d.add(path, "type %s vs %s", a.Type(), b.Type())
		return
	}
	switch a.Type() {
	case timeType:
		if ra, rb := readable(a), readable(b); ra.CanInterface() && rb.CanInterface() {
			ta, tb := ra.Interface().(time.Time), rb.Interface().(time.Time)
			if !ta.Equal(tb) {
				d.add(path, "wall %s vs %s", wallAt(ta), wallAt(tb))
			}
			return
		}
	case durType:
		if a.Int() != b.Int() {
			d.add(path, "%v vs %v", time.Duration(a.Int()), time.Duration(b.Int()))
		}
		return
	}
	switch a.Kind() {
	case reflect.Interface, reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			if a.IsNil() != b.IsNil() {
				d.add(path, "nil %v vs %v", a.IsNil(), b.IsNil())
			}
			return
		}
		if a.Kind() == reflect.Pointer {
			k := [2]uintptr{a.Pointer(), b.Pointer()}
			if d.seen[k] {
				return
			}
			d.seen[k] = true
		}
		d.walk(path, a.Elem(), b.Elem(), depth+1)
	case reflect.Struct:
		for i := range a.NumField() {
			d.walk(path+"."+a.Type().Field(i).Name, a.Field(i), b.Field(i), depth+1)
		}
	case reflect.Slice, reflect.Array:
		if a.Len() != b.Len() {
			d.add(path, "len %d vs %d", a.Len(), b.Len())
			return
		}
		for i := range a.Len() {
			d.walk(fmt.Sprintf("%s[%d]", path, i), a.Index(i), b.Index(i), depth+1)
		}
	case reflect.Map:
		ra, rb := readable(a), readable(b)
		if a.Len() != b.Len() || !ra.CanInterface() {
			if a.Len() != b.Len() {
				d.add(path, "len %d vs %d", a.Len(), b.Len())
			}
			return
		}
		for _, k := range ra.MapKeys() {
			if vb := rb.MapIndex(k); vb.IsValid() {
				d.walk(fmt.Sprintf("%s[%v]", path, k), ra.MapIndex(k), vb, depth+1)
			} else {
				d.add(path, "key %v in one only", k)
			}
		}
	case reflect.Bool:
		if a.Bool() != b.Bool() {
			d.add(path, "%v vs %v", a.Bool(), b.Bool())
		}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if a.Int() != b.Int() {
			d.add(path, "%d vs %d", a.Int(), b.Int())
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		if a.Uint() != b.Uint() {
			d.add(path, "%d vs %d", a.Uint(), b.Uint())
		}
	case reflect.String:
		sa, sb := a.String(), b.String()
		if d.swap && sb != "" && (sb[0] == 'a' || sb[0] == 'b') {
			sb = string('a'+'b'-sb[0]) + sb[1:]
		}
		if sa != sb {
			d.add(path, "%q vs %q", a.String(), b.String())
		}
	}
}

func wallAt(t time.Time) string {
	if t.IsZero() {
		return "zero"
	}
	return fmt.Sprintf("base%+d", int(t.Sub(wallBase)/unit))
}
