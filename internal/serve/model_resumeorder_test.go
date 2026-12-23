package serve_test

import (
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

var (
	stateMineOff = fieldOff(reflect.TypeOf(serve.State{}), "mine")
	// No test reads stateReadAtOff; it stays so that the sweep's test binary keeps its init-time layout check
	// (fieldOff panics when a field is gone).
	stateReadAtOff = fieldOff(reflect.TypeOf(serve.State{}), "read") + fieldOff(reflect.TypeOf(serve.Read{}), "At") + //nolint:unused // see above
		fieldOff(reflect.TypeOf(serve.Clock{}), "Mono")
)

// ownResume: machine m's own record's reconfirm, confirmation (mono),
// resume and status; ok false when m is no plain machine or holds no own
// record.
func ownResume(m machine) (reconfirm bool, confirmed, resumedAt time.Duration, status int, ok bool) {
	p, isPlain := m.(plain)
	if !isPlain {
		return false, 0, 0, 0, false
	}
	mine := *(*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(&p.s), stateMineOff))
	if mine == nil {
		return false, 0, 0, 0, false
	}
	return *(*bool)(unsafe.Add(mine, ownReconfirmOff)), *(*time.Duration)(unsafe.Add(mine, ownConfirmedOff)),
		*(*time.Duration)(unsafe.Add(mine, ownResumedAtOff)), *(*int)(unsafe.Add(mine, ownStatusOff)), true
}

// resumeOld: node i's own record is active and resuming (reconfirm,
// confirmed < resumedAt), its confirmation and its resume both more than h
// old.
func resumeOld(w *world, i int, h time.Duration) bool {
	r, c, at, st, ok := ownResume(w.n[i].m)
	now := w.clock(i).Mono
	return ok && r && st == ownActive && c < at && now-c > h && now-at > h
}

// gated: node i's own record is where the encoding writes the order bit
// (active, reconfirm set, confirmation and resume both nonzero and past h,
// in either order).
func gated(w *world, i int, h time.Duration) bool {
	r, c, at, st, ok := ownResume(w.n[i].m)
	now := w.clock(i).Mono
	return ok && r && st == ownActive && c != 0 && at != 0 && now-c > h && now-at > h
}

// withOwn is w with node i's own record replaced by a copy that f changes
// (w is not changed).
func withOwn(w *world, i int, f func(mine unsafe.Pointer)) *world {
	c := w.clone()
	s := c.n[i].m.(plain).s
	mine := *(*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(&s), stateMineOff))
	cp := reflect.New(ownType)
	cp.Elem().Set(reflect.NewAt(ownType, mine).Elem())
	f(cp.UnsafePointer())
	*(*unsafe.Pointer)(unsafe.Add(unsafe.Pointer(&s), stateMineOff)) = cp.UnsafePointer()
	c.n[i].m = plain{s}
	return c
}

// resumed scripts a switchover that aborts and resumes (as
// TestModelScenarioResumeAfterARefusedRelease): a's record is active again
// and resuming, until a read begun at or after the resume shows it.
func resumed(t *testing.T) *script {
	t.Helper()
	s := newScript(t, scaled, aServing)
	s.do("a:giveup")
	s.until("a's Synapse stops and its release is sent", 3, func(w *world) bool {
		return w.n[0].write != nil && w.n[0].write.release && !w.n[0].write.evald
	})
	s.do("a:write-refused")
	s.do("a:deliver-w")
	s.do("a:resume")
	if s.got != "" {
		t.Fatalf("the script reached a violation: %s", s.got)
	}
	return s
}

// pastH: X and Y from the resumed world w. X is a's record as if no read
// had shown it for longer than H (the faults that do that, a read failing
// or slow, a freeze, are not needed for the encoding's sake): confirmation
// and resume H+3 and H+1 old, and the revision a knows one below the
// store's, so that its next read is at another revision. Y is X with the
// resume H+5 old, before the confirmation: not resuming.
func pastH(w *world) (X, Y *world) {
	now := w.clock(0).Mono
	h := time.Duration(scaled.H) * unit
	rev := w.st.rev
	age := func(conf, res time.Duration) *world {
		return withOwn(w, 0, func(m unsafe.Pointer) {
			*(*time.Duration)(unsafe.Add(m, ownConfirmedOff)) = now - h - conf
			*(*time.Duration)(unsafe.Add(m, ownResumedAtOff)) = now - h - res
			*(*int64)(unsafe.Add(m, ownRevOff)) = rev - 1
		})
	}
	return age(3*unit, unit), age(3*unit, 5*unit)
}

var ownRevOff = func() uintptr {
	f, _ := ownType.FieldByName("rev")
	if f.Type.Kind() != reflect.Int64 {
		panic("model: serve's own rev is not an int64")
	}
	return f.Offset
}()

// TestModelEncodingSeesResumeOrder: an active, resuming record whose
// confirmation and resume are both past H (X) and the same record with its
// resume before its confirmation (Y: not resuming) answer differently (a
// read at another revision gives X up and renews Y), so they must encode
// differently; without the order bit (config.noOrder) they encode the same.
// And the bit is written only where serve.go reads the order (an active
// record with reconfirm set, both times past H; Y gets its bit too): every
// world of the script (a's record active before the switchover, resuming
// within H, renewed, given up, released) encodes to the same bytes with and
// without it, and so does X given up on the read.
func TestModelEncodingSeesResumeOrder(t *testing.T) {
	s := resumed(t)
	if _, _, _, st, _ := ownResume(s.w.n[0].m); st != ownActive {
		t.Fatalf("a's resumed record has status %d, not ownActive (%d): serve's statuses changed", st, ownActive)
	}
	X, Y := pastH(s.w)
	h := time.Duration(s.md.b.H) * unit
	if !resumeOld(X, 0, h) || resumeOld(Y, 0, h) {
		t.Fatal("X is not resuming past H, or Y is")
	}
	for _, sym := range []bool{false, true} {
		c := *s.md.cfg
		c.noSymmetry = !sym
		md := &model{b: s.md.b, cfg: &c}
		c2 := c
		c2.noOrder = true
		old := &model{b: s.md.b, cfg: &c2}
		if old.key(X) != old.key(Y) {
			t.Errorf("symmetry %v: without the order bit X and Y encode differently (they should differ only in it)", sym)
		}
		if md.key(X) == md.key(Y) {
			t.Errorf("symmetry %v: X (resuming) and Y (not) encode the same", sym)
		}
		if k, _, _ := md.plainKey(X); k != md.key(X) {
			t.Errorf("symmetry %v: X's key and its plain key differ", sym)
		}
	}
	// They answer differently.
	now := X.clock(0)
	r := serve.Read{At: now, OK: true, Found: true, Valid: true, Rec: X.st.rec, Rev: X.st.rev, Lock: "a"}
	mx, _ := X.n[0].m.Step(now, r)
	my, _ := Y.n[0].m.Step(now, r)
	_, _, _, sx, _ := ownResume(mx)
	_, cy, _, sy, _ := ownResume(my)
	t.Logf("a read at another revision: X %q (status %d), Y %q (status %d)", mx.WhyNot(now), sx, my.WhyNot(now), sy)
	if sx == ownActive || sy != ownActive || cy != now.Mono {
		t.Errorf("a read at another revision: X should give up and Y renew")
	}
	// The order bit only where it is set.
	c := *s.md.cfg
	c.noOrder = true
	old := &model{b: s.md.b, cfg: &c}
	same := func(w *world) bool {
		_, o1, m1 := s.md.plainKey(w)
		_, o2, m2 := old.plainKey(w)
		return string(o1) == string(o2) && string(m1) == string(m2)
	}
	if same(X) || same(Y) {
		t.Errorf("at X or Y the order bit is not written")
	}
	xg := X.clone()
	xg.n[0].m = mx
	xs := map[string]*world{"X given up": xg}
	steps := 0
	s2 := newScript(t, scaled, aServing)
	check := func(what string, w *world) {
		t.Helper()
		steps++
		if !same(w) {
			t.Errorf("%s (T=%d): the encoding changed where no order bit belongs", what, w.T)
		}
	}
	check("the root", s2.w)
	s2.do("a:giveup")
	check("giveup", s2.w)
	s2.until("the release is sent", 3, func(w *world) bool {
		check("before the release", w)
		return w.n[0].write != nil && w.n[0].write.release && !w.n[0].write.evald
	})
	s2.do("a:write-refused")
	s2.do("a:deliver-w")
	s2.do("a:resume")
	check("resume", s2.w)
	s2.until("a serves again", 3, func(w *world) bool {
		check("resuming within H", w)
		return w.n[0].m.MayRun(w.clock(0))
	})
	s2.do("lock:")
	s2.until("a gives up and releases", 3*s2.md.b.H, func(w *world) bool {
		check("given up, released", w)
		_, _, _, st, ok := ownResume(w.n[0].m)
		return ok && st != ownActive && st != 2
	})
	for name, w := range xs {
		check(name, w)
	}
	t.Logf("%d worlds encode as before; X and Y differ only by the order bit", steps)
}

// TestModelFindsResumeOrder: a planted bug visible only through the order
// of an active record's confirmation and resume past H: the plant
// (config.plant) makes it a violation for a record resuming past H to give
// up on a read (at another revision: the same read renews a record that is
// not resuming). Searched from the roots Y then X (pastH), the encoding
// without the order bit merges X into Y and never finds the bug (a
// complete search with no violation); with it the search finds it; from X
// then Y both find it (the miss is the merge's). Every search is safe
// without the plant, and from Y alone the plant never fires. On every gated
// world these searches visit (gated), the key (its fast path: the machine
// cache, with and without symmetry) is the plain encoding's: the search's
// own key self-check sees only about 1 in 4096 worlds.
func TestModelFindsResumeOrder(t *testing.T) {
	if testing.Short() {
		t.Skip("model checker")
	}
	s := resumed(t)
	X, Y := pastH(s.w)
	h := time.Duration(scaled.H) * unit
	plant := func(from, to *world) {
		for i := range from.n {
			if !resumeOld(from, i, h) || to.viol != "" {
				continue
			}
			if _, _, _, st, ok := ownResume(to.n[i].m); ok && st != ownActive {
				to.viol = "PLANT: a record resuming past H gives up on a read at another revision"
			}
		}
	}
	var nGated, nBad atomic.Int64
	run := func(noOrder, planted bool, roots ...*world) (string, *report) {
		cfg := &config{name: "resume order", b: scaled, F: X.faults, K: X.moves, G: X.ops, mk: newPlain,
			first: true, tableBits: 20, workers: 1, timeout: time.Minute, masks: masks(), noOrder: noOrder}
		if planted {
			cfg.plant = plant
		}
		var mds []*model
		for _, sym := range []bool{false, true} {
			c := *cfg
			c.noSymmetry = !sym
			mds = append(mds, &model{b: c.b, cfg: &c})
		}
		cfg.onState = func(w *world) {
			if !gated(w, 0, h) && !gated(w, 1, h) {
				return
			}
			nGated.Add(1)
			for _, md := range mds {
				if k, _, _ := md.plainKey(w); k != md.key(w) {
					nBad.Add(1)
				}
			}
		}
		for _, r := range roots {
			c := r.clone()
			c.tags, c.viol, c.steps = nil, "", 0
			cfg.roots = append(cfg.roots, c)
		}
		rep := search(cfg)
		for _, v := range rep.viol {
			return v.msg, rep
		}
		return "", rep
	}
	for _, c := range []struct {
		name             string
		noOrder, planted bool
		roots            []*world
		want             string // "": complete with no violation
	}{
		{"unplanted, Y then X", false, false, []*world{Y, X}, ""},
		{"unplanted, old encoding, Y then X", true, false, []*world{Y, X}, ""},
		{"planted, old encoding, Y then X", true, true, []*world{Y, X}, ""},
		{"planted, Y then X", false, true, []*world{Y, X}, "PLANT"},
		{"planted, old encoding, X then Y", true, true, []*world{X, Y}, "PLANT"},
		{"planted, Y only", false, true, []*world{Y}, ""},
	} {
		nGated.Store(0)
		v, rep := run(c.noOrder, c.planted, c.roots...)
		t.Logf("%s: %d states, complete %v, violation %q; %d gated worlds visited", c.name, rep.states, rep.complete, v, nGated.Load())
		if c.want == "" && c.roots[0] == Y && len(c.roots) == 2 && nGated.Load() == 0 {
			t.Errorf("%s: no gated world visited", c.name)
		}
		switch {
		case c.want == "" && (v != "" || !rep.complete):
			t.Errorf("%s: want a complete search with no violation", c.name)
		case c.want != "" && !strings.HasPrefix(v, c.want):
			t.Errorf("%s: want %s, got %q", c.name, c.want, v)
		}
	}
	if nBad.Load() != 0 {
		t.Errorf("%d gated worlds whose key is not the plain encoding's", nBad.Load())
	}
}
