package serve_test

// The world of the model checker (model_check_test.go): two data nodes, each
// with an agent process that drives a serve machine the way a correct driver
// does, a container engine and a Patroni; one store (etcd) holding the leader
// record and Patroni's lock; real time in discrete units.
//
// The model is written from the invariant and from how the world behaves, not
// from the machine's code. Its expectations (the checks in
// model_check_test.go) look only at the world: which Synapse is up, what the
// store holds, when a claim committed. The machine is consulted only through
// its exported queries, as the driver does.

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"reflect"
	"slices"
	"strings"
	"time"
	"unsafe"

	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// unit is one model time unit as the machine sees it. Only ratios matter.
const unit = time.Second

var wallBase = time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

var names = [2]string{"a", "b"}

// bounds are the world's durations, in units.
type bounds struct {
	// The machine's parameters: lease, slack, stop budget, start margin,
	// freshness, doubt window, persist interval.
	L, S, SB, M, Fresh, D, Pe int
	// St: a stop completes within St units of being issued. Ds: an engine
	// start completes within Ds units of being issued (normal). Dr: a read is
	// linearized and answered within Dr units of being sent. Dw: a write is
	// evaluated and answered within Dw units of being sent, unless its answer
	// is lost. Dc: a write whose answer was lost may still commit up to Dc
	// units after it was sent.
	St, Ds, Dr, Dw, Dc int
	// Hold is GiveUp's hold; Rmax the longest an agent stays dead.
	Hold, Rmax int
	// Fault sizes: freeze and suspend durations, wall clock steps.
	Freeze, Suspend, WallStep []int
	// H: relative times older than H units are encoded as "old".
	H int
}

func (b bounds) W() int { return b.L + b.S }

func (b bounds) params(node string) serve.Params {
	return serve.Params{Node: node, Lease: time.Duration(b.L) * unit, Slack: time.Duration(b.S) * unit,
		StopBudget: time.Duration(b.SB) * unit, StartMargin: time.Duration(b.M) * unit,
		Fresh: time.Duration(b.Fresh) * unit, DoubtWindow: time.Duration(b.D) * unit,
		PersistEvery: time.Duration(b.Pe) * unit}
}

// scaled are the bounds of the exhaustive search: one unit is about 2.5 s of
// the real defaults (L 20 s, slack 2 s, stop timeout 5 s and stop budget 7 s,
// doubt window 10 s, persist every 5 s, Patroni's yes fresh for 3 s, etcd
// timeouts 2 s, one poll a second). Every ordering the safety argument and
// the machine's thresholds depend on is kept: St < SB; D > SB + S (10 > 9:
// a start cancelled at the lease's stop and carried out late ends after the
// other node's wait); D < L - SB (10 < 13); Pe < L - SB - M; Fresh >= one
// poll; Dr = Dw = S.
var scaled = bounds{L: 7, S: 1, SB: 2, M: 1, Fresh: 1, D: 4, Pe: 2,
	St: 1, Ds: 1, Dr: 1, Dw: 1, Dc: 3, Hold: 3, Rmax: 10,
	Freeze: []int{2, 9}, Suspend: []int{2, 9}, WallStep: []int{-7, 7}, H: 20}

// real are the real defaults at one unit per second, for directed scenarios.
var realBounds = bounds{L: 20, S: 2, SB: 7, M: 2, Fresh: 3, D: 10, Pe: 5,
	St: 5, Ds: 2, Dr: 2, Dw: 2, Dc: 6, Hold: 5, Rmax: 24,
	Freeze: []int{3, 23}, Suspend: []int{3, 23}, WallStep: []int{-20, 20}, H: 50}

// --- faults --------------------------------------------------------------------

type fault uint8

const (
	fReadFail     fault = iota // a read fails (no answer)
	fWriteLost                 // a write's answer is lost after it was evaluated
	fWriteStray                // a write's answer is lost before it was evaluated: it may commit later, or never
	fWriteRejOK                // a committed write is answered "rejected" (a retry; etcdgw does not retry writes)
	fPatUnknown                // Patroni does not answer
	fPatNo                     // Patroni answers no while it leads (a Postgres restart, a misread state)
	fPatHung                   // Patroni keeps answering yes after the lock moved
	fCrash                     // the agent process dies
	fReboot                    // the node reboots: agent and Synapse die, new boot ID
	fFreeze                    // the agent process is frozen (Synapse keeps running)
	fPersistFail               // a state-file write fails
	fWallStep                  // the wall clock steps
	fSuspend                   // the whole node is suspended (monotonic clock stands still)
	fStartFail                 // an engine start fails
	fStartSlow                 // an engine start whose client got an error is carried out late (within D)
	fStopFail                  // an engine stop fails
	fOpStart                   // an operator starts Synapse behind the agent's back
	fRestore                   // the store is restored to its previous record (a backup)
	nFaults
)

var faultNames = [nFaults]string{"read-fail", "write-lost", "write-stray", "write-rejected-committed",
	"patroni-unknown", "patroni-no", "patroni-hung", "crash", "reboot", "freeze", "persist-fail",
	"wall-step", "suspend", "start-fail", "start-slow", "stop-fail", "operator-start", "store-restore"}

func menu(fs ...fault) uint32 {
	var m uint32
	for _, f := range fs {
		m |= 1 << f
	}
	return m
}

func allFaults() uint32 { return 1<<nFaults - 1 }

// --- the machine as the driver sees it -------------------------------------------

// machine is serve's machine behind an interface, so that a mutation can wrap
// it (model_check_test.go). Values: Step never changes its receiver.
type machine interface {
	Step(now serve.Clock, e serve.Event) (machine, []serve.Action)
	MayRun(now serve.Clock) bool
	MayStart(now serve.Clock) bool
	NeedStop(now serve.Clock) bool
	StartSeq() uint64
	Disk() serve.Persisted
	WhyNot(now serve.Clock) string
	encode(e *enc)
}

type plain struct{ s serve.State }

func newPlain(p serve.Params) machine { return plain{serve.New(p)} }

func (m plain) Step(now serve.Clock, e serve.Event) (machine, []serve.Action) {
	s, a := serve.Step(m.s, now, e)
	return plain{s}, a
}
func (m plain) MayRun(now serve.Clock) bool    { return m.s.MayRun(now) }
func (m plain) MayStart(now serve.Clock) bool  { return m.s.MayStart(now) }
func (m plain) NeedStop(now serve.Clock) bool  { return m.s.NeedStop(now) }
func (m plain) StartSeq() uint64               { return m.s.StartSeq() }
func (m plain) Disk() serve.Persisted          { return m.s.Disk() }
func (m plain) WhyNot(now serve.Clock) string  { return m.s.WhyNot(now) }
func (m plain) encode(e *enc)                  { s := m.s; e.val(reflect.ValueOf(&s).Elem()) }

// --- the world -------------------------------------------------------------------

type item struct {
	evs  []serve.Event
	due  int
	kind byte // p: Patroni and Postgres, o: observation, r: read, w: write, s: start result, x: stopped
}

type rreq struct {
	at   serve.Clock
	sent int
	fail bool
	done bool // linearized (or failed); the reply is in the inbox
}

type wreq struct {
	op      uint64
	release bool
	rec     serve.Record
	rev     int64
	sent    int
	evald   bool
}

type stray struct {
	node    int
	release bool
	rec     serve.Record
	rev     int64
	sent    int
}

// estart is a start the driver is waiting for; the engine carries it out
// within Ds units of issued.
type estart struct {
	op     uint64
	issued int
	until  time.Duration // mono: the driver cancels it then
}

// elate is a start whose client is gone (cancelled, failed, its process
// died) and that the engine may still carry out, until deadline.
type elate struct {
	deadline, errT int
	slow           bool
}

type estop struct {
	seq    uint64
	issued int
	proc   int // the process waiting for it, -1 none
}

type wnode struct {
	alive               bool
	frozenTo, suspTo    int // agent frozen while T < frozenTo; node suspended while T < suspTo
	deadSince           int
	liveSince           int // the last revival (restart, thaw)
	m                   machine
	proc                int
	monoOff, wallOff    int
	boot, bootOff       int
	disk                serve.Persisted
	polled              bool
	pleader             bool // n's Patroni takes itself for the leader and primary
	inbox               []item
	read                *rreq
	readWanted          bool
	write               *wreq
	sawUp               bool // the driver's view: Synapse runs
	up                  bool
	upBy                byte // g: a granted start, o: an operator
	start               *estart
	late                []elate
	stop                *estop
	opStartT            int
	gaveUp              bool
}

type wstore struct {
	found      bool
	rec        serve.Record
	rev, next  int64
	maxEpoch   uint64
	hasPrev    bool
	prevFound  bool
	prevRec    serve.Record
	prevRev    int64
	lostHolder int // the node whose unreleased record a restore lost, -1 none
	restored   bool
}

type world struct {
	T      int
	st     wstore
	lock   int // Patroni's lock holder, -1 none
	n      [2]wnode
	strays []stray
	// budgets used
	faults, moves, ops int
	// danger[i]: node i's Synapse may still run under a record that a claim
	// replaced while it was not released, until this time (D20).
	danger [2]int
	// progress through a scenario's milestones
	prog int
	// set by the last transition, not part of the state
	viol string
	tags []string
}

func (w *world) clone() *world {
	c := *w
	c.strays = slices.Clone(w.strays)
	c.tags = nil
	c.viol = ""
	for i := range c.n {
		n := &c.n[i]
		n.inbox = slices.Clone(n.inbox)
		n.late = slices.Clone(n.late)
		if n.read != nil {
			r := *n.read
			n.read = &r
		}
		if n.write != nil {
			x := *n.write
			n.write = &x
		}
		if n.start != nil {
			x := *n.start
			n.start = &x
		}
		if n.stop != nil {
			x := *n.stop
			n.stop = &x
		}
	}
	return &c
}

func bootID(i, b int) string { return fmt.Sprintf("%s-boot%d", names[i], b) }

func (w *world) clock(i int) serve.Clock {
	n := &w.n[i]
	return serve.Clock{Mono: time.Duration(w.T+n.monoOff) * unit,
		Wall: wallBase.Add(time.Duration(w.T+n.wallOff) * unit),
		Boot: serve.Boot{ID: bootID(i, n.boot), Up: time.Duration(w.T+n.bootOff) * unit}}
}

func (w *world) suspended(i int) bool { return w.T < w.n[i].suspTo }
func (w *world) live(i int) bool {
	n := &w.n[i]
	return n.alive && w.T >= n.frozenTo && w.T >= n.suspTo
}

// running: Synapse serves on node i now (a suspended node's is frozen).
func (w *world) running(i int) bool { return w.n[i].up && !w.suspended(i) }

func lockName(l int) string {
	if l < 0 {
		return ""
	}
	return names[l]
}

func nodeIndex(name string) int {
	for i, n := range names {
		if n == name {
			return i
		}
	}
	return -1
}

// --- canonical encoding ----------------------------------------------------------

// enc writes a canonical encoding of a world. Times are written relative to
// the clock they are read on (the node's monotonic, wall and boot clock, or
// real time), so that states that differ only by a shift in time are one
// state; times more than H units in the past are "old".
type enc struct {
	b    []byte
	h    time.Duration
	mono time.Duration
	wall time.Time
	boot serve.Boot
	T    int
}

func (e *enc) u(x uint64) { e.b = binary.AppendUvarint(e.b, x) }
func (e *enc) i(x int64)  { e.b = binary.AppendVarint(e.b, x) }
func (e *enc) bit(b bool) {
	if b {
		e.b = append(e.b, 1)
	} else {
		e.b = append(e.b, 0)
	}
}
func (e *enc) s(x string) { e.u(uint64(len(x))); e.b = append(e.b, x...) }

func (e *enc) relD(d time.Duration) {
	switch {
	case d > e.h:
		e.b = append(e.b, 1)
	case d < -e.h:
		e.b = append(e.b, 2)
	default:
		e.b = append(e.b, 3)
		e.i(int64(d))
	}
}

// monoT: a time on the node's monotonic clock; 0 is the machine's "none".
func (e *enc) monoT(t time.Duration) {
	if t == 0 {
		e.b = append(e.b, 0)
		return
	}
	e.relD(e.mono - t)
}

func (e *enc) wallT(t time.Time) {
	if t.IsZero() {
		e.b = append(e.b, 0)
		return
	}
	e.relD(e.wall.Sub(t))
}

func (e *enc) bootT(id string, up time.Duration) {
	switch {
	case id == "" && up == 0:
		e.b = append(e.b, 0)
	case id != e.boot.ID:
		e.b = append(e.b, 4)
		e.s(id)
		e.i(int64(up))
	default:
		e.relD(e.boot.Up - up)
	}
}

// realT: a time in units of real time; at or below "none" counts as none.
func (e *enc) realT(t, none int) {
	if t <= none {
		e.b = append(e.b, 0)
		return
	}
	e.relD(time.Duration(e.T-t) * unit)
}

var (
	durType    = reflect.TypeOf(time.Duration(0))
	timeType   = reflect.TypeOf(time.Time{})
	bootType   = reflect.TypeOf(serve.Boot{})
	paramsType = reflect.TypeOf(serve.Params{})
)

// val encodes an addressable value of the machine's state, which the test
// cannot see into otherwise. Every time.Duration outside Params is a time on
// the monotonic clock (the package's doc comments), every time.Time a wall
// time, every Boot a boot-clock time.
func (e *enc) val(v reflect.Value) {
	t := v.Type()
	switch t {
	case paramsType:
		return
	case durType:
		e.monoT(time.Duration(v.Int()))
		return
	case timeType:
		e.wallT(*(*time.Time)(unsafe.Pointer(v.UnsafeAddr())))
		return
	case bootType:
		e.bootT(v.Field(0).String(), time.Duration(v.Field(1).Int()))
		return
	}
	switch v.Kind() {
	case reflect.Bool:
		e.bit(v.Bool())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		e.i(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		e.u(v.Uint())
	case reflect.String:
		e.s(v.String())
	case reflect.Pointer:
		if v.IsNil() {
			e.b = append(e.b, 0)
			return
		}
		e.b = append(e.b, 1)
		e.val(v.Elem())
	case reflect.Slice:
		e.u(uint64(v.Len()))
		for j := 0; j < v.Len(); j++ {
			e.val(v.Index(j))
		}
	case reflect.Struct:
		for j := 0; j < v.NumField(); j++ {
			e.val(v.Field(j))
		}
	default:
		panic(fmt.Sprintf("model: cannot encode %s (%s) in the machine's state", t, v.Kind()))
	}
}

func (e *enc) clock(c serve.Clock) {
	e.monoT(c.Mono)
	e.wallT(c.Wall)
	e.bootT(c.Boot.ID, c.Boot.Up)
}

func (e *enc) rec(r serve.Record) {
	e.s(r.Node)
	e.u(r.Epoch)
	e.bit(r.Released)
	e.s(r.Nonce)
}

func (e *enc) event(ev serve.Event) {
	switch v := ev.(type) {
	case serve.Patroni:
		e.b = append(e.b, 'P', byte(v.Answer))
		e.clock(v.At)
	case serve.Postgres:
		e.b = append(e.b, 'G', byte(v.Answer))
		e.clock(v.At)
	case serve.Synapse:
		e.b = append(e.b, 'O')
		e.bit(v.Running)
		e.u(v.Seq)
	case serve.Read:
		e.b = append(e.b, 'R')
		e.clock(v.At)
		e.bit(v.OK)
		e.bit(v.Found)
		e.bit(v.Valid)
		e.rec(v.Rec)
		e.i(v.Rev)
		e.s(v.Lock)
	case serve.Wrote:
		e.b = append(e.b, 'W', byte(v.Result))
		e.u(v.Op)
		e.i(v.Rev)
	case serve.StartResult:
		e.b = append(e.b, 'S')
		e.u(v.Op)
		e.bit(v.Started)
		e.bit(v.NotSent)
	case serve.Stopped:
		e.b = append(e.b, 'X')
		e.u(v.Seq)
	default:
		panic(fmt.Sprintf("model: event %T in an inbox", ev))
	}
}

func (md *model) key(w *world) uint64 {
	e := enc{b: make([]byte, 0, 1024), h: time.Duration(md.b.H) * unit, T: w.T}
	st := &w.st
	e.bit(st.found)
	e.rec(st.rec)
	e.i(st.rev)
	e.i(st.next)
	e.u(st.maxEpoch)
	e.bit(st.hasPrev)
	if st.hasPrev {
		e.bit(st.prevFound)
		e.rec(st.prevRec)
		e.i(st.prevRev)
	}
	e.i(int64(st.lostHolder))
	e.bit(st.restored)
	e.i(int64(w.lock))
	e.i(int64(w.faults))
	e.i(int64(w.moves))
	e.i(int64(w.ops))
	e.i(int64(w.prog))
	for i := range w.danger {
		e.realT(w.danger[i], w.T)
	}
	e.u(uint64(len(w.strays)))
	for _, s := range w.strays {
		e.i(int64(s.node))
		e.bit(s.release)
		e.rec(s.rec)
		e.i(s.rev)
		e.realT(s.sent, -1<<30)
	}
	for i := range w.n {
		n := &w.n[i]
		e.T = w.T
		c := w.clock(i)
		e.mono, e.wall, e.boot = c.Mono, c.Wall, c.Boot
		e.bit(n.alive)
		e.i(int64(max(n.frozenTo-w.T, 0)))
		e.i(int64(max(n.suspTo-w.T, 0)))
		if !n.alive {
			e.i(int64(min(w.T-n.deadSince, md.b.Rmax+1)))
		}
		e.i(int64(min(w.T-n.liveSince, md.b.St+3)))
		e.i(int64(n.proc))
		e.i(int64(n.boot))
		e.bit(n.polled)
		e.bit(n.pleader)
		e.u(uint64(len(n.inbox)))
		for _, it := range n.inbox {
			e.b = append(e.b, it.kind)
			e.i(int64(it.due - w.T))
			for _, ev := range it.evs {
				e.event(ev)
			}
		}
		if r := n.read; r != nil {
			e.b = append(e.b, 1)
			e.clock(r.at)
			e.i(int64(w.T - r.sent))
			e.bit(r.fail)
			e.bit(r.done)
		} else {
			e.b = append(e.b, 0)
		}
		e.bit(n.readWanted)
		if x := n.write; x != nil {
			e.b = append(e.b, 1)
			e.u(x.op)
			e.bit(x.release)
			e.rec(x.rec)
			e.i(x.rev)
			e.i(int64(w.T - x.sent))
			e.bit(x.evald)
		} else {
			e.b = append(e.b, 0)
		}
		e.bit(n.sawUp)
		e.bit(n.up)
		e.b = append(e.b, n.upBy)
		if x := n.start; x != nil {
			e.b = append(e.b, 1)
			e.u(x.op)
			e.i(int64(w.T - x.issued))
			e.monoT(x.until)
		} else {
			e.b = append(e.b, 0)
		}
		e.u(uint64(len(n.late)))
		for _, l := range n.late {
			e.i(int64(l.deadline - w.T))
			e.i(int64(l.errT - w.T))
			e.bit(l.slow)
		}
		if x := n.stop; x != nil {
			e.b = append(e.b, 1)
			e.u(x.seq)
			e.i(int64(w.T - x.issued))
			e.bit(x.proc == n.proc)
		} else {
			e.b = append(e.b, 0)
		}
		e.i(int64(min(w.T-n.opStartT, md.b.St+3)))
		e.bit(n.gaveUp)
		d := n.disk
		e.val(reflect.ValueOf(&d).Elem())
		if n.alive {
			n.m.encode(&e)
		}
	}
	h := fnv.New64a()
	_, _ = h.Write(e.b)
	return h.Sum64()
}

// --- describing things, for traces -------------------------------------------------

func recStr(r serve.Record) string {
	s := fmt.Sprintf("%s@%d", r.Node, r.Epoch)
	if r.Released {
		s += "(released)"
	}
	if r.Nonce != "" {
		s += "[" + r.Nonce + "]"
	}
	return s
}

func ans(a serve.Answer) string { return [...]string{"unknown", "yes", "no"}[a] }

func monoRel(t time.Duration, now serve.Clock) string {
	if t == 0 {
		return "none"
	}
	return fmt.Sprintf("%+d", int((t-now.Mono)/unit))
}

func evStr(ev serve.Event, now serve.Clock) string {
	switch v := ev.(type) {
	case serve.Start:
		return fmt.Sprintf("Start(token %s, running %v, disk %s)", v.Token, v.SynapseRunning, diskStr(v.Disk, now))
	case serve.Patroni:
		return fmt.Sprintf("Patroni(%s, asked %s)", ans(v.Answer), monoRel(v.At.Mono, now))
	case serve.Postgres:
		return fmt.Sprintf("Postgres(%s)", ans(v.Answer))
	case serve.Synapse:
		return fmt.Sprintf("Synapse(running %v, seq %d)", v.Running, v.Seq)
	case serve.Read:
		if !v.OK {
			return fmt.Sprintf("Read(failed, sent %s)", monoRel(v.At.Mono, now))
		}
		r := "none"
		if v.Found {
			r = recStr(v.Rec)
		}
		return fmt.Sprintf("Read(%s rev %d lock %q, sent %s)", r, v.Rev, v.Lock, monoRel(v.At.Mono, now))
	case serve.Wrote:
		return fmt.Sprintf("Wrote(op %d %s rev %d)", v.Op, [...]string{"?", "Acked", "Rejected", "InDoubt", "NotSent"}[v.Result], v.Rev)
	case serve.StartResult:
		return fmt.Sprintf("StartResult(op %d started %v notsent %v)", v.Op, v.Started, v.NotSent)
	case serve.Stopped:
		return fmt.Sprintf("Stopped(seq %d)", v.Seq)
	case serve.GiveUp:
		return fmt.Sprintf("GiveUp(%s, hold %s)", v.Why, monoRel(v.HoldUntil, now))
	case serve.StoreLost:
		return "StoreLost(" + v.Why + ")"
	}
	return fmt.Sprintf("%T", ev)
}

func diskStr(d serve.Persisted, now serve.Clock) string {
	var b strings.Builder
	if d.Epoch != 0 {
		fmt.Fprintf(&b, "e%d rev %d nonce %s", d.Epoch, d.Rev, d.Nonce)
		if !d.Confirmed.Wall.IsZero() {
			fmt.Fprintf(&b, " confirmed %+d", int(d.Confirmed.Wall.Sub(now.Wall)/unit))
		}
		if !d.WaitUntil.Wall.IsZero() {
			fmt.Fprintf(&b, " wait-until %+d", int(d.WaitUntil.Wall.Sub(now.Wall)/unit))
		}
	} else {
		b.WriteString("no record")
	}
	fmt.Fprintf(&b, " highest %d known %v", d.Highest, d.Known)
	if d.StartInDoubt {
		b.WriteString(" start-in-doubt")
	}
	if d.Lost != "" {
		b.WriteString(" LOST")
	}
	return b.String()
}

func actStr(a serve.Action, now serve.Clock) string {
	switch v := a.(type) {
	case serve.Persist:
		return "Persist(" + diskStr(v.Disk, now) + ")"
	case serve.Claim:
		return fmt.Sprintf("Claim(op %d %s on rev %d)", v.Op, recStr(v.Record), v.Rev)
	case serve.Release:
		return fmt.Sprintf("Release(op %d %s on rev %d)", v.Op, recStr(v.Record), v.Rev)
	case serve.ReadStore:
		return "ReadStore"
	case serve.StopSynapse:
		return "StopSynapse(" + v.Why + ")"
	case serve.AllowStart:
		return fmt.Sprintf("AllowStart(op %d until %s)", v.Op, monoRel(v.Until, now))
	case serve.RefuseStart:
		return "RefuseStart(" + v.Why + ")"
	case serve.CancelStart:
		return "CancelStart"
	}
	return fmt.Sprintf("%T", a)
}

// summary is one line per node and the store, for traces.
func (md *model) summary(w *world) string {
	var b strings.Builder
	if w.st.found {
		fmt.Fprintf(&b, "store %s rev %d", recStr(w.st.rec), w.st.rev)
	} else {
		b.WriteString("store: no record")
	}
	fmt.Fprintf(&b, ", lock %q", lockName(w.lock))
	if len(w.strays) > 0 {
		b.WriteString(", writes that may still commit:")
		for _, s := range w.strays {
			fmt.Fprintf(&b, " %s:%s-on-rev%d(sent %d)", names[s.node], recStr(s.rec), s.rev, s.sent)
		}
	}
	for i := range w.danger {
		if w.danger[i] > w.T {
			fmt.Fprintf(&b, ", %s may still serve until T=%d", names[i], w.danger[i])
		}
	}
	for i := range w.n {
		n := &w.n[i]
		fmt.Fprintf(&b, "\n      %s: synapse ", names[i])
		switch {
		case n.up && n.upBy == 'o':
			b.WriteString("UP(operator)")
		case n.up:
			b.WriteString("UP")
		default:
			b.WriteString("down")
		}
		if n.start != nil {
			fmt.Fprintf(&b, " starting(op %d)", n.start.op)
		}
		if len(n.late) > 0 {
			fmt.Fprintf(&b, " late-start-until-T=%d", n.late[0].deadline)
		}
		if n.stop != nil {
			b.WriteString(" stopping")
		}
		fmt.Fprintf(&b, "; patroni-leader %v", n.pleader)
		switch {
		case !n.alive:
			fmt.Fprintf(&b, "; agent DEAD since T=%d", n.deadSince)
		case w.suspended(i):
			fmt.Fprintf(&b, "; node SUSPENDED until T=%d", n.suspTo)
		case w.T < n.frozenTo:
			fmt.Fprintf(&b, "; agent FROZEN until T=%d", n.frozenTo)
		default:
			now := w.clock(i)
			why := n.m.WhyNot(now)
			if why == "" {
				why = "may run"
			}
			fmt.Fprintf(&b, "; agent %s%d: %s", names[i], n.proc, why)
		}
		now := w.clock(i)
		fmt.Fprintf(&b, "; disk: %s", diskStr(n.disk, now))
	}
	return b.String()
}

// --- the model's transitions --------------------------------------------------------

type model struct {
	b   bounds
	cfg *config
}

func (md *model) W() int { return md.b.W() }

func (md *model) can(w *world, f fault) bool {
	return md.cfg.faults&(1<<f) != 0 && w.faults < md.cfg.F
}

// x is one transition in progress: the world it changes and, for traces,
// what happened.
type x struct {
	md   *model
	w    *world
	lab  bool
	log  []string
	node int
	// crash before the action numbered crashAt; fail the Persist numbered
	// failAt (-1: none).
	crashAt, failAt int
	nacts, npers    int
	dead            bool
}

func (t *x) logf(format string, args ...any) {
	if t.lab {
		t.log = append(t.log, fmt.Sprintf(format, args...))
	}
}

func (t *x) tag(s string) { t.w.tags = append(t.w.tags, names[t.node]+":"+s) }

func (t *x) label() string { return strings.Join(t.log, "; ") }

// step steps node's machine with e and carries out the actions.
func (t *x) step(e serve.Event) {
	if t.dead {
		return
	}
	n := &t.w.n[t.node]
	now := t.w.clock(t.node)
	m, acts := n.m.Step(now, e)
	n.m = m
	if t.lab {
		as := make([]string, len(acts))
		for j, a := range acts {
			as[j] = actStr(a, now)
		}
		t.logf("%s -> [%s]", evStr(e, now), strings.Join(as, ", "))
	}
	t.run(acts)
}

func (t *x) run(acts []serve.Action) {
	w, i := t.w, t.node
	n := &w.n[i]
	failed := false
	for _, a := range acts {
		if t.dead {
			return
		}
		if t.nacts == t.crashAt {
			t.logf("CRASH before %s", actStr(a, w.clock(i)))
			t.md.crash(w, i)
			t.dead = true
			return
		}
		t.nacts++
		switch a := a.(type) {
		case serve.Persist:
			if t.npers == t.failAt {
				failed = true
				t.logf("the Persist FAILS")
			} else {
				n.disk = a.Disk
			}
			t.npers++
		case serve.Claim:
			n.write = &wreq{op: a.Op, rec: a.Record, rev: a.Rev, sent: w.T}
			t.tag("claim-sent")
		case serve.Release:
			if failed {
				t.step(serve.Wrote{Op: a.Op, Result: serve.NotSent})
				continue
			}
			n.write = &wreq{op: a.Op, release: true, rec: a.Record, rev: a.Rev, sent: w.T}
			t.tag("release-sent")
		case serve.ReadStore:
			if n.read == nil {
				n.read = &rreq{at: w.clock(i), sent: w.T}
			} else {
				n.readWanted = true
			}
		case serve.StopSynapse:
			t.md.issueStop(w, i)
		case serve.AllowStart:
			if failed {
				t.step(serve.StartResult{Op: a.Op, NotSent: true})
				continue
			}
			n.start = &estart{op: a.Op, issued: w.T, until: a.Until}
			t.tag("start-granted")
		case serve.CancelStart:
			if s := n.start; s != nil {
				n.inbox = append(n.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op}}, due: w.T, kind: 's'})
				n.late = append(n.late, elate{deadline: s.issued + t.md.b.Ds, errT: w.T})
				n.start = nil
			}
		case serve.RefuseStart:
		}
	}
}

func (md *model) issueStop(w *world, i int) {
	n := &w.n[i]
	if n.stop == nil || n.stop.proc != n.proc {
		n.stop = &estop{seq: n.m.StartSeq(), issued: w.T, proc: n.proc}
	}
}

// crash kills node i's agent process: what it waited for is lost, what it
// sent may still happen.
func (md *model) crash(w *world, i int) {
	n := &w.n[i]
	n.alive, n.deadSince, n.m = false, w.T, nil
	n.inbox, n.read, n.readWanted = nil, nil, false
	if x := n.write; x != nil && !x.evald {
		w.strays = append(w.strays, stray{node: i, release: x.release, rec: x.rec, rev: x.rev, sent: x.sent})
	}
	n.write = nil
	if s := n.start; s != nil {
		n.late = append(n.late, elate{deadline: s.issued + md.b.Ds, errT: w.T})
		n.start = nil
	}
	if n.stop != nil {
		n.stop.proc = -1
	}
	n.sawUp, n.gaveUp, n.frozenTo = false, false, 0
	n.polled = true
}

// restart starts a new agent process on node i.
func (md *model) restart(t *x) {
	w, i := t.w, t.node
	n := &w.n[i]
	n.alive, n.proc, n.monoOff, n.liveSince, n.polled = true, n.proc+1, 1000-w.T, w.T, false
	n.m = md.cfg.mk(md.b.params(names[i]))
	n.sawUp = w.running(i)
	t.step(serve.Start{Disk: n.disk, Token: fmt.Sprintf("%s%d", names[i], n.proc), SynapseRunning: w.running(i)})
}

// commit applies a compare-and-swap in the store, and checks what the world
// says about it: epochs (S4), the danger a claim over an unreleased record
// leaves (D20), a release before the wait it owed ended (S3b).
func (md *model) commit(w *world, node int, release bool, rec serve.Record, rev int64) bool {
	st := &w.st
	if release {
		if !st.found || st.rev != rev {
			return false
		}
	} else {
		if rev == 0 && st.found || rev != 0 && (!st.found || st.rev != rev) || w.lock != node {
			return false
		}
	}
	if release {
		if w.T < w.danger[1-node] && w.viol == "" {
			w.viol = fmt.Sprintf("S3b: %s released its record at T=%d, before the wait it owed for %s's lease ended (T=%d)",
				names[node], w.T, names[1-node], w.danger[1-node])
		}
	} else {
		if rec.Epoch <= st.maxEpoch && w.viol == "" {
			if st.restored {
				w.tags = append(w.tags, "S4-after-restore")
			} else {
				w.viol = fmt.Sprintf("S4: claim %s committed at epoch %d, not above %d", recStr(rec), rec.Epoch, st.maxEpoch)
			}
		}
		st.maxEpoch = max(st.maxEpoch, rec.Epoch)
		if st.found && st.rec.Node != names[node] && !st.rec.Released {
			o := nodeIndex(st.rec.Node)
			w.danger[o] = max(w.danger[o], w.T+md.W())
		}
		if st.lostHolder >= 0 && st.lostHolder != node {
			// A restore lost a record that was not released: its holder may
			// still serve, whatever the restored record says.
			w.danger[st.lostHolder] = max(w.danger[st.lostHolder], w.T+md.W())
		}
		st.lostHolder = -1
	}
	st.hasPrev, st.prevFound, st.prevRec, st.prevRev = true, st.found, st.rec, st.rev
	st.found, st.rec, st.rev = true, rec, st.next
	st.next++
	w.tags = append(w.tags, names[node]+":commit")
	return true
}

// --- obligations: what must happen before time advances ---------------------------

func (md *model) guardNeeded(w *world, i int, now serve.Clock) bool {
	n := &w.n[i]
	return n.m.NeedStop(now) && (n.stop == nil || n.stop.proc != n.proc)
}

func (md *model) startNeeded(w *world, i int, now serve.Clock) bool {
	n := &w.n[i]
	return n.start == nil && !n.sawUp && n.m.MayStart(now)
}

func (md *model) cancelNeeded(w *world, i int, now serve.Clock) bool {
	n := &w.n[i]
	return n.start != nil && now.Mono >= n.start.until
}

func (md *model) localDue(w *world, i int) bool {
	if !w.live(i) {
		return false
	}
	n := &w.n[i]
	for _, it := range n.inbox {
		if it.due <= w.T {
			return true
		}
	}
	now := w.clock(i)
	return md.guardNeeded(w, i, now) || md.startNeeded(w, i, now) || md.cancelNeeded(w, i, now)
}

// ownGlobal: a transition that is not node i's agent's own is enabled and
// touches what i's agent touches.
func (md *model) ownGlobal(w *world, i int) bool {
	n := &w.n[i]
	if !n.alive || w.live(i) && !n.polled || n.read != nil && !n.read.done || n.write != nil && !n.write.evald {
		return true
	}
	if !w.suspended(i) && (n.start != nil || len(n.late) > 0 || n.stop != nil) {
		return true
	}
	for _, s := range w.strays {
		if s.node == i {
			return true
		}
	}
	return false
}

func (md *model) advanceOK(w *world) bool {
	for i := range w.n {
		n := &w.n[i]
		if md.localDue(w, i) || w.live(i) && !n.polled {
			return false
		}
		if !n.alive && w.T >= n.deadSince+md.b.Rmax {
			return false
		}
		if r := n.read; r != nil && !r.done && w.T >= r.sent+md.b.Dr {
			return false
		}
		if x := n.write; x != nil && !x.evald && w.T >= x.sent+md.b.Dw {
			return false
		}
		if w.suspended(i) {
			continue
		}
		if s := n.start; s != nil && w.T >= s.issued+md.b.Ds {
			return false
		}
		if s := n.stop; s != nil && w.T >= s.issued+md.b.St {
			return false
		}
	}
	return true
}

// advance moves real time on by one unit.
func (md *model) advance(w *world) {
	for i := range w.n {
		n := &w.n[i]
		if w.suspended(i) {
			// The monotonic clock stands still and nothing on the node moves.
			n.monoOff--
			if n.start != nil {
				n.start.issued++
			}
			for j := range n.late {
				n.late[j].deadline++
				n.late[j].errT++
			}
			if n.stop != nil {
				n.stop.issued++
			}
		}
	}
	w.T++
	w.strays = slices.DeleteFunc(w.strays, func(s stray) bool { return w.T > s.sent+md.b.Dc })
	for i := range w.n {
		n := &w.n[i]
		n.polled = false
		n.late = slices.DeleteFunc(n.late, func(l elate) bool { return w.T > l.deadline })
		if n.alive && (w.T == n.frozenTo || w.T == n.suspTo) && w.live(i) {
			n.liveSince = w.T
		}
		if w.danger[i] <= w.T {
			w.danger[i] = 0
		}
	}
}
