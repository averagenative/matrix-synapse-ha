package serve_test

// The world of the model checker (model_check_test.go, model_search_test.go):
// two data nodes, each with an agent process that drives a serve machine the
// way a correct driver does, a container engine and a Patroni; one store
// (etcd) holding the leader record and Patroni's lock; real time in discrete
// units.
//
// The model is written from the invariant and from how the world behaves, not
// from the machine's code. Its checks look only at the world: which Synapse
// is up, what the store holds, when a claim committed, when a node's agent
// last saw its own record. The machine is consulted only through its exported
// queries, as the driver does.
//
// The driver is the agent's (internal/agent/auto*.go), as far as it matters
// here:
//   - Each unit the tick asks Patroni and reads the store at once, then steps
//     the read, then Patroni's and Postgres's answers, then the gate's
//     observation of the engine, in that order. The next tick begins only
//     when this one is done (a slow read holds it). A faulty answer from
//     Patroni (no, or none) is not part of that order: the tick's watcher can
//     step a no at any time.
//   - Reads and writes are separate channels. A read the machine asks for is
//     sent at once beside the tick's own, so two reads can be out at a time
//     and their answers arrive in either order. One write is out at a time
//     (the machine's own rule). A read is linearized, and a write evaluated,
//     in the unit it is sent, unless the store is slow (a fault).
//   - The lease guard never steps the machine: when NeedStop is true and this
//     process has no stop going, it stops Synapse, at most once a unit (once
//     a second in the agent), before time moves on. A stop reports back
//     (Stopped) only when no start was in flight when it began.
//   - The gate serializes observations and starts: the observation is taken
//     when the gate looks, and not while a start is in flight (config.rawObs
//     takes it when the tick begins instead, to show what the machine does
//     with one stepped after a start it did not see).
//   - The driver holds the store as lost when a read shows no record, or an
//     older epoch, than one it saw in a read that ended before this one
//     began; such a read reaches the machine as failed (auto_store.go).
//   - A start is made only when the driver believes Synapse is down and
//     MayStart says yes; a start whose persist failed is not made. A claim is
//     sent even when the persist before it failed (D23).
//   - A claim or release is one compare-and-swap transaction (commit): on
//     the record's revision and its value, the exact bytes of the record it
//     was decided on (D34: a store restored without --bump-revision reuses
//     revisions); a claim on revision 0 compares that there is no record.

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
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
	// start completes within Ds units of being issued (normal). A read is
	// linearized and answered, a write evaluated and answered, in the unit
	// it is sent; a slow one (a fault) is answered, or evaluated, up to Dr or
	// Dw units later. Dc: a write whose answer was lost may still commit up
	// to Dc units after it was sent.
	St, Ds, Dr, Dw, Dc int
	// Hold is GiveUp's hold; Rmax the longest an agent stays dead. TM is the
	// machine's TokenMargin (D33).
	Hold, Rmax, TM int
	// Fault sizes: freeze and suspend durations, wall clock steps.
	Freeze, Suspend, WallStep []int
	// H: relative times older than H units are encoded as "old".
	H int
}

func (b bounds) W() int { return b.L + b.S }

// shortHorizon is the horizon H of the encoding that is exact for a search
// whose faults include no wall-clock step; with one, H stays as it is.
//
// The encoding writes every stored time relative to now on its own clock and
// merges those more than H units away into "old" (past) or "far" (future),
// keeping the sign. That merges states whose behaviour can differ only if
// something compares a stored time against now with a threshold past H, or
// compares two stored times both past H. Every such comparison (serve.go,
// and the world's own; checked against serve.go 837a9de1, and again when
// the lease came to end on the boot clock too):
//   - against now, with a threshold: the lease's stop on the monotonic, the
//     wall and the boot clock (L - SB = 5), the start margin (1), Fresh (1),
//     the wait's end and the hold's end (they are set at most W = 8 and
//     Hold = 10 ahead of the now they are set at), a token's boot deadline
//     plus TokenMargin (at most L - SB + 1 = 6 ahead), the delete retry (1),
//     rule 5's age (L - SB - M = 4), and the world's danger and a restore's
//     excuse (at most W ahead), late starts (D = 9 ahead), strays (Dc = 3);
//   - against now by sign only: a persisted wait's end, a token's write
//     time;
//   - between two stored times: a read's start against the last read's,
//     the confirmation, seenAt and needReadAfter, and the confirmation
//     against persistedAt just after it was set to a read's start. A read's
//     start is at most a freeze plus a read's delay (9 + 1 = 10) old when it
//     is stepped (a suspended node's monotonic clock stands still), so one
//     side is always within 10 of now, and the comparison is the same for
//     every value of the other past H (the confirmation against
//     persistedAt: the difference is at least H + 1 - (Freeze + Dr), which
//     must reach PersistEvery: H >= Freeze + Dr + Pe - 1 = 11, which
//     shortHorizon keeps; tight at Pe = 2);
//   - between two stored times neither of which is a read's start: the
//     confirmation against the resume (own.resumedAt: resuming is reconfirm
//     and confirmed < resumedAt, rule 4's exception), read only while the
//     record is active (WhyNot, and a read of the record; a kept record
//     never resumes). Both are past H when no read of the record is
//     answered for longer than H after the resume and the last renewal
//     (reads that fail or are slow, a frozen agent), and then the two
//     orders behave apart: a read at another revision gives a resuming
//     record up and renews one that is not. So the encoding writes their
//     order (opOrder) when both are past H and the record is active with
//     reconfirm set, and only then. Only a Resume sets reconfirm (the
//     model's second operator command), so in every search with G < 2 the
//     encoding writes the same bytes as before. Found 2026-12-17 (serve.go
//     07455be1): the check of 837a9de1 predates the resume, and the list
//     missed it.
//
// Field by field (checked against serve.go 07455be1 on 2026-12-17: could
// two states that differ in a field share a key once their times pass H,
// and then behave apart?):
//   - the flags are written as they are: the machine's (started, starting,
//     down, haveRead, needRead, pgNo), the own record's (status, kept,
//     resumable, resume, reconfirm) and the token's (live, valid, dead,
//     asked); the reasons (why, givenUp, the store held as lost) as empty
//     or not, which only WhyNot's text tells apart. resumable and resume
//     are read with the status, the release in flight or in doubt and the
//     lost store only (the resume), with no time; reconfirm with the
//     confirmation against the resume, the one comparison not exact
//     before opOrder (above);
//   - needReadAfter, seenAt, the last read's start, the confirmation and
//     the resume against a read's start (at most 10 old), the
//     confirmation against persistedAt (PersistEvery): exact, as above;
//   - the hold, the wait and its carry, the lease's stop on its three
//     clocks, the Patroni answers' times (Fresh), the token's boot
//     deadline and its delete retry: against now only, at most Hold = 10
//     ahead;
//   - the state file: its confirmation by rule 5's age and sign, its
//     wait's end by sign (wallHorizon); LostAt is never compared; Highest
//     is an epoch;
//   - a write's sent time becomes the confirmation at its ack, at most Dw
//     plus a freeze old;
//   - the world's: gaveUp is a bit with no time; the excuses (a node's
//     lease stop capped to [-1, H], its dead end capped to [-1, St+1],
//     erasedTo, danger) are compared with now only, at most W ahead;
//     missed is a bit; reads, writes, starts and stops in flight are
//     written as their exact age (at most D, Dr or Dw).
//
// Without wall steps a stored wall time is as far from now as the same
// moment on the monotonic or boot clock (a suspend moves wall and boot clock
// with real time, and the machine compares each only with itself), so all
// of these lie within max(Hold, D, W, Freeze+Dr, Rmax) = 10 of now, and
// H = 11 is exact. With wall steps, the stored wall times need what
// wallHorizon says (the other clocks never step back, and nothing on them
// depends on the wall clock); search raises H to it when it is larger. A new
// duration in serve.go, or larger bounds, must be checked against this list
// and wallHorizon's.
func (b bounds) shortHorizon() int {
	h := max(b.Hold, b.D, b.W(), b.Rmax, b.L-b.SB+b.TM)
	for _, f := range b.Freeze {
		h = max(h, f+b.Dr, f+b.Dr+b.Pe-2)
	}
	return h + 1
}

// wallHorizon is the least H at which merging stored wall times past H is
// exact in a search where k wall-clock steps can still strike a node. The
// wall clock is the only one that steps back (a step is the only change of
// wallOff), so it is the only one on which a time merged as "old" can come
// back within H; which of the merged values the search kept then shows in
// the encoding (the set of states it visits depends on the order it visits
// them in), and the merge is exact only if no comparison can tell those
// values apart, ever. Every read of a stored wall time (serve.go
// 07455be1c468a20d and the world's start token; comparisons between two
// stored times are all on the monotonic clock):
//   - a confirmation (own.confirmed, from a read's or a write's start, kept
//     by rule 5 from Persisted.Confirmed): the lease's stop, wall age >=
//     L - SB (stopAt, left, leaseOver); rule 5's age, >= L - SB - M, and
//     its sign (keepable). It is taken at or before now, so it is at most
//     k*back ahead;
//   - the start token's NotAfter (the world's tokUntil), by sign
//     (tokenValid); written at most L - SB ahead, so at most L - SB + k*back;
//   - Persisted.WaitUntil, by sign, in keepable only; written at most W
//     ahead;
//   - Persisted.LostAt and a Patroni or Postgres answer's wall time: never
//     compared (only their monotonic time is kept).
//
// Past: a time merged as old (at least H+1 old) comes back at most k*back,
// so it stays past every threshold above when H+1 - k*back >= L - SB.
// Ahead: the confirmation and the token are never merged as "far" when
// H >= L - SB + k*back.
//
// WaitUntil can be merged as far: written W ahead, k steps back put it up to
// W + k*back ahead (22 with two steps), past H = 20. It is then dead, read by
// no decision whatever its value, because:
//   - keepable is its only reader, and it reads it only after its age test
//     has passed: the Confirmed of the same Persisted is less than L - SB - M
//     old on the boot clock (same boot), which never steps;
//   - every write of Confirmed writes WaitUntil too: holdDisk sets both (the
//     wait, or zero), clearHeld clears both, Start replaces the whole
//     Persisted (TestModelWaitUntilWrittenWithConfirmed fails on a serve.go
//     where a function writes one and not the other). So the Confirmed next
//     to a WaitUntil was taken no later than that WaitUntil was written, and
//     is at least as old as it;
//   - a WaitUntil a units ahead reaches now only after a - k*fwd units at
//     least (time and forward steps bring it closer, backward steps take it
//     further); by then its Confirmed is at least that old on the boot clock.
//
// So a WaitUntil past H ahead, with H+1 - k*fwd >= L - SB - M, is read only
// when the age test has already failed, and it is never read again until a
// write replaces it (in every merged state alike). The same holds of any
// WaitUntil with a - k*fwd + (its Confirmed's boot age) >= L - SB - M, or
// whose Confirmed is of another boot (deadKey uses this).
//
// So H >= max(L - SB + k*back, L - SB - M - 1 + k*fwd) is exact: 12 for one
// step, 19 for two (scaled), within H = 20; with no step, 5, within the
// short horizon (which the other clocks need). The pair sweep has k <= 2
// (two faults), and its wall horizon level uses the bound for k = 1;
// TestModelWallHorizon checks both, TestModelWallHorizonCrossCheck compares
// searches at 12 and 20.
func (b bounds) wallHorizon(k int) int {
	back, fwd := 0, 0
	for _, d := range b.WallStep {
		back, fwd = max(back, -d), max(fwd, d)
	}
	life := b.L - b.SB
	return max(life+k*back, life-b.M-1+k*fwd)
}

// wallSteps bounds how many wall-clock steps can still strike one node in a
// search of cfg: the most any of its roots (none yet: a fresh one) leaves of
// the fault budget, within the pair sweep's caps.
func wallSteps(cfg *config) int {
	if cfg.faults&menu(fWallStep) == 0 {
		return 0
	}
	roots := cfg.roots
	if len(roots) == 0 {
		roots = []*world{{}}
	}
	k := 0
	for _, r := range roots {
		k = max(k, remWallSteps(cfg, r, -1))
	}
	return k
}

// remWallSteps is how many wall steps can still strike node i of w (-1: the
// node with the most) under cfg's budgets.
func remWallSteps(cfg *config, w *world, i int) int {
	if cfg.faults&menu(fWallStep) == 0 {
		return 0
	}
	k := cfg.F - w.faults
	if cfg.caps != nil {
		k = min(k, int(cfg.caps[fWallStep])-int(w.fk[fWallStep]))
	}
	if c := cfg.nodeCaps; c != nil {
		left := func(n int) int { return int(c[fWallStep][n]) - int(w.fkn[fWallStep][n]) }
		if i < 0 {
			k = min(k, max(left(0), left(1)))
		} else {
			k = min(k, left(i))
		}
	}
	return max(k, 0)
}

func (b bounds) params(node string) serve.Params {
	return serve.Params{Node: node, Lease: time.Duration(b.L) * unit, Slack: time.Duration(b.S) * unit,
		StopBudget: time.Duration(b.SB) * unit, StartMargin: time.Duration(b.M) * unit,
		Fresh: time.Duration(b.Fresh) * unit, TokenMargin: time.Duration(b.TM) * unit,
		PersistEvery: time.Duration(b.Pe) * unit}
}

// scaled are the bounds of the exhaustive search. The real defaults (L 20 s,
// slack 2 s, the example's stop timeout 5 s and so a stop budget of 7 s,
// start margin 1 s, Patroni's yes fresh for 3 s, doubt window 30 s, persist
// every 5 s, store timeouts 2 s, give-up hold 60 s, one poll a second) are
// scaled to a few units, keeping every ordering the safety argument and the
// machine's thresholds depend on:
//
//	St < SB             a stop that begins at the lease's stop point ends before the lease
//	M < L - SB          a start is possible on a fresh lease
//	Pe < L - SB - M     a persisted confirmation is recent enough for rule 5
//	Fresh >= one poll   a claim and a start are possible on the poll's answers
//	Dr = Dw = S         the store's timeouts and the slack
//	W < D < Hold        the doubt window outlasts the wait (30 s > 22 s), the hold the doubt (60 s > 30 s)
//	D > SB + S          a start carried out late, at the end of its doubt, comes after the other node's wait
//	Freeze, Suspend     short (well inside a lease) and long (past the wait)
//	WallStep            plus and minus a lease
var scaled = bounds{L: 7, S: 1, SB: 2, M: 1, Fresh: 1, D: 9, Pe: 2,
	St: 1, Ds: 1, Dr: 1, Dw: 1, Dc: 3, Hold: 10, Rmax: 10, TM: 1,
	Freeze: []int{2, 9}, Suspend: []int{2, 9}, WallStep: []int{-7, 7}, H: 20}

// realBounds are the real defaults at one unit per second, for scripted
// scenarios.
var realBounds = bounds{L: 20, S: 2, SB: 7, M: 1, Fresh: 3, D: 30, Pe: 5,
	St: 5, Ds: 2, Dr: 2, Dw: 2, Dc: 6, Hold: 60, Rmax: 24, TM: 2,
	Freeze: []int{3, 23}, Suspend: []int{3, 23}, WallStep: []int{-20, 20}, H: 70}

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
	fSlowRead                  // a read is answered only at the store's timeout (Dr), not in the unit it was sent
	fSlowWrite                 // a write is evaluated (and answered) only up to the store's timeout (Dw) later
	fTokenFail                 // a start token's write fails (written or not), or its delete fails (D33)
	fWriteRefused              // the store refuses a write, certainly not applied (etcd's NOSPACE alarm, HTTP 429): NotSent
	nFaults
)

var faultNames = [nFaults]string{"read-fail", "write-lost", "write-stray", "write-rejected-committed",
	"patroni-unknown", "patroni-no", "patroni-hung", "crash", "reboot", "freeze", "persist-fail",
	"wall-step", "suspend", "start-fail", "start-slow", "stop-fail", "operator-start", "store-restore",
	"slow-read", "slow-write", "token-fail", "write-refused"}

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
// it (model_test.go). Values: Step never changes its receiver.
type machine interface {
	Step(now serve.Clock, e serve.Event) (machine, []serve.Action)
	MayRun(now serve.Clock) bool
	MayStart(now serve.Clock) bool
	NeedStop(now serve.Clock) bool
	InDoubt(now serve.Clock) bool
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
func (m plain) MayRun(now serve.Clock) bool   { return m.s.MayRun(now) }
func (m plain) MayStart(now serve.Clock) bool { return m.s.MayStart(now) }
func (m plain) NeedStop(now serve.Clock) bool { return m.s.NeedStop(now) }
func (m plain) InDoubt(now serve.Clock) bool  { return m.s.InDoubt(now) }
func (m plain) StartSeq() uint64              { return m.s.StartSeq() }
func (m plain) Disk() serve.Persisted         { return m.s.Disk() }
func (m plain) WhyNot(now serve.Clock) string { return m.s.WhyNot(now) }
func (m plain) encode(e *enc)                 { e.run(statePlan, unsafe.Pointer(&m.s)) }

// --- the world -------------------------------------------------------------------

type item struct {
	evs  []serve.Event
	due  int
	kind byte // p: Patroni and Postgres, o: observation, r: read, w: write, s: start result, x: stopped
	// sent: when the read, write or observation began (real time); seen: for
	// a read, the driver's epoch floor then, for an observation, the
	// operator's start it saw (0: none); claim: for a write, a claim.
	sent  int
	seen  uint64
	claim bool
	// tick: part of the tick's sequence (its read, then Patroni and
	// Postgres, then the observation), delivered in that order.
	tick bool
}

type rreq struct {
	at   serve.Clock
	sent int
	seen uint64
	tick bool
}

type wreq struct {
	op      uint64
	release bool
	rec     serve.Record
	rev     int64
	sent    int
	evald   bool
	slow    bool         // evaluated up to Dw after it was sent, not in its unit
	want    serve.Record // the record it was decided on, which the store compares (rev > 0)
}

type stray struct {
	node    int
	release bool
	rec     serve.Record
	rev     int64
	sent    int
	want    serve.Record // the record the write was decided on, which the store compares (rev > 0)
}

// Test switches for the store's value compare (commit, D34),
// SYNHA_MODEL_VALUECMP_ASSERT: "1" panics when a world that was never
// restored refuses a write by its value, or a claim's revision is not that of
// the read lastRead mirrors (the claims that the value compare changes
// nothing without a restore, and that lastRead is the machine's read);
// "strict" panics on any write the value compare refuses, restored or not (a
// job that never refuses one behaves as under a store that compares the
// revision only).
var (
	labValueAsserts = os.Getenv("SYNHA_MODEL_VALUECMP_ASSERT") != ""
	labValueStrict  = os.Getenv("SYNHA_MODEL_VALUECMP_ASSERT") == "strict"
)

// lastRead mirrors the machine's newest read (serve.State.read): an answered
// read sent no earlier than the one before.
type lastRead struct {
	have  bool
	at    time.Duration // the read's start, mono
	found bool
	rev   int64
	rec   serve.Record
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
	proc   int  // the process waiting for it, -1 none
	report bool // no start was in flight when it began: it may report Stopped
}

type wnode struct {
	alive            bool
	frozenTo, suspTo int // agent frozen while T < frozenTo; node suspended while T < suspTo
	deadSince        int
	m                machine
	proc             int
	monoOff, wallOff int
	boot, bootOff    int
	polled           bool // the unit's tick began (or was skipped: the last one still runs)
	tick             byte // the tick's next delivery: 'r' its read, 'p' Patroni, 'o' the observation; 0 done
	guarded          bool // the lease guard stopped Synapse in this unit (it acts at most once a second)
	pleader          bool // n's Patroni takes itself for the leader and primary
	demoting         bool // n's Patroni demotes for a switchover: it answers no while it holds the lock
	inbox            []item
	reads            []rreq // reads sent and not linearized yet
	readWanted       bool
	write            *wreq
	lr               lastRead // the machine's newest read, mirrored: what a claim is decided on
	sawUp            bool     // the driver's view: Synapse runs
	up               bool
	upBy             byte // g: a granted start, l: a start carried out after its client was gone, o: an operator
	start            *estart
	late             []elate
	stop             *estop
	gaveUp           bool
	// The driver's state file: the machine's part, and the highest epoch the
	// driver saw in a read (auto_store.go).
	disk serve.Persisted
	seen uint64
	// The start token (D33), a file on the node that outlives the agent and
	// a reboot: Synapse's container starts Synapse only while it exists, the
	// node's wall clock is before tokUntil, and its boot clock is in the same
	// boot (tokBootID), at or past the uptime it was written at (tokWritten)
	// and before tokBootUp (uptimes in units).
	tokOn                 bool
	tokUntil              time.Time
	tokBootID             string
	tokWritten, tokBootUp int
	// What the world knows of this node, for the excuses of S1. conf is the
	// start of the last read or claim that showed one of this node's agent
	// processes its own record (not released): the lease's stop point is
	// conf + L - SB. missed: Synapse ran past that point while the agent was
	// dead or frozen; deadEnd is when that excuse ends (St after the agent
	// was last seen not live, or came back). They change only at unit
	// boundaries, restarts and engine events, never in an agent's own steps,
	// so that the reduction's ample sets stay invisible. (An operator's start
	// has no excuse: Synapse comes up only under a valid start token, D33.)
	conf    int
	missed  bool
	deadEnd int
	// erasedTo: a restore of the store erased this node's unreleased record
	// R; until then (W after the restore, the bound D20 gives the holder of
	// a record that a claim replaced, see danger) its Synapse may run under
	// R's lease, which a read or claim that began before the restore
	// confirmed: the agent cannot know of the restore before it reads again,
	// and starts and serves under that lease as it would without one, while
	// a node that never saw R cannot tell it existed (D24) and may claim
	// without a wait. 0: none. It changes only at a restore, at a failed
	// stop and with time.
	erasedTo int
}

type wstore struct {
	found     bool
	rec       serve.Record
	rev, next int64
	maxEpoch  uint64
	hasPrev   bool
	prevFound bool
	prevRec   serve.Record
	prevRev   int64
	// restored: the store was restored from a backup; sinceRestore: a record
	// was written since. A restore reuses revisions (no --bump-revision):
	// next goes back with rev, which is why commit compares values too.
	restored, sinceRestore bool
	// undone: rec is unreleased only because a restore undid its holder's
	// release, which had committed (prevUndone: the same for prevRec). The
	// holder's Synapse was down then, with no start of it in doubt (S3
	// checks that), and it never serves under that record again, so a claim
	// over it leaves no danger (found by the pair sweep, write-stray +
	// store-restore: b claimed over a's record, which a restore had brought
	// back unreleased after a had released it, and the world held a's long
	// ended lease against b).
	undone, prevUndone bool
}

type world struct {
	T      int
	st     wstore
	lock   int // Patroni's lock holder, -1 none
	n      [2]wnode
	strays []stray
	// budgets used
	faults, moves, ops int
	// fk counts the faults used by kind (for config.caps), fkn by kind and
	// node (for config.nodeCaps).
	fk  [nFaults]uint8
	fkn [nFaults][2]uint8
	// danger[i]: node i's Synapse may still run under a record that a claim
	// replaced while it was not released, until this time (D20).
	danger [2]int
	// progress through a scenario's milestones
	prog int
	// plant: a planted bug's state (config.plant), 0 none.
	plant uint8
	// set by the last transition, not part of the state
	viol string
	tags []string
	// steps: transitions since time last advanced (not part of the state).
	steps int
}

func (w *world) clone() *world {
	c := worldPool.Get().(*world)
	*c = *w
	c.strays = slices.Clone(w.strays)
	c.tags = nil
	c.viol = ""
	for i := range c.n {
		n := &c.n[i]
		n.inbox = slices.Clone(n.inbox)
		n.late = slices.Clone(n.late)
		n.reads = slices.Clone(n.reads)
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
	return c
}

// worldPool holds worlds no one refers to any more, for clone to reuse
// (searcher.expand gives back the successors it finds already visited):
// allocating them was a fifth of the search's allocations.
var worldPool = sync.Pool{New: func() any { return new(world) }}

// bootID is node i's boot ID after b boots. The IDs of the first boots are
// made once (bootIDs): Sprintf here cost an eighth of the search's time.
func bootID(i, b int) string {
	if b >= 0 && b < len(bootIDs[i]) {
		return bootIDs[i][b]
	}
	return fmt.Sprintf("%s-boot%d", names[i], b)
}

var bootIDs = func() (ids [len(names)][16]string) {
	for i := range ids {
		for b := range ids[i] {
			ids[i][b] = fmt.Sprintf("%s-boot%d", names[i], b)
		}
	}
	return ids
}()

func token(i, proc int) string { return fmt.Sprintf("%s%d", names[i], proc) }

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

// outstanding: node i's reads not yet delivered, the tick's aside.
func (n *wnode) outstanding() int {
	k := 0
	for _, r := range n.reads {
		if !r.tick {
			k++
		}
	}
	for _, it := range n.inbox {
		if it.kind == 'r' && !it.tick {
			k++
		}
	}
	return k
}

// sendRead sends a read the machine asked for, or queues it while one is
// out (the tick's own read aside).
func (w *world) sendRead(i int) {
	n := &w.n[i]
	if n.outstanding() >= 1 {
		n.readWanted = true
		return
	}
	n.reads = append(n.reads, rreq{at: w.clock(i), sent: w.T, seen: n.seen})
}

// revive records an agent coming back at T: an excuse it had lasts St more.
func (md *model) revive(w *world, i int) {
	n := &w.n[i]
	if (n.up || n.start != nil || len(n.late) > 0) && w.T > n.conf+md.b.L-md.b.SB {
		n.missed = true
	}
	if n.missed {
		n.deadEnd = max(n.deadEnd, w.T+1+md.b.St)
	}
}

// unitStart updates the excuses at the start of a unit.
func (md *model) unitStart(w *world, i int) {
	n := &w.n[i]
	pending := n.start != nil || len(n.late) > 0
	if !n.up && !pending {
		n.missed = false
	}
	if !w.live(i) && (n.up || pending) {
		if w.T > n.conf+md.b.L-md.b.SB {
			n.missed = true
		}
		if n.missed {
			n.deadEnd = w.T + 1 + md.b.St
		}
	}
}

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
// state; times more than H units away are "old" (past) or "far" (future).
type enc struct {
	b    []byte
	h    time.Duration
	mono time.Duration
	wall time.Time
	boot serve.Boot
	T    int
	// swap: encode the mirror image, a and b exchanged (node symmetry).
	swap bool
	// dead, when set: the dead-value-insensitive key (deadKey,
	// model_horizon_test.go); nil for the search's own encoding.
	dead *deadRule
	// mc, when set: the machines this encoder wrote last (machine).
	mc *mcache
	// mirror: note in flips where each name's first letter is, which the
	// mirror image exchanges (encodeBoth).
	mirror bool
	flips  []int
	// abs counts the absolute times written (another boot's uptime): the
	// repetition rule's premise P2 (model_repeat_test.go).
	abs int
	// noOrder: no order bits (opOrder), as config.noOrder says.
	noOrder bool
}

// mcache holds the encodings of the machines and state files an encoder
// wrote last. A world's successors share most of their machines with it (a
// transition steps at most one), and a machine never changes (Step makes a
// new one), so a machine read on the same clocks encodes to the same bytes
// again; a state file seldom changes. Their encoding was a third of the
// search's time.
type mcache struct {
	m     [8]mcMachine
	mnext int
	d     [4]mcDisk
	dnext int
}

// mcMachine: machine m's encoding. It holds m, so that no other machine can
// be put at its address while the entry lasts.
type mcMachine struct {
	m   machine
	ctx encCtx
	out encoded
}

// mcDisk: state file d's encoding.
type mcDisk struct {
	d   serve.Persisted
	ok  bool
	ctx encCtx
	out encoded
}

// encCtx is all of an encoder's own state that a machine's or a state
// file's encoding depends on: the node's clocks, the horizon, the mirror.
type encCtx struct {
	mono         time.Duration
	wall         time.Time
	boot         serve.Boot
	h            time.Duration
	swap, mirror bool
	noOrder      bool
}

func (e *enc) ctx() encCtx { return encCtx{e.mono, e.wall, e.boot, e.h, e.swap, e.mirror, e.noOrder} }

// encoded is a part of an encoding: its bytes, and where its names are
// (enc.flips, when mirror).
type encoded struct {
	b     []byte
	flips []int
}

// keep stores in c what e wrote since start and flips[f0].
func (e *enc) keep(c *encoded, start, f0 int) {
	c.b = append(c.b[:0], e.b[start:]...)
	c.flips = c.flips[:0]
	for _, p := range e.flips[f0:] {
		c.flips = append(c.flips, p-start)
	}
}

// replay writes c again.
func (e *enc) replay(c *encoded) {
	start := len(e.b)
	e.b = append(e.b, c.b...)
	for _, p := range c.flips {
		e.flips = append(e.flips, start+p)
	}
	if mcPoison != nil {
		mcPoison(e.b[start:])
	}
}

// mcPoison, set by a test only, spoils each encoding taken from the cache
// (TestModelKeySelfCheck).
var mcPoison func(b []byte)

// machine writes m's encoding (m.encode), from e.mc when it holds it.
func (e *enc) machine(m machine) {
	if e.mc == nil || e.dead != nil {
		m.encode(e)
		return
	}
	ctx := e.ctx()
	for k := range e.mc.m {
		if c := &e.mc.m[k]; c.m != nil && sameMachine(c.m, m) && c.ctx == ctx {
			e.replay(&c.out)
			return
		}
	}
	start, f0 := len(e.b), len(e.flips)
	m.encode(e)
	c := &e.mc.m[e.mc.mnext]
	e.mc.mnext = (e.mc.mnext + 1) % len(e.mc.m)
	c.m, c.ctx = m, ctx
	e.keep(&c.out, start, f0)
}

// sameMachine: a and b are one machine (the same type and value at the same
// address; a machine's type need not be comparable).
func sameMachine(a, b machine) bool {
	x, y := (*[2]unsafe.Pointer)(unsafe.Pointer(&a)), (*[2]unsafe.Pointer)(unsafe.Pointer(&b))
	return x[0] == y[0] && x[1] == y[1]
}

// disk writes state file d's encoding (diskPlan), from e.mc when it holds it.
func (e *enc) disk(d *serve.Persisted) {
	if e.mc == nil || e.dead != nil {
		e.run(diskPlan, unsafe.Pointer(d))
		return
	}
	ctx := e.ctx()
	for k := range e.mc.d {
		if c := &e.mc.d[k]; c.ok && c.d == *d && c.ctx == ctx {
			e.replay(&c.out)
			return
		}
	}
	start, f0 := len(e.b), len(e.flips)
	e.run(diskPlan, unsafe.Pointer(d))
	c := &e.mc.d[e.mc.dnext]
	e.mc.dnext = (e.mc.dnext + 1) % len(e.mc.d)
	c.d, c.ok, c.ctx = *d, true, ctx
	e.keep(&c.out, start, f0)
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

// name writes a string that names a node or starts with its name (a node, a
// lock holder, a token, a nonce, a boot ID), exchanged in the mirror image.
func (e *enc) name(x string) {
	if x != "" && (x[0] == 'a' || x[0] == 'b') {
		switch {
		case e.swap:
			e.u(uint64(len(x)))
			e.b = append(e.b, 'a'+'b'-x[0])
			e.b = append(e.b, x[1:]...)
			return
		case e.mirror:
			e.u(uint64(len(x)))
			e.flips = append(e.flips, len(e.b))
			e.b = append(e.b, x...)
			return
		}
	}
	e.s(x)
}

// node writes a node index (-1: none), exchanged in the mirror image.
func (e *enc) node(i int) {
	if e.swap && i >= 0 {
		i = 1 - i
	}
	e.i(int64(i))
}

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
	if e.dead != nil && e.dead.pastDead(e.wall.Sub(t)) {
		e.b = append(e.b, 5)
		return
	}
	e.relD(e.wall.Sub(t))
}

// bootT: a time on the node's boot clock. One of another boot is written
// with its ID and its uptime, which is absolute (deadRule leaves the uptime
// out: it is never read).
func (e *enc) bootT(id string, up time.Duration) {
	switch {
	case id == "" && up == 0:
		e.b = append(e.b, 0)
	case id != e.boot.ID:
		e.b = append(e.b, 4)
		e.name(id)
		if e.dead == nil || e.dead.uptimes {
			e.i(int64(up))
			e.abs++
		}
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

// The machine's state is encoded by a plan compiled once per type from its
// fields (the test cannot see into it otherwise). Every time.Duration outside
// Params is a time on the monotonic clock (the package's doc comments), every
// time.Time a wall time, every Boot a boot-clock time.

type opKind uint8

const (
	opBool opKind = iota
	opInt
	opUint
	opString
	opReason
	opDur
	opTime
	opBoot
	opPtr
	opSlice
	opOrder
)

type encOp struct {
	kind opKind
	off  uintptr
	size uintptr // ints: their size; slices: the element's
	elem *encPlan
	// disk: a Persisted wall time the dead-value-insensitive key treats on
	// its own (diskWait, diskLost), at back bytes into its Persisted.
	disk uint8
	back uintptr
	// opOrder: when the bool at gate is set, the status at live is active
	// and the mono times at off and other are both older than H (each
	// "old" on its own), which is earlier.
	other, gate, live uintptr
}

const (
	diskWait = 1 + iota // Persisted.WaitUntil.Wall
	diskLost            // Persisted.LostAt
)

// ownType is serve's own record (State.mine). Its confirmation and its
// resume are compared with each other (resuming: reconfirm and confirmed <
// resumedAt), with nothing to keep one of them within H of now, so their
// order is encoded when both are past H while the record is active, the
// only status in which serve.go reads it (opOrder; shortHorizon).
var (
	ownType         = func() reflect.Type { f, _ := reflect.TypeOf(serve.State{}).FieldByName("mine"); return f.Type.Elem() }()
	ownConfirmedOff = fieldOff(ownType, "confirmed") + fieldOff(reflect.TypeOf(serve.Clock{}), "Mono")
	ownResumedAtOff = fieldOff(ownType, "resumedAt")
	ownReconfirmOff = fieldOff(ownType, "reconfirm")
	ownStatusOff    = func() uintptr {
		f, _ := ownType.FieldByName("status")
		if f.Type.Kind() != reflect.Int {
			panic("model: serve's own status is not an int")
		}
		return f.Offset
	}()
)

// ownActive is serve's status active (the first of its iota + 1 list);
// TestModelEncodingSeesResumeOrder checks it on a resumed record.
const ownActive = 1

var (
	persistedType = reflect.TypeOf(serve.Persisted{})
	waitWallOff   = fieldOff(persistedType, "WaitUntil") + fieldOff(reflect.TypeOf(serve.Stamp{}), "Wall")
	lostAtOff     = fieldOff(persistedType, "LostAt")
)

func fieldOff(t reflect.Type, name string) uintptr {
	f, ok := t.FieldByName(name)
	if !ok {
		panic("model: no field " + name + " in " + t.String())
	}
	return f.Offset
}

type encPlan struct{ ops []encOp }

// reasons are the machine's fields that say why, in words: what it does
// depends only on whether they are empty (serve.go), so only that is encoded.
var reasons = map[string]bool{"why": true, "givenUp": true, "Lost": true}

var (
	planMu sync.Mutex
	plans  = map[reflect.Type]*encPlan{}
)

func planOf(t reflect.Type) *encPlan {
	planMu.Lock()
	defer planMu.Unlock()
	return planLocked(t)
}

func planLocked(t reflect.Type) *encPlan {
	if p := plans[t]; p != nil {
		return p
	}
	p := &encPlan{}
	plans[t] = p
	p.compile(t, 0)
	return p
}

func (p *encPlan) compile(t reflect.Type, off uintptr) {
	switch t {
	case paramsType:
		return
	case durType:
		p.ops = append(p.ops, encOp{kind: opDur, off: off})
		return
	case timeType:
		p.ops = append(p.ops, encOp{kind: opTime, off: off})
		return
	case bootType:
		p.ops = append(p.ops, encOp{kind: opBoot, off: off})
		return
	}
	switch t.Kind() {
	case reflect.Bool:
		p.ops = append(p.ops, encOp{kind: opBool, off: off})
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		p.ops = append(p.ops, encOp{kind: opInt, off: off, size: t.Size()})
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		p.ops = append(p.ops, encOp{kind: opUint, off: off, size: t.Size()})
	case reflect.String:
		p.ops = append(p.ops, encOp{kind: opString, off: off})
	case reflect.Pointer:
		p.ops = append(p.ops, encOp{kind: opPtr, off: off, elem: planLocked(t.Elem())})
	case reflect.Slice:
		p.ops = append(p.ops, encOp{kind: opSlice, off: off, size: t.Elem().Size(), elem: planLocked(t.Elem())})
	case reflect.Struct:
		n0 := len(p.ops)
		for j := 0; j < t.NumField(); j++ {
			f := t.Field(j)
			if f.Type.Kind() == reflect.String && reasons[f.Name] {
				p.ops = append(p.ops, encOp{kind: opReason, off: off + f.Offset})
				continue
			}
			p.compile(f.Type, off+f.Offset)
		}
		if t == ownType {
			p.ops = append(p.ops, encOp{kind: opOrder, off: off + ownConfirmedOff, other: off + ownResumedAtOff,
				gate: off + ownReconfirmOff, live: off + ownStatusOff})
		}
		if t == persistedType {
			for i := n0; i < len(p.ops); i++ {
				switch op := &p.ops[i]; {
				case op.kind == opTime && op.off == off+waitWallOff:
					op.disk, op.back = diskWait, waitWallOff
				case op.kind == opTime && op.off == off+lostAtOff:
					op.disk, op.back = diskLost, lostAtOff
				}
			}
		}
	default:
		panic(fmt.Sprintf("model: cannot encode %s (%s) in the machine's state", t, t.Kind()))
	}
}

func (e *enc) run(p *encPlan, base unsafe.Pointer) {
	for _, op := range p.ops {
		ptr := unsafe.Add(base, op.off)
		switch op.kind {
		case opBool:
			e.bit(*(*bool)(ptr))
		case opInt:
			switch op.size {
			case 1:
				e.i(int64(*(*int8)(ptr)))
			case 2:
				e.i(int64(*(*int16)(ptr)))
			case 4:
				e.i(int64(*(*int32)(ptr)))
			default:
				e.i(*(*int64)(ptr))
			}
		case opUint:
			switch op.size {
			case 1:
				e.u(uint64(*(*uint8)(ptr)))
			case 2:
				e.u(uint64(*(*uint16)(ptr)))
			case 4:
				e.u(uint64(*(*uint32)(ptr)))
			default:
				e.u(*(*uint64)(ptr))
			}
		case opString:
			e.name(*(*string)(ptr))
		case opReason:
			e.bit(*(*string)(ptr) != "")
		case opDur:
			e.monoT(*(*time.Duration)(ptr))
		case opTime:
			if e.dead != nil && op.disk != 0 {
				e.deadDisk(op.disk, (*serve.Persisted)(unsafe.Add(ptr, -int(op.back))))
				continue
			}
			e.wallT(*(*time.Time)(ptr))
		case opBoot:
			b := (*serve.Boot)(ptr)
			e.bootT(b.ID, b.Up)
		case opPtr:
			q := *(*unsafe.Pointer)(ptr)
			if q == nil {
				e.b = append(e.b, 0)
				continue
			}
			e.b = append(e.b, 1)
			e.run(op.elem, q)
		case opSlice:
			h := (*struct {
				data     unsafe.Pointer
				len, cap int
			})(ptr)
			e.u(uint64(h.len))
			for j := range h.len {
				e.run(op.elem, unsafe.Add(h.data, uintptr(j)*op.size))
			}
		case opOrder:
			if e.noOrder || !*(*bool)(unsafe.Add(base, op.gate)) || *(*int)(unsafe.Add(base, op.live)) != ownActive {
				continue
			}
			x, y := *(*time.Duration)(ptr), *(*time.Duration)(unsafe.Add(base, op.other))
			if x != 0 && y != 0 && e.mono-x > e.h && e.mono-y > e.h {
				e.bit(x < y)
			}
		}
	}
}

var (
	statePlan = planOf(reflect.TypeOf(serve.State{}))
	diskPlan  = planOf(reflect.TypeOf(serve.Persisted{}))
	hashSeed  = maphash.MakeSeed()
	// encs: encoders for hash to reuse, with their buffers (an enc of its
	// own escapes to the heap through the machine's encode).
	encs = sync.Pool{New: func() any { return &enc{b: make([]byte, 0, 2048), mc: &mcache{}} }}
)

func (e *enc) clock(c serve.Clock) {
	e.monoT(c.Mono)
	e.wallT(c.Wall)
	e.bootT(c.Boot.ID, c.Boot.Up)
}

func (e *enc) rec(r serve.Record) {
	e.name(r.Node)
	e.u(r.Epoch)
	e.bit(r.Released)
	e.name(r.Nonce)
}

func (e *enc) event(ev serve.Event) {
	switch v := ev.(type) {
	case serve.Patroni:
		e.b = append(e.b, 'P', byte(v.Answer))
		e.bit(v.Holds)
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
		e.name(v.Lock)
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
	case serve.TokenDeleted:
		e.b = append(e.b, 'K')
		e.u(v.Gen)
		e.bit(v.OK)
	default:
		panic(fmt.Sprintf("model: event %T in an inbox", ev))
	}
}

// key is the world's canonical hash: of its encoding, or with node symmetry
// (no milestones, which name nodes) the smaller of its own and its mirror
// image's, so that a world and its mirror are one state.
func (md *model) key(w *world) uint64 {
	if !md.symmetric() {
		return md.hash(w, false)
	}
	e := encs.Get().(*enc)
	own, mirror := md.encodeBoth(e, w)
	k := min(maphash.Bytes(hashSeed, own), maphash.Bytes(hashSeed, mirror))
	encs.Put(e)
	return k
}

// symmetric: a world and its mirror image are one state (key).
func (md *model) symmetric() bool {
	return len(md.cfg.milestones) == 0 && !md.cfg.noSymmetry && md.cfg.nodeCaps == nil
}

// plainKey is key computed with encode alone: no encodeBoth, no cache
// (searcher.checkKey). own and mirror are the encodings (mirror nil when the
// model has no symmetry).
func (md *model) plainKey(w *world) (k uint64, own, mirror []byte) {
	enc1 := func(swap bool) []byte {
		e := &enc{h: time.Duration(md.b.H) * unit, T: w.T, swap: swap}
		md.encode(e, w)
		return e.b
	}
	own = enc1(false)
	k = maphash.Bytes(hashSeed, own)
	if md.symmetric() {
		mirror = enc1(true)
		k = min(k, maphash.Bytes(hashSeed, mirror))
	}
	return k, own, mirror
}

// fastEncoding: the encodings key hashes (copies).
func (md *model) fastEncoding(w *world) (own, mirror []byte) {
	e := encs.Get().(*enc)
	defer encs.Put(e)
	if md.symmetric() {
		o, m := md.encodeBoth(e, w)
		return slices.Clone(o), slices.Clone(m)
	}
	*e = enc{b: e.b[:0], h: time.Duration(md.b.H) * unit, T: w.T, mc: e.mc}
	md.encode(e, w)
	return slices.Clone(e.b), nil
}

// encodeBoth writes w's encoding and its mirror image's, what encode writes
// without and with swap, encoding each node's part once: the mirror's is the
// same bytes but for the first letter of each name (enc.name), and comes in
// the other order. (The node parts were most of the encoding's time.)
func (md *model) encodeBoth(e *enc, w *world) (own, mirror []byte) {
	*e = enc{b: e.b[:0], h: time.Duration(md.b.H) * unit, T: w.T, mc: e.mc, mirror: true, flips: e.flips[:0]}
	md.encodeWorld(e, w)
	var at [3]int
	at[0] = len(e.b)
	md.encodeNode(e, w, 0)
	at[1] = len(e.b)
	md.encodeNode(e, w, 1)
	at[2] = len(e.b)
	e.swap, e.mirror = true, false
	md.encodeWorld(e, w)
	for _, i := range [2]int{1, 0} {
		from, to, start := at[i], at[i+1], len(e.b)
		e.b = append(e.b, e.b[from:to]...)
		for _, p := range e.flips {
			if p >= from && p < to {
				e.b[start+p-from] = 'a' + 'b' - e.b[start+p-from]
			}
		}
	}
	return e.b[:at[2]], e.b[at[2]:]
}

func (md *model) hash(w *world, swap bool) uint64 {
	e := encs.Get().(*enc)
	*e = enc{b: e.b[:0], h: time.Duration(md.b.H) * unit, T: w.T, swap: swap, mc: e.mc}
	md.encode(e, w)
	k := maphash.Bytes(hashSeed, e.b)
	encs.Put(e)
	return k
}

func (md *model) encode(e *enc, w *world) {
	md.encodeWorld(e, w)
	order := [2]int{0, 1}
	if e.swap {
		order = [2]int{1, 0}
	}
	for _, i := range order {
		md.encodeNode(e, w, i)
	}
}

// encodeWorld writes the part of w's encoding that is not a node's.
func (md *model) encodeWorld(e *enc, w *world) {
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
		e.bit(st.prevUndone)
	}
	e.bit(st.restored)
	e.bit(st.sinceRestore)
	e.bit(st.undone)
	e.node(w.lock)
	e.i(int64(w.faults))
	for _, c := range md.cfg.windows {
		if w.faults == c.base {
			// Before the windowed fault, where now is against its window:
			// units until it opens, and until it closes (-1: closed, that
			// fault never comes). Exact, never capped by the horizon.
			e.i(int64(max(c.lo-w.T, 0)))
			if c.hi >= 0 {
				e.i(int64(max(c.hi-w.T, -1)))
			}
		}
	}
	for _, c := range md.cfg.opWindows {
		if w.ops == c.base {
			// The same before a windowed operator command.
			e.i(int64(max(c.lo-w.T, 0)))
			if c.hi >= 0 {
				e.i(int64(max(c.hi-w.T, -1)))
			}
		}
	}
	if md.cfg.caps != nil {
		e.b = append(e.b, w.fk[:]...)
	}
	if md.cfg.nodeCaps != nil {
		for _, c := range w.fkn {
			e.b = append(e.b, c[0], c[1])
		}
	}
	e.i(int64(w.moves))
	e.i(int64(w.ops))
	e.i(int64(w.prog))
	if md.cfg.plant != nil {
		e.b = append(e.b, w.plant)
	}
	order := [2]int{0, 1}
	if e.swap {
		order = [2]int{1, 0}
	}
	for _, i := range order {
		e.realT(w.danger[i], w.T)
	}
	strays := w.strays
	if len(strays) > 1 {
		// In the nodes' order, so that a world and its mirror agree.
		strays = slices.Clone(strays)
		mapped := func(i int) int {
			if e.swap {
				return 1 - i
			}
			return i
		}
		slices.SortStableFunc(strays, func(x, y stray) int { return mapped(x.node) - mapped(y.node) })
	}
	e.u(uint64(len(strays)))
	for _, s := range strays {
		e.node(s.node)
		e.bit(s.release)
		e.rec(s.rec)
		e.i(s.rev)
		e.i(int64(w.T - s.sent))
		if s.rev != 0 && md.restores() {
			e.rec(s.want)
		}
	}
}

// encodeNode writes node i's part of w's encoding. Only the names in it
// (enc.name) differ in the mirror image (encodeBoth).
func (md *model) encodeNode(e *enc, w *world, i int) {
	b := md.b
	ago := func(t, limit int) int64 { return int64(min(w.T-t, limit+1)) }
	// What only matters as a lease's stop point against now.
	stop := func(t int) int64 { return int64(min(max(t+b.L-b.SB-w.T, -1), b.H)) }
	{
		n := &w.n[i]
		c := w.clock(i)
		e.mono, e.wall, e.boot = c.Mono, c.Wall, c.Boot
		e.noOrder = md.cfg.noOrder
		if e.dead != nil {
			e.dead.at(md, w, i)
		}
		e.bit(n.alive)
		e.i(int64(max(n.frozenTo-w.T, 0)))
		e.i(int64(max(n.suspTo-w.T, 0)))
		if !n.alive {
			e.i(ago(n.deadSince, b.Rmax))
		}
		e.i(int64(n.proc))
		e.i(int64(n.boot))
		e.bit(n.polled)
		e.b = append(e.b, n.tick)
		e.bit(n.guarded)
		e.bit(n.pleader)
		e.bit(n.demoting)
		e.u(uint64(len(n.inbox)))
		for _, it := range n.inbox {
			e.b = append(e.b, it.kind)
			e.i(int64(it.due - w.T))
			e.bit(it.tick)
			switch it.kind {
			case 'r':
				e.i(stop(it.sent))
				e.u(it.seen)
			case 'w':
				e.i(stop(it.sent))
				e.bit(it.claim)
			}
			for _, ev := range it.evs {
				e.event(ev)
			}
		}
		e.u(uint64(len(n.reads)))
		for _, r := range n.reads {
			e.clock(r.at)
			e.i(int64(w.T - r.sent))
			e.u(r.seen)
			e.bit(r.tick)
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
			e.bit(x.slow)
			if x.rev != 0 && md.restores() {
				e.rec(x.want)
			}
		} else {
			e.b = append(e.b, 0)
		}
		if md.restores() {
			// A function of the machine's read when the mirror is exact
			// (lastRead); only a restore makes it matter.
			e.bit(n.lr.found)
			e.i(n.lr.rev)
			e.rec(n.lr.rec)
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
			e.bit(x.report)
		} else {
			e.b = append(e.b, 0)
		}
		e.bit(n.gaveUp)
		e.u(n.seen)
		e.bit(n.tokOn)
		if n.tokOn {
			e.wallT(n.tokUntil)
			e.bootT(n.tokBootID, time.Duration(n.tokWritten)*unit)
			e.bootT(n.tokBootID, time.Duration(n.tokBootUp)*unit)
		}
		// For the excuses only the lease's stop point and the ends of the
		// excuses against now matter.
		e.i(stop(n.conf))
		e.bit(n.missed)
		e.i(int64(min(max(n.deadEnd-w.T, -1), b.St+1)))
		e.realT(n.erasedTo, w.T)
		e.disk(&n.disk)
		if n.alive {
			e.machine(n.m)
		}
	}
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
		return fmt.Sprintf("Start(token %s, running %v, start token gone %v, disk %s)", v.Token, v.SynapseRunning, v.TokenGone, diskStr(v.Disk, now))
	case serve.TokenDeleted:
		return fmt.Sprintf("TokenDeleted(gen %d ok %v)", v.Gen, v.OK)
	case serve.Patroni:
		if v.Answer == serve.No && v.Holds {
			return fmt.Sprintf("Patroni(no, still holding the lock, asked %s)", monoRel(v.At.Mono, now))
		}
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
		return fmt.Sprintf("AllowStart(op %d until %s, token until %+d)", v.Op, monoRel(v.Until, now), int(v.NotAfter.Sub(now.Wall)/unit))
	case serve.DeleteToken:
		return fmt.Sprintf("DeleteToken(gen %d)", v.Gen)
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
			fmt.Fprintf(&b, " %s:%s-on-rev%d(sent T=%d)", names[s.node], recStr(s.rec), s.rev, s.sent)
		}
	}
	for i := range w.danger {
		if w.danger[i] > w.T {
			fmt.Fprintf(&b, ", %s may still serve until T=%d", names[i], w.danger[i])
		}
		if w.n[i].erasedTo > w.T {
			fmt.Fprintf(&b, ", %s may still serve under its erased record until T=%d", names[i], w.n[i].erasedTo)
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
		fmt.Fprintf(&b, "; patroni-leader %v; lease stop point T=%d", n.pleader, n.conf+md.b.L-md.b.SB)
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
			fmt.Fprintf(&b, "; agent %s: %s", token(i, n.proc), why)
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

// canOn: fault f may strike node i now.
func (md *model) canOn(w *world, f fault, i int) bool {
	return md.can(w, f) && (md.cfg.nodeCaps == nil || i < 0 || w.fkn[f][i] < md.cfg.nodeCaps[f][i])
}

func (md *model) can(w *world, f fault) bool {
	c := md.cfg
	return c.faults&(1<<f) != 0 && w.faults < c.F && (c.caps == nil || w.fk[f] < c.caps[f]) &&
		(c.after == nil || c.after[f] < 0 || w.fk[c.after[f]] > 0) && md.inWindows(w)
}

// inWindows: the time windows (config.windows) let a fault strike now.
func (md *model) inWindows(w *world) bool {
	for _, wnd := range md.cfg.windows {
		if !wnd.in(w.faults, w.T) {
			return false
		}
	}
	return true
}

// opInWindows: the operator time windows (config.opWindows) let an operator
// command be given now.
func (md *model) opInWindows(w *world) bool {
	for _, wnd := range md.cfg.opWindows {
		if !wnd.in(w.ops, w.T) {
			return false
		}
	}
	return true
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
	// failAt, the token write or delete numbered tokFailAt (-1: none); a
	// failed write still wrote the token when tokWritten.
	crashAt, failAt, tokFailAt int
	tokWritten                 bool
	nacts, npers, ntok         int
	tokOps                     []byte // w: write, d: delete, as the plain run had them
	dead                       bool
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
			if t.lab {
				t.logf("CRASH before %s", actStr(a, w.clock(i)))
			}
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
				t.tag("persist")
			}
			t.npers++
		case serve.Claim:
			// The agent sends a claim whether or not the persist before it
			// failed (D23: a loud warning, not a refusal).
			var want serve.Record
			if a.Rev != 0 {
				if labValueAsserts && (!n.lr.have || !n.lr.found || n.lr.rev != a.Rev) {
					panic(fmt.Sprintf("claim on rev %d, mirrored read %+v", a.Rev, n.lr))
				}
				want = n.lr.rec
			}
			n.write = &wreq{op: a.Op, rec: a.Record, rev: a.Rev, sent: w.T, want: want}
			t.tag("claim-sent")
		case serve.Release:
			if failed {
				t.step(serve.Wrote{Op: a.Op, Result: serve.NotSent})
				continue
			}
			want := a.Record
			want.Released = false
			n.write = &wreq{op: a.Op, release: true, rec: a.Record, rev: a.Rev, sent: w.T, want: want}
			t.tag("release-sent")
		case serve.ReadStore:
			w.sendRead(i)
		case serve.StopSynapse:
			t.md.issueStop(w, i)
		case serve.AllowStart:
			if failed {
				t.step(serve.StartResult{Op: a.Op, NotSent: true})
				continue
			}
			// The token first; the engine is asked only when it was written.
			t.tokOps = append(t.tokOps, 'w')
			if t.ntok == t.tokFailAt {
				t.ntok++
				if t.tokWritten {
					w.writeToken(i, a.NotAfter, a.BootUntil)
				}
				t.logf("the token's write FAILS (written %v)", t.tokWritten)
				t.step(serve.StartResult{Op: a.Op, NotSent: true})
				continue
			}
			t.ntok++
			w.writeToken(i, a.NotAfter, a.BootUntil)
			n.start = &estart{op: a.Op, issued: w.T, until: a.Until}
			t.tag("start-granted")
		case serve.DeleteToken:
			t.tokOps = append(t.tokOps, 'd')
			ok := t.ntok != t.tokFailAt
			t.ntok++
			if ok {
				n.tokOn = false
			} else {
				t.logf("the token's delete FAILS")
			}
			n.inbox = append(n.inbox, item{evs: []serve.Event{serve.TokenDeleted{Gen: a.Gen, OK: ok}}, due: w.T, kind: 'k', sent: w.T})
			t.tag("token-delete")
		case serve.CancelStart:
			if s := n.start; s != nil {
				n.inbox = append(n.inbox, item{evs: []serve.Event{serve.StartResult{Op: s.op}}, due: w.T, kind: 's', sent: w.T})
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
		n.stop = &estop{seq: n.m.StartSeq(), issued: w.T, proc: n.proc, report: n.start == nil}
	}
}

// crash kills node i's agent process: what it waited for is lost, what it
// sent may still happen.
func (md *model) crash(w *world, i int) {
	n := &w.n[i]
	n.alive, n.deadSince, n.m = false, w.T, nil
	n.inbox, n.reads, n.readWanted = nil, nil, false
	if x := n.write; x != nil && !x.evald {
		w.strays = append(w.strays, stray{node: i, release: x.release, rec: x.rec, rev: x.rev, sent: x.sent, want: x.want})
	}
	n.write = nil
	n.lr = lastRead{}
	if s := n.start; s != nil {
		n.late = append(n.late, elate{deadline: s.issued + md.b.Ds, errT: w.T})
		n.start = nil
	}
	if n.stop != nil {
		n.stop.proc = -1
	}
	n.sawUp, n.gaveUp, n.frozenTo, n.tick = false, false, 0, 0
	n.polled = true
}

// restart starts a new agent process on node i. Before the machine's Start,
// the agent deletes a start token an earlier process left; when that delete
// fails (tokFail) it passes the token's time, and Synapse counts as running.
func (md *model) restart(t *x, tokFail bool) {
	w, i := t.w, t.node
	n := &w.n[i]
	n.alive, n.proc, n.monoOff, n.polled = true, n.proc+1, 1000-w.T, false
	md.revive(w, i)
	n.m = md.cfg.mk(md.b.params(names[i]))
	e := serve.Start{Disk: n.disk, Token: token(i, n.proc), TokenGone: true, SynapseRunning: w.running(i)}
	if n.tokOn && tokFail {
		e.TokenGone, e.TokenBoot, e.SynapseRunning = false, serve.Boot{ID: n.tokBootID, Up: time.Duration(n.tokBootUp) * unit}, true
		t.logf("the token's delete FAILS")
	} else {
		n.tokOn = false
	}
	n.sawUp = e.SynapseRunning
	t.step(e)
}

// tokenValid: a start on node i would bring Synapse up now: the gate in
// Synapse's container (deploy/compose/synapse-start.sh) finds the token, in
// this boot, written at or before the uptime now, before its boot deadline
// and its wall-clock time.
func (md *model) tokenValid(w *world, i int) bool {
	n := &w.n[i]
	c := w.clock(i)
	up := int(c.Boot.Up / unit)
	return n.tokOn && n.tokBootID == c.Boot.ID && up >= n.tokWritten && up < n.tokBootUp && c.Wall.Before(n.tokUntil)
}

// writeToken writes node i's start token, valid until until on its wall
// clock and bootUntil on its boot clock.
func (w *world) writeToken(i int, until time.Time, bootUntil serve.Boot) {
	n := &w.n[i]
	c := w.clock(i)
	n.tokOn, n.tokUntil = true, until
	n.tokBootID, n.tokWritten, n.tokBootUp = bootUntil.ID, int(c.Boot.Up/unit), int(bootUntil.Up/unit)
}

// restores: the search's faults include store restores, the only way a
// revision is reused; only then does the encoding carry the records writes
// were decided on (wreq.want, stray.want, wnode.lr), so other searches' keys
// are as before the store compared values.
func (md *model) restores() bool { return md.cfg.faults&(1<<fRestore) != 0 }

// commit applies a compare-and-swap in the store, and checks what the world
// says about it: epochs (S4), the danger a claim over an unreleased record
// leaves (D20), a release before the wait it owed ended (S3b).
//
// The store compares what the agent's transaction does (D34): a claim on
// revision 0 that there is no record; any other write the record's revision
// and its value, the exact record the write was decided on (want: for a
// claim the record of the machine's newest read, for a release the node's
// own record), so that a write decided on one record never lands on another
// that a restore gave the same revision. A claim also needs Patroni's lock.
// Without a restore revisions are never reused and the value never decides
// (labValueAsserts checks that). config.revOnly plants the revision-only
// compare (TestModelFindsMutations).
func (md *model) commit(w *world, node int, release bool, rec serve.Record, rev int64, want serve.Record) bool {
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
	if rev != 0 && !md.cfg.revOnly && st.rec != want {
		if !st.restored && labValueAsserts || labValueStrict {
			panic(fmt.Sprintf("value compare refused %s on rev %d (decided on %s, store %s; restored %v, T=%d)",
				recStr(rec), rev, recStr(want), recStr(st.rec), st.restored, w.T))
		}
		return false
	}
	if release {
		if w.T < w.danger[1-node] && w.viol == "" {
			w.viol = fmt.Sprintf("S3b: %s released its record at T=%d, before the wait it owed for %s's lease ended (T=%d)",
				names[node], w.T, names[1-node], w.danger[1-node])
		}
		// Its own release says its Synapse is down and no start of it in
		// doubt (S3 checks that): nothing of an older lease of it runs.
		w.danger[node] = 0
	} else {
		// Epochs only grow; the one exception is rule 5's claim over the
		// node's own record, which goes on at its epoch under a new nonce.
		reclaim := st.found && st.rec.Node == rec.Node && st.rec.Epoch == rec.Epoch && st.rec.Nonce != rec.Nonce
		if (rec.Epoch < st.maxEpoch || rec.Epoch == st.maxEpoch && !reclaim) && w.viol == "" {
			if st.restored {
				w.tags = append(w.tags, "S4-after-restore")
			} else {
				w.viol = fmt.Sprintf("S4: claim %s committed at epoch %d, not above %d", recStr(rec), rec.Epoch, st.maxEpoch)
			}
		}
		st.maxEpoch = max(st.maxEpoch, rec.Epoch)
		if st.found && st.rec.Node != names[node] && !st.rec.Released && !st.undone {
			o := nodeIndex(st.rec.Node)
			w.danger[o] = max(w.danger[o], w.T+md.W())
		}
	}
	st.sinceRestore = true
	st.hasPrev, st.prevFound, st.prevRec, st.prevRev, st.prevUndone = true, st.found, st.rec, st.rev, st.undone
	st.undone = false
	st.found, st.rec, st.rev = true, rec, st.next
	st.next++
	w.tags = append(w.tags, names[node]+":commit")
	return true
}

// --- obligations: what must happen before time advances ---------------------------

func (md *model) guardNeeded(w *world, i int, now serve.Clock) bool {
	n := &w.n[i]
	return n.m.NeedStop(now) && !n.guarded && (n.stop == nil || n.stop.proc != n.proc)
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
		if n.deliverable(it, w.T) {
			return true
		}
	}
	now := w.clock(i)
	return md.guardNeeded(w, i, now) || md.startNeeded(w, i, now) || md.cancelNeeded(w, i, now)
}

// deliverable: it is due and, if it is the tick's, its turn.
func (n *wnode) deliverable(it item, T int) bool {
	return it.due <= T && (!it.tick || it.kind == n.tick)
}

// ownGlobal: a transition that is not node i's agent's own is enabled and
// touches what i's agent touches.
func (md *model) ownGlobal(w *world, i int) bool {
	n := &w.n[i]
	if !n.alive || w.live(i) && !n.polled || len(n.reads) > 0 || n.write != nil && !n.write.evald {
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
		if w.live(i) && n.tick == 'r' && !slices.ContainsFunc(n.reads, func(r rreq) bool { return r.tick }) &&
			!slices.ContainsFunc(n.inbox, func(it item) bool { return it.tick && it.kind == 'r' }) {
			panic("model: a tick waits for a read that is not out")
		}
		if !n.alive && w.T >= n.deadSince+md.b.Rmax {
			return false
		}
		if len(n.reads) > 0 {
			return false
		}
		if x := n.write; x != nil && !x.evald && (!x.slow || w.T >= x.sent+md.b.Dw) {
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
	for i := range w.n {
		md.unitStart(w, i)
	}
	w.T++
	w.strays = slices.DeleteFunc(w.strays, func(s stray) bool { return w.T > s.sent+md.b.Dc })
	for i := range w.n {
		n := &w.n[i]
		n.polled, n.guarded = false, false
		n.late = slices.DeleteFunc(n.late, func(l elate) bool { return w.T > l.deadline })
		md.unitStart(w, i)
		if n.alive && (w.T == n.frozenTo || w.T == n.suspTo) && w.live(i) {
			md.revive(w, i)
		}
		if w.danger[i] <= w.T {
			w.danger[i] = 0
		}
		if n.erasedTo <= w.T {
			n.erasedTo = 0
		}
	}
}
