package serve

import (
	"strings"
	"testing"
	"time"
)

// traceParams are the model checker's scaled bounds (model_world_test.go,
// one unit a second): L 7, slack 1, stop budget 2, start margin 1, Fresh 1,
// token margin 1, persist every 2.
func traceParams(node string) Params {
	return Params{Node: node, Lease: 7 * time.Second, Slack: time.Second, StopBudget: 2 * time.Second,
		StartMargin: time.Second, Fresh: time.Second, TokenMargin: time.Second, PersistEvery: 2 * time.Second}
}

// tnode is one machine on the model's clocks: at real time T (seconds) its
// monotonic clock reads 1000+T, its wall clock base+T+wallOff, its boot
// clock 5000+T in boot "<node>-boot1".
type tnode struct {
	t       *testing.T
	name    string
	s       State
	wallOff int
}

var traceBase = time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)

func newTnode(t *testing.T, name string) *tnode {
	return &tnode{t: t, name: name, s: New(traceParams(name))}
}

func (n *tnode) at(T int) Clock {
	return Clock{Mono: time.Duration(1000+T) * time.Second, Wall: traceBase.Add(time.Duration(T+n.wallOff) * time.Second),
		Boot: Boot{ID: n.name + "-boot1", Up: time.Duration(5000+T) * time.Second}}
}

func (n *tnode) step(T int, e Event) []Action {
	n.t.Helper()
	var acts []Action
	n.s, acts = Step(n.s, n.at(T), e)
	for _, a := range acts {
		if d, ok := a.(DeleteToken); ok {
			n.s, _ = Step(n.s, n.at(T), TokenDeleted{Gen: d.Gen, OK: true})
		}
	}
	return acts
}

func (n *tnode) read(T int, at Clock, rec *Record, rev int64, lock string) []Action {
	rd := Read{At: at, OK: true, Rev: rev, Lock: lock}
	if rec != nil {
		rd.Found, rd.Valid, rd.Rec = true, true, *rec
	}
	return n.step(T, rd)
}

func (n *tnode) answers(T int, yes bool) []Action {
	a := No
	if yes {
		a = Yes
	}
	acts := n.step(T, Patroni{Answer: a, At: n.at(T)})
	return append(acts, n.step(T, Postgres{Answer: a, At: n.at(T)})...)
}

// claim takes the claim among acts through to its acknowledgement at rev.
func (n *tnode) claim(T int, acts []Action, rev int64) Claim {
	n.t.Helper()
	c, ok := find[Claim](acts)
	if !ok {
		n.t.Fatalf("T=%d %s: no claim in %v (%s)", T, n.name, acts, n.s.WhyNot(n.at(T)))
	}
	n.step(T, Wrote{Op: c.Op, Result: Acked, Rev: rev})
	return c
}

// TestTraceWallStepStoreRestore is the pair sweep's trace wall-step +
// store-restore (split a, wall step first, lock move after one fault; serve.go
// 0963a334; .notes/model-sweep/trace-wall-step+store-restore-*.txt), event by
// event on two machines, with variants that settle what each step does.
//
// What it shows (the verdict on that trace): the machine's start decision
// applies the wall-clock rule of the lease (refused when the read that would
// renew the lease is lost or began before the step); the guard's stop at T=1
// and the grant at T=2 are under two different leases, the claim's (ended on
// the stepped wall clock) and the one renewed by the read a's poll sent after
// the step, which showed a's record before the store was restored; and the
// two Synapses overlap only because the restore erased a's record, so that b,
// which has never known a record, claimed over "no record" without a wait
// (rule 3, a new cluster). Without the restore b waits W and a's lease ends
// first. That is the documented limit of a live store restore (D24), not a
// disagreement between the guard and the start decision.
func TestTraceWallStepStoreRestore(t *testing.T) {
	type renewal int
	const (
		afterStep  renewal = iota // the read a's poll sent after the step (the trace)
		lost                      // that read fails
		beforeStep                // the read began before the step
	)
	for _, tc := range []struct {
		name    string
		restore bool
		renewal renewal
		// aStarts: a is granted a start at T=2; bServes: b may run at T=2.
		aStarts, bServes bool
		aWhy             string
	}{
		{name: "as in the trace", restore: true, renewal: afterStep, aStarts: true, bServes: true},
		{name: "no restore: b waits W", restore: false, renewal: afterStep, aStarts: true, bServes: false},
		{name: "the renewing read is lost", restore: true, renewal: lost, bServes: true,
			aWhy: "the wall clock is 9s past"},
		{name: "the renewing read began before the step", restore: true, renewal: beforeStep, bServes: true,
			aWhy: "the wall clock is 8s past"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := newTnode(t, "a"), newTnode(t, "b")
			// T=0: no record, Patroni's lock on a. b looks first.
			b.step(0, Start{Token: "b1", TokenGone: true})
			b.step(0, Tick{})
			b.read(0, b.at(0), nil, 0, "a")
			b.answers(0, false)
			b.step(0, Synapse{Seq: b.s.StartSeq()})
			a.step(0, Start{Token: "a1", TokenGone: true})
			a.step(0, Tick{})
			a.read(0, a.at(0), nil, 0, "a")
			ac := a.claim(0, a.answers(0, true), 1)
			a.step(0, Synapse{Seq: a.s.StartSeq()})
			if !a.s.MayRun(a.at(0)) {
				t.Fatalf("a may not run after its first claim: %s", a.s.WhyNot(a.at(0)))
			}
			g, ok := find[AllowStart](a.step(0, StartRequest{}))
			if !ok || g.NotAfter != traceBase.Add(5*time.Second) || g.BootUntil.Up != 5005*time.Second {
				t.Fatalf("a's first grant %+v (%v)", g, a.s.WhyNot(a.at(0)))
			}

			// T=1: a's wall clock steps +7 at its poll. The claim's lease
			// (confirmed at T=0, wall base+0) has ended on the wall clock: the
			// guard stops Synapse, and no start would be granted on it.
			pre := a.at(1)
			a.wallOff = 7
			a.step(1, Tick{})
			if !a.s.NeedStop(a.at(1)) || !strings.Contains(a.s.WhyNot(a.at(1)), "the wall clock is 8s past") {
				t.Fatalf("T=1 after the step: NeedStop %v, %q", a.s.NeedStop(a.at(1)), a.s.WhyNot(a.at(1)))
			}
			switch tc.renewal {
			case afterStep:
				a.read(1, a.at(1), &ac.Record, 1, "a")
			case beforeStep:
				a.read(1, pre, &ac.Record, 1, "a")
			case lost:
				a.step(1, Read{At: a.at(1)})
			}
			a.answers(1, true)
			a.step(1, Synapse{Seq: a.s.StartSeq()})
			a.step(1, StartResult{Op: g.Op, Started: true})
			if got := a.s.MayRun(a.at(1)); got != (tc.renewal == afterStep) {
				t.Fatalf("T=1: a MayRun %v (%s)", got, a.s.WhyNot(a.at(1)))
			}

			// Patroni's lock moves to b; the store is restored to "no record"
			// (or not), and b reads and claims.
			b.step(1, Tick{})
			var bc Claim
			if tc.restore {
				b.read(1, b.at(1), nil, 0, "b")
				bc = b.claim(1, b.answers(1, true), 1)
			} else {
				b.read(1, b.at(1), &ac.Record, 1, "b")
				bc = b.claim(1, b.answers(1, true), 2)
			}
			b.step(1, Synapse{Seq: b.s.StartSeq()})
			_, bGrant := find[AllowStart](b.step(1, StartRequest{}))
			if bGrant != tc.restore || b.s.MayRun(b.at(1)) != tc.restore {
				t.Fatalf("T=1: b granted %v, MayRun %v (%s)", bGrant, b.s.MayRun(b.at(1)), b.s.WhyNot(b.at(1)))
			}
			if bc.Record.Epoch != 1+btoi(!tc.restore) {
				t.Fatalf("b's claim %+v", bc)
			}

			// T=2: a's stop is done; a asks to start again.
			a.step(2, Stopped{Seq: 1})
			acts := a.step(2, StartRequest{})
			g2, granted := find[AllowStart](acts)
			if granted != tc.aStarts {
				t.Fatalf("T=2: a granted %v, want %v: %v (%s)", granted, tc.aStarts, acts, a.s.WhyNot(a.at(2)))
			}
			if !granted {
				r, _ := find[RefuseStart](acts)
				if !strings.Contains(r.Why, tc.aWhy) {
					t.Fatalf("T=2: a refused with %q, want %q", r.Why, tc.aWhy)
				}
			} else {
				// Under the lease renewed at T=1 (mono 1001, wall base+8,
				// boot 5001): its stop is at T=6 on every clock.
				if g2.Until != 1006*time.Second || g2.NotAfter != traceBase.Add(13*time.Second) || g2.BootUntil.Up != 5006*time.Second {
					t.Fatalf("T=2: a's grant %+v", g2)
				}
			}
			if got := b.s.MayRun(b.at(2)); got != tc.bServes {
				t.Fatalf("T=2: b MayRun %v, want %v (%s)", got, tc.bServes, b.s.WhyNot(b.at(2)))
			}
			if !tc.restore {
				// b's wait (W = 8 from its acknowledgement at T=1) outlasts a's
				// lease, which no read after T=1 can renew (the record is b's).
				for T := 2; T < 9; T++ {
					if b.s.MayRun(b.at(T)) {
						t.Fatalf("T=%d: b may run during its wait", T)
					}
				}
				if a.s.MayRun(a.at(6)) {
					t.Fatalf("T=6: a may still run")
				}
			}
		})
	}
}

func btoi(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

// The lease on every clock: the guard (NeedStop), MayRun, MayStart and a
// grant's start token judge one lease the same way, whatever the clocks do
// after its confirmation. A grant's token, and its cancel time, end where the
// lease stops on the clock that ends it first. Before the boot clock was
// part of the lease, a suspend (the monotonic clock stands still) followed
// by a backward wall step left the lease running on both clocks the machine
// looked at, and a start was granted with a token whose boot deadline lay
// past the lease's real end: the token's own boot check could not catch it,
// since its deadline came from the same lease.
func TestLeaseOnEveryClock(t *testing.T) {
	life := params.Lease - params.StopBudget // 12 s
	for _, tc := range []struct {
		name             string
		mono, wall, boot time.Duration // how far each clock moved since the confirmation
		bootID           string        // "" keeps the confirmation's boot
		noBoot           bool          // the boot clock cannot be read now
		run, start       bool
		why              string
	}{
		{name: "every clock moves alike", mono: 2 * time.Second, wall: 2 * time.Second, boot: 2 * time.Second, run: true, start: true},
		{name: "the wall clock steps forward past the lease", mono: 2 * time.Second, wall: life, boot: 2 * time.Second,
			why: "the wall clock is"},
		{name: "the wall clock steps back", mono: 2 * time.Second, wall: -time.Hour, boot: 2 * time.Second, run: true, start: true},
		{name: "a suspend past the lease", mono: 0, wall: time.Hour, boot: time.Hour, why: "the wall clock is"},
		{name: "a suspend past the lease, then a backward wall step", mono: 0, wall: 2 * time.Second, boot: time.Hour,
			why: "the boot clock (which counts suspend) is 1h0m0s past"},
		{name: "a suspend to just past the lease, then a backward wall step", mono: 3 * time.Second, wall: 3 * time.Second, boot: life,
			why: "the boot clock"},
		{name: "a suspend within the lease, then a backward wall step", mono: time.Second, wall: -5 * time.Second, boot: 4 * time.Second,
			run: true, start: true},
		{name: "a suspend that leaves less than the start margin", mono: time.Second, wall: time.Second, boot: life - 500*time.Millisecond,
			run: true, why: "would end within"},
		{name: "the boot clock reads another boot", mono: time.Second, wall: time.Second, boot: time.Second, bootID: "boot2",
			why: "another boot"},
		{name: "the boot clock cannot be read", mono: 2 * time.Second, wall: 2 * time.Second, noBoot: true, run: true,
			why: "the boot clock cannot be read"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.start(Persisted{}, false)
			c := r.claimed(nil, 0, 1)
			r.started() // Synapse runs: not confirmed down
			r.adv(time.Second)
			r.read(&c.Record, 1, "a") // confirmed now
			conf := r.now
			r.now.Mono += tc.mono
			r.now.Wall = r.now.Wall.Add(tc.wall)
			r.now.Boot.Up += tc.boot
			if tc.bootID != "" {
				r.now.Boot.ID = tc.bootID
			}
			if tc.noBoot {
				r.now.Boot = Boot{}
			}
			r.yes()
			r.writable()
			if got := r.s.MayRun(r.now); got != tc.run {
				t.Fatalf("MayRun %v, want %v (%s)", got, tc.run, r.s.WhyNot(r.now))
			}
			if !tc.run && (!r.s.NeedStop(r.now) || !strings.Contains(r.s.WhyNot(r.now), tc.why)) {
				t.Fatalf("NeedStop %v, %q; want a stop, %q", r.s.NeedStop(r.now), r.s.WhyNot(r.now), tc.why)
			}
			if got := r.s.MayStart(r.now); got != (tc.start && tc.run) {
				t.Fatalf("MayStart %v (%s)", got, r.s.WhyNot(r.now))
			}
			acts := r.step(StartRequest{})
			g, granted := find[AllowStart](acts)
			if granted != tc.start {
				t.Fatalf("granted %v, want %v: %v", granted, tc.start, acts)
			}
			if !granted {
				if rs, _ := find[RefuseStart](acts); !strings.Contains(rs.Why, tc.why) {
					t.Fatalf("refused with %q, want %q", rs.Why, tc.why)
				}
				return
			}
			// What is left of the lease, on the clock that ends it first.
			left := min(conf.Mono+life-r.now.Mono, conf.Wall.Add(life).Sub(r.now.Wall), conf.Boot.Up+life-r.now.Boot.Up)
			if g.Until != r.now.Mono+left || !g.NotAfter.Equal(r.now.Wall.Add(left)) || g.BootUntil != (Boot{ID: "boot", Up: r.now.Boot.Up + left}) {
				t.Fatalf("grant %+v; want %s left on every clock", g, left)
			}
			if st := r.s.Status(r.now); st.StopIn != left {
				t.Fatalf("status says the stop is in %s, want %s", st.StopIn, left)
			}
			// The guard stops at the same point.
			r.step(StartResult{Op: g.Op, Started: true})
			r.adv(left - time.Millisecond)
			if r.s.NeedStop(r.now) {
				t.Fatalf("a stop %s before the lease's end: %s", time.Millisecond, r.s.WhyNot(r.now))
			}
			r.adv(time.Millisecond)
			if !r.s.NeedStop(r.now) {
				t.Fatal("no stop at the lease's end")
			}
		})
	}
}

// Rule 5's kept lease ends on the boot clock too: a suspend and a backward
// wall step after the restart do not lengthen it.
func TestKeptLeaseEndsOnTheBootClock(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.started()
	d := r.s.Disk()
	r.adv(2 * time.Second)
	r.now.Mono = 0
	r.s = New(params)
	if has[StopSynapse](r.step(Start{Disk: d, Token: "p2", SynapseRunning: true})) {
		t.Fatal("stopped a Synapse under a recent lease")
	}
	r.mustRun(true)
	// A suspend of a lease, then the wall clock steps back as far.
	r.now.Boot.Up += params.Lease
	if r.s.MayRun(r.now) || !r.s.NeedStop(r.now) || !strings.Contains(r.s.WhyNot(r.now), "boot clock") {
		t.Fatalf("the kept lease runs on after a suspend: MayRun %v (%s)", r.s.MayRun(r.now), r.s.WhyNot(r.now))
	}
}

// MayStart answers what a StartRequest would: no start while the token of an
// earlier start is being deleted, nor without a reading of the boot clock
// (both were refused by the request while MayStart said yes).
func TestMayStartIsTheStartRequest(t *testing.T) {
	r := newRig(t)
	r.keepTokens = true
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.yes()
	r.writable()
	a, ok := find[AllowStart](r.step(StartRequest{}))
	if !ok {
		t.Fatalf("start refused: %v", r.acts)
	}
	r.step(StartResult{Op: a.Op}) // failed: its token is deleted
	d, ok := take[DeleteToken](r)
	if !ok || !r.s.MayRun(r.now) {
		t.Fatalf("delete asked %v, MayRun %v (%s)", ok, r.s.MayRun(r.now), r.s.WhyNot(r.now))
	}
	if r.s.MayStart(r.now) {
		t.Fatal("MayStart while the earlier start's token is being deleted")
	}
	if rs, ok := find[RefuseStart](r.step(StartRequest{})); !ok || !strings.Contains(rs.Why, "being deleted") {
		t.Fatalf("start request while the token is being deleted: %v", r.acts)
	}
	r.step(TokenDeleted{Gen: d.Gen, OK: true})
	if !r.s.MayStart(r.now) {
		t.Fatalf("no start once the token is gone: %s", r.s.WhyNot(r.now))
	}
	noBoot := r.now
	noBoot.Boot = Boot{}
	if r.s.MayStart(noBoot) {
		t.Fatal("MayStart without a reading of the boot clock")
	}
}
