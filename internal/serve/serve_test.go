package serve

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

var params = Params{Node: "a", Lease: 15 * time.Second, Slack: 2 * time.Second, StopBudget: 3 * time.Second,
	StartMargin: time.Second, Fresh: 3 * time.Second, TokenMargin: time.Second, PersistEvery: 5 * time.Second}

// rig drives one machine with a clock. acts are the last step's actions,
// all every action since the last take. Like the agent, it deletes the start
// token at a process start (Start.TokenGone) and answers every DeleteToken
// as done, unless rawStart or keepTokens is set.
type rig struct {
	t                    *testing.T
	s                    State
	now                  Clock
	acts                 []Action
	all                  []Action
	rawStart, keepTokens bool
}

func newRig(t *testing.T) *rig {
	t.Helper()
	return &rig{t: t, s: New(params), now: Clock{Wall: time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC), Boot: Boot{ID: "boot", Up: time.Hour}}}
}

func (r *rig) adv(d time.Duration) {
	r.now.Mono += d
	r.now.Wall = r.now.Wall.Add(d)
	r.now.Boot.Up += d
}

func (r *rig) step(e Event) []Action {
	r.t.Helper()
	if st, ok := e.(Start); ok && !r.rawStart {
		st.TokenGone = true
		e = st
	}
	r.s, r.acts = Step(r.s, r.now, e)
	r.all = append(r.all, r.acts...)
	if !r.keepTokens {
		for _, a := range r.acts {
			if d, ok := a.(DeleteToken); ok {
				var more []Action
				r.s, more = Step(r.s, r.now, TokenDeleted{Gen: d.Gen, OK: true})
				r.acts = append(r.acts, more...)
				r.all = append(r.all, more...)
			}
		}
	}
	return r.acts
}

// take removes and returns the first action of type T since the last take.
func take[T Action](r *rig) (T, bool) {
	for i, a := range r.all {
		if v, ok := a.(T); ok {
			r.all = append(r.all[:i:i], r.all[i+1:]...)
			return v, true
		}
	}
	var zero T
	return zero, false
}

func (r *rig) start(d Persisted, running bool) []Action {
	return r.step(Start{Disk: d, Token: "p1", SynapseRunning: running})
}

func (r *rig) read(rec *Record, rev int64, lock string) []Action {
	rd := Read{At: r.now, OK: true, Rev: rev, Lock: lock}
	if rec != nil {
		rd.Found, rd.Valid, rd.Rec = true, true, *rec
	}
	return r.step(rd)
}

func (r *rig) yes() []Action { return r.step(Patroni{Answer: Yes, At: r.now}) }

func (r *rig) writable() []Action { return r.step(Postgres{Answer: Yes, At: r.now}) }

func find[T Action](acts []Action) (T, bool) {
	for _, a := range acts {
		if v, ok := a.(T); ok {
			return v, true
		}
	}
	var zero T
	return zero, false
}

func has[T Action](acts []Action) bool { _, ok := find[T](acts); return ok }

// claimed takes a claim through to its acknowledgement at rev.
func (r *rig) claimed(rec *Record, rev, newRev int64) Claim {
	r.t.Helper()
	r.yes()
	r.read(rec, rev, "a")
	c, ok := take[Claim](r)
	if !ok {
		r.t.Fatalf("no claim: %v (%s)", r.all, r.s.WhyNot(r.now))
	}
	r.step(Wrote{Op: c.Op, Result: Acked, Rev: newRev})
	return c
}

func (r *rig) mustRun(want bool) {
	r.t.Helper()
	if got := r.s.MayRun(r.now); got != want {
		r.t.Fatalf("MayRun = %v, want %v (%s)", got, want, r.s.WhyNot(r.now))
	}
}

func (r *rig) started() StartResult {
	r.t.Helper()
	r.yes()
	r.writable()
	a, ok := find[AllowStart](r.step(StartRequest{}))
	if !ok {
		r.t.Fatalf("start refused: %v", r.acts)
	}
	r.step(StartResult{Op: a.Op, Started: true})
	return StartResult{Op: a.Op}
}

// A first claim over no record in a new cluster needs no wait; its lease
// counts from the claim's send and is renewed by reads that show it.
func TestFirstClaimServesAndRenews(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	if c.Rev != 0 || c.Record.Epoch != 1 || c.Record.Node != "a" || !strings.HasPrefix(c.Record.Nonce, "p1.") {
		t.Fatalf("claim %+v", c)
	}
	r.mustRun(true)
	r.started()
	for i := 0; i < 30; i++ {
		r.adv(time.Second)
		r.read(&c.Record, 1, "a")
		r.mustRun(true)
	}
	// No more reads: the lease ends at confirmation + L - budget.
	r.adv(params.Lease - params.StopBudget - time.Millisecond)
	r.mustRun(true)
	r.adv(time.Millisecond)
	r.mustRun(false)
	if !r.s.NeedStop(r.now) {
		t.Fatal("no stop at the end of the lease")
	}
}

// Rule 3: a claim over another node's unreleased record waits W from its
// acknowledgement; over a released one it does not.
func TestClaimWaits(t *testing.T) {
	for _, tc := range []struct {
		name string
		rec  Record
		wait bool
	}{
		{"unreleased", Record{Node: "b", Epoch: 4, Nonce: "q.1"}, true},
		{"released", Record{Node: "b", Epoch: 4, Released: true, Nonce: "q.1"}, false},
		{"own record of an earlier process", Record{Node: "a", Epoch: 4, Nonce: "p0.3"}, true},
		{"own released record of an earlier process", Record{Node: "a", Epoch: 4, Released: true, Nonce: "p0.3"}, false},
		{"a record without a nonce", Record{Node: "a", Epoch: 4}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.start(Persisted{}, false)
			c := r.claimed(&tc.rec, 7, 8)
			if c.Record.Epoch != 5 {
				t.Fatalf("epoch %d", c.Record.Epoch)
			}
			if !tc.wait {
				r.mustRun(true)
				return
			}
			r.mustRun(false)
			for i := 0; i < 16; i++ {
				r.adv(time.Second)
				r.read(&c.Record, 8, "a")
				r.mustRun(false)
			}
			r.adv(time.Second)
			r.read(&c.Record, 8, "a")
			r.mustRun(true)
		})
	}
}

// A missing record owes a wait once this node knows a record existed.
func TestMissingRecord(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{Version: Version, Known: true, Highest: 9}, false)
	c := r.claimed(nil, 0, 1)
	if c.Record.Epoch != 10 {
		t.Fatalf("epoch %d, want above the floor 9", c.Record.Epoch)
	}
	r.mustRun(false)
	if w := r.s.Status(r.now).WaitLeft; w != params.Wait() {
		t.Fatalf("wait %s", w)
	}
}

// Rule 2 and 3: a claim whose answer was lost is in doubt; the read that
// finds its nonce confirms it, and its wait counts from that read.
func TestClaimInDoubtLands(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	b := Record{Node: "b", Epoch: 4, Nonce: "q.1"}
	r.yes()
	c, _ := find[Claim](r.read(&b, 7, "a"))
	if !has[ReadStore](r.step(Wrote{Op: c.Op, Result: InDoubt})) {
		t.Fatal("no read after a lost answer")
	}
	r.mustRun(false)
	r.adv(3 * time.Second)
	r.read(&c.Record, 8, "a")
	r.mustRun(false)
	if w := r.s.Status(r.now).WaitLeft; w != params.Wait() {
		t.Fatalf("wait %s, want a full one from the read that found the nonce", w)
	}
}

// Rule 2: a claim in doubt that a read does not show is not served under;
// a new claim on the same revision settles which lands, and a late landing
// of the first is still recognised as this process's.
func TestClaimInDoubtThenAnother(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	b := Record{Node: "b", Epoch: 4, Released: true, Nonce: "q.1"}
	r.yes()
	c1, _ := find[Claim](r.read(&b, 7, "a"))
	r.step(Wrote{Op: c1.Op, Result: InDoubt})
	r.adv(time.Second)
	r.yes()
	c2, ok := find[Claim](r.read(&b, 7, "a"))
	if !ok || c2.Record.Nonce == c1.Record.Nonce || c2.Rev != 7 {
		t.Fatalf("second claim %+v", c2)
	}
	r.step(Wrote{Op: c2.Op, Result: Rejected}) // the first landed meanwhile
	r.read(&c1.Record, 8, "a")
	r.mustRun(true)
	if st := r.s.Status(r.now); st.Rec.Nonce != c1.Record.Nonce || st.WritesInDoubt != 0 {
		t.Fatalf("status %+v", st)
	}
}

// A write in doubt whose compared revision has moved can never land.
func TestDoubtDroppedWhenTheRevisionMoves(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	b := Record{Node: "b", Epoch: 4, Nonce: "q.1"}
	r.yes()
	c, _ := find[Claim](r.read(&b, 7, "a"))
	r.step(Wrote{Op: c.Op, Result: InDoubt})
	b2 := Record{Node: "b", Epoch: 5, Nonce: "q.2"}
	r.read(&b2, 9, "b")
	if st := r.s.Status(r.now); st.WritesInDoubt != 0 || st.Serving {
		t.Fatalf("status %+v", st)
	}
}

// F2 by construction: a release whose answer was lost is never followed by
// serving under that record; serving again takes a claim, and the late
// release either fails or makes the claim fail.
func TestReleaseInDoubtNeverServedUnder(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.started()
	r.step(Patroni{Answer: No, Why: "restarting"})
	r.mustRun(false)
	r.step(Stopped{Seq: r.s.StartSeq()})
	rel, ok := take[Release](r)
	if !ok || rel.Rev != 1 || !rel.Record.Released || rel.Record.Nonce != c.Record.Nonce {
		t.Fatalf("release %+v, %v", rel, r.all)
	}
	r.step(Wrote{Op: rel.Op, Result: InDoubt})
	// Patroni says yes; the read does not show the release yet.
	r.adv(time.Second)
	r.yes()
	r.read(&c.Record, 1, "a")
	r.mustRun(false)
	c2, ok := take[Claim](r)
	if !ok || c2.Rev != 1 {
		t.Fatalf("no claim over the record whose release is in doubt: %v", r.all)
	}
	// Own record of this process, its wait over: nothing owed.
	r.step(Wrote{Op: c2.Op, Result: Acked, Rev: 2})
	r.mustRun(true)
	// Had the release landed first, the claim fails and a read shows it.
	r2 := newRig(t)
	r2.start(Persisted{}, false)
	c = r2.claimed(nil, 0, 1)
	r2.step(Patroni{Answer: No})
	r2.step(Stopped{Seq: r2.s.StartSeq()})
	rel, _ = take[Release](r2)
	r2.step(Wrote{Op: rel.Op, Result: InDoubt})
	r2.yes()
	r2.read(&c.Record, 1, "a")
	c2, _ = take[Claim](r2)
	r2.step(Wrote{Op: c2.Op, Result: Rejected})
	if has[Claim](r2.acts) {
		t.Fatal("wrote again without reading first")
	}
	relRec := c.Record
	relRec.Released = true
	r2.read(&relRec, 2, "a")
	c3, ok := take[Claim](r2)
	if !ok {
		t.Fatalf("no claim over its own released record: %v", r2.all)
	}
	r2.step(Wrote{Op: c3.Op, Result: Acked, Rev: 3})
	r2.mustRun(true)
}

// Rule 4: no release while Synapse is not confirmed stopped, a start is in
// flight or in doubt, or the record's wait runs.
func TestReleaseConditions(t *testing.T) {
	t.Run("not confirmed stopped", func(t *testing.T) {
		r := newRig(t)
		r.start(Persisted{}, false)
		r.claimed(nil, 0, 1)
		r.started()
		r.all = nil
		r.step(Patroni{Answer: No})
		seq := r.s.StartSeq()
		r.step(Synapse{Running: false, Seq: seq - 1}) // begun before the last start
		r.step(Tick{})
		if _, ok := take[Release](r); ok {
			t.Fatal("released while Synapse may run")
		}
		if !has[Release](r.step(Synapse{Running: false, Seq: seq})) {
			t.Fatal("no release once confirmed stopped")
		}
	})
	t.Run("start in doubt", func(t *testing.T) {
		r := newRig(t)
		r.keepTokens = true
		r.start(Persisted{}, false)
		r.claimed(nil, 0, 1)
		r.yes()
		r.writable()
		a, _ := find[AllowStart](r.step(StartRequest{}))
		r.all = nil
		r.step(Patroni{Answer: No})
		if _, ok := take[DeleteToken](r); ok {
			t.Fatal("the token is deleted while its start is in flight (it may not be written yet)")
		}
		r.step(Stopped{Seq: r.s.StartSeq()}) // a stop during the start: does not count
		r.step(StartResult{Op: a.Op, Started: false})
		d, ok := take[DeleteToken](r)
		if !ok {
			t.Fatal("the failed start's token is not deleted")
		}
		r.step(Stopped{Seq: r.s.StartSeq()})
		if !r.s.NeedStop(r.now) {
			t.Fatal("a failed start in doubt is not stopped again")
		}
		if _, ok := take[Release](r); ok {
			t.Fatal("released while the failed start's token may exist")
		}
		// The delete fails: tried again a second later; still in doubt.
		r.step(TokenDeleted{Gen: d.Gen})
		r.step(Tick{})
		if _, ok := take[DeleteToken](r); ok {
			t.Fatal("a failed delete is tried again at once")
		}
		r.adv(time.Second)
		d, ok = find[DeleteToken](r.step(Tick{}))
		if !ok || !r.s.InDoubt(r.now) {
			t.Fatalf("no second delete, or not in doubt: %v", r.acts)
		}
		// Confirmed gone: the stops made while it existed do not count.
		r.step(TokenDeleted{Gen: d.Gen, OK: true})
		if _, ok := take[Release](r); ok {
			t.Fatal("released on a stop made while the token existed")
		}
		if r.s.InDoubt(r.now) || !r.s.NeedStop(r.now) {
			t.Fatal("still in doubt, or not stopped again, once the token is gone")
		}
		if !has[Release](r.step(Stopped{Seq: r.s.StartSeq()})) {
			t.Fatal("no release after a stop begun after the token was gone")
		}
	})
	t.Run("wait not over", func(t *testing.T) {
		r := newRig(t)
		r.start(Persisted{}, false)
		r.claimed(&Record{Node: "b", Epoch: 1, Nonce: "q.1"}, 3, 4)
		r.all = nil
		r.step(GiveUp{Why: "switchover", HoldUntil: r.now.Mono + time.Minute})
		r.step(Tick{})
		if _, ok := take[Release](r); ok {
			t.Fatal("released during the wait")
		}
		r.adv(params.Wait())
		if !has[Release](r.step(Tick{})) {
			t.Fatal("no release after the wait")
		}
	})
}

// A planned switchover: give up, stop, release; no claim during the hold;
// after a refusal (Resume) the node claims over its released record without
// a wait.
func TestSwitchoverAndResume(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.started()
	acts := r.step(GiveUp{Why: "switchover to b", HoldUntil: r.now.Mono + time.Minute})
	if !has[StopSynapse](acts) || r.s.MayRun(r.now) {
		t.Fatalf("give-up: %v", acts)
	}
	rel, ok := find[Release](r.step(Stopped{Seq: r.s.StartSeq()}))
	if !ok {
		t.Fatalf("no release: %v", r.acts)
	}
	r.step(Wrote{Op: rel.Op, Result: Acked, Rev: 2})
	r.yes()
	relRec := c.Record
	relRec.Released = true
	r.all = nil
	r.read(&relRec, 2, "a")
	if _, ok := take[Claim](r); ok {
		t.Fatal("claimed during the hold")
	}
	r.step(Resume{})
	c2, ok := take[Claim](r)
	if !ok || c2.Rev != 2 {
		t.Fatalf("no claim after resume: %v", r.all)
	}
	r.step(Wrote{Op: c2.Op, Result: Acked, Rev: 3})
	r.mustRun(true)
}

// F1 by construction: a "no" at any point of a claim leaves no state that
// stays down while Patroni says yes again.
func TestNoDuringClaimRecovers(t *testing.T) {
	for _, at := range []string{"in flight", "in doubt"} {
		t.Run(at, func(t *testing.T) {
			r := newRig(t)
			r.start(Persisted{}, false)
			r.yes()
			c, _ := find[Claim](r.read(nil, 0, "a"))
			if at == "in doubt" {
				r.step(Wrote{Op: c.Op, Result: InDoubt})
			}
			r.step(Patroni{Answer: No, Why: "a passing no"})
			if at == "in flight" {
				r.step(Wrote{Op: c.Op, Result: Acked, Rev: 1})
			}
			st := &store{rec: &c.Record, rev: 1, lock: "a"}
			for i := 0; i < 5 && !r.s.MayRun(r.now); i++ {
				r.adv(time.Second)
				r.yes()
				r.read(st.rec, st.rev, st.lock)
				pending := r.all
				r.all = nil
				st.serve(r, pending)
			}
			r.mustRun(true)
		})
	}
}

// The store's lock elsewhere, or with no holder, is an explicit no.
func TestLockElsewhereGivesUp(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.adv(time.Second)
	r.read(&c.Record, 1, "b")
	r.mustRun(false)
	if st := r.s.Status(r.now); st.Standing != "given up" {
		t.Fatalf("status %+v", st)
	}
}

// Another node's record replacing this node's: not served under any more.
func TestRecordReplaced(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.started()
	r.adv(time.Second)
	acts := r.read(&Record{Node: "b", Epoch: 2, Nonce: "q.1"}, 2, "a")
	r.mustRun(false)
	if !r.s.NeedStop(r.now) || r.s.Disk().Epoch != 0 {
		t.Fatalf("disk %+v, acts %v", r.s.Disk(), acts)
	}
}

// Rule 5: a Synapse running at start is kept on its persisted lease, and the
// record is claimed again without a wait when its revision is unchanged.
func TestStartKeepsARecentLease(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.started()
	d := r.s.Disk()
	if d.Epoch != 1 || d.Rev != 1 || d.Nonce != c.Record.Nonce || d.Confirmed.Boot.ID != "boot" {
		t.Fatalf("disk %+v", d)
	}
	r.adv(4 * time.Second)
	// A new process: its monotonic clock starts again.
	r.now.Mono = 0
	r.s = New(params)
	if has[StopSynapse](r.step(Start{Disk: d, Token: "p2", SynapseRunning: true})) {
		t.Fatal("stopped a Synapse under a recent lease")
	}
	r.mustRun(true)
	// Reads do not renew it.
	r.adv(time.Second)
	r.step(Read{At: r.now, OK: true, Found: true, Valid: true, Rec: c.Record, Rev: 1, Lock: "a"})
	if st := r.s.Status(r.now); st.ConfirmedAgo != 5*time.Second || !st.Kept {
		t.Fatalf("status %+v", st)
	}
	r.all = nil
	r.yes()
	r.read(&c.Record, 1, "a")
	c2, ok := take[Claim](r)
	if !ok || c2.Rev != 1 || !strings.HasPrefix(c2.Record.Nonce, "p2.") || c2.Record.Epoch != c.Record.Epoch {
		t.Fatalf("claim %+v %v", c2, r.all)
	}
	r.step(Wrote{Op: c2.Op, Result: Acked, Rev: 2})
	r.mustRun(true)
	if st := r.s.Status(r.now); st.WaitLeft != 0 || st.Kept {
		t.Fatalf("status %+v", st)
	}
}

// Rule 5's other cases: Synapse is stopped first.
func TestStartStopsOtherwise(t *testing.T) {
	base := func(t *testing.T) (*rig, Persisted) {
		r := newRig(t)
		r.start(Persisted{}, false)
		r.claimed(nil, 0, 1)
		r.started()
		return r, r.s.Disk()
	}
	for _, tc := range []struct {
		name   string
		change func(r *rig, d *Persisted)
	}{
		{"lease ran out", func(r *rig, d *Persisted) { r.adv(params.Lease) }},
		{"wall clock says the lease ran out", func(r *rig, d *Persisted) { r.now.Wall = r.now.Wall.Add(time.Hour) }},
		{"wall clock went back", func(r *rig, d *Persisted) { r.now.Wall = r.now.Wall.Add(-time.Hour) }},
		{"another boot", func(r *rig, d *Persisted) { r.now.Boot = Boot{ID: "boot2", Up: time.Second} }},
		{"no record held", func(r *rig, d *Persisted) { d.Epoch = 0 }},
		{"start in doubt", func(r *rig, d *Persisted) { d.StartInDoubt = true }},
		{"wait not over", func(r *rig, d *Persisted) { d.WaitUntil = stampOf(r.now.Mono+time.Minute, r.now) }},
		{"store lost", func(r *rig, d *Persisted) { d.Lost = "gone" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, d := base(t)
			r.adv(time.Second)
			tc.change(r, &d)
			r.now.Mono = 0
			r.s = New(params)
			if !has[StopSynapse](r.step(Start{Disk: d, Token: "p2", SynapseRunning: true})) {
				t.Fatalf("not stopped: %v", r.acts)
			}
			r.mustRun(false)
			if r.s.Disk().Epoch != 0 {
				t.Fatalf("the earlier record is still held on disk: %+v", r.s.Disk())
			}
		})
	}
}

// Rule 1 after a restart without a running Synapse: the node's own record of
// the earlier process is claimed over with a full wait.
func TestRestartClaimsAgainWithAWait(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	d := r.s.Disk()
	r.now.Mono = 0
	r.s = New(params)
	r.step(Start{Disk: d, Token: "p2"})
	c2 := r.claimed(&c.Record, 1, 2)
	if c2.Record.Epoch != 2 {
		t.Fatalf("epoch %d", c2.Record.Epoch)
	}
	r.mustRun(false)
}

// Rule 5 when the kept lease ends before the claim (Patroni does not answer
// yet): Synapse is to be stopped at the kept lease's end, nothing is claimed
// while it may still run, and once it is down the claim over the unchanged
// record keeps the epoch and owes no wait (this node's own record, which no
// other node replaced). The record is never released.
func TestKeptLeaseEndsBeforeTheClaim(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.started()
	d := r.s.Disk()
	r.adv(6 * time.Second)
	r.now.Mono = 0
	r.s = New(params)
	r.step(Start{Disk: d, Token: "p2", SynapseRunning: true})
	r.mustRun(true)
	// Reads show the kept record, but no yes from Patroni: no claim.
	for r.s.MayRun(r.now) {
		r.adv(500 * time.Millisecond)
		if has[Claim](r.read(&c.Record, 1, "a")) {
			t.Fatal("claimed without a yes from Patroni")
		}
	}
	if left := params.Lease - params.StopBudget - 6*time.Second; r.now.Mono < left-500*time.Millisecond || r.now.Mono > left+500*time.Millisecond {
		t.Fatalf("the kept lease ended %s after the start, want about %s", r.now.Mono, left)
	}
	if !r.s.NeedStop(r.now) {
		t.Fatal("no stop at the kept lease's end")
	}
	r.all = nil
	r.yes()
	r.read(&c.Record, 1, "a")
	if _, ok := take[Claim](r); ok {
		t.Fatal("claimed while the kept Synapse may still run")
	}
	if _, ok := take[Release](r); ok {
		t.Fatal("released a kept record")
	}
	r.step(Stopped{Seq: r.s.StartSeq()})
	c2, ok := take[Claim](r)
	if !ok || c2.Rev != 1 || c2.Record.Epoch != c.Record.Epoch || !strings.HasPrefix(c2.Record.Nonce, "p2.") {
		t.Fatalf("claim %+v %v", c2, r.all)
	}
	r.step(Wrote{Op: c2.Op, Result: Acked, Rev: 2})
	r.mustRun(true)
	if st := r.s.Status(r.now); st.WaitLeft != 0 || st.Kept {
		t.Fatalf("status %+v", st)
	}
	r.started()
}

// Found by the model check (TestModelScenarioLateStartAfterTheLastStop), as
// D33 has it: a start returns an error, and its token cannot be deleted, so
// a start the engine carries out late may bring Synapse up until the token's
// time. A "down" learnt while the token existed does not count after it: no
// release before a stop or an observation begun after it, and Synapse is to
// be stopped until then.
func TestLateStartAfterTheLastStop(t *testing.T) {
	r := newRig(t)
	r.keepTokens = true
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.yes()
	r.writable()
	a, ok := find[AllowStart](r.step(StartRequest{}))
	if !ok {
		t.Fatalf("start refused: %v", r.acts)
	}
	// The token allows a start until the lease's stop, on the wall and on
	// the boot clock.
	life := params.Lease - params.StopBudget
	if want := r.now.Wall.Add(life); !a.NotAfter.Equal(want) || a.Epoch != 1 || a.Nonce != c.Record.Nonce ||
		a.BootUntil != (Boot{ID: r.now.Boot.ID, Up: r.now.Boot.Up + life}) {
		t.Fatalf("token %v boot %+v epoch %d nonce %q, want until %v under %+v", a.NotAfter, a.BootUntil, a.Epoch, a.Nonce, want, c.Record)
	}
	r.step(StartResult{Op: a.Op, Started: false})
	failDeletes := func() {
		for {
			d, ok := take[DeleteToken](r)
			if !ok {
				return
			}
			r.step(TokenDeleted{Gen: d.Gen})
		}
	}
	failDeletes()
	// The lock leaves this node: the record is given up.
	r.adv(time.Second)
	r.read(&c.Record, 1, "")
	// The guard stops Synapse once a second while the token exists; every
	// delete fails.
	var seqBefore uint64
	for r.now.Wall.Before(a.NotAfter.Add(params.TokenMargin - time.Second)) {
		r.adv(time.Second)
		r.step(Tick{})
		failDeletes()
		if !r.s.NeedStop(r.now) {
			t.Fatalf("not to be stopped at %v while the token exists", r.now.Mono)
		}
		seqBefore = r.s.StartSeq()
		r.step(Stopped{Seq: seqBefore})
		if _, ok := take[Release](r); ok {
			t.Fatalf("released at %v while the token exists", r.now.Mono)
		}
	}
	// The engine carried the start out after the last stop, before the
	// token's time: Synapse runs. The tick's first event after it is a read.
	r.adv(1500 * time.Millisecond)
	r.all = nil
	acts := r.read(&c.Record, 1, "")
	if !has[DeleteToken](acts) {
		t.Fatalf("the token past its time is forgotten, not deleted: %v", acts)
	}
	failDeletes()
	if _, ok := take[Release](r); ok {
		t.Fatal("released on a down learnt while the token existed")
	}
	if r.s.InDoubt(r.now) || !r.s.NeedStop(r.now) {
		t.Fatal("in doubt after the token's time, or not to be stopped although nothing begun since has shown Synapse down")
	}
	r.step(Synapse{Running: false, Seq: seqBefore})
	if _, ok := take[Release](r); ok {
		t.Fatal("released on an observation begun while the token existed")
	}
	r.step(Synapse{Running: false, Seq: r.s.StartSeq()})
	if _, ok := take[Release](r); !ok {
		t.Fatalf("no release after a fresh observation: %v (%s)", r.all, r.s.WhyNot(r.now))
	}
}

// After an agent restart whose delete of the earlier process's token failed:
// a start may bring Synapse up until the token's time, so nothing is claimed
// before that and an observation begun after it. A token whose time could not
// be read holds the doubt until a delete is confirmed.
func TestLateStartAfterARestartInDoubt(t *testing.T) {
	for _, known := range []bool{true, false} {
		t.Run(fmt.Sprintf("time known %v", known), func(t *testing.T) {
			r := newRig(t)
			r.rawStart, r.keepTokens = true, true
			st := Start{Disk: Persisted{Version: Version, StartInDoubt: true}, Token: "p1"}
			if known {
				st.TokenBoot = Boot{ID: r.now.Boot.ID, Up: r.now.Boot.Up + 5*time.Second}
			}
			if _, ok := find[DeleteToken](r.step(st)); !ok {
				t.Fatal("the earlier process's token is not deleted")
			}
			failDeletes := func() {
				for {
					d, ok := take[DeleteToken](r)
					if !ok {
						return
					}
					r.step(TokenDeleted{Gen: d.Gen})
				}
			}
			failDeletes()
			for i := 0; i < 7; i++ {
				r.yes()
				r.read(nil, 0, "a")
				failDeletes()
				if _, ok := take[Claim](r); ok {
					t.Fatalf("claimed %v after the start while the earlier token may exist", r.now.Mono)
				}
				r.adv(time.Second)
				r.step(Tick{})
				failDeletes()
			}
			if !known {
				if !r.s.InDoubt(r.now) {
					t.Fatal("a token of unknown time is taken for gone")
				}
				r.adv(time.Second)
				d, ok := find[DeleteToken](r.step(Tick{}))
				if !ok {
					t.Fatal("no delete asked again")
				}
				r.step(TokenDeleted{Gen: d.Gen, OK: true})
			}
			r.all = nil
			r.yes()
			r.read(nil, 0, "a")
			if _, ok := take[Claim](r); ok {
				t.Fatal("claimed on what the engine reported at the start")
			}
			r.step(Synapse{Running: false, Seq: r.s.StartSeq()})
			if _, ok := take[Claim](r); !ok {
				t.Fatalf("no claim after a fresh observation: %v (%s)", r.all, r.s.WhyNot(r.now))
			}
		})
	}
}

// Found by the model check (TestModelScenarioStaleTokenAfterAWallStep): a
// token past its time must be deleted, not only forgotten, and its end is
// judged on the boot clock, so a wall clock that steps back afterwards (the
// gate checks the boot clock too) brings no doubt back and no start is held.
func TestStaleTokenAfterAWallStep(t *testing.T) {
	r := newRig(t)
	r.keepTokens = true
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.started()
	if _, ok := take[DeleteToken](r); ok {
		t.Fatal("setup: the token of a start that succeeded is deleted while Synapse may run")
	}
	// The lock leaves; the delete on the give-up fails, as does every one
	// after it.
	fail := func() {
		for {
			d, ok := take[DeleteToken](r)
			if !ok {
				return
			}
			r.step(TokenDeleted{Gen: d.Gen})
		}
	}
	r.read(&c.Record, 1, "")
	fail()
	asked := 0
	for i := 0; i < int((params.Lease-params.StopBudget+params.TokenMargin)/time.Second)+2; i++ {
		r.adv(time.Second)
		for _, a := range r.step(Tick{}) {
			if _, ok := a.(DeleteToken); ok {
				asked++
			}
		}
		fail()
	}
	if asked == 0 || !r.s.TokenLive() {
		t.Fatalf("deletes asked %d, file live %v: a token whose delete fails is asked again and not forgotten", asked, r.s.TokenLive())
	}
	if r.s.InDoubt(r.now) {
		t.Fatal("still in doubt after the token's boot deadline")
	}
	// The wall clock steps back one lease: nothing comes back.
	r.now.Wall = r.now.Wall.Add(-params.Lease)
	r.step(Tick{})
	if r.s.InDoubt(r.now) {
		t.Fatal("a wall step back made the expired token count again")
	}
	r.step(Synapse{Running: false, Seq: r.s.StartSeq()})
	if _, ok := take[Release](r); !ok {
		t.Fatalf("no release after the token's boot deadline and a fresh observation: %v", r.all)
	}
	// A reboot (another boot ID) ends a token of the boot before at once.
	r2 := newRig(t)
	r2.rawStart, r2.keepTokens = true, true
	r2.step(Start{Disk: Persisted{Version: Version}, Token: "p1", TokenBoot: Boot{ID: "old-boot", Up: 10 * time.Hour}})
	if r2.s.InDoubt(r2.now) || !r2.s.TokenLive() || !has[DeleteToken](r2.acts) {
		t.Fatalf("a token of another boot: in doubt %v, live %v, acts %v", r2.s.InDoubt(r2.now), r2.s.TokenLive(), r2.acts)
	}
}

// No start without a reading of the boot clock: the token needs it, and the
// gate refuses a token without it.
func TestNoStartWithoutTheBootClock(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.now.Boot = Boot{}
	r.yes()
	r.writable()
	if _, ok := find[RefuseStart](r.step(StartRequest{})); !ok {
		t.Fatalf("a start granted without a boot clock: %v", r.acts)
	}
}

// D33: the token of a start that succeeded is kept while Synapse may run and
// lapses at its time; it is deleted, before anything is released, when the
// record is given up, and no start is granted while that delete is out.
func TestStartTokenLifecycle(t *testing.T) {
	r := newRig(t)
	r.keepTokens = true
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.started()
	if _, ok := take[DeleteToken](r); ok || !r.s.TokenLive() {
		t.Fatal("the token of a start that succeeded is deleted while Synapse may run")
	}
	// It lapses at its time, and its file is deleted; Synapse keeps serving.
	for i := 0; i < int((params.Lease-params.StopBudget+params.TokenMargin)/time.Second)+1; i++ {
		r.adv(time.Second)
		r.read(&c.Record, 1, "a")
	}
	d, ok := take[DeleteToken](r)
	if !ok || r.s.InDoubt(r.now) || !r.s.MayRun(r.now) {
		t.Fatalf("delete asked %v, in doubt %v, serving %v after its time", ok, r.s.InDoubt(r.now), r.s.MayRun(r.now))
	}
	r.step(TokenDeleted{Gen: d.Gen, OK: true})
	if r.s.TokenLive() {
		t.Fatal("the token is live after its delete was confirmed")
	}
	// A restart in place after health failures: a new token.
	r.yes()
	r.writable()
	a, ok := find[AllowStart](r.step(StartRequest{}))
	if !ok {
		t.Fatalf("start refused: %v", r.acts)
	}
	r.step(StartResult{Op: a.Op, Started: true})
	// Given up: the token is deleted first, before the stop.
	r.all = nil
	acts := r.step(Patroni{Answer: No, Why: "test"})
	di, si := -1, -1
	for i, x := range acts {
		switch x.(type) {
		case DeleteToken:
			di = i
		case StopSynapse:
			si = i
		}
	}
	if di < 0 || si < 0 || di > si {
		t.Fatalf("give-up actions %v: want the token deleted before the stop", acts)
	}
	d, ok = take[DeleteToken](r)
	if !ok {
		t.Fatal("the token is not deleted when the record is given up")
	}
	if a, ok := find[RefuseStart](r.step(StartRequest{})); !ok {
		t.Fatalf("a start is granted while the token's delete is out: %v", a)
	}
	r.step(Synapse{Running: false, Seq: r.s.StartSeq()})
	if _, ok := take[Release](r); ok {
		t.Fatal("released before the token's delete was confirmed")
	}
	r.step(TokenDeleted{Gen: d.Gen, OK: true})
	r.step(Synapse{Running: false, Seq: r.s.StartSeq()})
	if _, ok := take[Release](r); !ok {
		t.Fatalf("no release once the token is gone and Synapse is down: %v", r.all)
	}
}

// An observation begun while a granted start is in flight says nothing about
// that start, also when it is reported after the start's result (the model
// check's raw observations; the gate serialises the two in the agent).
func TestObservationBegunDuringAStartDoesNotCount(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.yes()
	r.writable()
	a, ok := find[AllowStart](r.step(StartRequest{}))
	if !ok {
		t.Fatalf("start refused: %v", r.acts)
	}
	seq := r.s.StartSeq() // an observation begins now
	r.step(StartResult{Op: a.Op, Started: true})
	r.read(&c.Record, 1, "")
	r.all = nil
	r.step(Synapse{Running: false, Seq: seq})
	if _, ok := take[Release](r); ok {
		t.Fatal("released on an observation begun while the start was in flight")
	}
	if !r.s.NeedStop(r.now) {
		t.Fatal("not to be stopped")
	}
	r.step(Synapse{Running: false, Seq: r.s.StartSeq()})
	if _, ok := take[Release](r); !ok {
		t.Fatalf("no release after an observation begun after the start: %v", r.all)
	}
}

// A kept record that the store no longer shows is stopped.
func TestKeptRecordReplaced(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	d := r.s.Disk()
	r.now.Mono = 0
	r.s = New(params)
	r.step(Start{Disk: d, Token: "p2", SynapseRunning: true})
	r.mustRun(true)
	r.read(&Record{Node: "b", Epoch: 2, Nonce: "q.1"}, 2, "a")
	r.mustRun(false)
	r.yes()
	if _, ok := take[Claim](r); ok {
		t.Fatal("claimed while the kept Synapse may still run")
	}
	r.step(Stopped{Seq: r.s.StartSeq()})
	if c, ok := take[Claim](r); !ok || c.Rev != 2 {
		t.Fatalf("claim %v", r.all)
	}
}

// Starts: refused without a fresh yes and "accepts writes", near the lease's
// end, during a wait, and for a kept record; granted otherwise, and cancelled
// by a give-up.
func TestStartRequest(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	refused := func(why string) {
		t.Helper()
		if a, ok := find[RefuseStart](r.step(StartRequest{})); !ok || !strings.Contains(a.Why, why) {
			t.Fatalf("want a refusal %q, got %v", why, r.acts)
		}
	}
	refused("Postgres")
	r.writable()
	r.adv(params.Fresh + time.Millisecond)
	refused("Patroni")
	r.yes()
	refused("Postgres")
	r.writable()
	a, ok := find[AllowStart](r.step(StartRequest{}))
	if !ok || !has[Persist](r.acts) || !r.s.Disk().StartInDoubt {
		t.Fatalf("start %v, disk %+v", r.acts, r.s.Disk())
	}
	if p, _ := find[Persist](r.acts); !p.Disk.StartInDoubt {
		t.Fatal("the start is not on disk before it is made")
	}
	if a.Until != params.Lease-params.StopBudget {
		t.Fatalf("until %s", a.Until)
	}
	refused("in flight")
	if !has[CancelStart](r.step(Patroni{Answer: No})) {
		t.Fatal("a give-up does not cancel the start in flight")
	}
	r.step(StartResult{Op: a.Op, Started: false})
	if !r.s.NeedStop(r.now) {
		t.Fatal("no stop after a cancelled start")
	}
}

// The doubt over a start survives a restart.
func TestStartInDoubtAcrossRestart(t *testing.T) {
	// The earlier process's token was deleted before the start: what the
	// engine reports counts, and the flag is cleared.
	r := newRig(t)
	if p, ok := find[Persist](r.start(Persisted{Version: Version, StartInDoubt: true}, false)); !ok || p.Disk.StartInDoubt ||
		r.s.InDoubt(r.now) || r.s.NeedStop(r.now) {
		t.Fatalf("after a confirmed delete: %v, in doubt %v", r.acts, r.s.InDoubt(r.now))
	}
	// It was not: in doubt and stopped until the delete is confirmed; then
	// what was reported at the start does not count.
	r = newRig(t)
	r.rawStart, r.keepTokens = true, true
	d, ok := find[DeleteToken](r.step(Start{Disk: Persisted{Version: Version, StartInDoubt: true}, Token: "p1"}))
	if !ok || !r.s.InDoubt(r.now) || !r.s.NeedStop(r.now) {
		t.Fatalf("a start an earlier process left in doubt is not stopped: %v", r.acts)
	}
	if p, ok := find[Persist](r.step(TokenDeleted{Gen: d.Gen, OK: true})); !ok || p.Disk.StartInDoubt || r.s.InDoubt(r.now) {
		t.Fatalf("doubt not over: %v", r.acts)
	}
	if !r.s.NeedStop(r.now) {
		t.Fatal("what the engine reported while the token existed counts after it")
	}
	r.step(Synapse{Running: false, Seq: r.s.StartSeq()})
	if r.s.NeedStop(r.now) {
		t.Fatal("still to be stopped after an observation begun after the delete")
	}
}

// A lost store: nothing served, claimed or released until accepted; the
// epoch then continues above the floor given.
func TestStoreLostAndAccepted(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	acts := r.step(StoreLost{Why: "etcd recreated"})
	if p, ok := find[Persist](acts); !ok || p.Disk.Lost == "" || r.s.MayRun(r.now) {
		t.Fatalf("lost: %v", acts)
	}
	r.step(Stopped{Seq: r.s.StartSeq()})
	r.yes()
	r.all = nil
	r.read(nil, 0, "a")
	_, claimed := take[Claim](r)
	_, releasedRec := take[Release](r)
	if claimed || releasedRec {
		t.Fatalf("a write in a lost store: %v", r.all)
	}
	r.step(StoreAccepted{Floor: 9})
	if _, ok := take[Claim](r); ok {
		t.Fatal("claimed on a read of the store before it was lost")
	}
	r.read(nil, 0, "a")
	c2, ok := take[Claim](r)
	if !ok || c2.Record.Epoch != 10 {
		t.Fatalf("claim %+v after %+v", c2, c)
	}
	r.step(Wrote{Op: c2.Op, Result: Acked, Rev: 1})
	if r.s.Status(r.now).WaitLeft != params.Wait() {
		t.Fatal("the first claim in an accepted store does not wait")
	}
}

// Postgres's explicit "read-only" stops Synapse without giving the record up.
func TestPostgresReadOnly(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.step(Postgres{Answer: No})
	r.mustRun(false)
	r.step(Postgres{Answer: Unknown})
	r.mustRun(false)
	r.step(Postgres{Answer: Yes, At: r.now})
	r.mustRun(true)
}

// Unknown answers change nothing (D23).
func TestUnknownRidesTheLease(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.step(Patroni{Answer: Unknown})
	r.step(Read{At: r.now})
	r.mustRun(true)
}

// The renewed confirmation is written at most every PersistEvery.
func TestConfirmationPersistence(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	n := 0
	for i := 0; i < 20; i++ {
		r.adv(time.Second)
		if has[Persist](r.read(&c.Record, 1, "a")) {
			n++
		}
	}
	if n < 3 || n > 4 {
		t.Fatalf("%d persists in 20 s", n)
	}
}

// Step never changes the state it was given.
func TestStepIsPure(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.yes()
	r.read(&Record{Node: "b", Epoch: 1, Nonce: "q.1"}, 3, "a")
	before := r.s
	snap := fmt.Sprintf("%+v %+v %+v", before, *before.inflight, before.doubt)
	_, _ = Step(before, r.now, Wrote{Op: before.inflight.op, Result: InDoubt})
	_, _ = Step(before, r.now, Patroni{Answer: No})
	if got := fmt.Sprintf("%+v %+v %+v", before, *before.inflight, before.doubt); got != snap {
		t.Fatalf("Step changed its argument:\n%s\n%s", snap, got)
	}
}

// store is a one-key store for the tests: it applies writes as CAS.
type store struct {
	rec  *Record
	rev  int64
	lock string
}

// serve carries out the writes among acts (and those they lead to).
func (st *store) serve(r *rig, acts []Action) {
	for len(acts) > 0 {
		var next []Action
		for _, a := range acts {
			switch a := a.(type) {
			case Claim:
				res := Rejected
				if st.rev == a.Rev && st.lock == r.s.p.Node {
					rec := a.Record
					st.rec, st.rev, res = &rec, st.rev+1, Acked
				}
				next = append(next, r.step(Wrote{Op: a.Op, Result: res, Rev: st.rev})...)
			case Release:
				res := Rejected
				if st.rev == a.Rev {
					rec := a.Record
					st.rec, st.rev, res = &rec, st.rev+1, Acked
				}
				next = append(next, r.step(Wrote{Op: a.Op, Result: res, Rev: st.rev})...)
			case ReadStore:
				next = append(next, r.read(st.rec, st.rev, st.lock)...)
			}
		}
		acts = next
	}
}

// A hold ends when the lock leaves this node, or on Patroni's no.
func TestHoldEndsWhenTheLockLeaves(t *testing.T) {
	for _, how := range []string{"lock elsewhere", "Patroni no"} {
		t.Run(how, func(t *testing.T) {
			r := newRig(t)
			r.start(Persisted{}, false)
			c := r.claimed(nil, 0, 1)
			r.step(GiveUp{Why: "switchover", HoldUntil: r.now.Mono + time.Hour})
			if how == "lock elsewhere" {
				r.read(&c.Record, 1, "b")
			} else {
				r.step(Patroni{Answer: No})
			}
			if r.s.Status(r.now).Holding {
				t.Fatal("the hold outlived the lock")
			}
		})
	}
	// Seen in the end-to-end suite (PlannedSwitchover under load): Patroni
	// stops Postgres for the switchover, and says no, while it still holds
	// the lock. That is not the lock leaving: the hold stays until it does.
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.step(GiveUp{Why: "switchover", HoldUntil: r.now.Mono + time.Hour})
	r.step(Patroni{Answer: No, Holds: true, Why: "state stopping"})
	r.read(&c.Record, 1, "a")
	if !r.s.Status(r.now).Holding {
		t.Fatal("a no from a Patroni that still holds the lock ended the hold")
	}
	r.read(&c.Record, 1, "b")
	if r.s.Status(r.now).Holding {
		t.Fatal("the hold outlived the lock")
	}
}

// Claims need a fresh read and a fresh yes, and none is made while a write
// is in flight, after a rejection before a read, or while Synapse may run.
func TestClaimPreconditions(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.read(nil, 0, "a")
	r.adv(params.Fresh + time.Millisecond)
	r.all = nil
	r.yes()
	if _, ok := take[Claim](r); ok {
		t.Fatal("claimed on a stale read")
	}
	r.read(nil, 0, "a")
	c, ok := take[Claim](r)
	if !ok {
		t.Fatalf("no claim: %v", r.all)
	}
	r.read(nil, 0, "a")
	if _, ok := take[Claim](r); ok {
		t.Fatal("a second claim with one in flight")
	}
	r.step(Wrote{Op: c.Op, Result: Rejected})
	r.yes()
	if _, ok := take[Claim](r); ok {
		t.Fatal("claimed again before a read after a rejection")
	}
	// Synapse runs (found at start, not kept): no claim until it is down.
	r2 := newRig(t)
	r2.start(Persisted{}, true)
	r2.yes()
	r2.read(nil, 0, "a")
	if _, ok := take[Claim](r2); ok {
		t.Fatal("claimed while a Synapse that may not run still runs")
	}
	r2.step(Stopped{Seq: r2.s.StartSeq()})
	if _, ok := take[Claim](r2); !ok {
		t.Fatalf("no claim once Synapse is down: %v", r2.all)
	}
}

// A release that could not be persisted first is not sent; it is tried
// again.
func TestReleaseNotSent(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.step(Patroni{Answer: No})
	rel, ok := take[Release](r)
	if !ok {
		t.Fatalf("no release: %v", r.all)
	}
	r.step(Wrote{Op: rel.Op, Result: NotSent})
	r.step(Tick{})
	if _, ok := take[Release](r); ok {
		t.Fatal("the release is tried again at once, before a read")
	}
	r.adv(time.Second)
	r.read(&Record{Node: "a", Epoch: 1, Nonce: rel.Record.Nonce}, 1, "b")
	if _, ok := take[Release](r); !ok {
		t.Fatalf("the release is not tried again after a read: %v", r.all)
	}
}

// Persisted state of another version keeps only the floor and the lost
// flag; a Synapse running then is stopped.
func TestStartWithAnotherVersion(t *testing.T) {
	r := newRig(t)
	acts := r.start(Persisted{Version: 0, Epoch: 3, Rev: 4, Nonce: "x.1", Highest: 7}, true)
	if !has[StopSynapse](acts) || r.s.Floor() != 7 || r.s.Disk().Epoch != 0 {
		t.Fatalf("acts %v, disk %+v", acts, r.s.Disk())
	}
}

// Reads may come in out of order (they are not ordered with writes): a read
// sent before this process knew its record changes nothing about it, its
// lock answer is outdated, and a revision lower than a doubt's does not
// settle it.
func TestReadsOutOfOrder(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	early := Read{At: r.now, OK: true, Lock: "b"} // no record, lock elsewhere: sent now, in late
	r.adv(time.Millisecond)
	c := r.claimed(nil, 0, 1)
	r.adv(time.Second)
	r.step(early)
	r.mustRun(true)
	if st := r.s.Status(r.now); st.Standing != "active" {
		t.Fatalf("a stale read gave the record up: %+v", st)
	}
	// A doubt on revision 7 is not settled by a read of revision 5.
	r2 := newRig(t)
	r2.start(Persisted{}, false)
	old := Read{At: r2.now, OK: true, Found: true, Valid: true, Rec: Record{Node: "b", Epoch: 1, Nonce: "q.1"}, Rev: 5, Lock: "a"}
	r2.adv(time.Millisecond)
	r2.yes()
	r2.read(&Record{Node: "b", Epoch: 2, Released: true, Nonce: "q.2"}, 7, "a")
	cl, _ := take[Claim](r2)
	r2.step(Wrote{Op: cl.Op, Result: InDoubt})
	r2.step(old)
	if st := r2.s.Status(r2.now); st.WritesInDoubt != 1 {
		t.Fatalf("a read of an older revision settled the doubt: %+v", st)
	}
	_ = c
}
