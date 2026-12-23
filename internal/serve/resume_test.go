package serve

import (
	"testing"
	"time"
)

// Rule 4's exception (EtcdNoSpace): a switchover gives the record up, the
// release is not applied (etcd's NOSPACE alarm refuses every write), and the
// operation resumes. The node serves again under the same record, at the
// same epoch, once a read begun after the resume shows it: a new claim could
// not land either.
func TestResumeServesUnderTheRecordNeverReleased(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	c := r.claimed(nil, 0, 1)
	r.started()
	r.step(GiveUp{Why: "switchover to b", HoldUntil: r.now.Mono + time.Minute})
	rel, ok := find[Release](r.step(Stopped{Seq: r.s.StartSeq()}))
	if !ok {
		t.Fatalf("no release: %v", r.acts)
	}
	r.step(Wrote{Op: rel.Op, Result: NotSent})
	r.adv(100 * time.Millisecond)
	r.yes()
	r.read(&c.Record, 1, "a")
	if rel2, ok := find[Release](r.acts); ok {
		r.step(Wrote{Op: rel2.Op, Result: NotSent})
	}
	r.all = nil
	acts := r.step(Resume{})
	if !has[ReadStore](acts) {
		t.Fatalf("no read after the resume: %v", acts)
	}
	if _, ok := take[Claim](r); ok {
		t.Fatal("a new claim although the record was never released")
	}
	// Not before a read begun after the resume shows the record.
	r.mustRun(false)
	r.adv(50 * time.Millisecond)
	r.read(&c.Record, 1, "a")
	r.mustRun(true)
	if st := r.s.Status(r.now); st.Standing != "active" || st.Epoch != c.Record.Epoch {
		t.Fatalf("status %+v", st)
	}
	if _, ok := take[Claim](r); ok {
		t.Fatal("claimed after serving again")
	}
	r.started()
	// The disk shows the record again: a restart keeps the Synapse.
	if d := r.s.Disk(); d.Nonce != c.Record.Nonce || d.Epoch != c.Record.Epoch {
		t.Fatalf("disk %+v", d)
	}
	// Reads renew it.
	for i := 0; i < 5; i++ {
		r.adv(5 * time.Second)
		r.read(&c.Record, 1, "a")
		r.mustRun(true)
	}
}

// The exception is narrow: everything else that gave the record up, or a
// release that may still land, keeps it given up, and the node claims anew
// (or not at all).
func TestResumeDoesNotServeUnderTheRecordOtherwise(t *testing.T) {
	setup := func(t *testing.T) (*rig, Claim, Release) {
		r := newRig(t)
		r.start(Persisted{}, false)
		c := r.claimed(nil, 0, 1)
		r.started()
		r.step(GiveUp{Why: "switchover to b", HoldUntil: r.now.Mono + time.Minute})
		rel, ok := find[Release](r.step(Stopped{Seq: r.s.StartSeq()}))
		if !ok {
			t.Fatalf("no release: %v", r.acts)
		}
		return r, c, rel
	}
	t.Run("the release is in doubt", func(t *testing.T) {
		r, c, rel := setup(t)
		r.step(Wrote{Op: rel.Op, Result: InDoubt})
		r.adv(100 * time.Millisecond)
		r.read(&c.Record, 1, "a")
		r.step(Resume{})
		r.adv(100 * time.Millisecond)
		r.read(&c.Record, 1, "a")
		r.mustRun(false)
	})
	t.Run("the release is in flight", func(t *testing.T) {
		r, c, rel := setup(t)
		r.step(Resume{})
		r.adv(100 * time.Millisecond)
		r.read(&c.Record, 1, "a")
		r.mustRun(false)
		// It lands: released, never served under again.
		r.step(Wrote{Op: rel.Op, Result: Acked, Rev: 2})
		r.mustRun(false)
		if st := r.s.Status(r.now); st.Standing != "released" {
			t.Fatalf("standing %q", st.Standing)
		}
	})
	t.Run("the release in flight is not applied", func(t *testing.T) {
		// Resumed while it was in flight: served again once its answer
		// shows it was not applied and a read shows the record.
		r, c, rel := setup(t)
		r.step(Resume{})
		r.step(Wrote{Op: rel.Op, Result: NotSent})
		r.adv(100 * time.Millisecond)
		r.read(&c.Record, 1, "a")
		r.mustRun(true)
	})
	// The read that serves again must begin at or after the resume and show
	// the record exactly as this node knew it, with Patroni's lock here.
	resumed := func(t *testing.T) (*rig, Claim) {
		r, c, rel := setup(t)
		r.step(Wrote{Op: rel.Op, Result: NotSent})
		r.adv(100 * time.Millisecond)
		r.yes()
		r.read(&c.Record, 1, "a")
		if rel2, ok := find[Release](r.acts); ok {
			r.step(Wrote{Op: rel2.Op, Result: NotSent})
		}
		r.adv(100 * time.Millisecond)
		r.step(Resume{})
		return r, c
	}
	t.Run("a read begun before the resume", func(t *testing.T) {
		r, c := resumed(t)
		before := r.now
		before.Mono -= 50 * time.Millisecond
		before.Wall = before.Wall.Add(-50 * time.Millisecond)
		before.Boot.Up -= 50 * time.Millisecond
		r.step(Read{At: before, OK: true, Found: true, Valid: true, Rec: c.Record, Rev: 1, Lock: "a"})
		r.mustRun(false)
		// The next one, begun after it, serves again.
		r.adv(50 * time.Millisecond)
		r.read(&c.Record, 1, "a")
		r.mustRun(true)
	})
	t.Run("the record at another revision", func(t *testing.T) {
		r, c := resumed(t)
		r.adv(50 * time.Millisecond)
		r.read(&c.Record, 3, "a")
		r.mustRun(false)
		if st := r.s.Status(r.now); st.Standing != "given up" {
			t.Fatalf("standing %q, want given up for good", st.Standing)
		}
		// Given up for good: a later read at the known revision does not
		// serve again under it.
		r.adv(50 * time.Millisecond)
		r.step(Resume{})
		r.read(&c.Record, 1, "a")
		r.mustRun(false)
	})
	t.Run("the lock elsewhere at the read", func(t *testing.T) {
		r, c := resumed(t)
		r.adv(50 * time.Millisecond)
		r.read(&c.Record, 1, "b")
		r.mustRun(false)
		r.adv(50 * time.Millisecond)
		r.step(Resume{})
		r.read(&c.Record, 1, "a")
		r.mustRun(false)
	})
	t.Run("the release is refused", func(t *testing.T) {
		r, c, rel := setup(t)
		r.step(Wrote{Op: rel.Op, Result: Rejected})
		r.step(Resume{})
		r.adv(100 * time.Millisecond)
		r.read(&c.Record, 1, "a")
		r.mustRun(false)
	})
	for _, no := range []struct {
		name string
		e    func(r *rig, c Claim) Event
	}{
		{"Patroni said no", func(r *rig, _ Claim) Event { return Patroni{Answer: No, Why: "demoting", At: r.now} }},
		{"the store showed the lock elsewhere", func(r *rig, c Claim) Event {
			return Read{At: r.now, OK: true, Found: true, Valid: true, Rec: c.Record, Rev: 1, Lock: "b"}
		}},
		{"the store was held as lost", func(*rig, Claim) Event { return StoreLost{Why: "test"} }},
	} {
		t.Run(no.name, func(t *testing.T) {
			r, c, rel := setup(t)
			r.step(Wrote{Op: rel.Op, Result: NotSent})
			r.step(no.e(r, c))
			r.step(Resume{})
			r.adv(100 * time.Millisecond)
			r.yes()
			r.read(&c.Record, 1, "a")
			r.mustRun(false)
		})
	}
	t.Run("a kept record", func(t *testing.T) {
		// Rule 5's record is never resumed: it is claimed again first.
		r := newRig(t)
		r.start(Persisted{}, false)
		c := r.claimed(nil, 0, 1)
		r.started()
		d := r.s.Disk()
		r2 := newRig(t)
		r2.now = r.now
		r2.adv(time.Second)
		r2.start(d, true)
		r2.step(GiveUp{Why: "switchover to b", HoldUntil: r2.now.Mono + time.Minute})
		r2.step(Stopped{Seq: r2.s.StartSeq()})
		r2.step(Resume{})
		r2.adv(100 * time.Millisecond)
		r2.read(&c.Record, 1, "a")
		r2.mustRun(false)
	})
}
