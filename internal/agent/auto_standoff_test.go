package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// KnownTimeline is postgres.Manager's: the fake's known, or its timeline.
func (p *strictPG) KnownTimeline(ctx context.Context) (int64, error) {
	if err := p.enter(ctx, "pg.known_timeline"); err != nil {
		return 0, err
	}
	defer p.leave()
	if p.known != 0 {
		return p.known, nil
	}
	return int64(p.timeline), nil
}

var _ timelineKnower = (*strictPG)(nil)

// putNodeRecord writes id's node record as its agent would.
func putNodeRecord(t *testing.T, aw *autoWorld, id string, r NodeRecord) {
	t.Helper()
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	aw.etcd.put(NodeRecordPrefix("synha")+id, b)
}

// standoffWorld is the WAL position standoff of CI run 12b (D53): a, the
// old leader, is a replica on timeline 6 (it led on 6); b's promotion
// reserved 8, and b runs on 8 as a replica; no member holds the lock, and
// Patroni's /history ends with 5 (a passes check_timeline, and its hook
// refuses it).
func standoffWorld(t *testing.T, opts ...autoOpts) (*autoWorld, *node, *node) {
	t.Helper()
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	var bo autoOpts
	if len(opts) > 0 {
		bo = opts[0]
	}
	b := aw.addData("b", bo)
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.makeReplica("a")
	a.fake.SetRunning("synapse", false)
	aw.pat("a").set(func(p *fakePatroni) { p.state, p.timeline = "running", 6 })
	aw.pat("b").set(func(p *fakePatroni) { p.state, p.timeline = "running", 8 })
	a.pg.set(func(p *fakePG) { p.timeline = 6 })
	b.pg.set(func(p *fakePG) { p.timeline = 8 })
	aw.etcd.put(auto.TimelineKey("synha"), []byte(`{"timeline":8,"node":"b","nonce":"n","at":1797000000}`))
	aw.etcd.put(patroniHistoryKey("synha"), []byte(`[[5,83886240,"no recovery target specified","2026-12-24T18:18:20+00:00","a"]]`))
	putNodeRecord(t, aw, "a", NodeRecord{Node: "a", Mode: "auto", TimelineHook: auto.TimelineHookOn,
		Led: &auto.TimelineLed{Timeline: 6, Epoch: 1, From: auto.TimelineLedPatroni}})
	return aw, a, b
}

func standoffOf(t *testing.T, n *node) *StandoffStatus {
	t.Helper()
	r := n.agent().Status(ctx)
	if r.Auto == nil || r.Auto.Timeline == nil {
		return nil
	}
	return r.Auto.Timeline.Standoff
}

func failoversOf(aw *autoWorld, id string) []string {
	p := aw.pat(id)
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.failovers...)
}

// b asks Patroni for a failover to itself once no member has held the lock
// for ttl + 2 x loop_wait (50 s), without an acceptance; then backs off.
func TestStandoffAsksAfterTheWait(t *testing.T) {
	aw, _, b := standoffWorld(t)
	start := aw.clock.now()
	mustAutoTick(t, b) // the run begins
	aw.ticks(t, b, 9, 5*time.Second)
	if f := failoversOf(aw, "b"); len(f) != 0 {
		t.Fatalf("asked %v after %v, before the wait", f, aw.clock.now().Sub(start))
	}
	s := standoffOf(t, b)
	if s == nil || s.Since.Before(start) || s.Since.After(start.Add(time.Second)) || !s.Due.Equal(s.Since.Add(50*time.Second)) ||
		s.Asked != nil {
		t.Fatalf("status before the wait: %+v (start %v)", s, start)
	}
	aw.ticks(t, b, 1, 5*time.Second)
	if f := failoversOf(aw, "b"); len(f) != 1 || f[0] != "b" {
		t.Fatalf("failovers after 50 s: %v", f)
	}
	if publishedAcceptance(t, aw, b) != nil || b.agent().promoteAccepted() != nil {
		t.Fatal("the failover came with an acceptance: b's own reservation needs none")
	}
	s = standoffOf(t, b)
	if s == nil || s.Asked == nil || s.Asked.Timeline != 8 || s.Asked.Other != "a" || s.Asked.OtherTimeline != 6 ||
		s.Asked.LeaderlessSeconds != 50 || s.Asked.Refused || s.Asked.Result != "Patroni confirmed the failover" {
		t.Fatalf("status after the request: %+v / %+v", s, s.Asked)
	}
	if w := warningText(b, wAutoStandoff); !strings.Contains(w, "the agent asked Patroni for a failover to b") ||
		!strings.Contains(w, "a is a replica on timeline 6") {
		t.Errorf("warning: %q", w)
	}
	if l := b.logs.String(); !strings.Contains(l, "asking Patroni for a failover to this node, whose promotion reserved the newest timeline") {
		t.Errorf("no log line of the request:\n%s", l)
	}
	// Patroni did not promote b: the next request waits 2 minutes.
	aw.ticks(t, b, 23, 5*time.Second)
	if f := failoversOf(aw, "b"); len(f) != 1 {
		t.Fatalf("asked again within the back-off: %v", f)
	}
	aw.ticks(t, b, 1, 5*time.Second)
	if f := failoversOf(aw, "b"); len(f) != 2 {
		t.Fatalf("failovers 2 minutes after the first: %v", f)
	}
	aw.ticks(t, b, 47, 5*time.Second) // 235 s: within the 4 minutes
	if f := failoversOf(aw, "b"); len(f) != 2 {
		t.Fatalf("asked again within the second back-off: %v", f)
	}
	aw.ticks(t, b, 1, 5*time.Second)
	if f := failoversOf(aw, "b"); len(f) != 3 {
		t.Fatalf("failovers 4 minutes after the second: %v", f)
	}
}

// Patroni promotes b on the request: b serves, the run ends once its lock
// stood for ttl, and status keeps the request.
func TestStandoffFailoverPromotes(t *testing.T) {
	aw, _, b := standoffWorld(t)
	aw.pat("b").set(func(p *fakePatroni) {
		p.onFailover = func(string) {
			// What Patroni does: b takes the lock, its hook reserves 9.
			aw.makeLeader("b")
			aw.etcd.put(auto.TimelineKey("synha"), []byte(`{"timeline":9,"node":"b","nonce":"m","at":1797000100}`))
		}
	})
	mustAutoTick(t, b)
	aw.ticks(t, b, 10, 5*time.Second)
	if f := failoversOf(aw, "b"); len(f) != 1 {
		t.Fatalf("failovers: %v", f)
	}
	servingWithin(t, aw, b, 60)
	aw.ticks(t, b, 7, 5*time.Second)
	if w := warningText(b, wAutoStandoff); w != "" {
		t.Errorf("the warning stays after b led for a term: %q", w)
	}
	s := standoffOf(t, b)
	if s == nil || !s.Since.IsZero() || s.Asked == nil || s.Asked.Timeline != 8 {
		t.Fatalf("status after the promotion: %+v", s)
	}
	if len(failoversOf(aw, "b")) != 1 || len(failoversOf(aw, "a")) != 0 {
		t.Fatalf("failovers: b %v, a %v", failoversOf(aw, "b"), failoversOf(aw, "a"))
	}
	aw.assertNoViolations(t)
}

// A refused promotion holds the lock for its hook's budget (CI run 12b: a,
// for 0.2 s every 30 to 40 s): such holdings do not restart the wait; a
// holding of ttl does.
func TestStandoffHoldings(t *testing.T) {
	t.Run("short holdings", func(t *testing.T) {
		aw, _, b := standoffWorld(t)
		mustAutoTick(t, b) // 0 s: the run begins
		refused := func(lease, rev int64) {
			// a takes the lock, its hook refuses, Patroni releases it.
			aw.etcd.setLockLease("a", lease, rev, time.Time{})
			aw.ticks(t, b, 1, time.Second)
			aw.etcd.followPatroni()
		}
		aw.ticks(t, b, 4, 5*time.Second) // 20 s
		refused(500, 900)                // 21 s
		aw.ticks(t, b, 4, 5*time.Second) // 41 s
		refused(501, 901)                // 42 s
		aw.ticks(t, b, 1, 5*time.Second) // 47 s
		if f := failoversOf(aw, "b"); len(f) != 0 {
			t.Fatalf("asked 47 s into the run: %v", f)
		}
		aw.ticks(t, b, 1, 5*time.Second) // 52 s
		if f := failoversOf(aw, "b"); len(f) != 1 {
			t.Fatalf("failovers 52 s after the run began, across two short holdings: %v", f)
		}
	})
	t.Run("a settled holding", func(t *testing.T) {
		aw, _, b := standoffWorld(t)
		mustAutoTick(t, b)
		aw.ticks(t, b, 4, 5*time.Second) // 20 s
		aw.etcd.setLockLease("a", 501, 901, time.Time{})
		aw.ticks(t, b, 7, 5*time.Second) // a holds it for 35 s
		aw.etcd.followPatroni()
		if s := standoffOf(t, b); s != nil {
			t.Fatalf("the run stays after a held the lock for ttl: %+v", s)
		}
		mustAutoTick(t, b) // a new run, at 55 s
		aw.ticks(t, b, 9, 5*time.Second)
		if f := failoversOf(aw, "b"); len(f) != 0 {
			t.Fatalf("asked 45 s into the new run: %v", f)
		}
		aw.ticks(t, b, 1, 5*time.Second)
		if f := failoversOf(aw, "b"); len(f) != 1 {
			t.Fatalf("failovers 50 s into the new run: %v", f)
		}
	})
}

// Each condition keeps the agent from asking; status says which.
func TestStandoffDoesNotAsk(t *testing.T) {
	for _, tc := range []struct {
		name  string
		opts  autoOpts
		setup func(t *testing.T, aw *autoWorld, a, b *node)
		// blocked is what status says; "" when it shows no run (the
		// reservation is not b's).
		blocked string
	}{
		{"the reservation is a's", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.etcd.put(auto.TimelineKey("synha"), []byte(`{"timeline":8,"node":"a","nonce":"n","at":1797000000}`))
		}, ""},
		{"b replays on another timeline (a reservation whose promotion did not happen)", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.pat("b").set(func(p *fakePatroni) { p.timeline = 7 })
		}, "Patroni reports this node on timeline 7, not on the reserved 8"},
		{"a is on the reserved timeline", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.pat("a").set(func(p *fakePatroni) { p.timeline = 8 })
		}, "Patroni lists a on timeline 8, not below the reserved 8"},
		{"a is not in Patroni's view", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.pat("a").set(func(p *fakePatroni) { p.absent = true })
		}, "a is not in Patroni's view of the cluster"},
		{"a's Postgres starts", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.pat("a").set(func(p *fakePatroni) { p.state = "starting" })
		}, "Patroni lists a as replica, starting, not as a running replica"},
		{"Patroni is paused", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.pat("b").set(func(p *fakePatroni) { p.paused = true })
		}, "Patroni is paused"},
		{"b's watchdog failed", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.pat("b").set(func(p *fakePatroni) { p.watchdogFailed = true })
		}, "watchdog failed"},
		{"/history is above the reservation", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.etcd.put(patroniHistoryKey("synha"), []byte(`[[5,1,"x"],[8,2,"y"]]`))
		}, "Patroni's /history puts the cluster's timeline at 9, above the reserved 8"},
		{"/history is unreadable", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.etcd.put(patroniHistoryKey("synha"), []byte(`{"timeline":5}`))
		}, "Patroni's /history cannot be read as Patroni reads it"},
		{"b's Postgres knows a timeline above the reservation", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			b.pg.set(func(p *fakePG) { p.known = 9 })
		}, "the highest timeline this node's Postgres knows is 9, not the reserved 8"},
		{"a led above the reservation", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			putNodeRecord(t, aw, "a", NodeRecord{Node: "a", Led: &auto.TimelineLed{Timeline: 9, From: auto.TimelineLedPatroni}})
		}, "a's record says it led on timeline 9, above the reserved 8"},
		{"a claimed a leader record after b reached 8", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			// As a primary on 6 that took the key back without a promotion.
			b2, _ := json.Marshal(leaderRecord{Node: "a", Epoch: 2, Nonce: "x"})
			aw.etcd.put(leaderKey("synha"), b2)
		}, "the leader record is a's at epoch 2, above epoch 1, the highest this node knew when it reached timeline 8"},
		{"a led at an epoch above b's", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			putNodeRecord(t, aw, "a", NodeRecord{Node: "a", Led: &auto.TimelineLed{Timeline: 6, Epoch: 2, From: auto.TimelineLedPatroni}})
		}, "a's record says it led on timeline 6 at epoch 2, above epoch 1"},
		{"b has not recorded leading on 8", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			mustAutoTick(t, b) // Led 8 from the reservation; then something else
			b.agent().autoNote(func(s *autoStateDisk) {
				s.Led = &auto.TimelineLed{Timeline: 7, Epoch: 1, From: auto.TimelineLedPatroni}
			})
		}, "this node has not recorded leading on timeline 8"},
		{"the operator accepted promoting a", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			now := aw.clock.now()
			putNodeRecord(t, aw, "a", NodeRecord{Node: "a", PromoteAccepted: &auto.PromoteAcceptance{Timeline: 8, Node: "b",
				CounterRevision: counterRev(aw, b), At: now.Unix(), Until: now.Add(time.Hour).Unix()}})
		}, "`synha promote --yes` on a accepted promoting it over this reservation"},
		{"a failover is pending", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.etcd.put(patroniFailoverKey("synha"), []byte(`{"member":"a"}`))
		}, "a switchover or failover is pending in Patroni's failover key"},
		{"a handover runs", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			b.agent().am.handingOver.Store(true)
		}, "a handover runs on this node"},
		{"b is held for a collision", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			b.agent().autoNote(func(s *autoStateDisk) {
				s.TimelineHold = &auto.TimelineHold{Timeline: 8, Leader: "a", Since: aw.clock.now()}
			})
		}, "this node is held for a timeline collision (D45)"},
		{"three data nodes", autoOpts{configure: func(cfg *config.Config) {
			cfg.Auto.Members = append(cfg.Auto.Members, config.Member{NodeID: "c", Address: "10.0.0.4", Role: config.RoleData})
		}}, nil, "the cluster has 3 data nodes"},
		{"b's Postgres is a primary", autoOpts{}, func(t *testing.T, aw *autoWorld, a, b *node) {
			aw.pat("b").set(func(p *fakePatroni) { p.role = "primary" })
		}, "Patroni reports this node primary, not a replica without the lock"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			aw, a, b := standoffWorld(t, tc.opts)
			if tc.setup != nil {
				tc.setup(t, aw, a, b)
			}
			mustAutoTick(t, b)
			aw.ticks(t, b, 24, 5*time.Second) // 2 minutes
			if f := failoversOf(aw, "b"); len(f) != 0 {
				t.Fatalf("asked: %v", f)
			}
			s := standoffOf(t, b)
			switch {
			case tc.blocked == "" && s != nil:
				t.Fatalf("status shows a standoff: %+v", s)
			case tc.blocked != "" && (s == nil || !strings.Contains(s.Blocked, tc.blocked)):
				t.Fatalf("status %+v, want blocked by %q", s, tc.blocked)
			}
		})
	}
}

// A reason that goes away: the agent asks at the next due look.
func TestStandoffAsksOnceTheReasonGoes(t *testing.T) {
	aw, _, b := standoffWorld(t)
	aw.pat("a").set(func(p *fakePatroni) { p.absent = true })
	mustAutoTick(t, b)
	aw.ticks(t, b, 12, 5*time.Second) // 60 s
	if f := failoversOf(aw, "b"); len(f) != 0 {
		t.Fatalf("asked with a not in the view: %v", f)
	}
	aw.pat("a").set(func(p *fakePatroni) { p.absent = false })
	aw.ticks(t, b, 6, 5*time.Second) // the look runs again within 30 s
	if f := failoversOf(aw, "b"); len(f) != 1 {
		t.Fatalf("failovers after a came back: %v", f)
	}
}

// Patroni refuses the request: status and the warning say so, and the agent
// asks again after the back-off.
func TestStandoffRefused(t *testing.T) {
	aw, _, b := standoffWorld(t)
	aw.pat("b").set(func(p *fakePatroni) {
		p.failoverErr = &patroni.APIError{Method: "POST", Path: "/failover", Status: 412, Message: "failover is not possible: no good candidates have been found"}
	})
	mustAutoTick(t, b)
	aw.ticks(t, b, 10, 5*time.Second)
	s := standoffOf(t, b)
	if s == nil || s.Asked == nil || !s.Asked.Refused || !strings.Contains(s.Asked.Result, "no good candidates") {
		t.Fatalf("status: %+v", s)
	}
	if w := warningText(b, wAutoStandoff); !strings.Contains(w, "no good candidates") {
		t.Errorf("warning: %q", w)
	}
	aw.pat("b").set(func(p *fakePatroni) {
		p.failoverErr = &patroni.APIError{Method: "POST", Path: "/failover", Status: 503, Message: "Failover status unknown"}
	})
	aw.ticks(t, b, 24, 5*time.Second)
	s = standoffOf(t, b)
	if f := failoversOf(aw, "b"); len(f) != 2 || s == nil || s.Asked == nil || s.Asked.Refused ||
		!strings.Contains(s.Asked.Result, "did not confirm the failover in time") {
		t.Fatalf("failovers %v, status %+v", f, s)
	}
}

func TestStandoffStepAndHelpers(t *testing.T) {
	now := time.Unix(1797000000, 0)
	read := func(at time.Time, holder string, rev int64) storeView {
		return storeView{at: at, lockFound: holder != "", lockHolder: holder, lockRev: rev}
	}
	w := standoffStep(standoffWatch{}, read(now, "", 0), "b", 30*time.Second)
	if !w.since.Equal(now) {
		t.Fatalf("a read without a holder begins no run: %+v", w)
	}
	failed := storeView{at: now.Add(5 * time.Second), err: errStoreDown}
	if w2 := standoffStep(w, failed, "b", 30*time.Second); w2 != w {
		t.Fatalf("a failed read changed the watch: %+v", w2)
	}
	w = standoffStep(w, read(now.Add(10*time.Second), "a", 7), "b", 30*time.Second)
	w = standoffStep(w, read(now.Add(39*time.Second), "a", 7), "b", 30*time.Second)
	if !w.since.Equal(now) {
		t.Fatalf("a holding of 29 s ended the run: %+v", w)
	}
	w = standoffStep(w, read(now.Add(40*time.Second), "a", 8), "b", 30*time.Second)
	w = standoffStep(w, read(now.Add(69*time.Second), "a", 8), "b", 30*time.Second)
	if !w.since.Equal(now) {
		t.Fatalf("a new holding (another revision) counted from the first: %+v", w)
	}
	w.asks, w.next = 2, now.Add(time.Hour)
	w = standoffStep(w, read(now.Add(70*time.Second), "a", 8), "b", 30*time.Second)
	if !w.since.IsZero() || w.asks != 0 || !w.next.IsZero() {
		t.Fatalf("a holding of 30 s did not end the run and its back-off: %+v", w)
	}

	for n, want := range map[int]time.Duration{1: 2 * time.Minute, 2: 4 * time.Minute, 3: 8 * time.Minute, 4: 16 * time.Minute,
		5: 30 * time.Minute, 9: 30 * time.Minute} {
		if got := standoffBackoff(n); got != want {
			t.Errorf("back-off after %d: %v, want %v", n, got, want)
		}
	}

	for _, tc := range []struct {
		v     string
		found bool
		want  int64
		err   bool
	}{
		{"", false, 0, false},
		{"[]", true, 1, false},
		{`[[5,83886240,"no recovery target specified"]]`, true, 6, false},
		{`[[1,1,"a"],["7","2","b"]]`, true, 8, false},
		{`{"a":1}`, true, 0, true},
		{`[["x",1]]`, true, 0, true},
		{`[[]]`, true, 0, true},
	} {
		got, err := patroniClusterTimeline([]byte(tc.v), tc.found)
		if got != tc.want || (err != nil) != tc.err {
			t.Errorf("%q: %d, %v; want %d, error %v", tc.v, got, err, tc.want, tc.err)
		}
	}
}
