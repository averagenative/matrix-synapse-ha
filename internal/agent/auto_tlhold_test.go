package agent

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// D45's backstop: Led, the detection, the hold (auto_tlhold.go).

func TestTlLedNext(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	led := func(tl int64, e uint64, from string) *auto.TimelineLed {
		return &auto.TimelineLed{Timeline: tl, Epoch: e, At: t0, From: from}
	}
	res := func(tl int64, node string) *auto.TimelineRecord {
		return &auto.TimelineRecord{Timeline: tl, Node: node}
	}
	cur3 := led(3, 4, auto.TimelineLedPatroni)
	for _, c := range []struct {
		name      string
		cur       *auto.TimelineLed
		leaderTL  int64
		own, seen uint64
		rec       *auto.TimelineRecord
		rev, prev int64
		want      *auto.TimelineLed
		wantRev   int64
	}{
		{"nothing", nil, 0, 0, 4, nil, 0, 0, nil, 0},
		{"leads on 3", nil, 3, 0, 4, nil, 0, 0, led(3, 4, auto.TimelineLedPatroni), 0},
		{"leads on 3 and holds the record at 5", nil, 3, 5, 4, nil, 0, 0, led(3, 5, auto.TimelineLedPatroni), 0},
		{"still on 3: a later own claim raises the epoch", cur3, 3, 6, 5, nil, 0, 0, led(3, 6, auto.TimelineLedPatroni), 0},
		{"still on 3: another node's epoch does not", cur3, 3, 0, 9, nil, 0, 0, cur3, 0},
		{"leads on 5 now", cur3, 5, 0, 7, nil, 0, 0, led(5, 7, auto.TimelineLedPatroni), 0},
		{"a replica keeps Led", cur3, 0, 0, 9, nil, 0, 0, cur3, 0},
		{"own reservation, new revision", cur3, 0, 0, 6, res(4, "a"), 20, 10, led(4, 6, auto.TimelineLedReservation), 20},
		{"own reservation, first look", nil, 0, 0, 6, res(4, "a"), 20, 0, led(4, 6, auto.TimelineLedReservation), 20},
		{"own reservation, revision seen (after a rejoin)", nil, 0, 0, 6, res(4, "a"), 20, 20, nil, 20},
		{"another node's reservation", cur3, 0, 0, 6, res(4, "b"), 21, 20, cur3, 21},
		{"an agent's raise", cur3, 0, 0, 6, &auto.TimelineRecord{Timeline: 4, SeededBy: "a"}, 21, 20, cur3, 21},
		{"own reservation of the number it leads on", nil, 4, 0, 6, res(4, "a"), 21, 20, led(4, 6, auto.TimelineLedPatroni), 21},
		{"own reservation below Led", cur3, 0, 0, 6, res(2, "a"), 21, 20, cur3, 21},
		{"unreadable reservation", cur3, 0, 0, 6, nil, 21, 20, cur3, 21},
	} {
		got, rev := tlLedNext(c.cur, "a", c.leaderTL, c.own, c.seen, c.rec, c.rev, c.prev, t0)
		if rev != c.wantRev {
			t.Errorf("%s: revision %d, want %d", c.name, rev, c.wantRev)
		}
		switch {
		case (got == nil) != (c.want == nil):
			t.Errorf("%s: Led %+v, want %+v", c.name, got, c.want)
		case got != nil && *got != *c.want:
			t.Errorf("%s: Led %+v, want %+v", c.name, *got, *c.want)
		case c.want == c.cur && got != c.cur:
			t.Errorf("%s: an unchanged Led must be the same value", c.name)
		}
	}
}

func TestTlObservations(t *testing.T) {
	led := &auto.TimelineLed{Timeline: 3, Epoch: 4}
	at := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	sv := storeView{at: at, recFound: true, rec: leaderRecord{Node: "b", Epoch: 5}, lockFound: true, lockHolder: "b"}
	replica := patroniView{asked: true, status: patroni.NodeStatus{Role: "replica", State: "running"}}
	mod := func(f func(*storeView)) storeView { s := sv; f(&s); return s }
	for _, c := range []struct {
		name string
		led  *auto.TimelineLed
		v    patroniView
		sv   storeView
		want tlObservation
	}{
		{"collision", led, replica, sv, tlYes},
		{"no Led", nil, replica, sv, tlNo},
		{"store not read", led, replica, storeView{}, tlUnknown},
		{"no record", led, replica, mod(func(s *storeView) { s.recFound = false }), tlUnknown},
		{"this node holds the record", led, replica, mod(func(s *storeView) { s.rec.Node, s.lockHolder = "a", "a" }), tlNo},
		{"record not newer than Led", led, replica, mod(func(s *storeView) { s.rec.Epoch = 4 }), tlNo},
		{"lock free", led, replica, mod(func(s *storeView) { s.lockFound, s.lockHolder = false, "" }), tlNo},
		{"lock of another node", led, replica, mod(func(s *storeView) { s.lockHolder = "c" }), tlNo},
		{"Patroni not asked", led, patroniView{}, sv, tlUnknown},
		{"Patroni says leader", led, patroniView{asked: true, leader: true, status: patroni.NodeStatus{Role: "primary"}}, sv, tlNo},
	} {
		if got, _ := tlFromPoll("a", c.led, c.v, c.sv); got != c.want {
			t.Errorf("poll, %s: %d, want %d", c.name, got, c.want)
		}
	}
	cl := func(leader string, tl int64) patroni.Cluster {
		return patroni.Cluster{Leader: leader, Members: []patroni.Member{{Name: "a", Role: "replica", State: "streaming", Timeline: 3},
			{Name: leader, Role: "leader", State: "running", Timeline: tl}}}
	}
	for _, c := range []struct {
		name string
		cl   patroni.Cluster
		err  error
		want tlObservation
	}{
		{"b leads on Led's timeline", cl("b", 3), nil, tlYes},
		{"b leads on a higher one", cl("b", 4), nil, tlNo},
		{"another leader", cl("c", 3), nil, tlNo},
		{"timeline unknown", cl("b", 0), nil, tlUnknown},
		{"not asked", patroni.Cluster{}, errors.New("refused"), tlUnknown},
	} {
		if got := tlFromView(*led, "b", c.cl, c.err); got != c.want {
			t.Errorf("view, %s: %d, want %d", c.name, got, c.want)
		}
	}
	pg := postgres.Status{Running: true, InRecovery: true, Timeline: 3, WalReceiver: postgres.WalReceiver{ReceivedTLI: 3}}
	pgMod := func(f func(*postgres.Status)) postgres.Status { s := pg; f(&s); return s }
	for _, c := range []struct {
		name string
		st   postgres.Status
		err  error
		want tlObservation
	}{
		{"on Led's timeline", pg, nil, tlYes},
		{"no walreceiver", pgMod(func(s *postgres.Status) { s.WalReceiver = postgres.WalReceiver{} }), nil, tlYes},
		{"rewound: control still on 3, walreceiver on 4", pgMod(func(s *postgres.Status) { s.WalReceiver.ReceivedTLI = 4 }), nil, tlNo},
		{"control on 4", pgMod(func(s *postgres.Status) { s.Timeline = 4 }), nil, tlNo},
		{"a primary", pgMod(func(s *postgres.Status) { s.InRecovery = false }), nil, tlNo},
		{"not running", postgres.Status{}, nil, tlUnknown},
		{"not answering", pg, errors.New("held"), tlUnknown},
	} {
		if got := tlFromPostgres(*led, c.st, c.err); got != c.want {
			t.Errorf("postgres, %s: %d, want %d", c.name, got, c.want)
		}
	}
}

func TestTlStep(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	w, hold := tlStep(tlWatch{}, tlYes, "b", t0)
	if hold || w.first != t0 || w.leader != "b" {
		t.Fatalf("first observation: %+v %v", w, hold)
	}
	if w2, hold := tlStep(w, tlYes, "b", t0.Add(tlHoldSettle-time.Second)); hold || w2 != w {
		t.Fatalf("before the settle: %+v %v", w2, hold)
	}
	if w2, hold := tlStep(w, tlUnknown, "", t0.Add(tlHoldSettle)); hold || w2 != w {
		t.Fatalf("a tick without the facts: %+v %v", w2, hold)
	}
	if _, hold := tlStep(w, tlYes, "b", t0.Add(tlHoldSettle)); !hold {
		t.Fatal("no hold after two observations the settle apart")
	}
	if w2, hold := tlStep(w, tlNo, "b", t0.Add(tlHoldSettle)); hold || !w2.first.IsZero() {
		t.Fatalf("a contradicting tick must end the run: %+v %v", w2, hold)
	}
	if w2, hold := tlStep(w, tlYes, "c", t0.Add(tlHoldSettle)); hold || w2.leader != "c" || w2.first != t0.Add(tlHoldSettle) {
		t.Fatalf("another leader starts a new run: %+v %v", w2, hold)
	}
}

func TestRejoinDone(t *testing.T) {
	reinit := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	cl := patroni.Cluster{Leader: "b", Members: []patroni.Member{{Name: "a", Role: "replica", State: "streaming", Timeline: 4},
		{Name: "b", Role: "leader", State: "running", Timeline: 4}}}
	pg := postgres.Status{Running: true, InRecovery: true, Streaming: true, WalReceiver: postgres.WalReceiver{Status: "streaming",
		ReceivedTLI: 4}, StartTime: reinit.Add(20 * time.Second)}
	if !rejoinDone("a", cl, nil, pg, nil, reinit) {
		t.Fatal("a rebuilt replica streaming on the leader's timeline is not done")
	}
	clMod := func(f func(*patroni.Cluster)) patroni.Cluster {
		c := cl
		c.Members = append([]patroni.Member(nil), cl.Members...)
		f(&c)
		return c
	}
	pgMod := func(f func(*postgres.Status)) postgres.Status { s := pg; f(&s); return s }
	for _, c := range []struct {
		name   string
		cl     patroni.Cluster
		clErr  error
		st     postgres.Status
		reinit time.Time
	}{
		{"no reinitialization accepted", cl, nil, pg, time.Time{}},
		{"the old database, started before the reinitialization", cl, nil, pgMod(func(s *postgres.Status) {
			s.StartTime = reinit.Add(-time.Minute)
		}), reinit},
		{"start time unknown", cl, nil, pgMod(func(s *postgres.Status) { s.StartTime = time.Time{} }), reinit},
		{"walreceiver silent", cl, nil, pgMod(func(s *postgres.Status) { s.Streaming = false }), reinit},
		{"walreceiver on another timeline", cl, nil, pgMod(func(s *postgres.Status) { s.WalReceiver.ReceivedTLI = 3 }), reinit},
		{"Patroni: still creating the replica", clMod(func(c *patroni.Cluster) { c.Members[0].State = "creating replica" }), nil, pg, reinit},
		{"Patroni: on another timeline", clMod(func(c *patroni.Cluster) { c.Members[0].Timeline = 3 }), nil, pg, reinit},
		{"no leader", clMod(func(c *patroni.Cluster) { c.Leader = "" }), nil, pg, reinit},
		{"this node leads", clMod(func(c *patroni.Cluster) { c.Leader = "a" }), nil, pg, reinit},
		{"no cluster view", patroni.Cluster{}, errors.New("refused"), pg, reinit},
	} {
		if rejoinDone("a", c.cl, c.clErr, c.st, nil, c.reinit) {
			t.Errorf("%s: done", c.name)
		}
	}
}

// tlCollide sets up a world where a led on timeline 2, then b promoted on
// timeline 2 too and serves, and a's Patroni made a a replica of b that
// streams on 2: the collision the reservation exists to prevent.
func tlCollide(t *testing.T) (*autoWorld, *node, *node) {
	t.Helper()
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	aw.pat("a").set(func(p *fakePatroni) { p.timeline = 2 })
	a.pg.set(func(p *fakePG) { p.timeline = 2 })
	serving(t, aw, a)
	mustAutoTick(t, b)
	if led := ledOf(a); led == nil || led.Timeline != 2 || led.From != auto.TimelineLedPatroni || led.Epoch != 1 {
		t.Fatalf("a's Led: %+v", led)
	}
	aw.makeReplica("a")
	mustAutoTick(t, a)
	aw.makeLeader("b")
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 2 })
	b.pg.set(func(p *fakePG) { p.timeline = 2 })
	serving(t, aw, b)
	return aw, a, b
}

func ledOf(n *node) *auto.TimelineLed {
	l, _ := n.agent().tlPublished()
	return l
}

func holdOf(n *node) *auto.TimelineHold {
	_, h := n.agent().tlPublished()
	return h
}

// publishedHold is the hold in n's node record in the store.
func publishedHold(t *testing.T, aw *autoWorld, n *node) *auto.TimelineHold {
	t.Helper()
	aw.etcd.mu.Lock()
	kv, ok := aw.etcd.kv[NodeRecordPrefix(n.cfg.Auto.Cluster)+n.id]
	aw.etcd.mu.Unlock()
	if !ok {
		return nil
	}
	var r NodeRecord
	if err := json.Unmarshal(kv.val, &r); err != nil {
		t.Fatalf("node record: %v", err)
	}
	return r.TimelineHold
}

func TestAutoTimelineHold(t *testing.T) {
	fastOps(t)
	aw, a, b := tlCollide(t)
	mark := aw.mark()
	// Seen for 25 s: no hold yet.
	aw.ticks(t, a, 25, time.Second)
	if holdOf(a) != nil || hasEvent(aw.eventsSince(mark), "a:synapse-postgres.stop") {
		t.Fatalf("held before the settle: %+v", holdOf(a))
	}
	aw.ticks(t, a, 10, time.Second)
	h := holdOf(a)
	if h == nil || h.Timeline != 2 || h.Leader != "b" || h.Epoch != 2 {
		t.Fatalf("hold: %+v", h)
	}
	if running, _, _ := a.pg.snapshot(); !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.stop") || running {
		t.Fatalf("a's Postgres was not stopped:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	if p := publishedHold(t, aw, a); p == nil || p.Timeline != 2 || p.Leader != "b" {
		t.Fatalf("the node record does not show the hold: %+v", p)
	}
	// Patroni runs in the stopped container: it does not answer.
	aw.pat("a").set(func(p *fakePatroni) { p.err = errorString("connection refused") })
	aw.ticks(t, a, 1, time.Second)
	r := a.agent().Status(ctx)
	all := strings.Join(r.Problems, "\n")
	for _, want := range []string{"this node led on timeline 2, and Patroni then made it a replica of b", "Run `synha rejoin` here",
		"`synha promote --yes` here lets this node lead with its own database and loses every write b accepted since it took over (epoch 2 and after)",
		"kept stopped: this node is held for a timeline collision (D45)"} {
		if !strings.Contains(all, want) {
			t.Errorf("a's problems do not say %q:\n%s", want, all)
		}
	}
	if r.Healthy {
		t.Error("a is healthy while held")
	}
	if rb := b.agent().Status(ctx); !strings.Contains(strings.Join(rb.Problems, "\n"), "a is held (D45): it led on timeline 2") {
		t.Errorf("b's status does not name a's hold: %v", rb.Problems)
	}
	// Started by hand: stopped again; and no start path of synha's starts it.
	a.fake.SetRunning("synapse-postgres", true)
	a.pg.set(func(p *fakePG) { p.running = true })
	mark = aw.mark()
	aw.ticks(t, a, 3, time.Second)
	if ev := aw.eventsSince(mark); !hasEvent(ev, "a:synapse-postgres.stop") || hasEvent(ev, "a:synapse-postgres.start") {
		t.Fatalf("a container started by hand while held:\n%s", strings.Join(ev, "\n"))
	}
	// An agent restart keeps the hold.
	aw.restartAuto(a)
	mark = aw.mark()
	aw.ticks(t, a, 5, time.Second)
	if holdOf(a) == nil || hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("after an agent restart: hold %+v\n%s", holdOf(a), strings.Join(aw.eventsSince(mark), "\n"))
	}
	// Nothing says the stopped container is an operator's to start.
	aw.ticks(t, a, 35, time.Second)
	for _, w := range a.agent().Status(ctx).Warnings {
		if strings.Contains(w.Message, "does not say that synha stopped it") {
			t.Fatalf("while held: %s", w.Message)
		}
	}
	// promote --yes while b holds the lock: refused.
	if _, err := a.agent().Promote(ctx, PromoteRequest{Confirm: true}); err == nil || !strings.Contains(err.Error(), "run `synha rejoin` here") {
		t.Fatalf("promote while b leads: %v", err)
	}

	// `synha rejoin`: the prompt names the hold; then the container starts,
	// Patroni reinitializes, and the rebuilt replica ends the hold and Led.
	_, err := a.agent().Rejoin(ctx, RejoinRequest{})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "held for a timeline collision (D45)") {
		t.Fatalf("rejoin prompt: %v", err)
	}
	aw.pat("a").set(func(p *fakePatroni) { p.timeline = 2 })
	mark = aw.mark()
	res, err := a.agent().Rejoin(ctx, RejoinRequest{Confirm: true})
	if err != nil || !res.Streaming || res.Leader != "b" {
		t.Fatalf("rejoin: %+v %v", res, err)
	}
	ev := aw.eventsSince(mark)
	start, reinit := indexOf(ev, "a:synapse-postgres.start"), indexOf(ev, "a:patroni.reinitialize")
	if start < 0 || reinit < start {
		t.Fatalf("the rejoin must start the container, then reinitialize:\n%s", strings.Join(ev, "\n"))
	}
	if holdOf(a) != nil || ledOf(a) != nil || publishedHold(t, aw, a) != nil {
		t.Fatalf("after the rejoin: hold %+v, Led %+v, published %+v", holdOf(a), ledOf(a), publishedHold(t, aw, a))
	}
	// No hold again on the rebuilt replica of b on 2.
	mark = aw.mark()
	aw.ticks(t, a, 40, time.Second)
	if holdOf(a) != nil || hasEvent(aw.eventsSince(mark), "a:synapse-postgres.stop") {
		t.Fatalf("held again after the rejoin: %+v", holdOf(a))
	}
	aw.assertNoViolations(t)
}

// A failover on a new timeline, the normal case, holds nothing; nor does a
// collision that a tick in the middle contradicts.
func TestAutoTimelineNoHold(t *testing.T) {
	t.Run("new timeline", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		aw.pat("a").set(func(p *fakePatroni) { p.timeline = 2 })
		a.pg.set(func(p *fakePG) { p.timeline = 2 })
		serving(t, aw, a)
		aw.makeReplica("a")
		mustAutoTick(t, a)
		aw.makeLeader("b") // on 3
		serving(t, aw, b)
		aw.pat("a").set(func(p *fakePatroni) { p.timeline = 3 })
		mark := aw.mark()
		aw.ticks(t, a, 60, time.Second)
		if holdOf(a) != nil || hasEvent(aw.eventsSince(mark), "a:synapse-postgres.stop") {
			t.Fatalf("held after a failover on a new timeline: %+v", holdOf(a))
		}
		if led := ledOf(a); led == nil || led.Timeline != 2 {
			t.Fatalf("Led %+v", led)
		}
	})
	t.Run("contradicted in between", func(t *testing.T) {
		aw, a, _ := tlCollide(t)
		aw.ticks(t, a, 20, time.Second)
		// One tick shows a's walreceiver on 3: the run starts again.
		aw.pat("a").set(func(p *fakePatroni) { p.timeline = 3 })
		aw.ticks(t, a, 1, time.Second)
		aw.pat("a").set(func(p *fakePatroni) { p.timeline = 2 })
		aw.ticks(t, a, 20, time.Second)
		if holdOf(a) != nil {
			t.Fatalf("held 20 s after a contradicting tick: %+v", holdOf(a))
		}
		aw.ticks(t, a, 15, time.Second)
		if holdOf(a) == nil {
			t.Fatal("not held 35 s after the run started again")
		}
	})
}

// The reservation naming this node is a source of Led of its own: a
// promotion that lives shorter than a tick (d44-deg2: 0.7 s) is recorded.
func TestAutoTimelineLedFromReservation(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if led := ledOf(b); led != nil {
		t.Fatalf("b never led: Led %+v", led)
	}
	// b's hook reserved 5; its promotion ended before b's next tick.
	aw.etcd.put(auto.TimelineKey(b.cfg.Auto.Cluster), []byte(`{"timeline":5,"node":"b","nonce":"n","at":1797000000}`))
	aw.ticks(t, b, 1, time.Second)
	led := ledOf(b)
	if led == nil || led.Timeline != 5 || led.From != auto.TimelineLedReservation || led.Epoch != 1 {
		t.Fatalf("Led from b's reservation: %+v", led)
	}
	// Another node's reservation is not b's.
	aw.etcd.put(auto.TimelineKey(b.cfg.Auto.Cluster), []byte(`{"timeline":6,"node":"a","nonce":"m","at":1797000001}`))
	aw.ticks(t, b, 1, time.Second)
	if l := ledOf(b); l == nil || l.Timeline != 5 {
		t.Fatalf("Led after a's reservation: %+v", l)
	}
}

// `synha promote --yes` ends a hold while no member holds the lock (the node
// the hold names is lost), accepting the loss.
func TestAutoTimelineHoldPromote(t *testing.T) {
	fastOps(t)
	aw, a, b := tlCollide(t)
	aw.ticks(t, a, 35, time.Second)
	if holdOf(a) == nil {
		t.Fatal("not held")
	}
	// b is lost: nobody holds the lock, and a's Patroni, stopped, takes none.
	aw.makeReplica("b")
	aw.pat("b").set(func(p *fakePatroni) { p.err = errorString("connection refused") })
	b.fake.SetRunning("synapse", false)
	aw.ticks(t, a, 5, time.Second)
	if holdOf(a) == nil {
		t.Fatal("the hold ended by itself")
	}
	_, err := a.agent().Promote(ctx, PromoteRequest{})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "loses every write b accepted since it took over, at epoch 2 and after") {
		t.Fatalf("promote prompt: %v", err)
	}
	mark := aw.mark()
	res, err := a.agent().Promote(ctx, PromoteRequest{Confirm: true})
	if err != nil || !strings.Contains(res.Message, "ended the timeline hold of a") {
		t.Fatalf("promote: %+v %v", res, err)
	}
	if holdOf(a) != nil || publishedHold(t, aw, a) != nil || !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("after promote --yes: hold %+v, published %+v\n%s", holdOf(a), publishedHold(t, aw, a),
			strings.Join(aw.eventsSince(mark), "\n"))
	}
}

// The leader reports a node whose published Led is the very timeline it runs
// on, by its own Postgres's current WAL file (D45): both promotions took the
// number.
func TestAutoTimelineLeaderSide(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	// Patroni's view still says 3; a's WAL is on 4.
	a.pg.set(func(p *fakePG) { p.timeline = 4 })
	aw.pat("a").set(func(p *fakePatroni) { p.timeline = 3 })
	serving(t, aw, a)
	mustAutoTick(t, b)
	publish := func(tl int64) {
		rec, _ := json.Marshal(NodeRecord{Node: "b", Mode: "auto", Led: &auto.TimelineLed{Timeline: tl, Epoch: 1}})
		aw.etcd.put(NodeRecordPrefix(a.cfg.Auto.Cluster)+"b", rec)
	}
	publish(4)
	r := a.agent().Status(ctx)
	all := strings.Join(r.Problems, "\n")
	for _, want := range []string{"b led on timeline 4, the timeline the leader a runs on", "Run `synha rejoin` on b"} {
		if !strings.Contains(all, want) {
			t.Errorf("a's problems do not say %q:\n%s", want, all)
		}
	}
	if r.Auto.Timeline == nil || r.Auto.Timeline.Level != auto.TimelineProblem {
		t.Errorf("timeline status %+v", r.Auto.Timeline)
	}
	// Led on 3, which Patroni's view shows: not the leader's timeline.
	publish(3)
	if r := a.agent().Status(ctx); strings.Contains(strings.Join(r.Problems, "\n"), "b led on timeline") {
		t.Errorf("reported for a Led below the leader's exact timeline: %v", r.Problems)
	}
}

// The hold keeps the container stopped against a restart the watchdog left
// pending, except while a rejoin runs.
func TestAutoTimelineHoldPendingRestart(t *testing.T) {
	aw, a, _ := tlCollide(t)
	aw.ticks(t, a, 35, time.Second)
	if holdOf(a) == nil {
		t.Fatal("not held")
	}
	a.agent().autoNote(func(s *autoStateDisk) { s.PostgresRestartPending = true })
	mark := aw.mark()
	aw.ticks(t, a, 3, time.Second)
	if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatal("a pending restart started the container while held")
	}
	// Started by hand while held: the hold stops it again, and the restart
	// stays pending (it is not the restart the kill left, and the hold's
	// end may need it); fenceRestart is not reached.
	a.fake.SetRunning("synapse-postgres", true)
	a.pg.set(func(p *fakePG) { p.running = true })
	aw.ticks(t, a, 1, time.Second)
	a.agent().am.mu.Lock()
	pending := a.agent().am.disk.PostgresRestartPending
	a.agent().am.mu.Unlock()
	if !pending || a.fake.Running("synapse-postgres") {
		t.Fatalf("started by hand while held: restart pending %v, running %v\n%s", pending, a.fake.Running("synapse-postgres"),
			strings.Join(aw.eventsSince(mark), "\n"))
	}
	mark = aw.mark()
	a.agent().autoNote(func(s *autoStateDisk) { s.Rejoining = aw.clock.now() })
	aw.ticks(t, a, 2, time.Second)
	if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.start") {
		t.Fatalf("the pending restart did not happen while a rejoin runs:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
}

// counterRevOf is the highest reservation revision n looked at.
func counterRevOf(n *node) int64 {
	am := n.agent().am
	am.mu.Lock()
	defer am.mu.Unlock()
	return am.disk.TimelineCounterRev
}

// An acknowledged store counts its revisions from the start again, and so
// does the reservation: AcceptStore forgets the highest revision this node
// looked at, or its hook's reservations in the new store, at revisions below
// it, would never record Led.
func TestAutoAcceptStoreResetsTheReservationRevision(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	key := auto.TimelineKey(b.cfg.Auto.Cluster)
	aw.etcd.mu.Lock()
	aw.etcd.rev = 1000
	aw.etcd.mu.Unlock()
	aw.etcd.put(key, []byte(`{"timeline":3,"node":"a","nonce":"n","at":1797000000}`))
	aw.ticks(t, b, 1, time.Second)
	if rev := counterRevOf(b); rev <= 1000 {
		t.Fatalf("b looked at the reservation at revision %d, want above 1000", rev)
	}
	// etcd comes back empty as a new cluster, its revisions from the start,
	// and b acknowledges it.
	aw.etcd.recreate(7002)
	aw.etcd.mu.Lock()
	aw.etcd.rev = 0
	aw.etcd.mu.Unlock()
	acceptStore(t, aw, b, 0)
	if rev := counterRevOf(b); rev != 0 {
		t.Fatalf("after the acknowledgement b keeps the reservation revision %d", rev)
	}
	// b's hook reserves 4 in the new store, at a revision below 1000.
	aw.etcd.put(key, []byte(`{"timeline":4,"node":"b","nonce":"m","at":1797000100}`))
	aw.ticks(t, b, 1, time.Second)
	if led := ledOf(b); led == nil || led.Timeline != 4 || led.From != auto.TimelineLedReservation {
		t.Fatalf("Led from b's reservation in the new store: %+v", led)
	}
}

// A rejoin, held or not, whose copy does not complete is reported stalled
// tlRejoinBound after Patroni accepted the reinitialization, once in the log
// and in status with what to do. It goes on: nothing is stopped, the
// detection stays quiet, and a copy that completes later ends it.
func TestAutoTimelineRejoinStalled(t *testing.T) {
	fastOps(t)
	autoRejoinWait = 200 * time.Millisecond
	bound := tlRejoinBound
	tlRejoinBound = 3 * time.Minute
	t.Cleanup(func() { tlRejoinBound = bound })
	for _, held := range []bool{true, false} {
		t.Run(map[bool]string{true: "held", false: "not held"}[held], func(t *testing.T) {
			aw, a, _ := tlCollide(t)
			if held {
				aw.ticks(t, a, 35, time.Second)
				if holdOf(a) == nil {
					t.Fatal("not held")
				}
			}
			// Patroni accepts the reinitialization; its copy does not
			// complete.
			aw.pat("a").set(func(p *fakePatroni) {
				p.onReinit = func() {
					aw.pat("a").set(func(p *fakePatroni) { p.state = "creating replica" })
					a.pg.set(func(p *fakePG) { p.running = false })
				}
			})
			res, err := a.agent().Rejoin(ctx, RejoinRequest{Confirm: true})
			if err != nil || res.Streaming || len(res.Warnings) == 0 {
				t.Fatalf("rejoin: %+v %v", res, err)
			}
			mark := aw.mark()
			aw.ticks(t, a, 34, 5*time.Second)
			r := a.agent().Status(ctx)
			all := strings.Join(r.Problems, "\n")
			if rj := r.Auto.Rejoin; rj == nil || rj.Reinitialized.IsZero() || rj.Stalled || strings.Contains(all, "A rejoin does not complete") {
				t.Fatalf("170 s after the reinitialization: %+v\n%s", r.Auto.Rejoin, all)
			}
			aw.ticks(t, a, 3, 5*time.Second)
			r = a.agent().Status(ctx)
			all = strings.Join(r.Problems, "\n")
			for _, want := range []string{"Patroni accepted its reinitialization at", "Patroni reports it \"creating replica\"",
				"runbook \"A rejoin does not complete\"", "the timeline collision check (D45) is off on this node"} {
				if !strings.Contains(all, want) {
					t.Errorf("a's problems do not say %q:\n%s", want, all)
				}
			}
			if held != strings.Contains(all, "the pre_promote hook here refuses a promotion") {
				t.Errorf("the hold, held %v:\n%s", held, all)
			}
			if rj := r.Auto.Rejoin; rj == nil || !rj.Stalled || r.Healthy {
				t.Errorf("stalled: %+v, healthy %v", rj, r.Healthy)
			}
			aw.ticks(t, a, 5, 5*time.Second)
			if n := strings.Count(a.logs.String(), "a `synha rejoin` began here at"); n != 1 {
				t.Errorf("the stalled rejoin is in the log %d times, want once", n)
			}
			ev := aw.eventsSince(mark)
			if hasEvent(ev, "a:synapse-postgres.stop") || (held && publishedHold(t, aw, a) == nil) || (!held && holdOf(a) != nil) {
				t.Fatalf("while stalled: hold %+v, published %+v\n%s", holdOf(a), publishedHold(t, aw, a), strings.Join(ev, "\n"))
			}
			// The copy completes: the rejoin ends, and with it Led and any
			// hold.
			aw.pat("a").set(func(p *fakePatroni) { p.state = "streaming" })
			a.pg.set(func(p *fakePG) { p.running = true })
			aw.ticks(t, a, 2, time.Second)
			r = a.agent().Status(ctx)
			all = strings.Join(r.Problems, "\n")
			if r.Auto.Rejoin != nil || holdOf(a) != nil || ledOf(a) != nil || strings.Contains(all, "rejoin") {
				t.Fatalf("after the copy: rejoin %+v, hold %+v, Led %+v\n%s", r.Auto.Rejoin, holdOf(a), ledOf(a), all)
			}
		})
	}
}
