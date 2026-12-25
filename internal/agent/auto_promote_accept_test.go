package agent

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// newerReservation sets up the G2 case (D49): a led on timeline 6 and is
// lost; b, the old leader on 5, was never rewound onto 6, and no member
// holds the lock. It returns the reservation's mod revision.
func newerReservation(t *testing.T) (*autoWorld, *node, *node, int64) {
	t.Helper()
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.makeReplica("a")
	a.fake.SetRunning("synapse", false)
	a.pg.set(func(p *fakePG) { p.running = false })
	aw.pat("a").set(func(p *fakePatroni) { p.absent, p.err = true, errInjected })
	aw.pat("b").set(func(p *fakePatroni) { p.timeline = 5 })
	aw.etcd.setMemberDown("a", true)
	aw.etcd.put(auto.TimelineKey(b.cfg.Auto.Cluster), []byte(`{"timeline":6,"node":"a","nonce":"n","at":1797000000}`))
	return aw, a, b, counterRev(aw, b)
}

func counterRev(aw *autoWorld, n *node) int64 {
	aw.etcd.mu.Lock()
	defer aw.etcd.mu.Unlock()
	return aw.etcd.kv[auto.TimelineKey(n.cfg.Auto.Cluster)].mod
}

// publishedAcceptance is the acceptance in n's node record in the store.
func publishedAcceptance(t *testing.T, aw *autoWorld, n *node) *auto.PromoteAcceptance {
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
	return r.PromoteAccepted
}

// Status names the reservation as the reason, and `synha promote --yes`
// publishes the acceptance in the node record before it asks Patroni; the
// tick ends it once the promotion reserved a new number.
func TestAutoPromoteOverANewerReservation(t *testing.T) {
	fastOps(t)
	aw, _, b, rev := newerReservation(t)
	mustAutoTick(t, b)
	r := b.agent().Status(ctx)
	for _, want := range []string{"the timeline reservation 6 (a's promotion reserved it) is above the timeline of b (on timeline 5)",
		"check_timeline and the pre_promote hook, D49", "Start a again", "run `synha rejoin` on it",
		"If a is lost, run `synha promote --yes` on the replica"} {
		if !strings.Contains(r.Auto.PromotionWithheld, want) {
			t.Errorf("promotion_withheld does not say %q: %s", want, r.Auto.PromotionWithheld)
		}
	}
	if !strings.Contains(warningText(b, wAutoLock), "timeline reservation 6") {
		t.Errorf("warning %q", warningText(b, wAutoLock))
	}

	_, err := b.agent().Promote(ctx, PromoteRequest{})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "The timeline reservation is 6, above this node's timeline 5: a may have "+
		"accepted writes on timeline 6 that this node never received, and they are lost too (D49).") {
		t.Fatalf("prompt: %v", err)
	}
	if publishedAcceptance(t, aw, b) != nil || b.agent().promoteAccepted() != nil {
		t.Fatal("an acceptance before the confirmation")
	}
	var seen *auto.PromoteAcceptance
	aw.pat("b").set(func(p *fakePatroni) {
		p.onFailover = func(string) {
			// What the hook reads when Patroni promotes: then it reserves 7.
			seen = publishedAcceptance(t, aw, b)
			aw.makeLeader("b")
			aw.etcd.put(auto.TimelineKey(b.cfg.Auto.Cluster), []byte(`{"timeline":7,"node":"b","nonce":"m","at":1797000100}`))
		}
	})
	stop := background(t, aw, b, 500*time.Millisecond)
	res, err := b.agent().Promote(ctx, PromoteRequest{Confirm: true})
	stop()
	if err != nil || !res.SynapseRunning {
		t.Fatalf("promote: %+v %v", res, err)
	}
	if seen == nil || seen.Timeline != 6 || seen.Node != "a" || seen.CounterRevision != rev || seen.Until <= seen.At {
		t.Fatalf("the acceptance Patroni's hook saw: %+v (counter revision %d)", seen, rev)
	}
	// One-shot: the reservation changed, so the tick ended it.
	mustAutoTick(t, b)
	if b.agent().promoteAccepted() != nil || publishedAcceptance(t, aw, b) != nil {
		t.Fatalf("after the promotion: %+v, published %+v", b.agent().promoteAccepted(), publishedAcceptance(t, aw, b))
	}
	aw.assertNoViolations(t)
}

// The acceptance ends when it expires, and stays while the reservation it
// names stands.
func TestAutoPromoteAcceptanceExpires(t *testing.T) {
	fastOps(t)
	aw, _, b, _ := newerReservation(t)
	mustAutoTick(t, b)
	// Patroni answers the failover with its "status unknown", and does not
	// promote (the hook refused, say).
	aw.pat("b").set(func(p *fakePatroni) {
		p.failoverErr = &patroni.APIError{Method: "POST", Path: "/failover", Status: 503, Message: "Failover status unknown"}
	})
	res, err := b.agent().Promote(ctx, PromoteRequest{Confirm: true})
	if err != nil || res.SynapseRunning || !strings.Contains(res.Message, "Patroni has not promoted b") ||
		!strings.Contains(strings.Join(res.Warnings, "\n"), "did not confirm the failover in time") {
		t.Fatalf("promote: %+v %v", res, err)
	}
	if publishedAcceptance(t, aw, b) == nil {
		t.Fatal("no acceptance published")
	}
	aw.ticks(t, b, 5, time.Minute)
	if acc := b.agent().promoteAccepted(); acc == nil {
		t.Fatal("ended while the reservation stands, before it expired")
	}
	if r := b.agent().Status(ctx); !strings.Contains(r.Auto.PromotionWithheld, "`synha promote --yes` on this node accepted that until") ||
		r.Auto.Timeline == nil || r.Auto.Timeline.PromoteAccepted == nil {
		t.Errorf("status with the acceptance: %s; timeline %+v", r.Auto.PromotionWithheld, r.Auto.Timeline)
	}
	aw.ticks(t, b, 6, time.Minute)
	if b.agent().promoteAccepted() != nil || publishedAcceptance(t, aw, b) != nil {
		t.Fatal("not ended after it expired")
	}
}

// A reservation that is this node's own, or not above its timeline, adds
// nothing to the prompt; a refused publication refuses the promotion.
func TestAutoPromoteAcceptanceCases(t *testing.T) {
	if p := newerReservationPrompt(&auto.PromoteAcceptance{Timeline: 5, Node: "a"}, 5); p != "" {
		t.Errorf("not above: %q", p)
	}
	if p := newerReservationPrompt(nil, 5); p != "" {
		t.Errorf("none: %q", p)
	}
	if p := newerReservationPrompt(&auto.PromoteAcceptance{Timeline: 6}, 0); !strings.Contains(p, "above this node's timeline (Patroni "+
		"does not report it): the node that led on it may have accepted") {
		t.Errorf("a raise over an unknown timeline: %q", p)
	}

	fastOps(t)
	aw, _, b, _ := newerReservation(t)
	mustAutoTick(t, b)
	aw.etcd.fault("b", "down")
	if _, err := b.agent().Promote(ctx, PromoteRequest{Confirm: true}); err == nil || !strings.Contains(err.Error(), "could not publish the acceptance") {
		t.Fatalf("with the record's write refused: %v", err)
	}
	if len(aw.pat("b").failovers) != 0 || b.agent().promoteAccepted() != nil {
		t.Fatalf("asked Patroni (%v) or kept the acceptance (%+v)", aw.pat("b").failovers, b.agent().promoteAccepted())
	}
	// b's own reservation: no acceptance.
	aw.etcd.put(auto.TimelineKey(b.cfg.Auto.Cluster), []byte(`{"timeline":6,"node":"b","nonce":"n","at":1797000000}`))
	if acc := b.agent().promoteAcceptanceOf(b.agent().readStore(ctx, b.agent().am.etcd)); acc != nil {
		t.Errorf("for b's own reservation: %+v", acc)
	}
}

// The reserver runs as a replica on its timeline and does not take the lock
// (Patroni defers to the refused replica, ahead in WAL): status says to
// promote the reserver.
func TestPromotionWithheldNewerReserverRuns(t *testing.T) {
	aw := newAutoWorld(t)
	b := aw.addData("b", autoOpts{})
	cl := patroni.Cluster{Members: []patroni.Member{
		{Name: "a", Role: "replica", State: "streaming", Timeline: 6, LagBytes: 0},
		{Name: "b", Role: "replica", State: "running", Timeline: 5, LagBytes: 0},
	}}
	counter := etcdgw.KV{Value: []byte(`{"timeline":6,"node":"a","nonce":"n","at":1}`), ModRevision: 9}
	msg := b.agent().promotionWithheldNewer(cl, counter, nil)
	for _, want := range []string{"above the timeline of b (on timeline 5)", "a runs on that timeline but does not take the lock",
		"run `synha promote --yes` on a, which has the newest timeline",
		"The agent on a asks Patroni for a failover to it once no member has held the lock for 50s (D53)",
		"run `synha rejoin` on it once a leads"} {
		if !strings.Contains(msg, want) {
			t.Errorf("does not say %q: %s", want, msg)
		}
	}
	if strings.Contains(msg, "Start a again") {
		t.Errorf("tells to start a running node: %s", msg)
	}
	// Nobody behind: nothing to say.
	cl.Members[1].Timeline = 6
	if msg := b.agent().promotionWithheldNewer(cl, counter, nil); msg != "" {
		t.Errorf("no replica behind: %s", msg)
	}
}
