package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// fastOps shortens the waits of the auto-mode operations.
func fastOps(t *testing.T) {
	t.Helper()
	poll, serve, rejoin := autoOpPoll, autoServeWait, autoRejoinWait
	autoOpPoll, autoServeWait, autoRejoinWait = 2*time.Millisecond, 5*time.Second, 5*time.Second
	t.Cleanup(func() { autoOpPoll, autoServeWait, autoRejoinWait = poll, serve, rejoin })
}

// background ticks n until the returned function is called, advancing the
// clock by step before each tick.
func background(t *testing.T, aw *autoWorld, n *node, step time.Duration) func() {
	t.Helper()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
			aw.clock.advance(step)
			_ = n.agent().AutoOnce(context.Background())
		}
	}()
	return func() { close(stop); wg.Wait() }
}

func peered(aw *autoWorld) (*node, *node) {
	pa := &PeerInfo{NodeID: "a", APIAddress: "10.0.0.1:7480", PostgresAddress: "10.0.0.1:5432", SyncTarget: "10.0.0.1:2222"}
	pb := &PeerInfo{NodeID: "b", APIAddress: "10.0.0.2:7480", PostgresAddress: "10.0.0.2:5432", SyncTarget: "10.0.0.2:2222"}
	a := aw.addData("a", autoOpts{leader: true, peer: pb, token: "tok"})
	b := aw.addData("b", autoOpts{peer: pa, token: "tok"})
	// The peer API is not served in these tests: the record is the
	// evidence that b serves.
	for _, n := range []*node{a, b} {
		n.agent().mu.Lock()
		n.agent().peer = nil
		n.agent().mu.Unlock()
	}
	return a, b
}

func TestAutoSwitchover(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.pat("a").set(func(p *fakePatroni) {
		p.onSwitchover = func(_, _ string) {
			aw.makeReplica("a")
			aw.makeLeader("b")
		}
	})
	mark := aw.mark()
	stop := background(t, aw, b, 10*time.Millisecond)
	res, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	stop()
	if err != nil {
		t.Fatalf("switchover: %v\n%s", err, strings.Join(aw.eventsSince(mark), "\n"))
	}
	if res.OldLeader != "a" || res.NewLeader != "b" || res.Epoch != 2 {
		t.Fatalf("result %+v", res)
	}
	ev := aw.eventsSince(mark)
	// The machine releases as soon as Synapse is confirmed stopped; the
	// final sync comes before Patroni is asked.
	assertOrder(t, ev, "a:synapse.stop", "a:released@1", "a:patroni.switchover:a->b", "b:epoch@2", "b:synapse.start")
	assertOrder(t, ev, "a:synapse.stop", "a:sync", "a:patroni.switchover:a->b")
	// No wait: b started in the tick of its claim, well inside a second.
	if !b.synapseRunning() || hasWarning(b, wAutoWait) {
		t.Fatal("b waited for a lease after a planned switchover")
	}
	aw.assertNoViolations(t)
	// a's loop now finds itself a replica and stays down.
	aw.ticks(t, a, 3, time.Second)
	if a.synapseRunning() {
		t.Fatal("a started Synapse again")
	}
	// Leadership comes back within a minute (a switchover back): the
	// handover a requested is over, and it claims at once.
	aw.makeReplica("b")
	aw.ticks(t, b, 1, time.Second)
	aw.makeLeader("a")
	servingWithin(t, aw, a, 2)
	aw.assertNoViolations(t)
}

// Seen in the end-to-end suite under load: Patroni's answer to the
// switchover is lost (its switchover takes longer than the request's
// timeout), and while it stops Postgres it says no although it still holds
// the lock. The switchover goes on waiting for the lock to move; it does not
// report that the lock stayed.
func TestAutoSwitchoverSlowPatroniAnswerLost(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.pat("a").set(func(p *fakePatroni) {
		p.switchoverErr = errTestHung
		p.onSwitchover = func(_, _ string) {
			// Stopping Postgres, the lock still held; it moves 300 ms later.
			aw.pat("a").set(func(p *fakePatroni) { p.state = "stopping" })
			go func() {
				time.Sleep(300 * time.Millisecond)
				aw.makeReplica("a")
				aw.makeLeader("b")
			}()
		}
	})
	stopA := background(t, aw, a, 10*time.Millisecond)
	stopB := background(t, aw, b, 10*time.Millisecond)
	res, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	stopA()
	stopB()
	if err != nil {
		t.Fatalf("switchover with a lost answer and a slow Patroni: %v\n%s", err, strings.Join(aw.eventsCopy(), "\n"))
	}
	if res.NewLeader != "b" || !b.synapseRunning() || a.synapseRunning() {
		t.Fatalf("result %+v, b running %v, a running %v", res, b.synapseRunning(), a.synapseRunning())
	}
	aw.assertNoViolations(t)
}

// Patroni accepts the switchover but does not carry it out: once the hold
// is over and Patroni still reports this node the running primary, the
// command says plainly that the switchover did not happen and that the node
// serves again, and it does.
func TestAutoSwitchoverNotCarriedOut(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	stopA := background(t, aw, a, 200*time.Millisecond)
	stopB := background(t, aw, b, 200*time.Millisecond)
	_, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	stopA()
	stopB()
	if err == nil || !strings.Contains(err.Error(), "did not happen") || !strings.Contains(err.Error(), "serves again") {
		t.Fatalf("switchover that Patroni did not carry out: %v", err)
	}
	servingWithin(t, aw, a, 3)
	if b.synapseRunning() {
		t.Fatal("b runs Synapse")
	}
	aw.assertNoViolations(t)
}

func TestAutoSwitchoverRefusedResumes(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.pat("a").set(func(p *fakePatroni) {
		p.switchoverErr = &patroni.APIError{Method: "POST", Path: "/switchover", Status: 412, Message: "switchover is not possible: no good candidates have been found"}
	})
	_, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	if err == nil || !strings.Contains(err.Error(), "started here again") {
		t.Fatalf("err = %v", err)
	}
	if a.synapseRunning() {
		t.Fatal("Synapse running during the aborted switchover")
	}
	// The record a released is over; a claims the next epoch without a wait.
	servingWithin(t, aw, a, 2)
	if r := aw.etcd.record(); r != (leaderRecord{Node: "a", Epoch: 2}) {
		t.Fatalf("record %+v", r)
	}
	aw.assertNoViolations(t)
}

func TestAutoSwitchoverRefusals(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	mark := aw.mark()
	if _, err := b.agent().Switchover(ctx, SwitchoverRequest{}); err == nil || !strings.Contains(err.Error(), "run `synha switchover` on the leader") {
		t.Fatalf("on the standby: %v", err)
	}
	aw.pat("b").set(func(p *fakePatroni) { p.lag = 64 << 20 })
	if _, err := a.agent().Switchover(ctx, SwitchoverRequest{}); err == nil || !strings.Contains(err.Error(), "bytes behind") {
		t.Fatalf("lagging standby: %v", err)
	}
	if ev := aw.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("a refused switchover changed something:\n%s", strings.Join(ev, "\n"))
	}
}

func TestAutoPromote(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)

	if res, err := a.agent().Promote(ctx, PromoteRequest{}); err != nil || !res.NothingToDo {
		t.Fatalf("on the leader: %+v %v", res, err)
	}
	if _, err := b.agent().Promote(ctx, PromoteRequest{Confirm: true}); err == nil || !strings.Contains(err.Error(), "a holds the leader lock") {
		t.Fatalf("while a holds the lock: %v", err)
	}
	// a's site is lost, containers and all; Patroni withholds b's
	// promotion.
	aw.makeReplica("a")
	a.fake.SetRunning("synapse", false)
	a.pg.set(func(p *fakePG) { p.running = false })
	aw.pat("a").set(func(p *fakePatroni) { p.absent, p.err = true, errInjected })
	aw.pat("b").set(func(p *fakePatroni) { p.lag = 64 << 20 })
	aw.etcd.setMemberDown("a", true)
	aw.etcd.setMemberDown("w", true)
	if _, err := b.agent().Promote(ctx, PromoteRequest{Confirm: true}); err == nil || !strings.Contains(err.Error(), "no quorum") {
		t.Fatalf("without quorum: %v", err)
	}
	aw.etcd.setMemberDown("w", false)
	_, err := b.agent().Promote(ctx, PromoteRequest{})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "67108864 bytes behind") {
		t.Fatalf("without confirmation: %v", err)
	}
	if aw.pat("b").switchoverCount() != 0 || len(aw.pat("b").failovers) != 0 {
		t.Fatal("asked Patroni before the confirmation")
	}
	aw.pat("b").set(func(p *fakePatroni) {
		p.onFailover = func(string) { aw.makeLeader("b") }
	})
	stop := background(t, aw, b, 500*time.Millisecond)
	res, err := b.agent().Promote(ctx, PromoteRequest{Confirm: true})
	stop()
	if err != nil || !res.SynapseRunning || res.Epoch != 2 || res.OldLeader != "a" || res.LagBytesAtLastContact != 64<<20 {
		t.Fatalf("promote: %+v %v", res, err)
	}
	aw.assertNoViolations(t)
}

func TestAutoRejoin(t *testing.T) {
	fastOps(t)
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if _, err := a.agent().Rejoin(ctx, RejoinRequest{Confirm: true}); err == nil || !strings.Contains(err.Error(), "holds the leader lock") {
		t.Fatalf("on the leader: %v", err)
	}
	_, err := b.agent().Rejoin(ctx, RejoinRequest{})
	var ce *ConfirmationRequiredError
	if !errors.As(err, &ce) || !strings.Contains(ce.Prompt, "deletes this node's database") {
		t.Fatalf("without confirmation: %v", err)
	}
	aw.pat("b").set(func(p *fakePatroni) { p.state = "creating replica" })
	aw.pat("b").set(func(p *fakePatroni) {
		p.onReinit = func() {
			go func() {
				time.Sleep(20 * time.Millisecond)
				aw.pat("b").set(func(p *fakePatroni) { p.state = "streaming" })
			}()
		}
	})
	res, err := b.agent().Rejoin(ctx, RejoinRequest{Confirm: true})
	if err != nil || !res.Streaming || res.Leader != "a" || res.Method != "patroni reinitialize" {
		t.Fatalf("rejoin: %+v %v", res, err)
	}
	if aw.pat("b").reinits != 1 {
		t.Fatalf("reinitialize called %d times", aw.pat("b").reinits)
	}
	if got := aw.pat("b").reinitForced; !slices.Equal(got, []bool{false}) {
		t.Fatalf("reinitialize force %v, want one request without force", got)
	}
}

// Patroni refuses a reinitialize without force while pg_rewind runs, and a
// rewind whose source is gone without a reset can run for many minutes
// (D52). The rejoin then asks again with force, which stops the rewind, and
// says so. Any other refusal is not forced.
func TestAutoRejoinDuringARewind(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refusal string
		forced  bool
	}{
		{"a rewind runs", "running pg_rewind from a already in progress", true},
		{"a reinitialize runs", "reinitialize already in progress", false},
		{"Postgres starts", "starting as a secondary already in progress", false},
		{"the cluster has no leader", "Cluster has no leader, can not reinitialize", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fastOps(t)
			aw := newAutoWorld(t)
			a := aw.addData("a", autoOpts{leader: true})
			b := aw.addData("b", autoOpts{})
			serving(t, aw, a)
			mustAutoTick(t, b)
			aw.pat("b").set(func(p *fakePatroni) {
				p.state = "stopped"
				p.reinitRefusal = &patroni.APIError{Method: "POST", Path: "/reinitialize", Status: 503, Message: tc.refusal}
				p.onReinit = func() {
					go func() {
						time.Sleep(20 * time.Millisecond)
						aw.pat("b").set(func(p *fakePatroni) { p.state = "streaming" })
					}()
				}
			})
			res, err := b.agent().Rejoin(ctx, RejoinRequest{Confirm: true})
			forced := aw.pat("b").reinitForced
			if !tc.forced {
				if err == nil || !strings.Contains(err.Error(), "the rebuild did not start") ||
					!strings.Contains(err.Error(), tc.refusal) {
					t.Fatalf("rejoin: %+v %v", res, err)
				}
				if !slices.Equal(forced, []bool{false}) || aw.pat("b").reinits != 0 {
					t.Fatalf("force %v, %d accepted; want one request without force, none accepted", forced, aw.pat("b").reinits)
				}
				return
			}
			if err != nil || !res.Streaming || res.Leader != "a" {
				t.Fatalf("rejoin: %+v %v", res, err)
			}
			if !slices.Equal(forced, []bool{false, true}) || aw.pat("b").reinits != 1 {
				t.Fatalf("force %v, %d accepted; want without, then with force, accepted once", forced, aw.pat("b").reinits)
			}
			if !slices.ContainsFunc(res.Warnings, func(w string) bool {
				return strings.Contains(w, "Patroni was running pg_rewind from a; the rejoin cancelled it")
			}) {
				t.Fatalf("warnings %q", res.Warnings)
			}
		})
	}
}

func TestRewindRunning(t *testing.T) {
	for _, tc := range []struct {
		err    error
		action string
		ok     bool
	}{
		{&patroni.APIError{Status: 503, Message: "running pg_rewind from node-a already in progress"}, "running pg_rewind from node-a", true},
		{fmt.Errorf("wrapped: %w", &patroni.APIError{Status: 503, Message: "running pg_rewind from b already in progress"}), "running pg_rewind from b", true},
		{&patroni.APIError{Status: 500, Message: "running pg_rewind from b already in progress"}, "", false},
		{&patroni.APIError{Status: 503, Message: "reinitialize already in progress"}, "", false},
		{&patroni.APIError{Status: 503, Message: "running pg_rewind from b"}, "", false},
		{errors.New("running pg_rewind from b already in progress"), "", false},
		{nil, "", false},
	} {
		if action, ok := rewindRunning(tc.err); action != tc.action || ok != tc.ok {
			t.Errorf("rewindRunning(%v) = %q, %v; want %q, %v", tc.err, action, ok, tc.action, tc.ok)
		}
	}
}
