package agent

import (
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// demoting is a serving node a whose Patroni has begun its offline demote:
// this node's Postgres a primary in state "stopping", the lock still a's and
// ending in left at the next tick (after aw.ticks' one-second step).
func demoting(t *testing.T, o autoOpts, left time.Duration) (*autoWorld, *node) {
	t.Helper()
	aw := newAutoWorld(t)
	a := aw.addData("a", o)
	serving(t, aw, a)
	aw.pat("a").set(func(p *fakePatroni) { p.state = "stopping" })
	aw.etcd.setLock("a", aw.clock.now().Add(time.Second+left))
	return aw, a
}

// The demote cap (D50): Patroni stopping this primary while the lock it holds
// has the margin or less left, and no switchover pending, ends the shutdown
// at once; the watchdog then finds nothing to kill.
func TestDemoteCapCutsTheShutdown(t *testing.T) {
	aw, a := demoting(t, autoOpts{leader: true}, 7*time.Second)
	aw.ticks(t, a, 1, time.Second)
	ev := aw.eventsCopy()
	if !hasEvent(ev, "a:pg.cut") {
		t.Fatalf("no cut:\n%s", strings.Join(ev, "\n"))
	}
	assertNoEvent(t, ev, "a:synapse-postgres.kill")
	fs := a.agent().fenceStatus(patroniView{})
	if fs.ShutdownCuts != 1 || fs.LastShutdownCut.IsZero() || !strings.Contains(fs.LastShutdownCutReason, "ends in 7s") {
		t.Fatalf("status: %+v", fs)
	}
	if !strings.Contains(a.logs.String(), "cut Patroni's shutdown of this primary short") {
		t.Fatalf("no log line:\n%s", a.logs.String())
	}
	if a.synapseRunning() {
		t.Fatal("Synapse kept running on Patroni's stopping")
	}
}

func TestDemoteCapLeavesOtherShutdowns(t *testing.T) {
	for _, tc := range []struct {
		name string
		left time.Duration
		o    autoOpts
		do   func(aw *autoWorld, a *node)
		cut  bool
	}{
		{name: "at the margin", left: 8 * time.Second, cut: true},
		{name: "lock already gone", left: 7 * time.Second, cut: true,
			do: func(aw *autoWorld, a *node) { aw.etcd.setLock("", time.Time{}) }},
		{name: "Patroni's cleared failover key", left: 7 * time.Second, cut: true,
			do: func(aw *autoWorld, a *node) { aw.etcd.put(patroniFailoverKey("synha"), []byte("{}")) }},
		{name: "more than the margin left", left: 9 * time.Second},
		{name: "switchover pending", left: 7 * time.Second,
			do: func(aw *autoWorld, a *node) {
				aw.etcd.put(patroniFailoverKey("synha"), []byte(`{"leader": "a", "member": "b"}`))
			}},
		{name: "failover pending", left: 7 * time.Second,
			do: func(aw *autoWorld, a *node) { aw.etcd.put(patroniFailoverKey("synha"), []byte(`{"member": "b"}`)) }},
		{name: "agent hands over", left: 7 * time.Second,
			do: func(aw *autoWorld, a *node) { a.agent().am.handingOver.Store(true) }},
		{name: "Patroni restarts Postgres", left: 7 * time.Second,
			do: func(aw *autoWorld, a *node) { aw.pat("a").set(func(p *fakePatroni) { p.state = "restarting" }) }},
		{name: "a replica stopping", left: 7 * time.Second,
			do: func(aw *autoWorld, a *node) { aw.pat("a").set(func(p *fakePatroni) { p.role = "replica" }) }},
		{name: "another node holds the lock", left: 7 * time.Second,
			do: func(aw *autoWorld, a *node) { aw.etcd.setLock("b", time.Time{}) }},
		{name: "store unreadable", left: 7 * time.Second,
			do: func(aw *autoWorld, a *node) { aw.etcd.setDown("a", true) }},
		{name: "margin 0", left: 7 * time.Second,
			o: autoOpts{configure: func(c *config.Config) { c.Auto.Patroni.DemoteStopMargin = 0 }}},
		{name: "watchdog off", left: 7 * time.Second,
			o: autoOpts{configure: func(c *config.Config) { c.Auto.FencePostgres = false }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := tc.o
			o.leader = true
			aw, a := demoting(t, o, tc.left)
			if tc.do != nil {
				tc.do(aw, a)
			}
			aw.ticks(t, a, 1, time.Second)
			if got := hasEvent(aw.eventsCopy(), "a:pg.cut"); got != tc.cut {
				t.Fatalf("cut %v, want %v\n%s", got, tc.cut, a.logs.String())
			}
		})
	}
}

// A shutdown that has not written its checkpoint yet is tried again once a
// second, said once in the log, and counted only when a cut is sent.
func TestDemoteCapWaitsForTheCheckpoint(t *testing.T) {
	aw, a := demoting(t, autoOpts{leader: true}, 7*time.Second)
	a.pg.set(func(p *fakePG) { p.cut = postgres.CutCheckpoint })
	aw.ticks(t, a, 1, time.Second)
	aw.ticks(t, a, 1, 500*time.Millisecond)
	if n := countEvent(aw.eventsCopy(), "a:pg.cut"); n != 1 {
		t.Fatalf("%d tries within a second", n)
	}
	aw.ticks(t, a, 1, 500*time.Millisecond)
	if n := countEvent(aw.eventsCopy(), "a:pg.cut"); n != 2 {
		t.Fatalf("%d tries after a second", n)
	}
	if n := strings.Count(a.logs.String(), "is not cut short"); n != 1 {
		t.Fatalf("logged %d times:\n%s", n, a.logs.String())
	}
	if fs := a.agent().fenceStatus(patroniView{}); fs.ShutdownCuts != 0 {
		t.Fatalf("counted: %+v", fs)
	}
	a.pg.set(func(p *fakePG) { p.cut = "" })
	aw.ticks(t, a, 1, time.Second)
	if fs := a.agent().fenceStatus(patroniView{}); fs.ShutdownCuts != 1 {
		t.Fatalf("not counted: %+v", fs)
	}
}

func TestPatroniFailoverPending(t *testing.T) {
	for v, want := range map[string]bool{
		"":                               false,
		"{}":                             false,
		`{"leader": "", "member": ""}`:   false,
		`{"leader": null}`:               false,
		"null":                           false,
		`["a"]`:                          false,
		`{"leader": "a"}`:                true,
		`{"member": "b"}`:                true,
		`{"leader": "a", "member": "b"}`: true,
		`{"leader": "a", "scheduled_at": "2026-12-25T10:00:00+00:00"}`: true,
		"a:b": true,
		":b":  true,
		" : ": false,
		"a":   true,
	} {
		if got := patroniFailoverPending([]byte(v)); got != want {
			t.Errorf("%q: %v, want %v", v, got, want)
		}
	}
}
