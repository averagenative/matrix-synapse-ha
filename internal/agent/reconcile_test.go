package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// scriptPeer is a peer whose answers the test sets.
type scriptPeer struct {
	mu      sync.Mutex
	state   api.NodeState
	err     error
	calls   int
	demotes []api.DemoteRequest
	// onDemote, when set, answers Demote.
	onDemote func(api.DemoteRequest) (api.NodeState, error)
	contact  time.Time
}

func (p *scriptPeer) State(context.Context) (api.NodeState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	if p.err == nil {
		p.contact = time.Now()
	}
	return p.state, p.err
}

func (p *scriptPeer) Demote(_ context.Context, req api.DemoteRequest) (api.NodeState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.demotes = append(p.demotes, req)
	if p.onDemote != nil {
		return p.onDemote(req)
	}
	return api.NodeState{}, p.err
}

func (p *scriptPeer) Join(context.Context, api.JoinRequest) (api.JoinResponse, error) {
	return api.JoinResponse{}, errors.New("not scripted")
}

func (p *scriptPeer) SwitchoverPromote(context.Context, api.SwitchoverPromoteRequest) (api.NodeState, error) {
	return api.NodeState{}, errors.New("not scripted")
}

func (p *scriptPeer) LastContact() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.contact
}

func (p *scriptPeer) set(st api.NodeState, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state, p.err = st, err
}

func (p *scriptPeer) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

var unreachable = &api.TransportError{Err: errors.New("dial tcp: connection refused")}

func standbyState(epoch uint64) api.NodeState {
	return api.NodeState{NodeID: "b", Role: "standby", Epoch: epoch, PostgresRunning: true, PostgresInRecovery: true,
		Streaming: true, ProtocolVersion: api.ProtocolVersion}
}

func leaderState(epoch uint64) api.NodeState {
	return api.NodeState{NodeID: "b", Role: "leader", Epoch: epoch, SynapseRunning: true, PostgresRunning: true,
		PostgresWritable: true, ProtocolVersion: api.ProtocolVersion}
}

var peerB = &PeerInfo{NodeID: "b", APIAddress: "127.0.0.1:9", PostgresAddress: "pg-b:5432", SyncTarget: "sync-b:2222"}

// scripted returns options for a node "a" in the given role with a
// registered peer "b" whose answers come from p.
func scripted(o nodeOpts, role leadership.Role, epoch uint64, p *scriptPeer) nodeOpts {
	o.state = &leadership.State{Role: role, Epoch: epoch}
	o.peer = peerB
	o.token = "tok"
	o.newPeer = func(string, string) PeerClient { return p }
	return o
}

func TestNoStateFileIsHandsOff(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", existingServer)
	a.pg.set(func(p *fakePG) { p.running = false })
	a.fake.ResetCalls()
	mark := w.mark()
	for range 3 {
		a.mustTick(t)
		w.clock.advance(10 * time.Second)
	}
	if ev := w.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("an uninitialised node acted on containers: %v", ev)
	}
	if calls := a.fake.Calls(); len(calls) != 0 {
		t.Fatalf("engine lifecycle calls on an uninitialised node: %v", calls)
	}
	if !a.synapseRunning() {
		t.Fatal("Synapse was stopped on a node that was never initialised")
	}
	if r := a.agent().Status(context.Background()); !r.Healthy || r.Node.Role != "uninitialized" {
		t.Fatalf("status = %+v", r)
	}
}

func TestUnusableStateFileKeepsSynapseDown(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, configure: func(c *config.Config) {
		writeFile(t, filepath.Join(c.StateDir, leadership.StateFileName), "{not json", 0o600)
	}})
	mark := w.mark()
	a.mustTick(t)
	if a.synapseRunning() {
		t.Fatal("Synapse still runs on a node whose state file is unusable")
	}
	ev := w.eventsSince(mark)
	assertOrder(t, ev, "a:synapse.stop")
	assertNoEvent(t, ev, "a:pg.stop", "a:pg.start")
	r := a.agent().Status(context.Background())
	if r.Healthy || r.Node.StateError == "" {
		t.Fatalf("status must report the unusable state file: %+v", r)
	}
	// Something else starts it again: the agent stops it again.
	a.fake.SetRunning("synapse", true)
	a.mustTick(t)
	if a.synapseRunning() {
		t.Fatal("Synapse restarted by something else was not stopped again")
	}
}

func TestBecomingLeaderOrder(t *testing.T) {
	// A leader with nothing running: Postgres first, then Synapse, then
	// the announcement once Synapse is healthy.
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	mark := w.mark()
	a.mustTick(t)
	if a.traffic.isAnnounced() {
		t.Fatal("announced before Synapse passed a health check")
	}
	a.mustTick(t)
	assertOrder(t, w.eventsSince(mark), "a:pg.start", "a:synapse.start", "a:announce@1")
	w.assertNoViolations(t)
	if r := a.agent().Status(context.Background()); !r.Healthy {
		t.Fatalf("leader should be healthy: %v", r.Problems)
	}
}

func TestLeaderFinishesInterruptedPromotion(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgRunning: true, pgPrimary: false, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	mark := w.mark()
	a.mustTick(t)
	assertOrder(t, w.eventsSince(mark), "a:pg.promote", "a:synapse.start")
}

func TestLeaderWithReadOnlyDatabaseDoesNotStartSynapse(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgRunning: true, pgPrimary: false, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	w.inject("a", "pg.promote", false)
	if err := a.tick(t); err == nil {
		t.Fatal("want the promotion failure reported")
	}
	if a.synapseRunning() {
		t.Fatal("Synapse started on a leader whose database is in recovery")
	}
}

func TestFenceObservationIsCachedPerPollInterval(t *testing.T) {
	w := newWorld(t)
	p := &scriptPeer{state: standbyState(1)}
	a := w.addNode("a", scripted(existingServer, leadership.RoleLeader, 1, p))
	a.mustTick(t)
	a.mustTick(t)
	w.clock.advance(time.Second)
	a.mustTick(t)
	if n := p.callCount(); n != 1 {
		t.Fatalf("peer asked %d times within one poll interval, want 1", n)
	}
	w.clock.advance(5 * time.Second)
	a.mustTick(t)
	if n := p.callCount(); n != 2 {
		t.Fatalf("peer asked %d times after the poll interval, want 2", n)
	}
}

func TestStartCheckAndRunningCheck(t *testing.T) {
	t.Run("not running: start check waits for confirmation", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{err: unreachable}
		a := w.addNode("a", scripted(nodeOpts{pgRunning: true, pgPrimary: true}, leadership.RoleLeader, 1, p))
		a.mustTick(t)
		if a.synapseRunning() {
			t.Fatal("started Synapse without confirmation under stay-down")
		}
	})
	t.Run("already running: running check keeps serving", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{err: unreachable}
		a := w.addNode("a", scripted(existingServer, leadership.RoleLeader, 1, p))
		mark := w.mark()
		a.mustTick(t)
		if !a.synapseRunning() {
			t.Fatal("a running leader stopped because the peer is unreachable")
		}
		assertNoEvent(t, w.eventsSince(mark), "a:synapse.stop")
	})
	t.Run("confirmed this epoch: a Synapse restart does not wait again", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: standbyState(1)}
		a := w.addNode("a", scripted(nodeOpts{pgRunning: true, pgPrimary: true}, leadership.RoleLeader, 1, p))
		a.mustTick(t)
		if !a.synapseRunning() {
			t.Fatal("start check with a confirming peer should start Synapse")
		}
		// The standby goes away, then Synapse crashes.
		p.set(api.NodeState{}, unreachable)
		w.clock.advance(10 * time.Second)
		a.fake.SetRunning("synapse", false)
		a.mustTick(t)
		if !a.synapseRunning() {
			t.Fatal("a confirmed leader must restart Synapse even with the standby offline")
		}
	})
}

func TestSelfDemotionOrder(t *testing.T) {
	w := newWorld(t)
	p := &scriptPeer{state: standbyState(3)}
	a := w.addNode("a", scripted(existingServer, leadership.RoleLeader, 3, p))
	a.mustTick(t)
	a.mustTick(t)
	if !a.traffic.isAnnounced() {
		t.Fatal("setup: leader should be announced")
	}
	// The peer was promoted past us.
	p.set(leaderState(4), nil)
	w.clock.advance(5 * time.Second)
	mark := w.mark()
	a.mustTick(t)
	ev := w.eventsSince(mark)
	assertOrder(t, ev, "a:state.demoting@4", "a:withdraw", "a:synapse.stop", "a:pg.stop")
	if a.synapseRunning() {
		t.Fatal("Synapse still running after self-demotion")
	}
	if st := a.state(); st.Role != leadership.RoleDemoting || st.Epoch != 4 {
		t.Fatalf("state = %+v", st)
	}
	// Durable: a new agent process comes back not serving.
	a.restart()
	a.mustTick(t)
	if a.synapseRunning() || a.state().Role != leadership.RoleDemoting {
		t.Fatal("a restarted demoting node must not serve")
	}
}

func TestStandby(t *testing.T) {
	t.Run("keeps Synapse down", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(1)}
		a := w.addNode("a", scripted(nodeOpts{synapseRunning: true, pgRunning: true}, leadership.RoleStandby, 1, p))
		a.mustTick(t)
		if a.synapseRunning() {
			t.Fatal("Synapse runs on a standby")
		}
		a.fake.SetRunning("synapse", true)
		a.mustTick(t)
		if a.synapseRunning() {
			t.Fatal("Synapse started by something else was not stopped on the standby")
		}
	})
	t.Run("adopts a higher epoch", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(5)}
		a := w.addNode("a", scripted(nodeOpts{pgRunning: true}, leadership.RoleStandby, 2, p))
		a.mustTick(t)
		if st := a.state(); st.Role != leadership.RoleStandby || st.Epoch != 5 {
			t.Fatalf("state = %+v, want standby at 5", st)
		}
	})
	t.Run("stops a writable primary and warns", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(1)}
		a := w.addNode("a", scripted(nodeOpts{pgRunning: true, pgPrimary: true}, leadership.RoleStandby, 1, p))
		mark := w.mark()
		a.mustTick(t)
		assertOrder(t, w.eventsSince(mark), "a:pg.stop")
		a.mustTick(t)
		assertNoEvent(t, w.eventsSince(mark), "a:pg.start")
		if !hasWarning(a, wAnomaly) {
			t.Fatalf("no anomaly warning: %v", a.agent().warn.list())
		}
	})
	t.Run("starts a stopped replica", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(1)}
		a := w.addNode("a", scripted(nodeOpts{}, leadership.RoleStandby, 1, p))
		a.pg.set(func(p *fakePG) { p.control = "shut down in recovery" })
		mark := w.mark()
		a.mustTick(t)
		assertOrder(t, w.eventsSince(mark), "a:pg.start")
	})
	t.Run("does not start a former primary", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(1)}
		a := w.addNode("a", scripted(nodeOpts{pgPrimary: true}, leadership.RoleStandby, 1, p))
		a.pg.set(func(p *fakePG) { p.control = "shut down" })
		mark := w.mark()
		a.mustTick(t)
		assertNoEvent(t, w.eventsSince(mark), "a:pg.start")
		if !hasWarning(a, wAnomaly) {
			t.Fatal("no warning for the held database")
		}
	})
	t.Run("never pushes files", func(t *testing.T) {
		w := newWorld(t)
		p := &scriptPeer{state: leaderState(1)}
		a := w.addNode("a", scripted(nodeOpts{pgRunning: true}, leadership.RoleStandby, 1, p))
		a.mustTick(t)
		mark := w.mark()
		a.agent().SyncOnce(context.Background())
		assertNoEvent(t, w.eventsSince(mark), "a:sync")
	})
}

func TestDemotingStopsWritablePrimary(t *testing.T) {
	w := newWorld(t)
	p := &scriptPeer{state: leaderState(3)}
	a := w.addNode("a", scripted(existingServer, leadership.RoleDemoting, 2, p))
	mark := w.mark()
	a.mustTick(t)
	ev := w.eventsSince(mark)
	assertOrder(t, ev, "a:synapse.stop", "a:pg.stop")
	if st := a.state(); st.Epoch != 3 || st.Role != leadership.RoleDemoting {
		t.Fatalf("state = %+v, want demoting at the peer's epoch", st)
	}
	if r := a.agent().Status(context.Background()); r.Healthy {
		t.Fatal("a demoting node needs the operator and must report unhealthy")
	}
}

// D48: the announcement follows Routable, not Healthy. One failed health
// probe of a Synapse that answered since its start (the proxy and e2e saw a
// 5 s probe time out while Synapse served 30 ms requests, and the leader was
// withdrawn for 4 s) keeps the announcement and /leader at 200; the
// HealthFailures-th failure (3) restarts Synapse in place, which ends it. A
// failed probe never changes the role.
func TestAnnounceFollowsHealth(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	a.unhealthy.Store(true)
	leader := func() int {
		rec := httptest.NewRecorder()
		a.traffic.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/leader", nil))
		return rec.Code
	}
	a.mustTick(t)
	a.mustTick(t)
	if a.traffic.isAnnounced() || leader() != http.StatusServiceUnavailable {
		t.Fatal("announced a Synapse that never passed a health check")
	}
	a.unhealthy.Store(false)
	w.clock.advance(2 * time.Second)
	a.mustTick(t)
	if !a.traffic.isAnnounced() || leader() != http.StatusOK {
		t.Fatal("healthy leader not announced")
	}
	a.unhealthy.Store(true)
	for i := 1; i <= 2; i++ {
		w.clock.advance(2 * time.Second)
		mark := w.mark()
		a.mustTick(t)
		if !a.traffic.isAnnounced() || leader() != http.StatusOK || hasEvent(w.eventsSince(mark), "a:withdraw") {
			t.Fatalf("withdrawn after %d failed probe(s) of %d", i, 3)
		}
		// status tells the truth: not healthy, and still announced.
		r := a.agent().Status(context.Background())
		want := fmt.Sprintf("Synapse failed its last health probe (%d of 3 before it is restarted); it is still announced to the traffic backend", i)
		if !slices.Contains(r.Problems, want) || r.Healthy || !r.Node.Synapse.Routable || r.Node.Synapse.Healthy ||
			r.Node.Synapse.FailedProbes != i || r.Node.Synapse.FailureLimit != 3 {
			t.Fatalf("status after %d failed probe(s): healthy %v, problems %q, synapse %+v", i, r.Healthy, r.Problems, r.Node.Synapse)
		}
	}
	w.clock.advance(2 * time.Second)
	mark := w.mark()
	a.mustTick(t)
	if a.traffic.isAnnounced() || leader() != http.StatusServiceUnavailable {
		t.Fatal("still announced after the third failed probe, when Synapse is restarted")
	}
	assertOrder(t, w.eventsSince(mark), "a:withdraw")
	if st := a.state(); st.Role != leadership.RoleLeader {
		t.Fatal("a health failure must not change the role")
	}
}

// A pass between failures resets the count: two failures, a pass, two more
// failures never reach the third.
func TestAnnounceSurvivesFailuresSeparatedByAPass(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	a.mustTick(t)
	w.clock.advance(2 * time.Second)
	a.mustTick(t)
	if !a.traffic.isAnnounced() {
		t.Fatal("healthy leader not announced")
	}
	for range 3 {
		a.unhealthy.Store(true)
		for range 2 {
			w.clock.advance(2 * time.Second)
			a.mustTick(t)
		}
		a.unhealthy.Store(false)
		w.clock.advance(2 * time.Second)
		a.mustTick(t)
		if !a.traffic.isAnnounced() {
			t.Fatal("withdrawn although no three probes failed in a row")
		}
	}
}

// The tolerance is only for the probe: a container that is not running, or a
// node that may not serve, is withdrawn at once, even when the last probe
// passed.
func TestAnnounceWithdrawsAtOnceWhenSynapseStopsOrLeadershipEnds(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	a.mustTick(t)
	w.clock.advance(2 * time.Second)
	a.mustTick(t)
	if !a.traffic.isAnnounced() {
		t.Fatal("healthy leader not announced")
	}
	// One failed probe first, so the tolerance is in play.
	a.unhealthy.Store(true)
	w.clock.advance(2 * time.Second)
	a.mustTick(t)
	if !a.traffic.isAnnounced() {
		t.Fatal("withdrawn after one failed probe")
	}
	// Synapse stops under the agent: the next tick withdraws although only one probe failed.
	_ = a.fake.Stop(context.Background(), "synapse", 0)
	w.clock.advance(2 * time.Second)
	a.mustTick(t)
	if a.traffic.isAnnounced() {
		t.Fatal("a stopped Synapse stays announced")
	}
}

func TestReplicationMaintenance(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true,
		state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}, peer: peerB, token: "tok",
		configure: func(c *config.Config) { c.Replication.Synchronous = true }})
	b := w.addNode("b", nodeOpts{})

	// The slot for the registered standby is created.
	mark := w.mark()
	_ = a.tick(t)
	assertOrder(t, w.eventsSince(mark), "a:pg.slot:synha_b")
	if hasEvent(w.eventsSince(mark), "a:pg.synchronous:synha_b") {
		t.Fatal("synchronous replication turned on before the standby streams")
	}
	// The standby streams: synchronous replication goes on.
	b.pg.set(func(p *fakePG) {
		p.running, p.upstream, p.writes = true, "a", append([]int(nil), a.pg.writes...)
	})
	_ = a.tick(t)
	assertOrder(t, w.eventsSince(mark), "a:pg.synchronous:synha_b")
	// The standby drops out: it is never turned off automatically.
	b.pg.set(func(p *fakePG) { p.running = false })
	_ = a.tick(t)
	if a.pg.syncNames == "" {
		t.Fatal("synchronous replication was turned off automatically")
	}
	if !hasWarning(a, wReplication) {
		t.Fatal("no replication warning with the standby gone")
	}
}

func TestSynchronousOffIsAuthoritative(t *testing.T) {
	tests := []struct {
		name      string
		sync      bool
		peer      *PeerInfo
		start     string
		wantNames string
		wantClear bool
	}{
		{"off clears a leftover name", false, peerB, `"synha_b"`, "", true},
		{"off clears with no peer registered", false, nil, `"synha_b"`, "", true},
		{"off with nothing set does nothing", false, peerB, "", "", false},
		{"on keeps the name", true, peerB, `"synha_b"`, `"synha_b"`, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := newWorld(t)
			opts := nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true,
				state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}, token: "tok",
				configure: func(c *config.Config) { c.Replication.Synchronous = tt.sync }}
			if tt.peer != nil {
				opts.peer = tt.peer
			}
			a := w.addNode("a", opts)
			a.pg.set(func(p *fakePG) { p.syncNames = tt.start })
			mark := w.mark()
			_ = a.tick(t)
			if a.pg.syncNames != tt.wantNames {
				t.Fatalf("synchronous_standby_names = %q, want %q", a.pg.syncNames, tt.wantNames)
			}
			if got := hasEvent(w.eventsSince(mark), "a:pg.synchronous:"); got != tt.wantClear {
				t.Fatalf("cleared = %v, want %v", got, tt.wantClear)
			}
		})
	}
}

func TestRunStopsCleanlyAndLeavesContainers(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true,
		state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1},
		configure: func(c *config.Config) {
			// A wildcard, as inside a container.
			c.Listen.Peer = "0.0.0.0:0"
			c.Traffic.Proxy.Listen = "127.0.0.1:0"
			dir, err := os.MkdirTemp("", "synha")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			c.Listen.Control = filepath.Join(dir, "ctl.sock")
		}})
	a.mustTick(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.agent().Run(ctx) }()

	c := api.NewUnixClient(a.cfg.Listen.Control)
	deadline := time.Now().Add(5 * time.Second)
	var rep StatusReport
	for c.Do(ctx, http.MethodGet, RouteStatus, nil, &rep) != nil {
		if time.Now().After(deadline) {
			t.Fatal("control socket never answered")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rep.Node.Role != "leader" {
		t.Fatalf("status over the control socket: %+v", rep.Node)
	}
	mark := w.mark()
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	if !a.synapseRunning() {
		t.Fatal("stopping the agent stopped Synapse on a healthy leader")
	}
	assertNoEvent(t, w.eventsSince(mark), "a:synapse.stop", "a:pg.stop", "a:withdraw")
	if _, err := os.Stat(a.cfg.Listen.Control); !os.IsNotExist(err) {
		t.Fatalf("control socket left behind: %v", err)
	}
}

func TestStatusWithPeerUnreachable(t *testing.T) {
	w := newWorld(t)
	p := &scriptPeer{state: standbyState(1)}
	a := w.addNode("a", scripted(existingServer, leadership.RoleLeader, 1, p))
	a.mustTick(t)
	a.mustTick(t)
	r := a.agent().Status(context.Background())
	if r.Peer == nil || !r.Peer.Reachable || r.Peer.LastContact.IsZero() {
		t.Fatalf("peer status = %+v", r.Peer)
	}
	contact := r.Peer.LastContact
	p.set(api.NodeState{}, unreachable)
	w.clock.advance(time.Minute)
	r = a.agent().Status(context.Background())
	if r.Peer.Reachable || r.Peer.Error == "" {
		t.Fatalf("peer should be unreachable: %+v", r.Peer)
	}
	if !r.Peer.LastContact.Equal(contact) {
		t.Fatalf("last contact = %v, want %v", r.Peer.LastContact, contact)
	}
	if r.Peer.State == nil || r.Peer.State.Role != "standby" {
		t.Fatal("status should keep the peer's last known state")
	}
	if !r.Healthy {
		t.Fatalf("a serving leader with its standby offline is healthy: %v", r.Problems)
	}
	// The reconcile loop records the peer warning.
	w.clock.advance(10 * time.Second)
	a.mustTick(t)
	if !hasWarning(a, wPeer) {
		t.Fatalf("no peer-unreachable warning: %v", a.agent().warn.list())
	}
	msg := warningText(a, wPeer)
	if !strings.Contains(msg, "unreachable") || !strings.Contains(msg, "last contact") {
		t.Fatalf("warning = %q", msg)
	}
}

func hasWarning(n *node, key string) bool { return warningText(n, key) != "" }

func warningText(n *node, key string) string {
	for _, w := range n.agent().warn.list() {
		if w.Key == key {
			return w.Message
		}
	}
	return ""
}

func TestSlotNameUsedForStandby(t *testing.T) {
	if postgres.SlotName("b") != "synha_b" {
		t.Fatal("tests assume SlotName(\"b\") is synha_b")
	}
}

func TestMisconfiguredSynapseIsNotStartedAndReported(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, restartPolicy: "always",
		state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	if err := a.tick(t); err == nil {
		t.Fatal("want the refusal reported")
	}
	if a.synapseRunning() {
		t.Fatal("started a Synapse container that the engine would restart on its own")
	}
	if msg := warningText(a, wMisconfigured); !strings.Contains(msg, `restart: "no"`) {
		t.Fatalf("warning = %q", msg)
	}
	if r := a.agent().Status(context.Background()); r.Healthy || r.Node.Synapse.Misconfigured == "" {
		t.Fatalf("status = %+v", r.Node.Synapse)
	}
}

func TestMisconfiguredPostgresIsReported(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{synapseRunning: true, pgRunning: true, pgPrimary: true, pgRestartPolicy: "unless-stopped",
		state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	_ = a.tick(t)
	msg := warningText(a, wPGMisconfigured)
	for _, want := range []string{"synapse-postgres", "unless-stopped", `restart: "no"`} {
		if !strings.Contains(msg, want) {
			t.Fatalf("warning %q lacks %q", msg, want)
		}
	}
	// Fixed: the warning goes away.
	a.fake.Add(engine.Container{Name: "synapse-postgres", Running: true})
	_ = a.tick(t)
	if msg := warningText(a, wPGMisconfigured); msg != "" {
		t.Fatalf("warning still set: %q", msg)
	}
}

func TestPeerVersionMismatchWarning(t *testing.T) {
	w := newWorld(t)
	st := standbyState(1)
	st.ProtocolVersion = api.ProtocolVersion + 1
	p := &scriptPeer{state: st}
	a := w.addNode("a", scripted(existingServer, leadership.RoleLeader, 1, p))
	a.mustTick(t)
	if msg := warningText(a, wPeerVersion); !strings.Contains(msg, "protocol") {
		t.Fatalf("warning = %q", msg)
	}
}
