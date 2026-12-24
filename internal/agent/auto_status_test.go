package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

func TestAutoStatusExitRules(t *testing.T) {
	type world3 struct {
		aw   *autoWorld
		a, b *node
		w    *Agent
	}
	setup := func(t *testing.T) world3 {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		mustAutoTick(t, b)
		return world3{aw: aw, a: a, b: b, w: newTestWitness(t, aw)}
	}
	cases := []struct {
		name string
		// change breaks something after the cluster is serving.
		change func(t *testing.T, c world3)
		// healthy per node: a, b, witness.
		healthy [3]bool
		// problem is a text one of the unhealthy reports must have.
		problem string
		warning string
	}{
		{name: "serving cluster", healthy: [3]bool{true, true, true}},
		{name: "leader cannot run Synapse",
			change: func(t *testing.T, c world3) {
				c.aw.injectSticky("a", "synapse.start")
				c.a.fake.SetRunning("synapse", false)
				_ = autoTick(t, c.a)
			},
			healthy: [3]bool{false, true, true}, problem: "holds the leader lock but Synapse is not running"},
		// D48: after one failed probe the leader is still announced, and
		// status says both: the probe failed (1 of 3) and it stays announced.
		{name: "leader's Synapse unhealthy",
			change: func(t *testing.T, c world3) {
				c.a.unhealthy.Store(true)
				c.aw.ticks(t, c.a, 1, time.Second)
			},
			healthy: [3]bool{false, true, true},
			problem: "holds the leader lock; Synapse failed its last health probe (1 of 3 before it is restarted); it is still announced to the traffic backend"},
		{name: "quorum lost",
			change: func(t *testing.T, c world3) {
				c.aw.etcd.setMemberDown("b", true)
				c.aw.etcd.setMemberDown("w", true)
			},
			healthy: [3]bool{false, false, false}, problem: "no quorum"},
		{name: "patroni unreachable on the standby",
			change: func(t *testing.T, c world3) {
				c.aw.pat("b").set(func(p *fakePatroni) { p.err = errorString("dial tcp 172.18.0.3:8008: connect: connection refused") })
				_ = autoTick(t, c.b)
			},
			healthy: [3]bool{true, false, true}, problem: "Patroni does not answer"},
		{name: "witness down: no fault tolerance",
			change: func(t *testing.T, c world3) {
				c.aw.etcd.setMemberDown("w", true)
			},
			healthy: [3]bool{true, true, true}, warning: "tolerates no further failure"},
		{name: "Synapse started on the standby",
			change: func(t *testing.T, c world3) {
				c.b.fake.SetRunning("synapse", true)
			},
			healthy: [3]bool{true, false, true}, problem: "Synapse is running on a node that does not hold the leader lock"},
		{name: "replica does not stream and is too far behind",
			change: func(t *testing.T, c world3) {
				// The WAL it needs was removed: Patroni runs it in recovery,
				// not streaming, ever further behind.
				c.aw.pat("b").set(func(p *fakePatroni) { p.state, p.lag = "running", 400<<20 })
			},
			healthy: [3]bool{true, false, true}, problem: "replica of a but does not stream from it (Patroni state running, 419430400 bytes behind)",
			warning: "b is 419430400 bytes behind (state running), more than auto.patroni.maximum_lag_on_failover"},
		{name: "promotion withheld",
			change: func(t *testing.T, c world3) {
				c.aw.makeReplica("a")
				_ = autoTick(t, c.a)
				c.aw.pat("b").set(func(p *fakePatroni) { p.lag = 64 << 20 })
			},
			healthy: [3]bool{false, false, false}, problem: "no member holds the leader lock", warning: "`synha promote`"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := setup(t)
			if tc.change != nil {
				tc.change(t, c)
			}
			reps := []StatusReport{c.a.agent().Status(ctx), c.b.agent().Status(ctx), c.w.Status(ctx)}
			var problems, warnings []string
			for i, r := range reps {
				if r.Healthy != tc.healthy[i] {
					t.Errorf("node %d (%s): healthy %v, want %v; problems %v", i, r.Node.NodeID, r.Healthy, tc.healthy[i], r.Problems)
				}
				if r.Healthy != (len(r.Problems) == 0) {
					t.Errorf("%s: healthy %v with problems %v", r.Node.NodeID, r.Healthy, r.Problems)
				}
				if r.Auto == nil || r.Auto.Quorum == nil {
					t.Fatalf("%s: no auto section: %+v", r.Node.NodeID, r.Auto)
				}
				problems = append(problems, r.Problems...)
				for _, w := range r.Warnings {
					warnings = append(warnings, w.Message)
				}
			}
			if tc.problem != "" && !strings.Contains(strings.Join(problems, "\n"), tc.problem) {
				t.Errorf("no problem %q in\n%s", tc.problem, strings.Join(problems, "\n"))
			}
			if tc.warning != "" && !strings.Contains(strings.Join(warnings, "\n"), tc.warning) {
				t.Errorf("no warning %q in\n%s", tc.warning, strings.Join(warnings, "\n"))
			}
		})
	}
}

type errorString string

func (e errorString) Error() string { return string(e) }

// TestReplicaStartingTooLong: a replica whose Postgres Patroni reports
// starting for replicaStartStuck is reported, with the `synha rejoin` hint;
// not before, not once it streams, and the time counts again from the next
// run of starting answers.
func TestReplicaStartingTooLong(t *testing.T) {
	const stuck = "Patroni has reported its Postgres starting for"
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	// step advances the world clock and runs both nodes' loops k times.
	step := func(k int, d time.Duration) {
		t.Helper()
		for i := 0; i < k; i++ {
			aw.clock.advance(d)
			_ = autoTick(t, a)
			_ = autoTick(t, b)
		}
	}
	state := func(s string) { aw.pat("b").set(func(p *fakePatroni) { p.state = s }) }
	problem := func() (string, StatusReport) {
		t.Helper()
		r := b.agent().Status(ctx)
		for _, p := range r.Problems {
			if strings.Contains(p, stuck) {
				return p, r
			}
		}
		return "", r
	}

	// The Postgres of a rewound replica that waits for removed WAL.
	state("starting")
	step(1, time.Second)
	step(11, 10*time.Second) // 110 s of starting answers
	if p, r := problem(); p != "" || hasText(r.Problems, "does not stream from it") {
		t.Fatalf("reported after 110s of starting, before the bound %v: %v", replicaStartStuck, r.Problems)
	}
	step(1, 10*time.Second) // 120 s
	p, r := problem()
	if p == "" || r.Healthy {
		t.Fatalf("not reported after %v of starting: healthy %v, problems %v", replicaStartStuck, r.Healthy, r.Problems)
	}
	for _, want := range []string{"replica of a", "starting for 2m0s", "`synha rejoin`", "a requested WAL segment has already been removed",
		"runbook \"A replica cannot catch up\""} {
		if !strings.Contains(p, want) {
			t.Errorf("the problem does not say %q: %s", want, p)
		}
	}

	// Status's own answer must still say starting: Postgres came up and
	// streams before the loop's next answer.
	state("streaming")
	if p, r := problem(); p != "" {
		t.Fatalf("reported although Patroni now reports Postgres running: %v", r.Problems)
	}
	// It streams: cleared.
	step(1, time.Second)
	if p, r := problem(); p != "" || hasText(r.Problems, "does not stream from it") {
		t.Fatalf("still reported after the replica streams again: %v", r.Problems)
	}

	// The next run of starting answers counts from its own first answer.
	state("starting")
	step(7, 10*time.Second) // 60 s
	if p, r := problem(); p != "" {
		t.Fatalf("reported 60s into a new run of starting answers: %v", r.Problems)
	}
	// An answer that does not come ends the run too.
	step(6, 10*time.Second) // 120 s
	aw.pat("b").set(func(p *fakePatroni) { p.err = errorString("connection refused") })
	step(1, time.Second)
	aw.pat("b").set(func(p *fakePatroni) { p.err = nil })
	step(3, 10*time.Second)
	if p, r := problem(); p != "" {
		t.Fatalf("reported 20s after Patroni answered again: %v", r.Problems)
	}
	step(10, 10*time.Second)
	if p, _ := problem(); p == "" {
		t.Fatalf("not reported after %v of starting answers since Patroni answered again", replicaStartStuck)
	}

	// Not on a node Patroni does not run as a replica.
	aw.pat("b").set(func(p *fakePatroni) { p.role = "uninitialized" })
	if p, r := problem(); p != "" {
		t.Fatalf("reported for a member whose role is not a replica's: %v", r.Problems)
	}
}

func hasText(list []string, s string) bool {
	return strings.Contains(strings.Join(list, "\n"), s)
}

func TestNextStartingSince(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	view := func(at time.Time, name, state string, err error) patroniView {
		return patroniView{at: at, asked: true, err: err, status: patroni.NodeStatus{Name: name, State: state}}
	}
	cases := []struct {
		name string
		prev time.Time
		v    patroniView
		want time.Time
	}{
		{"first starting answer", time.Time{}, view(t0, "b", "starting", nil), t0},
		{"later starting answer keeps the first", t0, view(t0.Add(time.Minute), "b", "starting", nil), t0},
		{"running ends the run", t0, view(t0.Add(time.Minute), "b", "running", nil), time.Time{}},
		{"no answer ends the run", t0, view(t0.Add(time.Minute), "b", "", errorString("timeout")), time.Time{}},
		// evalPatroni keeps the status of an answer it rejects (another
		// cluster's Patroni, say): not this node's word.
		{"a rejected answer ends the run", t0, view(t0.Add(time.Minute), "b", "starting", errorString("belongs to cluster \"x\"")), time.Time{}},
		{"not asked ends the run", t0, patroniView{at: t0.Add(time.Minute)}, time.Time{}},
		{"another member's answer is not this node's", t0, view(t0.Add(time.Minute), "a", "starting", nil), time.Time{}},
	}
	for _, tc := range cases {
		if got := nextStartingSince(tc.prev, tc.v, "b"); !got.Equal(tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestAutoStatusContents(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.etcd.setMemberDown("w", true)
	r := b.agent().Status(ctx)
	as := r.Auto
	if as.Mode != config.ModeAuto || as.Cluster != "synha" || as.LockHolder != "a" ||
		as.LeaderRecord == nil || *as.LeaderRecord != (LeaderRecordStatus{Node: "a", Epoch: 1}) {
		t.Fatalf("auto = %+v", as)
	}
	if q := as.Quorum; !q.HasQuorum || q.Healthy != 2 || q.Total != 3 || q.Tolerates != 0 {
		t.Fatalf("quorum = %+v", q)
	}
	members := map[string]EtcdMemberStatus{}
	for _, m := range as.Etcd {
		members[m.Member] = m
	}
	if !members["a"].Reachable || !members["a"].Leader || members["w"].Reachable || members["w"].Error == "" || !members["b"].Reachable {
		t.Fatalf("etcd members = %+v", as.Etcd)
	}
	p := as.Patroni
	if p == nil || !p.Reachable || p.Role != "replica" || p.HoldsLock || p.Leader != "a" || len(p.Members) != 2 {
		t.Fatalf("patroni = %+v", p)
	}
	if as.Epoch == nil || as.Epoch.Confirmed || as.Epoch.Floor != 1 {
		t.Fatalf("epoch = %+v", as.Epoch)
	}
	if r.Node.Role != autoRoleStandby || r.Node.Fence.Check != "" {
		t.Fatalf("node = %+v", r.Node)
	}
}

func TestManualStatusHasNoAutoSection(t *testing.T) {
	w := newWorld(t)
	a := w.addNode("a", nodeOpts{pgPrimary: true, state: &leadership.State{Role: leadership.RoleLeader, Epoch: 1}})
	a.mustTick(t)
	r := a.agent().Status(context.Background())
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if r.Auto != nil || bytes.Contains(data, []byte(`"auto"`)) {
		t.Fatalf("manual-mode status has an auto section: %s", data)
	}
	if err := a.agent().refuseInAutoMode(RouteInit); err != nil {
		t.Fatalf("manual mode refuses its own operations: %v", err)
	}
}

// newTestWitness is a witness agent in aw's store, built with nothing but its
// configuration and the store: no engine, Postgres, gate or traffic backend.
func newTestWitness(t *testing.T, aw *autoWorld) *Agent {
	t.Helper()
	cfg := witnessConfig(t)
	a, err := NewWithDeps(Deps{Config: cfg, Now: aw.clock.now, Etcd: aw.etcd.client("w")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.autoStateClose(false) })
	if err := a.AutoOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	return a
}

func witnessConfig(t *testing.T) config.Config {
	t.Helper()
	dir, err := os.MkdirTemp("", "synha-w")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	cfg := config.Default()
	cfg.NodeID = "w"
	cfg.StateDir = filepath.Join(dir, "state")
	cfg.Synapse.StartTokenDir = filepath.Join(dir, "synapse-start")
	cfg.Synapse.LeaseDir = filepath.Join(dir, "synha-lease")
	cfg.ClusterTokenFile = filepath.Join(dir, "cluster-token")
	cfg.Listen.Control = filepath.Join(dir, "ctl.sock")
	autoConfig(&cfg, config.ModeWitness)
	cfg.Auto.Dir = filepath.Join(dir, "auto")
	return cfg
}

func TestWitness(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	// An engine handed to a witness is not used: the witness has none.
	eng := enginetest.New(engine.KindDocker)
	eng.Add(engine.Container{Name: "synapse"})
	w, err := NewWithDeps(Deps{Config: witnessConfig(t), Now: aw.clock.now, Etcd: aw.etcd.client("w"), Engine: eng})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.autoStateClose(false) })
	for i := 0; i < 3; i++ {
		if err := w.AutoOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r := w.Status(ctx)
	if !r.Healthy || r.Node.Role != autoRoleWitness || r.Auto.Mode != config.ModeWitness {
		t.Fatalf("witness status: %v %v %+v", r.Healthy, r.Problems, r.Node)
	}
	if r.Auto.Patroni != nil || r.Auto.Epoch != nil || r.Auto.LockHolder != "a" || r.Auto.LeaderRecord == nil ||
		r.Auto.LeaderRecord.Node != "a" || !r.Auto.Quorum.HasQuorum || r.Auto.Quorum.Tolerates != 1 {
		t.Fatalf("witness auto = %+v", r.Auto)
	}
	if r.Peer != nil || r.Node.Synapse.Running {
		t.Fatalf("witness reports a peer or Synapse: %+v", r)
	}
	if aw.etcd.putCount() != 1 {
		t.Fatal("the witness wrote to the store")
	}
	if calls := eng.Calls(); len(calls) != 0 {
		t.Fatalf("the witness touched containers: %v", calls)
	}
	for _, route := range []string{RouteInit, RouteStart, RoutePromote} {
		if err := w.refuseInAutoMode(route); err == nil || !strings.Contains(err.Error(), "witness") {
			t.Errorf("%s: %v", route, err)
		}
	}
	if _, err := os.Stat(leadership.NewStore(w.cfg.StateDir).Path()); err == nil {
		t.Fatal("the witness wrote a manual-mode state file")
	}
}

func TestWitnessStartsWithoutEngineOrMaterial(t *testing.T) {
	cfg := witnessConfig(t)
	cfg.Runtime.Socket = filepath.Join(t.TempDir(), "no-engine.sock")
	cfg.Runtime.Engine = config.EngineDocker
	var logs syncBuffer
	a, err := New(context.Background(), cfg, slog.New(slog.NewTextHandler(&logs, nil)))
	if err != nil {
		t.Fatalf("a witness must start without an engine or cluster material: %v", err)
	}
	if err := a.AutoOnce(ctx); err != nil {
		t.Fatal(err)
	}
	r := a.Status(ctx)
	if r.Healthy || r.Auto == nil || !strings.Contains(r.Auto.MaterialError, "witness init") {
		t.Fatalf("status = %v %+v", r.Problems, r.Auto)
	}
	if !strings.Contains(logs.String(), "cluster material not usable") {
		t.Fatalf("log does not explain:\n%s", logs.String())
	}
}

func TestAutoControlRefusesManualOperations(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true, token: "tok"})
	serving(t, aw, a)
	w := newTestWitness(t, aw)
	mark := aw.mark()
	for _, tc := range []struct {
		agent  *Agent
		want   string
		routes []string
	}{
		// switchover, promote and rejoin have auto-mode versions on a data
		// node (auto_ops_test.go).
		{a.agent(), "auto mode", []string{RouteInit, RouteJoin, RouteStart}},
		{w, "witness", []string{RouteInit, RouteJoin, RouteSwitchover, RoutePromote, RouteRejoin, RouteStart}},
	} {
		h := tc.agent.autoControlHandler(tc.agent.ControlHandler())
		for _, route := range tc.routes {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, route, strings.NewReader(`{"force":true,"confirm":true}`)))
			if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), tc.want) {
				t.Errorf("%s %s: %d %s", tc.agent.cfg.NodeID, route, rec.Code, rec.Body.String())
			}
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, RouteStatus, nil))
		var rep StatusReport
		if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &rep) != nil || rep.Auto == nil {
			t.Errorf("%s status: %d %s", tc.agent.cfg.NodeID, rec.Code, rec.Body.String())
		}
	}
	if ev := aw.eventsSince(mark); len(ev) != 0 {
		t.Fatalf("a refused operation changed something:\n%s", strings.Join(ev, "\n"))
	}

	// The peer API refuses manual mode's demotion, join and takeover.
	srv := a.agent().PeerHandler()
	for path, body := range map[string]string{"/v1/demote": `{"epoch":99}`, "/v1/join": `{"node_id":"b"}`, "/v1/switchover/promote": `{"epoch":1}`} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "auto mode") {
			t.Errorf("POST %s: %d %s", path, rec.Code, rec.Body.String())
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/state", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	var st api.NodeState
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &st) != nil || st.Role != autoRoleLeader || st.Epoch != 1 || !st.Healthy {
		t.Fatalf("GET /v1/state: %d %s", rec.Code, rec.Body.String())
	}
	if !a.synapseRunning() || hasEvent(aw.eventsSince(mark), "a:synapse.stop") {
		t.Fatal("a peer request stopped Synapse")
	}
	// No manual-mode transition was attempted.
	if _, _, err := a.agent().lead.Observe(99); err == nil {
		t.Fatal("the manual leadership is writable in auto mode")
	}
}

func TestAutoRunServesStatusAndLeavesContainers(t *testing.T) {
	aw := newAutoWorld(t)
	dir, err := os.MkdirTemp("", "synha")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	a := aw.addData("a", autoOpts{leader: true, configure: func(c *config.Config) {
		c.Listen.Control = filepath.Join(dir, "ctl.sock")
		c.Traffic.Proxy.Listen = "127.0.0.1:0"
		c.Auto.Patroni.PollInterval = 10 * time.Millisecond
	}})
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.agent().Run(runCtx) }()

	c := api.NewUnixClient(a.cfg.Listen.Control)
	deadline := time.Now().Add(10 * time.Second)
	var rep StatusReport
	for {
		err := c.Do(runCtx, http.MethodGet, RouteStatus, nil, &rep)
		if err == nil && rep.Node.Role == autoRoleLeader && rep.Node.Synapse.Running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the auto loop never started Synapse: %v %+v", err, rep.Node)
		}
		time.Sleep(10 * time.Millisecond)
	}
	var pr PromoteResult
	if err := c.Do(runCtx, http.MethodPost, RoutePromote, map[string]any{}, &pr); err != nil || !pr.NothingToDo {
		t.Fatalf("promote on the leader over the control socket: %v %+v", err, pr)
	}
	mark := aw.mark()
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
		t.Fatal("stopping the agent stopped Synapse")
	}
	assertNoEvent(t, aw.eventsSince(mark), "a:synapse.stop", "a:withdraw")
}

func TestWitnessRun(t *testing.T) {
	aw := newAutoWorld(t)
	cfg := witnessConfig(t)
	cfg.Auto.Patroni.PollInterval = 10 * time.Millisecond
	w, err := NewWithDeps(Deps{Config: cfg, Now: aw.clock.now, Etcd: aw.etcd.client("w")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { w.autoStateClose(false) })
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()
	c := api.NewUnixClient(cfg.Listen.Control)
	deadline := time.Now().Add(10 * time.Second)
	var rep StatusReport
	for c.Do(runCtx, http.MethodGet, RouteStatus, nil, &rep) != nil {
		if time.Now().After(deadline) {
			t.Fatal("the witness never served status")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rep.Node.Role != autoRoleWitness || rep.Auto == nil || rep.Auto.Quorum == nil {
		t.Fatalf("witness status = %+v", rep)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// TestReplicaNotStreamingStaleWalreceiver: a walreceiver that says streaming
// but has heard nothing from the leader for longer than 1.25 times
// wal_receiver_timeout is reported, although Patroni's member state, which
// comes from the same status flag, says streaming; a fresh one is not.
func TestReplicaNotStreamingStaleWalreceiver(t *testing.T) {
	v := patroniView{asked: true, status: patroni.NodeStatus{Role: "replica", State: "running"}}
	cl := patroni.Cluster{Leader: "a", Members: []patroni.Member{
		{Name: "a", Role: "leader", State: "running"},
		{Name: "b", Role: "replica", State: "streaming", LagBytes: 0},
	}}
	snap := func(age time.Duration, timeout time.Duration) pgSnapshot {
		st := postgres.Status{Running: true, InRecovery: true, ReceiverTimeout: timeout,
			WalReceiver: postgres.WalReceiver{PID: 812, Status: "streaming", ReceivedTLI: 3, LastMsgAge: age}}
		st.Streaming = age <= postgres.StreamFreshness(timeout) || timeout == 0
		st.StreamingByFlag = timeout == 0
		return pgSnapshot{status: st}
	}
	if p := replicaNotStreaming("b", v, cl, nil, snap(20*time.Second, time.Minute), 0); p != "" {
		t.Fatalf("a fresh walreceiver is reported: %s", p)
	}
	p := replicaNotStreaming("b", v, cl, nil, snap(3*time.Minute, time.Minute), 0)
	for _, want := range []string{"replica of a but does not stream from it", "has received nothing from the primary for 3m0s",
		"at least every 30s"} {
		if !strings.Contains(p, want) {
			t.Errorf("the problem does not say %q: %q", want, p)
		}
	}
	if p := replicaNotStreaming("b", v, cl, nil, snap(3*time.Minute, 0), 0); p != "" {
		t.Fatalf("reported with wal_receiver_timeout 0, where only the flag counts: %s", p)
	}
	if n := snap(3*time.Minute, 0).status.StreamingNote(); !strings.Contains(n, "wal_receiver_timeout is 0") {
		t.Fatalf("the note does not say streaming rests on the flag: %q", n)
	}
}
