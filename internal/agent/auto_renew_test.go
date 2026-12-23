package agent

// The serving lease of a healthy leader when one etcd member is down (the
// degraded suite's EtcdMemberLosesData): the leader keeps confirming its
// lease while one member refuses connections, hangs or answers slowly, and
// while a tick is held up by a slow step (an engine that answers slowly while
// a container restarts in a loop).

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// heldUpTick runs one watched tick of n in the background, held up in
// Synapse's health check until the returned function ends it.
func heldUpTick(t *testing.T, aw *autoWorld, n *node, interval time.Duration) (lost <-chan bool, end func()) {
	t.Helper()
	aw.hangHealth[n.id].Store(true)
	aw.clock.advance(2 * time.Second) // a health check is due
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan bool, 1)
	go func() { ch <- n.agent().autoTickWatched(ctx, interval) }()
	return ch, func() {
		cancel()
		aw.hangHealth[n.id].Store(false)
	}
}

// The bug of degraded run deg4: a tick held up for longer than what is left
// of the lease (13 s there; an engine call waited while a container restarted
// in a loop) let the lease end on a healthy leader, and the guard stopped
// Synapse. The tick's watcher now confirms the lease itself.
func TestAutoLeaseConfirmedWhileATickIsHeldUp(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ctx := context.Background()
	lost, end := heldUpTick(t, aw, a, 5*time.Millisecond)
	defer end()
	lease := a.cfg.Auto.ServeLease
	step := 250 * time.Millisecond
	// The guard looks after every step of the world clock, as its own
	// goroutine does every 250 ms.
	for passed := time.Duration(0); passed < 3*lease; passed += step {
		time.Sleep(10 * time.Millisecond)
		aw.clock.advance(step)
		a.agent().guardOnce(ctx)
		if !a.synapseRunning() {
			t.Fatalf("Synapse was stopped %s into a held-up tick, with the store readable and Patroni saying yes (lease %s): %s",
				passed, lease, a.agent().serveStatus().Why)
		}
	}
	if st := a.agent().serveStatus(); !st.Serving || st.ConfirmedAgo > 4*time.Second {
		t.Fatalf("after %s of a held-up tick: serving %v, confirmed %s ago (%s)", 3*lease, st.Serving, st.ConfirmedAgo, st.Why)
	}

	// The lease still ends when the store cannot be read: the watcher's read
	// fails like the tick's, and the guard stops Synapse in time.
	aw.etcd.setDown("a", true)
	var stoppedAfter time.Duration
	for passed := step; passed <= lease; passed += step {
		time.Sleep(10 * time.Millisecond)
		aw.clock.advance(step)
		a.agent().guardOnce(ctx)
		if !a.synapseRunning() {
			stoppedAfter = passed
			break
		}
	}
	if a.synapseRunning() {
		t.Fatalf("Synapse kept running for a whole lease (%s) with the store unreadable", lease)
	}
	if limit := lease - a.agent().stopBudget(); stoppedAfter > limit {
		t.Fatalf("Synapse was stopped %s after the store became unreadable; the lease allows %s", stoppedAfter, limit)
	}
	end()
	select {
	case <-lost:
	case <-time.After(5 * time.Second):
		t.Fatal("the tick did not end")
	}
}

// Run auto2, LeaderIsolated: cut off from etcd, the leader's Patroni demoted
// it, and every read of the store took the whole read budget, longer than
// the watcher's interval. The watcher interrupted every tick on Patroni's no
// before the tick reached its database watchdog (autoFence) and its role, so
// the node reported itself the leader for minutes, and only the watchdog's
// guard looked at the database.
//
// Here Patroni says no while its database is still a primary (its demote
// hangs), so that the watchdog has something to kill. The safety property:
//   - Through the tick: one interruption, on the first no; the next tick (at
//     once, as autoLoop ticks again after an interruption) reaches autoFence,
//     and so does every tick after it. In time that is at most I +
//     max(B, autoQueryTimeout) after Patroni's no (the watcher sees it
//     within the interval I, the next tick's poll takes at most the read
//     budget B or Patroni's 2 s), then at least every tick: 4.5 s and
//     3.5 s with the defaults. Its kill comes on the first tick at or after
//     rule (b)'s time, the lock's end less fenceMargin.
//   - Without any tick: the watchdog's guard kills within guardPoll after
//     rule (b)'s time. A tick evaluates the watchdog only every 3.5 s or so
//     while the store is unreadable (D35), more than fenceMargin (2 s), so
//     D21's schedule (the kill before the lock's end) rests on the guard,
//     which neither the tick nor the watcher can hold up.
func TestAutoWatchdogRunsWhilePatroniSaysNoAndTheStoreIsUnreadable(t *testing.T) {
	const watchEvery = 20 * time.Millisecond // shorter than a read, as I < B
	setUp := func(t *testing.T) (*autoWorld, *node, time.Time) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		serving(t, aw, a)
		expiry := aw.clock.now().Add(12 * time.Second)
		aw.etcd.setLock("a", expiry)
		mustAutoTick(t, a) // the watchdog reads the lock's end
		aw.etcd.beforeGet = func(node string) {
			if node == "a" {
				time.Sleep(100 * time.Millisecond)
			}
		}
		aw.etcd.setDown("a", true)
		aw.pat("a").set(func(p *fakePatroni) { p.holds = false }) // still primary and running
		return aw, a, expiry
	}
	lastEval := func(a *node) time.Time {
		am := a.agent().am
		am.mu.Lock()
		defer am.mu.Unlock()
		return am.fence.lastEval
	}

	t.Run("tick", func(t *testing.T) {
		aw, a, expiry := setUp(t)
		fireAt, noAt := expiry.Add(-fenceMargin), aw.clock.now()
		interrupted, reachedAfterNo := 0, 0
		var killAt time.Time
		for aw.clock.now().Before(expiry.Add(5 * time.Second)) {
			mark := aw.mark()
			now := aw.clock.now()
			if a.agent().autoTickWatched(context.Background(), watchEvery) {
				interrupted++
				if interrupted > 1 {
					t.Fatalf("the watcher interrupted %d ticks on the same no from Patroni", interrupted)
				}
				continue // as autoLoop: tick again at once
			}
			if !lastEval(a).Equal(now) {
				t.Fatalf("a tick %s after Patroni's no ended without the database watchdog", now.Sub(noAt))
			}
			reachedAfterNo++
			if killAt.IsZero() && hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
				killAt = now
			}
			aw.clock.advance(time.Second)
		}
		if killAt.Before(fireAt) || !killAt.Before(fireAt.Add(time.Second)) || !killAt.Before(expiry) {
			t.Fatalf("the tick killed the database %s after rule (b)'s time; want on the first tick from it, before the lock's end (%s)",
				killAt.Sub(fireAt), fenceMargin)
		}
		if st := a.agent().autoStatus(context.Background()); st.Node.Role == autoRoleLeader {
			t.Fatalf("a node whose Patroni says no still reports itself the leader: %s", st.Node.Synapse.Reason)
		}
		if a.synapseRunning() {
			t.Fatal("Synapse kept running")
		}
		// Usually the watcher sees the no first (one interruption); on a
		// loaded machine the tick's own poll may finish first (none).
		t.Logf("%d interruption(s); the watchdog ran on all %d ticks after Patroni's no and killed the database %s before the lock's end",
			interrupted, reachedAfterNo, expiry.Sub(killAt))
	})

	t.Run("guard alone", func(t *testing.T) {
		aw, a, expiry := setUp(t)
		fireAt := expiry.Add(-fenceMargin)
		var killAt time.Time
		for killAt.IsZero() && aw.clock.now().Before(expiry) {
			aw.clock.advance(guardPoll)
			mark := aw.mark()
			a.agent().guardOnce(context.Background())
			if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
				killAt = aw.clock.now()
			}
		}
		if killAt.IsZero() || killAt.Before(fireAt) || killAt.After(fireAt.Add(guardPoll)) {
			t.Fatalf("without a tick the guard killed the database at %v, rule (b)'s time is %s", killAt, fireAt)
		}
	})
}

// A read of the watcher's that shows the lock elsewhere is an explicit no:
// Synapse stops at once, before the lease ends, and the tick is interrupted,
// as for Patroni's no. Here Patroni hangs in "leader" while the store shows
// the lock held by b.
func TestAutoWatcherActsOnTheStoreDuringAHeldUpTick(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	lost, end := heldUpTick(t, aw, a, 5*time.Millisecond)
	defer end()
	time.Sleep(200 * time.Millisecond) // the tick reaches the health check
	aw.etcd.setLock("b", time.Time{})
	deadline := time.Now().Add(5 * time.Second)
	for {
		aw.clock.advance(250 * time.Millisecond)
		select {
		case l := <-lost:
			if !l {
				t.Fatal("the tick ended without an interruption")
			}
			if st := a.agent().serveStatus(); st.Standing == "active" || st.Serving {
				t.Fatalf("after the interruption the machine still serves: %+v", st)
			}
			if a.agent().serveState().Status(a.agent().serveClock()).ConfirmedAgo > a.cfg.Auto.ServeLease {
				t.Fatal("the lease ended before the watcher acted")
			}
			return
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("the watcher did not act on the store's lock held by b: %+v", a.agent().serveStatus())
		}
	}
}

// --- the real client against etcd's JSON gateway ---------------------------------

// gateway serves etcd's v3 JSON gateway over the fake store, as node's agent
// sees it, each answer after delay.
func gateway(t *testing.T, e *fakeEtcd, node string, delay time.Duration) string {
	return gatewayLink(t, e, node, func() (time.Duration, bool) { return delay, false })
}

// gatewayLink is gateway behind a link: link says, for each request, how
// long its answer takes and whether it is dropped (no answer at all, until
// the client gives up).
func gatewayLink(t *testing.T, e *fakeEtcd, node string, link func() (delay time.Duration, drop bool)) string {
	t.Helper()
	c := etcdFor{e: e, node: node}
	// closed before the server's Close, which waits for every handler: a
	// dropped request is held until then, or until its client gives up.
	hold := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read first: the server notices a client that went away only
		// once the body is read.
		body, _ := io.ReadAll(r.Body)
		delay, drop := link()
		if drop {
			select {
			case <-r.Context().Done():
			case <-hold:
			}
			return
		}
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		case <-hold:
			return
		}
		if strings.Contains(string(body), "serializable") {
			t.Errorf("a read asked for a serializable answer: %s", body)
		}
		var out any
		var err error
		switch r.URL.Path {
		case "/v3/kv/txn":
			out, err = gatewayTxn(c, body)
		case "/v3/lease/timetolive":
			var req struct {
				ID string `json:"ID"`
			}
			_ = json.Unmarshal(body, &req)
			id, _ := strconv.ParseInt(req.ID, 10, 64)
			var ttl int64
			ttl, err = c.LeaseTimeToLive(r.Context(), id)
			out = map[string]any{"header": gatewayHeader(e), "ID": req.ID, "TTL": strconv.FormatInt(ttl, 10)}
		default:
			http.NotFound(w, r)
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": err.Error(), "code": 14})
			return
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(hold) })
	return srv.URL
}

func gatewayHeader(e *fakeEtcd) map[string]string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return map[string]string{"cluster_id": strconv.FormatUint(e.clusterID, 10), "revision": strconv.FormatInt(e.rev, 10)}
}

func gatewayTxn(c etcdFor, body []byte) (any, error) {
	var req struct {
		Compare []struct {
			Key         string `json:"key"`
			Target      string `json:"target"`
			ModRevision string `json:"mod_revision"`
			Value       string `json:"value"`
		} `json:"compare"`
		Success []struct {
			RequestRange *struct {
				Key string `json:"key"`
			} `json:"request_range"`
			RequestPut *struct {
				Key   string `json:"key"`
				Value string `json:"value"`
			} `json:"request_put"`
		} `json:"success"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return nil, err
	}
	dec := func(s string) string { b, _ := base64.StdEncoding.DecodeString(s); return string(b) }
	if len(req.Success) > 0 && req.Success[0].RequestPut != nil {
		var cmps []etcdgw.Compare
		for _, cm := range req.Compare {
			if cm.Target == "MOD" {
				rev, _ := strconv.ParseInt(cm.ModRevision, 10, 64)
				cmps = append(cmps, etcdgw.ModIs(dec(cm.Key), rev))
			} else {
				cmps = append(cmps, etcdgw.ValueIs(dec(cm.Key), []byte(dec(cm.Value))))
			}
		}
		put := req.Success[0].RequestPut
		ok, _, err := c.PutIfAt(context.Background(), dec(put.Key), []byte(dec(put.Value)), cmps...)
		if err != nil {
			return nil, err
		}
		return map[string]any{"header": gatewayHeader(c.e), "succeeded": ok}, nil
	}
	var keys []string
	for _, op := range req.Success {
		if op.RequestRange == nil {
			return nil, fmt.Errorf("unsupported operation in %s", body)
		}
		keys = append(keys, dec(op.RequestRange.Key))
	}
	kvs, _, err := c.getKeys(keys)
	if err != nil {
		return nil, err
	}
	var responses []any
	for _, k := range keys {
		var list []any
		if kv, ok := kvs[k]; ok {
			list = append(list, map[string]string{"key": base64.StdEncoding.EncodeToString([]byte(k)),
				"value": base64.StdEncoding.EncodeToString(kv.Value), "mod_revision": strconv.FormatInt(kv.ModRevision, 10),
				"lease": strconv.FormatInt(kv.Lease, 10)})
		}
		responses = append(responses, map[string]any{"response_range": map[string]any{"kvs": list}})
	}
	return map[string]any{"header": gatewayHeader(c.e), "succeeded": true, "responses": responses}, nil
}

// refusedURL is an address nothing listens on, and hungURL one that accepts
// connections and never answers.
func refusedURL(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	u := "http://" + ln.Addr().String()
	_ = ln.Close()
	return u
}

func hungURL(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	})
	return "http://" + ln.Addr().String()
}

// The leader's agent, with the real etcd client and its timeouts, keeps its
// lease confirmed and Synapse running for more than two leases while one
// member refuses connections, one hangs and one answers slowly, in several
// orders (its own member first, as the configuration lists it). The world
// clock follows the real time each tick takes, plus the poll interval, so a
// read that waits on the hung member counts against the lease as it would.
// The database watchdog's shortest read (fenceGuardRead, 1 s) succeeds as
// well, on the agent's client and on a fresh one.
func TestAutoLeaseWithARefusedAHungAndASlowMember(t *testing.T) {
	const slow = 150 * time.Millisecond
	layouts := [][3]string{
		{"refused", "hung", "slow"},
		{"hung", "refused", "slow"},
		{"hung", "slow", "refused"},
		{"slow", "hung", "refused"},
	}
	for _, layout := range layouts {
		t.Run(strings.Join(layout[:], "-"), func(t *testing.T) {
			t.Parallel()
			aw := newAutoWorld(t)
			var eps []string
			for _, kind := range layout {
				switch kind {
				case "refused":
					eps = append(eps, refusedURL(t))
				case "hung":
					eps = append(eps, hungURL(t))
				case "slow":
					eps = append(eps, gateway(t, aw.etcd, "a", slow))
				}
			}
			ec := etcdgw.New(eps, nil, testReadBudget())
			a := aw.addData("a", autoOpts{leader: true, load: func() (PatroniClient, EtcdClient, error) {
				return aw.pat("a"), ec, nil
			}})
			servingWithin(t, aw, a, 5)
			lease := a.cfg.Auto.ServeLease
			ctx := context.Background()
			for passed := time.Duration(0); passed < 2*lease+5*time.Second; {
				start := time.Now()
				_ = a.agent().autoTickWatched(ctx, a.cfg.Auto.Patroni.PollInterval)
				d := time.Since(start) + a.cfg.Auto.Patroni.PollInterval
				aw.clock.advance(d)
				passed += d
				a.agent().guardOnce(ctx)
				if st := a.agent().serveStatus(); !st.Serving || !a.synapseRunning() {
					t.Fatalf("%s into the run the leader does not serve (Synapse running %v): %s; last tick took %s",
						passed.Round(10*time.Millisecond), a.synapseRunning(), st.Why, time.Since(start).Round(10*time.Millisecond))
				}
			}
			for _, c := range []*etcdgw.Client{ec, etcdgw.New(eps, nil, testReadBudget())} {
				rctx, cancel := context.WithTimeout(ctx, fenceGuardRead)
				start := time.Now()
				sv := a.agent().readStore(rctx, c)
				cancel()
				if !sv.ok() || sv.lockHolder != "a" || !sv.ttlKnown {
					t.Fatalf("the watchdog's short read failed after %s: %v (lock %q, ttl known %v, ttl error %v)",
						time.Since(start).Round(10*time.Millisecond), sv.err, sv.lockHolder, sv.ttlKnown, sv.ttlErr)
				}
			}
		})
	}
}

// testReadBudget is the read budget of the test world's configuration
// (auto.serve_lease 15 s, a 3 s stop budget, poll interval 1 s): 3.16 s.
func testReadBudget() time.Duration {
	var cfg config.Config
	autoConfig(&cfg, config.ModeAuto)
	return cfg.StoreReadBudget()
}

// The degraded suite's SlowLink at the gateway: every member answers in 1.2
// to 1.8 s (300 ms +/- 100 ms one way, and a linearizable read through a
// follower takes about two round trips), and some requests get no answer at
// all. The leader's agent, with the real client and the budget derived from
// its lease, keeps its lease renewed and Synapse running for more than two
// leases, and the database watchdog does not kill Postgres. Before the
// budget was derived from the lease (2 s a read, 1 s an attempt), every read
// failed and Synapse stopped after one lease.
func TestAutoLeaseOverASlowLossyLink(t *testing.T) {
	t.Parallel()
	aw := newAutoWorld(t)
	var mu sync.Mutex
	rnd := rand.New(rand.NewPCG(7, 11))
	var requests, dropped int
	link := func() (time.Duration, bool) {
		mu.Lock()
		defer mu.Unlock()
		requests++
		if rnd.IntN(6) == 0 {
			dropped++
			return 0, true
		}
		return 1200*time.Millisecond + time.Duration(rnd.Int64N(int64(600*time.Millisecond))), false
	}
	eps := []string{gatewayLink(t, aw.etcd, "a", link), gatewayLink(t, aw.etcd, "a", link), gatewayLink(t, aw.etcd, "a", link)}
	budget := testReadBudget()
	ec := etcdgw.New(eps, nil, budget)
	a := aw.addData("a", autoOpts{leader: true, load: func() (PatroniClient, EtcdClient, error) {
		return aw.pat("a"), ec, nil
	}})
	servingWithin(t, aw, a, 5)
	mark := aw.mark()
	lease := a.cfg.Auto.ServeLease
	ctx := context.Background()
	var longest time.Duration
	for passed := time.Duration(0); passed < 2*lease+5*time.Second; {
		start := time.Now()
		_ = a.agent().autoTickWatched(ctx, a.cfg.Auto.Patroni.PollInterval)
		took := time.Since(start)
		d := took + a.cfg.Auto.Patroni.PollInterval
		aw.clock.advance(d)
		passed += d
		a.agent().guardOnce(ctx)
		a.agent().fenceGuardOnce(ctx)
		st := a.agent().serveStatus()
		if !st.Serving || !a.synapseRunning() {
			t.Fatalf("%s into the run the leader does not serve (Synapse running %v): %s; last tick took %s",
				passed.Round(10*time.Millisecond), a.synapseRunning(), st.Why, took.Round(10*time.Millisecond))
		}
		longest = max(longest, st.ConfirmedAgo)
	}
	if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
		t.Fatal("the database watchdog killed Postgres over a slow link that answers")
	}
	if limit := lease - a.agent().stopBudget(); longest >= limit {
		t.Fatalf("the lease was confirmed %s ago at worst; the stop begins after %s", longest, limit)
	}
	rs := a.agent().am.reads.summary(time.Now(), budget, a.agent().stopAfter())
	if !rs.Slow {
		t.Errorf("reads of up to %s against a budget of %s are not reported slow: %+v", rs.Max, budget, rs)
	}
	mu.Lock()
	t.Logf("%d requests, %d dropped; the lease was confirmed at most %s ago (budget %s); reads: %+v",
		requests, dropped, longest.Round(10*time.Millisecond), budget, rs)
	mu.Unlock()
}
