package agent

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

// leaderCode is what GET /leader of n's traffic endpoint answers.
func leaderCode(n *node) int {
	rec := httptest.NewRecorder()
	n.traffic.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/leader", nil))
	return rec.Code
}

// warning is n's warning under key, "" when there is none.
func warning(n *node, key string) string {
	for _, w := range n.agent().warn.list() {
		if w.Key == key {
			return w.Message
		}
	}
	return ""
}

func (c *clock) set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

// changeContainer changes the fake engine's container id behind the agent's
// back.
func changeContainer(t *testing.T, n *node, id string, f func(*engine.Container)) {
	t.Helper()
	ct, err := n.fake.Inspect(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	f(&ct)
	n.fake.Add(ct)
}

func waitFor(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(within); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not within %s: %s", within, what)
		}
	}
}

// engineStalled sets n up for a stalled engine: the guard waits wait for the
// engine in one look, and status shows a call that has waited slow.
func engineStalled(n *node, wait, slow time.Duration) {
	ag := n.agent()
	ag.guardWait = wait
	ag.eng.(*watchedEngine).w.mu.Lock()
	ag.eng.(*watchedEngine).w.slow = slow
	ag.eng.(*watchedEngine).w.mu.Unlock()
}

// /leader answers 503 from the machine's stop point on, at request time,
// before the guard or the tick has done anything (D39).
func TestAutoLeaderEndpointEndsAtTheStopPoint(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	if code := leaderCode(a); code != http.StatusOK {
		t.Fatalf("/leader %d while serving", code)
	}
	confirmed := aw.clock.now()
	aw.etcd.setDown("a", true)
	stopAt := confirmed.Add(a.cfg.Auto.ServeLease - a.cfg.SynapseStopBudget())
	aw.clock.set(stopAt.Add(-10 * time.Millisecond))
	if code := leaderCode(a); code != http.StatusOK {
		t.Fatalf("/leader %d before the stop point", code)
	}
	aw.clock.set(stopAt)
	if code := leaderCode(a); code != http.StatusServiceUnavailable {
		t.Fatalf("/leader %d at the stop point, want 503", code)
	}
	if !a.traffic.isAnnounced() || !a.synapseRunning() {
		t.Fatal("the test wants /leader asked before the guard has run")
	}
}

// The engine does not answer the lookup of Synapse's container when the
// lease ends: the guard withdraws first, status says the engine does not
// answer and that whether Synapse runs is not known (not that it "could not
// be stopped"); once the engine answers, Synapse is stopped and the
// warnings go.
func TestAutoEngineHangsAtLookup(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	engineStalled(a, 400*time.Millisecond, 50*time.Millisecond)
	confirmed := aw.clock.now()
	aw.etcd.setDown("a", true)
	aw.clock.set(confirmed.Add(a.cfg.Auto.ServeLease - a.cfg.SynapseStopBudget()))
	a.eng.hang.Store("find", true)
	done := make(chan struct{})
	go func() { defer close(done); a.agent().guardOnce(ctx) }()
	waitFor(t, "withdrawn while the lookup hangs", 2*time.Second, func() bool { return !a.traffic.isAnnounced() })
	waitFor(t, "the engine warning while the lookup hangs", 2*time.Second, func() bool {
		return strings.Contains(warning(a, wEngine), "looking up container synapse has waited")
	})
	select {
	case <-done:
		t.Fatal("the guard returned while the lookup hung")
	default:
	}
	<-done
	if !a.synapseRunning() {
		t.Fatal("the stand-in engine stopped Synapse without answering")
	}
	if w := warning(a, wAutoLease); !strings.Contains(w, "whether it runs is not known") || strings.Contains(w, "could not be stopped") {
		t.Fatalf("lease warning %q", w)
	}
	if w := warning(a, wEngine); !strings.Contains(w, "the container engine does not answer: looking up container synapse failed") {
		t.Fatalf("engine warning %q", w)
	}
	if code := leaderCode(a); code != http.StatusServiceUnavailable {
		t.Fatalf("/leader %d", code)
	}
	// The engine answers again.
	a.eng.hang.Delete("find")
	aw.clock.advance(time.Second)
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("Synapse runs after the engine answered")
	}
	if w := warning(a, wEngine); w != "" {
		t.Fatalf("engine warning %q after the engine answered", w)
	}
}

// The engine finds Synapse's container but does not answer its stop, its
// inspection or its kill: the same, and no "could not be stopped".
func TestAutoEngineHangsAtStop(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	engineStalled(a, 400*time.Millisecond, 50*time.Millisecond)
	confirmed := aw.clock.now()
	aw.etcd.setDown("a", true)
	aw.clock.set(confirmed.Add(a.cfg.Auto.ServeLease - a.cfg.SynapseStopBudget()))
	for _, v := range []string{"stop", "inspect", "kill"} {
		a.eng.hang.Store(v, true)
	}
	done := make(chan struct{})
	go func() { defer close(done); a.agent().guardOnce(ctx) }()
	waitFor(t, "withdrawn while the stop hangs", 2*time.Second, func() bool { return !a.traffic.isAnnounced() })
	waitFor(t, "the engine warning while the stop hangs", 2*time.Second, func() bool {
		return strings.Contains(warning(a, wEngine), "stopping container")
	})
	<-done
	if w := warning(a, wAutoLease); !strings.Contains(w, "whether it is stopped is not known") || strings.Contains(w, "could not be stopped") {
		t.Fatalf("lease warning %q", w)
	}
	if w := warning(a, wEngine); !strings.Contains(w, "the container engine does not answer") {
		t.Fatalf("engine warning %q", w)
	}
	for _, v := range []string{"stop", "inspect", "kill"} {
		a.eng.hang.Delete(v)
	}
	aw.clock.advance(time.Second)
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("Synapse runs after the engine answered")
	}
	if w := warning(a, wEngine); w != "" {
		t.Fatalf("engine warning %q after the engine answered", w)
	}
}

// The engine stops Synapse but does not answer the stop: once an inspection
// shows it down, nothing says it "could not be stopped".
func TestAutoEngineStopsWithoutAnswering(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	engineStalled(a, 400*time.Millisecond, 50*time.Millisecond)
	confirmed := aw.clock.now()
	aw.etcd.setDown("a", true)
	aw.clock.set(confirmed.Add(a.cfg.Auto.ServeLease - a.cfg.SynapseStopBudget()))
	a.eng.hang.Store("stop-done", true)
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("Synapse runs")
	}
	if w := warning(a, wAutoLease); w != "" {
		t.Fatalf("lease warning %q with Synapse down", w)
	}
	// The stop itself got no answer; the inspection after it did.
	if w := warning(a, wEngine); w != "" {
		t.Fatalf("engine warning %q after an answered inspection", w)
	}
}

// The serving lease file (D39): the machine's stop point on both clocks
// while Synapse may run, an expired lease once it may not.
func TestAutoServeLeaseFile(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	if err := ag.am.leaseW.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	read := func() leaseFile {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(a.cfg.Synapse.LeaseDir, leaseFileName))
		if err != nil {
			t.Fatal(err)
		}
		var l leaseFile
		if err := json.Unmarshal(data, &l); err != nil {
			t.Fatal(err)
		}
		return l
	}
	l := read()
	now := ag.serveClock()
	st := ag.serveState().Status(now)
	id, up, _ := aw.bootClock()
	stopIn := st.StopIn
	if l.Expired || l.BootID != id || l.Node != "a" || l.KillAfter != config.CeilSecond(a.cfg.Synapse.StopTimeout).Seconds() {
		t.Fatalf("lease %+v", l)
	}
	// Never later than the stop point, on either clock; at most the
	// coalescing tolerance earlier.
	wallStop := float64(now.Wall.Add(stopIn).UnixNano()) / 1e9
	bootStop := (up + stopIn).Seconds()
	if l.NotAfter > wallStop+1e-6 || l.NotAfter < wallStop-leaseLater.Seconds()-1e-6 {
		t.Fatalf("not_after %.3f, stop point %.3f", l.NotAfter, wallStop)
	}
	if l.BootUntil > bootStop+1e-6 || l.BootUntil < bootStop-leaseLater.Seconds()-1e-6 {
		t.Fatalf("boot_until %.3f, stop point %.3f", l.BootUntil, bootStop)
	}
	// Renewed with every confirmation.
	aw.clock.advance(2 * time.Second)
	mustAutoTick(t, a)
	if err := ag.am.leaseW.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if l2 := read(); l2.BootUntil < l.BootUntil+1.5 {
		t.Fatalf("not renewed: %.3f then %.3f", l.BootUntil, l2.BootUntil)
	}
	// Once the machine says Synapse may not run, the file says so at once:
	// expired, ending now on both clocks (the watcher sends SIGTERM, not
	// SIGKILL), and staying so.
	l2 := read()
	ag.am.mu.Lock()
	expNow := ag.serveClock()
	ag.publishLease(serve.State{}, expNow)
	ag.am.mu.Unlock()
	if err := ag.am.leaseW.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	l3 := read()
	if !l3.Expired || l3.BootID != id || l3.BootUntil != expNow.Boot.Up.Seconds() ||
		l3.NotAfter != float64(expNow.Wall.UnixNano())/1e9 {
		t.Fatalf("lease %+v, want expired at %v / %v", l3, expNow.Boot.Up, expNow.Wall)
	}
	aw.clock.advance(5 * time.Second)
	ag.am.mu.Lock()
	ag.publishLease(serve.State{}, ag.serveClock())
	ag.am.mu.Unlock()
	if err := ag.am.leaseW.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if l4 := read(); l4 != l3 {
		t.Fatalf("a later expiry moved the end: %+v, then %+v", l3, l4)
	}
	// An expiry after the lease's end (a late tick) ends no later than the
	// lease the machine granted.
	ag.am.mu.Lock()
	ag.am.leaseW.offer(l2)
	late := ag.serveClock()
	late.Wall = late.Wall.Add(time.Minute)
	late.Boot.Up += time.Minute
	ag.publishLease(serve.State{}, late)
	ag.am.mu.Unlock()
	if err := ag.am.leaseW.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if l5 := read(); !l5.Expired || l5.BootUntil != l2.BootUntil || l5.NotAfter != l2.NotAfter {
		t.Fatalf("a late expiry %+v, want the end of %+v", l5, l2)
	}
}

// A lease that cannot be written refuses the start (the gate would refuse
// it), and status says so.
func TestAutoServeLeaseFileUnwritable(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true, configure: func(c *config.Config) {
		f := filepath.Join(filepath.Dir(c.Synapse.LeaseDir), "not-a-directory")
		if err := os.WriteFile(f, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		c.Synapse.LeaseDir = filepath.Join(f, "lease")
	}})
	for range 10 {
		aw.clock.advance(time.Second)
		_ = autoTick(t, a)
	}
	if a.synapseRunning() {
		t.Fatal("Synapse was started without its lease in the file")
	}
	if w := warning(a, wLeaseFile); !strings.Contains(w, "could not be written") {
		t.Fatalf("lease file warning %q", w)
	}
}

// The start is refused while the Synapse container does not run the lease
// watcher (D39), and status says how to fix it.
func TestAutoStartNeedsTheLeaseWatcher(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	changeContainer(t, a, "synapse", func(c *engine.Container) { c.Env = nil })
	for range 10 {
		aw.clock.advance(time.Second)
		_ = autoTick(t, a)
	}
	if a.synapseRunning() {
		t.Fatal("Synapse was started without its lease watcher")
	}
	if w := warning(a, wLeaseWatcher); !strings.Contains(w, "SYNHA_SERVE_LEASE is not set") {
		t.Fatalf("watcher warning %q", w)
	}
	changeContainer(t, a, "synapse", func(c *engine.Container) {
		c.Env = []string{leaseEnv + "=" + filepath.Join(a.cfg.Synapse.LeaseDir, leaseFileName)}
	})
	servingWithin(t, aw, a, 10)
	if w := warning(a, wLeaseWatcher); w != "" {
		t.Fatalf("watcher warning %q after the fix", w)
	}
}

func TestLeaseWatcherProblem(t *testing.T) {
	dir := "/synha-lease"
	env := []string{"PATH=/bin", leaseEnv + "=/synha-lease/lease"}
	ro := []engine.Mount{{Type: "volume", Name: "synha-lease", Destination: dir}}
	rw := []engine.Mount{{Type: "volume", Name: "synha-lease", Destination: dir, RW: true}}
	for _, tc := range []struct {
		name string
		ct   engine.Container
		want string
	}{
		{"watched", engine.Container{Env: env, Mounts: ro}, ""},
		{"no env", engine.Container{Mounts: ro}, "is not set"},
		{"empty env", engine.Container{Env: []string{leaseEnv + "="}, Mounts: ro}, "is not set"},
		{"another file", engine.Container{Env: []string{leaseEnv + "=/tmp/lease"}, Mounts: ro}, "not /synha-lease/lease"},
		{"no mount", engine.Container{Env: env}, "does not mount"},
		{"read-write", engine.Container{Env: env, Mounts: rw}, "read-only"},
	} {
		got := leaseWatcherProblem(tc.ct, dir)
		if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// The writer never blocks the caller, and writes the newest lease last.
func TestLeaseWriterCoalesces(t *testing.T) {
	dir := t.TempDir()
	var warned []string
	w := newLeaseWriter(dir, func(m string) { warned = append(warned, m) })
	defer w.close()
	base := leaseFile{BootID: "b", BootUntil: 100, BootWritten: 90, NotAfter: 1000, KillAfter: 5, Node: "a", Epoch: 1}
	w.offer(base)
	later := base
	later.BootUntil, later.NotAfter = 100.05, 1000.05
	w.offer(later) // within the tolerance: not written
	if err := w.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	read := func() leaseFile {
		data, err := os.ReadFile(filepath.Join(dir, leaseFileName))
		if err != nil {
			t.Fatal(err)
		}
		var l leaseFile
		if err := json.Unmarshal(data, &l); err != nil {
			t.Fatal(err)
		}
		return l
	}
	if l := read(); l.BootUntil != 100 {
		t.Fatalf("boot_until %v", l.BootUntil)
	}
	// Earlier by any amount, on either clock: written.
	for _, e := range []struct{ boot, wall float64 }{{99.99, 1000}, {100, 999.99}} {
		l := base
		l.BootUntil, l.NotAfter = e.boot, e.wall
		w.offer(l)
		if err := w.flush(2 * time.Second); err != nil {
			t.Fatal(err)
		}
		if got := read(); got.BootUntil != e.boot || got.NotAfter != e.wall {
			t.Fatalf("an earlier end (%v, %v) was not written: the file has (%v, %v)", e.boot, e.wall, got.BootUntil, got.NotAfter)
		}
	}
	for i := range 50 {
		l := base
		l.BootUntil, l.NotAfter = 101+float64(i), 1001+float64(i)
		w.offer(l)
	}
	if err := w.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if l := read(); l.BootUntil != 150 {
		t.Fatalf("boot_until %v, want the newest", l.BootUntil)
	}
	// An expired lease ends no later than the lease before it, and a
	// later expiry changes nothing.
	w.offer(leaseFile{BootID: "b", Expired: true, Node: "a", BootUntil: 140, BootWritten: 140, NotAfter: 1200, KillAfter: 5})
	if err := w.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if l := read(); !l.Expired || l.BootID != "b" || l.BootUntil != 140 || l.NotAfter != 1050 {
		t.Fatalf("lease %+v", l)
	}
	w.offer(leaseFile{BootID: "b", Expired: true, Node: "a", BootUntil: 130, BootWritten: 130, NotAfter: 1030, KillAfter: 5})
	if err := w.flush(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	if l := read(); l.BootUntil != 140 || l.NotAfter != 1050 {
		t.Fatalf("a second expiry was written: %+v", l)
	}
	if _, err := os.Stat(filepath.Join(dir, leaseFileName+".tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("temporary file left: %v", err)
	}
	for _, m := range warned {
		if m != "" {
			t.Fatalf("warned %q", m)
		}
	}
}

// An agent restart under a recent lease keeps Synapse (D32 rule 5), and so
// does the lease file: the restarted agent never writes an expired lease
// (it may write an earlier end: its machine counts from the confirmation it
// persisted), and renews it once it has claimed again.
func TestAutoServeLeaseAcrossAgentRestart(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	read := func() leaseFile {
		t.Helper()
		if err := a.agent().am.leaseW.flush(2 * time.Second); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(a.cfg.Synapse.LeaseDir, leaseFileName))
		if err != nil {
			t.Fatal(err)
		}
		var l leaseFile
		if err := json.Unmarshal(data, &l); err != nil {
			t.Fatal(err)
		}
		return l
	}
	before := read()
	mark := aw.mark()
	aw.clock.advance(2 * time.Second)
	aw.restartAuto(a)
	l := read()
	for i := range 6 {
		a.agent().guardOnce(ctx)
		if n := read(); n.Expired || n.BootUntil < before.BootUntil-3 {
			t.Fatalf("step %d after the restart: lease %+v, before the restart %+v", i, n, before)
		} else {
			l = n
		}
		aw.clock.advance(500 * time.Millisecond)
		_ = autoTick(t, a)
	}
	if hasEvent(aw.eventsSince(mark), "a:synapse.stop") || !a.synapseRunning() {
		t.Fatalf("Synapse stopped across the restart:\n%s", strings.Join(aw.eventsSince(mark), "\n"))
	}
	if l.BootUntil <= before.BootUntil+1 {
		t.Fatalf("not renewed after the restart: %.3f, before %.3f", l.BootUntil, before.BootUntil)
	}
}

// A Synapse that runs in a container without the lease watcher (one from an
// older compose file, adopted after an agent upgrade) is shown in status.
func TestAutoStatusWarnsOfAnUnwatchedSynapse(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	unwatched := func() bool {
		for _, w := range a.agent().autoStatus(ctx).Warnings {
			if w.Key == wLeaseWatcher && strings.Contains(w.Message, "runs here without synha's lease watcher") {
				return true
			}
		}
		return false
	}
	if unwatched() {
		t.Fatal("warned with the watcher in place")
	}
	changeContainer(t, a, "synapse", func(c *engine.Container) { c.Env = nil })
	if !unwatched() {
		t.Fatal("no warning for a Synapse without its lease watcher")
	}
}
