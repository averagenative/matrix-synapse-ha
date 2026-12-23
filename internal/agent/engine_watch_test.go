package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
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
	a.eng.ctxStrict.Store(true)
	mark := aw.mark()
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("Synapse runs")
	}
	// The look after the stop had time of its own and found Synapse down:
	// no kill.
	if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse.kill") {
		t.Fatalf("Synapse killed after the engine said it was down:\n%s", strings.Join(ev, "\n"))
	}
	if !strings.Contains(a.logs.String(), "Synapse stopped: it must not run here") {
		t.Fatalf("the stop was not confirmed:\n%s", a.logs.String())
	}
	if w := warning(a, wAutoLease); w != "" {
		t.Fatalf("lease warning %q with Synapse down", w)
	}
	// The stop itself got no answer; the inspection after it did.
	if w := warning(a, wEngine); w != "" {
		t.Fatalf("engine warning %q after an answered inspection", w)
	}
}

// The stop fails, the kill takes effect but gets no answer, and the time
// of the look is used up: the look after the kill has time of its own and
// finds Synapse down.
func TestAutoEngineKillsWithoutAnswering(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	engineStalled(a, 400*time.Millisecond, 50*time.Millisecond)
	confirmed := aw.clock.now()
	aw.etcd.setDown("a", true)
	aw.clock.set(confirmed.Add(a.cfg.Auto.ServeLease - a.cfg.SynapseStopBudget()))
	aw.inject("a", "synapse.stop", false)
	a.eng.hang.Store("kill-done", true)
	a.eng.ctxStrict.Store(true)
	mark := aw.mark()
	a.agent().guardOnce(ctx)
	if a.synapseRunning() {
		t.Fatal("Synapse runs")
	}
	if ev := aw.eventsSince(mark); !hasEvent(ev, "a:synapse.kill") {
		t.Fatalf("no kill:\n%s", strings.Join(ev, "\n"))
	}
	if w := warning(a, wAutoLease); w != "" {
		t.Fatalf("lease warning %q with Synapse down", w)
	}
	if !strings.Contains(a.logs.String(), "Synapse stopped: it must not run here") {
		t.Fatalf("the stop was not confirmed:\n%s", a.logs.String())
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

// A fence kill that takes effect but that the engine does not answer before
// the fence's time is up (run d43-deg): a look with its own time finds the
// container down, the kill counts, and nothing says it failed. When the
// container's state cannot be read either, the FAILED report stays.
func TestAutoFenceKillWithoutAnAnswer(t *testing.T) {
	for _, inspectHangs := range []bool{false, true} {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		a.eng.hang.Store("kill-done", true)
		a.eng.ctxStrict.Store(true)
		if inspectHangs {
			a.eng.hang.Store("inspect", true)
		}
		mark := aw.mark()
		kctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		start := time.Now()
		a.agent().fenceKill(kctx, "synapse-postgres", fenceDecision{why: "node b holds the lock", otherHolds: true, tenure: "b/1"},
			postgres.RecoveryUnknown, "the probe failed", "test")
		took := time.Since(start)
		cancel()
		if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
			t.Fatal("no kill")
		}
		if took > fenceKillLook+2*time.Second {
			t.Fatalf("the report took %v (look %v)", took, fenceKillLook)
		}
		logs, w := a.logs.String(), warning(a, wAutoFence)
		am := a.agent().am
		am.mu.Lock()
		kills, unknown := am.fence.kills, am.fence.unknownTenure
		am.mu.Unlock()
		if !inspectHangs {
			if strings.Contains(logs, "FENCING POSTGRES FAILED") || !strings.Contains(logs, "the kill took effect although the container engine did not answer the kill") {
				t.Fatalf("log:\n%s", logs)
			}
			if !strings.Contains(w, "was killed at") || !strings.Contains(w, "the container engine did not answer the kill") ||
				!strings.Contains(w, "found down after it") {
				t.Fatalf("warning %q", w)
			}
			// The kill counts, so the rule against a second kill on an
			// unknown answer in the same tenure holds (P5).
			if kills != 1 || unknown != "b/1" {
				t.Fatalf("kills %d, unknown tenure %q", kills, unknown)
			}
			continue
		}
		if !strings.Contains(logs, "FENCING POSTGRES FAILED: the container engine did not answer the kill") || strings.Contains(logs, "took effect") {
			t.Fatalf("log with the state unreadable:\n%s", logs)
		}
		if !strings.Contains(w, "whether it is down is not known") {
			t.Fatalf("warning %q", w)
		}
		if kills != 0 {
			t.Fatalf("kills %d with the state unreadable", kills)
		}
	}
}

// fenceLook runs the watchdog once on a fresh read of the store, as a poll.
func fenceLook(n *node) {
	ag := n.agent()
	ag.autoFence(ctx, patroniView{}, ag.readStore(ctx, ag.etcdClient()), "poll")
}

// The watchdog would kill the Postgres container, but the engine does not
// answer the lookup of it (run d43-abc, EngineStallWithPatroniFrozen):
// auto.fence says that the kill was wanted, why, and that whether Postgres
// is down is not known, until the fence completes. Nothing is killed while
// the engine does not answer. The session looks its container up through
// the engine too (the faithful fake), so it fails as well; on an armed node
// Patroni's API says what it can, and only for the warning.
func TestAutoFenceLookupUnanswered(t *testing.T) {
	setup := func(t *testing.T) (*autoWorld, *node, *node) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		mustAutoTick(t, b)
		for _, n := range []*node{a, b} {
			n.agent().fenceWait = 200 * time.Millisecond
			n.pg.set(func(p *fakePG) { p.ctxStrict = true })
		}
		return aw, a, b
	}
	patroniHangs := func(aw *autoWorld, id string) { aw.pat(id).set(func(p *fakePatroni) { p.hang = true }) }
	// b's Patroni took the lock; the engine on a does not answer.
	lockMoved := func(aw *autoWorld, a *node) string {
		aw.etcd.setLock("b", time.Time{})
		a.eng.hang.Store("find", true)
		mark := aw.mark()
		start := time.Now()
		fenceLook(a)
		// Patroni is asked alongside the session: the look takes no longer
		// than the lookup and the session.
		if took, most := time.Since(start), a.agent().fenceWait+fenceProbeTimeout+700*time.Millisecond; took > most {
			t.Fatalf("the look took %v, more than %v", took, most)
		}
		if ev := aw.eventsSince(mark); hasEvent(ev, "a:synapse-postgres.kill") {
			t.Fatalf("killed without the engine:\n%s", strings.Join(ev, "\n"))
		}
		return warning(a, wAutoFence)
	}
	const why = "the store shows the leader lock held by b"
	const lookup = "the container engine did not answer the lookup of its container"
	has := func(t *testing.T, w string, want ...string) {
		t.Helper()
		for _, s := range want {
			if !strings.Contains(w, s) {
				t.Fatalf("auto.fence %q lacks %q", w, s)
			}
		}
	}
	wantPrimary := func(t *testing.T, w, says string) {
		t.Helper()
		has(t, w, "was to be killed because "+why, "Postgres: primary", says, lookup, "whether it is down is not known")
	}
	// The role is not known: the warning claims no more than that.
	wantUnknown := func(t *testing.T, w, says string) {
		t.Helper()
		has(t, w, "is due to be killed because "+why,
			"unless a look once the container engine answers finds Postgres unable to accept writes",
			"whether it is a primary is not known", "the session failed: locate Postgres container", says, lookup,
			"whether it is down is not known")
		if strings.Contains(w, "was to be killed") || strings.Contains(w, "Postgres: primary") {
			t.Fatalf("auto.fence %q claims a primary", w)
		}
	}
	killLands := func(t *testing.T, aw *autoWorld, a *node) {
		t.Helper()
		a.eng.hang.Delete("find")
		mark := aw.mark()
		fenceLook(a)
		if !hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
			t.Fatal("not killed once the engine answered")
		}
		if w := warning(a, wAutoFence); !strings.Contains(w, "was killed at") || strings.Contains(w, "is not known") {
			t.Fatalf("auto.fence after the kill: %q", w)
		}
	}

	t.Run("a primary as Patroni reports it, then the engine answers and the kill lands", func(t *testing.T) {
		aw, a, _ := setup(t)
		wantPrimary(t, lockMoved(aw, a), "Patroni reports role primary, state running")
		killLands(t, aw, a)
	})
	t.Run("Patroni does not answer either, then the engine answers and the kill lands", func(t *testing.T) {
		// As in run d43-b: the engine stalls and Patroni is frozen.
		aw, a, _ := setup(t)
		patroniHangs(aw, "a")
		wantUnknown(t, lockMoved(aw, a), "Patroni does not answer")
		killLands(t, aw, a)
	})
	t.Run("Patroni answers with a role that settles nothing", func(t *testing.T) {
		aw, a, _ := setup(t)
		aw.pat("a").set(func(p *fakePatroni) { p.holds, p.role, p.state = false, "replica", "starting" })
		wantUnknown(t, lockMoved(aw, a), "Patroni reports role replica, state starting")
	})
	t.Run("goes when a look finds nothing to kill", func(t *testing.T) {
		aw, a, _ := setup(t)
		patroniHangs(aw, "a")
		wantUnknown(t, lockMoved(aw, a), "Patroni does not answer")
		aw.makeReplica("a")
		a.eng.hang.Delete("find")
		mark := aw.mark()
		fenceLook(a)
		if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
			t.Fatal("a replica was killed")
		}
		if w := warning(a, wAutoFence); w != "" {
			t.Fatalf("auto.fence %q after a look that found a replica", w)
		}
	})
	t.Run("goes when Patroni reports a running replica, the engine still silent", func(t *testing.T) {
		aw, a, _ := setup(t)
		wantPrimary(t, lockMoved(aw, a), "Patroni reports role primary")
		aw.makeReplica("a")
		mark := aw.mark()
		fenceLook(a)
		if hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill") {
			t.Fatal("killed without the engine")
		}
		if w := warning(a, wAutoFence); w != "" {
			t.Fatalf("auto.fence %q", w)
		}
	})
	t.Run("goes when this node holds the lock again", func(t *testing.T) {
		aw, a, _ := setup(t)
		wantPrimary(t, lockMoved(aw, a), "Patroni reports role primary")
		aw.etcd.setLock("a", aw.clock.now().Add(25*time.Second))
		fenceLook(a)
		if w := warning(a, wAutoFence); w != "" {
			t.Fatalf("auto.fence %q while this node holds the lock", w)
		}
	})
	t.Run("another auto.fence message stays", func(t *testing.T) {
		aw, a, _ := setup(t)
		a.agent().warn.set(wAutoFence, "the Postgres container could not be stopped although the coordination store is lost: x")
		aw.etcd.setLock("a", aw.clock.now().Add(25*time.Second))
		fenceLook(a)
		if w := warning(a, wAutoFence); !strings.Contains(w, "could not be stopped") {
			t.Fatalf("auto.fence %q", w)
		}
	})
	// Patroni's answer shapes the warning only: once the engine answers, the
	// look decides on Postgres itself.
	for _, c := range []struct {
		name       string
		patroni    func(p *fakePatroni)
		pgPrimary  bool
		wantKilled bool
	}{
		{"Patroni says replica, Postgres is a primary", func(p *fakePatroni) { p.holds, p.role, p.state = false, "replica", "streaming" }, true, true},
		{"Patroni says primary, Postgres is a replica", func(p *fakePatroni) { p.holds, p.role, p.state = true, "primary", "running" }, false, false},
	} {
		t.Run("the look decides: "+c.name, func(t *testing.T) {
			aw, a, _ := setup(t)
			aw.pat("a").set(c.patroni)
			a.pg.set(func(p *fakePG) { p.primary = c.pgPrimary })
			lockMoved(aw, a)
			a.eng.hang.Delete("find")
			mark := aw.mark()
			fenceLook(a)
			if killed := hasEvent(aw.eventsSince(mark), "a:synapse-postgres.kill"); killed != c.wantKilled {
				t.Fatalf("killed %v, want %v", killed, c.wantKilled)
			}
		})
	}

	// No reason to kill: no warning, whatever the engine does.
	t.Run("an engine stall on the node that holds the lock", func(t *testing.T) {
		aw, a, _ := setup(t)
		aw.etcd.setLock("a", aw.clock.now().Add(25*time.Second))
		a.eng.hang.Store("find", true)
		for range 3 {
			aw.clock.advance(time.Second)
			fenceLook(a)
		}
		if w := warning(a, wAutoFence); w != "" {
			t.Fatalf("auto.fence %q on the lock holder", w)
		}
	})
	t.Run("an engine stall on a standby that never held the lock", func(t *testing.T) {
		// Not armed: only a definite answer of the session counts, and
		// Patroni is not asked, even one that says primary.
		aw, _, b := setup(t)
		b.eng.hang.Store("find", true)
		aw.pat("b").set(func(p *fakePatroni) { p.role, p.state = "primary", "running" })
		aw.pat("b").mu.Lock()
		before := aw.pat("b").calls
		aw.pat("b").mu.Unlock()
		for range 3 {
			aw.clock.advance(time.Second)
			fenceLook(b)
		}
		if w := warning(b, wAutoFence); w != "" {
			t.Fatalf("auto.fence %q on a standby", w)
		}
		aw.pat("b").mu.Lock()
		after := aw.pat("b").calls
		aw.pat("b").mu.Unlock()
		if after != before {
			t.Fatalf("Patroni asked %d times on a node that is not armed", after-before)
		}
		if !strings.Contains(b.agent().fenceStatus(patroniView{}).LastCheck, "cannot be found") {
			t.Fatalf("the watchdog did not look: %+v", b.agent().fenceStatus(patroniView{}))
		}
	})
	t.Run("no answer from the session after a kill in this tenure", func(t *testing.T) {
		// P5: on an unknown answer the fence kills once in b's tenure; a
		// lookup that fails later in it, with no answer from Patroni either,
		// is no reason to say a kill is wanted. A primary is: a look kills
		// one every time.
		aw, a, b := setup(t)
		mustAutoTick(t, b)
		aw.makeReplica("a")
		aw.makeLeader("b")
		aw.injectSticky("a", "pg.inrecovery")
		aw.injectSticky("a", "pg.probe")
		mark := aw.mark()
		fenceLook(a)
		if n := countEvent(aw.eventsSince(mark), "a:synapse-postgres.kill"); n != 1 {
			t.Fatalf("killed %d times", n)
		}
		a.eng.hang.Store("find", true)
		patroniHangs(aw, "a")
		aw.clock.advance(fenceRekill + time.Second)
		fenceLook(a)
		if w := warning(a, wAutoFence); !strings.Contains(w, "was killed at") || strings.Contains(w, "is not known") {
			t.Fatalf("auto.fence %q", w)
		}
		aw.pat("a").set(func(p *fakePatroni) { p.hang, p.role, p.state = false, "primary", "running" })
		fenceLook(a)
		wantPrimary(t, warning(a, wAutoFence), "Patroni reports role primary")
	})
	for _, frozen := range []bool{false, true} {
		t.Run(fmt.Sprintf("an engine stall on a former leader that is a replica (Patroni frozen: %v)", frozen), func(t *testing.T) {
			aw, a, _ := setup(t)
			aw.makeReplica("a")
			if frozen {
				patroniHangs(aw, "a")
			}
			w := lockMoved(aw, a)
			if !frozen {
				if w != "" {
					t.Fatalf("auto.fence %q on a replica that Patroni reports running", w)
				}
				return
			}
			// Nothing without the engine tells that it is a replica: the
			// warning says the role is not known, which is true.
			wantUnknown(t, w, "Patroni does not answer")
		})
	}
}
