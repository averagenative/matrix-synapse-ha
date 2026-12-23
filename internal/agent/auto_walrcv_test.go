package agent

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// Tests of the hung walreceiver watchdog and the leader's view of each
// replica's stream (auto_walrcv.go).

func TestWalReceiverHang(t *testing.T) {
	start := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	base := postgres.Status{Running: true, InRecovery: true, ReceiverTimeout: time.Minute}
	proc := postgres.WalReceiver{LastMsgAge: -1, ProcPID: 7, ProcStart: start, ProcAge: 3 * time.Minute, Wait: "Client/LibpqwalreceiverConnect"}
	with := func(f func(*postgres.Status)) postgres.Status {
		st := base
		st.WalReceiver = proc
		f(&st)
		return st
	}
	for name, c := range map[string]struct {
		st   postgres.Status
		hung bool
		says string
	}{
		"connecting": {st: with(func(*postgres.Status) {}), hung: true,
			says: "has not connected to the primary in 3m0s (waiting in Client/LibpqwalreceiverConnect)"},
		"connecting, young": {st: with(func(s *postgres.Status) { s.WalReceiver.ProcAge = time.Minute })},
		"age unknown":       {st: with(func(s *postgres.Status) { s.WalReceiver.ProcAge = -1 })},
		"no process":        {st: with(func(s *postgres.Status) { s.WalReceiver.ProcPID = 0 })},
		"primary":           {st: with(func(s *postgres.Status) { s.InRecovery = false })},
		"connected, silent": {st: with(func(s *postgres.Status) {
			s.WalReceiver.PID, s.WalReceiver.Status, s.WalReceiver.LastMsgAge, s.WalReceiver.Wait = 7, "streaming", 80*time.Second, "Client/LibpqwalreceiverReceive"
		}), hung: true, says: "says streaming but has received nothing from the primary for 1m20s (waiting in Client/LibpqwalreceiverReceive)"},
		"connected, fresh": {st: with(func(s *postgres.Status) {
			s.WalReceiver.PID, s.WalReceiver.Status, s.WalReceiver.LastMsgAge = 7, "streaming", 70*time.Second
		})},
		"connected, waiting": {st: with(func(s *postgres.Status) {
			s.WalReceiver.PID, s.WalReceiver.Status, s.WalReceiver.LastMsgAge = 7, "waiting", 10*time.Minute
		})},
		"connected, timeout 0": {st: with(func(s *postgres.Status) {
			s.ReceiverTimeout = 0
			s.WalReceiver.PID, s.WalReceiver.Status, s.WalReceiver.LastMsgAge = 7, "streaming", 10*time.Minute
		})},
		"another process's row": {st: with(func(s *postgres.Status) {
			s.WalReceiver.PID, s.WalReceiver.Status, s.WalReceiver.LastMsgAge = 6, "streaming", 10*time.Minute
		})},
	} {
		h, hung := c.st.WalReceiverHang(2 * time.Minute)
		if hung != c.hung || (hung && (h.PID != 7 || !h.Start.Equal(start) || h.Describe() != c.says)) {
			t.Errorf("%s: %+v %v (%q)", name, h, hung, h.Describe())
		}
	}
}

func TestWalrcvNextGap(t *testing.T) {
	var got []time.Duration
	gap := time.Duration(0)
	for range 7 {
		gap = walrcvNextGap(gap)
		got = append(got, gap)
	}
	want := []time.Duration{2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute, 30 * time.Minute, 30 * time.Minute, 30 * time.Minute}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("gaps %v, want %v", got, want)
		}
	}
}

// hungWalrcv makes n's walreceiver a process that connects for good: a new
// one, started at the time of each stop, after each exec that stops it.
type hungWalrcv struct {
	mu    sync.Mutex
	aw    *autoWorld
	pid   int
	start time.Time
	execs []string
	at    []time.Time
	// ignore: the process survives the SIGTERM; answer: the exec's exit.
	ignore bool
	answer int
}

func newHungWalrcv(aw *autoWorld, n *node) *hungWalrcv {
	h := &hungWalrcv{aw: aw, pid: 200, start: aw.clock.now()}
	aw.pat(n.id).set(func(p *fakePatroni) {
		p.state = "running"
		p.walrcv = func(st postgres.Status) postgres.Status {
			h.mu.Lock()
			defer h.mu.Unlock()
			st.WalReceiver.ProcPID, st.WalReceiver.ProcStart = h.pid, h.start
			st.WalReceiver.ProcAge, st.WalReceiver.Wait = aw.clock.now().Sub(h.start), "Client/LibpqwalreceiverConnect"
			return st
		}
	})
	n.fake.ExecFunc = func(id string, opts engine.ExecOptions) (engine.Result, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.execs, h.at = append(h.execs, strings.Join(opts.Cmd, " ")), append(h.at, aw.clock.now())
		if h.answer == 0 && !h.ignore {
			h.pid, h.start = h.pid+1, aw.clock.now()
		}
		return engine.Result{ExitCode: h.answer}, nil
	}
	return h
}

func (h *hungWalrcv) stops() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.execs...)
}

func walrcvWarningOf(n *node) string {
	for _, w := range n.agent().Status(ctx).Warnings {
		if w.Key == wAutoWalReceiver {
			return w.Message
		}
	}
	return ""
}

// A replica's walreceiver that connects for good is stopped once it has
// for 2 minutes, by one exec that names its PID; each new one that hangs is
// stopped too, after 2, 4, 8 ... minutes. Status names each stop, and the
// replica's problem says what the walreceiver does.
func TestAutoWalReceiverWatchdog(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	h := newHungWalrcv(aw, b)
	aw.ticks(t, b, 22, 5*time.Second)
	if s := h.stops(); len(s) != 0 {
		t.Fatalf("stopped before 2 minutes: %v", s)
	}
	r := b.agent().Status(ctx)
	if all := strings.Join(r.Problems, "\n"); !strings.Contains(all, "its walreceiver has not connected to the primary in 1m50s") {
		t.Errorf("b's problems:\n%s", all)
	}
	aw.ticks(t, b, 4, 5*time.Second)
	s := h.stops()
	if len(s) != 1 || !strings.Contains(s[0], "kill -TERM") || !strings.HasSuffix(s[0], " sh 200") {
		t.Fatalf("stops after 2 minutes: %q", s)
	}
	w := walrcvWarningOf(b)
	for _, want := range []string{"the agent stopped this node's walreceiver (PID 200), which has not connected to the primary in 2m",
		"it connects to a afresh", "Stops since", ": 1;"} {
		if !strings.Contains(w, want) {
			t.Errorf("the warning does not say %q: %s", want, w)
		}
	}
	// The next one hangs too: stopped 2 minutes later; the one after, 4
	// minutes after that.
	aw.ticks(t, b, 84, 5*time.Second)
	if s := h.stops(); len(s) != 3 || !strings.HasSuffix(s[1], " sh 201") || !strings.HasSuffix(s[2], " sh 202") {
		t.Fatalf("stops: %q", s)
	}
	h.mu.Lock()
	gap1, gap2 := h.at[1].Sub(h.at[0]), h.at[2].Sub(h.at[1])
	h.mu.Unlock()
	if gap1 < 2*time.Minute || gap1 > 2*time.Minute+15*time.Second || gap2 < 4*time.Minute || gap2 > 4*time.Minute+15*time.Second {
		t.Fatalf("stops %v and %v apart, want 2 and 4 minutes", gap1, gap2)
	}
	// It streams for a moment: the back-off starts over, so the next hang
	// is stopped 2 minutes after it began, not 8 after the last stop.
	aw.pat("b").set(func(p *fakePatroni) { p.state, p.walrcv = "streaming", nil })
	aw.ticks(t, b, 4, 5*time.Second)
	h = newHungWalrcv(aw, b)
	began := aw.clock.now()
	aw.ticks(t, b, 27, 5*time.Second)
	if s := h.stops(); len(s) != 1 || aw.clock.now().Sub(began) > 2*time.Minute+15*time.Second {
		t.Fatalf("a hang after streaming: stops %q", s)
	}
	if w := walrcvWarningOf(b); !strings.Contains(w, ": 4;") {
		t.Fatalf("the warning after the fourth stop: %q", w)
	}
	// It streams: the warning stays until 30 minutes after the last stop.
	aw.pat("b").set(func(p *fakePatroni) { p.state, p.walrcv = "streaming", nil })
	aw.ticks(t, b, 5, 5*time.Minute)
	if w := walrcvWarningOf(b); !strings.Contains(w, ": 4;") {
		t.Fatalf("25 minutes after the last stop: %q", w)
	}
	aw.ticks(t, b, 2, 5*time.Minute)
	if w := walrcvWarningOf(b); w != "" {
		t.Fatalf("35 minutes after the last stop, streaming: %q", w)
	}
	h2 := newHungWalrcv(aw, b)
	aw.ticks(t, b, 27, 5*time.Second)
	if len(h2.stops()) != 1 {
		t.Fatalf("after streaming, a hang is stopped after 2 minutes again: %q", h2.stops())
	}
}

// Once per walreceiver: one that survives its SIGTERM is not stopped again;
// an exec that finds no walreceiver at the PID counts for nothing. Nothing
// is stopped on a replica whose cluster view names no running leader, and a
// node that leads drops the warning.
func TestAutoWalReceiverWatchdogLimits(t *testing.T) {
	t.Run("survives", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		h := newHungWalrcv(aw, b)
		h.ignore = true
		aw.ticks(t, b, 120, 5*time.Second)
		if s := h.stops(); len(s) != 1 || walrcvWarningOf(b) == "" {
			t.Fatalf("stops of one walreceiver: %q, warning %q", s, walrcvWarningOf(b))
		}
		// b leads: it has no walreceiver, and the warning goes.
		aw.pat("b").set(func(p *fakePatroni) { p.walrcv = nil })
		aw.makeReplica("a")
		aw.makeLeader("b")
		aw.ticks(t, b, 2, 5*time.Second)
		if w := walrcvWarningOf(b); w != "" || len(h.stops()) != 1 {
			t.Fatalf("b leads: warning %q, stops %q", w, h.stops())
		}
	})
	t.Run("not a walreceiver", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		h := newHungWalrcv(aw, b)
		h.answer = 3
		aw.ticks(t, b, 30, 5*time.Second)
		if s := h.stops(); len(s) < 2 || walrcvWarningOf(b) != "" {
			t.Fatalf("stops %q, warning %q", s, walrcvWarningOf(b))
		}
	})
	t.Run("stop fails", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		h := newHungWalrcv(aw, b)
		h.answer = 4
		aw.ticks(t, b, 26, 5*time.Second)
		w := walrcvWarningOf(b)
		if s := h.stops(); len(s) != 1 || !strings.Contains(w, "the agent could not stop this node's walreceiver (PID 200)") ||
			!strings.Contains(w, "its process title cannot be read") || !strings.Contains(w, "tries again every 2m0s") {
			t.Fatalf("a failed stop: stops %q, warning %q", s, w)
		}
		aw.ticks(t, b, 24, 5*time.Second)
		if s := h.stops(); len(s) != 2 {
			t.Fatalf("a failed stop is tried again after 2 minutes: %q", s)
		}
		aw.pat("b").set(func(p *fakePatroni) { p.state, p.walrcv = "streaming", nil })
		aw.ticks(t, b, 4, 5*time.Second)
		if w := walrcvWarningOf(b); w != "" {
			t.Fatalf("it streams: %q", w)
		}
	})
	t.Run("Patroni restarts Postgres", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		h := newHungWalrcv(aw, b)
		aw.pat("b").set(func(p *fakePatroni) { p.state = "restarting" })
		aw.ticks(t, b, 40, 5*time.Second)
		if s := h.stops(); len(s) != 0 {
			t.Fatalf("stopped while Patroni restarts Postgres: %q", s)
		}
	})
	t.Run("no running leader", func(t *testing.T) {
		aw := newAutoWorld(t)
		a := aw.addData("a", autoOpts{leader: true})
		b := aw.addData("b", autoOpts{})
		serving(t, aw, a)
		h := newHungWalrcv(aw, b)
		aw.pat("a").set(func(p *fakePatroni) { p.state = "stopped" })
		aw.ticks(t, b, 40, 5*time.Second)
		if s := h.stops(); len(s) != 0 {
			t.Fatalf("stopped without a running leader: %q", s)
		}
	})
}

// The leader warns once another data node has not streamed from it for 30
// s, with what a failover to it now loses; the warning goes when it streams
// again.
func TestAutoReplicaStreamWarning(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.ticks(t, a, 10, 5*time.Second)
	if w := replicaStreamWarningOf(a); w != "" {
		t.Fatalf("b streams: %s", w)
	}
	aw.pat("b").set(func(p *fakePatroni) { p.state, p.lag = "running", 4096 })
	aw.ticks(t, a, 5, 5*time.Second)
	if w := replicaStreamWarningOf(a); w != "" {
		t.Fatalf("warned 25 s after b stopped streaming: %s", w)
	}
	aw.ticks(t, a, 3, 5*time.Second)
	w := replicaStreamWarningOf(a)
	for _, want := range []string{"b has not been seen streaming from this node since", ": it has no replication connection to this node.",
		"a failover to b loses what it lacks (4096 bytes of WAL by Patroni's view)"} {
		if !strings.Contains(w, want) {
			t.Errorf("the warning does not say %q: %s", want, w)
		}
	}
	// Connected and answering, but its flushed WAL stays while a writes.
	stuck := postgres.LSN(0)
	aw.pat("a").set(func(p *fakePatroni) {
		p.walrcv = func(st postgres.Status) postgres.Status {
			if stuck == 0 {
				stuck = st.CurrentLSN
			}
			st.Replicas = []postgres.Replica{{Name: "b", State: "streaming", ReplyAge: time.Second, FlushLSN: stuck,
				FlushLagBytes: int64(st.CurrentLSN-stuck) + 100}}
			return st
		}
	})
	aw.pat("b").set(func(p *fakePatroni) { p.state = "streaming" })
	aw.ticks(t, a, 2, 5*time.Second)
	if w2 := replicaStreamWarningOf(a); !strings.Contains(w2, "its flushed WAL has not moved although this node wrote more") ||
		!strings.Contains(w2, "(100 bytes of WAL)") || w2[:strings.Index(w2, ":")] != w[:strings.Index(w, ":")] {
		t.Fatalf("b connected again, its flushed WAL where it was: %q", w2)
	}
	aw.pat("a").set(func(p *fakePatroni) { p.walrcv = nil })
	aw.ticks(t, a, 2, 5*time.Second)
	if w := replicaStreamWarningOf(a); w != "" {
		t.Fatalf("b streams again: %s", w)
	}
	// Its flushed WAL stops: a warning 30 s later, not before.
	stuck = 0
	aw.pat("a").set(func(p *fakePatroni) {
		p.walrcv = func(st postgres.Status) postgres.Status {
			if stuck == 0 {
				stuck = st.CurrentLSN
			}
			st.Replicas = []postgres.Replica{{Name: "b", State: "streaming", ReplyAge: time.Second, FlushLSN: stuck,
				FlushLagBytes: int64(st.CurrentLSN-stuck) + 100}}
			return st
		}
	})
	aw.ticks(t, a, 5, 5*time.Second)
	if w := replicaStreamWarningOf(a); w != "" {
		t.Fatalf("warned 25 s after b's flushed WAL stopped: %s", w)
	}
	aw.ticks(t, a, 3, 5*time.Second)
	if w := replicaStreamWarningOf(a); !strings.Contains(w, "its flushed WAL has not moved although this node wrote more") {
		t.Fatalf("flush stuck: %q", w)
	}
	// A node that no longer leads drops the warning; the new leader's
	// first look starts the grace, also for a replica that does not stream
	// then.
	aw.pat("a").set(func(p *fakePatroni) { p.walrcv = nil })
	aw.makeReplica("a")
	aw.makeLeader("b")
	aw.pat("a").set(func(p *fakePatroni) { p.state = "running" })
	aw.ticks(t, a, 2, 5*time.Second)
	if w := replicaStreamWarningOf(a); w != "" {
		t.Fatalf("a no longer leads: %s", w)
	}
	b.agent().autoTick(ctx)
	aw.ticks(t, b, 5, 5*time.Second)
	if w := replicaStreamWarningOf(b); w != "" {
		t.Fatalf("warned 25 s into b's term: %s", w)
	}
	aw.ticks(t, b, 2, 5*time.Second)
	if w := replicaStreamWarningOf(b); !strings.Contains(w, "a has not been seen streaming from this node since") {
		t.Fatalf("35 s into b's term: %q", w)
	}
}

func TestReplicaStreamWhy(t *testing.T) {
	ok := postgres.Replica{Name: "b", State: "streaming", ReplyAge: time.Second, FlushLSN: 200, FlushLagBytes: 50}
	prev := replicaSeen{flush: 100}
	for name, c := range map[string]struct {
		r     postgres.Replica
		conn  bool
		known bool
		why   string
	}{
		"streams":                 {r: ok, conn: true, known: true},
		"caught up, flush stays":  {r: postgres.Replica{State: "streaming", ReplyAge: time.Second, FlushLSN: 100}, conn: true, known: true},
		"first look, flush stays": {r: postgres.Replica{State: "streaming", ReplyAge: time.Second, FlushLSN: 100, FlushLagBytes: 9}, conn: true},
		"no connection":           {why: "it has no replication connection to this node"},
		"catchup":                 {r: postgres.Replica{State: "catchup", ReplyAge: time.Second}, conn: true, known: true, why: `its replication connection is in state "catchup"`},
		"no answer":               {r: postgres.Replica{State: "streaming", ReplyAge: 45 * time.Second}, conn: true, known: true, why: "it has not answered on its replication connection for 45s"},
		"answer unknown":          {r: postgres.Replica{State: "streaming", ReplyAge: -1}, conn: true, known: true, why: "it has not answered on its replication connection for an unknown time"},
		"flush stays":             {r: postgres.Replica{State: "streaming", ReplyAge: time.Second, FlushLSN: 100, FlushLagBytes: 9}, conn: true, known: true, why: "its flushed WAL has not moved although this node wrote more"},
	} {
		if got := replicaStreamWhy(c.r, c.conn, prev, c.known, 30*time.Second); got != c.why {
			t.Errorf("%s: %q, want %q", name, got, c.why)
		}
	}
}

// The stop script sends SIGTERM to a walreceiver (by its process title) and
// exits 3 for any other process, and for none.
func TestWalrcvStopScript(t *testing.T) {
	run := func(pid int) int {
		err := exec.Command("sh", "-c", walrcvStopScript, "sh", strconv.Itoa(pid)).Run()
		var ee *exec.ExitError
		switch {
		case err == nil:
			return 0
		case errors.As(err, &ee):
			return ee.ExitCode()
		}
		t.Fatal(err)
		return -1
	}
	start := func(argv0 string) *exec.Cmd {
		c := exec.Command("bash", "-c", `exec -a "$0" sleep 60`, argv0)
		if err := c.Start(); err != nil {
			t.Skipf("bash: %v", err)
		}
		t.Cleanup(func() { _ = c.Process.Kill(); _ = c.Wait() })
		// Until the exec has replaced bash's title.
		for i := 0; i < 100; i++ {
			if b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", c.Process.Pid)); strings.HasPrefix(string(b), argv0) {
				return c
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("the title of %d did not change", c.Process.Pid)
		return nil
	}
	other := start("postgres: startup recovering 000000010000000000000003")
	if code := run(other.Process.Pid); code != 3 {
		t.Fatalf("another process: exit %d, want 3", code)
	}
	if err := other.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("another process was signalled: %v", err)
	}
	w := start("postgres: walreceiver ")
	if code := run(w.Process.Pid); code != 0 {
		t.Fatalf("a walreceiver: exit %d, want 0", code)
	}
	err := w.Wait()
	var ee *exec.ExitError
	if !errors.As(err, &ee) || ee.Sys().(syscall.WaitStatus).Signal() != syscall.SIGTERM {
		t.Fatalf("the walreceiver ended with %v, want SIGTERM", err)
	}
	if code := run(w.Process.Pid); code != 3 {
		t.Fatalf("a PID without a process: exit %d, want 3", code)
	}
}

func replicaStreamWarningOf(n *node) string {
	for _, w := range n.agent().Status(ctx).Warnings {
		if w.Key == wAutoReplicaStream {
			return w.Message
		}
	}
	return ""
}
