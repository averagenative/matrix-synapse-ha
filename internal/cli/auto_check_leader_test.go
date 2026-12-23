package cli

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

// backingOff is the placement status of d45-auto2's back-off after the
// rolling etcd upgrade.
func backingOff() *agent.EtcdLeaderStatus {
	return &agent.EtcdLeaderStatus{Member: "node-w", Term: 29, Choice: "standby", Placement: "backing off", Target: "node-b",
		Why: "leadership left the member it was kept on 2 times in a row; moving again after 2026-12-20T23:04:28Z"}
}

func TestEtcdLeaderRow(t *testing.T) {
	with := func(l *agent.EtcdLeaderStatus) agent.StatusReport {
		return agent.StatusReport{Auto: &agent.AutoStatus{EtcdLeader: l}}
	}
	state := func(placement, why string) *agent.EtcdLeaderStatus {
		return &agent.EtcdLeaderStatus{Member: "node-b", Term: 7, Choice: "standby", Placement: placement, Why: why, Target: "node-b"}
	}
	const backingLine = "leadership: node-w's member (term 29); kept on the standby node's member; backing off: leadership left the " +
		"member it was kept on 2 times in a row; moving again after 2026-12-20T23:04:28Z"
	cases := []struct {
		name   string
		rep    agent.StatusReport
		err    error
		result string
		detail string // the whole detail
	}{
		{"agent not running", agent.StatusReport{}, errors.New("cannot reach the local agent at /run/synha/control.sock: connect: " +
			"no such file or directory; is `synha agent` running?"), resSkip,
			"the local agent does not answer (cannot reach the local agent at /run/synha/control.sock: connect: no such file or " +
				"directory; is `synha agent` running?); `synha status` on the serving node shows where etcd's leadership is kept"},
		{"agent answers without automatic mode", agent.StatusReport{}, nil, resSkip,
			"the local agent's status has no etcd leadership (not in automatic mode yet); `synha status` on the serving node " +
				"shows where it is kept"},
		{"automatic status without leadership", agent.StatusReport{Auto: &agent.AutoStatus{}}, nil, resSkip,
			"the local agent's status has no etcd leadership (not in automatic mode yet); `synha status` on the serving node " +
				"shows where it is kept"},
		{"backing off", with(backingOff()), nil, resWarn, backingLine + `. It ends by itself (runbook "Steps: etcd")`},
		{"cannot place", with(state("cannot place", "no member that answers leads")), nil, resWarn,
			"leadership: node-b's member (term 7); kept on the standby node's member; cannot place: no member that answers leads"},
		{"move failed", with(state("move failed", "moving leadership failed")), nil, resWarn,
			"leadership: node-b's member (term 7); kept on the standby node's member; move failed: moving leadership failed"},
		{"placed", with(state("placed", "the standby's member (node-b) is healthy and caught up")), nil, resOK,
			"leadership: node-b's member (term 7); kept on the standby node's member; placed: the standby's member (node-b) is " +
				"healthy and caught up"},
		{"moved", with(state("moved", "moved")), nil, resOK, "leadership: node-b's member (term 7); kept on the standby node's member; moved: moved"},
		{"waiting", with(state("waiting", "the last move was 20s ago")), nil, resOK,
			"leadership: node-b's member (term 7); kept on the standby node's member; waiting: the last move was 20s ago"},
		{"held", with(state("held", "the hold file holds it")), nil, resOK,
			"leadership: node-b's member (term 7); kept on the standby node's member; held: the hold file holds it"},
		{"paused", with(state("paused", "a switchover runs")), nil, resOK,
			"leadership: node-b's member (term 7); kept on the standby node's member; paused: a switchover runs"},
		{"off", with(&agent.EtcdLeaderStatus{Member: "node-w", Term: 3, Choice: "off", Placement: "off"}), nil, resOK,
			"leadership: node-w's member (term 3); placement off (auto.etcd.place_leader)"},
		{"a standby", with(&agent.EtcdLeaderStatus{Member: "node-b", Term: 7, Choice: "standby", Placement: "not serving"}), nil, resOK,
			"leadership: node-b's member (term 7); placed by the serving node"},
		{"the witness", with(&agent.EtcdLeaderStatus{Member: "node-b", Term: 7}), nil, resOK, "leadership: node-b's member (term 7)"},
		{"no leader", with(&agent.EtcdLeaderStatus{Term: 9}), nil, resOK, "leadership: no member that answers leads (term 9)"},
	}
	for _, c := range cases {
		r := etcdLeaderRow(c.rep, c.err)
		if r.name != "etcd leadership" || r.result != c.result || r.detail != c.detail {
			t.Errorf("%s: row %q %q\n%q\nwant %q %q\n%q", c.name, r.name, r.result, r.detail, "etcd leadership", c.result, c.detail)
		}
	}
}

// hangingSocket is a control socket that takes connections and never
// answers.
func hangingSocket(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "synha-hang")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "ctl.sock")
	ln, err := net.Listen("unix", path)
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
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return path
}

// shortDir is a temporary directory with a path short enough for a unix
// socket in it.
func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "synha-sock")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestEtcdLeaderRowAsync(t *testing.T) {
	old := etcdLeaderCheckTimeout
	etcdLeaderCheckTimeout = 300 * time.Millisecond
	t.Cleanup(func() { etcdLeaderCheckTimeout = old })
	ask := func(t *testing.T, sock string) (checkRow, time.Duration) {
		t.Helper()
		a := &app{socket: sock}
		start := time.Now()
		row := a.etcdLeaderRowAsync(context.Background())
		r := row()
		return r, time.Since(start)
	}

	t.Run("agent not running", func(t *testing.T) {
		r, took := ask(t, filepath.Join(shortDir(t), "none.sock"))
		if r.result != resSkip || !strings.Contains(r.detail, "cannot reach the local agent") || took >= etcdLeaderCheckTimeout {
			t.Errorf("row %+v after %v", r, took)
		}
	})
	t.Run("agent hangs", func(t *testing.T) {
		r, took := ask(t, hangingSocket(t))
		if r.result != resSkip || !strings.HasPrefix(r.detail, "the local agent does not answer (") ||
			took < etcdLeaderCheckTimeout-50*time.Millisecond || took > etcdLeaderCheckTimeout+200*time.Millisecond {
			t.Errorf("row %+v after %v", r, took)
		}
	})
	t.Run("agent answers after the timeout", func(t *testing.T) {
		f := newFakeAgent(t, func(string, map[string]any) (int, any) {
			time.Sleep(time.Second)
			return http.StatusOK, agent.StatusReport{Auto: &agent.AutoStatus{EtcdLeader: backingOff()}}
		})
		r, took := ask(t, f.sock)
		if r.result != resSkip || took > etcdLeaderCheckTimeout+200*time.Millisecond {
			t.Errorf("row %+v after %v", r, took)
		}
	})
	t.Run("asked while the other checks run", func(t *testing.T) {
		etcdLeaderCheckTimeout = time.Second
		defer func() { etcdLeaderCheckTimeout = 300 * time.Millisecond }()
		f := newFakeAgent(t, func(string, map[string]any) (int, any) {
			time.Sleep(200 * time.Millisecond)
			return http.StatusOK, agent.StatusReport{Auto: &agent.AutoStatus{EtcdLeader: backingOff()}}
		})
		a := &app{socket: f.sock}
		row := a.etcdLeaderRowAsync(context.Background())
		time.Sleep(400 * time.Millisecond) // the etcd checks
		start := time.Now()
		if r := row(); r.result != resWarn || time.Since(start) > 100*time.Millisecond {
			t.Errorf("row %+v %v after the other checks", r, time.Since(start))
		}
	})
	t.Run("an answer that is in counts after the timeout", func(t *testing.T) {
		f := newFakeAgent(t, func(string, map[string]any) (int, any) {
			return http.StatusOK, agent.StatusReport{Auto: &agent.AutoStatus{EtcdLeader: backingOff()}}
		})
		a := &app{socket: f.sock}
		for i := range 20 {
			row := a.etcdLeaderRowAsync(context.Background())
			time.Sleep(etcdLeaderCheckTimeout + 50*time.Millisecond) // etcd checks that took longer
			if r := row(); r.result != resWarn {
				t.Fatalf("try %d: row %+v", i, r)
			}
		}
	})
	t.Run("agent answers with an error", func(t *testing.T) {
		f := newFakeAgent(t, func(string, map[string]any) (int, any) { return http.StatusInternalServerError, "status failed" })
		if r, _ := ask(t, f.sock); r.result != resSkip || !strings.Contains(r.detail, "(status failed)") {
			t.Errorf("row %+v", r)
		}
	})
	t.Run("agent answers", func(t *testing.T) {
		f := newFakeAgent(t, func(route string, _ map[string]any) (int, any) {
			if route != agent.RouteStatus {
				return http.StatusNotFound, "no such route"
			}
			return http.StatusOK, agent.StatusReport{Auto: &agent.AutoStatus{EtcdLeader: backingOff()}}
		})
		r, _ := ask(t, f.sock)
		if r.result != resWarn || !strings.Contains(r.detail, "; backing off: leadership left the member it was kept on 2 times") {
			t.Errorf("row %+v", r)
		}
		if seen := f.seen(); len(seen) != 1 || !strings.HasPrefix(seen[0], "GET "+agent.RouteStatus) {
			t.Errorf("requests %q", seen)
		}
	})
}
