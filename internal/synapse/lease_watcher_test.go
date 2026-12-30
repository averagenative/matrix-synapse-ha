package synapse

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The lease watcher of deploy/compose/synapse-start.sh (design D39), run with
// this host's sh and python3 against a stand-in for Synapse that writes a
// heartbeat file, with stand-ins for /proc's boot ID and uptime. Most cases
// run the watcher as an ordinary process (SYNHA_LEASE_ANY_PID=1); the ones
// that depend on it being the container's process 1 run it in a PID
// namespace of its own (unshare), when this host allows that.
// resumeKillBound is how long after a resume a kill still counts as "at
// once": the watcher's next poll plus the shell's start-up on a loaded
// machine (a CI runner took 1.06 s). The delay it must not be mistaken for is
// kill_after, 30 s in these cases.
const resumeKillBound = 2 * time.Second

func TestLeaseWatcherScript(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3")
	}
	script, err := filepath.Abs("../../deploy/compose/synapse-start.sh")
	if err != nil {
		t.Fatal(err)
	}
	if p := os.Getenv("SYNHA_GATE_SCRIPT"); p != "" {
		script = p
	}
	canUnshare := exec.Command("unshare", "-Urpf", "--mount-proc", "true").Run() == nil

	type opts struct {
		mode    string         // the stand-in: "" exits on SIGTERM; ignore-term; fork (and ignore SIGTERM, with a child that does too)
		lease   map[string]any // nil: no lease file
		up      float64        // uptime at the start
		pid1    bool           // run as process 1 of a PID namespace
		anyPID  bool           // SYNHA_LEASE_ANY_PID=1
		noLease bool           // no SYNHA_SERVE_LEASE at all
	}
	type run struct {
		t                   *testing.T
		dir, leaseF, upF    string
		bootF, hb           string
		cmd                 *exec.Cmd
		out, errOut         *syncBuf
		done                chan struct{}
		exitCode            int
		waitErr             error
		startedAt, exitedAt time.Time
	}
	now := func() float64 { return float64(time.Now().UnixNano()) / 1e9 }
	// A valid lease: boot "b1", written at uptime 1000 s, until 1010 s.
	lease := func(changes map[string]any) map[string]any {
		m := map[string]any{"boot_id": "b1", "boot_until": 1010.0, "boot_written": 1000.0, "not_after": now() + 3600,
			"kill_after": 5.0, "node": "a", "epoch": 3}
		for k, v := range changes {
			if v == nil {
				delete(m, k)
			} else {
				m[k] = v
			}
		}
		return m
	}
	writeJSON := func(t *testing.T, p string, v any) {
		data, _ := json.Marshal(v)
		tmp := p + ".tmp"
		if err := os.WriteFile(tmp, data, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, p); err != nil {
			t.Fatal(err)
		}
	}
	setUp := func(r *run, up float64) {
		tmp := r.upF + ".tmp"
		if err := os.WriteFile(tmp, []byte(fmt.Sprintf("%.2f 0.00\n", up)), 0o644); err != nil {
			r.t.Fatal(err)
		}
		if err := os.Rename(tmp, r.upF); err != nil {
			r.t.Fatal(err)
		}
	}
	start := func(t *testing.T, o opts) *run {
		dir := t.TempDir()
		r := &run{t: t, dir: dir, leaseF: filepath.Join(dir, "lease"), upF: filepath.Join(dir, "uptime"),
			bootF: filepath.Join(dir, "boot_id"), hb: filepath.Join(dir, "hb"), out: &syncBuf{}, errOut: &syncBuf{}, done: make(chan struct{})}
		token := filepath.Join(dir, "token")
		writeJSON(t, token, map[string]any{"not_after": now() + 60, "boot_id": "b1", "boot_until": o.up + 60, "boot_written": 900.0})
		if err := os.WriteFile(r.bootF, []byte("b1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		setUp(r, o.up)
		if o.lease != nil {
			writeJSON(t, r.leaseF, o.lease)
		}
		fake := filepath.Join(dir, "start.py")
		body := "#!" + py + `
import os, signal, sys, time
mode, hb = os.environ.get("FAKE_MODE", ""), os.environ["FAKE_HB"]
with open(hb + ".pids", "a") as f:
    f.write("%d\n" % os.getpid())
def beat(path):
    with open(path + ".tmp", "w") as f:
        f.write(str(time.time()))
    os.rename(path + ".tmp", path)
def term(signum, frame):
    open(hb + ".term", "w").close()
    sys.exit(0)
if mode in ("ignore-term", "fork"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
else:
    signal.signal(signal.SIGTERM, term)
if mode == "fork" and os.fork() == 0:
    with open(hb + ".pids", "a") as f:
        f.write("%d\n" % os.getpid())
    while True:
        beat(hb + ".child")
        time.sleep(0.05)
print("START " + " ".join(sys.argv[1:]), flush=True)
while True:
    beat(hb)
    time.sleep(0.05)
`
		if err := os.WriteFile(fake, []byte(body), 0o755); err != nil {
			t.Fatal(err)
		}
		args := []string{script, "run"}
		name := sh
		if o.pid1 {
			name, args = "unshare", append([]string{"-Urpf", "--mount-proc", sh}, args...)
		}
		r.cmd = exec.Command(name, args...)
		r.cmd.Env = append(os.Environ(), "SYNHA_START_TOKEN="+token, "SYNHA_SYNAPSE_START="+fake,
			"SYNHA_BOOT_ID_FILE="+r.bootF, "SYNHA_UPTIME_FILE="+r.upF, "FAKE_MODE="+o.mode, "FAKE_HB="+r.hb)
		if !o.noLease {
			r.cmd.Env = append(r.cmd.Env, "SYNHA_SERVE_LEASE="+r.leaseF)
		}
		if o.anyPID {
			r.cmd.Env = append(r.cmd.Env, "SYNHA_LEASE_ANY_PID=1")
		}
		r.cmd.Stdout, r.cmd.Stderr = r.out, r.errOut
		// A stand-in left running must not hold the test on its pipes.
		r.cmd.WaitDelay = 2 * time.Second
		r.startedAt = time.Now()
		if err := r.cmd.Start(); err != nil {
			t.Fatal(err)
		}
		go func() {
			r.waitErr = r.cmd.Wait()
			r.exitedAt = time.Now()
			r.exitCode = 0
			var exit *exec.ExitError
			if errors.As(r.waitErr, &exit) {
				r.exitCode = exit.ExitCode()
			}
			close(r.done)
		}()
		t.Cleanup(func() {
			select {
			case <-r.done:
			default:
				_ = r.cmd.Process.Kill()
				<-r.done
			}
			// A stand-in the watcher did not kill (a failed case): by its
			// exact PID, while it still runs this case's script.
			data, _ := os.ReadFile(r.hb + ".pids")
			for _, f := range strings.Fields(string(data)) {
				pid, err := strconv.Atoi(f)
				if err != nil {
					continue
				}
				if cl, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid)); err == nil && strings.Contains(string(cl), fake) {
					_ = syscall.Kill(pid, syscall.SIGKILL)
					t.Errorf("the stand-in %d still ran after the case", pid)
				}
			}
		})
		return r
	}
	waitExit := func(r *run, within time.Duration) int {
		r.t.Helper()
		select {
		case <-r.done:
			return r.exitCode
		case <-time.After(within):
			r.t.Fatalf("still running after %v\nstdout %s\nstderr %s", within, r.out.String(), r.errOut.String())
		}
		return 0
	}
	running := func(r *run, d time.Duration) {
		r.t.Helper()
		select {
		case <-r.done:
			r.t.Fatalf("exited %d, want it running\nstdout %s\nstderr %s", r.exitCode, r.out.String(), r.errOut.String())
		case <-time.After(d):
		}
	}
	waitStarted := func(r *run) {
		r.t.Helper()
		for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
			if _, err := os.Stat(r.hb); err == nil && strings.Contains(r.out.String(), "START") {
				return
			}
			select {
			case <-r.done:
				r.t.Fatalf("exited %d before Synapse started\nstdout %s\nstderr %s", r.exitCode, r.out.String(), r.errOut.String())
			default:
			}
		}
		r.t.Fatalf("Synapse did not start\nstdout %s\nstderr %s", r.out.String(), r.errOut.String())
	}
	// beating reports whether the heartbeat file f changed in the last d.
	beating := func(f string, d time.Duration) bool {
		a, _ := os.ReadFile(f)
		time.Sleep(d)
		b, _ := os.ReadFile(f)
		return string(a) != string(b)
	}
	refused := func(t *testing.T, o opts, want string) {
		r := start(t, o)
		if code := waitExit(r, 10*time.Second); code != 77 {
			t.Fatalf("exit %d, want 77\nstdout %s\nstderr %s", code, r.out.String(), r.errOut.String())
		}
		if !strings.Contains(r.errOut.String(), want) || strings.Contains(r.out.String(), "START") {
			t.Fatalf("stderr %q, want %q; stdout %q", r.errOut.String(), want, r.out.String())
		}
	}

	t.Run("refused without a lease file", func(t *testing.T) {
		refused(t, opts{up: 1001, anyPID: true}, "there is no valid serving lease")
	})
	t.Run("refused with a lease file that is not valid", func(t *testing.T) {
		refused(t, opts{up: 1001, anyPID: true, lease: lease(map[string]any{"kill_after": nil})}, "there is no valid serving lease")
	})
	t.Run("refused with a lease that has ended on the boot clock", func(t *testing.T) {
		refused(t, opts{up: 1010, anyPID: true, lease: lease(nil)}, "has ended")
	})
	t.Run("refused with a lease that has ended on the wall clock", func(t *testing.T) {
		refused(t, opts{up: 1001, anyPID: true, lease: lease(map[string]any{"not_after": now() - 1})}, "has ended")
	})
	t.Run("refused with an expired lease", func(t *testing.T) {
		refused(t, opts{up: 1001, anyPID: true, lease: lease(map[string]any{"boot_until": 0.0, "not_after": 0.0, "boot_written": 0.0, "expired": true})}, "has ended")
	})
	t.Run("refused with a lease of another boot", func(t *testing.T) {
		refused(t, opts{up: 1001, anyPID: true, lease: lease(map[string]any{"boot_id": "b0"})}, "has ended")
	})
	t.Run("refused when not process 1", func(t *testing.T) {
		refused(t, opts{up: 1001, lease: lease(nil)}, "must be the main process of the container (PID 1)")
	})
	t.Run("without SYNHA_SERVE_LEASE Synapse runs as before", func(t *testing.T) {
		r := start(t, opts{up: 1001, noLease: true})
		waitStarted(r)
		setUp(r, 5000)
		running(r, time.Second)
		if err := r.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if code := waitExit(r, 5*time.Second); code != 0 {
			t.Fatalf("exit %d, want 0 (the stand-in's own)", code)
		}
	})
	// nearEnd moves the uptime to just before end and waits for a check:
	// the watcher measures the time between its checks on the boot clock,
	// and an uptime that jumps more than a second past the lease's end is a
	// container paused or a host suspended across it (SIGKILL at once). A
	// jump before the end changes nothing; steps after it stay below 1 s.
	nearEnd := func(r *run, end float64) {
		setUp(r, end-0.3)
		time.Sleep(400 * time.Millisecond)
	}
	t.Run("the lease ends: SIGTERM, exit 78", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(nil)})
		waitStarted(r)
		running(r, 600*time.Millisecond)
		nearEnd(r, 1010)
		at := time.Now()
		setUp(r, 1010)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78\nstderr %s", code, r.errOut.String())
		}
		if _, err := os.Stat(r.hb + ".term"); err != nil {
			t.Fatalf("the stand-in got no SIGTERM: %v\nstderr %s", err, r.errOut.String())
		}
		if d := r.exitedAt.Sub(at); d > time.Second {
			t.Fatalf("stopped %v after the lease ended, want within a second", d)
		}
	})
	t.Run("a renewed lease keeps Synapse running", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(nil)})
		waitStarted(r)
		writeJSON(t, r.leaseF, lease(map[string]any{"boot_until": 1100.0, "boot_written": 1001.0}))
		time.Sleep(400 * time.Millisecond)
		setUp(r, 1050)
		running(r, time.Second)
		setUp(r, 1100)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
	})
	t.Run("a file that cannot be parsed keeps the last lease", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(nil)})
		waitStarted(r)
		if err := os.WriteFile(r.leaseF, []byte(`{"boot_id": "b1", "boot_until": 99`), 0o644); err != nil {
			t.Fatal(err)
		}
		running(r, time.Second)
		if err := os.Remove(r.leaseF); err != nil {
			t.Fatal(err)
		}
		running(r, 600*time.Millisecond)
		setUp(r, 1010)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
	})
	t.Run("an earlier lease ends Synapse earlier", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(nil)})
		waitStarted(r)
		writeJSON(t, r.leaseF, lease(map[string]any{"boot_until": 0.0, "not_after": 0.0, "boot_written": 0.0, "expired": true}))
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
	})
	t.Run("a lease written at a later uptime is not trusted", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(nil)})
		waitStarted(r)
		writeJSON(t, r.leaseF, lease(map[string]any{"boot_until": 9000.0, "boot_written": 8000.0}))
		setUp(r, 1010)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
	})
	t.Run("the lease ends on the wall clock", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(map[string]any{"not_after": now() + 2, "boot_until": 9000.0})})
		waitStarted(r)
		if code := waitExit(r, 5*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
	})
	t.Run("another boot ends the lease", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(nil)})
		waitStarted(r)
		if err := os.WriteFile(r.bootF, []byte("b2\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
	})
	t.Run("SIGKILL kill_after seconds after the end when SIGTERM is ignored", func(t *testing.T) {
		r := start(t, opts{mode: "ignore-term", up: 1001, anyPID: true, lease: lease(map[string]any{"kill_after": 1.5})})
		waitStarted(r)
		nearEnd(r, 1010)
		setUp(r, 1010)
		for end := time.Now().Add(3 * time.Second); !strings.Contains(r.errOut.String(), "SIGTERM"); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("no SIGTERM\nstderr %s", r.errOut.String())
			}
		}
		setUp(r, 1010.7)
		time.Sleep(400 * time.Millisecond)
		setUp(r, 1011.4)
		running(r, time.Second)
		at := time.Now()
		setUp(r, 1011.5)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
		if d := r.exitedAt.Sub(at); d > time.Second {
			t.Fatalf("killed %v after kill_after, want within a second", d)
		}
		if beating(r.hb, 300*time.Millisecond) {
			t.Fatal("the stand-in still runs")
		}
	})
	waitTerm := func(r *run) time.Time {
		r.t.Helper()
		for end := time.Now().Add(3 * time.Second); !strings.Contains(r.errOut.String(), "SIGTERM"); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				r.t.Fatalf("no SIGTERM\nstderr %s", r.errOut.String())
			}
		}
		return time.Now()
	}
	t.Run("an expired lease: SIGTERM at once, SIGKILL kill_after later", func(t *testing.T) {
		r := start(t, opts{mode: "ignore-term", up: 1001, anyPID: true, lease: lease(map[string]any{"kill_after": 1.5})})
		waitStarted(r)
		at := time.Now()
		writeJSON(t, r.leaseF, lease(map[string]any{"boot_until": 1001.0, "boot_written": 1001.0, "not_after": now(),
			"kill_after": 1.5, "expired": true}))
		if d := waitTerm(r).Sub(at); d > time.Second {
			t.Fatalf("SIGTERM %v after the expiry, want at once", d)
		}
		if strings.Contains(r.errOut.String(), "SIGKILL)") || !strings.Contains(r.errOut.String(), "synha withdrew the serving lease") {
			t.Fatalf("killed at once, want SIGTERM first, and why\nstderr %s", r.errOut.String())
		}
		running(r, 700*time.Millisecond)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
		if d := r.exitedAt.Sub(at); d < 1400*time.Millisecond {
			t.Fatalf("killed %v after the expiry, want kill_after (1.5 s)", d)
		}
	})
	t.Run("an expired lease never ends later than the lease before it", func(t *testing.T) {
		r := start(t, opts{mode: "ignore-term", up: 1001, anyPID: true, lease: lease(map[string]any{"kill_after": 1.5})})
		waitStarted(r)
		writeJSON(t, r.leaseF, lease(map[string]any{"boot_until": 1050.0, "boot_written": 1002.0, "kill_after": 1.5, "expired": true}))
		setUp(r, 1002)
		running(r, 600*time.Millisecond)
		nearEnd(r, 1010)
		setUp(r, 1010)
		waitTerm(r)
		setUp(r, 1010.7)
		time.Sleep(400 * time.Millisecond)
		setUp(r, 1011.5)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
	})
	t.Run("after SIGTERM a later lease does not postpone the SIGKILL", func(t *testing.T) {
		r := start(t, opts{mode: "ignore-term", up: 1001, anyPID: true, lease: lease(map[string]any{"kill_after": 1.5})})
		waitStarted(r)
		nearEnd(r, 1010)
		setUp(r, 1010)
		waitTerm(r)
		writeJSON(t, r.leaseF, lease(map[string]any{"boot_until": 1100.0, "boot_written": 1010.0, "kill_after": 1.5}))
		time.Sleep(400 * time.Millisecond)
		setUp(r, 1010.7)
		time.Sleep(400 * time.Millisecond)
		setUp(r, 1011.5)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78\nstderr %s", code, r.errOut.String())
		}
		if beating(r.hb, 300*time.Millisecond) {
			t.Fatal("the stand-in still runs")
		}
	})
	t.Run("a paused watcher kills at once when it resumes past the end", func(t *testing.T) {
		r := start(t, opts{mode: "ignore-term", up: 1001, anyPID: true, lease: lease(map[string]any{"kill_after": 30.0})})
		waitStarted(r)
		if err := r.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
			t.Fatal(err)
		}
		setUp(r, 1010)
		time.Sleep(1500 * time.Millisecond)
		at := time.Now()
		if err := r.cmd.Process.Signal(syscall.SIGCONT); err != nil {
			t.Fatal(err)
		}
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78", code)
		}
		if d := r.exitedAt.Sub(at); d > resumeKillBound {
			t.Fatalf("killed %v after the resume, want at once", d)
		}
		if !strings.Contains(r.errOut.String(), "paused") {
			t.Fatalf("stderr %q", r.errOut.String())
		}
	})
	t.Run("a host suspended past the end: killed at once on resume", func(t *testing.T) {
		// The watcher keeps running (its monotonic clock stood still with
		// the host); only the boot clock shows the suspend.
		r := start(t, opts{mode: "ignore-term", up: 1001, anyPID: true, lease: lease(map[string]any{"kill_after": 30.0})})
		waitStarted(r)
		running(r, 600*time.Millisecond)
		at := time.Now()
		setUp(r, 1012)
		if code := waitExit(r, 3*time.Second); code != 78 {
			t.Fatalf("exit %d, want 78\nstderr %s", code, r.errOut.String())
		}
		if d := r.exitedAt.Sub(at); d > resumeKillBound {
			t.Fatalf("killed %v after the resume, want at once (kill_after is 30 s)", d)
		}
		if !strings.Contains(r.errOut.String(), "suspended") || strings.Contains(r.errOut.String(), "SIGTERM") {
			t.Fatalf("stderr %q, want a SIGKILL for a suspend and no SIGTERM", r.errOut.String())
		}
	})
	t.Run("a stop signal is passed on to Synapse", func(t *testing.T) {
		r := start(t, opts{up: 1001, anyPID: true, lease: lease(nil)})
		waitStarted(r)
		if err := r.cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if code := waitExit(r, 5*time.Second); code != 0 {
			t.Fatalf("exit %d, want 0 (the stand-in's own)", code)
		}
		if _, err := os.Stat(r.hb + ".term"); err != nil {
			t.Fatal("the stand-in got no SIGTERM")
		}
	})

	// As process 1 of its PID namespace, as in a container.
	t.Run("pid1", func(t *testing.T) {
		if !canUnshare {
			t.Skip("this host does not allow an unprivileged PID namespace (unshare -Urpf)")
		}
		t.Run("the lease ends: every process in the namespace is killed", func(t *testing.T) {
			r := start(t, opts{mode: "fork", up: 1001, pid1: true, lease: lease(map[string]any{"kill_after": 1.0})})
			waitStarted(r)
			if !beating(r.hb+".child", 300*time.Millisecond) {
				t.Fatal("the stand-in's child does not run")
			}
			setUp(r, 1010)
			time.Sleep(time.Second)
			setUp(r, 1011)
			if code := waitExit(r, 5*time.Second); code != 78 {
				t.Fatalf("exit %d, want 78\nstderr %s", code, r.errOut.String())
			}
			if beating(r.hb, 300*time.Millisecond) || beating(r.hb+".child", 300*time.Millisecond) {
				t.Fatal("a process of the namespace still runs")
			}
		})
		t.Run("the watcher dies: Synapse dies with it", func(t *testing.T) {
			r := start(t, opts{mode: "fork", up: 1001, pid1: true, lease: lease(map[string]any{"boot_until": 9000.0})})
			waitStarted(r)
			pid := nsInit(t, r.cmd.Process.Pid)
			if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			waitExit(r, 5*time.Second)
			if beating(r.hb, 300*time.Millisecond) || beating(r.hb+".child", 300*time.Millisecond) {
				t.Fatal("Synapse outlived its watcher")
			}
		})
		t.Run("a stop signal to process 1 stops Synapse", func(t *testing.T) {
			r := start(t, opts{up: 1001, pid1: true, lease: lease(map[string]any{"boot_until": 9000.0})})
			waitStarted(r)
			if err := syscall.Kill(nsInit(t, r.cmd.Process.Pid), syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			waitExit(r, 5*time.Second)
			if _, err := os.Stat(r.hb + ".term"); err != nil {
				t.Fatal("the stand-in got no SIGTERM")
			}
		})
	})
}

// nsInit is the host PID of the process that unshare (PID parent) forked:
// process 1 of the new namespace.
func nsInit(t *testing.T, parent int) int {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		data, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%d/children", parent, parent))
		if err == nil {
			if f := strings.Fields(string(data)); len(f) > 0 {
				pid, err := strconv.Atoi(f[0])
				if err == nil {
					return pid
				}
			}
		}
	}
	t.Fatalf("no child of %d", parent)
	return 0
}

type syncBuf struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
