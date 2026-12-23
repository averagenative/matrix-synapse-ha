//go:build unix

package filesync

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The sidecar's forced command (deploy/images/sync-sshd/synha-rrsync, D40),
// run with python3 and a stand-in rrsync on PATH: the receiving side decides
// whether a push runs.

const stubRrsync = `#!/bin/sh
echo "$$" > "$STUB_DIR/pid"
echo "$@" > "$STUB_DIR/args"
printf '%s' "$SSH_ORIGINAL_COMMAND" > "$STUB_DIR/cmd"
# As rrsync does, make the --backup-dir before rsync runs ($2 is the root).
bd=$(printf '%s' "$SSH_ORIGINAL_COMMAND" | sed -n 's/.*--backup-dir=\([^ ]*\).*/\1/p')
case "$STUB_MODE" in
keep) [ -n "$bd" ] && mkdir -p "$2/$bd/media_store" && echo kept > "$2/$bd/media_store/f"; exit 0 ;;
keep-nothing) [ -n "$bd" ] && mkdir -p "$2/$bd"; exit 0 ;;
cat) cat; exit 0 ;;
exit3) exit 3 ;;
sleep) exec sleep 60 ;;
ignore-term) trap '' TERM; while :; do sleep 1; done ;;
esac
`

type rrsyncRun struct {
	t         *testing.T
	root, dir string
	stub      string
	// sshCmd is the client's command, as sshd passes it on.
	sshCmd string
}

// serverCmd is the command rsync's client sends for filesync's push.
const serverCmd = "rsync --server -lHogDtprRe.iLsfxCIvu --timeout=60 --max-delete=1000 --delete-after --partial --numeric-ids . ./"

func newRrsyncRun(t *testing.T) *rrsyncRun {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is not installed")
	}
	r := &rrsyncRun{t: t, root: t.TempDir(), dir: t.TempDir(), stub: t.TempDir(), sshCmd: serverCmd}
	if err := os.WriteFile(filepath.Join(r.stub, "rrsync"), []byte(stubRrsync), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(r.root, ".synha-root"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *rrsyncRun) cmd(mode string, stdin string) (*exec.Cmd, *bytes.Buffer, *bytes.Buffer) {
	script, err := filepath.Abs(filepath.Join("..", "..", "deploy", "images", "sync-sshd", "synha-rrsync"))
	if err != nil {
		r.t.Fatal(err)
	}
	c := exec.Command("python3", script, r.root, r.dir)
	c.Env = append(os.Environ(), "PATH="+r.stub+":"+os.Getenv("PATH"), "STUB_DIR="+r.stub, "STUB_MODE="+mode,
		"SSH_ORIGINAL_COMMAND="+r.sshCmd)
	c.Stdin = strings.NewReader(stdin)
	var out, errb bytes.Buffer
	c.Stdout, c.Stderr = &out, &errb
	// A stand-in left running after the wrapper is killed holds the output
	// pipes: Wait must not wait for it.
	c.WaitDelay = 200 * time.Millisecond
	return c, &out, &errb
}

// run runs the wrapper to its end and returns its exit code, stdout and
// stderr.
func (r *rrsyncRun) run(mode, stdin string) (int, string, string) {
	c, out, errb := r.cmd(mode, stdin)
	err := c.Run()
	var ee *exec.ExitError
	switch {
	case err == nil:
		return 0, out.String(), errb.String()
	case errors.As(err, &ee):
		return ee.ExitCode(), out.String(), errb.String()
	}
	r.t.Fatal(err)
	return 0, "", ""
}

func (r *rrsyncRun) stubRan() bool {
	_, err := os.Stat(filepath.Join(r.stub, "pid"))
	return err == nil
}

// stubPID waits for the stand-in to start and returns its PID.
func (r *rrsyncRun) stubPID() int {
	r.t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if b, err := os.ReadFile(filepath.Join(r.stub, "pid")); err == nil && len(bytes.TrimSpace(b)) > 0 {
			pid, err := strconv.Atoi(string(bytes.TrimSpace(b)))
			if err == nil {
				return pid
			}
		}
	}
	r.t.Fatal("the stand-in rrsync did not start")
	return 0
}

func alive(pid int) bool { return syscall.Kill(pid, 0) == nil }

func (r *rrsyncRun) open() {
	r.t.Helper()
	if err := OpenReceive(r.dir, Receive{Node: "node-b", Epoch: 4, Since: time.Now()}, time.Second); err != nil {
		r.t.Fatal(err)
	}
}

func TestRrsyncScriptRefuses(t *testing.T) {
	t.Run("no sentinel", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.open()
		_ = os.Remove(filepath.Join(r.root, ".synha-root"))
		code, _, stderr := r.run("cat", "")
		if code != 1 || !strings.Contains(stderr, ".synha-root is missing") || r.stubRan() {
			t.Fatalf("code %d, ran %v, stderr %q", code, r.stubRan(), stderr)
		}
	})
	t.Run("no lock file: the agent never allowed pushes", func(t *testing.T) {
		r := newRrsyncRun(t)
		code, _, stderr := r.run("cat", "")
		if code != 1 || !strings.Contains(stderr, "does not take pushes") || r.stubRan() {
			t.Fatalf("code %d, ran %v, stderr %q", code, r.stubRan(), stderr)
		}
	})
	t.Run("lock file but no marker: the node serves", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.open()
		if err := CloseReceive(r.dir, time.Second); err != nil {
			t.Fatal(err)
		}
		code, _, stderr := r.run("cat", "")
		if code != 1 || !strings.Contains(stderr, "no valid") || r.stubRan() {
			t.Fatalf("code %d, ran %v, stderr %q", code, r.stubRan(), stderr)
		}
	})
	t.Run("a marker that does not accept", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.open()
		if err := os.WriteFile(filepath.Join(r.dir, ReceiveMarker), []byte(`{"accept":false}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if code, _, _ := r.run("cat", ""); code != 1 || r.stubRan() {
			t.Fatalf("code %d, ran %v", code, r.stubRan())
		}
	})
	t.Run("the agent holds the lock: about to serve", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.open()
		f, err := os.Open(filepath.Join(r.dir, ReceiveLock))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		code, _, stderr := r.run("cat", "")
		if code != 1 || !strings.Contains(stderr, "about to serve") || r.stubRan() {
			t.Fatalf("code %d, ran %v, stderr %q", code, r.stubRan(), stderr)
		}
	})
}

func TestRrsyncScriptRunsAPush(t *testing.T) {
	r := newRrsyncRun(t)
	r.open()
	code, out, stderr := r.run("cat", "rsync protocol bytes")
	if code != 0 || out != "rsync protocol bytes" {
		t.Fatalf("code %d, stdout %q, stderr %q", code, out, stderr)
	}
	if b, _ := os.ReadFile(filepath.Join(r.stub, "args")); strings.TrimSpace(string(b)) != "-wo "+r.root {
		t.Fatalf("rrsync got %q", b)
	}
	// Its exit code is the push's.
	r2 := newRrsyncRun(t)
	r2.open()
	if code, _, _ := r2.run("exit3", ""); code != 3 {
		t.Fatalf("code %d, want rrsync's 3", code)
	}
}

// The agent closes the node while a push runs: the wrapper stops rsync, and
// CloseReceive returns once it is gone. A changed marker stops it too.
func TestRrsyncScriptStoppedWhenTheNodeCloses(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		change     func(r *rrsyncRun) error
		within     time.Duration
	}{
		{"marker removed", "sleep", func(r *rrsyncRun) error { return CloseReceive(r.dir, 3*time.Second) }, 1500 * time.Millisecond},
		{"marker removed, rsync ignores SIGTERM", "ignore-term",
			func(r *rrsyncRun) error { return CloseReceive(r.dir, 3*time.Second) }, 2500 * time.Millisecond},
		{"marker rewritten", "sleep", func(r *rrsyncRun) error {
			return OpenReceive(r.dir, Receive{Node: "node-b", Epoch: 5, Since: time.Now()}, time.Second)
		}, 1500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRrsyncRun(t)
			r.open()
			c, _, stderr := r.cmd(tc.mode, "")
			if err := c.Start(); err != nil {
				t.Fatal(err)
			}
			pid := r.stubPID()
			t0 := time.Now()
			if err := tc.change(r); err != nil {
				t.Fatalf("closing: %v", err)
			}
			err := c.Wait()
			if took := time.Since(t0); took > tc.within {
				t.Fatalf("the push ended %v after the change, want within %v", took, tc.within)
			}
			var ee *exec.ExitError
			if !errors.As(err, &ee) || ee.ExitCode() != 1 || !strings.Contains(stderr.String(), "stopped the push") {
				t.Fatalf("wrapper: %v, stderr %q", err, stderr.String())
			}
			if alive(pid) {
				t.Fatalf("rsync (%d) still runs", pid)
			}
		})
	}
}

// The wrapper itself is killed while rsync runs on: rsync still holds the
// lock it inherited, so the agent cannot take it and is told a push runs;
// once rsync is gone, it can.
func TestRrsyncScriptLockOutlivesTheWrapper(t *testing.T) {
	r := newRrsyncRun(t)
	r.open()
	c, _, _ := r.cmd("sleep", "")
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	pid := r.stubPID()
	_ = c.Process.Kill()
	_ = c.Wait()
	if err := CloseReceive(r.dir, 300*time.Millisecond); !errors.Is(err, ErrPushRunning) {
		t.Fatalf("CloseReceive with rsync still running: %v, want ErrPushRunning", err)
	}
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(2 * time.Second); alive(pid) && time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
	}
	if err := CloseReceive(r.dir, time.Second); err != nil {
		t.Fatalf("CloseReceive once rsync is gone: %v", err)
	}
}

// CloseReceive on a directory the agent never opened: nothing to wait for.
func TestCloseReceiveNeverOpened(t *testing.T) {
	dir := t.TempDir()
	if err := CloseReceive(dir, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if ReceiveOpen(dir) {
		t.Fatal("open")
	}
}

// openRescue writes the marker as OpenReceive does, with rescue_until set to
// the JSON value given ("" leaves it out).
func (r *rrsyncRun) openRescue(value string) {
	r.t.Helper()
	r.open()
	if value == "" {
		return
	}
	path := filepath.Join(r.dir, ReceiveMarker)
	b, err := os.ReadFile(path)
	if err != nil {
		r.t.Fatal(err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		r.t.Fatal(err)
	}
	m["rescue_until"] = json.RawMessage(value)
	if b, err = json.Marshal(m); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rrsyncRun) stubCmd() string {
	b, _ := os.ReadFile(filepath.Join(r.stub, "cmd"))
	return string(b)
}

func (r *rrsyncRun) rescueEntries() []string {
	entries, err := os.ReadDir(filepath.Join(r.root, RescueDirName))
	if err != nil {
		return nil
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

var backupArgRE = regexp.MustCompile(`^rsync --server --backup-dir=\.synha-rescue/([0-9]{8}T[0-9]{6}Z\.[0-9]+) -lHogDtprRe`)

// D42: the marker's rescue_until decides whether the push keeps what it
// deletes; a value that is missing, past or malformed means it does not,
// and nothing else: the push is taken or refused as accept says.
func TestRrsyncScriptRescueWindow(t *testing.T) {
	future := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	past := strconv.FormatInt(time.Now().Add(-10*time.Second).Unix(), 10)

	t.Run("open: what the push deletes is kept", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.openRescue(future)
		code, _, stderr := r.run("keep", "")
		m := backupArgRE.FindStringSubmatch(r.stubCmd())
		if code != 0 || stderr != "" || m == nil || !strings.HasSuffix(r.stubCmd(), serverCmd[len("rsync --server "):]) {
			t.Fatalf("code %d, stderr %q, command %q", code, stderr, r.stubCmd())
		}
		if at, ok := RescueStampTime(m[1]); !ok || time.Since(at) > time.Minute || time.Since(at) < -time.Minute {
			t.Fatalf("stamp %q: %v %v", m[1], at, ok)
		}
		fi, err := os.Lstat(filepath.Join(r.root, RescueDirName))
		if err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
			t.Fatalf("the rescue dir: %v %v; want made owner-only", fi, err)
		}
		if _, err := os.Stat(filepath.Join(r.root, RescueDirName, m[1], "media_store", "f")); err != nil {
			t.Fatalf("the kept file: %v", err)
		}
	})
	t.Run("open: a push that keeps nothing leaves no stamp", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.openRescue(future)
		code, _, _ := r.run("keep-nothing", "")
		if code != 0 || backupArgRE.FindString(r.stubCmd()) == "" || len(r.rescueEntries()) != 0 {
			t.Fatalf("code %d, command %q, left %v", code, r.stubCmd(), r.rescueEntries())
		}
	})
	for _, tc := range []struct{ name, value, stderr string }{
		{"past", past, ""},
		{"missing", "", ""},
		{"null", "null", ""},
		{"malformed: a string", `"` + future + `"`, "not a whole number"},
		{"malformed: a fraction", future + ".5", "not a whole number"},
		{"malformed: an exponent", "1e12", "not a whole number"},
		{"malformed: true", "true", "not a whole number"},
		{"malformed: an object", `{"until":` + future + `}`, "not a whole number"},
	} {
		t.Run(tc.name+": nothing is kept, the push runs", func(t *testing.T) {
			r := newRrsyncRun(t)
			r.openRescue(tc.value)
			code, _, stderr := r.run("keep", "")
			if code != 0 || r.stubCmd() != serverCmd || r.rescueEntries() != nil {
				t.Fatalf("code %d, command %q, rescue dir %v", code, r.stubCmd(), r.rescueEntries())
			}
			if (tc.stderr == "") != (stderr == "") || !strings.Contains(stderr, tc.stderr) {
				t.Fatalf("stderr %q, want %q", stderr, tc.stderr)
			}
		})
	}
	t.Run("malformed and not accepting: refused", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.open()
		if err := os.WriteFile(filepath.Join(r.dir, ReceiveMarker), []byte(`{"accept":false,"rescue_until":"x"}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if code, _, stderr := r.run("keep", ""); code != 1 || r.stubRan() || !strings.Contains(stderr, "no valid") {
			t.Fatalf("code %d, ran %v, stderr %q", code, r.stubRan(), stderr)
		}
	})
	t.Run("open, but the rescue dir is a link: nothing is kept, the push runs", func(t *testing.T) {
		r := newRrsyncRun(t)
		elsewhere := t.TempDir()
		if err := os.Symlink(elsewhere, filepath.Join(r.root, RescueDirName)); err != nil {
			t.Fatal(err)
		}
		r.openRescue(future)
		code, _, stderr := r.run("keep", "")
		if code != 0 || r.stubCmd() != serverCmd || !strings.Contains(stderr, "is not a directory") {
			t.Fatalf("code %d, command %q, stderr %q", code, r.stubCmd(), stderr)
		}
		if entries, _ := os.ReadDir(elsewhere); len(entries) != 0 {
			t.Fatalf("written through the link: %v", entries)
		}
	})
	t.Run("open, a command that is not rsync's server: passed on as it is", func(t *testing.T) {
		r := newRrsyncRun(t)
		r.sshCmd = "rsync --sender-ish ."
		r.openRescue(future)
		if code, _, _ := r.run("keep", ""); code != 0 || r.stubCmd() != r.sshCmd {
			t.Fatalf("code %d, command %q", code, r.stubCmd())
		}
	})
}

// The agent ends the window while a push runs (the cap): the push goes on;
// closing the node still stops it.
func TestRrsyncScriptWindowEndDoesNotStopAPush(t *testing.T) {
	r := newRrsyncRun(t)
	r.openRescue(strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))
	c, _, stderr := r.cmd("sleep", "")
	if err := c.Start(); err != nil {
		t.Fatal(err)
	}
	pid := r.stubPID()
	if err := UpdateReceiveRescue(r.dir, 0, time.Second); err != nil {
		t.Fatal(err)
	}
	time.Sleep(800 * time.Millisecond) // three looks at the marker
	if !alive(pid) {
		t.Fatalf("ending the window stopped the push: %q", stderr.String())
	}
	if err := CloseReceive(r.dir, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	var ee *exec.ExitError
	if err := c.Wait(); !errors.As(err, &ee) || ee.ExitCode() != 1 || !strings.Contains(stderr.String(), "stopped the push") {
		t.Fatalf("wrapper: %v, stderr %q", err, stderr.String())
	}
}
