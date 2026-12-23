package postgres

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
)

func TestParseDisk(t *testing.T) {
	for _, c := range []struct {
		name    string
		out     string
		want    Disk
		noSpace bool
		err     bool
	}{
		{"coreutils, ok", "/dev/sdb1  1031992 1031992 0 100% /var/lib/postgresql/data\nprobe: ok\n",
			Disk{SizeBytes: 1031992 * 1024, AvailBytes: 0, Probed: true}, false, false},
		{"busybox, full", "tmpfs                 1048576   1048576         0 100% /var/lib/postgresql/data\n" +
			"probe: failed: dd: error writing '/var/lib/postgresql/data/pg_stat_tmp/synha_disk_probe': No space left on device\n",
			Disk{SizeBytes: 1 << 30, Probed: true,
				WriteErr: "dd: error writing '/var/lib/postgresql/data/pg_stat_tmp/synha_disk_probe': No space left on device"}, true, false},
		{"name with spaces", "my volume 2048 1024 1024 50% /data dir\nprobe: none\n",
			Disk{SizeBytes: 2048 * 1024, AvailBytes: 1024 * 1024}, false, false},
		{"quota", "/dev/x 100 100 0 100% /d\nprobe: failed: dd: Disk quota exceeded\n",
			Disk{SizeBytes: 100 * 1024, Probed: true, WriteErr: "dd: Disk quota exceeded"}, true, false},
		{"other failure", "/dev/x 100 10 90 10% /d\nprobe: failed: dd: can't open: Read-only file system\n",
			Disk{SizeBytes: 100 * 1024, AvailBytes: 90 * 1024, Probed: true, WriteErr: "dd: can't open: Read-only file system"}, false, false},
		{"no probe line", "/dev/x 100 10 90 10% /d\n", Disk{}, false, true},
		{"garbage", "df: /d: No such file or directory\nprobe: none\n", Disk{}, false, true},
		{"empty", "", Disk{}, false, true},
	} {
		got, err := parseDisk(c.out)
		if (err != nil) != c.err {
			t.Errorf("%s: err = %v", c.name, err)
			continue
		}
		if c.err {
			continue
		}
		if got != c.want || got.NoSpace() != c.noSpace {
			t.Errorf("%s: %+v (no space %v), want %+v (%v)", c.name, got, got.NoSpace(), c.want, c.noSpace)
		}
	}
}

// shStreamer runs each "exec" as a local process, so the probe session's
// real shell script is what the tests drive. env is added to the process's
// environment (a PATH with fake commands, say); fail makes ExecStream fail.
type shStreamer struct {
	mu    sync.Mutex
	env   []string
	fail  error
	execs int
	ids   []string
	live  []*shSession
}

func (s *shStreamer) ExecStream(_ context.Context, id string, opts engine.ExecOptions) (engine.StreamSession, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execs++
	s.ids = append(s.ids, id)
	if s.fail != nil {
		return nil, s.fail
	}
	cmd := exec.Command(opts.Cmd[0], opts.Cmd[1:]...)
	cmd.Env = append(os.Environ(), s.env...)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	errR, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	ss := &shSession{cmd: cmd, in: in, out: out, err: errR}
	s.live = append(s.live, ss)
	return ss, nil
}

func (s *shStreamer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.execs
}

// last is the newest session.
func (s *shStreamer) last() *shSession {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live[len(s.live)-1]
}

type shSession struct {
	cmd  *exec.Cmd
	in   io.WriteCloser
	out  io.Reader
	err  io.Reader
	once sync.Once
}

func (s *shSession) Stdin() io.Writer  { return s.in }
func (s *shSession) Stdout() io.Reader { return s.out }
func (s *shSession) Stderr() io.Reader { return s.err }
func (s *shSession) Close() error {
	s.once.Do(func() {
		_ = s.in.Close()
		_ = s.cmd.Process.Kill()
		_ = s.cmd.Wait()
	})
	return nil
}

// exited reports whether the process has ended, waiting up to a second.
func (s *shSession) exited() bool {
	for i := 0; i < 100; i++ {
		if s.cmd.ProcessState != nil || s.cmd.Process.Signal(syscall.Signal(0)) != nil {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// dataDir is a data directory with a database in it (PG_VERSION and
// pg_stat_tmp), or an empty one.
func dataDir(t *testing.T, withDB bool) string {
	t.Helper()
	d := t.TempDir()
	if withDB {
		if err := os.WriteFile(filepath.Join(d, "PG_VERSION"), []byte("17\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(d, "pg_stat_tmp"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return d
}

// fakeBin is a directory to put first on PATH, with a dd that prints msg on
// stderr and fails, or, with msg "hang", never returns.
func fakeBin(t *testing.T, msg string) string {
	t.Helper()
	d := t.TempDir()
	body := "#!/bin/sh\necho \"" + msg + "\" >&2\nexit 1\n"
	if msg == "hang" {
		body = "#!/bin/sh\nexec sleep 30\n"
	}
	if err := os.WriteFile(filepath.Join(d, "dd"), []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
	return d
}

func probeCtx(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// One shell answers every probe: its output up to the echoed marker is one
// reading, and the next probe on the same stream gets its own.
func TestDiskSessionFraming(t *testing.T) {
	st := &shStreamer{}
	dir := dataDir(t, true)
	s := newDiskSession(st, dir)
	defer s.close()
	for i := 0; i < 20; i++ {
		out, err := s.probe(probeCtx(t, 5*time.Second), "ct1")
		if err != nil {
			t.Fatalf("probe %d: %v", i, err)
		}
		d, err := parseDisk(out)
		if err != nil || !d.Probed || d.WriteErr != "" || d.SizeBytes <= 0 {
			t.Fatalf("probe %d: %+v %v from %q", i, d, err, out)
		}
		if strings.Contains(out, "SYNHA_DISK_") {
			t.Fatalf("probe %d: the marker is part of the reading: %q", i, out)
		}
	}
	if n := st.count(); n != 1 {
		t.Fatalf("%d execs for 20 probes, want 1", n)
	}
	if _, err := os.Stat(filepath.Join(dir, "pg_stat_tmp", "synha_disk_probe")); !os.IsNotExist(err) {
		t.Fatalf("the probe file was left behind: %v", err)
	}
	// An empty directory (initdb or a base backup to come) is not written.
	st2 := &shStreamer{}
	s2 := newDiskSession(st2, dataDir(t, false))
	defer s2.close()
	out, err := s2.probe(probeCtx(t, 5*time.Second), "ct1")
	if d, perr := parseDisk(out); err != nil || perr != nil || d.Probed {
		t.Fatalf("empty directory: %+v %v %v", d, err, perr)
	}
}

// A test write that fails for lack of space is a reading (NoSpace), not a
// failed probe: the session goes on.
func TestDiskSessionNoSpace(t *testing.T) {
	st := &shStreamer{env: []string{"PATH=" + fakeBin(t, "dd: error writing 'x': No space left on device") + ":" + os.Getenv("PATH")}}
	s := newDiskSession(st, dataDir(t, true))
	defer s.close()
	for i := 0; i < 3; i++ {
		out, err := s.probe(probeCtx(t, 5*time.Second), "ct1")
		if err != nil {
			t.Fatal(err)
		}
		d, err := parseDisk(out)
		if err != nil || !d.NoSpace() || d.WriteErr != "dd: error writing 'x': No space left on device" {
			t.Fatalf("%+v %v from %q", d, err, out)
		}
	}
	if n := st.count(); n != 1 {
		t.Fatalf("%d execs, want 1", n)
	}
}

// A shell that does not answer in time is closed; the next attempts wait for
// the backoff (no exec), a new container ends it.
func TestDiskSessionHangBacksOff(t *testing.T) {
	st := &shStreamer{env: []string{"PATH=" + fakeBin(t, "hang") + ":" + os.Getenv("PATH")}}
	s := newDiskSession(st, dataDir(t, true))
	defer s.close()
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	start := time.Now()
	if _, err := s.probe(probeCtx(t, 300*time.Millisecond), "ct1"); err == nil || !strings.Contains(err.Error(), "did not answer in time") {
		t.Fatalf("hung probe: %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("the hung probe took %v", d)
	}
	if !st.last().exited() {
		t.Fatal("the hung session was not closed")
	}
	now = now.Add(5 * time.Second)
	if _, err := s.probe(probeCtx(t, time.Second), "ct1"); err == nil || st.count() != 1 {
		t.Fatalf("within the backoff: err %v, %d execs", err, st.count())
	}
	now = now.Add(6 * time.Second)
	_, _ = s.probe(probeCtx(t, 300*time.Millisecond), "ct1")
	if n := st.count(); n != 2 {
		t.Fatalf("after the backoff: %d execs, want 2", n)
	}
	// Twice the wait now (20 s).
	now = now.Add(15 * time.Second)
	_, _ = s.probe(probeCtx(t, time.Second), "ct1")
	if n := st.count(); n != 2 {
		t.Fatalf("the backoff did not double: %d execs", n)
	}
	// A recreated container is tried at once.
	st.mu.Lock()
	st.env = nil
	st.mu.Unlock()
	if _, err := s.probe(probeCtx(t, 5*time.Second), "ct2"); err != nil || st.count() != 3 {
		t.Fatalf("new container: err %v, %d execs", err, st.count())
	}
}

// The container goes away under a session that answered for a while: the
// probe fails, the next one opens a new shell at once. A shell that dies
// soon after it opened counts as a failed attempt (backoff).
func TestDiskSessionReconnect(t *testing.T) {
	st := &shStreamer{}
	s := newDiskSession(st, dataDir(t, true))
	defer s.close()
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	if _, err := s.probe(probeCtx(t, 5*time.Second), "ct1"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	_ = st.last().cmd.Process.Kill() // the container is killed
	if _, err := s.probe(probeCtx(t, 5*time.Second), "ct1"); err == nil {
		t.Fatal("a probe on a dead shell succeeded")
	}
	if _, err := s.probe(probeCtx(t, 5*time.Second), "ct1"); err != nil || st.count() != 2 {
		t.Fatalf("reopen: err %v, %d execs, want 2", err, st.count())
	}
	// Dies again within a minute: backoff.
	now = now.Add(10 * time.Second)
	_ = st.last().cmd.Process.Kill()
	_, _ = s.probe(probeCtx(t, 5*time.Second), "ct1")
	if _, err := s.probe(probeCtx(t, 5*time.Second), "ct1"); err == nil || st.count() != 2 {
		t.Fatalf("a shell that died young was reopened at once: err %v, %d execs", err, st.count())
	}
}

// An exec that cannot be made backs off 10 s doubling to 5 min: a container
// that cannot be exec'd into for an hour costs a few attempts, not 360.
func TestDiskSessionExecFailsBackoff(t *testing.T) {
	st := &shStreamer{fail: errors.New("container state improper")}
	s := newDiskSession(st, dataDir(t, true))
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	for i := 0; i < 360; i++ { // an hour of looks every 10 s
		_, _ = s.probe(probeCtx(t, time.Second), "ct1")
		now = now.Add(10 * time.Second)
	}
	// 10, 20, 40, 80, 160, 300, 300, ... s: about 17 attempts in an hour.
	if n := st.count(); n < 10 || n > 20 {
		t.Fatalf("%d exec attempts in an hour", n)
	}
}

// Through the Manager: a stopped container is not exec'd into, a running one
// is probed through one session, and Close ends the shell.
func TestManagerDiskSession(t *testing.T) {
	f, _ := newFake(t, true)
	st := &shStreamer{}
	dir := dataDir(t, true)
	m := New(streamingFake{f, st}, Options{Ref: engine.Ref{Name: "pg"}, DataDir: dir, Superuser: "postgres"})
	for i := 0; i < 3; i++ {
		d, err := m.Disk(probeCtx(t, 5*time.Second))
		if err != nil || !d.Probed {
			t.Fatalf("%+v %v", d, err)
		}
	}
	if st.count() != 1 {
		t.Fatalf("%d execs", st.count())
	}
	m.Close()
	if !st.last().exited() {
		t.Fatal("Close did not end the probe shell")
	}
	ct, _ := f.Find(context.Background(), engine.Ref{Name: "pg"})
	f.SetRunning(ct.ID, false)
	if _, err := m.Disk(probeCtx(t, 5*time.Second)); !errors.Is(err, ErrNotRunning) || st.count() != 1 {
		t.Fatalf("stopped container: err %v, %d execs", err, st.count())
	}
}

type streamingFake struct {
	*enginetest.Fake
	*shStreamer
}
