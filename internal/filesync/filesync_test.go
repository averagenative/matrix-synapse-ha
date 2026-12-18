package filesync

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type call struct {
	dir  string
	name string
	args []string
}

// fakeRun records calls and answers from a script.
type fakeRun struct {
	mu    sync.Mutex
	calls []call
	// reply decides the answer for a call; nil means exit 0.
	reply func(c call, n int) (int, string, error)
}

func (f *fakeRun) run(_ context.Context, dir, name string, args ...string) (int, string, error) {
	f.mu.Lock()
	c := call{dir, name, append([]string(nil), args...)}
	f.calls = append(f.calls, c)
	n := len(f.calls)
	f.mu.Unlock()
	if f.reply == nil {
		return 0, "", nil
	}
	return f.reply(c, n)
}

func (f *fakeRun) all() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

func isDry(c call) bool { return contains(c.args, "--dry-run") }

func contains(a []string, s string) bool {
	for _, x := range a {
		if x == s {
			return true
		}
	}
	return false
}

type env struct {
	root string
	f    *fakeRun
	s    *Syncer
	now  time.Time
}

func newEnv(t *testing.T, mutate func(*Options)) *env {
	t.Helper()
	root := t.TempDir()
	must(t, EnsureSentinel(root))
	must(t, os.WriteFile(filepath.Join(root, "homeserver.yaml"), []byte("x"), 0o600))
	must(t, os.WriteFile(filepath.Join(root, "signing.key"), []byte("k"), 0o600))
	must(t, os.MkdirAll(filepath.Join(root, "appservices"), 0o755))
	must(t, os.MkdirAll(filepath.Join(root, "media_store"), 0o755))
	e := &env{root: root, f: &fakeRun{}, now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	o := Options{
		Root: root,
		ConfigPaths: []string{
			filepath.Join(root, "signing.key"),
			filepath.Join(root, "homeserver.yaml"),
			filepath.Join(root, "appservices"),
		},
		MediaPath:      filepath.Join(root, "media_store"),
		Target:         "10.0.0.2:2222",
		KeyFile:        "/keys/id",
		KnownHostsFile: "/keys/kh",
		MaxDelete:      50,
		Now:            func() time.Time { return e.now },
		Run:            e.f.run,
	}
	if mutate != nil {
		mutate(&o)
	}
	s, err := New(o)
	must(t, err)
	e.s = s
	return e
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestNewValidation(t *testing.T) {
	root := t.TempDir()
	good := func() Options {
		return Options{
			Root:           root,
			ConfigPaths:    []string{filepath.Join(root, "homeserver.yaml")},
			MediaPath:      filepath.Join(root, "media"),
			Target:         "peer:2222",
			KeyFile:        "/k",
			KnownHostsFile: "/kh",
		}
	}
	tests := []struct {
		name   string
		mutate func(*Options)
		want   string // substring of the error; "" means success
	}{
		{"ok", func(*Options) {}, ""},
		{"config outside", func(o *Options) { o.ConfigPaths = []string{"/etc/passwd"} }, "outside"},
		{"config dotdot escape", func(o *Options) { o.ConfigPaths = []string{root + "/../etc/x"} }, "outside"},
		{"config sibling prefix", func(o *Options) { o.ConfigPaths = []string{root + "-other/x"} }, "outside"},
		{"media outside", func(o *Options) { o.MediaPath = "/var/lib/x" }, "outside"},
		{"media is root", func(o *Options) { o.MediaPath = root }, "root itself"},
		{"relative path", func(o *Options) { o.MediaPath = "media" }, "not absolute"},
		{"colon in path", func(o *Options) { o.MediaPath = root + "/a:b" }, "colon"},
		{"relative root", func(o *Options) { o.Root = "data" }, "not absolute"},
		{"no config", func(o *Options) { o.ConfigPaths = nil }, "no config"},
		{"no media", func(o *Options) { o.MediaPath = "" }, "no media"},
		{"bad target", func(o *Options) { o.Target = "peer" }, "host:port"},
		{"bad port", func(o *Options) { o.Target = "peer:x" }, "port"},
		{"option-like host", func(o *Options) { o.Target = "-oProxyCommand=x:22" }, "host"},
		{"key with space", func(o *Options) { o.KeyFile = "/a b/k" }, "spaces"},
		{"no key", func(o *Options) { o.KeyFile = "" }, "not set"},
		{"negative max delete", func(o *Options) { o.MaxDelete = -1 }, "negative"},
		{"dotdot inside stays inside", func(o *Options) { o.MediaPath = root + "/a/../media" }, ""},
		// D42: the rescue dir is never pushed.
		{"media is the rescue dir", func(o *Options) { o.MediaPath = root + "/" + RescueDirName }, "rescue dir"},
		{"config in the rescue dir", func(o *Options) {
			o.ConfigPaths = []string{root + "/" + RescueDirName + "/20261218T101757Z.1/homeserver.yaml"}
		}, "rescue dir"},
		{"a name that only starts like it", func(o *Options) { o.MediaPath = root + "/" + RescueDirName + "x" }, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := good()
			tt.mutate(&o)
			_, err := New(o)
			if tt.want == "" {
				must(t, err)
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestDefaultRoot(t *testing.T) {
	s, err := New(Options{
		ConfigPaths: []string{"/data/homeserver.yaml"}, MediaPath: "/data/media",
		Target: "p:1", KeyFile: "/k", KnownHostsFile: "/kh",
	})
	must(t, err)
	if s.root != "/data" {
		t.Fatalf("root = %q", s.root)
	}
}

func TestArguments(t *testing.T) {
	e := newEnv(t, nil)
	must(t, e.s.Cycle(context.Background()))
	calls := e.f.all()
	// dry run + real, for config and for media
	if len(calls) != 4 {
		t.Fatalf("got %d calls, want 4", len(calls))
	}
	for i, c := range calls {
		if c.name != "rsync" || c.dir != e.root {
			t.Errorf("call %d: %s in %s", i, c.name, c.dir)
		}
		for _, want := range []string{"-a", "-H", "--numeric-ids", "--relative", "--partial", "--timeout=60", "--delete-after",
			"--max-delete=50", "--exclude=/" + RescueDirName, "--"} {
			if !contains(c.args, want) {
				t.Errorf("call %d missing %s: %v", i, want, c.args)
			}
		}
		// The dry run names what the transfer deletes; the transfer does not.
		if contains(c.args, "--info=del") != isDry(c) {
			t.Errorf("call %d: --info=del %v, dry run %v", i, contains(c.args, "--info=del"), isDry(c))
		}
		if got := c.args[len(c.args)-1]; got != "root@10.0.0.2:./" {
			t.Errorf("call %d destination = %q", i, got)
		}
		var ssh string
		for j, a := range c.args {
			if a == "-e" {
				ssh = c.args[j+1]
			}
		}
		for _, want := range []string{"ssh ", "-i /keys/id", "-p 2222", "BatchMode=yes", "StrictHostKeyChecking=yes", "UserKnownHostsFile=/keys/kh", "ConnectTimeout=10"} {
			if !strings.Contains(ssh, want) {
				t.Errorf("call %d ssh command %q missing %q", i, ssh, want)
			}
		}
	}
	if !isDry(calls[0]) || isDry(calls[1]) || !isDry(calls[2]) || isDry(calls[3]) {
		t.Errorf("dry-run order wrong: %v", calls)
	}
	// Sources are relative and follow "--".
	wantCfg := []string{"signing.key", "homeserver.yaml", "appservices"}
	if got := sources(calls[1]); strings.Join(got, ",") != strings.Join(wantCfg, ",") {
		t.Errorf("config sources = %v", got)
	}
	if got := sources(calls[3]); strings.Join(got, ",") != "media_store" {
		t.Errorf("media sources = %v", got)
	}
}

func sources(c call) []string {
	for i, a := range c.args {
		if a == "--" {
			return c.args[i+1 : len(c.args)-1]
		}
	}
	return nil
}

func TestIPv6Destination(t *testing.T) {
	e := newEnv(t, func(o *Options) { o.Target = "[fd00::2]:2222" })
	must(t, e.s.SyncMedia(context.Background()))
	c := e.f.all()[0]
	if got := c.args[len(c.args)-1]; got != "root@[fd00::2]:./" {
		t.Fatalf("destination = %q", got)
	}
}

func TestConfigBeforeMedia(t *testing.T) {
	e := newEnv(t, nil)
	must(t, e.s.Cycle(context.Background()))
	calls := e.f.all()
	cfgLast, mediaFirst := -1, -1
	for i, c := range calls {
		if contains(sources(c), "media_store") {
			if mediaFirst < 0 {
				mediaFirst = i
			}
		} else {
			cfgLast = i
		}
	}
	if cfgLast >= mediaFirst {
		t.Fatalf("config call %d not before media call %d", cfgLast, mediaFirst)
	}
}

func TestConfigFailureStopsCycle(t *testing.T) {
	e := newEnv(t, nil)
	e.f.reply = func(c call, _ int) (int, string, error) {
		return 12, "protocol error", nil
	}
	err := e.s.Cycle(context.Background())
	if err == nil || !strings.Contains(err.Error(), "config sync") || !strings.Contains(err.Error(), "protocol error") {
		t.Fatalf("err = %v", err)
	}
	for _, c := range e.f.all() {
		if contains(sources(c), "media_store") {
			t.Fatal("media was attempted after config failed")
		}
	}
	st := e.s.Status()
	if !st.LastConfigSuccess.IsZero() || st.LastError == "" {
		t.Fatalf("status = %+v", st)
	}
}

func TestPreflightErrorsNeverRunRsync(t *testing.T) {
	tests := []struct {
		name   string
		break_ func(root string) error
		call   func(*Syncer) error
		want   string
	}{
		{"sentinel missing", func(r string) error { return os.Remove(filepath.Join(r, SentinelName)) },
			func(s *Syncer) error { return s.Cycle(context.Background()) }, "sentinel"},
		{"config path missing", func(r string) error { return os.Remove(filepath.Join(r, "homeserver.yaml")) },
			func(s *Syncer) error { return s.Cycle(context.Background()) }, "homeserver.yaml"},
		{"media dir missing", func(r string) error { return os.Remove(filepath.Join(r, "media_store")) },
			func(s *Syncer) error { return s.SyncMedia(context.Background()) }, "media_store"},
		{"media is a file", func(r string) error {
			if err := os.Remove(filepath.Join(r, "media_store")); err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(r, "media_store"), nil, 0o600)
		}, func(s *Syncer) error { return s.SyncMedia(context.Background()) }, "not a directory"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newEnv(t, nil)
			must(t, tt.break_(e.root))
			err := tt.call(e.s)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want containing %q", err, tt.want)
			}
			if n := len(e.f.all()); n != 0 {
				t.Fatalf("rsync ran %d times", n)
			}
		})
	}
}

func TestSentinelErrorIsTyped(t *testing.T) {
	e := newEnv(t, nil)
	must(t, os.Remove(filepath.Join(e.root, SentinelName)))
	if err := e.s.Cycle(context.Background()); !errors.Is(err, ErrNoSentinel) {
		t.Fatalf("err = %v", err)
	}
}

func TestEmptyMediaWithSentinelIsFine(t *testing.T) {
	e := newEnv(t, nil)
	must(t, e.s.SyncMedia(context.Background()))
	if len(e.f.all()) == 0 {
		t.Fatal("rsync did not run")
	}
}

func TestMaxDeleteExitCode(t *testing.T) {
	t.Run("dry run", func(t *testing.T) {
		e := newEnv(t, nil)
		e.f.reply = func(c call, _ int) (int, string, error) {
			if isDry(c) {
				return 25, "", nil
			}
			return 0, "", nil
		}
		err := e.s.SyncMedia(context.Background())
		if !errors.Is(err, ErrMaxDelete) {
			t.Fatalf("err = %v", err)
		}
		if n := len(e.f.all()); n != 1 {
			t.Fatalf("real transfer ran after dry run failed (%d calls)", n)
		}
	})
	t.Run("real run", func(t *testing.T) {
		e := newEnv(t, nil)
		e.f.reply = func(c call, _ int) (int, string, error) {
			if isDry(c) {
				return 0, "", nil
			}
			return 25, "", nil
		}
		if err := e.s.SyncMedia(context.Background()); !errors.Is(err, ErrMaxDelete) {
			t.Fatalf("err = %v", err)
		}
	})
}

// The files the dry run says the transfer deletes are logged, with their
// count, before the transfer.
func TestDeletionsAreLogged(t *testing.T) {
	var logs strings.Builder
	var mu sync.Mutex
	e := newEnv(t, func(o *Options) {
		o.Logger = slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
			mu.Lock()
			defer mu.Unlock()
			return logs.Write(p)
		}), nil))
	})
	var dry string
	for i := range maxDeletionsLogged + 3 {
		dry += "deleting media_store/local_content/ab/cd/f" + strconv.Itoa(i) + "\n"
	}
	dry += "deleting media_store/local_content/ab/cd/\nsynha-rrsync: something else\n"
	e.f.reply = func(c call, _ int) (int, string, error) {
		if isDry(c) && contains(sources(c), "media_store") {
			return 0, dry, nil
		}
		return 0, "", nil
	}
	must(t, e.s.Cycle(context.Background()))
	mu.Lock()
	out := logs.String()
	mu.Unlock()
	if strings.Count(out, "this push deletes files on the other node") != 1 {
		t.Fatalf("want one deletion line, for media only:\n%s", out)
	}
	for _, want := range []string{"set=media", "count=54", "not_shown=4", "media_store/local_content/ab/cd/f0 ",
		"media_store/local_content/ab/cd/f49\""} {
		if !strings.Contains(out, want) {
			t.Errorf("the log lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "f50") || strings.Contains(out, "something else") {
		t.Errorf("the log shows more than it should:\n%s", out)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestVanishedFilesAreNotAnError(t *testing.T) {
	e := newEnv(t, nil)
	e.f.reply = func(call, int) (int, string, error) { return 24, "", nil }
	must(t, e.s.SyncMedia(context.Background()))
}

func TestStatusAndWarning(t *testing.T) {
	e := newEnv(t, nil)
	warnAfter := time.Hour
	start := e.now

	if w := e.s.Status().Warning(e.now, warnAfter); w != "" {
		t.Fatalf("fresh syncer warns: %q", w)
	}
	e.now = start.Add(2 * time.Hour)
	w := e.s.Status().Warning(e.now, warnAfter)
	if !strings.Contains(w, "config last synced never") || !strings.Contains(w, "media last synced never") {
		t.Fatalf("warning = %q", w)
	}

	// Success refreshes both.
	must(t, e.s.Cycle(context.Background()))
	st := e.s.Status()
	if !st.LastConfigSuccess.Equal(e.now) || !st.LastMediaSuccess.Equal(e.now) || st.LastError != "" || st.Running {
		t.Fatalf("status = %+v", st)
	}
	if w := st.Warning(e.now.Add(30*time.Minute), warnAfter); w != "" {
		t.Fatalf("healthy warns: %q", w)
	}

	// Media starts failing; config keeps succeeding.
	okAt := e.now
	e.f.reply = func(c call, _ int) (int, string, error) {
		if contains(sources(c), "media_store") {
			return 23, "boom", nil
		}
		return 0, "", nil
	}
	e.now = okAt.Add(90 * time.Minute)
	if err := e.s.Cycle(context.Background()); err == nil {
		t.Fatal("want error")
	}
	st = e.s.Status()
	if !st.LastMediaSuccess.Equal(okAt) || !st.LastConfigSuccess.Equal(e.now) {
		t.Fatalf("status = %+v", st)
	}
	if !st.LastErrorAt.Equal(e.now) || !strings.Contains(st.LastError, "boom") {
		t.Fatalf("status = %+v", st)
	}
	w = st.Warning(e.now, warnAfter)
	if !strings.Contains(w, okAt.Format(time.RFC3339)) || !strings.Contains(w, "boom") {
		t.Fatalf("warning = %q", w)
	}

	// Recovery clears the error and the warning.
	e.f.reply = nil
	e.now = e.now.Add(time.Minute)
	must(t, e.s.Cycle(context.Background()))
	st = e.s.Status()
	if st.LastError != "" || st.Warning(e.now, warnAfter) != "" {
		t.Fatalf("status after recovery = %+v", st)
	}
}

func TestAlreadyRunning(t *testing.T) {
	e := newEnv(t, nil)
	started, release := make(chan struct{}), make(chan struct{})
	e.f.reply = func(call, int) (int, string, error) {
		close(started)
		<-release
		return 0, "", nil
	}
	done := make(chan error, 1)
	go func() { done <- e.s.SyncConfig(context.Background()) }()
	<-started
	if !e.s.Status().Running {
		t.Error("Running = false during a sync")
	}
	for name, fn := range map[string]func(context.Context) error{
		"config": e.s.SyncConfig, "media": e.s.SyncMedia, "cycle": e.s.Cycle,
	} {
		if err := fn(context.Background()); !errors.Is(err, ErrAlreadyRunning) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	e.f.reply = nil
	close(release)
	// The first sync's second rsync call uses the reset reply.
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if e.s.Status().Running {
		t.Error("Running = true after sync")
	}
}

func TestCancellationStopsSync(t *testing.T) {
	e := newEnv(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	e.f.reply = func(call, int) (int, string, error) {
		cancel()
		return -1, "", ctx.Err()
	}
	err := e.s.Cycle(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}
	if st := e.s.Status(); st.LastError != "" {
		t.Fatalf("a cancel was recorded as a failure: %q", st.LastError)
	}
}

func TestExecRunKillsOnCancel(t *testing.T) {
	if _, err := exec.LookPath("sleep"); err != nil {
		t.Skip("no sleep binary")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, _, err := execRun(ctx, t.TempDir(), "sleep", "60")
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("want error from killed command")
		}
	case <-time.After(30 * time.Second):
		t.Fatal("command was not killed")
	}
}

func TestExecRunExitCode(t *testing.T) {
	code, out, err := execRun(context.Background(), t.TempDir(), "sh", "-c", "echo hi; exit 25")
	if err != nil || code != 25 || !strings.Contains(out, "hi") {
		t.Fatalf("code=%d out=%q err=%v", code, out, err)
	}
	if _, _, err := execRun(context.Background(), t.TempDir(), "definitely-not-a-binary"); err == nil {
		t.Fatal("want error for missing binary")
	}
}

func TestLoopSkipsWhenNotLeader(t *testing.T) {
	e := newEnv(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	checks := make(chan struct{}, 100)
	isLeader := func() bool {
		checks <- struct{}{}
		return false
	}
	done := make(chan struct{})
	go func() { e.s.Loop(ctx, time.Millisecond, isLeader); close(done) }()
	for range 5 { // several ticks observed
		<-checks
	}
	cancel()
	<-done
	if n := len(e.f.all()); n != 0 {
		t.Fatalf("rsync ran %d times while not leader", n)
	}
}

func TestLoopSyncsWhileLeaderAndNeverOverlaps(t *testing.T) {
	e := newEnv(t, nil)
	var mu sync.Mutex
	active, maxActive, cycles := 0, 0, 0
	reached := make(chan struct{})
	var once sync.Once
	e.f.reply = func(c call, _ int) (int, string, error) {
		mu.Lock()
		active++
		maxActive = max(maxActive, active)
		if contains(sources(c), "media_store") && !isDry(c) {
			cycles++
			if cycles == 3 {
				once.Do(func() { close(reached) })
			}
		}
		mu.Unlock()
		// Give a concurrent cycle, if the loop wrongly started one, time to show.
		runtimeYield()
		mu.Lock()
		active--
		mu.Unlock()
		return 0, "", nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.s.Loop(ctx, time.Millisecond, func() bool { return true }); close(done) }()
	<-reached
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if maxActive != 1 {
		t.Fatalf("max concurrent rsync = %d", maxActive)
	}
}

func runtimeYield() { time.Sleep(time.Millisecond) }

func TestLoopCancelsCycleWhenLeadershipLost(t *testing.T) {
	old := leaderCheckEvery
	leaderCheckEvery = time.Millisecond
	t.Cleanup(func() { leaderCheckEvery = old })

	e := newEnv(t, nil)
	var leader atomicBool
	leader.set(true)
	inRsync := make(chan struct{})
	killed := make(chan struct{})
	var once sync.Once
	e.s.run = func(rctx context.Context, _, _ string, _ ...string) (int, string, error) {
		once.Do(func() { close(inRsync) })
		<-rctx.Done() // like rsync being killed
		select {
		case <-killed:
		default:
			close(killed)
		}
		return -1, "", rctx.Err()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { e.s.Loop(ctx, time.Hour, leader.get); close(done) }()
	<-inRsync
	leader.set(false)
	<-killed // the cycle's context ended although the loop's did not
	if ctx.Err() != nil {
		t.Fatal("loop context was cancelled")
	}
	cancel()
	<-done
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (a *atomicBool) set(v bool) { a.mu.Lock(); a.v = v; a.mu.Unlock() }
func (a *atomicBool) get() bool  { a.mu.Lock(); defer a.mu.Unlock(); return a.v }
