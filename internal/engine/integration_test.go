//go:build integration

package engine

// Integration tests against a real container engine.
//
//	go test -tags integration ./internal/engine/
//
// SYNHA_TEST_ENGINE selects "docker" or "podman" (default: whichever is
// found). SYNHA_TEST_SOCKET overrides the socket. If no Podman socket is
// listening and the podman binary exists, the tests start a temporary
// `podman system service`.

import (
	"context"
	"errors"
	"fmt"
	"github.com/averagenative/matrix-synapse-ha/internal/testenv"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testImage = "docker.io/library/busybox:stable"

type harness struct {
	eng *Client
	cli string // docker or podman binary, used only to create and remove fixtures
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	want := os.Getenv("SYNHA_TEST_ENGINE")
	if want == "" {
		want = "auto"
	}
	ctx := context.Background()

	eng, err := Discover(ctx, want, os.Getenv("SYNHA_TEST_SOCKET"))
	if err != nil && want != KindDocker {
		if path, lookErr := exec.LookPath("podman"); lookErr == nil {
			sock := filepath.Join(t.TempDir(), "podman.sock")
			svc := exec.Command(path, "system", "service", "--time=0", "unix://"+sock)
			svcLog := &testenv.Log{}
			svc.Stdout, svc.Stderr = svcLog, svcLog
			if startErr := svc.Start(); startErr != nil {
				t.Fatalf("start podman service: %v", startErr)
			}
			t.Cleanup(func() { _ = svc.Process.Kill(); _, _ = svc.Process.Wait() })
			err = testenv.Wait(testenv.ServiceBudget, svcLog, func() error {
				var derr error
				eng, derr = Discover(ctx, KindPodman, sock)
				return derr
			})
		}
	}
	if err != nil {
		testenv.SkipOrFail(t, wantKind(want), "no container engine available: %v", err)
	}

	h := &harness{eng: eng, cli: eng.Info().Kind}
	if _, err := exec.LookPath(h.cli); err != nil {
		testenv.SkipOrFail(t, h.cli, "%s CLI not found, needed to create test containers", h.cli)
	}
	t.Logf("engine: %+v", eng.Info())
	if info := eng.Info(); info.Kind == KindPodman && os.Getenv("SYNHA_TEST_SOCKET") == "" && info.Rootless != (os.Geteuid() != 0) {
		t.Errorf("Rootless = %v, but the tests run as uid %d", info.Rootless, os.Geteuid())
	}
	h.run(t, "pull", "-q", testImage)
	return h
}

func (h *harness) run(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command(h.cli, args...)
	if sock := h.eng.Info().Socket; h.cli == KindPodman {
		cmd.Env = append(os.Environ(), "CONTAINER_HOST=unix://"+sock)
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", h.cli, strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// create makes a stopped container and returns its name.
func (h *harness) create(t *testing.T, extra ...string) string {
	t.Helper()
	name := fmt.Sprintf("synha-it-%d", time.Now().UnixNano())
	args := append([]string{"create", "--name", name}, extra...)
	args = append(args, testImage, "sleep", "600")
	h.run(t, args...)
	t.Cleanup(func() {
		_ = exec.Command(h.cli, "rm", "-f", "-v", name).Run()
	})
	return name
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestIntegrationLifecycle(t *testing.T) {
	h := newHarness(t)
	ctx := ctxT(t)
	name := h.create(t, "--label", "synha.test="+fmt.Sprint(time.Now().UnixNano()))

	ct, err := h.eng.Find(ctx, Ref{Name: name})
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if ct.Name != name || ct.Running || ct.RestartPolicy != "no" {
		t.Fatalf("new container = %+v", ct)
	}
	if auto, why := h.eng.AutoStart(ct); auto {
		t.Errorf("AutoStart true for a plain container: %s", why)
	}

	if err := h.eng.Start(ctx, ct.ID); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := h.eng.Start(ctx, ct.ID); err != nil {
		t.Fatalf("starting a running container must not fail: %v", err)
	}
	if got, _ := h.eng.Inspect(ctx, ct.ID); !got.Running || got.StartedAt.IsZero() {
		t.Fatalf("after start = %+v", got)
	}

	// busybox sleep as PID 1 ignores SIGTERM, so this exercises the
	// engine's kill-after-timeout path.
	begin := time.Now()
	if err := h.eng.Stop(ctx, ct.ID, time.Second); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got, _ := h.eng.Inspect(ctx, ct.ID); got.Running {
		t.Fatal("container still running after Stop")
	}
	if took := time.Since(begin); took > 20*time.Second {
		t.Errorf("Stop with a 1s timeout took %v", took)
	}
	if err := h.eng.Stop(ctx, ct.ID, time.Second); err != nil {
		t.Errorf("stopping a stopped container must not fail: %v", err)
	}
	if err := h.eng.Kill(ctx, ct.ID); err != nil {
		t.Errorf("killing a stopped container must not fail: %v", err)
	}

	if err := h.eng.Start(ctx, ct.ID); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Kill(ctx, ct.ID); err != nil {
		t.Fatalf("Kill: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		got, _ := h.eng.Inspect(ctx, ct.ID)
		if !got.Running {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("container still running after Kill")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestIntegrationFind(t *testing.T) {
	h := newHarness(t)
	ctx := ctxT(t)
	label := "synha.test=" + fmt.Sprint(time.Now().UnixNano())
	name := h.create(t, "--label", label)

	byLabel, err := h.eng.Find(ctx, Ref{Label: label})
	if err != nil {
		t.Fatalf("Find by label: %v", err)
	}
	if byLabel.Name != name {
		t.Errorf("found %q, want %q", byLabel.Name, name)
	}

	// A prefix of the name must not match.
	_, err = h.eng.Find(ctx, Ref{Name: name[:len(name)-1]})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("prefix lookup: err = %v, want ErrNotFound", err)
	}
	if !strings.Contains(err.Error(), name) {
		t.Errorf("not-found error should list visible containers, got: %v", err)
	}

	// Two containers with one label is ambiguous.
	h.create(t, "--label", label)
	if _, err := h.eng.Find(ctx, Ref{Label: label}); err == nil || errors.Is(err, ErrNotFound) {
		t.Errorf("ambiguous label: err = %v", err)
	}
}

func TestIntegrationAutoStartDetection(t *testing.T) {
	h := newHarness(t)
	ctx := ctxT(t)
	name := h.create(t, "--restart", "always")
	ct, err := h.eng.Find(ctx, Ref{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	if ct.RestartPolicy != "always" {
		t.Fatalf("RestartPolicy = %q", ct.RestartPolicy)
	}
	if auto, _ := h.eng.AutoStart(ct); !auto {
		t.Error("restart=always must be detected as auto-start")
	}
}

func TestIntegrationExec(t *testing.T) {
	h := newHarness(t)
	ctx := ctxT(t)
	name := h.create(t)
	ct, _ := h.eng.Find(ctx, Ref{Name: name})
	if err := h.eng.Start(ctx, ct.ID); err != nil {
		t.Fatal(err)
	}

	res, err := h.eng.Exec(ctx, ct.ID, ExecOptions{
		Cmd: []string{"sh", "-c", `echo "to-out $GREETING"; echo to-err >&2; exit 3`},
		Env: []string{"GREETING=hello"},
	})
	if err != nil {
		t.Fatalf("Exec: %v", err)
	}
	if res.ExitCode != 3 {
		t.Errorf("ExitCode = %d, want 3", res.ExitCode)
	}
	if strings.TrimSpace(res.Stdout) != "to-out hello" || strings.TrimSpace(res.Stderr) != "to-err" {
		t.Errorf("stdout=%q stderr=%q", res.Stdout, res.Stderr)
	}
	if res.Err() == nil || !strings.Contains(res.Err().Error(), "to-err") {
		t.Errorf("Result.Err() = %v", res.Err())
	}

	// Larger output must arrive whole.
	res, err = h.eng.Exec(ctx, ct.ID, ExecOptions{Cmd: []string{"sh", "-c", "seq 1 20000"}})
	if err != nil || res.ExitCode != 0 {
		t.Fatalf("Exec seq: %v exit=%d", err, res.ExitCode)
	}
	if lines := strings.Count(res.Stdout, "\n"); lines != 20000 {
		t.Errorf("got %d lines, want 20000", lines)
	}
}

func TestIntegrationRunOnceSharesVolumes(t *testing.T) {
	h := newHarness(t)
	ctx := ctxT(t)
	name := h.create(t, "-v", "/data")
	ct, _ := h.eng.Find(ctx, Ref{Name: name})
	if err := h.eng.Start(ctx, ct.ID); err != nil {
		t.Fatal(err)
	}
	if res, err := h.eng.Exec(ctx, ct.ID, ExecOptions{Cmd: []string{"sh", "-c", "echo payload > /data/file"}}); err != nil || res.ExitCode != 0 {
		t.Fatalf("write: %v %+v", err, res)
	}
	// The one-shot container must see the data of a stopped container.
	if err := h.eng.Kill(ctx, ct.ID); err != nil {
		t.Fatal(err)
	}

	res, err := h.eng.RunOnce(ctx, RunSpec{
		Image:       testImage,
		Cmd:         []string{"sh", "-c", "cat /data/file; echo warn >&2; exit 4"},
		VolumesFrom: []string{ct.ID},
	})
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if res.ExitCode != 4 || strings.TrimSpace(res.Stdout) != "payload" || strings.TrimSpace(res.Stderr) != "warn" {
		t.Errorf("result = %+v", res)
	}

	// The one-shot container is removed, and the data volume is not.
	if left := h.run(t, "ps", "-a", "-q", "--filter", "label=synha.oneshot=true"); left != "" {
		t.Errorf("one-shot containers left behind: %s", left)
	}
	if err := h.eng.Start(ctx, ct.ID); err != nil {
		t.Fatal(err)
	}
	res, err = h.eng.Exec(ctx, ct.ID, ExecOptions{Cmd: []string{"cat", "/data/file"}})
	if err != nil || strings.TrimSpace(res.Stdout) != "payload" {
		t.Errorf("volume data lost after RunOnce cleanup: %v %+v", err, res)
	}
}

func TestIntegrationEvents(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithCancel(ctxT(t))
	defer cancel()
	name := h.create(t)
	ct, _ := h.eng.Find(ctx, Ref{Name: name})

	events, errs := h.eng.Events(ctx)
	if err := h.eng.Start(ctx, ct.ID); err != nil {
		t.Fatal(err)
	}
	if err := h.eng.Kill(ctx, ct.ID); err != nil {
		t.Fatal(err)
	}

	seen := map[string]bool{}
	timeout := time.After(20 * time.Second)
	for !seen["start"] || !seen["die"] {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatalf("event stream closed early: %v", <-errs)
			}
			if ev.ContainerID == ct.ID || ev.Name == name {
				seen[ev.Action] = true
			}
		case <-timeout:
			t.Fatalf("did not see start and die events; saw %v", seen)
		}
	}
}

// wantKind is the engine kind a SYNHA_TEST_ENGINE value names, "" for any.
func wantKind(want string) string {
	if want == "auto" {
		return ""
	}
	return want
}
