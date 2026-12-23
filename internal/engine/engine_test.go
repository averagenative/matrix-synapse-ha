package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func frame(stream byte, payload string) []byte {
	h := make([]byte, 8)
	h[0] = stream
	binary.BigEndian.PutUint32(h[4:], uint32(len(payload)))
	return append(h, payload...)
}

func TestDemux(t *testing.T) {
	var b bytes.Buffer
	b.Write(frame(1, "out-1 "))
	b.Write(frame(2, "err-1"))
	b.Write(frame(1, "out-2"))
	stdout, stderr, err := demux(&b)
	if err != nil {
		t.Fatal(err)
	}
	if stdout != "out-1 out-2" || stderr != "err-1" {
		t.Errorf("stdout=%q stderr=%q", stdout, stderr)
	}
}

func TestDemuxPlainStream(t *testing.T) {
	stdout, stderr, err := demux(strings.NewReader("plain text output\n"))
	if err != nil {
		t.Fatal(err)
	}
	if stdout != "plain text output\n" || stderr != "" {
		t.Errorf("stdout=%q stderr=%q", stdout, stderr)
	}
}

func TestDemuxEmptyAndTruncated(t *testing.T) {
	if out, errOut, err := demux(strings.NewReader("")); err != nil || out != "" || errOut != "" {
		t.Errorf("empty: %q %q %v", out, errOut, err)
	}
	// A frame whose header promises more than arrived must not panic.
	data := frame(1, "hello")[:10]
	out, _, err := demux(bytes.NewReader(data))
	if err != nil || out != "he" {
		t.Errorf("truncated: %q %v", out, err)
	}
}

func TestAutoStart(t *testing.T) {
	tests := []struct {
		name string
		ct   Container
		want bool
	}{
		{"policy no", Container{RestartPolicy: "no"}, false},
		{"policy empty", Container{}, false},
		{"always", Container{RestartPolicy: "always"}, true},
		{"unless-stopped", Container{RestartPolicy: "unless-stopped"}, true},
		{"on-failure", Container{RestartPolicy: "on-failure"}, true},
		{"systemd unit", Container{RestartPolicy: "no", Labels: map[string]string{"PODMAN_SYSTEMD_UNIT": "synapse.service"}}, true},
		// podman-compose labels every container with its template unit,
		// which exists only if the operator registered the project.
		{"podman-compose label", Container{RestartPolicy: "no", Labels: map[string]string{
			"PODMAN_SYSTEMD_UNIT": "podman-compose@node.service", "io.podman.compose.project": "node"}}, false},
		{"podman-compose label, other project", Container{RestartPolicy: "no", Labels: map[string]string{
			"PODMAN_SYSTEMD_UNIT": "podman-compose@other.service", "io.podman.compose.project": "node"}}, true},
		{"podman-compose label without project", Container{RestartPolicy: "no", Labels: map[string]string{
			"PODMAN_SYSTEMD_UNIT": "podman-compose@node.service"}}, true},
		{"podman-compose label, restart always", Container{RestartPolicy: "always", Labels: map[string]string{
			"PODMAN_SYSTEMD_UNIT": "podman-compose@node.service", "io.podman.compose.project": "node"}}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, reason := autoStart(KindPodman, tt.ct)
			if got != tt.want {
				t.Errorf("autoStart = %v, want %v", got, tt.want)
			}
			if got && reason == "" {
				t.Error("a true result must explain itself")
			}
		})
	}
}

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func paths(cs []Candidate) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.Path
	}
	return out
}

func TestCandidates(t *testing.T) {
	e := env(map[string]string{"XDG_RUNTIME_DIR": "/run/user/1000"})

	auto := paths(candidates("auto", "", e, 1000))
	for _, want := range []string{"/var/run/docker.sock", "/run/user/1000/podman/podman.sock", "/run/podman/podman.sock"} {
		if !contains(auto, want) {
			t.Errorf("auto candidates %v missing %s", auto, want)
		}
	}
	if idx(auto, "/run/user/1000/podman/podman.sock") > idx(auto, "/run/podman/podman.sock") {
		t.Error("the rootless Podman socket should be tried before the rootful one")
	}

	podman := candidates("podman", "", e, 1000)
	for _, c := range podman {
		if c.Kind != KindPodman {
			t.Errorf("podman-only candidates include %+v", c)
		}
	}
	docker := candidates("docker", "", e, 1000)
	for _, c := range docker {
		if c.Kind != KindDocker {
			t.Errorf("docker-only candidates include %+v", c)
		}
	}

	override := candidates("auto", "unix:///custom/engine.sock", e, 1000)
	if len(override) != 1 || override[0].Path != "/custom/engine.sock" {
		t.Errorf("override = %+v", override)
	}

	fromEnv := paths(candidates("auto", "", env(map[string]string{
		"DOCKER_HOST":    "unix:///opt/docker.sock",
		"CONTAINER_HOST": "tcp://ignored:1234",
	}), 0))
	if !contains(fromEnv, "/opt/docker.sock") {
		t.Errorf("DOCKER_HOST not honoured: %v", fromEnv)
	}
}

func contains(xs []string, x string) bool { return idx(xs, x) >= 0 }
func idx(xs []string, x string) int {
	for i, v := range xs {
		if v == x {
			return i
		}
	}
	return -1
}

func TestCheckLinger(t *testing.T) {
	dir := t.TempDir()
	if got, _ := checkLinger(filepath.Join(dir, "absent"), "alice"); got != LingerUnknown {
		t.Errorf("missing linger directory = %v, want unknown", got)
	}
	if got, _ := checkLinger(dir, "alice"); got != LingerDisabled {
		t.Errorf("no linger file = %v, want disabled", got)
	}
	if err := os.WriteFile(filepath.Join(dir, "alice"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got, _ := checkLinger(dir, "alice"); got != LingerEnabled {
		t.Errorf("linger file present = %v, want enabled", got)
	}
}

func TestLingerWarningOnlyForRootlessPodman(t *testing.T) {
	if w := LingerWarning(Info{Kind: KindDocker}); w != "" {
		t.Errorf("docker: %q", w)
	}
	if w := LingerWarning(Info{Kind: KindPodman, Rootless: false}); w != "" {
		t.Errorf("rootful podman: %q", w)
	}
}

func TestNoEngineErrorExplainsItself(t *testing.T) {
	_, err := Discover(context.Background(), "auto", filepath.Join(t.TempDir(), "nope.sock"))
	var noEngine *NoEngineError
	if !errors.As(err, &noEngine) {
		t.Fatalf("err = %v, want NoEngineError", err)
	}
	msg := err.Error()
	for _, want := range []string{"nope.sock", "podman.socket", "runtime.socket"} {
		if !strings.Contains(msg, want) {
			t.Errorf("message should mention %q:\n%s", want, msg)
		}
	}
}

// fakeAPI serves a minimal engine API on a Unix socket.
func fakeAPI(t *testing.T, podman bool, extra func(mux *http.ServeMux)) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "engine.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/version", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"Version": "9.9", "ApiVersion": "1.41"})
	})
	if podman {
		mux.HandleFunc("/libpod/_ping", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("OK")) })
		mux.HandleFunc("/v9.9/libpod/info", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"host":{"security":{"rootless":true}}}`))
		})
	}
	if extra != nil {
		extra(mux)
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return sock
}

func TestDialIdentifiesEngine(t *testing.T) {
	c, err := Dial(context.Background(), fakeAPI(t, false, nil))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Info(); got.Kind != KindDocker || got.Rootless || got.Version != "9.9" {
		t.Errorf("docker info = %+v", got)
	}

	c, err = Dial(context.Background(), fakeAPI(t, true, nil))
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Info(); got.Kind != KindPodman || !got.Rootless {
		t.Errorf("podman info = %+v", got)
	}
}

func TestDiscoverRejectsWrongEngineAtSocket(t *testing.T) {
	sock := fakeAPI(t, true, nil) // Podman answering
	_, err := Discover(context.Background(), "docker", sock)
	if err == nil || !strings.Contains(err.Error(), "answers as podman") {
		t.Fatalf("err = %v, want a mismatch explanation", err)
	}
	if _, err := Discover(context.Background(), "podman", sock); err != nil {
		t.Errorf("podman at the same socket should be accepted: %v", err)
	}
}

func TestFindRequiresExactNameAndListsVisible(t *testing.T) {
	sock := fakeAPI(t, false, func(mux *http.ServeMux) {
		mux.HandleFunc("/v1.41/containers/json", func(w http.ResponseWriter, _ *http.Request) {
			// The real name filter matches substrings, so both come back.
			_, _ = w.Write([]byte(`[{"Id":"a1","Names":["/synapse"]},{"Id":"b2","Names":["/synapse-postgres"]}]`))
		})
		mux.HandleFunc("/v1.41/containers/a1/json", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"Id":"a1","Name":"/synapse","State":{"Status":"running","Running":true,"StartedAt":"2026-01-02T03:04:05.5Z"},
				"Config":{"Image":"img","Labels":{"k":"v"}},"HostConfig":{"RestartPolicy":{"Name":""}},
				"NetworkSettings":{"Networks":{"matrix":{}}}}`))
		})
	})
	c, err := Dial(context.Background(), sock)
	if err != nil {
		t.Fatal(err)
	}

	ct, err := c.Find(context.Background(), Ref{Name: "synapse"})
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if ct.ID != "a1" || ct.Name != "synapse" || !ct.Running || ct.RestartPolicy != "no" ||
		ct.Labels["k"] != "v" || len(ct.Networks) != 1 || ct.StartedAt.IsZero() {
		t.Errorf("container = %+v", ct)
	}

	_, err = c.Find(context.Background(), Ref{Name: "synaps"})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("a substring must not match: %v", err)
	}
	if !strings.Contains(err.Error(), "synapse-postgres") {
		t.Errorf("error should list visible containers: %v", err)
	}
}

// Inspect reads the entrypoint, the command and the mounts (D33 checks the
// Synapse container's start gate with them); an entrypoint given as one
// string, as some Podman versions do, is read as a list of one.
func TestInspectEntrypointAndMounts(t *testing.T) {
	sock := fakeAPI(t, false, func(mux *http.ServeMux) {
		mux.HandleFunc("/v1.41/containers/a1/json", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"Id":"a1","Name":"/synapse","State":{"Status":"exited"},
				"Config":{"Image":"img","Entrypoint":["/bin/sh","/synha/synapse-start.sh"],"Cmd":null},
				"Mounts":[{"Type":"volume","Name":"synha_synapse-start","Source":"/v/_data","Destination":"/synha-start","RW":false},
					{"Type":"bind","Source":"/srv/synapse-start.sh","Destination":"/synha/synapse-start.sh","RW":false}]}`))
		})
		mux.HandleFunc("/v1.41/containers/b2/json", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"Id":"b2","Name":"/other","State":{},"Config":{"Entrypoint":"/start.py","Cmd":["run"]}}`))
		})
	})
	c, err := Dial(context.Background(), sock)
	if err != nil {
		t.Fatal(err)
	}
	ct, err := c.Inspect(context.Background(), "a1")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(ct.Entrypoint, " ") != "/bin/sh /synha/synapse-start.sh" || ct.Cmd != nil || len(ct.Mounts) != 2 ||
		ct.Mounts[0] != (Mount{Type: "volume", Name: "synha_synapse-start", Source: "/v/_data", Destination: "/synha-start"}) ||
		ct.Mounts[1].Type != "bind" || ct.Mounts[1].RW {
		t.Errorf("container = %+v", ct)
	}
	ct, err = c.Inspect(context.Background(), "b2")
	if err != nil {
		t.Fatal(err)
	}
	if len(ct.Entrypoint) != 1 || ct.Entrypoint[0] != "/start.py" || len(ct.Cmd) != 1 || ct.Mounts != nil {
		t.Errorf("container = %+v", ct)
	}
}

func TestAPIErrorMessage(t *testing.T) {
	sock := fakeAPI(t, false, func(mux *http.ServeMux) {
		mux.HandleFunc("/v1.41/containers/x/start", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"message":"port is already allocated"}`))
		})
		mux.HandleFunc("/v1.41/containers/y/start", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotModified)
		})
		mux.HandleFunc("/v1.41/containers/y/kill", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"message":"container is not running"}`))
		})
	})
	c, err := Dial(context.Background(), sock)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background(), "x"); err == nil || !strings.Contains(err.Error(), "port is already allocated") {
		t.Errorf("err = %v", err)
	}
	if err := c.Start(context.Background(), "y"); err != nil {
		t.Errorf("starting a running container must not be an error: %v", err)
	}
	if err := c.Kill(context.Background(), "y"); err != nil {
		t.Errorf("killing a stopped container must not be an error: %v", err)
	}
}

func TestStopToleratesPostStopCleanupError(t *testing.T) {
	running := false
	sock := fakeAPI(t, true, func(mux *http.ServeMux) {
		mux.HandleFunc("/v1.41/containers/c1/stop", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"message":"rootless netns: kill network process: permission denied"}`))
		})
		mux.HandleFunc("/v1.41/containers/c1/json", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"Id":"c1","State":{"Running":` + map[bool]string{true: "true", false: "false"}[running] + `}}`))
		})
	})
	c, err := Dial(context.Background(), sock)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(context.Background(), "c1", time.Second); err != nil {
		t.Errorf("stopped container with a cleanup error should succeed: %v", err)
	}
	running = true
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c.Stop(ctx, "c1", time.Second); err == nil {
		t.Error("a container still running must report the stop error")
	}
}
