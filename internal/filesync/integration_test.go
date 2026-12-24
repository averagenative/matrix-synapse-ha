//go:build integration

package filesync

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/averagenative/matrix-synapse-ha/internal/testenv"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const itImage = "localhost/synha-sync-sshd-it:latest"

var (
	buildOnce sync.Once
	buildErr  error
)

// engineCLI picks the container CLI: SYNHA_TEST_ENGINE, then podman, then docker.
func engineCLI(t *testing.T) string {
	t.Helper()
	if e := os.Getenv("SYNHA_TEST_ENGINE"); e != "" {
		p, err := exec.LookPath(e)
		if err != nil {
			testenv.SkipOrFail(t, "", "SYNHA_TEST_ENGINE=%s not found", e)
		}
		return p
	}
	for _, n := range []string{"podman", "docker"} {
		if p, err := exec.LookPath(n); err == nil {
			return p
		}
	}
	testenv.SkipOrFail(t, "", "neither podman nor docker is installed")
	return ""
}

func itRun(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := itRunErr(name, args...)
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return out
}

func itRunErr(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var buf bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &buf, &buf
	err := cmd.Run()
	return buf.String(), err
}

type sidecar struct {
	engine, name string
	port         string
	key, hosts   string
	root         string // source root on the host
}

func newSidecar(t *testing.T) *sidecar {
	t.Helper()
	for _, bin := range []string{"rsync", "ssh"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("%s is not installed on the host", bin)
		}
	}
	engine := engineCLI(t)
	buildOnce.Do(func() {
		out, err := itRunErr(engine, "build", "-t", itImage, "-f", "../../deploy/images/sync-sshd/Containerfile", "../../deploy/images/sync-sshd")
		if err != nil {
			buildErr = fmt.Errorf("build image: %w\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}

	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	id := hex.EncodeToString(rnd[:])
	s := &sidecar{engine: engine, name: "synha-it-" + id}
	vol, keysVol := s.name+"-data", s.name+"-keys"

	dir := t.TempDir()
	s.key = filepath.Join(dir, "id")
	pub, err := GenerateKeyPair(s.key)
	must(t, err)
	auth := filepath.Join(dir, "authorized_keys")
	must(t, os.WriteFile(auth, []byte(AuthorizedKeyEntry(pub, "/data")+"\n"), 0o644))

	itRun(t, engine, "volume", "create", vol)
	itRun(t, engine, "volume", "create", keysVol)
	t.Cleanup(func() {
		// kill, then rm: docker rm has no -t, and podman rm -f would wait its stop timeout.
		_, _ = itRunErr(engine, "kill", s.name)
		_, _ = itRunErr(engine, "rm", "-f", s.name)
		_, _ = itRunErr(engine, "volume", "rm", "-f", vol)
		_, _ = itRunErr(engine, "volume", "rm", "-f", keysVol)
	})
	itRun(t, engine, "run", "-d", "--name", s.name,
		"-p", "127.0.0.1::2222",
		"-v", vol+":/data",
		"-v", keysVol+":/etc/synha-sshd",
		"-v", auth+":/etc/synha-sshd/authorized_keys:ro,z",
		itImage)

	hp := strings.TrimSpace(itRun(t, engine, "port", s.name, "2222/tcp"))
	hp = strings.Split(hp, "\n")[0]
	_, s.port, err = net.SplitHostPort(hp)
	if err != nil {
		t.Fatalf("parse port %q: %v", hp, err)
	}
	s.waitForSSH(t)
	// The destination's own sentinel, as synha join creates it.
	s.exec(t, "touch", "/data/"+SentinelName)
	// The lock file and marker the agent writes while its node takes pushes
	// (design D40): the forced command refuses every push without them.
	s.allowPushes(t)

	hostKey := strings.Fields(itRun(t, engine, "exec", s.name, "cat", "/etc/synha-sshd/ssh_host_ed25519_key.pub"))
	s.hosts = filepath.Join(dir, "known_hosts")
	must(t, os.WriteFile(s.hosts, []byte(fmt.Sprintf("[127.0.0.1]:%s %s %s\n", s.port, hostKey[0], hostKey[1])), 0o600))

	s.root = t.TempDir()
	must(t, EnsureSentinel(s.root))
	return s
}

// waitForSSH polls until the published port yields an SSH banner.
func (s *sidecar) waitForSSH(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", "127.0.0.1:"+s.port, time.Second)
		if err == nil {
			_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
			b := make([]byte, 4)
			n, _ := c.Read(b)
			_ = c.Close()
			if string(b[:n]) == "SSH-" {
				return
			}
		}
		if time.Now().After(deadline) {
			logs, _ := itRunErr(s.engine, "logs", s.name)
			t.Fatalf("sshd not ready: %v\n%s", err, logs)
		}
		time.Sleep(100 * time.Millisecond) // polling a socket, not synchronising
	}
}

func (s *sidecar) syncer(t *testing.T, maxDelete int) *Syncer {
	t.Helper()
	r := s.root
	sy, err := New(Options{
		Root: r,
		ConfigPaths: []string{
			filepath.Join(r, "signing.key"),
			filepath.Join(r, "homeserver.yaml"),
			filepath.Join(r, "appservices"),
		},
		MediaPath:      filepath.Join(r, "media_store"),
		Target:         "127.0.0.1:" + s.port,
		KeyFile:        s.key,
		KnownHostsFile: s.hosts,
		MaxDelete:      maxDelete,
	})
	must(t, err)
	return sy
}

// seed writes the configuration files and an empty media store.
func (s *sidecar) seed(t *testing.T) {
	t.Helper()
	write(t, filepath.Join(s.root, "signing.key"), "key-material", 0o600)
	write(t, filepath.Join(s.root, "homeserver.yaml"), "server_name: x\n", 0o640)
	write(t, filepath.Join(s.root, "appservices", "bridge.yaml"), "id: bridge\n", 0o644)
	must(t, os.MkdirAll(filepath.Join(s.root, "media_store"), 0o755))
}

func write(t *testing.T, path, content string, mode os.FileMode) {
	t.Helper()
	must(t, os.MkdirAll(filepath.Dir(path), 0o755))
	must(t, os.WriteFile(path, []byte(content), mode))
	must(t, os.Chmod(path, mode))
}

// allowPushes writes the receive lock and marker into the sidecar's
// /etc/synha-sshd as the agent's OpenReceive does.
func (s *sidecar) allowPushes(t *testing.T) {
	t.Helper()
	m, err := json.Marshal(Receive{Accept: true, Node: "integration-test", Epoch: 1, Since: time.Now().UTC(), Nonce: s.name})
	must(t, err)
	d := "/etc/synha-sshd/"
	s.exec(t, "sh", "-c", "touch "+d+ReceiveLock+" && printf '%s' '"+string(m)+"' > "+d+ReceiveMarker+".tmp && mv "+
		d+ReceiveMarker+".tmp "+d+ReceiveMarker)
}

func (s *sidecar) exec(t *testing.T, args ...string) string {
	t.Helper()
	return itRun(t, s.engine, append([]string{"exec", s.name}, args...)...)
}

// files lists the regular files under the destination root, sorted.
func (s *sidecar) files(t *testing.T) []string {
	t.Helper()
	out := strings.TrimSpace(s.exec(t, "sh", "-c", "cd /data && find . -type f | sort"))
	if out == "" {
		return nil
	}
	return strings.Split(out, "\n")
}

func (s *sidecar) exists(t *testing.T, path string) bool {
	t.Helper()
	_, err := itRunErr(s.engine, "exec", s.name, "test", "-e", path)
	return err == nil
}

func (s *sidecar) sshArgs() []string {
	return []string{"-i", s.key, "-p", s.port,
		"-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + s.hosts, "-o", "ConnectTimeout=10"}
}

func TestIntegrationSyncsFilesWithContentAndMode(t *testing.T) {
	s := newSidecar(t)
	s.seed(t)
	write(t, filepath.Join(s.root, "media_store", "a.bin"), "alpha", 0o644)
	write(t, filepath.Join(s.root, "media_store", "local", "ab", "cd", "file.bin"), "nested content", 0o640)
	write(t, filepath.Join(s.root, "media_store", "private.bin"), "secret", 0o600)

	must(t, s.syncer(t, 10).Cycle(context.Background()))

	want := map[string]struct {
		content string
		mode    string
	}{
		"/data/signing.key":                      {"key-material", "600"},
		"/data/homeserver.yaml":                  {"server_name: x\n", "640"},
		"/data/appservices/bridge.yaml":          {"id: bridge\n", "644"},
		"/data/media_store/a.bin":                {"alpha", "644"},
		"/data/media_store/local/ab/cd/file.bin": {"nested content", "640"},
		"/data/media_store/private.bin":          {"secret", "600"},
	}
	for path, w := range want {
		if got := s.exec(t, "cat", path); got != w.content {
			t.Errorf("%s content = %q, want %q", path, got, w.content)
		}
		if got := strings.TrimSpace(s.exec(t, "stat", "-c", "%a", path)); got != w.mode {
			t.Errorf("%s mode = %s, want %s", path, got, w.mode)
		}
	}
	if got := s.exec(t, "cat", "/data/.synha-root"); got != "" {
		t.Errorf("the source sentinel overwrote the standby's: %q", got)
	}
}

func TestIntegrationNewAndDeletedFilesPropagate(t *testing.T) {
	s := newSidecar(t)
	s.seed(t)
	write(t, filepath.Join(s.root, "media_store", "one.bin"), "1", 0o644)
	write(t, filepath.Join(s.root, "media_store", "two.bin"), "2", 0o644)
	sy := s.syncer(t, 10)
	ctx := context.Background()
	must(t, sy.Cycle(ctx))

	write(t, filepath.Join(s.root, "media_store", "three.bin"), "3", 0o644)
	must(t, os.Remove(filepath.Join(s.root, "media_store", "one.bin")))
	must(t, os.Remove(filepath.Join(s.root, "appservices", "bridge.yaml")))
	must(t, sy.Cycle(ctx))

	if got := s.exec(t, "cat", "/data/media_store/three.bin"); got != "3" {
		t.Errorf("new file content = %q", got)
	}
	if s.exists(t, "/data/media_store/one.bin") {
		t.Error("deleted media file still on the standby")
	}
	if s.exists(t, "/data/appservices/bridge.yaml") {
		t.Error("deleted config file still on the standby")
	}
	if !s.exists(t, "/data/media_store/two.bin") {
		t.Error("untouched file went missing")
	}
	st := sy.Status()
	if st.LastError != "" || st.LastMediaSuccess.IsZero() || st.LastConfigSuccess.IsZero() {
		t.Errorf("status = %+v", st)
	}
}

func TestIntegrationTooManyDeletionsDeleteNothing(t *testing.T) {
	s := newSidecar(t)
	s.seed(t)
	for i := range 10 {
		write(t, filepath.Join(s.root, "media_store", "f"+strconv.Itoa(i)+".bin"), "x", 0o644)
	}
	sy := s.syncer(t, 3)
	must(t, sy.Cycle(context.Background()))
	before := s.files(t)

	for i := range 6 { // more than the limit of 3
		must(t, os.Remove(filepath.Join(s.root, "media_store", "f"+strconv.Itoa(i)+".bin")))
	}
	err := sy.Cycle(context.Background())
	if !errors.Is(err, ErrMaxDelete) {
		t.Fatalf("err = %v, want ErrMaxDelete", err)
	}
	if after := s.files(t); strings.Join(after, "\n") != strings.Join(before, "\n") {
		t.Fatalf("destination changed:\nbefore %v\nafter  %v", before, after)
	}
	if sy.Status().LastError == "" {
		t.Error("status has no error")
	}

	// Within the limit, deletions go through.
	for i := 6; i < 8; i++ {
		must(t, os.Remove(filepath.Join(s.root, "media_store", "f"+strconv.Itoa(i)+".bin")))
	}
	// 8 deletions pending in total relative to the standby; raise the limit.
	must(t, s.syncer(t, 8).Cycle(context.Background()))
	if n := len(s.files(t)); n != len(before)-8 {
		t.Fatalf("after allowed deletion: %d files, want %d", n, len(before)-8)
	}
}

func TestIntegrationMissingSentinelLeavesDestinationUntouched(t *testing.T) {
	s := newSidecar(t)
	s.seed(t)
	write(t, filepath.Join(s.root, "media_store", "keep.bin"), "keep", 0o644)
	sy := s.syncer(t, 100)
	must(t, sy.Cycle(context.Background()))
	before := s.files(t)

	// An unmounted volume: sentinel gone and the media store empty.
	must(t, os.Remove(filepath.Join(s.root, SentinelName)))
	must(t, os.Remove(filepath.Join(s.root, "media_store", "keep.bin")))
	err := sy.Cycle(context.Background())
	if !errors.Is(err, ErrNoSentinel) {
		t.Fatalf("err = %v, want ErrNoSentinel", err)
	}
	if after := s.files(t); strings.Join(after, "\n") != strings.Join(before, "\n") {
		t.Fatalf("destination changed:\nbefore %v\nafter  %v", before, after)
	}
}

func TestIntegrationMissingDestinationSentinelRefusesWrites(t *testing.T) {
	s := newSidecar(t)
	s.seed(t)
	must(t, s.syncer(t, 10).Cycle(context.Background())) // works with the sentinel

	// An unmounted destination volume: the sentinel is gone, as is all data.
	s.exec(t, "sh", "-c", "rm -rf /data/* /data/.[!.]*")
	if got := s.files(t); len(got) != 0 {
		t.Fatalf("destination not empty: %v", got)
	}
	err := s.syncer(t, 10).Cycle(context.Background())
	if err == nil {
		t.Fatal("sync succeeded without the destination sentinel")
	}
	if !strings.Contains(err.Error(), ".synha-root") {
		t.Errorf("error does not explain the refusal: %v", err)
	}
	if got := s.files(t); len(got) != 0 {
		t.Fatalf("files written to the unmounted destination: %v", got)
	}
}

// TestIntegrationPushNeedsTheReceiveMarker: without the marker the agent
// writes while its node may take pushes (design D40), the forced command
// refuses the push and the destination stays as it was.
func TestIntegrationPushNeedsTheReceiveMarker(t *testing.T) {
	s := newSidecar(t)
	s.seed(t)
	s.exec(t, "rm", "-f", "/etc/synha-sshd/"+ReceiveMarker)
	before := s.files(t)
	err := s.syncer(t, 10).Cycle(context.Background())
	if err == nil || !strings.Contains(err.Error(), "design D40") {
		t.Fatalf("a push without the receive marker: %v; want a refusal that names design D40", err)
	}
	if got := s.files(t); strings.Join(got, " ") != strings.Join(before, " ") {
		t.Fatalf("the refused push changed the destination: %v, before %v", got, before)
	}
}

func TestIntegrationKeyIsConfined(t *testing.T) {
	s := newSidecar(t)
	s.seed(t)
	must(t, s.syncer(t, 10).Cycle(context.Background())) // proves the key works at all

	ssh := func(remote ...string) (string, error) {
		args := append(s.sshArgs(), "root@127.0.0.1")
		return itRunErr("ssh", append(args, remote...)...)
	}
	if out, err := ssh("id"); err == nil || strings.Contains(out, "uid=") {
		t.Errorf("ssh id: err=%v out=%q; the key ran a command", err, out)
	}
	if out, err := ssh("touch", "/data/pwned"); err == nil || s.exists(t, "/data/pwned") {
		t.Errorf("ssh touch: err=%v out=%q", err, out)
	}
	if out, err := ssh(); err == nil || strings.Contains(out, "uid=") {
		t.Errorf("ssh without command: err=%v out=%q; the key got a shell", err, out)
	}

	marker := filepath.Join(t.TempDir(), "escape-marker")
	must(t, os.WriteFile(marker, []byte("x"), 0o644))
	rsyncTo := func(dest string) (string, error) {
		return itRunErr("rsync", "-e", "ssh "+strings.Join(s.sshArgs(), " "), marker, "root@127.0.0.1:"+dest)
	}
	if out, err := rsyncTo("../escape-dotdot/"); err == nil {
		t.Errorf("rsync to ../ succeeded: %s", out)
	}
	_, _ = rsyncTo("/tmp/escape-abs/") // may land under /data or fail; it must not land in the real /tmp
	for _, p := range []string{"/escape-dotdot", "/tmp/escape-abs", "/tmp/escape-marker", "/escape-marker"} {
		if s.exists(t, p) {
			t.Errorf("%s exists outside the root", p)
		}
	}
	// The key is write-only: it cannot pull files back.
	if out, err := itRunErr("rsync", "-e", "ssh "+strings.Join(s.sshArgs(), " "),
		"root@127.0.0.1:signing.key", t.TempDir()+"/"); err == nil {
		t.Errorf("rsync pull succeeded: %s", out)
	}
}
