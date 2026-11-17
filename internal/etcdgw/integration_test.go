//go:build integration

package etcdgw

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

const etcdImage = "quay.io/coreos/etcd:v3.5.21"

// runEngine runs the container CLI with a bound on its runtime.
func runEngine(t *testing.T, engine string, timeout time.Duration, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, engine, args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func TestIntegrationEtcdGateway(t *testing.T) {
	engine := "podman"
	if os.Getenv("SYNHA_TEST_ENGINE") == "docker" {
		engine = "docker"
	}
	if _, err := exec.LookPath(engine); err != nil {
		t.Skipf("%s not found", engine)
	}

	name := fmt.Sprintf("synha-etcdgw-test-%d", time.Now().UnixNano()%1e9)
	t.Cleanup(func() {
		_, _ = runEngine(t, engine, 60*time.Second, "rm", "-f", name)
	})
	if out, err := runEngine(t, engine, 5*time.Minute, "run", "-d", "--name", name,
		"-p", "127.0.0.1::2379", etcdImage,
		"etcd", "--name", "n1", "--data-dir", "/tmp/etcd-data",
		"--listen-client-urls", "http://0.0.0.0:2379",
		"--advertise-client-urls", "http://127.0.0.1:2379"); err != nil {
		t.Fatalf("starting container: %v\n%s", err, out)
	}
	out, err := runEngine(t, engine, 30*time.Second, "port", name, "2379/tcp")
	if err != nil {
		t.Fatalf("looking up port: %v\n%s", err, out)
	}
	// The output is like "127.0.0.1:41234" (possibly several lines).
	addr := strings.Fields(strings.Split(out, "\n")[0])[0]
	endpoint := "http://" + addr

	c := New([]string{endpoint}, nil, 3*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Wait (bounded) until etcd answers a linearizable read.
	deadline := time.Now().Add(60 * time.Second)
	for {
		if _, _, _, err := c.Get(ctx, "probe"); err == nil {
			break
		} else if time.Now().After(deadline) {
			logs, _ := runEngine(t, engine, 30*time.Second, "logs", "--tail", "30", name)
			t.Fatalf("etcd not ready: %v\n%s", err, logs)
		}
		time.Sleep(500 * time.Millisecond)
	}

	const key = "/synha/test/leader"
	if _, _, found, err := c.Get(ctx, key); err != nil || found {
		t.Fatalf("Get on missing key: found=%v err=%v", found, err)
	}
	if ok, err := c.PutIfRevision(ctx, key, []byte("one"), 0); err != nil || !ok {
		t.Fatalf("create: ok=%v err=%v", ok, err)
	}
	v, rev1, found, err := c.Get(ctx, key)
	if err != nil || !found || string(v) != "one" || rev1 <= 0 {
		t.Fatalf("Get after create: %q rev=%d found=%v err=%v", v, rev1, found, err)
	}
	if ok, err := c.PutIfRevision(ctx, key, []byte("x"), 0); err != nil || ok {
		t.Fatalf("create over existing key: ok=%v err=%v", ok, err)
	}
	if ok, err := c.PutIfRevision(ctx, key, []byte("two\x00bin"), rev1); err != nil || !ok {
		t.Fatalf("update with right revision: ok=%v err=%v", ok, err)
	}
	if ok, err := c.PutIfRevision(ctx, key, []byte("three"), rev1); err != nil || ok {
		t.Fatalf("update with stale revision: ok=%v err=%v", ok, err)
	}
	v, rev2, found, err := c.Get(ctx, key)
	if err != nil || !found || string(v) != "two\x00bin" || rev2 <= rev1 {
		t.Fatalf("Get after update: %q rev=%d found=%v err=%v", v, rev2, found, err)
	}

	ms, err := c.Members(ctx)
	if err != nil || len(ms) != 1 {
		t.Fatalf("Members: %+v err=%v", ms, err)
	}
	if ms[0].Name != "n1" || ms[0].ID == "" || len(ms[0].ClientURLs) != 1 || len(ms[0].PeerURLs) != 1 {
		t.Errorf("member = %+v", ms[0])
	}

	st := c.Status(ctx)
	if len(st) != 1 || !st[0].Reachable {
		t.Fatalf("Status = %+v", st)
	}
	s := st[0]
	if !s.IsLeader || s.MemberID != ms[0].ID || s.LeaderID != s.MemberID || s.RaftTerm == 0 || !strings.HasPrefix(s.Version, "3.5.") {
		t.Errorf("status = %+v (member %+v)", s, ms[0])
	}
	if q := Summarise(st); q != (Quorum{Total: 1, Healthy: 1, HasQuorum: true, Tolerates: 0}) {
		t.Errorf("quorum = %+v", q)
	}
}
