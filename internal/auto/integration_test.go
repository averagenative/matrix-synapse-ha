//go:build integration

package auto

import (
	"context"
	"fmt"
	"github.com/averagenative/matrix-synapse-ha/internal/testenv"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

const (
	etcdImage    = "quay.io/coreos/etcd:v3.5.37"
	testPrefix   = "synha-auto-test-"
	etcdWaitFor  = 60 * time.Second
	engineCmdMax = 60 * time.Second
)

func engineRun(t *testing.T, args ...string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), engineCmdMax)
	defer cancel()
	out, err := exec.CommandContext(ctx, "podman", args...).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func enginePull(t *testing.T, image string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "podman", "pull", "-q", image).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

// TestIntegrationAutoEtcdCluster generates the cluster material for three
// members, starts three etcd containers with the generated environment files
// and certificates, and checks quorum, loss of one member, and that a client
// with a certificate from another CA is refused. It starts exactly three
// containers and one network, and removes them all.
func TestIntegrationAutoEtcdCluster(t *testing.T) {
	if _, err := exec.LookPath("podman"); err != nil {
		testenv.SkipOrFail(t, "podman", "podman not found")
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1e9)
	base := testPrefix + suffix
	netName := base + "-net"
	names := [3]string{base + "-e1", base + "-e2", base + "-e3"}

	// Members are addressed by container name: the containers resolve each
	// other through the network's DNS.
	cfgs := make([]config.Config, 3)
	for i, id := range []string{"home", "vps", "witness"} {
		c := testConfig(t, id)
		for j := range c.Auto.Members {
			c.Auto.Members[j].Address = names[j]
		}
		c.PrivateAddress = names[i]
		c.Postgres.AdvertiseAddress = net.JoinHostPort(names[i], "5432")
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
		cfgs[i] = c
	}
	now := time.Now()
	if err := Init(cfgs[0], now); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < 3; i++ {
		b, err := IssueBundle(cfgs[0], cfgs[i].NodeID, now)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Install(cfgs[i]); err != nil {
			t.Fatal(err)
		}
	}

	t.Cleanup(func() {
		for _, n := range names {
			_, _ = engineRun(t, "rm", "-f", "-t", "2", n)
		}
		_, _ = engineRun(t, "network", "rm", "-f", netName)
	})
	if out, err := engineRun(t, "network", "create", netName); err != nil {
		t.Fatalf("create network: %v\n%s", err, out)
	}

	// The image is pulled once, up front, so that a slow registry shows up
	// as its own failure and not as a container that did not start.
	if _, err := engineRun(t, "image", "exists", etcdImage); err != nil {
		if out, err := enginePull(t, etcdImage); err != nil {
			t.Fatalf("pull %s: %v\n%s", etcdImage, err, out)
		}
	}

	for i, c := range cfgs {
		d := c.Auto.Dir
		args := []string{"run", "-d", "--pull=never", "--name", names[i], "--network", netName,
			"--memory", "512m", "--pids-limit", "512",
			"--env-file", Path(d, FileEtcdEnv),
			"-p", "127.0.0.1::2379",
		}
		// The directory, as the compose files mount it.
		args = append(args, "-v", Path(d, DirEtcd)+":"+EtcdMount+":ro,z")
		args = append(args, etcdImage)
		if out, err := engineRun(t, args...); err != nil {
			t.Fatalf("start %s: %v\n%s", names[i], err, out)
		}
	}

	var endpoints []string
	for _, n := range names {
		out, err := engineRun(t, "port", n, "2379/tcp")
		if err != nil {
			t.Fatalf("port of %s: %v\n%s", n, err, out)
		}
		endpoints = append(endpoints, "https://"+strings.Fields(strings.Split(out, "\n")[0])[0])
	}

	rt, err := LoadRuntime(cfgs[0].Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	client := etcdgw.New(endpoints, rt.TLS, 2*time.Second)

	waitQuorum := func(what string, ok func(etcdgw.Quorum) bool) etcdgw.Quorum {
		t.Helper()
		deadline := time.Now().Add(etcdWaitFor)
		var q etcdgw.Quorum
		var st []etcdgw.EndpointStatus
		for time.Now().Before(deadline) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			st = client.Status(ctx)
			cancel()
			if q = etcdgw.Summarise(st); ok(q) {
				return q
			}
			time.Sleep(time.Second)
		}
		for _, n := range names {
			logs, _ := engineRun(t, "logs", "--tail", "15", n)
			t.Logf("%s logs:\n%s", n, logs)
		}
		t.Fatalf("%s: not reached within %s; last status %+v, quorum %+v", what, etcdWaitFor, st, q)
		return q
	}

	q := waitQuorum("three healthy members", func(q etcdgw.Quorum) bool { return q.Total == 3 && q.Healthy == 3 })
	if !q.HasQuorum || q.Tolerates != 1 {
		t.Fatalf("quorum with three members = %+v", q)
	}

	// Lose one member: quorum holds, with no tolerance left.
	if out, err := engineRun(t, "stop", "-t", "2", names[2]); err != nil {
		t.Fatalf("stop %s: %v\n%s", names[2], err, out)
	}
	q = waitQuorum("two healthy members", func(q etcdgw.Quorum) bool { return q.Healthy == 2 })
	if !q.HasQuorum || q.Tolerates != 0 {
		t.Fatalf("quorum with two members = %+v, want quorum with tolerance 0", q)
	}

	// A certificate from another CA is refused.
	other, err := pki.NewCA("other", now)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := other.Issue("intruder", []string{"127.0.0.1"}, now)
	if err != nil {
		t.Fatal(err)
	}
	ca, _ := os.ReadFile(filepath.Join(cfgs[0].Auto.Dir, FileCACert))
	bad, err := pki.TLSConfig(ca, leaf.CertPEM, leaf.KeyPEM) // trusts the right CA, presents the wrong certificate
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st := etcdgw.New(endpoints[:1], bad, 3*time.Second).Status(ctx)
	if len(st) != 1 || st[0].Reachable {
		t.Fatalf("a client with another CA's certificate was accepted: %+v", st)
	}
	t.Logf("client with another CA's certificate refused: %s", st[0].Err)
}
