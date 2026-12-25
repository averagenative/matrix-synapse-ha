//go:build integration

package patroni

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/averagenative/matrix-synapse-ha/internal/testenv"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

const testEtcdImage = "quay.io/coreos/etcd:v3.5.37"

// testBaseImage is the Postgres image the Patroni image is built from:
// SYNHA_TEST_PG_IMAGE (as in internal/postgres), else Postgres 17.
var testBaseImage = func() string {
	if v := os.Getenv("SYNHA_TEST_PG_IMAGE"); v != "" {
		return v
	}
	return "docker.io/library/postgres:17-alpine"
}()

// engine runs the container engine CLI. Only the CLI is used (never the engine API) so no exec
// helper processes are left behind.
type engine struct {
	t   *testing.T
	bin string
}

func (e *engine) run(timeout time.Duration, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, e.bin, args...)
	var buf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &buf, &buf
	err := cmd.Run()
	return strings.TrimSpace(buf.String()), err
}

func (e *engine) must(timeout time.Duration, args ...string) string {
	e.t.Helper()
	out, err := e.run(timeout, args...)
	if err != nil {
		e.t.Fatalf("%s %s: %v\n%s", e.bin, strings.Join(args, " "), err, out)
	}
	return out
}

// waitFor polls cond every two seconds until it returns true or the deadline passes. It never
// loops without a bound.
func waitFor(t *testing.T, what string, limit time.Duration, cond func() (bool, string)) time.Duration {
	t.Helper()
	start := time.Now()
	deadline := start.Add(limit)
	last := ""
	for {
		ok, state := cond()
		if ok {
			return time.Since(start)
		}
		last = state
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s; last state: %s", limit, what, last)
		}
		time.Sleep(2 * time.Second)
	}
}

func TestIntegrationPatroniFailover(t *testing.T) {
	bin := "podman"
	if os.Getenv("SYNHA_TEST_ENGINE") == "docker" {
		bin = "docker"
	}
	path, err := exec.LookPath(bin)
	if err != nil {
		path, err = exec.LookPath("podman")
		if err != nil {
			testenv.SkipOrFail(t, "", "no container engine (podman or docker) on PATH")
		}
	}
	e := &engine{t: t, bin: path}

	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	prefix := "synha-patroni-test-" + hex.EncodeToString(rnd[:])
	image := "localhost/" + prefix + ":test"
	network := prefix + "-net"
	etcdName, n1Name, n2Name := prefix+"-etcd", prefix+"-n1", prefix+"-n2"
	vol1, vol2 := prefix+"-data1", prefix+"-data2"
	containers := []string{n2Name, n1Name, etcdName}

	t.Cleanup(func() {
		for _, c := range containers {
			if t.Failed() {
				out, _ := e.run(30*time.Second, "logs", "--tail", "60", c)
				if out != "" {
					t.Logf("---- last 60 lines of %s ----\n%s", c, out)
				}
			}
		}
		for _, c := range containers {
			// kill, then rm: docker rm has no -t, and podman rm -f would wait its stop timeout.
			_, _ = e.run(30*time.Second, "kill", c)
			_, _ = e.run(60*time.Second, "rm", "-f", "-v", c)
		}
		for _, v := range []string{vol1, vol2} {
			_, _ = e.run(30*time.Second, "volume", "rm", "-f", v)
		}
		_, _ = e.run(30*time.Second, "network", "rm", "-f", network)
		_, _ = e.run(60*time.Second, "rmi", "-f", image)
	})

	// Build the image from this repository.
	ctxDir, err := filepath.Abs("../../deploy/images/postgres-patroni")
	if err != nil {
		t.Fatal(err)
	}
	// Docker looks for a file named Dockerfile unless told otherwise.
	e.must(8*time.Minute, "build", "-f", filepath.Join(ctxDir, "Containerfile"),
		"--build-arg", "BASE_IMAGE="+testBaseImage, "-t", image, ctxDir)

	e.must(time.Minute, "network", "create", network)
	e.must(time.Minute, "volume", "create", vol1)
	e.must(time.Minute, "volume", "create", vol2)

	// One plain-HTTP etcd member, published so that the test can designate n1.
	e.must(2*time.Minute, "run", "-d", "--name", etcdName, "--network", network, "--network-alias", "etcd",
		"--pids-limit", "512", "-p", "127.0.0.1::2379", testEtcdImage, "/usr/local/bin/etcd",
		"--name", "etcd0", "--data-dir", "/tmp/etcd-data",
		"--listen-client-urls", "http://0.0.0.0:2379", "--advertise-client-urls", "http://etcd:2379")
	etcdPort := strings.Fields(strings.ReplaceAll(e.must(30*time.Second, "port", etcdName, "2379/tcp"), "\n", " "))[0]
	kv := etcdgw.New([]string{"http://" + etcdPort}, nil, 5*time.Second)
	waitFor(t, "etcd to answer", time.Minute, func() (bool, string) {
		_, _, _, err := kv.Get(context.Background(), "/probe")
		return err == nil, fmt.Sprint(err)
	})
	// The image's start guard runs Patroni on an empty etcd only on the node
	// designated to create the cluster: n1, as `synha auto bootstrap new`
	// designates it (guard_integration_test.go covers the guard itself).
	desig, _ := json.Marshal(map[string]any{"node": "n1", "mode": "new", "expires_unix": time.Now().Add(time.Hour).Unix(), "by": "test"})
	if err := kv.Put(context.Background(), "/synha/synha-test/bootstrap", desig); err != nil {
		t.Fatalf("designate n1: %v", err)
	}

	cfgFor := func(name string) Config {
		return Config{
			Scope: "synha-test", Name: name, DataDir: "/var/lib/postgresql/data",
			RESTListen: "0.0.0.0:8008", RESTConnect: name + ":8008",
			RESTUsername: "synha", RESTPassword: `rest*:#"pw`,
			PGListen: "0.0.0.0:5432", PGConnect: name + ":5432",
			EtcdHosts:       []string{"etcd:2379"},
			Superuser:       "postgres",
			ReplicationUser: "replicator", ReplicationPassword: `repl*:#"pw`,
			RewindUser: "rewinder", RewindPassword: `rew*:#"pw`,
			TTL: 20, LoopWait: 5, RetryTimeout: 5, MaximumLagOnFailover: 1048576,
		}
	}
	startNode := func(container, member, volume string) *Client {
		t.Helper()
		yml, err := Render(cfgFor(member))
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "patroni.yml"), yml, 0o600); err != nil {
			t.Fatal(err)
		}
		e.must(2*time.Minute, "run", "-d", "--name", container, "--network", network, "--network-alias", member,
			"--hostname", member, "--pids-limit", "512",
			"-v", dir+":/etc/patroni:ro,Z", "-v", volume+":/var/lib/postgresql/data",
			"-p", "127.0.0.1::8008", "--restart", "no", image)
		hostPort := e.must(30*time.Second, "port", container, "8008/tcp")
		// "127.0.0.1:41234" (podman may print several lines).
		hostPort = strings.Fields(strings.ReplaceAll(hostPort, "\n", " "))[0]
		return &Client{BaseURL: "http://" + hostPort, Username: "synha", Password: `rest*:#"pw`}
	}

	ctx := context.Background()

	// Node 1: empty volume, no cluster in etcd and the designation, so Patroni runs initdb and takes the leader lock.
	c1 := startNode(n1Name, "n1", vol1)
	d := waitFor(t, "n1 to be a running primary holding the leader lock", 3*time.Minute, func() (bool, string) {
		st, err := c1.Status(ctx)
		if err != nil {
			return false, err.Error()
		}
		lock, err := c1.HoldsLeaderLock(ctx)
		if err != nil {
			return false, err.Error()
		}
		return st.IsPrimary() && st.State == "running" && lock, fmt.Sprintf("%+v lock=%v", st, lock)
	})
	t.Logf("n1 became primary after %v", d.Round(time.Second))

	// Synapse needs UTF8 and C collation.
	got := e.must(time.Minute, "exec", n1Name, "psql", "-U", "postgres", "-Atc",
		"SELECT pg_encoding_to_char(encoding)||'|'||datcollate||'|'||datctype FROM pg_database WHERE datname='postgres'")
	if got != "UTF8|C|C" {
		t.Errorf("database encoding|collate|ctype = %q, want UTF8|C|C", got)
	}

	// Node 2: empty volume, joins as a replica via pg_basebackup.
	c2 := startNode(n2Name, "n2", vol2)
	d = waitFor(t, "n2 to stream as a replica", 3*time.Minute, func() (bool, string) {
		cl, err := c1.Cluster(ctx)
		if err != nil {
			return false, err.Error()
		}
		for _, m := range cl.Members {
			if m.Name == "n2" && m.Role == "replica" && m.State == "streaming" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("%+v", cl)
	})
	t.Logf("n2 streaming after %v", d.Round(time.Second))

	// Take node 1 away. SYNHA_TEST_KILL=1 uses SIGKILL (the leader key must expire: ~ttl);
	// the default is a graceful stop.
	start := time.Now()
	if os.Getenv("SYNHA_TEST_KILL") == "1" {
		e.must(time.Minute, "kill", n1Name)
	} else {
		e.must(2*time.Minute, "stop", "-t", "30", n1Name)
	}
	t.Logf("n1 stopped after %v", time.Since(start).Round(time.Second))
	waitFor(t, "n2 to hold the leader lock as primary", 2*time.Minute, func() (bool, string) {
		lock, err := c2.HoldsLeaderLock(ctx)
		if err != nil {
			return false, err.Error()
		}
		st, err := c2.Status(ctx)
		if err != nil {
			return false, err.Error()
		}
		return lock && st.IsPrimary(), fmt.Sprintf("%+v lock=%v", st, lock)
	})
	t.Logf("failover: n2 primary %v after n1 was stopped", time.Since(start).Round(time.Second))
}
