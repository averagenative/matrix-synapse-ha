//go:build integration

package patroni

import (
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

// TestIntegrationBootstrapGuard reproduces review finding C1 against real
// Patroni 4.1.5 and etcd, and shows the image's start guard holding:
//
//  1. A replica's data directory (a base backup with standby.signal), started
//     under Patroni with an empty etcd and without the guard, writes its own
//     system identifier into etcd and promotes itself. That is the second
//     primary of C1.
//  2. The same kind of replica started with the guard waits: nothing is
//     written to etcd and Patroni does not run. A designation for it does
//     not help, because a standby's data may not create the cluster.
//  3. The order the README prescribes works: the primary's node is designated
//     with its system identifier, its Patroni adopts the data and takes the
//     lock, and the waiting replica then starts by itself and streams. The
//     primary's leftover synchronous_standby_names from manual mode (C9) is
//     removed, so writes do not hang.
//
// It builds the image and runs one etcd, one plain Postgres to prepare the
// data, and at most two Patroni containers at a time, and removes all of them
// with their volumes.
func TestIntegrationBootstrapGuard(t *testing.T) {
	bin := "podman"
	if os.Getenv("SYNHA_TEST_ENGINE") == "docker" {
		bin = "docker"
	}
	path, err := exec.LookPath(bin)
	if err != nil {
		testenv.SkipOrFail(t, bin, "%s not on PATH", bin)
	}
	e := &engine{t: t, bin: path}

	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	prefix := "synha-guard-test-" + hex.EncodeToString(rnd[:])
	image := "localhost/" + prefix + ":test"
	network := prefix + "-net"
	etcdName, prepName := prefix+"-etcd", prefix+"-prep"
	reproName, guardName, primaryName := prefix+"-repro", prefix+"-guard", prefix+"-primary"
	volPrimary, volRepro, volGuard := prefix+"-primary", prefix+"-repro", prefix+"-guard"
	containers := []string{guardName, primaryName, reproName, prepName, etcdName}

	t.Cleanup(func() {
		for _, c := range containers {
			if t.Failed() {
				if out, _ := e.run(30*time.Second, "logs", "--tail", "60", c); out != "" {
					t.Logf("---- last 60 lines of %s ----\n%s", c, out)
				}
			}
		}
		for _, c := range containers {
			// kill, then rm: docker rm has no -t, and podman rm -f would wait its stop timeout.
			_, _ = e.run(30*time.Second, "kill", c)
			_, _ = e.run(60*time.Second, "rm", "-f", "-v", c)
		}
		for _, v := range []string{volPrimary, volRepro, volGuard} {
			_, _ = e.run(30*time.Second, "volume", "rm", "-f", v)
		}
		_, _ = e.run(30*time.Second, "network", "rm", "-f", network)
		_, _ = e.run(60*time.Second, "rmi", "-f", image)
	})

	ctxDir, err := filepath.Abs("../../deploy/images/postgres-patroni")
	if err != nil {
		t.Fatal(err)
	}
	e.must(8*time.Minute, "build", "-f", filepath.Join(ctxDir, "Containerfile"),
		"--build-arg", "BASE_IMAGE="+testBaseImage, "-t", image, ctxDir)
	e.must(time.Minute, "network", "create", network)
	for _, v := range []string{volPrimary, volRepro, volGuard} {
		e.must(time.Minute, "volume", "create", v)
	}

	// --- the data: a primary and two base backups of it -------------------------
	e.must(2*time.Minute, "run", "-d", "--name", prepName, "--network", network, "--pids-limit", "512",
		"-e", "POSTGRES_PASSWORD=prep", "-e", "POSTGRES_USER=postgres",
		"-v", volPrimary+":/var/lib/postgresql/data", "-v", volRepro+":/b1", "-v", volGuard+":/b2", testBaseImage)
	waitFor(t, "the preparation Postgres to finish initdb", 3*time.Minute, func() (bool, string) {
		logs, _ := e.run(30*time.Second, "logs", prepName)
		if !strings.Contains(logs, "init process complete") {
			return false, "initdb running"
		}
		out, err := e.run(30*time.Second, "exec", prepName, "psql", "-U", "postgres", "-Atc", "SELECT 1")
		return err == nil && out == "1", out
	})
	psql := func(sql string) string {
		t.Helper()
		return e.must(time.Minute, "exec", prepName, "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-Atc", sql)
	}
	psql(`CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'repl-pw'`)
	psql(`CREATE ROLE rewinder WITH LOGIN PASSWORD 'rew-pw'`)
	for _, fn := range []string{"pg_ls_dir(text, boolean, boolean)", "pg_stat_file(text, boolean)",
		"pg_read_binary_file(text)", "pg_read_binary_file(text, bigint, bigint, boolean)"} {
		psql("GRANT EXECUTE ON FUNCTION pg_catalog." + fn + " TO rewinder")
	}
	psql(`CREATE TABLE before_migration (x int); INSERT INTO before_migration VALUES (1)`)
	// What manual mode leaves behind with replication.synchronous: true.
	psql(`ALTER SYSTEM SET synchronous_standby_names = '"synha_n2"'`)
	sysid := psql(`SELECT system_identifier FROM pg_control_system()`)
	if len(sysid) < 10 {
		t.Fatalf("system identifier %q", sysid)
	}
	for _, dir := range []string{"/b1", "/b2"} {
		e.must(time.Minute, "exec", prepName, "sh", "-c", "chown postgres:postgres "+dir+" && chmod 0700 "+dir)
		e.must(3*time.Minute, "exec", "-u", "postgres", prepName, "pg_basebackup", "-U", "postgres", "-D", dir, "-R", "-X", "stream")
		e.must(time.Minute, "exec", prepName, "test", "-f", dir+"/standby.signal")
	}
	e.must(2*time.Minute, "stop", "-t", "60", prepName)
	e.must(time.Minute, "rm", "-f", "-v", prepName)

	// --- etcd ------------------------------------------------------------------------
	e.must(2*time.Minute, "run", "-d", "--name", etcdName, "--network", network, "--network-alias", "etcd",
		"--pids-limit", "512", "-p", "127.0.0.1::2379", testEtcdImage, "/usr/local/bin/etcd",
		"--name", "etcd0", "--data-dir", "/tmp/etcd-data",
		"--listen-client-urls", "http://0.0.0.0:2379", "--advertise-client-urls", "http://etcd:2379")
	etcdPort := strings.Fields(strings.ReplaceAll(e.must(30*time.Second, "port", etcdName, "2379/tcp"), "\n", " "))[0]
	kv := etcdgw.New([]string{"http://" + etcdPort}, nil, 5*time.Second)
	ctx := context.Background()
	waitFor(t, "etcd to answer", time.Minute, func() (bool, string) {
		_, _, _, err := kv.Get(ctx, "/probe")
		return err == nil, fmt.Sprint(err)
	})
	key := func(k string) (string, bool) {
		t.Helper()
		v, _, found, err := kv.Get(ctx, k)
		if err != nil {
			t.Fatalf("read %s: %v", k, err)
		}
		return string(v), found
	}
	designate := func(scope, node, mode, sys string) {
		t.Helper()
		b, _ := json.Marshal(map[string]any{"node": node, "mode": mode, "sysid": sys,
			"expires_unix": time.Now().Add(time.Hour).Unix(), "by": "test"})
		if err := kv.Put(ctx, "/synha/"+scope+"/bootstrap", b); err != nil {
			t.Fatal(err)
		}
	}

	cfgFor := func(scope, name string) Config {
		return Config{
			Scope: scope, Name: name, DataDir: "/var/lib/postgresql/data",
			RESTListen: "0.0.0.0:8008", RESTConnect: name + ":8008",
			RESTUsername: "synha", RESTPassword: "rest-pw",
			PGListen: "0.0.0.0:5432", PGConnect: name + ":5432",
			EtcdHosts:       []string{"etcd:2379"},
			Superuser:       "postgres",
			ReplicationUser: "replicator", ReplicationPassword: "repl-pw",
			RewindUser: "rewinder", RewindPassword: "rew-pw",
			ExtraHBA: []string{"host all all all scram-sha-256"},
			TTL:      20, LoopWait: 5, RetryTimeout: 5,
		}
	}
	noGuard := filepath.Join(t.TempDir(), "noguard.py")
	if err := os.WriteFile(noGuard, []byte("import os, sys\nos.execvp(sys.argv[3], sys.argv[3:])\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	start := func(container, scope, member, volume string, guard bool) *Client {
		t.Helper()
		yml, err := Render(cfgFor(scope, member))
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "patroni.yml"), yml, 0o600); err != nil {
			t.Fatal(err)
		}
		args := []string{"run", "-d", "--name", container, "--network", network, "--network-alias", member,
			"--hostname", member, "--pids-limit", "512",
			"-v", dir + ":/etc/patroni:ro,Z", "-v", volume + ":/var/lib/postgresql/data",
			"-p", "127.0.0.1::8008", "--restart", "no"}
		if !guard {
			args = append(args, "-v", noGuard+":/usr/local/lib/synha/guard.py:ro,Z")
		}
		e.must(2*time.Minute, append(args, image)...)
		hp := strings.Fields(strings.ReplaceAll(e.must(30*time.Second, "port", container, "8008/tcp"), "\n", " "))[0]
		return &Client{BaseURL: "http://" + hp, Username: "synha", Password: "rest-pw"}
	}

	// --- 1. without the guard, the replica promotes itself (C1) ----------------------
	// Not fatal: if this does not reproduce, the premise of C1 is wrong and
	// that is reported, but the guard is still tested below.
	repro := start(reproName, "c1-repro", "n2", volRepro, false)
	reproStart, reproduced, last := time.Now(), false, ""
	for deadline := time.Now().Add(3 * time.Minute); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		st, err := repro.Status(ctx)
		if err != nil {
			last = err.Error()
			continue
		}
		lock, err := repro.HoldsLeaderLock(ctx)
		if err != nil {
			last = err.Error()
			continue
		}
		if st.IsPrimary() && lock {
			reproduced = true
			break
		}
		last = fmt.Sprintf("%+v lock=%v", st, lock)
	}
	if reproduced {
		if v, _ := key("/service/c1-repro/initialize"); v != sysid {
			t.Errorf("unguarded replica: initialize = %q, want %s", v, sysid)
		}
		t.Logf("C1 reproduced: without the guard a replica's data directory became the primary after %v",
			time.Since(reproStart).Round(time.Second))
	} else {
		out, _ := e.run(30*time.Second, "logs", "--tail", "40", reproName)
		t.Errorf("C1 NOT reproduced: the unguarded replica did not promote within 3 minutes (last: %s)\n%s", last, out)
	}
	// Stopped within 10 s, then removed: docker rm has no -t.
	e.must(2*time.Minute, "stop", "-t", "10", reproName)
	e.must(time.Minute, "rm", "-f", "-v", reproName)

	// --- 2. with the guard, a replica waits ---------------------------------------------
	_ = start(guardName, "c1-guard", "n2", volGuard, true)
	hold := func(what string, d time.Duration, wantLog string) {
		t.Helper()
		deadline := time.Now().Add(d)
		for time.Now().Before(deadline) {
			if _, found := key("/service/c1-guard/initialize"); found {
				t.Fatalf("%s: the guarded replica wrote the initialize key", what)
			}
			if _, found := key("/service/c1-guard/leader"); found {
				t.Fatalf("%s: the guarded replica took the leader lock", what)
			}
			time.Sleep(2 * time.Second)
		}
		logs, _ := e.run(30*time.Second, "logs", guardName)
		if !strings.Contains(logs, "synha-guard: Patroni not started") || !strings.Contains(logs, wantLog) {
			t.Fatalf("%s: the guard's log does not explain the wait (want %q):\n%s", what, wantLog, logs)
		}
		if strings.Contains(logs, "starting Patroni") {
			t.Fatalf("%s: the guard started Patroni:\n%s", what, logs)
		}
		if running := e.must(30*time.Second, "inspect", "-f", "{{.State.Running}}", guardName); running != "true" {
			t.Fatalf("%s: the guarded container is not running (it should wait, not exit)", what)
		}
	}
	hold("no designation", 45*time.Second, "no node is designated")
	designate("c1-guard", "n2", "adopt", sysid)
	hold("designated standby", 20*time.Second, "standby.signal")

	// --- 3. the README's order: designate and start the primary --------------------
	designate("c1-guard", "n1", "adopt", sysid)
	primary := start(primaryName, "c1-guard", "n1", volPrimary, true)
	waitFor(t, "the designated primary to adopt its data and take the lock", 3*time.Minute, func() (bool, string) {
		st, err := primary.Status(ctx)
		if err != nil {
			return false, err.Error()
		}
		lock, err := primary.HoldsLeaderLock(ctx)
		if err != nil {
			return false, err.Error()
		}
		return st.IsPrimary() && st.State == "running" && lock, fmt.Sprintf("%+v lock=%v", st, lock)
	})
	if v, _ := key("/service/c1-guard/initialize"); v != sysid {
		t.Fatalf("initialize = %q, want the primary's system identifier %s", v, sysid)
	}
	// C9: the leftover synchronous_standby_names is gone, so a write commits.
	if got := e.must(time.Minute, "exec", primaryName, "psql", "-U", "postgres", "-Atc", "SHOW synchronous_standby_names"); got != "" {
		t.Errorf("synchronous_standby_names on the adopted primary = %q, want empty", got)
	}
	e.must(time.Minute, "exec", primaryName, "timeout", "30", "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-Atc",
		"INSERT INTO before_migration VALUES (2)")
	waitFor(t, "the waiting replica to start by itself and stream", 3*time.Minute, func() (bool, string) {
		cl, err := primary.Cluster(ctx)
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
	logs, _ := e.run(30*time.Second, "logs", guardName)
	if !strings.Contains(logs, "starting Patroni: etcd holds cluster "+sysid) {
		t.Errorf("the replica's guard did not log why it started:\n%s", logs)
	}
	// Streaming is the primary's view of the walreceiver; the replica may not
	// have replayed the row yet. CI run 51414724623 (podman) read the count while
	// the replica was following the new timeline ("End of WAL reached on
	// timeline 1 at 0/40000A0", "waiting for WAL to become available at
	// 0/40000B8") and got 1. The row has to arrive, so wait for it.
	waitFor(t, "the row written on the primary to reach the replica", 2*time.Minute, func() (bool, string) {
		got, err := e.run(time.Minute, "exec", guardName, "psql", "-U", "postgres", "-Atc", "SELECT count(*) FROM before_migration")
		return strings.TrimSpace(got) == "2", fmt.Sprintf("rows on the replica = %q (err %v)", strings.TrimSpace(got), err)
	})
}
