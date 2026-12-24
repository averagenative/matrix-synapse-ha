//go:build integration

package postgres

// Integration tests against real Postgres containers.
//
//	go test -tags integration -count=1 -run Integration ./internal/postgres/
//
// SYNHA_TEST_ENGINE selects "docker" or "podman" (default: whichever is
// found). SYNHA_TEST_SOCKET overrides the socket. SYNHA_TEST_PG_IMAGE
// selects the Postgres image (default postgres:17-alpine). If no Podman
// socket is listening and the podman binary exists, the tests start a
// temporary `podman system service`.

import (
	"context"
	"fmt"
	"github.com/averagenative/matrix-synapse-ha/internal/testenv"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

const (
	pgDataDir  = "/var/lib/postgresql/data"
	replUser   = "synha_repl"
	replPass   = "repl pass'with\\odd"
	maxKeep    = "1GB"
	testDBName = "synapse"
)

func pgImage() string {
	if v := os.Getenv("SYNHA_TEST_PG_IMAGE"); v != "" {
		return v
	}
	return "docker.io/library/postgres:17-alpine"
}

// --- engine harness -----------------------------------------------------------

var shared struct {
	once sync.Once
	eng  *engine.Client
	cli  string
	err  error
	svc  *exec.Cmd
	dir  string
}

func TestMain(m *testing.M) {
	code := m.Run()
	if shared.svc != nil {
		_ = shared.svc.Process.Kill()
		_, _ = shared.svc.Process.Wait()
	}
	if shared.dir != "" {
		_ = os.RemoveAll(shared.dir)
	}
	os.Exit(code)
}

func discover() {
	want := os.Getenv("SYNHA_TEST_ENGINE")
	if want == "" {
		want = "auto"
	}
	ctx := context.Background()
	eng, err := engine.Discover(ctx, want, os.Getenv("SYNHA_TEST_SOCKET"))
	if err != nil && want != engine.KindDocker {
		if path, lookErr := exec.LookPath("podman"); lookErr == nil {
			dir, mkErr := os.MkdirTemp("", "sy")
			if mkErr != nil {
				shared.err = mkErr
				return
			}
			shared.dir = dir
			sock := filepath.Join(dir, "p.sock")
			svc := exec.Command(path, "system", "service", "--time=0", "unix://"+sock)
			svcLog := &testenv.Log{}
			svc.Stdout, svc.Stderr = svcLog, svcLog
			if startErr := svc.Start(); startErr != nil {
				shared.err = fmt.Errorf("start podman service: %w", startErr)
				return
			}
			shared.svc = svc
			err = testenv.Wait(testenv.ServiceBudget, svcLog, func() error {
				var derr error
				eng, derr = engine.Discover(ctx, engine.KindPodman, sock)
				return derr
			})
		}
	}
	if err != nil {
		shared.err = err
		return
	}
	shared.eng = eng
	shared.cli = eng.Info().Kind
	if _, err := exec.LookPath(shared.cli); err != nil {
		shared.err = fmt.Errorf("%s CLI not found, needed to create test containers", shared.cli)
	}
}

type harness struct {
	eng *engine.Client
	cli string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	shared.once.Do(discover)
	if shared.err != nil {
		testenv.SkipOrFail(t, "", "no container engine available: %v", shared.err)
	}
	return &harness{eng: shared.eng, cli: shared.cli}
}

func (h *harness) cmd(args ...string) *exec.Cmd {
	cmd := exec.Command(h.cli, args...)
	if h.cli == engine.KindPodman {
		cmd.Env = append(os.Environ(), "CONTAINER_HOST=unix://"+h.eng.Info().Socket)
	}
	return cmd
}

func (h *harness) run(t *testing.T, args ...string) string {
	t.Helper()
	out, err := h.cmd(args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", h.cli, strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

var seq atomic.Int64

// --- fixtures -----------------------------------------------------------------

type node struct {
	name string
	vol  string
	slot string
	mgr  *Manager
}

func (n *node) primary() Primary { return Primary{Host: n.name, Port: 5432} }

type pair struct {
	t    *testing.T
	h    *harness
	ctx  context.Context
	net  string
	a, b *node
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// newPair creates a network, a started and initialised primary (a) and a
// created but never started standby (b) with an empty data directory.
func newPair(t *testing.T) *pair {
	h := newHarness(t)
	ctx := ctxT(t)
	id := fmt.Sprintf("synhapg-%d-%d", os.Getpid(), seq.Add(1))
	p := &pair{t: t, h: h, ctx: ctx, net: id + "-net"}

	h.run(t, "network", "create", p.net)
	t.Cleanup(func() { _ = h.cmd("network", "rm", "-f", p.net).Run() })

	mk := func(suffix, slotID string) *node {
		n := &node{name: id + "-" + suffix, vol: id + "-" + suffix + "-data", slot: SlotName(slotID)}
		h.run(t, "volume", "create", n.vol)
		h.run(t, "create", "--name", n.name, "--network", p.net, "--restart", "no",
			"-e", "POSTGRES_PASSWORD=pw", "-e", "PGDATA="+pgDataDir,
			"-v", n.vol+":"+pgDataDir, pgImage())
		t.Cleanup(func() {
			_ = h.cmd("rm", "-f", "-t", "0", n.name).Run()
			_ = h.cmd("volume", "rm", "-f", n.vol).Run()
		})
		n.mgr = New(h.eng, Options{
			Ref: engine.Ref{Name: n.name}, DataDir: pgDataDir, Database: testDBName,
			Superuser: "postgres", ReplicationUser: replUser, ReplicationPassword: replPass,
			StopTimeout: 60 * time.Second,
		})
		return n
	}
	p.a = mk("a", "node-a")
	p.b = mk("b", "node-b")

	p.startFresh(p.a)
	p.sh(p.a, "psql", "-U", "postgres", "-c",
		"CREATE DATABASE "+testDBName+" ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")
	p.sql(p.a, "CREATE TABLE t (v text PRIMARY KEY)")
	return p
}

// sh runs a command in a node's running container through the CLI.
func (p *pair) sh(n *node, args ...string) string {
	p.t.Helper()
	return p.h.run(p.t, append([]string{"exec", n.name}, args...)...)
}

// startFresh starts a never-initialised container and waits until its
// initialisation script has finished and the real server is up. The
// entrypoint runs a temporary server without TCP, which must not be
// mistaken for the final one.
func (p *pair) startFresh(n *node) {
	p.t.Helper()
	p.h.run(p.t, "start", n.name)
	deadline := time.Now().Add(2 * time.Minute)
	for p.h.cmd("exec", n.name, "pg_isready", "-h", "127.0.0.1", "-U", "postgres").Run() != nil {
		if time.Now().After(deadline) {
			p.t.Fatalf("%s: Postgres did not come up:\n%s", n.name, p.h.run(p.t, "logs", n.name))
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err := n.mgr.WaitReady(p.ctx); err != nil {
		p.t.Fatal(err)
	}
}

func (p *pair) sql(n *node, sql string) string {
	p.t.Helper()
	out, err := n.mgr.queryDB(p.ctx, testDBName, sql)
	if err != nil {
		p.t.Fatalf("%s: %s: %v", n.name, sql, err)
	}
	return out
}

func (p *pair) insert(n *node, vals ...string) {
	p.t.Helper()
	for _, v := range vals {
		p.sql(n, "INSERT INTO t VALUES ("+quoteLiteral(v)+")")
	}
}

func (p *pair) rowsOf(n *node) string {
	p.t.Helper()
	return p.sql(n, "SELECT COALESCE(string_agg(v, ',' ORDER BY v), '') FROM t")
}

// eventually polls cond until it holds.
func (p *pair) eventually(what string, cond func() (bool, string)) {
	p.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var last string
	for {
		ok, info := cond()
		if ok {
			return
		}
		last = info
		if time.Now().After(deadline) {
			p.t.Fatalf("timed out waiting for %s: %s", what, last)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// converge waits for b to hold exactly the rows a holds.
func (p *pair) waitRows(n *node, want string) {
	p.t.Helper()
	p.eventually("rows "+want+" on "+n.name, func() (bool, string) {
		got, err := n.mgr.queryDB(p.ctx, testDBName, "SELECT COALESCE(string_agg(v, ',' ORDER BY v), '') FROM t")
		return err == nil && got == want, fmt.Sprintf("got %q, err %v", got, err)
	})
}

func (p *pair) checkOpts(n *node, slot string) CheckOptions {
	return CheckOptions{StandbySlot: slot, MaxSlotWALKeepSize: maxKeep}
}

// prepare makes the primary meet every prerequisite, restarting it once.
func (p *pair) prepare() {
	t := p.t
	t.Helper()
	opts := p.checkOpts(p.a, p.b.slot)
	pre, err := p.a.mgr.CheckPrereqs(p.ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	failed := names(pre.Failed())
	for _, want := range []string{"wal_log_hints or data checksums", "replication role",
		"host-based access for replication", "replication slot", "max_slot_wal_keep_size"} {
		if !strings.Contains(failed, want) {
			t.Errorf("fresh primary: %q not reported as failed; failed = %s", want, failed)
		}
	}
	if len(pre.Unfixable()) != 0 {
		t.Errorf("unfixable = %v", names(pre.Unfixable()))
	}
	restart, err := p.a.mgr.ApplyPrereqs(p.ctx, pre)
	if err != nil {
		t.Fatal(err)
	}
	if !restart {
		t.Error("ApplyPrereqs restart = false, want true")
	}
	if err := p.a.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.a.mgr.Start(p.ctx); err != nil {
		t.Fatal(err)
	}
	pre, err = p.a.mgr.CheckPrereqs(p.ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	if f := pre.Failed(); len(f) != 0 {
		t.Fatalf("after restart, still failing: %+v", f)
	}
}

func names(cs []Check) string {
	var out []string
	for _, c := range cs {
		out = append(out, c.Name)
	}
	return strings.Join(out, "; ")
}

// join builds b as a streaming replica of a.
func (p *pair) join() {
	t := p.t
	t.Helper()
	if err := p.a.mgr.EnsureSlot(p.ctx, p.b.slot); err != nil {
		t.Fatal(err)
	}
	if err := p.b.mgr.BaseBackup(p.ctx, p.a.primary(), p.b.slot, false); err != nil {
		t.Fatalf("BaseBackup: %v", err)
	}
	if err := p.b.mgr.Start(p.ctx); err != nil {
		t.Fatalf("start standby: %v\n%s", err, p.logs(p.b))
	}
	if err := p.b.mgr.WaitStreaming(p.ctx); err != nil {
		t.Fatal(err)
	}
}

// logs returns a container's logs, for failure messages.
func (p *pair) logs(n *node) string {
	out, _ := p.h.cmd("logs", "--tail", "40", n.name).CombinedOutput()
	return string(out)
}

func (p *pair) mustStream(n *node) {
	p.t.Helper()
	if err := n.mgr.WaitStreaming(p.ctx); err != nil {
		p.t.Fatalf("%s: %v", n.name, err)
	}
}

// --- scenarios ----------------------------------------------------------------

func TestIntegrationPrereqs(t *testing.T) {
	p := newPair(t)
	p.prepare()

	// Running prepare twice is idempotent.
	pre, _ := p.a.mgr.CheckPrereqs(p.ctx, p.checkOpts(p.a, p.b.slot))
	restart, err := p.a.mgr.ApplyPrereqs(p.ctx, pre)
	if err != nil || restart {
		t.Errorf("second ApplyPrereqs: restart=%v err=%v", restart, err)
	}
}

func TestIntegrationWrongCollation(t *testing.T) {
	p := newPair(t)
	p.sh(p.a, "psql", "-U", "postgres", "-c",
		"CREATE DATABASE badsyn ENCODING 'UTF8' LC_COLLATE 'en_US.utf8' LC_CTYPE 'en_US.utf8' TEMPLATE template0")
	bad := New(p.h.eng, Options{
		Ref: engine.Ref{Name: p.a.name}, DataDir: pgDataDir, Database: "badsyn",
		Superuser: "postgres", ReplicationUser: replUser, ReplicationPassword: replPass,
	})
	pre, err := bad.CheckPrereqs(p.ctx, CheckOptions{})
	if err != nil {
		t.Fatal(err)
	}
	un := pre.Unfixable()
	if len(un) != 1 || !strings.Contains(un[0].Name, "collation") {
		t.Fatalf("unfixable = %+v", un)
	}

	missing := New(p.h.eng, Options{
		Ref: engine.Ref{Name: p.a.name}, DataDir: pgDataDir, Database: "nosuchdb",
		Superuser: "postgres", ReplicationUser: replUser, ReplicationPassword: replPass,
	})
	pre, err = missing.CheckPrereqs(p.ctx, CheckOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(pre.Unfixable()) != 1 {
		t.Errorf("missing database: unfixable = %+v", pre.Unfixable())
	}
}

func TestIntegrationJoin(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.insert(p.a, "before")

	// An empty data directory is a precondition of the fixture.
	if empty, err := p.b.mgr.DataDirEmpty(p.ctx); err != nil || !empty {
		t.Fatalf("standby data dir empty = %v, %v", empty, err)
	}
	p.join()

	if in, err := p.b.mgr.InRecovery(p.ctx); err != nil || !in {
		t.Fatalf("standby InRecovery = %v, %v", in, err)
	}
	if w, _ := p.b.mgr.Writable(p.ctx); w {
		t.Error("standby reports writable")
	}
	p.waitRows(p.b, "before")
	p.insert(p.a, "after")
	p.waitRows(p.b, "after,before")

	var st Status
	p.eventually("replica listed on primary", func() (bool, string) {
		var err error
		st, err = p.a.mgr.Status(p.ctx)
		if err != nil {
			return false, err.Error()
		}
		r, ok := st.Replica(p.b.slot)
		return ok && r.State == "streaming", fmt.Sprintf("%+v", st.Replicas)
	})
	if w := st.Warnings(p.b.slot); len(w) != 0 {
		t.Errorf("warnings on a healthy pair: %v", w)
	}
	if st.InRecovery || st.SynchronousNames != "" || st.Timeline < 1 || st.CurrentLSN == 0 {
		t.Errorf("primary status = %+v", st)
	}
	rst, err := p.b.mgr.Status(p.ctx)
	if err != nil || !rst.InRecovery || !rst.Streaming || rst.ReplayLSN == 0 {
		t.Errorf("replica status = %+v, %v", rst, err)
	}
}

func TestIntegrationBaseBackupRefusesNonEmpty(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.join()
	p.insert(p.a, "x")
	p.waitRows(p.b, "x")
	if err := p.b.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}

	err := p.b.mgr.BaseBackup(p.ctx, p.a.primary(), p.b.slot, false)
	if err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Fatalf("BaseBackup without overwrite: %v", err)
	}
	// Untouched: it still starts and streams, with its data.
	if err := p.b.mgr.Start(p.ctx); err != nil {
		t.Fatalf("data dir was damaged by the refused backup: %v", err)
	}
	p.mustStream(p.b)
	p.waitRows(p.b, "x")

	// While running it refuses regardless of overwrite.
	if err := p.b.mgr.BaseBackup(p.ctx, p.a.primary(), p.b.slot, true); err == nil {
		t.Error("BaseBackup succeeded while Postgres was running")
	}
	// With overwrite it rebuilds.
	if err := p.b.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.b.mgr.BaseBackup(p.ctx, p.a.primary(), p.b.slot, true); err != nil {
		t.Fatalf("BaseBackup with overwrite: %v", err)
	}
	if err := p.b.mgr.Start(p.ctx); err != nil {
		t.Fatal(err)
	}
	p.mustStream(p.b)
	p.waitRows(p.b, "x")
}

func TestIntegrationPlannedSwitchover(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.join()
	p.insert(p.a, "r1", "r2", "r3")

	if err := p.a.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	cd, err := p.a.mgr.ControlData(p.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !cd.CleanShutdown() {
		t.Fatalf("old primary not cleanly shut down: %+v", cd)
	}
	if err := p.b.mgr.WaitReplayed(p.ctx, cd.Checkpoint); err != nil {
		t.Fatal(err)
	}
	if err := p.b.mgr.Promote(p.ctx); err != nil {
		t.Fatal(err)
	}
	if w, err := p.b.mgr.Writable(p.ctx); err != nil || !w {
		t.Fatalf("new primary writable = %v, %v", w, err)
	}
	if got := p.rowsOf(p.b); got != "r1,r2,r3" {
		t.Fatalf("rows lost in switchover: %q", got)
	}
	if err := p.b.mgr.EnsureSlot(p.ctx, p.a.slot); err != nil {
		t.Fatal(err)
	}

	if err := p.a.mgr.Follow(p.ctx, p.b.primary(), p.a.slot); err != nil {
		t.Fatalf("Follow: %v", err)
	}
	p.mustStream(p.a)
	p.waitRows(p.a, "r1,r2,r3")

	p.insert(p.b, "r4")
	p.waitRows(p.a, "r1,r2,r3,r4")

	st, err := p.b.mgr.Status(p.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if r, ok := st.Replica(p.a.slot); !ok || r.State != "streaming" {
		t.Errorf("new primary replicas = %+v", st.Replicas)
	}
	if st.Timeline < 2 {
		t.Errorf("new primary timeline = %d", st.Timeline)
	}
}

// failover kills a, promotes b, writes divergent rows on both and leaves a
// stopped. It returns after b has the rows "common,new" and a had
// "common,old".
func (p *pair) divergedFailover() {
	t := p.t
	t.Helper()
	p.insert(p.a, "common")
	p.waitRows(p.b, "common")

	if err := p.h.eng.Kill(p.ctx, p.a.name); err != nil {
		t.Fatal(err)
	}
	p.eventually("old primary dead", func() (bool, string) {
		r, err := p.a.mgr.Running(p.ctx)
		return err == nil && !r, ""
	})
	if err := p.b.mgr.Promote(p.ctx); err != nil {
		t.Fatal(err)
	}
	if err := p.b.mgr.EnsureSlot(p.ctx, p.a.slot); err != nil {
		t.Fatal(err)
	}
	p.insert(p.b, "new")

	// The old primary comes back alone, unaware, and accepts writes.
	if err := p.a.mgr.Start(p.ctx); err != nil {
		t.Fatal(err)
	}
	if w, err := p.a.mgr.Writable(p.ctx); err != nil || !w {
		t.Fatalf("old primary writable = %v, %v", w, err)
	}
	p.insert(p.a, "old")
	if err := p.a.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	if got := p.rowsOf(p.b); got != "common,new" {
		t.Fatalf("new primary rows = %q", got)
	}
}

func TestIntegrationFailoverRewind(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.join()
	p.divergedFailover()

	method, err := p.a.mgr.Rejoin(p.ctx, p.b.primary(), p.a.slot)
	if err != nil {
		t.Fatalf("Rejoin: %v", err)
	}
	if method != RejoinRewind {
		t.Fatalf("method = %q, want %q", method, RejoinRewind)
	}
	p.mustStream(p.a)
	p.waitRows(p.a, "common,new")
	p.insert(p.b, "later")
	p.waitRows(p.a, "common,later,new")
}

func TestIntegrationFailoverBaseBackupFallback(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.join()
	p.divergedFailover()

	res, err := p.a.mgr.shell(p.ctx, nil, `rm -f "$PGDATA/global/pg_control"`)
	if err != nil || res.Err() != nil {
		t.Fatalf("break the old primary: %v %v", err, res.Err())
	}

	method, err := p.a.mgr.Rejoin(p.ctx, p.b.primary(), p.a.slot)
	if err != nil {
		t.Fatalf("Rejoin: %v", err)
	}
	if method != RejoinBaseBackup {
		t.Fatalf("method = %q, want %q", method, RejoinBaseBackup)
	}
	p.mustStream(p.a)
	p.waitRows(p.a, "common,new")
}

func TestIntegrationSynchronous(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.join()

	if err := p.a.mgr.SetSynchronous(p.ctx, p.b.slot); err != nil {
		t.Fatal(err)
	}
	p.eventually("standby in sync", func() (bool, string) {
		st, err := p.a.mgr.Status(p.ctx)
		if err != nil {
			return false, err.Error()
		}
		r, ok := st.Replica(p.b.slot)
		return st.SynchronousNames != "" && ok && r.SyncState == "sync", fmt.Sprintf("%+v", st)
	})
	st, _ := p.a.mgr.Status(p.ctx)
	if w := st.Warnings(p.b.slot); len(w) != 0 {
		t.Errorf("warnings while in sync: %v", w)
	}
	p.insert(p.a, "s") // does not hang: the standby acknowledges
	p.waitRows(p.b, "s")

	if err := p.a.mgr.SetSynchronous(p.ctx, ""); err != nil {
		t.Fatal(err)
	}
	p.eventually("asynchronous again", func() (bool, string) {
		st, err := p.a.mgr.Status(p.ctx)
		if err != nil {
			return false, err.Error()
		}
		r, ok := st.Replica(p.b.slot)
		return st.SynchronousNames == "" && ok && r.SyncState == "async", fmt.Sprintf("%+v", st)
	})
}

func TestIntegrationStandbyOfflineWarning(t *testing.T) {
	p := newPair(t)
	p.prepare()
	p.join()

	if err := p.b.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	p.eventually("standby-not-connected warning", func() (bool, string) {
		st, err := p.a.mgr.Status(p.ctx)
		if err != nil {
			return false, err.Error()
		}
		w := st.Warnings(p.b.slot)
		return len(w) > 0 && strings.Contains(strings.Join(w, "\n"), "not connected"), fmt.Sprintf("%v", w)
	})

	// Synchronous mode with the standby down names the blocked writes.
	if err := p.a.mgr.SetSynchronous(p.ctx, p.b.slot); err != nil {
		t.Fatal(err)
	}
	st, _ := p.a.mgr.Status(p.ctx)
	if !strings.Contains(strings.Join(st.Warnings(p.b.slot), "\n"), "blocked") {
		t.Errorf("warnings = %v", st.Warnings(p.b.slot))
	}
	_ = p.a.mgr.SetSynchronous(p.ctx, "")

	// Stopped Postgres is reported without error.
	if err := p.a.mgr.Stop(p.ctx); err != nil {
		t.Fatal(err)
	}
	if st, err := p.a.mgr.Status(p.ctx); err != nil || st.Running {
		t.Errorf("stopped status = %+v, %v", st, err)
	}
	if w, err := p.a.mgr.Writable(p.ctx); err != nil || w {
		t.Errorf("stopped Writable = %v, %v", w, err)
	}
}

func TestIntegrationEnsureSlotRecreatesInvalidatedSlot(t *testing.T) {
	p := newPair(t)
	p.prepare()
	a := p.a
	slot := p.b.slot
	if err := a.mgr.EnsureSlot(p.ctx, slot); err != nil {
		t.Fatal(err)
	}
	slotState := func() (status, restart string) {
		row := p.sql(a, fmt.Sprintf("SELECT COALESCE(wal_status, ''), COALESCE(restart_lsn::text, '') FROM pg_replication_slots WHERE slot_name = %s", quoteLiteral(slot)))
		status, restart, _ = strings.Cut(row, fieldSep)
		return status, restart
	}

	// A healthy slot is left alone.
	_, before := slotState()
	if err := a.mgr.EnsureSlot(p.ctx, slot); err != nil {
		t.Fatal(err)
	}
	if st, after := slotState(); st != "reserved" || after != before {
		t.Fatalf("healthy slot changed: %s %s -> %s", st, before, after)
	}

	// With a tiny limit and no standby, the slot is invalidated once enough
	// WAL has been written and a checkpoint removes it.
	p.sql(a, "ALTER SYSTEM SET max_slot_wal_keep_size = '1MB'")
	p.sql(a, "SELECT pg_reload_conf()")
	p.eventually("slot invalidated", func() (bool, string) {
		for i := range 3 {
			p.insert(a, fmt.Sprintf("wal-%d-%d", time.Now().UnixNano(), i))
			p.sql(a, "SELECT pg_switch_wal()")
		}
		p.sql(a, "CHECKPOINT")
		st, _ := slotState()
		return st == "lost", "wal_status " + st
	})

	if err := a.mgr.EnsureSlot(p.ctx, slot); err != nil {
		t.Fatal(err)
	}
	if st, _ := slotState(); st != "reserved" {
		t.Fatalf("after EnsureSlot, wal_status = %q, want a fresh reserved slot", st)
	}
	p.sql(a, "ALTER SYSTEM SET max_slot_wal_keep_size = "+quoteLiteral(maxKeep))
	p.sql(a, "SELECT pg_reload_conf()")
}
