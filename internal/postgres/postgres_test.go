package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/engine/enginetest"
)

func newFake(t *testing.T, running bool) (*enginetest.Fake, *Manager) {
	t.Helper()
	f := enginetest.New(engine.KindPodman)
	f.Add(engine.Container{Name: "pg", Image: "postgres:17", Running: running, Networks: []string{"net"}})
	m := New(f, Options{
		Ref:                 engine.Ref{Name: "pg"},
		DataDir:             "/var/lib/postgresql/data",
		Database:            "synapse",
		Superuser:           "postgres",
		ReplicationUser:     "synha_repl",
		ReplicationPassword: "s3cret",
		StopTimeout:         time.Second,
	})
	return f, m
}

func TestSlotName(t *testing.T) {
	tests := map[string]string{
		"node-a":    "synha_node_a",
		"Node.B":    "synha_node_b",
		"x1":        "synha_x1",
		"":          "synha_",
		"a b/c\"d'": "synha_a_b_c_d_",
	}
	for in, want := range tests {
		if got := SlotName(in); got != want {
			t.Errorf("SlotName(%q) = %q, want %q", in, got, want)
		}
	}
	if got := SlotName(strings.Repeat("a", 100)); len(got) != 63 {
		t.Errorf("long slot name has length %d, want 63", len(got))
	}
}

func TestLSN(t *testing.T) {
	for _, s := range []string{"0/0", "0/16B3748", "1/0", "A1/FFFFFFFF", "FFFFFFFF/FFFFFFFF"} {
		l, err := ParseLSN(s)
		if err != nil {
			t.Fatalf("ParseLSN(%q): %v", s, err)
		}
		if got := l.String(); got != s {
			t.Errorf("round trip %q -> %q", s, got)
		}
	}
	if l, _ := ParseLSN("1/2"); l != LSN(1<<32|2) {
		t.Errorf("ParseLSN(1/2) = %d", l)
	}
	if l, _ := ParseLSN(" 0/10 \n"); l != 16 {
		t.Errorf("whitespace not trimmed: %d", l)
	}
	for _, bad := range []string{"", "0", "/", "0/", "/0", "xyz/0", "0/xyz", "100000000/0", "0/100000000", "-1/0"} {
		if _, err := ParseLSN(bad); err == nil {
			t.Errorf("ParseLSN(%q) succeeded", bad)
		}
	}
}

func TestQuoting(t *testing.T) {
	if got := quoteLiteral(`it's a \ test`); got != `'it''s a \ test'` {
		t.Errorf("quoteLiteral = %s", got)
	}
	if got := quoteLiteral(""); got != "''" {
		t.Errorf("quoteLiteral empty = %s", got)
	}
	if got := quoteIdent(`we"ird`); got != `"we""ird"` {
		t.Errorf("quoteIdent = %s", got)
	}
	if got := conninfoQuote(`pa'ss\word`); got != `'pa\'ss\\word'` {
		t.Errorf("conninfoQuote = %s", got)
	}
	if got := confQuote(`a\'b`); got != `'a\\''b'` {
		t.Errorf("confQuote = %s", got)
	}
	if got := hbaQuote(`a"b`); got != `"a""b"` {
		t.Errorf("hbaQuote = %s", got)
	}
}

func TestConninfo(t *testing.T) {
	_, m := newFake(t, false)
	m.opts.ReplicationPassword = `p'w\d`
	got := m.conninfo(Primary{Host: "db1", Port: 5432}, "synha_b", "postgres")
	for _, want := range []string{"host='db1'", "port=5432", "user='synha_repl'", `password='p\'w\\d'`, "application_name='synha_b'", "dbname='postgres'"} {
		if !strings.Contains(got, want) {
			t.Errorf("conninfo %q lacks %q", got, want)
		}
	}
	if strings.Contains(m.conninfo(Primary{Host: "h", Port: 1}, "a", ""), "dbname") {
		t.Error("empty dbname must be omitted")
	}
}

const controlShutDown = `pg_control version number:            1700
Catalog version number:               202406281
Database system identifier:           7512345678901234567
Database cluster state:               shut down
pg_control last modified:             Mon 17 Nov 2026 10:00:00 AM UTC
Latest checkpoint location:           0/3000098
Latest checkpoint's REDO location:    0/3000098
Latest checkpoint's REDO WAL file:    000000010000000000000003
Latest checkpoint's TimeLineID:       1
Latest checkpoint's PrevTimeLineID:   1
`

const controlInProduction = `Database cluster state:               in production
Latest checkpoint location:           A/1B2C3D4
Latest checkpoint's TimeLineID:       3
`

func TestParseControlData(t *testing.T) {
	cd, err := parseControlData(controlShutDown)
	if err != nil {
		t.Fatal(err)
	}
	if cd.State != "shut down" || cd.Checkpoint != 0x3000098 || cd.Timeline != 1 || !cd.CleanShutdown() {
		t.Errorf("shut down = %+v", cd)
	}

	cd, err = parseControlData(controlInProduction)
	if err != nil {
		t.Fatal(err)
	}
	if cd.State != "in production" || cd.Checkpoint != 0xA<<32|0x1B2C3D4 || cd.Timeline != 3 || cd.CleanShutdown() {
		t.Errorf("in production = %+v", cd)
	}

	cd, _ = parseControlData("Database cluster state: shut down in recovery\nLatest checkpoint location: 0/10\n")
	if !cd.CleanShutdown() {
		t.Error("shut down in recovery is a clean shutdown")
	}

	for _, bad := range []string{"", "garbage", "Database cluster state: shut down\n", "Latest checkpoint location: 0/1\n",
		"Database cluster state: shut down\nLatest checkpoint location: nope\n"} {
		if _, err := parseControlData(bad); err == nil {
			t.Errorf("parseControlData(%q) succeeded", bad)
		}
	}
}

func TestControlData(t *testing.T) {
	f, m := newFake(t, true)
	if _, err := m.ControlData(context.Background()); err == nil {
		t.Error("ControlData must refuse while running")
	}
	f.SetRunning("pg", false)
	f.RunFunc = func(spec engine.RunSpec) (engine.Result, error) {
		if spec.Entrypoint[0] != "pg_controldata" {
			t.Errorf("entrypoint = %v", spec.Entrypoint)
		}
		return engine.Result{Stdout: controlShutDown}, nil
	}
	cd, err := m.ControlData(context.Background())
	if err != nil || !cd.CleanShutdown() {
		t.Fatalf("ControlData = %+v, %v", cd, err)
	}
}

func TestStatusWarnings(t *testing.T) {
	const slot = "synha_b"
	healthy := func() Status {
		return Status{
			Running:  true,
			Replicas: []Replica{{Name: slot, State: "streaming", SyncState: "async"}},
			Slots:    []Slot{{Name: slot, Active: true, WALStatus: "reserved", RetainedBytes: 100, SafeBytes: 1 << 30}},
		}
	}
	tests := []struct {
		name   string
		mutate func(*Status)
		want   string // substring of the single expected warning; "" for none
	}{
		{"healthy", func(*Status) {}, ""},
		{"not connected", func(s *Status) { s.Replicas = nil; s.Slots[0].Active = false }, "not connected"},
		{"other replica only", func(s *Status) { s.Replicas[0].Name = "other" }, "not connected"},
		{"not streaming", func(s *Status) { s.Replicas[0].State = "catchup" }, "not streaming (state: catchup)"},
		{"slot lost", func(s *Status) { s.Slots[0].WALStatus = "lost" }, "invalidated"},
		{"slot unreserved", func(s *Status) { s.Slots[0].WALStatus = "unreserved"; s.Slots[0].RetainedBytes = 5 << 20 }, "about to be invalidated"},
		{"low safe size", func(s *Status) {
			s.Replicas = nil
			s.Slots[0] = Slot{Name: slot, WALStatus: "extended", RetainedBytes: 800 << 20, SafeBytes: 100 << 20}
		}, "only 100.0 MiB left"},
		{"sync but not in sync", func(s *Status) { s.SynchronousNames = `"synha_b"`; s.Replicas[0].SyncState = "async" }, "writes are blocked"},
		{"sync and in sync", func(s *Status) { s.SynchronousNames = `"synha_b"`; s.Replicas[0].SyncState = "sync" }, ""},
		{"stopped", func(s *Status) { s.Running = false; s.Replicas = nil }, ""},
		{"replica side", func(s *Status) { s.InRecovery = true; s.Replicas = nil }, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := healthy()
			tt.mutate(&s)
			got := s.Warnings(slot)
			if tt.want == "" {
				if len(got) != 0 {
					t.Fatalf("warnings = %v, want none", got)
				}
				return
			}
			if len(got) == 0 || !strings.Contains(strings.Join(got, "\n"), tt.want) {
				t.Fatalf("warnings = %v, want one containing %q", got, tt.want)
			}
		})
	}
}

func TestStatusReplica(t *testing.T) {
	s := Status{Replicas: []Replica{{Name: "a"}, {Name: "b", State: "streaming"}}}
	if r, ok := s.Replica("b"); !ok || r.State != "streaming" {
		t.Errorf("Replica(b) = %+v, %v", r, ok)
	}
	if _, ok := s.Replica("c"); ok {
		t.Error("Replica(c) found")
	}
}

func TestHumanBytes(t *testing.T) {
	for n, want := range map[int64]string{0: "0 B", 1023: "1023 B", 1024: "1.0 KiB", 5 << 20: "5.0 MiB", 3 << 30: "3.0 GiB"} {
		if got := humanBytes(n); got != want {
			t.Errorf("humanBytes(%d) = %s, want %s", n, got, want)
		}
	}
}

func TestPrereqsClassification(t *testing.T) {
	p := Prereqs{Checks: []Check{
		{Name: "ok", OK: true, Fix: FixRestart},
		{Name: "online", Fix: FixOnline},
		{Name: "restart", Fix: FixRestart},
		{Name: "manual", Fix: FixNone},
	}}
	if got := len(p.Failed()); got != 3 {
		t.Errorf("Failed = %d, want 3", got)
	}
	if u := p.Unfixable(); len(u) != 1 || u[0].Name != "manual" {
		t.Errorf("Unfixable = %+v", u)
	}
	if !p.NeedsRestart() {
		t.Error("NeedsRestart = false")
	}

	p = Prereqs{Checks: []Check{{Name: "ok", OK: true, Fix: FixRestart}, {Name: "online", Fix: FixOnline}}}
	if p.NeedsRestart() || len(p.Unfixable()) != 0 {
		t.Error("online-only failure must not need a restart or be unfixable")
	}
	if (Prereqs{}).NeedsRestart() || len((Prereqs{}).Failed()) != 0 {
		t.Error("empty Prereqs must be clean")
	}
}

func TestApplyPrereqs(t *testing.T) {
	var applied []string
	mk := func(name string, fix Fix, ok bool) Check {
		return Check{Name: name, Fix: fix, OK: ok, apply: func(context.Context) error { applied = append(applied, name); return nil }}
	}
	_, m := newFake(t, true)
	restart, err := m.ApplyPrereqs(context.Background(), Prereqs{Checks: []Check{
		mk("passing", FixRestart, true), mk("online", FixOnline, false), {Name: "manual"},
	}})
	if err != nil || restart || strings.Join(applied, ",") != "online" {
		t.Errorf("restart=%v err=%v applied=%v", restart, err, applied)
	}
	restart, err = m.ApplyPrereqs(context.Background(), Prereqs{Checks: []Check{mk("r", FixRestart, false)}})
	if err != nil || !restart {
		t.Errorf("restart=%v err=%v", restart, err)
	}
	boom := errors.New("boom")
	_, err = m.ApplyPrereqs(context.Background(), Prereqs{Checks: []Check{
		{Name: "bad", Fix: FixOnline, apply: func(context.Context) error { return boom }},
	}})
	if !errors.Is(err, boom) {
		t.Errorf("err = %v", err)
	}
}

func TestScrub(t *testing.T) {
	err := errors.New("connection failed: password=hunter2 rejected; hunter2")
	got := scrub(err, "hunter2")
	if strings.Contains(got.Error(), "hunter2") || !strings.Contains(got.Error(), "[redacted]") {
		t.Errorf("scrub = %v", got)
	}
	if scrub(nil, "x") != nil {
		t.Error("scrub(nil) != nil")
	}
	if !errors.Is(scrub(err, ""), err) {
		t.Error("empty secret must return the error unchanged")
	}
	other := errors.New("nothing here")
	if !errors.Is(scrub(other, "hunter2"), other) {
		t.Error("error without the secret must be returned unchanged")
	}
}

func TestWritable(t *testing.T) {
	f, m := newFake(t, false)
	ok, err := m.Writable(context.Background())
	if ok || err != nil {
		t.Fatalf("stopped: ok=%v err=%v", ok, err)
	}

	f.SetRunning("pg", true)
	for out, want := range map[string]bool{
		"f\x1foff": true,
		"t\x1foff": false,
		"f\x1fon":  false,
	} {
		f.ExecFunc = func(string, engine.ExecOptions) (engine.Result, error) {
			return engine.Result{Stdout: out + "\n"}, nil
		}
		got, err := m.Writable(context.Background())
		if err != nil || got != want {
			t.Errorf("Writable(%q) = %v, %v; want %v", out, got, err, want)
		}
	}
	f.ExecFunc = func(string, engine.ExecOptions) (engine.Result, error) {
		return engine.Result{ExitCode: 2, Stderr: "boom"}, nil
	}
	if _, err := m.Writable(context.Background()); err == nil {
		t.Error("psql failure must be an error")
	}
}

func TestStatusStopped(t *testing.T) {
	_, m := newFake(t, false)
	st, err := m.Status(context.Background())
	if err != nil || st.Running {
		t.Errorf("Status = %+v, %v", st, err)
	}
}

func TestStatusPrimaryParsing(t *testing.T) {
	f, m := newFake(t, true)
	f.ExecFunc = func(_ string, opts engine.ExecOptions) (engine.Result, error) {
		sql := opts.Cmd[len(opts.Cmd)-1]
		const s = "\x1f"
		switch {
		case strings.Contains(sql, "pg_is_in_recovery()"):
			return engine.Result{Stdout: "f\n"}, nil
		case strings.Contains(sql, "current_setting('synchronous_standby_names')"):
			return engine.Result{Stdout: "0/5000000" + s + `"synha_b"` + s + "2" + s + "0000000B\n"}, nil
		case strings.Contains(sql, "pg_stat_replication"):
			return engine.Result{Stdout: "synha_b" + s + "streaming" + s + "sync" + s + "128" + s + "0.5" + s + "0/4FFFF00" + s +
				"256" + s + "1.5\n"}, nil
		case strings.Contains(sql, "pg_replication_slots"):
			return engine.Result{Stdout: "synha_b" + s + "t" + s + "reserved" + s + "64" + s + "-1\n"}, nil
		}
		t.Errorf("unexpected SQL %q", sql)
		return engine.Result{}, nil
	}
	st, err := m.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !st.Running || st.InRecovery || st.Timeline != 2 || st.WALTimeline != 11 || st.CurrentLSN != 0x5000000 || st.SynchronousNames != `"synha_b"` {
		t.Errorf("status = %+v", st)
	}
	r, ok := st.Replica("synha_b")
	if !ok || r.State != "streaming" || r.SyncState != "sync" || r.LagBytes != 128 || r.ReplayLag != 500*time.Millisecond ||
		r.FlushLSN != 0x4FFFF00 || r.FlushLagBytes != 256 || r.ReplyAge != 1500*time.Millisecond {
		t.Errorf("replica = %+v", r)
	}
	if len(st.Slots) != 1 || !st.Slots[0].Active || st.Slots[0].RetainedBytes != 64 || st.Slots[0].SafeBytes != -1 {
		t.Errorf("slots = %+v", st.Slots)
	}
	if w := st.Warnings("synha_b"); len(w) != 0 {
		t.Errorf("warnings = %v", w)
	}
}

func TestBaseBackupRefusesNonEmptyDataDir(t *testing.T) {
	f, m := newFake(t, false)
	var ran []string
	f.RunFunc = func(spec engine.RunSpec) (engine.Result, error) {
		script := strings.Join(spec.Cmd, " ")
		ran = append(ran, script)
		if strings.Contains(script, "ls -A") {
			return engine.Result{Stdout: "PG_VERSION\n"}, nil
		}
		return engine.Result{}, nil
	}
	err := m.BaseBackup(context.Background(), Primary{Host: "h", Port: 5432}, "synha_b", false)
	if !errors.Is(err, ErrDataDirNotEmpty) {
		t.Fatalf("err = %v, want ErrDataDirNotEmpty", err)
	}
	for _, s := range ran {
		if strings.Contains(s, "rm -rf") || strings.Contains(s, "pg_basebackup") {
			t.Errorf("modifying command ran: %s", s)
		}
	}

	ran = nil
	if err := m.BaseBackup(context.Background(), Primary{Host: "h", Port: 5432}, "synha_b", true); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	joined := strings.Join(ran, "\n")
	if !strings.Contains(joined, "rm -rf") || !strings.Contains(joined, "standby.signal") {
		t.Errorf("overwrite did not wipe and configure: %s", joined)
	}
}

func TestBaseBackupRefusesWhileRunning(t *testing.T) {
	f, m := newFake(t, true)
	f.RunFunc = func(engine.RunSpec) (engine.Result, error) {
		t.Error("no one-shot container may run while Postgres is running")
		return engine.Result{}, nil
	}
	err := m.BaseBackup(context.Background(), Primary{Host: "h", Port: 5432}, "s", true)
	if err == nil || !strings.Contains(err.Error(), "stopped") {
		t.Fatalf("err = %v", err)
	}
}

func TestBaseBackupFailureScrubsPassword(t *testing.T) {
	f, m := newFake(t, false)
	f.RunFunc = func(spec engine.RunSpec) (engine.Result, error) {
		if spec.Entrypoint[0] == "pg_basebackup" {
			return engine.Result{ExitCode: 1, Stderr: "FATAL: bad password s3cret"}, nil
		}
		return engine.Result{}, nil // empty data dir, wipe ok
	}
	err := m.BaseBackup(context.Background(), Primary{Host: "h", Port: 5432}, "s", false)
	if err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("err = %v", err)
	}
}

func TestStop(t *testing.T) {
	f, m := newFake(t, true)
	if err := m.Stop(context.Background()); err != nil || f.Running("pg") {
		t.Fatalf("Stop: %v, running=%v", err, f.Running("pg"))
	}
	if err := m.Stop(context.Background()); err != nil {
		t.Errorf("stopping a stopped container: %v", err)
	}
	f.SetRunning("pg", true)
	f.StopIgnored["pg"] = true
	if err := m.Stop(context.Background()); err == nil {
		t.Error("Stop must fail when the container keeps running")
	}
}

func TestExecNotFound(t *testing.T) {
	f := enginetest.New(engine.KindDocker)
	m := New(f, Options{Ref: engine.Ref{Name: "missing"}})
	if _, err := m.Running(context.Background()); !errors.Is(err, engine.ErrNotFound) {
		t.Errorf("err = %v", err)
	}
}

func TestEnsureSlotRecreatesOnlyAnInvalidatedInactiveSlot(t *testing.T) {
	for _, dropped := range []string{"0", "1"} {
		f, m := newFake(t, true)
		var sqls []string
		f.ExecFunc = func(_ string, o engine.ExecOptions) (engine.Result, error) {
			sql := o.Cmd[len(o.Cmd)-1]
			sqls = append(sqls, sql)
			if strings.Contains(sql, "pg_drop_replication_slot") {
				return engine.Result{Stdout: dropped + "\n"}, nil
			}
			return engine.Result{}, nil
		}
		if err := m.EnsureSlot(context.Background(), "synha_b"); err != nil {
			t.Fatal(err)
		}
		if len(sqls) != 2 {
			t.Fatalf("queries = %q", sqls)
		}
		drop, create := sqls[0], sqls[1]
		for _, want := range []string{"pg_drop_replication_slot", "slot_name = 'synha_b'", "wal_status = 'lost'", "NOT active", "slot_type = 'physical'"} {
			if !strings.Contains(drop, want) {
				t.Errorf("drop query lacks %q:\n%s", want, drop)
			}
		}
		for _, want := range []string{"pg_create_physical_replication_slot('synha_b', true)", "WHERE NOT EXISTS"} {
			if !strings.Contains(create, want) {
				t.Errorf("create query lacks %q:\n%s", want, create)
			}
		}
	}
	// A failed drop does not go on to create.
	f, m := newFake(t, true)
	calls := 0
	f.ExecFunc = func(string, engine.ExecOptions) (engine.Result, error) {
		calls++
		return engine.Result{ExitCode: 1, Stderr: "ERROR: boom"}, nil
	}
	if err := m.EnsureSlot(context.Background(), "synha_b"); err == nil || calls != 1 {
		t.Fatalf("err = %v after %d queries", err, calls)
	}
}

func TestParseProbe(t *testing.T) {
	for _, tc := range []struct {
		out  string
		want Recovery
	}{
		{"rc=0\nout=t\nstandby_signal=1\nisready=0\n", RecoveryReplica},
		{"rc=0\nout=f\nstandby_signal=0\nisready=0\n", RecoveryPrimary},
		{"rc=2\nout=psql: error: connection to server on socket \"/var/run/postgresql/.s.PGSQL.5432\" failed: No such file or directory\nstandby_signal=0\nisready=2\n", RecoveryNoServer},
		{"rc=2\nout=psql: error: FATAL:  the database system is starting up\nstandby_signal=1\nisready=1\n", RecoveryStandbySignal},
		{"rc=2\nout=psql: error: FATAL:  the database system is starting up\nstandby_signal=0\nisready=1\n", RecoveryUnknown},
		{"rc=2\nout=FATAL: the database system is shutting down\nstandby_signal=0\nisready=1\n", RecoveryShuttingDown},
		{"rc=0\nout=\nstandby_signal=0\nisready=0\n", RecoveryUnknown},
	} {
		got, detail, err := parseProbe(tc.out)
		if err != nil || got != tc.want || detail == "" {
			t.Errorf("%q: %s %q %v, want %s", tc.out, got, detail, err, tc.want)
		}
	}
	if got, _, err := parseProbe("sh: not found\n"); err == nil || got != RecoveryUnknown {
		t.Errorf("garbage: %s %v", got, err)
	}
}

func TestParseWALPositions(t *testing.T) {
	w, err := parseWALPositions([][]string{
		{"self", "false", "0/5000148", ""},
		{"standby", "node-b|streaming", "0/5000148", "0/5000000"},
		{"standby", "|", "0/0", "0/0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.InRecovery || w.Flush != 0x5000148 || len(w.Standbys) != 2 {
		t.Fatalf("%+v", w)
	}
	sp, ok := w.Standby("node-b")
	if !ok || sp.State != "streaming" || sp.Flush != 0x5000148 || sp.Replay != 0x5000000 {
		t.Fatalf("node-b = %+v, %v", sp, ok)
	}
	if _, ok := w.Standby("node-c"); ok {
		t.Fatal("node-c found")
	}
	if w, err := parseWALPositions([][]string{{"self", "true", "0/0", ""}}); err != nil || !w.InRecovery {
		t.Fatalf("replica: %+v, %v", w, err)
	}
	for _, rows := range [][][]string{nil, {{"standby", "b|streaming", "0/1", "0/1"}}, {{"self", "false", "x", ""}}, {{"self", "false"}}} {
		if _, err := parseWALPositions(rows); err == nil {
			t.Errorf("%v: no error", rows)
		}
	}
}

func TestParseKnownTimeline(t *testing.T) {
	for _, c := range []struct {
		row  []string
		want int64
		ok   bool
	}{
		{[]string{"1", "0", ""}, 1, true},
		{[]string{"2", "0", "00000002.history"}, 2, true},
		{[]string{"2", "3", "00000002.history"}, 3, true},
		{[]string{"2", "0", "0000000A.history"}, 10, true}, // a placeholder above the node's own timeline
		{[]string{"x", "0", ""}, 0, false},
		{[]string{"0", "0", ""}, 0, false},
	} {
		got, err := parseKnownTimeline([][]string{c.row})
		if (err == nil) != c.ok || got != c.want {
			t.Errorf("parseKnownTimeline(%v) = %d, %v", c.row, got, err)
		}
	}
	if _, err := parseKnownTimeline(nil); err == nil {
		t.Error("parseKnownTimeline(nil): no error")
	}
}

func TestWalReceiverStreaming(t *testing.T) {
	const timeout = 60 * time.Second
	if got := StreamFreshness(timeout); got != 75*time.Second {
		t.Fatalf("StreamFreshness(60s) = %v, want 75s", got)
	}
	for _, c := range []struct {
		name            string
		w               WalReceiver
		timeout         time.Duration
		streaming, flag bool
	}{
		{"fresh", WalReceiver{Status: "streaming", LastMsgAge: 2 * time.Second}, timeout, true, false},
		{"just started: the start time counts as the last message", WalReceiver{Status: "streaming", LastMsgAge: 0}, timeout, true, false},
		{"a ping's answer is due at 30s", WalReceiver{Status: "streaming", LastMsgAge: 31 * time.Second}, timeout, true, false},
		{"at the bound", WalReceiver{Status: "streaming", LastMsgAge: 75 * time.Second}, timeout, true, false},
		{"past the bound: the flag alone", WalReceiver{Status: "streaming", LastMsgAge: 76 * time.Second}, timeout, false, false},
		{"age not known", WalReceiver{Status: "streaming", LastMsgAge: -1}, timeout, false, false},
		{"waiting", WalReceiver{Status: "waiting", LastMsgAge: time.Second}, timeout, false, false},
		{"no walreceiver", WalReceiver{LastMsgAge: -1}, timeout, false, false},
		{"timeout disabled: the flag", WalReceiver{Status: "streaming", LastMsgAge: time.Hour}, 0, true, true},
		{"timeout disabled, not streaming", WalReceiver{Status: "stopping", LastMsgAge: time.Second}, 0, false, false},
		{"a short timeout", WalReceiver{Status: "streaming", LastMsgAge: 13 * time.Second}, 10 * time.Second, false, false},
	} {
		s, f := walReceiverStreaming(c.w, c.timeout)
		if s != c.streaming || f != c.flag {
			t.Errorf("%s: streaming %v by flag %v, want %v %v", c.name, s, f, c.streaming, c.flag)
		}
	}
}

func TestParseReplicaStatus(t *testing.T) {
	var st Status
	err := parseReplicaStatus(&st, []string{"0/3000148", "0/3000100", "streaming", "4.5", "3",
		"812", "3", "1766259600123456", "2.25", "60000", "1766259000000000",
		"812", "1766259500000000", "100.5", "Activity/WalReceiverMain", "site-a.e2e", "5432"})
	if err != nil {
		t.Fatal(err)
	}
	want := WalReceiver{PID: 812, Status: "streaming", ReceivedTLI: 3, LastMsg: time.UnixMicro(1766259600123456),
		LastMsgAge: 2250 * time.Millisecond, ProcPID: 812, ProcStart: time.UnixMicro(1766259500000000),
		ProcAge: 100500 * time.Millisecond, Wait: "Activity/WalReceiverMain", SenderHost: "site-a.e2e", SenderPort: 5432}
	if st.WalReceiver != want || st.ReceiverTimeout != time.Minute || !st.Streaming || st.StreamingByFlag ||
		!st.StartTime.Equal(time.UnixMicro(1766259000000000)) ||
		st.Timeline != 3 || st.ReceiveLSN != 0x3000148 || st.ReplayLSN != 0x3000100 || st.ReplayAge != 4500*time.Millisecond {
		t.Fatalf("parsed %+v", st)
	}

	// No walreceiver row: the coalesced values.
	st = Status{}
	if err := parseReplicaStatus(&st, []string{"0/0", "0/3000100", "", "-1", "3", "0", "0", "0", "-1", "60000", "1766259000000000",
		"0", "0", "-1", "", "", "0"}); err != nil {
		t.Fatal(err)
	}
	if st.Streaming || st.WalReceiver.PID != 0 || !st.WalReceiver.LastMsg.IsZero() || st.WalReceiver.LastMsgAge != -1 ||
		st.WalReceiver.ProcPID != 0 || !st.WalReceiver.ProcStart.IsZero() || st.WalReceiver.ProcAge != -1 ||
		st.WalReceiver.SenderHost != "" || st.WalReceiver.SenderPort != 0 {
		t.Fatalf("no walreceiver: %+v", st)
	}

	// A walreceiver process that has not connected: no row of
	// pg_stat_wal_receiver, its process in pg_stat_activity.
	st = Status{}
	if err := parseReplicaStatus(&st, []string{"0/0", "0/3000100", "", "-1", "3", "0", "0", "0", "-1", "60000", "1766259000000000",
		"901", "1766259500000000", "130", "Client/LibpqwalreceiverConnect", "", "0"}); err != nil {
		t.Fatal(err)
	}
	st.Running, st.InRecovery = true, true
	if h, ok := st.WalReceiverHang(2 * time.Minute); st.Streaming || !ok || h.PID != 901 || !h.Connecting ||
		h.Describe() != "has not connected to the primary in 2m10s (waiting in Client/LibpqwalreceiverConnect)" {
		t.Fatalf("connecting walreceiver: %+v, %+v %v", st, h, ok)
	}

	// The flag with a message 80 s old: not streaming.
	st = Status{}
	if err := parseReplicaStatus(&st, []string{"0/3000148", "0/3000100", "streaming", "90", "3", "812", "3",
		"1766259600123456", "80", "60000", "1766259000000000", "812", "1766259500000000", "100", "", "site-a.e2e", "5432"}); err != nil {
		t.Fatal(err)
	}
	if st.Streaming {
		t.Fatalf("a walreceiver silent for 80 s with wal_receiver_timeout 60s counts as streaming: %+v", st)
	}

	// wal_receiver_timeout 0: the flag alone, and said so.
	st = Status{}
	if err := parseReplicaStatus(&st, []string{"0/3000148", "0/3000100", "streaming", "90", "3", "812", "3",
		"1766259600123456", "800", "0", "1766259000000000", "812", "1766259500000000", "100", "", "site-a.e2e", "5432"}); err != nil {
		t.Fatal(err)
	}
	if !st.Streaming || !st.StreamingByFlag || st.ReceiverTimeout != 0 {
		t.Fatalf("timeout disabled: %+v", st)
	}

	for _, bad := range [][]string{
		{"0/0", "0/0", "", "-1", "3"},
		{"0/0", "0/0", "", "-1", "3", "0", "0", "0", "-1", "60000", "0"},
		{"0/0", "0/0", "", "-1", "3", "0", "0", "0", "-1", "60000", "0", "0", "0", "-1", ""},
		{"0/0", "0/0", "", "-1", "3", "0", "0", "0", "-1", "", "0", "0", "0", "-1", "", "", "0"},
		{"0/0", "0/0", "", "-1", "3", "0", "0", "0", "-1", "-5", "0", "0", "0", "-1", "", "", "0"},
		{"0/0", "0/0", "", "-1", "3", "0", "0", "0", "-1", "60000", "0", "0", "0", "-1", "", "", "x"},
		{"0/0", "0/0", "", "-1", "3", "0", "0", "0", "-1", "60000", "0", "0", "0", "-1", "", "", "-1"},
	} {
		if err := parseReplicaStatus(&Status{}, bad); err == nil {
			t.Errorf("parseReplicaStatus(%q) accepted", bad)
		}
	}

	// sender_host is the host as primary_conninfo names it (PQhost): a
	// host name, an IP address (v6 without brackets), or the socket
	// directory; it is taken as it is.
	for _, h := range []string{"site-a.e2e", "100.64.0.1", "fd00::1", "/var/run/postgresql"} {
		st = Status{}
		if err := parseReplicaStatus(&st, []string{"0/3000148", "0/3000100", "streaming", "1", "3", "812", "3",
			"1766259600123456", "1", "60000", "1766259000000000", "812", "1766259500000000", "100", "", h, "5432"}); err != nil {
			t.Fatal(err)
		}
		if st.WalReceiver.SenderHost != h || st.WalReceiver.SenderPort != 5432 {
			t.Errorf("sender %q: %q %d", h, st.WalReceiver.SenderHost, st.WalReceiver.SenderPort)
		}
	}
}

// Rejoin copies the primary's database instead of rewinding when the local
// control file is on the primary's current timeline (pg_rewind changes
// nothing between equal numbers, D45) or the primary's cannot be read; it
// rewinds when they differ, and leaves a database without a readable
// control file to pg_rewind as before.
func TestRejoinCopiesOnTheSameTimeline(t *testing.T) {
	control := "Database cluster state:               shut down\nLatest checkpoint location:           0/3000028\n" +
		"Latest checkpoint's TimeLineID:       2\n"
	for name, c := range map[string]struct {
		control, primary string
		psqlExit         int
		want             RejoinMethod
		rewinds          bool
	}{
		"same timeline":         {control: control, primary: "00000002\n", want: RejoinBaseBackup},
		"primary ahead":         {control: control, primary: "00000003\n", want: RejoinRewind, rewinds: true},
		"primary ahead, hex":    {control: strings.Replace(control, "TimeLineID:       2", "TimeLineID:       10", 1), primary: "00000010\n", want: RejoinRewind, rewinds: true},
		"primary unreadable":    {control: control, psqlExit: 2, want: RejoinBaseBackup},
		"primary's answer odd":  {control: control, primary: "x\n", want: RejoinBaseBackup},
		"no local control file": {control: "", primary: "00000002\n", want: RejoinRewind, rewinds: true},
	} {
		t.Run(name, func(t *testing.T) {
			f, m := newFake(t, true)
			var ran []string
			f.RunFunc = func(spec engine.RunSpec) (engine.Result, error) {
				cmd := spec.Entrypoint[0] + " " + strings.Join(spec.Cmd, " ")
				ran = append(ran, cmd)
				if strings.Contains(cmd, "ls -A") {
					return engine.Result{Stdout: "PG_VERSION\n"}, nil
				}
				switch spec.Entrypoint[0] {
				case "pg_controldata":
					if c.control == "" {
						return engine.Result{ExitCode: 1, Stderr: "could not open file global/pg_control"}, nil
					}
					return engine.Result{Stdout: c.control}, nil
				case "psql":
					if !strings.Contains(cmd, "pg_walfile_name(pg_current_wal_lsn())") || !strings.Contains(cmd, "host='h'") {
						t.Errorf("psql against the primary: %s", cmd)
					}
					return engine.Result{ExitCode: c.psqlExit, Stdout: c.primary, Stderr: "FATAL: password s3cret"}, nil
				}
				return engine.Result{}, nil
			}
			method, err := m.Rejoin(context.Background(), Primary{Host: "h", Port: 5432}, "synha_a")
			if err != nil || method != c.want {
				t.Fatalf("Rejoin: %q, %v; ran:\n%s", method, err, strings.Join(ran, "\n"))
			}
			joined := strings.Join(ran, "\n")
			if strings.Contains(joined, "pg_rewind") != c.rewinds {
				t.Errorf("pg_rewind ran: %v, want %v:\n%s", !c.rewinds, c.rewinds, joined)
			}
			if c.want == RejoinBaseBackup && !strings.Contains(joined, "pg_basebackup") {
				t.Errorf("no copy:\n%s", joined)
			}
		})
	}
}

// The cut script signals only a postmaster whose postmaster.pid says
// "stopping" and whose control file says "shut down" (D50). It runs here
// against a stand-in postmaster (sleep under the title postgres) and a
// pg_controldata that prints the state the test sets.
func TestCutScript(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not found")
	}
	bin := t.TempDir()
	stateFile := filepath.Join(bin, "state")
	fake := "#!/bin/sh\necho \"pg_control version number:            1300\"\necho \"Database cluster state:               $(cat " + stateFile + ")\"\n"
	if err := os.WriteFile(filepath.Join(bin, "pg_controldata"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	start := func(title string) *exec.Cmd {
		c := exec.Command("bash", "-c", `exec -a "$0" sleep 60`, title)
		if err := c.Start(); err != nil {
			t.Skipf("bash: %v", err)
		}
		t.Cleanup(func() { _ = c.Process.Kill(); _, _ = c.Process.Wait() })
		for i := 0; i < 100; i++ {
			if b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", c.Process.Pid)); strings.HasPrefix(string(b), title) {
				return c
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("the title of %d did not change", c.Process.Pid)
		return nil
	}
	run := func(dir string) (ShutdownCut, string) {
		cmd := exec.Command("sh", "-c", cutScript, "sh", dir)
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "LC_ALL=C")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("script: %v\n%s", err, out)
		}
		got, detail, err := parseCut(string(out))
		if err != nil {
			t.Fatal(err)
		}
		return got, detail
	}
	pidfile := func(dir string, pid int, status string) {
		body := fmt.Sprintf("%d\n%s\n1700000000\n5432\n/var/run/postgresql\n*\n  5432001  0\n%-12s\n", pid, dir, status)
		if err := os.WriteFile(filepath.Join(dir, "postmaster.pid"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	setState := func(s string) {
		if err := os.WriteFile(stateFile, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	dir := t.TempDir()
	if got, _ := run(dir); got != CutNotStopping {
		t.Fatalf("no postmaster.pid: %s", got)
	}
	pm := start("postgres -D /var/lib/postgresql/data")
	other := start("sleeper")
	setState("shut down")
	for name, c := range map[string]struct {
		pid    int
		status string
		state  string
		want   ShutdownCut
	}{
		"running":            {pm.Process.Pid, "ready", "shut down", CutNotStopping},
		"starting":           {pm.Process.Pid, "starting", "shut down", CutNotStopping},
		"not a postmaster":   {other.Process.Pid, "stopping", "shut down", CutNotStopping},
		"checkpoint pending": {pm.Process.Pid, "stopping", "in production", CutCheckpoint},
		"checkpoint begun":   {pm.Process.Pid, "stopping", "shutting down", CutCheckpoint},
		"a standby stopping": {pm.Process.Pid, "stopping", "shut down in recovery", CutCheckpoint},
	} {
		pidfile(dir, c.pid, c.status)
		setState(c.state)
		if got, detail := run(dir); got != c.want {
			t.Errorf("%s: %s (%s), want %s", name, got, detail, c.want)
		}
	}
	if err := pm.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("the stand-in postmaster was signalled: %v", err)
	}

	pidfile(dir, pm.Process.Pid, "stopping")
	setState("shut down")
	if got, detail := run(dir); got != CutSent {
		t.Fatalf("past the checkpoint: %s (%s)", got, detail)
	}
	st, err := pm.Process.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if ws, ok := st.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGQUIT {
		t.Fatalf("the stand-in postmaster ended with %v, want SIGQUIT", st)
	}
	if got, _ := run(dir); got != CutNotStopping {
		t.Fatalf("after it is gone: %s", got)
	}
}

func TestParseCut(t *testing.T) {
	for out, want := range map[string]ShutdownCut{
		"result=sent\ndetail=SIGQUIT sent to postmaster 7\n":        CutSent,
		"result=checkpoint\ndetail=the control file says 'x'\n":     CutCheckpoint,
		"result=not-stopping\ndetail=postmaster.pid says 'ready'\n": CutNotStopping,
		"result=failed\ndetail=kill -QUIT 7 failed\n":               CutFailed,
	} {
		if got, detail, err := parseCut(out); err != nil || got != want || detail == "" {
			t.Errorf("%q: %s %q %v", out, got, detail, err)
		}
	}
	if _, _, err := parseCut("sh: pg_controldata: not found\n"); err == nil {
		t.Error("garbage parsed")
	}
}

func TestCutShutdownExec(t *testing.T) {
	f, m := newFake(t, true)
	var got engine.ExecOptions
	f.ExecFunc = func(_ string, o engine.ExecOptions) (engine.Result, error) {
		got = o
		return engine.Result{Stdout: "result=sent\ndetail=SIGQUIT sent to postmaster 42\n"}, nil
	}
	r, detail, err := m.CutShutdown(context.Background())
	if err != nil || r != CutSent || !strings.Contains(detail, "42") {
		t.Fatalf("%s %q %v", r, detail, err)
	}
	// The container's own user: pg_ctl and su are not involved.
	if got.User != "" || len(got.Cmd) != 5 || got.Cmd[4] != "/var/lib/postgresql/data" {
		t.Fatalf("exec %+v", got)
	}
	f2, m2 := newFake(t, false)
	f2.ExecFunc = func(string, engine.ExecOptions) (engine.Result, error) {
		t.Fatal("exec in a stopped container")
		return engine.Result{}, nil
	}
	if r, _, err := m2.CutShutdown(context.Background()); err != nil || r != CutNotStopping {
		t.Fatalf("stopped container: %s %v", r, err)
	}
}
