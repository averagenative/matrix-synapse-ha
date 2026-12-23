package postgres

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

func TestLogSequences(t *testing.T) {
	f, m := newFake(t, true)
	var stmt string
	var stmtDB []string
	exists, answer := "1", "22\x1f24\x1ft\n"
	f.ExecFunc = func(_ string, opts engine.ExecOptions) (engine.Result, error) {
		db := ""
		if i := slices.Index(opts.Cmd, "-d"); i >= 0 {
			db = opts.Cmd[i+1]
		}
		sql := opts.Cmd[len(opts.Cmd)-1]
		if strings.Contains(sql, "FROM pg_database") {
			if db != "postgres" || !strings.Contains(sql, "datname = 'synapse'") {
				t.Errorf("the database is looked up in %q with %q", db, sql)
			}
			return engine.Result{Stdout: exists + "\n"}, nil
		}
		stmt = sql
		stmtDB = append(stmtDB, db)
		return engine.Result{Stdout: answer}, nil
	}
	logged, total, err := m.LogSequences(context.Background())
	if err != nil || logged != 22 || total != 24 {
		t.Fatalf("LogSequences = %d, %d, %v; want 22, 24", logged, total, err)
	}
	if !slices.Equal(stmtDB, []string{"synapse"}) {
		t.Errorf("the statement ran in %q, want once in the Synapse database", stmtDB)
	}
	for _, want := range []string{
		"setval(s.oid, s.v, true)",                        // the value unchanged, as called
		"pg_sequence_last_value(c.oid)",                   // NULL for a sequence never called: not written
		"relkind = 'S'",                                   // sequences only
		"relpersistence = 'p'",                            // not unlogged or temporary ones
		"set_config('synchronous_commit', 'local', true)", // never waits for a standby
	} {
		if !strings.Contains(stmt, want) {
			t.Errorf("the statement lacks %q:\n%s", want, stmt)
		}
	}

	for _, bad := range []string{"", "22\x1f24", "x\x1f24\x1ft", "25\x1f24\x1ft", "-1\x1f24\x1ft"} {
		answer = bad
		if _, _, err := m.LogSequences(context.Background()); err == nil {
			t.Errorf("answer %q: no error", bad)
		}
	}

	// A database that does not exist yet: no statement is run.
	exists, stmtDB = "0", nil
	if _, _, err := m.LogSequences(context.Background()); err == nil || !strings.Contains(err.Error(), `database "synapse" does not exist`) {
		t.Errorf("a missing database: err = %v", err)
	}
	if len(stmtDB) != 0 {
		t.Errorf("the statement ran without the database: %q", stmtDB)
	}

	f.ExecFunc = func(_ string, opts engine.ExecOptions) (engine.Result, error) {
		if strings.Contains(opts.Cmd[len(opts.Cmd)-1], "FROM pg_database") {
			return engine.Result{Stdout: "1\n"}, nil
		}
		return engine.Result{ExitCode: 1, Stderr: "ERROR:  cannot execute setval() in a read-only transaction"}, nil
	}
	if _, _, err := m.LogSequences(context.Background()); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Errorf("a failed statement: err = %v, want psql's error", err)
	}

	f.SetRunning("pg", false)
	if _, _, err := m.LogSequences(context.Background()); err == nil {
		t.Error("a stopped Postgres: no error")
	}
}
