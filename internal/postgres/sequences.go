package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// logSequencesSQL writes the value of every sequence of the database that
// has handed out a value to the WAL, unchanged: setval always writes a WAL
// record with the exact value, which a standby replays.
//
// Why. nextval WAL-logs a sequence 32 values ahead of what it hands out
// (SEQ_LOG_VALS), so a standby's copy holds the logged-ahead value and the
// primary's own page the real one. Synapse reads its stream positions from
// its sequences when it starts, so on a promoted standby it starts up to 32
// ahead, and gives clients tokens that far ahead, without writing. Unless
// this is logged, a node that leads again after a clean switchover still
// has its lower page and its Synapse starts below those tokens.
//
// Only permanent sequences: unlogged ones are not replicated and temporary
// ones belong to another session. A sequence that never handed out a value
// (pg_sequence_last_value is NULL) is the same on every node: only setval
// and ALTER SEQUENCE, both logged exactly, can make one so.
//
// The commit waits for the local flush only (synchronous_commit local, for
// this transaction): the standby that follows receives the record anyway,
// and one that is gone must not keep Synapse from starting. setval is
// strict, so count() counts the sequences it was called for.
const logSequencesSQL = `SELECT count(setval(s.oid, s.v, true)), count(*), ` +
	`set_config('synchronous_commit', 'local', true) <> '' ` +
	`FROM (SELECT c.oid, pg_sequence_last_value(c.oid) AS v FROM pg_class c ` +
	`JOIN pg_namespace n ON n.oid = c.relnamespace ` +
	`WHERE c.relkind = 'S' AND c.relpersistence = 'p' ` +
	`AND n.nspname NOT IN ('pg_catalog', 'information_schema')) s`

// LogSequences writes the current value of every sequence of the Synapse
// database to the WAL, unchanged, in one transaction on the primary, and
// returns how many it wrote and how many there are. It must run while no
// Synapse uses the database: a value handed out between the read and the
// write of one sequence would be handed out again.
//
// The database is first looked up through the session to the postgres
// database, so that a database that does not exist yet (a first bring-up)
// costs no exec and does not count as a server that cannot be reached. The
// session to the Synapse database is closed after a successful run: it is
// needed only before a start, and an idle connection would keep the
// database busy (DROP DATABASE) and go stale when Postgres restarts. A run
// on a session that broke (Postgres restarted since it was opened) is made
// once more on a fresh one: the statement changes nothing that a second run
// would not.
func (m *Manager) LogSequences(ctx context.Context) (logged, total int, err error) {
	db := m.opts.Database
	wrap := func(err error) error { return fmt.Errorf("write the sequences of database %s to the WAL: %w", db, err) }
	n, err := m.query(ctx, "SELECT count(*) FROM pg_database WHERE datname = "+quoteLiteral(db))
	if err != nil {
		return 0, 0, wrap(err)
	}
	if n != "1" {
		return 0, 0, wrap(fmt.Errorf("database %q does not exist", db))
	}
	out, err := m.queryDB(ctx, db, logSequencesSQL)
	var qerr *queryError
	var herr *HeldError
	if err != nil && ctx.Err() == nil && !errors.As(err, &qerr) && !errors.As(err, &herr) && !errors.Is(err, ErrNotRunning) {
		out, err = m.queryDB(ctx, db, logSequencesSQL)
	}
	if err != nil {
		return 0, 0, wrap(err)
	}
	m.closeSession(db)
	return parseLogSequences(out)
}

// parseLogSequences reads LogSequences' row: logged, total and the
// set_config result.
func parseLogSequences(out string) (logged, total int, err error) {
	f := strings.Split(strings.TrimSpace(out), fieldSep)
	if len(f) != 3 {
		return 0, 0, fmt.Errorf("write the sequences to the WAL: unexpected answer %q", out)
	}
	if logged, err = strconv.Atoi(f[0]); err == nil {
		total, err = strconv.Atoi(f[1])
	}
	if err != nil || logged < 0 || logged > total {
		return 0, 0, fmt.Errorf("write the sequences to the WAL: unexpected answer %q", out)
	}
	return logged, total, nil
}
