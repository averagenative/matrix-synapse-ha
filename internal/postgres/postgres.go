// Package postgres drives streaming replication for the Synapse database.
//
// All work is done through the container engine: SQL runs through psql
// inside the Postgres container over its local socket, and operations that
// need Postgres stopped (base backup, rewind, rewriting replica settings)
// run in one-shot containers that share the Postgres container's volumes.
// The agent needs no database driver and no network credentials of its own.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// fieldSep separates columns in psql output. The ASCII unit separator does
// not occur in the values queried here.
const fieldSep = "\x1f"

// Options configure a Manager.
type Options struct {
	Ref engine.Ref
	// DataDir is PGDATA inside the container.
	DataDir string
	// Database is the Synapse database.
	Database string
	// Superuser is the administrative role, used over the local socket.
	Superuser string
	// ReplicationUser and ReplicationPassword are the credentials a standby
	// uses to reach its primary.
	ReplicationUser     string
	ReplicationPassword string
	// StopTimeout bounds a Postgres shutdown. Zero means 60 seconds.
	StopTimeout time.Duration
	Logger      *slog.Logger
}

// Manager operates the local Postgres container.
type Manager struct {
	eng  engine.Engine
	opts Options
	log  *slog.Logger

	mu       sync.Mutex
	sessions map[string]*Session // by database
	// disk is the data volume probe's shell (Disk).
	disk *diskSession
	// backoff is shared by the sessions: one Postgres for all of them.
	backoff sharedBackoff
	// held, when set, says why queries are not attempted now (see Hold).
	held string
}

// HeldError is a query that was not attempted because the caller said the
// server is not running (Hold). It is no answer about the database.
type HeldError struct{ Why string }

func (e *HeldError) Error() string { return "not asked: " + e.Why }

// Hold stops queries from being attempted until Resume: each would be an
// exec in the container, which on Podman leaves helper processes behind for
// minutes, and the caller knows from elsewhere (Patroni) that the server is
// not running. Queries fail at once with a *HeldError.
func (m *Manager) Hold(why string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held == "" && why != "" {
		m.log.Info("not querying Postgres until it runs again", "reason", why)
	}
	m.held = why
}

// Resume undoes Hold and ends any session's backoff, so the next query is
// tried at once.
func (m *Manager) Resume() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held == "" {
		return
	}
	m.held = ""
	for _, s := range m.sessions {
		s.ResetBackoff()
	}
}

func (m *Manager) heldWhy() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.held
}

// New returns a Manager.
func New(eng engine.Engine, opts Options) *Manager {
	if opts.StopTimeout <= 0 {
		opts.StopTimeout = 60 * time.Second
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	return &Manager{eng: eng, opts: opts, log: log.With("component", "postgres")}
}

// Primary is how a standby reaches the node it replicates from.
type Primary struct {
	Host string
	Port int
}

// SlotName returns the replication slot, and application name, used by the
// standby with the given node ID. Both must be valid Postgres identifiers.
func SlotName(nodeID string) string {
	var b strings.Builder
	b.WriteString("synha_")
	for _, r := range strings.ToLower(nodeID) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	name := b.String()
	if len(name) > 63 {
		name = name[:63]
	}
	return name
}

// --- container ---------------------------------------------------------------

func (m *Manager) container(ctx context.Context) (engine.Container, error) {
	ct, err := m.eng.Find(ctx, m.opts.Ref)
	if err != nil {
		return engine.Container{}, fmt.Errorf("locate Postgres container: %w", err)
	}
	return ct, nil
}

// Running reports whether the Postgres container is running.
func (m *Manager) Running(ctx context.Context) (bool, error) {
	ct, err := m.container(ctx)
	if err != nil {
		return false, err
	}
	return ct.Running, nil
}

// Start starts the container and waits until Postgres accepts connections.
func (m *Manager) Start(ctx context.Context) error {
	ct, err := m.container(ctx)
	if err != nil {
		return err
	}
	if err := m.eng.Start(ctx, ct.ID); err != nil {
		return fmt.Errorf("start Postgres: %w", err)
	}
	return m.WaitReady(ctx)
}

// Stop shuts Postgres down and confirms the container has exited.
func (m *Manager) Stop(ctx context.Context) error {
	ct, err := m.container(ctx)
	if err != nil {
		return err
	}
	if !ct.Running {
		return nil
	}
	if err := m.eng.Stop(ctx, ct.ID, m.opts.StopTimeout); err != nil {
		return fmt.Errorf("stop Postgres: %w", err)
	}
	after, err := m.eng.Inspect(ctx, ct.ID)
	if err != nil {
		return fmt.Errorf("confirm Postgres stopped: %w", err)
	}
	if after.Running {
		return errors.New("the Postgres container is still running after stop")
	}
	return nil
}

// WaitReady waits until Postgres answers a query, or ctx ends. It fails
// early if the container exits.
func (m *Manager) WaitReady(ctx context.Context) error {
	var lastErr error
	for {
		ct, err := m.container(ctx)
		if err != nil {
			return err
		}
		if !ct.Running {
			return fmt.Errorf("the Postgres container exited while starting (exit code %d); check its logs", ct.ExitCode)
		}
		if _, lastErr = m.query(ctx, "SELECT 1"); lastErr == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the database did not become ready: %w (last error: %w)", ctx.Err(), lastErr)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// --- SQL ---------------------------------------------------------------------

// query runs SQL through psql in the container and returns its output
// trimmed. Statements run against the postgres database.
func (m *Manager) query(ctx context.Context, sql string) (string, error) {
	return m.queryDB(ctx, "postgres", sql)
}

func (m *Manager) queryDB(ctx context.Context, db, sql string) (string, error) {
	if why := m.heldWhy(); why != "" {
		return "", &HeldError{Why: why}
	}
	ct, err := m.container(ctx)
	if err != nil {
		return "", err
	}
	if !ct.Running {
		return "", ErrNotRunning
	}
	// Where the engine can stream, a persistent psql carries the query:
	// one exec per query is too costly on Podman.
	if st, ok := m.eng.(engine.Streamer); ok {
		return m.session(st, db).Query(ctx, ct.ID, sql)
	}
	return m.exec(ctx, ct.ID, db, sql)
}

// queryOnce runs SQL through a one-shot psql exec. It is for statements
// that must not share a session (SET, multiple statements) and so are run
// once, not every tick.
func (m *Manager) queryOnce(ctx context.Context, sql string) (string, error) {
	ct, err := m.container(ctx)
	if err != nil {
		return "", err
	}
	if !ct.Running {
		return "", ErrNotRunning
	}
	return m.exec(ctx, ct.ID, "postgres", sql)
}

func (m *Manager) session(st engine.Streamer, db string) *Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sessions == nil {
		m.sessions = map[string]*Session{}
	}
	s := m.sessions[db]
	if s == nil {
		s = NewSession(st, m.opts.Superuser, db)
		// One Postgres: while one session cannot connect, the others do not
		// try either (each attempt is an exec).
		s.shared = &m.backoff
		m.sessions[db] = s
	}
	return s
}

// closeSession ends the persistent psql session to db, if there is one.
func (m *Manager) closeSession(db string) {
	m.mu.Lock()
	s := m.sessions[db]
	delete(m.sessions, db)
	m.mu.Unlock()
	if s != nil {
		s.Close()
	}
}

// Close ends the persistent psql sessions and the disk probe's shell. The
// Manager remains usable; the next query or look opens a new session.
func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.sessions {
		s.Close()
	}
	if m.disk != nil {
		m.disk.close()
	}
}

func (m *Manager) exec(ctx context.Context, id, db, sql string) (string, error) {
	res, err := m.eng.Exec(ctx, id, engine.ExecOptions{
		Cmd: []string{
			"psql", "-X", "-q", "-At", "-F", fieldSep,
			"-v", "ON_ERROR_STOP=1",
			"-U", m.opts.Superuser, "-d", db,
			"-c", sql,
		},
	})
	if err != nil {
		return "", fmt.Errorf("run psql: %w", err)
	}
	if err := res.Err(); err != nil {
		return "", fmt.Errorf("psql: %w", err)
	}
	return strings.TrimRight(res.Stdout, "\n"), nil
}

// rows runs a query and splits the output into rows of columns.
func (m *Manager) rows(ctx context.Context, sql string) ([][]string, error) {
	out, err := m.query(ctx, sql)
	if err != nil {
		return nil, err
	}
	if out == "" {
		return nil, nil
	}
	var rows [][]string
	for _, line := range strings.Split(out, "\n") {
		rows = append(rows, strings.Split(line, fieldSep))
	}
	return rows, nil
}

// ErrNotRunning reports that the Postgres container is not running.
var ErrNotRunning = errors.New("the Postgres container is not running")

// quoteLiteral quotes s as an SQL string literal.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// quoteIdent quotes s as an SQL identifier.
func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// --- role --------------------------------------------------------------------

// InRecovery reports whether Postgres is a replica.
func (m *Manager) InRecovery(ctx context.Context) (bool, error) {
	out, err := m.query(ctx, "SELECT pg_is_in_recovery()")
	if err != nil {
		return false, err
	}
	return out == "t", nil
}

// Recovery is what a fresh look at the server found.
type Recovery string

const (
	// RecoveryReplica: pg_is_in_recovery() answered true.
	RecoveryReplica Recovery = "replica"
	// RecoveryPrimary: pg_is_in_recovery() answered false.
	RecoveryPrimary Recovery = "primary"
	// RecoveryStandbySignal: no answer, and standby.signal is in the data
	// directory, so the server that is starting or stopped will run in
	// recovery.
	RecoveryStandbySignal Recovery = "standby-signal"
	// RecoveryNoServer: no answer, no standby.signal, and no server answers
	// on the socket at all (pg_isready: no response).
	RecoveryNoServer Recovery = "no-server"
	// RecoveryShuttingDown: no answer, and the server refuses connections
	// because it is shutting down. In a fast or immediate shutdown no
	// session can commit any more; in a smart one, open sessions still can,
	// so the probe alone cannot call it unable to accept writes.
	RecoveryShuttingDown Recovery = "shutting-down"
	// RecoveryUnknown: anything else, for example a server that rejects
	// connections while it starts up without standby.signal, or a probe that
	// could not run.
	RecoveryUnknown Recovery = "unknown"
	// RecoveryContainerStopped: the container is not running.
	RecoveryContainerStopped Recovery = "container-stopped"
)

// ProbeRecovery takes one fresh look, in a one-shot exec rather than the
// persistent session (whose backoff may hold an old error), at whether the
// server could be accepting writes: it asks pg_is_in_recovery(), and when
// that gets no answer it looks for standby.signal and asks pg_isready. The
// detail says what it saw.
func (m *Manager) ProbeRecovery(ctx context.Context) (Recovery, string, error) {
	ct, err := m.container(ctx)
	if err != nil {
		return RecoveryUnknown, "", err
	}
	if !ct.Running {
		return RecoveryContainerStopped, "the container is not running", nil
	}
	const script = `out=$(psql -X -q -At -U "$1" -d postgres -c 'SELECT pg_is_in_recovery()' 2>&1); rc=$?
printf 'rc=%s\n' "$rc"
printf 'out=%s\n' "$(printf '%s' "$out" | tr '\n' ' ' | cut -c1-300)"
if [ -e "$2/standby.signal" ]; then echo standby_signal=1; else echo standby_signal=0; fi
pg_isready -q; echo "isready=$?"`
	res, err := m.eng.Exec(ctx, ct.ID, engine.ExecOptions{Cmd: []string{"sh", "-c", script, "sh", m.opts.Superuser, m.opts.DataDir}})
	if err != nil {
		return RecoveryUnknown, "", fmt.Errorf("probe Postgres: %w", err)
	}
	return parseProbe(res.Stdout)
}

func parseProbe(out string) (Recovery, string, error) {
	f := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			f[k] = strings.TrimSpace(v)
		}
	}
	if _, ok := f["isready"]; !ok {
		return RecoveryUnknown, "", fmt.Errorf("probe Postgres: unexpected output %q", out)
	}
	detail := fmt.Sprintf("psql exit %s (%s), standby.signal %s, pg_isready exit %s", f["rc"], f["out"], f["standby_signal"], f["isready"])
	switch {
	case f["rc"] == "0" && f["out"] == "t":
		return RecoveryReplica, detail, nil
	case f["rc"] == "0" && f["out"] == "f":
		return RecoveryPrimary, detail, nil
	case f["rc"] == "0":
		return RecoveryUnknown, detail, nil
	case f["standby_signal"] == "1":
		return RecoveryStandbySignal, detail, nil
	case f["isready"] == "2":
		return RecoveryNoServer, detail, nil
	case strings.Contains(f["out"], "the database system is shutting down"):
		return RecoveryShuttingDown, detail, nil
	}
	return RecoveryUnknown, detail, nil
}

// ShutdownCut is what CutShutdown found or did.
type ShutdownCut string

const (
	// CutSent: the postmaster was in its shutdown with the shutdown
	// checkpoint written, and it was sent SIGQUIT.
	CutSent ShutdownCut = "sent"
	// CutCheckpoint: the postmaster is shutting down but the control file
	// does not say "shut down" yet: the shutdown checkpoint is not written,
	// and nothing was sent.
	CutCheckpoint ShutdownCut = "checkpoint"
	// CutNotStopping: no postmaster runs, or it is not shutting down
	// (postmaster.pid does not say "stopping"); nothing was sent.
	CutNotStopping ShutdownCut = "not-stopping"
	// CutFailed: the signal could not be sent.
	CutFailed ShutdownCut = "failed"
)

// cutScript ends a shutdown that is past its shutdown checkpoint (design
// D50). Postgres's fast shutdown terminates the backends, writes the shutdown
// checkpoint (the control file then says "shut down"), and only then waits
// for every WAL sender to send the rest of the WAL and for its standby to
// confirm it (postmaster.c, PM_SHUTDOWN_2; walsender.c, WalSndDone), with no
// time limit. SIGQUIT, what `pg_ctl stop -m immediate` sends, turns a fast
// shutdown into an immediate one (postmaster.c accepts the more aggressive
// mode at any point), which ends the WAL senders at once. With the checkpoint
// written, the next start needs no crash recovery. It is sent only to the
// process postmaster.pid names, only when that file's status line says the
// postmaster is shutting down and the process is a postgres (a file left by
// a killed server may name a reused PID), and only when the control file says
// "shut down": a server that runs, starts or writes its checkpoint is never
// signalled. pg_ctl itself refuses to run as root, so the script signals
// the postmaster directly, as the container's user (root, or the user the
// postmaster runs as).
const cutScript = `d=$1
f="$d/postmaster.pid"
if [ ! -r "$f" ]; then echo result=not-stopping; echo "detail=no postmaster.pid"; exit 0; fi
pid=$(sed -n 1p "$f"); st=$(sed -n 8p "$f")
case "$pid" in ''|*[!0-9]*) echo result=not-stopping; echo "detail=postmaster.pid names no process"; exit 0;; esac
case "$st" in stopping*) ;; *) echo result=not-stopping; echo "detail=postmaster.pid says '$st'"; exit 0;; esac
if ! kill -0 "$pid" 2>/dev/null; then echo result=not-stopping; echo "detail=postmaster $pid is gone"; exit 0; fi
case "$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null)" in *postgres*) ;; *) echo result=not-stopping; echo "detail=process $pid is not a postmaster"; exit 0;; esac
cs=$(pg_controldata "$d" 2>&1 | sed -n 's/^Database cluster state: *//p')
if [ "$cs" != "shut down" ]; then echo result=checkpoint; echo "detail=the control file says '$cs'"; exit 0; fi
if kill -QUIT "$pid"; then echo result=sent; echo "detail=SIGQUIT sent to postmaster $pid"; else echo result=failed; echo "detail=kill -QUIT $pid failed"; fi`

// CutShutdown turns a shutdown that is past its shutdown checkpoint into an
// immediate one (see cutScript), in a one-shot exec in the container. The
// detail says what it saw.
func (m *Manager) CutShutdown(ctx context.Context) (ShutdownCut, string, error) {
	ct, err := m.container(ctx)
	if err != nil {
		return "", "", err
	}
	if !ct.Running {
		return CutNotStopping, "the container is not running", nil
	}
	res, err := m.eng.Exec(ctx, ct.ID, engine.ExecOptions{Cmd: []string{"sh", "-c", cutScript, "sh", m.opts.DataDir}, Env: []string{"LC_ALL=C"}})
	if err != nil {
		return "", "", fmt.Errorf("cut the Postgres shutdown short: %w", err)
	}
	return parseCut(res.Stdout + res.Stderr)
}

func parseCut(out string) (ShutdownCut, string, error) {
	var result, detail string
	for _, line := range strings.Split(out, "\n") {
		switch k, v, _ := strings.Cut(strings.TrimSpace(line), "="); k {
		case "result":
			result = v
		case "detail":
			detail = v
		}
	}
	switch r := ShutdownCut(result); r {
	case CutSent, CutCheckpoint, CutNotStopping, CutFailed:
		return r, detail, nil
	}
	return "", "", fmt.Errorf("cut the Postgres shutdown short: unexpected output %q", strings.TrimSpace(out))
}

// Writable reports whether Postgres is running as a primary that accepts
// writes. A stopped container is not writable and not an error.
func (m *Manager) Writable(ctx context.Context) (bool, error) {
	out, err := m.query(ctx, "SELECT pg_is_in_recovery(), current_setting('default_transaction_read_only')")
	if errors.Is(err, ErrNotRunning) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	cols := strings.Split(out, fieldSep)
	if len(cols) != 2 {
		return false, fmt.Errorf("unexpected output %q", out)
	}
	return cols[0] == "f" && cols[1] == "off", nil
}

// --- LSNs --------------------------------------------------------------------

// LSN is a write-ahead log position.
type LSN uint64

// ParseLSN parses the textual form "XXXXXXXX/XXXXXXXX".
func ParseLSN(s string) (LSN, error) {
	hi, lo, ok := strings.Cut(strings.TrimSpace(s), "/")
	if !ok {
		return 0, fmt.Errorf("invalid LSN %q", s)
	}
	h, err := strconv.ParseUint(hi, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid LSN %q", s)
	}
	l, err := strconv.ParseUint(lo, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid LSN %q", s)
	}
	return LSN(h<<32 | l), nil
}

func (l LSN) String() string {
	return fmt.Sprintf("%X/%X", uint64(l)>>32, uint64(l)&0xFFFFFFFF)
}
