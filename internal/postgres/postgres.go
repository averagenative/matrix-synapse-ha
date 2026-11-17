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
		m.sessions[db] = s
	}
	return s
}

// Close ends the persistent psql sessions. The Manager remains usable; the
// next query opens a new session.
func (m *Manager) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.sessions {
		s.Close()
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
