package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// ErrDataDirNotEmpty reports that a base backup would overwrite a database.
var ErrDataDirNotEmpty = errors.New("the Postgres data directory is not empty")

// oneShot runs a command in a temporary container that shares the Postgres
// container's image, volumes and networks. Postgres itself must be stopped
// for anything that touches the data directory.
func (m *Manager) oneShot(ctx context.Context, user string, env []string, cmd ...string) (engine.Result, error) {
	ct, err := m.container(ctx)
	if err != nil {
		return engine.Result{}, err
	}
	// The helper must run the very image the database runs: by ID, because
	// the name can be removed, or moved to another Postgres version by a
	// pull, while the container keeps running the old image.
	image := ct.ImageID
	if image == "" {
		image = ct.Image
	}
	return m.eng.RunOnce(ctx, engine.RunSpec{
		Image:       image,
		Entrypoint:  []string{cmd[0]},
		Cmd:         cmd[1:],
		Env:         append([]string{"PGDATA=" + m.opts.DataDir}, env...),
		User:        user,
		VolumesFrom: []string{ct.ID},
		Networks:    ct.Networks,
	})
}

// shell runs a script as root in a one-shot container.
func (m *Manager) shell(ctx context.Context, env []string, script string) (engine.Result, error) {
	return m.oneShot(ctx, "0", env, "sh", "-c", "set -eu\n"+script)
}

func (m *Manager) requireStopped(ctx context.Context, what string) error {
	running, err := m.Running(ctx)
	if err != nil {
		return err
	}
	if running {
		return fmt.Errorf("%s requires Postgres to be stopped", what)
	}
	return nil
}

// DataDirEmpty reports whether the data directory holds no database.
// A lost+found entry, as found at the root of a fresh filesystem, is ignored.
func (m *Manager) DataDirEmpty(ctx context.Context) (bool, error) {
	res, err := m.shell(ctx, nil, `
[ -d "$PGDATA" ] || exit 0
ls -A "$PGDATA" | grep -v '^lost+found$' | head -n 1`)
	if err != nil {
		return false, fmt.Errorf("inspect data directory: %w", err)
	}
	if err := res.Err(); err != nil {
		return false, fmt.Errorf("inspect data directory: %w", err)
	}
	return strings.TrimSpace(res.Stdout) == "", nil
}

// wipeDataDir deletes everything inside the data directory and gives the
// directory the ownership and mode Postgres requires.
func (m *Manager) wipeDataDir(ctx context.Context) error {
	res, err := m.shell(ctx, nil, `
mkdir -p "$PGDATA"
find "$PGDATA" -mindepth 1 -maxdepth 1 ! -name lost+found -exec rm -rf {} +
chown postgres:postgres "$PGDATA"
chmod 700 "$PGDATA"`)
	if err != nil {
		return fmt.Errorf("prepare data directory: %w", err)
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("prepare data directory: %w", err)
	}
	return nil
}

// conninfo builds a libpq connection string for the replication role.
func (m *Manager) conninfo(p Primary, appName, dbname string) string {
	parts := []string{
		"host=" + conninfoQuote(p.Host),
		"port=" + strconv.Itoa(p.Port),
		"user=" + conninfoQuote(m.opts.ReplicationUser),
		"password=" + conninfoQuote(m.opts.ReplicationPassword),
		"application_name=" + conninfoQuote(appName),
		"connect_timeout=10",
	}
	if dbname != "" {
		parts = append(parts, "dbname="+conninfoQuote(dbname))
	}
	return strings.Join(parts, " ")
}

// conninfoQuote quotes a libpq connection string value.
func conninfoQuote(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `'`, `\'`)
	return "'" + r.Replace(s) + "'"
}

// confQuote quotes a value for postgresql.conf, where backslash is an escape
// character inside quotes (unlike in an SQL literal).
func confQuote(s string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(s) + "'"
}

// BaseBackup builds this node's database as a streaming replica of primary.
//
// Postgres must be stopped. The data directory must be empty unless
// overwrite is set, in which case its contents are deleted first. slot is
// this node's replication slot on the primary and must already exist.
func (m *Manager) BaseBackup(ctx context.Context, primary Primary, slot string, overwrite bool) error {
	if err := m.requireStopped(ctx, "a base backup"); err != nil {
		return err
	}
	empty, err := m.DataDirEmpty(ctx)
	if err != nil {
		return err
	}
	if !empty && !overwrite {
		return fmt.Errorf("%w: refusing to overwrite it without explicit confirmation", ErrDataDirNotEmpty)
	}
	if err := m.wipeDataDir(ctx); err != nil {
		return err
	}

	m.log.Info("taking base backup", "primary", fmt.Sprintf("%s:%d", primary.Host, primary.Port), "slot", slot)
	res, err := m.oneShot(ctx, "postgres",
		[]string{"PGPASSWORD=" + m.opts.ReplicationPassword},
		"pg_basebackup",
		"-h", primary.Host, "-p", strconv.Itoa(primary.Port), "-U", m.opts.ReplicationUser,
		"-D", m.opts.DataDir,
		"-X", "stream", "-S", slot,
		"--checkpoint=fast", "--no-password",
	)
	if err != nil {
		return fmt.Errorf("run pg_basebackup: %w", err)
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("pg_basebackup: %w", scrub(err, m.opts.ReplicationPassword))
	}
	return m.writeReplicaConfig(ctx, primary, slot)
}

// writeReplicaConfig makes the stopped database a replica of primary: it
// sets primary_conninfo and primary_slot_name and creates standby.signal.
// Existing values for those settings are replaced.
func (m *Manager) writeReplicaConfig(ctx context.Context, primary Primary, slot string) error {
	lines := fmt.Sprintf("primary_conninfo = %s\nprimary_slot_name = %s\n",
		confQuote(m.conninfo(primary, slot, "")), confQuote(slot))
	res, err := m.shell(ctx, []string{"SYNHA_LINES=" + lines}, `
conf="$PGDATA/postgresql.auto.conf"
touch "$conf"
grep -v -E '^[[:space:]]*(primary_conninfo|primary_slot_name)[[:space:]]*=' "$conf" > "$conf.synha" || true
printf '%s' "$SYNHA_LINES" >> "$conf.synha"
mv "$conf.synha" "$conf"
touch "$PGDATA/standby.signal"
chown postgres:postgres "$conf" "$PGDATA/standby.signal"
chmod 600 "$conf" "$PGDATA/standby.signal"`)
	if err != nil {
		return fmt.Errorf("write replica configuration: %w", err)
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("write replica configuration: %w", scrub(err, m.opts.ReplicationPassword))
	}
	return nil
}

// Promote makes a replica the primary and waits until it accepts writes.
func (m *Manager) Promote(ctx context.Context) error {
	inRecovery, err := m.InRecovery(ctx)
	if err != nil {
		return err
	}
	if inRecovery {
		m.log.Info("promoting Postgres")
		out, err := m.query(ctx, "SELECT pg_promote(true, 120)")
		if err != nil {
			return fmt.Errorf("promote Postgres: %w", err)
		}
		if out != "t" {
			return errors.New("promote Postgres: promotion did not complete in time")
		}
	}
	for {
		ok, err := m.Writable(ctx)
		if err != nil {
			return err
		}
		if ok {
			// pg_rewind refuses a source that has not yet completed a
			// checkpoint on its new timeline, and the end-of-recovery
			// checkpoint after promotion is spread out. Force one so a
			// former primary can be rewound right away.
			if _, err := m.query(ctx, "CHECKPOINT"); err != nil {
				return fmt.Errorf("checkpoint after promotion: %w", err)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the database did not become writable after promotion: %w", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// Follow makes a stopped database a replica of primary without copying
// data, and starts it. It is correct only when this database has no changes
// the primary lacks: after a clean shutdown in a planned switchover, or
// after a rewind.
func (m *Manager) Follow(ctx context.Context, primary Primary, slot string) error {
	if err := m.requireStopped(ctx, "reconfiguring as a replica"); err != nil {
		return err
	}
	if err := m.writeReplicaConfig(ctx, primary, slot); err != nil {
		return err
	}
	return m.Start(ctx)
}

// RejoinMethod says how a node was brought back as a replica.
type RejoinMethod string

const (
	RejoinRewind     RejoinMethod = "rewind"
	RejoinBaseBackup RejoinMethod = "base backup"
)

// Rejoin turns a former primary into a replica of the current primary,
// discarding changes the current primary does not have. It tries pg_rewind,
// which copies only what differs, and falls back to a full base backup when
// rewind is not possible. Postgres is stopped first if it is running and is
// left running as a replica.
func (m *Manager) Rejoin(ctx context.Context, primary Primary, slot string) (RejoinMethod, error) {
	if err := m.Stop(ctx); err != nil {
		return "", err
	}

	method := RejoinRewind
	if why := m.rewindBlind(ctx, primary, slot); why != "" {
		m.log.Warn("replacing the database with a copy of the primary's instead of rewinding it", "reason", why)
		method = RejoinBaseBackup
		if err := m.BaseBackup(ctx, primary, slot, true); err != nil {
			return "", fmt.Errorf("rejoin by base backup (%s): %w", why, err)
		}
	} else if err := m.rewind(ctx, primary, slot); err != nil {
		m.log.Warn("pg_rewind failed; falling back to a base backup", "error", err)
		method = RejoinBaseBackup
		if err := m.BaseBackup(ctx, primary, slot, true); err != nil {
			return "", fmt.Errorf("rejoin by base backup after rewind failed: %w", err)
		}
	} else if err := m.writeReplicaConfig(ctx, primary, slot); err != nil {
		return "", err
	}

	if err := m.Start(ctx); err != nil {
		return "", err
	}
	return method, nil
}

// rewindBlind says why pg_rewind cannot be trusted with the stopped local
// database, "" when it can: the local control file's timeline is the
// primary's current one, or the primary's cannot be read. pg_rewind compares
// timeline numbers only: on equal numbers it reports "source and target
// cluster are on the same timeline" and changes nothing, also when the two
// databases diverged on that timeline (two promotions that took the same
// number, D45). Only a copy repairs that. A local database without a
// readable control file is left to pg_rewind, which fails, and the copy
// follows.
func (m *Manager) rewindBlind(ctx context.Context, primary Primary, slot string) string {
	cd, err := m.ControlData(ctx)
	if err != nil || cd.Timeline <= 0 {
		return ""
	}
	tl, err := m.primaryTimeline(ctx, primary, slot)
	switch {
	case err != nil:
		return fmt.Sprintf("the primary's timeline could not be read (%v), and pg_rewind cannot see a divergence on one "+
			"timeline", err)
	case tl == cd.Timeline:
		return fmt.Sprintf("this database's last checkpoint is on timeline %d, the primary's current timeline: pg_rewind "+
			"does not compare two histories on one timeline, so changes made here after the two diverged would stay", tl)
	}
	return ""
}

// primaryTimeline is the primary's current timeline: that of the WAL file it
// writes, which a promotion changes at once (the checkpoint's lags it).
func (m *Manager) primaryTimeline(ctx context.Context, primary Primary, slot string) (int, error) {
	res, err := m.oneShot(ctx, "postgres", nil, "psql", "-X", "-A", "-t", "-d", m.conninfo(primary, slot, "postgres"),
		"-c", "SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)")
	if err != nil {
		return 0, fmt.Errorf("run psql: %w", err)
	}
	if err := res.Err(); err != nil {
		return 0, fmt.Errorf("psql: %w", scrub(err, m.opts.ReplicationPassword))
	}
	out := strings.TrimSpace(res.Stdout)
	tl, err := strconv.ParseUint(out, 16, 32)
	if err != nil || tl == 0 {
		return 0, fmt.Errorf("unexpected answer %q", out)
	}
	return int(tl), nil
}

func (m *Manager) rewind(ctx context.Context, primary Primary, slot string) error {
	empty, err := m.DataDirEmpty(ctx)
	if err != nil {
		return err
	}
	if empty {
		return errors.New("data directory is empty, nothing to rewind")
	}
	m.log.Info("rewinding to the current primary", "primary", fmt.Sprintf("%s:%d", primary.Host, primary.Port))
	res, err := m.oneShot(ctx, "postgres", nil,
		"pg_rewind",
		"-D", m.opts.DataDir,
		"--source-server", m.conninfo(primary, slot, "postgres"),
	)
	if err != nil {
		return fmt.Errorf("run pg_rewind: %w", err)
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("pg_rewind: %w", scrub(err, m.opts.ReplicationPassword))
	}
	return nil
}

// ControlData is the part of pg_controldata output the agent uses.
type ControlData struct {
	// State is the cluster state, for example "shut down" or
	// "shut down in recovery".
	State string
	// Checkpoint is the location of the latest checkpoint record. After a
	// clean shutdown of a primary it is the last WAL the primary wrote.
	Checkpoint LSN
	Timeline   int
}

// CleanShutdown reports whether the database was shut down cleanly.
func (c ControlData) CleanShutdown() bool {
	return c.State == "shut down" || c.State == "shut down in recovery"
}

// ControlData reads the control file of the stopped database.
func (m *Manager) ControlData(ctx context.Context) (ControlData, error) {
	if err := m.requireStopped(ctx, "reading the control file"); err != nil {
		return ControlData{}, err
	}
	res, err := m.oneShot(ctx, "postgres", []string{"LC_ALL=C"}, "pg_controldata", "-D", m.opts.DataDir)
	if err != nil {
		return ControlData{}, fmt.Errorf("run pg_controldata: %w", err)
	}
	if err := res.Err(); err != nil {
		return ControlData{}, fmt.Errorf("pg_controldata: %w", err)
	}
	return parseControlData(res.Stdout)
}

func parseControlData(out string) (ControlData, error) {
	var cd ControlData
	var haveState, haveCheckpoint bool
	for _, line := range strings.Split(out, "\n") {
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		val = strings.TrimSpace(val)
		switch strings.TrimSpace(key) {
		case "Database cluster state":
			cd.State, haveState = val, true
		case "Latest checkpoint location":
			lsn, err := ParseLSN(val)
			if err != nil {
				return ControlData{}, err
			}
			cd.Checkpoint, haveCheckpoint = lsn, true
		case "Latest checkpoint's TimeLineID":
			cd.Timeline, _ = strconv.Atoi(val)
		}
	}
	if !haveState || !haveCheckpoint {
		return ControlData{}, errors.New("could not parse pg_controldata output")
	}
	return cd, nil
}

// SetSynchronous makes commits wait for the named standby, or, with an
// empty name, returns to asynchronous replication.
func (m *Manager) SetSynchronous(ctx context.Context, standbySlot string) error {
	value := ""
	if standbySlot != "" {
		value = quoteIdent(standbySlot)
	}
	if _, err := m.query(ctx, "ALTER SYSTEM SET synchronous_standby_names = "+quoteLiteral(value)); err != nil {
		return fmt.Errorf("set synchronous_standby_names: %w", err)
	}
	if _, err := m.query(ctx, "SELECT pg_reload_conf()"); err != nil {
		return fmt.Errorf("reload Postgres configuration: %w", err)
	}
	return nil
}
