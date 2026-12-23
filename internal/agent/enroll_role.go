package agent

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// States of the local Postgres container, as OpenLocalPostgres finds it.
const (
	LocalPostgresNoEngine = "no engine"
	LocalPostgresAbsent   = "absent"
	LocalPostgresStopped  = "stopped"
	LocalPostgresRunning  = "running"
)

// OpenLocalPostgres finds this node's Postgres container through the engine
// and returns a controller for it with the state it is in. The controller is
// nil unless the state is LocalPostgresRunning; the caller closes it. CLI
// commands use it, outside the agent.
func OpenLocalPostgres(ctx context.Context, cfg config.Config, s auto.Secrets) (*postgres.Manager, string, error) {
	eng, err := engine.Discover(ctx, cfg.Runtime.Engine, cfg.Runtime.Socket)
	if err != nil {
		return nil, LocalPostgresNoEngine, fmt.Errorf("no container engine reachable: %w", err)
	}
	ref := engine.Ref{Name: cfg.Postgres.Container, Label: cfg.Postgres.Label}
	c, err := eng.Find(ctx, ref)
	switch {
	case errors.Is(err, engine.ErrNotFound):
		return nil, LocalPostgresAbsent, nil
	case err != nil:
		return nil, "", err
	case !c.Running:
		return nil, LocalPostgresStopped, nil
	}
	pg := postgres.New(eng, postgres.Options{
		Ref: ref, DataDir: cfg.Postgres.DataDir, Database: cfg.Postgres.Database,
		Superuser: cfg.Postgres.Superuser, ReplicationUser: cfg.Postgres.ReplicationUser,
		ReplicationPassword: s.ReplicationPassword,
	})
	return pg, LocalPostgresRunning, nil
}

// EnsureRewindRole creates the pg_rewind role in a Postgres that is already
// running on this node, which is the migration of a manual-mode leader: Patroni
// creates the role itself only when it runs initdb, so on existing data it has
// to exist before Patroni starts. It returns false with a reason, and no error,
// when there is nothing to do yet: no engine, no Postgres container, or one
// that is not running (a new cluster, where Patroni creates every role).
// The reason "this Postgres is a replica" means the node is the standby of a
// cluster that moves from manual mode.
func EnsureRewindRole(ctx context.Context, cfg config.Config, s auto.Secrets) (bool, string, error) {
	pg, state, err := OpenLocalPostgres(ctx, cfg, s)
	switch {
	case state == LocalPostgresNoEngine:
		return false, err.Error(), nil
	case err != nil:
		return false, "", err
	case state == LocalPostgresAbsent:
		return false, "the Postgres container does not exist yet", nil
	case state == LocalPostgresStopped:
		return false, "the Postgres container is not running", nil
	}
	defer closePostgres(pg)
	if err := pg.EnsureRewindRole(ctx, s.RewindUser, s.RewindPassword); err != nil {
		if strings.Contains(err.Error(), "read-only") {
			return false, ReasonReplica, nil
		}
		return false, "", fmt.Errorf("create the rewind role: %w", err)
	}
	return true, "", nil
}

// ReasonReplica is EnsureRewindRole's reason on a standby.
const ReasonReplica = "this Postgres is a replica"

// Inspection is what InspectLocalPostgres found in a running Postgres.
type Inspection struct {
	InRecovery bool
	SysID      string
	// Settings are the current values of auto.CarriedParameters.
	Settings map[string]string
	// SyncNames is synchronous_standby_names and where it comes from.
	SyncNames postgres.SettingSource
	// MD5Roles can log in with an md5 password hash only.
	MD5Roles []string
	// Rewind and Replication are the roles Patroni uses.
	Rewind, Replication postgres.RoleCheck
	// Slots are the replication slots of this Postgres (primary or standby).
	Slots []postgres.Slot
}

// Problems lists what would break Patroni on this database: a role that
// cannot log in with the password synha holds, roles that the scram-sha-256
// lines of Patroni's pg_hba.conf lock out.
func (in Inspection) Problems(cfg config.Config, s auto.Secrets) []string {
	var p []string
	for _, rp := range in.Rewind.Problems(s.RewindUser, false) {
		p = append(p, rp+"; `synha auto ensure-roles` sets it while this Postgres runs")
	}
	for _, rp := range in.Replication.Problems(cfg.Postgres.ReplicationUser, true) {
		p = append(p, rp+"; `synha auto ensure-roles --replication` sets it while this Postgres runs (a streaming standby must then use the same password)")
	}
	if len(in.MD5Roles) > 0 {
		p = append(p, fmt.Sprintf("these roles have md5 password hashes, which Patroni's pg_hba.conf (scram-sha-256) does not accept, "+
			"so they could not log in, Synapse included: %s. Set each password again as SCRAM: in psql, "+
			"SET password_encryption = 'scram-sha-256'; then \\password <role> (or ALTER ROLE <role> PASSWORD '<the same password>')",
			strings.Join(in.MD5Roles, ", ")))
	}
	return p
}

// InspectLocalPostgres reads, from this node's running Postgres, everything
// adoption by Patroni depends on. The passwords in s are compared with the
// stored SCRAM verifiers and never sent.
func InspectLocalPostgres(ctx context.Context, cfg config.Config, s auto.Secrets) (Inspection, string, error) {
	var in Inspection
	pg, state, err := OpenLocalPostgres(ctx, cfg, s)
	if err != nil || state != LocalPostgresRunning {
		return in, state, err
	}
	defer closePostgres(pg)
	if in.InRecovery, err = pg.InRecovery(ctx); err != nil {
		return in, state, err
	}
	if in.SysID, err = pg.SystemIdentifier(ctx); err != nil {
		return in, state, err
	}
	if in.Settings, err = pg.Settings(ctx, auto.CarriedParameters); err != nil {
		return in, state, err
	}
	src, err := pg.SettingSources(ctx, []string{"synchronous_standby_names"})
	if err != nil {
		return in, state, err
	}
	in.SyncNames = src["synchronous_standby_names"]
	if in.MD5Roles, err = pg.MD5Roles(ctx); err != nil {
		return in, state, err
	}
	if in.Rewind, err = pg.CheckRole(ctx, s.RewindUser, s.RewindPassword, true); err != nil {
		return in, state, err
	}
	if in.Replication, err = pg.CheckRole(ctx, cfg.Postgres.ReplicationUser, s.ReplicationPassword, false); err != nil {
		return in, state, err
	}
	if in.Slots, err = pg.Slots(ctx); err != nil {
		return in, state, err
	}
	return in, state, nil
}

// LocalPostgresDisk looks at the local Postgres container's data volume
// (D37), which works while the database itself is down.
func LocalPostgresDisk(ctx context.Context, cfg config.Config, s auto.Secrets) (postgres.Disk, string, error) {
	pg, state, err := OpenLocalPostgres(ctx, cfg, s)
	if err != nil || state != LocalPostgresRunning {
		return postgres.Disk{}, state, err
	}
	defer closePostgres(pg)
	d, err := pg.Disk(ctx)
	return d, state, err
}

// DiskRow grades a look at the data volume for `auto check`: "ok", "warn"
// or "fail", and why.
func DiskRow(d postgres.Disk) (string, string) {
	lvl, msg := diskVerdict(d)
	free := fmt.Sprintf("%s of %s free", byteSize(d.AvailBytes), byteSize(d.SizeBytes))
	switch {
	case lvl >= diskAlmostFull:
		return "fail", msg
	case lvl == diskLow:
		return "warn", msg
	case lvl == diskUnknown:
		return "warn", "df reported no size for the data directory"
	case !d.Probed:
		return "ok", free + "; no test write (the data directory holds no database yet)"
	}
	return "ok", free + ", a test write of one block worked"
}

// DropLegacySlots drops manual mode's inactive replication slots (one per
// data member, synha_<node>) in this node's running Postgres. Patroni
// ignores them (ignore_slots), so they would hold WAL until
// max_slot_wal_keep_size.
func DropLegacySlots(ctx context.Context, cfg config.Config, s auto.Secrets) ([]string, error) {
	pg, state, err := OpenLocalPostgres(ctx, cfg, s)
	if err != nil {
		return nil, err
	}
	if state != LocalPostgresRunning {
		return nil, fmt.Errorf("the Postgres container is %s", state)
	}
	defer closePostgres(pg)
	var names []string
	for _, m := range cfg.Auto.Members {
		if m.Role == config.RoleData {
			names = append(names, postgres.SlotName(m.NodeID))
		}
	}
	return pg.DropInactiveSlots(ctx, names)
}

// guardPath is where the Patroni image installs its start guard; a container
// that has it runs the Patroni image.
const guardPath = "/usr/local/lib/synha/guard.py"

// LocalPatroniRunning reports whether this node's Postgres container runs and
// is the Patroni image, whose Patroni (or its start guard, which becomes
// Patroni) may then act on etcd. A plain Postgres container, a stopped one or
// none is false. The witness has no Postgres container: false. An error means
// it could not be told.
func LocalPatroniRunning(ctx context.Context, cfg config.Config) (bool, error) {
	if self, ok := cfg.Self(); ok && self.Role != config.RoleData {
		return false, nil
	}
	eng, err := engine.Discover(ctx, cfg.Runtime.Engine, cfg.Runtime.Socket)
	if err != nil {
		return false, fmt.Errorf("no container engine reachable: %w", err)
	}
	return localPatroniRunning(ctx, eng, cfg)
}

func localPatroniRunning(ctx context.Context, eng engine.Engine, cfg config.Config) (bool, error) {
	c, err := eng.Find(ctx, engine.Ref{Name: cfg.Postgres.Container, Label: cfg.Postgres.Label})
	switch {
	case errors.Is(err, engine.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	case !c.Running:
		return false, nil
	}
	res, err := eng.Exec(ctx, c.ID, engine.ExecOptions{Cmd: []string{"test", "-e", guardPath}})
	if err != nil {
		return false, fmt.Errorf("look into the Postgres container %s: %w", c.Name, err)
	}
	return res.ExitCode == 0, nil
}
