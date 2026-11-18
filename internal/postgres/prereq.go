package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// MinServerVersion is the oldest supported PostgreSQL, as server_version_num.
const MinServerVersion = 140000

// Fix says what it takes to make a failed check pass.
type Fix int

const (
	// FixNone means synha cannot fix it; the operator must.
	FixNone Fix = iota
	// FixOnline can be applied without interrupting Postgres.
	FixOnline
	// FixRestart is applied by synha but takes effect only after Postgres
	// restarts.
	FixRestart
)

// Check is one replication prerequisite.
type Check struct {
	Name   string
	OK     bool
	Detail string
	Fix    Fix

	apply func(ctx context.Context) error
}

// Prereqs is the result of checking a Postgres for replication readiness.
type Prereqs struct {
	Checks []Check
}

// Failed returns the checks that did not pass.
func (p Prereqs) Failed() []Check {
	var out []Check
	for _, c := range p.Checks {
		if !c.OK {
			out = append(out, c)
		}
	}
	return out
}

// Unfixable returns failed checks that the operator must resolve.
func (p Prereqs) Unfixable() []Check {
	var out []Check
	for _, c := range p.Failed() {
		if c.Fix == FixNone {
			out = append(out, c)
		}
	}
	return out
}

// NeedsRestart reports whether fixing the failures requires a restart.
func (p Prereqs) NeedsRestart() bool {
	for _, c := range p.Failed() {
		if c.Fix == FixRestart {
			return true
		}
	}
	return false
}

// CheckOptions say what to check for.
type CheckOptions struct {
	// StandbySlot is the replication slot the standby will use. Empty
	// skips the slot check, for example before the standby's name is known.
	StandbySlot string
	// MaxSlotWALKeepSize is the wanted cap on WAL retained for a slot.
	MaxSlotWALKeepSize string
}

// CheckPrereqs inspects a running primary for everything replication,
// rewind and Synapse itself depend on.
func (m *Manager) CheckPrereqs(ctx context.Context, opts CheckOptions) (Prereqs, error) {
	rows, err := m.rows(ctx, `SELECT name, setting FROM pg_settings WHERE name IN (
		'server_version_num','wal_level','wal_log_hints','data_checksums','max_wal_senders',
		'max_replication_slots','hot_standby','max_slot_wal_keep_size','listen_addresses')`)
	if err != nil {
		return Prereqs{}, fmt.Errorf("read Postgres settings: %w", err)
	}
	set := map[string]string{}
	for _, r := range rows {
		if len(r) == 2 {
			set[r[0]] = r[1]
		}
	}
	atoi := func(name string) int {
		n, _ := strconv.Atoi(set[name])
		return n
	}
	alter := func(name, value string) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := m.query(ctx, fmt.Sprintf("ALTER SYSTEM SET %s = %s", quoteIdent(name), quoteLiteral(value)))
			return err
		}
	}

	var p Prereqs
	add := func(c Check) { p.Checks = append(p.Checks, c) }

	ver := atoi("server_version_num")
	add(Check{
		Name:   "PostgreSQL version",
		OK:     ver >= MinServerVersion,
		Detail: fmt.Sprintf("server is %d.%d; 14 or later is required", ver/10000, ver%10000),
	})

	add(Check{
		Name:   "wal_level",
		OK:     set["wal_level"] == "replica" || set["wal_level"] == "logical",
		Detail: fmt.Sprintf("is %q; replication needs \"replica\"", set["wal_level"]),
		Fix:    FixRestart,
		apply:  alter("wal_level", "replica"),
	})

	add(Check{
		Name: "wal_log_hints or data checksums",
		OK:   set["wal_log_hints"] == "on" || set["data_checksums"] == "on",
		Detail: "neither is enabled; one is required so a former leader can be rewound " +
			"instead of rebuilt",
		Fix:   FixRestart,
		apply: alter("wal_log_hints", "on"),
	})

	add(Check{
		Name:   "max_wal_senders",
		OK:     atoi("max_wal_senders") >= 3,
		Detail: fmt.Sprintf("is %s; at least 3 is required", set["max_wal_senders"]),
		Fix:    FixRestart,
		apply:  alter("max_wal_senders", "10"),
	})

	add(Check{
		Name:   "max_replication_slots",
		OK:     atoi("max_replication_slots") >= 2,
		Detail: fmt.Sprintf("is %s; at least 2 is required", set["max_replication_slots"]),
		Fix:    FixRestart,
		apply:  alter("max_replication_slots", "10"),
	})

	add(Check{
		Name:   "hot_standby",
		OK:     set["hot_standby"] == "on",
		Detail: "is off; the standby must accept read-only queries so synha can monitor it",
		Fix:    FixRestart,
		apply:  alter("hot_standby", "on"),
	})

	listen := set["listen_addresses"]
	add(Check{
		Name:   "listen_addresses",
		OK:     listen != "" && listen != "localhost" && listen != "127.0.0.1",
		Detail: fmt.Sprintf("is %q; Postgres must listen on an address the standby can reach", listen),
		Fix:    FixRestart,
		apply:  alter("listen_addresses", "*"),
	})

	if opts.MaxSlotWALKeepSize != "" {
		add(Check{
			Name: "max_slot_wal_keep_size",
			OK:   set["max_slot_wal_keep_size"] != "-1",
			Detail: "is unlimited; a standby that stays offline would make the leader keep WAL " +
				"until its disk fills",
			Fix: FixOnline,
			apply: func(ctx context.Context) error {
				if err := alter("max_slot_wal_keep_size", opts.MaxSlotWALKeepSize)(ctx); err != nil {
					return err
				}
				_, err := m.query(ctx, "SELECT pg_reload_conf()")
				return err
			},
		})
	}

	// Synapse requires UTF8 with the C collation and refuses anything else.
	dbRow, err := m.query(ctx, fmt.Sprintf(
		"SELECT pg_encoding_to_char(encoding), datcollate, datctype FROM pg_database WHERE datname = %s",
		quoteLiteral(m.opts.Database)))
	if err != nil {
		return Prereqs{}, fmt.Errorf("read database properties: %w", err)
	}
	switch cols := strings.Split(dbRow, fieldSep); {
	case dbRow == "":
		add(Check{Name: "Synapse database", Detail: fmt.Sprintf("database %q does not exist", m.opts.Database)})
	case len(cols) == 3:
		add(Check{
			Name: "Synapse database encoding and collation",
			OK:   cols[0] == "UTF8" && cols[1] == "C" && cols[2] == "C",
			Detail: fmt.Sprintf("database %q has encoding %s, collation %s, ctype %s; Synapse requires UTF8 with C collation and ctype. "+
				"This cannot be changed in place: the database must be dumped and restored into one created with the right settings",
				m.opts.Database, cols[0], cols[1], cols[2]),
		})
	}

	roleOK, err := m.query(ctx, fmt.Sprintf(
		"SELECT rolreplication AND rolcanlogin FROM pg_roles WHERE rolname = %s", quoteLiteral(m.opts.ReplicationUser)))
	if err != nil {
		return Prereqs{}, fmt.Errorf("read replication role: %w", err)
	}
	add(Check{
		Name:   "replication role",
		OK:     roleOK == "t",
		Detail: fmt.Sprintf("role %q does not exist or lacks REPLICATION and LOGIN", m.opts.ReplicationUser),
		Fix:    FixOnline,
		apply:  m.EnsureReplicationRole,
	})

	hbaOK, err := m.hbaAllows(ctx)
	if err != nil {
		return Prereqs{}, err
	}
	add(Check{
		Name:   "host-based access for replication",
		OK:     hbaOK,
		Detail: fmt.Sprintf("pg_hba.conf does not let %q connect for replication and rewind", m.opts.ReplicationUser),
		Fix:    FixOnline,
		apply:  m.ensureHBA,
	})

	if opts.StandbySlot != "" {
		n, err := m.query(ctx, fmt.Sprintf(
			"SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s AND slot_type = 'physical'",
			quoteLiteral(opts.StandbySlot)))
		if err != nil {
			return Prereqs{}, fmt.Errorf("read replication slots: %w", err)
		}
		add(Check{
			Name:   "replication slot",
			OK:     n == "1",
			Detail: fmt.Sprintf("slot %q does not exist", opts.StandbySlot),
			Fix:    FixOnline,
			apply:  func(ctx context.Context) error { return m.EnsureSlot(ctx, opts.StandbySlot) },
		})
	}

	return p, nil
}

// ApplyPrereqs applies every fixable failed check. restart reports whether
// Postgres must be restarted for the changes to take effect; the caller
// decides when, after asking the operator.
func (m *Manager) ApplyPrereqs(ctx context.Context, p Prereqs) (restart bool, err error) {
	for _, c := range p.Failed() {
		if c.Fix == FixNone || c.apply == nil {
			continue
		}
		m.log.Info("applying replication prerequisite", "check", c.Name)
		if err := c.apply(ctx); err != nil {
			return restart, fmt.Errorf("apply %q: %w", c.Name, err)
		}
		if c.Fix == FixRestart {
			restart = true
		}
	}
	return restart, nil
}

// EnsureReplicationRole creates the replication role if needed, sets its
// password to the configured one, and grants what pg_rewind requires.
func (m *Manager) EnsureReplicationRole(ctx context.Context) error {
	role := quoteIdent(m.opts.ReplicationUser)
	// The password itself never leaves this process: the statement carries
	// its SCRAM verifier, which Postgres stores as it is. psql -c puts the
	// statement on the exec command line, and Postgres evaluates
	// log_statement once for the whole -c string, before the SET below runs,
	// so the SET alone would not keep it out of the log.
	verifier, err := SCRAMVerifier(m.opts.ReplicationPassword)
	if err != nil {
		return err
	}
	sql := fmt.Sprintf(`
SET log_statement = 'none';
SET log_min_duration_statement = -1;
DO $synha$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = %[1]s) THEN
    CREATE ROLE %[2]s;
  END IF;
END
$synha$;
ALTER ROLE %[2]s WITH REPLICATION LOGIN PASSWORD %[3]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_dir(text, boolean, boolean) TO %[2]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_stat_file(text, boolean) TO %[2]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text) TO %[2]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean) TO %[2]s;
`, quoteLiteral(m.opts.ReplicationUser), role, quoteLiteral(verifier))
	// One-shot exec: the SETs above must not outlive this call.
	if _, err := m.queryOnce(ctx, sql); err != nil {
		return fmt.Errorf("set up replication role: %w", scrub(err, m.opts.ReplicationPassword))
	}
	return nil
}

// EnsureRewindRole creates or updates the role that pg_rewind connects as
// under Patroni, with the four function grants pg_rewind needs and nothing
// more. Patroni creates this role itself only when it initialises a new
// database; on an existing one it has to be there before Patroni starts.
func (m *Manager) EnsureRewindRole(ctx context.Context, user, password string) error {
	if user == "" || password == "" {
		return errors.New("the rewind role needs a name and a password")
	}
	role := quoteIdent(user)
	// As in EnsureReplicationRole, only the SCRAM verifier is sent.
	verifier, err := SCRAMVerifier(password)
	if err != nil {
		return err
	}
	sql := fmt.Sprintf(`
SET log_statement = 'none';
SET log_min_duration_statement = -1;
DO $synha$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = %[1]s) THEN
    CREATE ROLE %[2]s;
  END IF;
END
$synha$;
ALTER ROLE %[2]s WITH LOGIN NOREPLICATION PASSWORD %[3]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_dir(text, boolean, boolean) TO %[2]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_stat_file(text, boolean) TO %[2]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text) TO %[2]s;
GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean) TO %[2]s;
`, quoteLiteral(user), role, quoteLiteral(verifier))
	// One-shot exec: the SETs above must not outlive this call.
	if _, err := m.queryOnce(ctx, sql); err != nil {
		return fmt.Errorf("set up rewind role: %w", scrub(err, password))
	}
	return nil
}

// scrub removes a secret from an error message.
func scrub(err error, secret string) error {
	if err == nil || secret == "" || !strings.Contains(err.Error(), secret) {
		return err
	}
	return fmt.Errorf("%s", strings.ReplaceAll(err.Error(), secret, "[redacted]"))
}

// EnsureSlot creates the physical replication slot if it does not exist.
// The slot reserves WAL immediately so a base backup that takes a while can
// still catch up.
//
// A slot that exists but was invalidated (wal_status "lost": the standby
// fell further behind than max_slot_wal_keep_size allows) can never be
// used again, so an inactive invalidated slot is dropped and created anew.
// The standby then needs a rebuild, which rejoin does. A healthy slot, or
// one a walsender is using, is left alone.
func (m *Manager) EnsureSlot(ctx context.Context, slot string) error {
	lit := quoteLiteral(slot)
	dropped, err := m.query(ctx, fmt.Sprintf(`
SELECT count(pg_drop_replication_slot(slot_name)) FROM pg_replication_slots
WHERE slot_name = %s AND slot_type = 'physical' AND wal_status = 'lost' AND NOT active`, lit))
	if err != nil {
		return fmt.Errorf("drop invalidated replication slot %s: %w", slot, err)
	}
	if dropped != "0" {
		m.log.Warn("replication slot was invalidated; recreated it, so the standby must be rebuilt", "slot", slot)
	}
	_, err = m.query(ctx, fmt.Sprintf(`
SELECT pg_create_physical_replication_slot(%[1]s, true)
WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = %[1]s)`, lit))
	if err != nil {
		return fmt.Errorf("create replication slot %s: %w", slot, err)
	}
	return nil
}

// DropSlot removes a replication slot, releasing the WAL it retains.
func (m *Manager) DropSlot(ctx context.Context, slot string) error {
	_, err := m.query(ctx, fmt.Sprintf(`
SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
WHERE slot_name = %s AND NOT active`, quoteLiteral(slot)))
	if err != nil {
		return fmt.Errorf("drop replication slot %s: %w", slot, err)
	}
	return nil
}

// hbaAllows reports whether pg_hba.conf has host rules that let the
// replication role connect both for replication and to the postgres
// database, which pg_rewind uses. Rules for loopback addresses do not count:
// the stock Docker image trusts replication from 127.0.0.1 only, which the
// standby cannot use.
func (m *Manager) hbaAllows(ctx context.Context) (bool, error) {
	out, err := m.query(ctx, fmt.Sprintf(`
SELECT
  bool_or('replication' = ANY(database)),
  bool_or('postgres' = ANY(database) OR 'all' = ANY(database))
FROM pg_hba_file_rules
WHERE error IS NULL
  AND type LIKE 'host%%'
  AND auth_method NOT IN ('reject')
  AND (address IS NULL OR address NOT IN ('127.0.0.1', '::1', 'localhost'))
  AND (%s = ANY(user_name) OR 'all' = ANY(user_name))`, quoteLiteral(m.opts.ReplicationUser)))
	if err != nil {
		return false, fmt.Errorf("read pg_hba rules: %w", err)
	}
	cols := strings.Split(out, fieldSep)
	return len(cols) == 2 && cols[0] == "t" && cols[1] == "t", nil
}

const (
	hbaBegin = "# BEGIN synha (managed by matrix-synapse-ha; do not edit this block)"
	hbaEnd   = "# END synha"
)

// ensureHBA appends a marked block to pg_hba.conf granting the replication
// role password-authenticated access, then reloads the configuration.
//
// The rules accept any source address. The agent cannot know which address
// Postgres will see for the peer, because container networking usually
// rewrites it. Reachability of the Postgres port is the operator's control:
// it must be exposed only on the private link.
func (m *Manager) ensureHBA(ctx context.Context) error {
	hbaFile, err := m.query(ctx, "SHOW hba_file")
	if err != nil {
		return fmt.Errorf("locate pg_hba.conf: %w", err)
	}
	ct, err := m.container(ctx)
	if err != nil {
		return err
	}
	block := strings.Join([]string{
		hbaBegin,
		fmt.Sprintf("host replication %s all scram-sha-256", hbaQuote(m.opts.ReplicationUser)),
		fmt.Sprintf("host postgres    %s all scram-sha-256", hbaQuote(m.opts.ReplicationUser)),
		hbaEnd,
	}, "\n")
	res, err := m.eng.Exec(ctx, ct.ID, engine.ExecOptions{
		Cmd: []string{"sh", "-c", `
set -eu
if ! grep -qF "$SYNHA_BEGIN" "$SYNHA_HBA"; then
  printf '\n%s\n' "$SYNHA_BLOCK" >> "$SYNHA_HBA"
fi`},
		Env: []string{"SYNHA_HBA=" + hbaFile, "SYNHA_BEGIN=" + hbaBegin, "SYNHA_BLOCK=" + block},
	})
	if err != nil {
		return fmt.Errorf("edit pg_hba.conf: %w", err)
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("edit pg_hba.conf: %w", err)
	}
	if _, err := m.query(ctx, "SELECT pg_reload_conf()"); err != nil {
		return fmt.Errorf("reload Postgres configuration: %w", err)
	}
	return nil
}

// hbaQuote quotes a name for pg_hba.conf.
func hbaQuote(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}
