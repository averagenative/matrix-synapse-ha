package postgres

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// rewindFunctions are the functions pg_rewind needs EXECUTE on when it does
// not connect as a superuser (EnsureRewindRole grants them).
var rewindFunctions = []string{
	"pg_catalog.pg_ls_dir(text, boolean, boolean)",
	"pg_catalog.pg_stat_file(text, boolean)",
	"pg_catalog.pg_read_binary_file(text)",
	"pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean)",
}

// SystemIdentifier returns the database system identifier from pg_control,
// the value Patroni records as the cluster's identity in etcd.
func (m *Manager) SystemIdentifier(ctx context.Context) (string, error) {
	out, err := m.query(ctx, "SELECT system_identifier FROM pg_control_system()")
	if err != nil {
		return "", fmt.Errorf("read the system identifier: %w", err)
	}
	return strings.TrimSpace(out), nil
}

// Settings returns current_setting(name) for each of names that exists, in
// the units Postgres shows them (for example "128MB"), which is also valid
// input for a configuration file.
func (m *Manager) Settings(ctx context.Context, names []string) (map[string]string, error) {
	if len(names) == 0 {
		return map[string]string{}, nil
	}
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = quoteLiteral(n)
	}
	rows, err := m.rows(ctx, "SELECT name, current_setting(name) FROM pg_settings WHERE name IN ("+strings.Join(quoted, ",")+") ORDER BY name")
	if err != nil {
		return nil, fmt.Errorf("read settings: %w", err)
	}
	out := map[string]string{}
	for _, r := range rows {
		if len(r) == 2 {
			out[r[0]] = r[1]
		}
	}
	return out, nil
}

// SettingSource is where a setting's current value comes from.
type SettingSource struct {
	Value  string
	Source string // pg_settings.source: default, configuration file, command line, ...
	File   string // pg_settings.sourcefile; empty when not from a file
}

// SettingSources returns value and source of each of names that exists.
func (m *Manager) SettingSources(ctx context.Context, names []string) (map[string]SettingSource, error) {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = quoteLiteral(n)
	}
	rows, err := m.rows(ctx, "SELECT name, current_setting(name), source, COALESCE(sourcefile, '') FROM pg_settings WHERE name IN ("+
		strings.Join(quoted, ",")+") ORDER BY name")
	if err != nil {
		return nil, fmt.Errorf("read settings: %w", err)
	}
	out := map[string]SettingSource{}
	for _, r := range rows {
		if len(r) == 4 {
			out[r[0]] = SettingSource{Value: r[1], Source: r[2], File: r[3]}
		}
	}
	return out, nil
}

// MD5Roles lists the roles that can log in and whose stored password is an
// md5 hash. A scram-sha-256 line in pg_hba.conf does not let them in.
func (m *Manager) MD5Roles(ctx context.Context) ([]string, error) {
	rows, err := m.rows(ctx, "SELECT rolname FROM pg_authid WHERE rolcanlogin AND rolpassword LIKE 'md5%' ORDER BY rolname")
	if err != nil {
		return nil, fmt.Errorf("read role passwords: %w", err)
	}
	var out []string
	for _, r := range rows {
		if len(r) > 0 && r[0] != "" {
			out = append(out, r[0])
		}
	}
	return out, nil
}

// RoleCheck is what CheckRole found about one role.
type RoleCheck struct {
	Exists      bool
	CanLogin    bool
	Replication bool
	// PasswordOK is whether the stored SCRAM verifier matches the password
	// synha holds. PasswordProblem says why not.
	PasswordOK      bool
	PasswordProblem string
	// Expired is true when rolvaliduntil lies in the past.
	Expired bool
	// MissingGrants are the pg_rewind functions the role cannot execute
	// (only checked with rewindGrants).
	MissingGrants []string
}

// Problems describes everything that would stop the role from doing its job,
// or nil.
func (rc RoleCheck) Problems(role string, needReplication bool) []string {
	if !rc.Exists {
		return []string{fmt.Sprintf("role %s does not exist", role)}
	}
	var p []string
	if !rc.CanLogin {
		p = append(p, fmt.Sprintf("role %s cannot log in (NOLOGIN)", role))
	}
	if needReplication && !rc.Replication {
		p = append(p, fmt.Sprintf("role %s lacks REPLICATION", role))
	}
	if rc.Expired {
		p = append(p, fmt.Sprintf("the password of role %s has expired (VALID UNTIL)", role))
	}
	if !rc.PasswordOK {
		p = append(p, fmt.Sprintf("role %s: %s", role, rc.PasswordProblem))
	}
	if len(rc.MissingGrants) > 0 {
		p = append(p, fmt.Sprintf("role %s cannot execute %s, which pg_rewind needs", role, strings.Join(rc.MissingGrants, ", ")))
	}
	return p
}

// CheckRole inspects role through pg_authid (as the superuser, over the
// local socket): whether it exists and can log in, and whether its stored
// SCRAM verifier matches password. The password is never sent to Postgres.
// With rewindGrants it also checks the function grants pg_rewind needs.
func (m *Manager) CheckRole(ctx context.Context, role, password string, rewindGrants bool) (RoleCheck, error) {
	var rc RoleCheck
	q := fmt.Sprintf(`SELECT rolcanlogin, rolreplication, COALESCE(rolpassword, ''), COALESCE(rolvaliduntil < now(), false)
FROM pg_authid WHERE rolname = %s`, quoteLiteral(role))
	row, err := m.query(ctx, q)
	if err != nil {
		return rc, fmt.Errorf("read role %s: %w", role, err)
	}
	if row == "" {
		return rc, nil
	}
	cols := strings.Split(row, fieldSep)
	if len(cols) != 4 {
		return rc, fmt.Errorf("read role %s: unexpected output", role)
	}
	rc.Exists = true
	rc.CanLogin, rc.Replication, rc.Expired = cols[0] == "t", cols[1] == "t", cols[3] == "t"
	switch stored := cols[2]; {
	case stored == "":
		rc.PasswordProblem = "has no password"
	case strings.HasPrefix(stored, "md5"):
		rc.PasswordProblem = "its password is stored as an md5 hash, which the scram-sha-256 lines in pg_hba.conf do not accept"
	default:
		ok, verr := VerifySCRAM(stored, password)
		switch {
		case verr != nil:
			rc.PasswordProblem = "its stored password cannot be checked: " + verr.Error()
		case !ok:
			rc.PasswordProblem = "its password differs from the one in synha's secrets"
		default:
			rc.PasswordOK = true
		}
	}
	if rewindGrants {
		for _, fn := range rewindFunctions {
			out, err := m.query(ctx, fmt.Sprintf("SELECT has_function_privilege(%s, %s, 'EXECUTE')", quoteLiteral(role), quoteLiteral(fn)))
			if err != nil {
				return rc, fmt.Errorf("check grants of %s: %w", role, err)
			}
			if out != "t" {
				rc.MissingGrants = append(rc.MissingGrants, fn)
			}
		}
	}
	return rc, nil
}

// DropInactiveSlots drops the physical replication slots among names that
// exist and are not in use, and returns the names it dropped. It works on a
// primary and on a standby.
func (m *Manager) DropInactiveSlots(ctx context.Context, names []string) ([]string, error) {
	if len(names) == 0 {
		return nil, nil
	}
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = quoteLiteral(n)
	}
	rows, err := m.rows(ctx, "SELECT slot_name FROM pg_replication_slots WHERE slot_type = 'physical' AND NOT active AND slot_name IN ("+
		strings.Join(quoted, ",")+") ORDER BY slot_name")
	if err != nil {
		return nil, fmt.Errorf("read replication slots: %w", err)
	}
	var dropped []string
	for _, r := range rows {
		if len(r) == 0 || r[0] == "" {
			continue
		}
		if _, err := m.query(ctx, "SELECT pg_drop_replication_slot("+quoteLiteral(r[0])+")"); err != nil {
			return dropped, fmt.Errorf("drop replication slot %s: %w", r[0], err)
		}
		dropped = append(dropped, r[0])
	}
	return dropped, nil
}

// Slots lists the physical replication slots on a primary or a standby. On a
// standby, retained WAL is measured from the last replayed position.
func (m *Manager) Slots(ctx context.Context) ([]Slot, error) {
	rows, err := m.rows(ctx, `
SELECT slot_name, active, COALESCE(wal_status, ''),
       COALESCE(pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END,
                                restart_lsn), 0)::bigint,
       COALESCE(safe_wal_size, -1)
FROM pg_replication_slots WHERE slot_type = 'physical' ORDER BY slot_name`)
	if err != nil {
		return nil, fmt.Errorf("read replication slots: %w", err)
	}
	var out []Slot
	for _, c := range rows {
		if len(c) != 5 {
			continue
		}
		retained, _ := strconv.ParseInt(c[3], 10, 64)
		safe, _ := strconv.ParseInt(c[4], 10, 64)
		out = append(out, Slot{Name: c[0], Active: c[1] == "t", WALStatus: c[2], RetainedBytes: retained, SafeBytes: safe})
	}
	return out, nil
}

// knownTimelineSQL reads the timelines this node knows: the latest
// checkpoint's, the minimum recovery point's, and the highest history file in
// pg_wal (another node's promotion this node fetched, or a placeholder for a
// number another node reserved; design D45).
const knownTimelineSQL = `SELECT (SELECT timeline_id FROM pg_control_checkpoint()),
  (SELECT min_recovery_end_timeline FROM pg_control_recovery()),
  COALESCE((SELECT max(name) FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{8}\.history$'), '')`

// KnownTimeline returns the highest timeline number this node knows of. The
// agents raise the cluster's timeline reservation to it (design D45).
func (m *Manager) KnownTimeline(ctx context.Context) (int64, error) {
	rows, err := m.rows(ctx, knownTimelineSQL)
	if err != nil {
		return 0, fmt.Errorf("read the known timelines: %w", err)
	}
	return parseKnownTimeline(rows)
}

func parseKnownTimeline(rows [][]string) (int64, error) {
	if len(rows) != 1 || len(rows[0]) != 3 {
		return 0, fmt.Errorf("unexpected known timelines output %v", rows)
	}
	var best int64
	for i, v := range rows[0] {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		base := 10
		if i == 2 {
			v, base = strings.TrimSuffix(v, ".history"), 16
		}
		n, err := strconv.ParseInt(v, base, 64)
		if err != nil {
			return 0, fmt.Errorf("unexpected known timelines output %v: %w", rows, err)
		}
		best = max(best, n)
	}
	if best < 1 {
		return 0, fmt.Errorf("no timeline in %v", rows)
	}
	return best, nil
}
