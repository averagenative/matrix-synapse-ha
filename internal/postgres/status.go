package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Status describes replication as seen from the local Postgres.
type Status struct {
	Running    bool
	InRecovery bool
	Timeline   int

	// Primary side.
	CurrentLSN LSN
	Replicas   []Replica
	Slots      []Slot
	// SynchronousNames is synchronous_standby_names; empty means
	// asynchronous replication.
	SynchronousNames string

	// Replica side.
	ReceiveLSN LSN
	ReplayLSN  LSN
	// Streaming is whether the WAL receiver is connected to the primary.
	Streaming bool
	// ReplayAge is how long ago the last replayed transaction committed on
	// the primary. It grows while the primary is idle, so it is an upper
	// bound on lag, not a measure of it.
	ReplayAge time.Duration
}

// Replica is a standby connected to this primary.
type Replica struct {
	Name      string // application_name, which is the standby's slot name
	State     string // streaming, catchup, ...
	SyncState string // async, sync, potential, quorum
	LagBytes  int64
	ReplayLag time.Duration
}

// Slot is a replication slot on this primary.
type Slot struct {
	Name          string
	Active        bool
	WALStatus     string // reserved, extended, unreserved, lost
	RetainedBytes int64
	// SafeBytes is how much more WAL can be written before the slot is at
	// risk of invalidation; negative means no limit applies.
	SafeBytes int64
}

// Status collects replication state. A stopped container yields a Status
// with Running false and no error.
func (m *Manager) Status(ctx context.Context) (Status, error) {
	var st Status
	inRecovery, err := m.InRecovery(ctx)
	if errors.Is(err, ErrNotRunning) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	st.Running = true
	st.InRecovery = inRecovery

	if inRecovery {
		row, err := m.rows(ctx, `
SELECT
  COALESCE(pg_last_wal_receive_lsn()::text, '0/0'),
  COALESCE(pg_last_wal_replay_lsn()::text, '0/0'),
  COALESCE((SELECT status = 'streaming' FROM pg_stat_wal_receiver), false),
  COALESCE(EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()), -1),
  (SELECT timeline_id FROM pg_control_checkpoint())`)
		if err != nil {
			return st, fmt.Errorf("read replica status: %w", err)
		}
		if len(row) != 1 || len(row[0]) != 5 {
			return st, fmt.Errorf("unexpected replica status output %v", row)
		}
		c := row[0]
		st.ReceiveLSN, _ = ParseLSN(c[0])
		st.ReplayLSN, _ = ParseLSN(c[1])
		st.Streaming = c[2] == "t"
		st.ReplayAge = seconds(c[3])
		st.Timeline, _ = strconv.Atoi(c[4])
		return st, nil
	}

	row, err := m.rows(ctx, `
SELECT pg_current_wal_lsn()::text,
       current_setting('synchronous_standby_names'),
       (SELECT timeline_id FROM pg_control_checkpoint())`)
	if err != nil {
		return st, fmt.Errorf("read primary status: %w", err)
	}
	if len(row) != 1 || len(row[0]) != 3 {
		return st, fmt.Errorf("unexpected primary status output %v", row)
	}
	st.CurrentLSN, _ = ParseLSN(row[0][0])
	st.SynchronousNames = row[0][1]
	st.Timeline, _ = strconv.Atoi(row[0][2])

	reps, err := m.rows(ctx, `
SELECT application_name, state, sync_state,
       COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn), -1)::bigint,
       COALESCE(EXTRACT(EPOCH FROM replay_lag), -1)
FROM pg_stat_replication ORDER BY application_name`)
	if err != nil {
		return st, fmt.Errorf("read connected replicas: %w", err)
	}
	for _, c := range reps {
		if len(c) != 5 {
			continue
		}
		lag, _ := strconv.ParseInt(c[3], 10, 64)
		st.Replicas = append(st.Replicas, Replica{
			Name: c[0], State: c[1], SyncState: c[2], LagBytes: lag, ReplayLag: seconds(c[4]),
		})
	}

	slots, err := m.rows(ctx, `
SELECT slot_name, active, COALESCE(wal_status, ''),
       COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::bigint,
       COALESCE(safe_wal_size, -1)
FROM pg_replication_slots WHERE slot_type = 'physical' ORDER BY slot_name`)
	if err != nil {
		return st, fmt.Errorf("read replication slots: %w", err)
	}
	for _, c := range slots {
		if len(c) != 5 {
			continue
		}
		retained, _ := strconv.ParseInt(c[3], 10, 64)
		safe, _ := strconv.ParseInt(c[4], 10, 64)
		st.Slots = append(st.Slots, Slot{
			Name: c[0], Active: c[1] == "t", WALStatus: c[2], RetainedBytes: retained, SafeBytes: safe,
		})
	}
	return st, nil
}

func seconds(s string) time.Duration {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || f < 0 {
		return -1
	}
	return time.Duration(f * float64(time.Second))
}

// Replica returns the connected standby with the given slot name.
func (s Status) Replica(slot string) (Replica, bool) {
	for _, r := range s.Replicas {
		if r.Name == slot {
			return r, true
		}
	}
	return Replica{}, false
}

// Warnings returns operator-facing problems with replication on a primary.
// standbySlot is the slot the standby is expected to use.
func (s Status) Warnings(standbySlot string) []string {
	if !s.Running || s.InRecovery {
		return nil
	}
	var out []string

	rep, connected := s.Replica(standbySlot)
	switch {
	case !connected:
		out = append(out, "the standby is not connected; no changes are being replicated")
	case rep.State != "streaming":
		out = append(out, fmt.Sprintf("the standby is connected but not streaming (state: %s)", rep.State))
	}

	for _, sl := range s.Slots {
		if sl.Name != standbySlot {
			continue
		}
		switch sl.WALStatus {
		case "lost":
			out = append(out, fmt.Sprintf("replication slot %s was invalidated: the standby fell too far behind "+
				"and must be rebuilt with `synha rejoin`", sl.Name))
		case "unreserved":
			out = append(out, fmt.Sprintf("replication slot %s is about to be invalidated: it retains %s of WAL, "+
				"over the configured limit; the standby will need a rebuild if it does not reconnect soon",
				sl.Name, humanBytes(sl.RetainedBytes)))
		default:
			if !sl.Active && sl.SafeBytes >= 0 && sl.RetainedBytes > 0 && sl.SafeBytes < sl.RetainedBytes/4 {
				out = append(out, fmt.Sprintf("replication slot %s retains %s of WAL for the offline standby and has "+
					"only %s left before it is invalidated", sl.Name, humanBytes(sl.RetainedBytes), humanBytes(sl.SafeBytes)))
			}
		}
	}

	if s.SynchronousNames != "" && (!connected || rep.SyncState != "sync") {
		out = append(out, "synchronous replication is on (replication.synchronous) and the standby is not in sync: "+
			"writes are blocked until it reconnects")
	}
	return out
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// WALPositions is, on a primary, how far it has flushed its WAL and how far
// each connected standby says it has received and replayed it.
type WALPositions struct {
	// InRecovery: the server is a replica; nothing else is set.
	InRecovery bool
	// Flush is pg_current_wal_flush_lsn(): every commit acknowledged with
	// synchronous_commit on ends at or before it.
	Flush    LSN
	Standbys []StandbyPosition
}

// StandbyPosition is one row of pg_stat_replication. Flush and Replay are
// what the standby last reported (it reports after each write it receives,
// and otherwise every wal_receiver_status_interval, 10 s by default); both
// only grow while it streams from this server.
type StandbyPosition struct {
	// Name is the standby's application_name: under Patroni, its member
	// name.
	Name          string
	State         string
	Flush, Replay LSN
}

// Standby returns the position of the standby named name.
func (w WALPositions) Standby(name string) (StandbyPosition, bool) {
	for _, s := range w.Standbys {
		if s.Name == name {
			return s, true
		}
	}
	return StandbyPosition{}, false
}

// WALPositions reads the WAL positions through the session (one statement).
func (m *Manager) WALPositions(ctx context.Context) (WALPositions, error) {
	rows, err := m.rows(ctx, `
SELECT 'self', pg_is_in_recovery()::text,
       CASE WHEN pg_is_in_recovery() THEN '0/0' ELSE pg_current_wal_flush_lsn()::text END, ''
UNION ALL
SELECT 'standby', COALESCE(application_name, '') || '|' || COALESCE(state, ''),
       COALESCE(flush_lsn::text, '0/0'), COALESCE(replay_lsn::text, '0/0')
FROM pg_stat_replication`)
	if err != nil {
		return WALPositions{}, err
	}
	return parseWALPositions(rows)
}

// parseWALPositions reads WALPositions' rows: one "self" row, then one
// "standby" row per row of pg_stat_replication.
func parseWALPositions(rows [][]string) (WALPositions, error) {
	var w WALPositions
	var err error
	self := false
	for _, c := range rows {
		if len(c) != 4 {
			return WALPositions{}, fmt.Errorf("unexpected WAL positions output %v", rows)
		}
		switch c[0] {
		case "self":
			self = true
			w.InRecovery = c[1] == "true"
			if w.Flush, err = ParseLSN(c[2]); err != nil {
				return WALPositions{}, err
			}
		case "standby":
			name, state, _ := strings.Cut(c[1], "|")
			sp := StandbyPosition{Name: name, State: state}
			if sp.Flush, err = ParseLSN(c[2]); err != nil {
				return WALPositions{}, err
			}
			if sp.Replay, err = ParseLSN(c[3]); err != nil {
				return WALPositions{}, err
			}
			w.Standbys = append(w.Standbys, sp)
		}
	}
	if !self {
		return WALPositions{}, fmt.Errorf("unexpected WAL positions output %v", rows)
	}
	return w, nil
}

// WaitReplayed waits until this replica has replayed WAL up to target.
func (m *Manager) WaitReplayed(ctx context.Context, target LSN) error {
	var last LSN
	for {
		out, err := m.query(ctx, "SELECT COALESCE(pg_last_wal_replay_lsn()::text, '0/0')")
		if err != nil {
			return err
		}
		if last, err = ParseLSN(out); err != nil {
			return err
		}
		if last >= target {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("replica replayed up to %s, short of %s: %w", last, target, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// WaitStreaming waits until this replica's WAL receiver is connected.
func (m *Manager) WaitStreaming(ctx context.Context) error {
	for {
		st, err := m.Status(ctx)
		if err != nil {
			return err
		}
		if st.Running && st.InRecovery && st.Streaming {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("replica is not streaming from its primary: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}
