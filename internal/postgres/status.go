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
	// WALTimeline is the timeline of the WAL file the primary writes
	// (pg_walfile_name(pg_current_wal_lsn())): its exact current timeline.
	// Timeline is the last checkpoint's, which lags a promotion until the
	// next checkpoint.
	WALTimeline int
	Replicas    []Replica
	Slots       []Slot
	// SynchronousNames is synchronous_standby_names; empty means
	// asynchronous replication.
	SynchronousNames string

	// Replica side.
	ReceiveLSN LSN
	ReplayLSN  LSN
	// Streaming is whether the WAL receiver streams from the primary: its
	// pg_stat_wal_receiver row says "streaming" and it received a message
	// within StreamFreshness(ReceiverTimeout). The flag alone is not
	// enough: Postgres sets it when the walreceiver process starts, before
	// it connects, and a walreceiver stuck in a call keeps it. A live
	// connection receives a message at least every ReceiverTimeout/2 (the
	// walreceiver asks for one, and the walsender answers), and a silent
	// one ends at ReceiverTimeout. With wal_receiver_timeout 0 there are no
	// such messages, and Streaming is the flag alone (StreamingByFlag).
	Streaming bool
	// StreamingByFlag: Streaming rests on the flag alone, since
	// wal_receiver_timeout is 0.
	StreamingByFlag bool
	// WalReceiver is the walreceiver's pg_stat_wal_receiver row, zero when
	// there is none (no walreceiver, or it has not connected yet), and its
	// process as pg_stat_activity shows it, also before it connects.
	WalReceiver WalReceiver
	// ReceiverTimeout is wal_receiver_timeout, 0 when disabled.
	ReceiverTimeout time.Duration
	// StartTime is when the replica's postmaster started
	// (pg_postmaster_start_time): a rebuild starts a new one.
	StartTime time.Time
	// ReplayAge is how long ago the last replayed transaction committed on
	// the primary. It grows while the primary is idle, so it is an upper
	// bound on lag, not a measure of it.
	ReplayAge time.Duration
}

// WalReceiver is the replica's pg_stat_wal_receiver row.
type WalReceiver struct {
	PID    int
	Status string // streaming, waiting, ...; "" when there is no row
	// ReceivedTLI is the timeline of the last WAL flushed, or the one
	// streaming was requested on before any.
	ReceivedTLI int
	// LastMsg is last_msg_receipt_time. Postgres sets it to the time the
	// walreceiver process starts, then to the receipt of each message from
	// the primary (WAL or keepalive): a later value in the same process is
	// a message received.
	LastMsg time.Time
	// LastMsgAge is how long ago LastMsg was, on the replica's clock; -1
	// when not known.
	LastMsgAge time.Duration
	// The walreceiver process as pg_stat_activity shows it, also while it
	// connects: ProcPID 0 when none runs, ProcStart its start, ProcAge its
	// age on the replica's clock (-1 when not known), Wait its wait event
	// ("Client/LibpqwalreceiverConnect" while it connects).
	ProcPID   int
	ProcStart time.Time
	ProcAge   time.Duration
	Wait      string
	// SenderHost and SenderPort are the primary the walreceiver connected
	// to, as its primary_conninfo names it (libpq's PQhost and PQport, not
	// a resolved address): a host name, an IP address, or a socket
	// directory (an absolute path); "" and 0 when there is no row or the
	// walreceiver has not connected.
	SenderHost string
	SenderPort int
}

// WalReceiverHang is a walreceiver that Postgres does not end by itself
// (Status.WalReceiverHang).
type WalReceiverHang struct {
	PID   int
	Start time.Time
	// Connecting: it has not connected to the primary; For is then its
	// age. Otherwise it says streaming but has received nothing for For.
	Connecting bool
	For        time.Duration
	Wait       string
}

// Describe says what the walreceiver does, after "it".
func (h WalReceiverHang) Describe() string {
	wait := ""
	if h.Wait != "" {
		wait = " (waiting in " + h.Wait + ")"
	}
	if h.Connecting {
		return fmt.Sprintf("has not connected to the primary in %s%s", h.For.Round(time.Second), wait)
	}
	return fmt.Sprintf("says streaming but has received nothing from the primary for %s%s", h.For.Round(time.Second), wait)
}

// WalReceiverHang reports a walreceiver process that has run for at least
// after and either has not connected to the primary (no
// pg_stat_wal_receiver row) or says streaming but has received nothing for
// longer than StreamFreshness. Postgres ends a walreceiver that hears
// nothing only once it streams (wal_receiver_timeout); while it connects,
// and while it waits for the primary's answers before streaming, nothing
// ends it. With wal_receiver_timeout 0 a silent connection is no sign: only
// the connect counts.
func (s Status) WalReceiverHang(after time.Duration) (WalReceiverHang, bool) {
	w := s.WalReceiver
	if !s.Running || !s.InRecovery || w.ProcPID == 0 || w.ProcAge < 0 || w.ProcAge < after {
		return WalReceiverHang{}, false
	}
	h := WalReceiverHang{PID: w.ProcPID, Start: w.ProcStart, Wait: w.Wait}
	switch {
	case w.PID == 0:
		h.Connecting, h.For = true, w.ProcAge
		return h, true
	case w.PID == w.ProcPID && w.Status == "streaming" && s.ReceiverTimeout > 0 && w.LastMsgAge > StreamFreshness(s.ReceiverTimeout):
		h.For = w.LastMsgAge
		return h, true
	}
	return WalReceiverHang{}, false
}

// StreamFreshness is how recent the walreceiver's last message must be for
// Streaming: 1.25 times wal_receiver_timeout, 0 (no bound) when the timeout
// is disabled.
func StreamFreshness(receiverTimeout time.Duration) time.Duration {
	return receiverTimeout + receiverTimeout/4
}

// walReceiverStreaming decides Streaming from the row and the timeout.
func walReceiverStreaming(w WalReceiver, receiverTimeout time.Duration) (streaming, byFlag bool) {
	if w.Status != "streaming" {
		return false, false
	}
	if receiverTimeout <= 0 {
		return true, true
	}
	return w.LastMsgAge >= 0 && w.LastMsgAge <= StreamFreshness(receiverTimeout), false
}

// StreamingNote explains the replica's Streaming where the walreceiver's own
// status would mislead, "" otherwise: a walreceiver that says streaming but
// has received nothing for longer than StreamFreshness, and Streaming that
// rests on the flag alone.
func (s Status) StreamingNote() string {
	if !s.Running || !s.InRecovery || s.WalReceiver.Status != "streaming" {
		return ""
	}
	switch {
	case s.StreamingByFlag:
		return "streaming by the walreceiver's status alone: wal_receiver_timeout is 0, so the walreceiver asks the " +
			"primary for nothing and no message proves the connection alive"
	case !s.Streaming:
		age := "an unknown time"
		if s.WalReceiver.LastMsgAge >= 0 {
			age = s.WalReceiver.LastMsgAge.Round(time.Second).String()
		}
		return fmt.Sprintf("the walreceiver says streaming but has received nothing from the primary for %s; a live "+
			"connection hears from it at least every %s (half of wal_receiver_timeout)", age, (s.ReceiverTimeout / 2).Round(time.Second))
	}
	return ""
}

// Replica is a standby connected to this primary.
type Replica struct {
	Name      string // application_name: the standby's slot name, or its Patroni member name
	State     string // streaming, catchup, ...
	SyncState string // async, sync, potential, quorum
	LagBytes  int64
	ReplayLag time.Duration
	// FlushLSN is what the standby has flushed, FlushLagBytes how far
	// that is behind this primary's current position (-1: not known), and
	// ReplyAge how long ago the standby last answered (-1: not known).
	FlushLSN      LSN
	FlushLagBytes int64
	ReplyAge      time.Duration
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
		row, err := m.rows(ctx, replicaStatusSQL)
		if err != nil {
			return st, fmt.Errorf("read replica status: %w", err)
		}
		if len(row) != 1 {
			return st, fmt.Errorf("unexpected replica status output %v", row)
		}
		if err := parseReplicaStatus(&st, row[0]); err != nil {
			return st, err
		}
		return st, nil
	}

	row, err := m.rows(ctx, `
SELECT pg_current_wal_lsn()::text,
       current_setting('synchronous_standby_names'),
       (SELECT timeline_id FROM pg_control_checkpoint()),
       substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)`)
	if err != nil {
		return st, fmt.Errorf("read primary status: %w", err)
	}
	if len(row) != 1 || len(row[0]) != 4 {
		return st, fmt.Errorf("unexpected primary status output %v", row)
	}
	st.CurrentLSN, _ = ParseLSN(row[0][0])
	st.SynchronousNames = row[0][1]
	st.Timeline, _ = strconv.Atoi(row[0][2])
	if tl, err := strconv.ParseUint(row[0][3], 16, 32); err == nil {
		st.WALTimeline = int(tl)
	}

	reps, err := m.rows(ctx, `
SELECT application_name, state, sync_state,
       COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn), -1)::bigint,
       COALESCE(EXTRACT(EPOCH FROM replay_lag), -1),
       COALESCE(flush_lsn::text, '0/0'),
       COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), flush_lsn), -1)::bigint,
       COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - reply_time), -1)
FROM pg_stat_replication ORDER BY application_name`)
	if err != nil {
		return st, fmt.Errorf("read connected replicas: %w", err)
	}
	for _, c := range reps {
		if len(c) != 8 {
			continue
		}
		lag, _ := strconv.ParseInt(c[3], 10, 64)
		flush, _ := ParseLSN(c[5])
		flushLag, err := strconv.ParseInt(c[6], 10, 64)
		if err != nil {
			flushLag = -1
		}
		st.Replicas = append(st.Replicas, Replica{
			Name: c[0], State: c[1], SyncState: c[2], LagBytes: lag, ReplayLag: seconds(c[4]),
			FlushLSN: flush, FlushLagBytes: flushLag, ReplyAge: seconds(c[7]),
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

// replicaStatusSQL reads the replica side in one row; the walreceiver's
// columns are NULL (coalesced) when pg_stat_wal_receiver has no row, and its
// process's when pg_stat_activity shows no walreceiver.
const replicaStatusSQL = `
SELECT
  COALESCE(pg_last_wal_receive_lsn()::text, '0/0'),
  COALESCE(pg_last_wal_replay_lsn()::text, '0/0'),
  COALESCE(w.status, ''),
  COALESCE(EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()), -1),
  (SELECT timeline_id FROM pg_control_checkpoint()),
  COALESCE(w.pid, 0),
  COALESCE(w.received_tli, 0),
  COALESCE((EXTRACT(EPOCH FROM w.last_msg_receipt_time) * 1000000)::bigint, 0),
  COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - w.last_msg_receipt_time), -1),
  (SELECT setting FROM pg_settings WHERE name = 'wal_receiver_timeout'),
  (EXTRACT(EPOCH FROM pg_postmaster_start_time()) * 1000000)::bigint,
  COALESCE(p.pid, 0),
  COALESCE((EXTRACT(EPOCH FROM p.backend_start) * 1000000)::bigint, 0),
  COALESCE(EXTRACT(EPOCH FROM clock_timestamp() - p.backend_start), -1),
  COALESCE(p.wait_event_type || '/' || p.wait_event, ''),
  COALESCE(w.sender_host, ''),
  COALESCE(w.sender_port, 0)
FROM (SELECT 1) AS one
LEFT JOIN pg_stat_wal_receiver w ON true
LEFT JOIN (SELECT pid, backend_start, wait_event_type, wait_event FROM pg_stat_activity
           WHERE backend_type = 'walreceiver' ORDER BY backend_start DESC LIMIT 1) p ON true`

// parseReplicaStatus fills the replica side of st from replicaStatusSQL's
// row.
func parseReplicaStatus(st *Status, c []string) error {
	if len(c) != 17 {
		return fmt.Errorf("unexpected replica status output %v", c)
	}
	st.ReceiveLSN, _ = ParseLSN(c[0])
	st.ReplayLSN, _ = ParseLSN(c[1])
	st.ReplayAge = seconds(c[3])
	st.Timeline, _ = strconv.Atoi(c[4])
	w := WalReceiver{Status: c[2], LastMsgAge: seconds(c[8])}
	w.PID, _ = strconv.Atoi(c[5])
	w.ReceivedTLI, _ = strconv.Atoi(c[6])
	if us, err := strconv.ParseInt(c[7], 10, 64); err == nil && us > 0 {
		w.LastMsg = time.UnixMicro(us)
	}
	ms, err := strconv.ParseInt(c[9], 10, 64)
	if err != nil || ms < 0 {
		return fmt.Errorf("unexpected wal_receiver_timeout %q", c[9])
	}
	st.WalReceiver, st.ReceiverTimeout = w, time.Duration(ms)*time.Millisecond
	if us, err := strconv.ParseInt(c[10], 10, 64); err == nil && us > 0 {
		st.StartTime = time.UnixMicro(us)
	}
	w.ProcPID, _ = strconv.Atoi(c[11])
	if us, err := strconv.ParseInt(c[12], 10, 64); err == nil && us > 0 {
		w.ProcStart = time.UnixMicro(us)
	}
	w.ProcAge, w.Wait = seconds(c[13]), c[14]
	w.SenderHost = c[15]
	if w.SenderPort, err = strconv.Atoi(c[16]); err != nil || w.SenderPort < 0 {
		return fmt.Errorf("unexpected walreceiver sender port %q", c[16])
	}
	st.WalReceiver = w
	st.Streaming, st.StreamingByFlag = walReceiverStreaming(w, st.ReceiverTimeout)
	return nil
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

// WaitStreaming waits until this replica streams (Status.Streaming). A new
// walreceiver counts at once: Postgres sets its last message time to the
// process start, and the row appears when the connection is up.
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
