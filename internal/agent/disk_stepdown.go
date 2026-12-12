package agent

// Stepping down from a full data volume (D37).
//
// A leader whose data volume stays full hands leadership to the other data
// node without asking Patroni to switch over. Patroni's switchover demotes
// with a checkpoint, and a checkpoint on a full volume PANICs: it creates
// pg_logical/replorigin_checkpoint.tmp, a new file that needs a new block.
// The postmaster then reinitialises, and Patroni's fast shutdown arriving
// during that crash recovery was seen to leave the postmaster and a new
// checkpointer idle for good while Patroni kept "demoting" with the lock
// (deg15-disk, three runs of three). A full volume PANICs at the next
// checkpoint in any case (checkpoint_timeout, or max_wal_size), whatever
// the agent does.
//
// The sequence, each step only once the one before it is done:
//
//  1. The serving machine gives the record up (GiveUp, with a hold: nothing
//     is claimed here meanwhile) and Synapse is stopped and confirmed
//     stopped. The machine releases the record once Synapse is confirmed
//     stopped (its rule 4), so the record is released here, before the
//     catch-up, not after it: harmless, since the other node claims only
//     once its Patroni holds the lock, which this node's Patroni holds
//     until step 3.
//  2. The leader's flushed WAL position F is read (pg_current_wal_flush_lsn)
//     after Synapse stopped, and the agent waits, up to diskCatchUpWait,
//     until the standby reports (pg_stat_replication on the leader) that it
//     has flushed and replayed up to F.
//  3. The Postgres container is killed and kept stopped (a hold in the state
//     file, as D36's), and then Patroni's leader key, which names this node,
//     is deleted by compare-and-swap on the revision a read after the kill
//     showed. The other node's Patroni takes the lock at once instead of
//     after the ttl, promotes, and its agent claims the released record.
//
// Zero acknowledged loss, from the order: Synapse is the only writer, and it
// is confirmed stopped before F is read, so every commit acknowledged to a
// client (synchronous_commit on: acknowledged only once flushed) ends at or
// before F. The kill comes only once the standby has flushed F, and
// promotion replays all WAL a standby has received; the leader key is
// deleted only after the kill, so this node's Patroni can neither renew it
// nor take it again. Whatever this node wrote after F (a checkpoint record,
// say) is no commit anyone was told of, and Patroni rewinds it away when
// this node rejoins.
//
// When Synapse cannot be confirmed stopped, F cannot be read, the standby
// does not reach F in time, or the tick is interrupted, nothing is killed:
// the machine resumes (as when Patroni refuses a switchover), Synapse starts
// again here, and no step-down is tried again before diskStepDownBackoff.
// An unreadable F means Postgres is down, in crash recovery or hung; its
// commits cannot reach the standby then either, so a kill could not make
// the handover safer and could lose acknowledged commits the standby never
// received. Postgres that died on the full volume is Patroni's own failover
// (LeaderDiskFullCrashes), with its lag check.
//
// The hold ends when a read begun after the kill shows another node holding
// the lock (Patroni then starts as a replica and rewinds), or after
// diskHoldMax if nobody took the lock, so that a handover that failed never
// leaves the cluster without a database. Nothing else starts the container
// meanwhile (fenceRestart and the D36 restarts wait for it), and a running
// container found during the hold is killed again. The hold survives an
// agent restart.
//
// The backstop, for the hang itself (Patroni asked by someone else to stop
// or demote this primary on a full volume): Patroni reporting this node's
// Postgres "stopping" for diskStopStuck while the volume is full gets the
// container killed and held the same way, without the catch-up (a hung
// postmaster sends nothing more).

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

var (
	// diskCatchUpWait bounds the wait for the standby to flush and replay up
	// to the leader's flushed WAL position; diskCatchUpPoll is how often the
	// leader's pg_stat_replication is read meanwhile. The standby reports
	// its replay position after each write it receives and otherwise every
	// wal_receiver_status_interval (10 s by default), so the wait can take
	// that long after the last write.
	diskCatchUpWait = 30 * time.Second
	diskCatchUpPoll = 500 * time.Millisecond
)

const (
	// diskHoldMax is how long the killed Postgres container stays stopped
	// when no other node takes the lock.
	diskHoldMax = 90 * time.Second
	// diskStopStuck is how long Patroni may report this node's Postgres
	// stopping on a full volume before the backstop kills the container.
	diskStopStuck = 60 * time.Second
	// diskKillWait bounds the wait for a killed container to be down.
	diskKillWait = 5 * time.Second
)

// WALPositioner is a Postgres that reports its WAL positions (D37).
type WALPositioner interface {
	WALPositions(ctx context.Context) (postgres.WALPositions, error)
}

// diskHoldState is a Postgres container killed for a full volume and kept
// stopped. Guarded by autoMode.mu.
type diskHoldState struct {
	// killed is when the container was killed (wall clock); other is the
	// node leadership was handed to; why says what the kill was for.
	killed time.Time
	other  string
	why    string
	// keyDeleted: Patroni's leader key naming this node was deleted.
	keyDeleted bool
}

// diskHoldDisk is diskHoldState in the state file.
type diskHoldDisk struct {
	Killed     time.Time `json:"killed"`
	Other      string    `json:"other"`
	Why        string    `json:"why"`
	KeyDeleted bool      `json:"key_deleted,omitempty"`
}

// diskHoldHolds reports whether a hold keeps the Postgres container stopped.
func (a *Agent) diskHoldHolds() bool {
	if a.am == nil {
		return false
	}
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return a.am.diskHold != nil
}

// diskHoldSave writes the hold to the state file (nil clears it).
func (a *Agent) diskHoldSave() error {
	a.am.mu.Lock()
	var d *diskHoldDisk
	if h := a.am.diskHold; h != nil {
		d = &diskHoldDisk{Killed: h.killed.Round(0), Other: h.other, Why: h.why, KeyDeleted: h.keyDeleted}
	}
	a.am.mu.Unlock()
	return a.autoSave(func(s *autoStateDisk) { s.DiskHold = d })
}

// diskHoldRestore takes a hold an earlier agent process persisted.
func (a *Agent) diskHoldRestore() {
	am := a.am
	am.mu.Lock()
	d := am.disk.DiskHold
	if d != nil {
		am.diskHold = &diskHoldState{killed: d.Killed, other: d.Other, why: d.Why, keyDeleted: d.KeyDeleted}
	}
	am.mu.Unlock()
	if d != nil {
		a.log.Warn("an earlier agent process killed the Postgres container for a full data volume; it stays stopped until "+
			d.Other+" holds the leader lock", "killed", d.Killed)
		a.warn.set(wAutoDiskHold, a.diskHoldMessage())
	}
}

// diskHoldMessage is the warning, and the problem in status, while a hold
// lasts; "".
func (a *Agent) diskHoldMessage() string {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return diskHoldText(a.am.diskHold)
}

// diskHoldText is diskHoldMessage for h. Callers hold autoMode.mu.
func diskHoldText(h *diskHoldState) string {
	if h == nil {
		return ""
	}
	return fmt.Sprintf("the Postgres data volume is full: the Postgres container was killed at %s (%s) and is kept stopped until %s "+
		"holds the leader lock, at most until %s; free space on this node's data volume (D37)", h.killed.UTC().Format(time.RFC3339),
		h.why, h.other, h.killed.Add(diskHoldMax).UTC().Format(time.RFC3339))
}

// diskGaveUpDisk is a handover for a full data volume that the other node
// took (D37), persisted until a test write works again on this node.
type diskGaveUpDisk struct {
	At time.Time `json:"at"`
	To string    `json:"to"`
}

// diskGaveUpText is status's problem for g, "" for nil.
func diskGaveUpText(g *diskGaveUpDisk) string {
	if g == nil {
		return ""
	}
	return fmt.Sprintf("this node gave up leadership at %s to %s because its Postgres data volume was full (D37); free space on "+
		"this node's data volume (runbook \"Disk full on the leader\"): it then rejoins as a replica by itself, and this clears "+
		"once a test write works here again", g.At.UTC().Format(time.RFC3339), g.To)
}

// diskGaveUpMessage is diskGaveUpText for this node's record.
func (a *Agent) diskGaveUpMessage() string {
	if a.am == nil {
		return ""
	}
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	return diskGaveUpText(a.am.disk.DiskGaveUp)
}

// diskGaveUpClear drops the record once a test write worked here.
func (a *Agent) diskGaveUpClear() {
	if a.am == nil {
		return
	}
	a.am.mu.Lock()
	g := a.am.disk.DiskGaveUp
	a.am.mu.Unlock()
	if g == nil {
		return
	}
	if err := a.autoSave(func(s *autoStateDisk) { s.DiskGaveUp = nil }); err != nil {
		a.log.Warn("could not clear the record of the handover for the full data volume in the state file", "error", err)
		return
	}
	a.log.Info("a test write on the Postgres data volume works again; the handover for the full volume is history",
		"to", g.To, "at", g.At)
}

// diskHandOver hands leadership to other because this leader's data volume
// stays full: the sequence at the top of this file. The caller has checked
// the trigger and the blockers and recorded the attempt (the backoff).
func (a *Agent) diskHandOver(ctx context.Context, other string) {
	why := "the Postgres data volume is full; handing leadership to " + other
	at := a.now().UTC().Format(time.RFC3339)
	a.serveStep(ctx, serve.GiveUp{Why: why, HoldUntil: a.serveClock().Mono + autoHandoverWait})
	a.cancelSync()
	undo := func(reason string) {
		a.log.Warn("the Postgres data volume is full, but leadership is not handed over; Synapse is restarted here",
			"to", other, "reason", reason)
		a.autoResume(ctx, "the handover for the full data volume was abandoned; Synapse is restarted here")
		a.warn.set(wAutoDiskHandover, fmt.Sprintf("the Postgres data volume stays full; the handover to %s at %s was abandoned "+
			"without killing anything: %s. Synapse is restarted here, and the handover is not tried again before %s; free space on "+
			"this node", other, at, reason, a.now().Add(diskStepDownBackoff).UTC().Format(time.RFC3339)))
	}
	gst, err := a.autoStopAndWithdraw(ctx, why)
	switch {
	case err != nil:
		a.synapseWarnings(gst, err)
		undo("Synapse could not be confirmed stopped (" + err.Error() + ")")
		return
	case gst.Running:
		undo("Synapse still runs after the stop")
		return
	}
	if st := a.serveStatus(); st.Standing != "released" {
		a.log.Warn("the leader record is not marked released before the handover; the other node waits a serving lease",
			"standing", st.Standing)
	}
	target, err := a.diskLeaderFlush(ctx)
	if err != nil {
		undo("this node's WAL position cannot be read (" + err.Error() + ")")
		return
	}
	sp, err := a.diskCatchUp(ctx, other, target)
	if err != nil {
		undo(err.Error())
		return
	}
	if ctx.Err() != nil {
		undo("the agent's tick was interrupted before the kill")
		return
	}
	a.log.Warn("the standby has everything this node acknowledged: Synapse was stopped before this node's flushed WAL position was "+
		"read, and the standby reports it flushed and replayed", "to", other, "flushed", target.String(),
		"standby_flushed", sp.Flush.String(), "standby_replayed", sp.Replay.String())
	why = fmt.Sprintf("to hand leadership to %s, which had flushed and replayed this node's WAL up to %s, after Synapse was stopped",
		other, target)
	if !a.diskKill(ctx, other, why) {
		undo("the Postgres container could not be killed")
		return
	}
	a.warn.set(wAutoDiskHandover, fmt.Sprintf("the Postgres data volume stayed full, so leadership was handed to %s at %s: Synapse "+
		"stopped, %s flushed and replayed up to %s, this node's Postgres was killed", other, at, other, target))
}

// diskLeaderFlush reads this primary's flushed WAL position.
func (a *Agent) diskLeaderFlush(ctx context.Context) (postgres.LSN, error) {
	wp, ok := a.postgres().(WALPositioner)
	if !ok {
		return 0, errors.New("this Postgres does not report WAL positions")
	}
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout+3*time.Second)
	defer cancel()
	w, err := wp.WALPositions(qctx)
	switch {
	case err != nil:
		return 0, err
	case w.InRecovery:
		return 0, errors.New("this node's Postgres is a replica")
	}
	return w.Flush, nil
}

// diskCatchUp waits until other reports, in this primary's
// pg_stat_replication, that it has flushed and replayed up to target.
func (a *Agent) diskCatchUp(ctx context.Context, other string, target postgres.LSN) (postgres.StandbyPosition, error) {
	wp, ok := a.postgres().(WALPositioner)
	if !ok {
		return postgres.StandbyPosition{}, errors.New("this Postgres does not report WAL positions")
	}
	start := time.Now()
	var last postgres.StandbyPosition
	seen := false
	for {
		qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout+3*time.Second)
		w, err := wp.WALPositions(qctx)
		cancel()
		if err != nil {
			return last, fmt.Errorf("this node's WAL positions could not be read while %s caught up (%w)", other, err)
		}
		if sp, found := w.Standby(other); found {
			last, seen = sp, true
			if sp.Flush >= target && sp.Replay >= target {
				return sp, nil
			}
		}
		if time.Since(start) >= diskCatchUpWait {
			if !seen {
				return last, fmt.Errorf("%s did not stream from this node within %s", other, diskCatchUpWait)
			}
			return last, fmt.Errorf("%s did not report flushing and replaying up to %s within %s (it reported flushed %s, replayed %s)",
				other, target, diskCatchUpWait, last.Flush, last.Replay)
		}
		select {
		case <-ctx.Done():
			return last, fmt.Errorf("the agent's tick was interrupted while %s caught up", other)
		case <-time.After(diskCatchUpPoll):
		}
	}
}

// diskKill records the hold, kills the Postgres container and deletes
// Patroni's leader key if it names this node. It reports whether the
// container is down; when it is not, the hold is dropped again.
func (a *Agent) diskKill(ctx context.Context, other, why string) bool {
	am := a.am
	am.fenceMu.Lock()
	defer am.fenceMu.Unlock()
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), diskKillWait+15*time.Second)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil {
		a.log.Error("the Postgres container cannot be found to kill it for the full data volume", "error", err)
		return false
	}
	now := a.now()
	am.mu.Lock()
	am.diskHold = &diskHoldState{killed: now, other: other, why: why}
	am.mu.Unlock()
	if err := a.diskHoldSave(); err != nil {
		a.log.Error("could not record the hold of the Postgres container; it is kept in this process only", "error", err)
	}
	a.log.Error("KILLING POSTGRES: the data volume is full; the container is kept stopped until "+other+" holds the leader lock",
		"reason", why)
	killErr := a.eng.Kill(fctx, ct.ID)
	down := false
	for deadline := time.Now().Add(diskKillWait); ; {
		c, err := a.eng.Inspect(fctx, ct.ID)
		if (err == nil && !c.Running) || errNotFound(err) {
			down = true
			break
		}
		if !time.Now().Before(deadline) || fctx.Err() != nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !down {
		a.log.Error("the Postgres container still runs after the kill for the full data volume", "error", killErr)
		am.mu.Lock()
		am.diskHold = nil
		am.mu.Unlock()
		_ = a.diskHoldSave()
		return false
	}
	a.warn.set(wAutoDiskHold, a.diskHoldMessage())
	// After the kill: this node's Patroni can no longer renew the key, so
	// the revision read now is the last.
	a.diskDeleteLock(fctx)
	return true
}

// diskDeleteLock reads the store and deletes Patroni's leader key if it
// names this node, by compare-and-swap on the revision read.
func (a *Agent) diskDeleteLock(ctx context.Context) {
	am := a.am
	am.mu.Lock()
	ec := am.etcd
	am.mu.Unlock()
	if ec == nil {
		return
	}
	rctx, cancel := context.WithTimeout(ctx, a.storeBudget())
	sv := a.readStore(rctx, ec)
	cancel()
	a.diskDeleteLockOn(ctx, sv)
}

// diskDeleteLockOn deletes Patroni's leader key if sv shows it naming this
// node.
func (a *Agent) diskDeleteLockOn(ctx context.Context, sv storeView) {
	am := a.am
	am.mu.Lock()
	ec := am.etcd
	am.mu.Unlock()
	if ec == nil || !sv.ok() || !sv.lockFound || sv.lockHolder != a.cfg.NodeID {
		return
	}
	key := patroniLeaderKey(a.cfg.Auto.Cluster)
	dctx, cancel := context.WithTimeout(ctx, a.storeBudget())
	ok, err := ec.DeleteIf(dctx, key, etcdgw.ModIs(key, sv.lockRev))
	cancel()
	switch {
	case err != nil:
		a.log.Error("could not delete Patroni's leader key after killing Postgres for the full data volume; trying again on the "+
			"next read (it expires with its ttl in any case)", "error", err, "revision", sv.lockRev)
	case !ok:
		a.log.Warn("Patroni's leader key changed since it was read; deciding again on the next read", "revision", sv.lockRev)
	default:
		am.mu.Lock()
		if am.diskHold != nil {
			am.diskHold.keyDeleted = true
		}
		am.mu.Unlock()
		_ = a.diskHoldSave()
		a.log.Warn("deleted Patroni's leader key, which named this node, after killing its Postgres: the other node's Patroni "+
			"takes the lock without waiting for the ttl", "revision", sv.lockRev)
	}
}

// diskHoldStep runs at each tick, on the tick's read, while a hold lasts: it
// ends the hold and starts the container when a read begun after the kill
// shows another node holding the lock, or diskHoldMax after the kill; until
// then it keeps the container stopped and deletes a leader key that still
// names this node. When the hold ends while another hold wants Postgres
// stopped (the store held as lost, a lapse of this node's lock), the
// container is left to that hold.
func (a *Agent) diskHoldStep(ctx context.Context, sv storeView) {
	am := a.am
	am.mu.Lock()
	h := am.diskHold
	var cur diskHoldState
	if h != nil {
		cur = *h
	}
	am.mu.Unlock()
	if h == nil {
		return
	}
	self := a.cfg.NodeID
	fresh := sv.ok() && !sv.at.Before(cur.killed)
	now := a.now()
	var end string
	switch {
	case fresh && sv.lockFound && sv.lockHolder != self:
		end = fmt.Sprintf("%s holds the leader lock", sv.lockHolder)
	case !now.Before(cur.killed.Add(diskHoldMax)):
		end = fmt.Sprintf("nobody took the leader lock within %s of the kill", diskHoldMax)
	}
	am.fenceMu.Lock()
	defer am.fenceMu.Unlock()
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), diskKillWait+15*time.Second)
	defer cancel()
	ct, err := a.eng.Find(fctx, a.postgresRef)
	if err != nil {
		a.log.Warn("the Postgres container held for the full data volume cannot be found", "error", err)
		return
	}
	// gave: the handover worked, another node holds the lock; status says
	// so until a test write works here again.
	var gave *diskGaveUpDisk
	if fresh && sv.lockFound && sv.lockHolder != self {
		gave = &diskGaveUpDisk{At: cur.killed.Round(0), To: sv.lockHolder}
	}
	keep := func(s *autoStateDisk) {
		if gave != nil {
			s.DiskGaveUp = gave
		}
	}
	if end == "" {
		if ct.Running {
			a.log.Error("KILLING POSTGRES again: it was started while the hold for the full data volume lasts")
			_ = a.eng.Kill(fctx, ct.ID)
		}
		if fresh {
			a.diskDeleteLockOn(fctx, sv)
		}
		return
	}
	if lost := a.storeLostWhy(); lost != "" {
		// The store is held as lost: Postgres stays stopped as if that hold
		// had stopped it (auto_store.go), and is started by the runbook.
		a.log.Warn("the hold for the full data volume ends, but the coordination store is held as lost: the Postgres container "+
			"stays stopped", "reason", end, "store", lost)
		am.mu.Lock()
		am.diskHold = nil
		am.mu.Unlock()
		_ = a.autoSave(func(s *autoStateDisk) { s.DiskHold, s.PostgresHeldDown = nil, true; keep(s) })
		a.warn.clear(wAutoDiskHold)
		return
	}
	if a.lapseHolds() {
		// This node's lock lapsed (D36): the restart is left pending, and
		// the lapse's rules start the container when they allow it.
		a.log.Warn("the hold for the full data volume ends, but this node's lapsed lock keeps the Postgres container stopped",
			"reason", end)
		am.mu.Lock()
		am.diskHold, am.fenceRestartPending = nil, true
		am.mu.Unlock()
		_ = a.autoSave(func(s *autoStateDisk) { s.DiskHold, s.PostgresRestartPending = nil, true; keep(s) })
		a.warn.clear(wAutoDiskHold)
		return
	}
	if !ct.Running {
		if err := a.eng.Start(fctx, ct.ID); err != nil {
			a.log.Error("could not start the Postgres container after the hold for the full data volume; retrying on every tick",
				"error", err)
			return
		}
	}
	am.mu.Lock()
	am.diskHold = nil
	am.mu.Unlock()
	if err := a.autoSave(func(s *autoStateDisk) { s.DiskHold = nil; keep(s) }); err != nil {
		a.log.Warn("could not clear the hold of the Postgres container in the state file", "error", err)
	}
	a.warn.clear(wAutoDiskHold)
	if gave != nil {
		a.log.Warn("started the Postgres container again after the hold for the full data volume; Patroni makes it a replica",
			"reason", end)
	} else {
		a.log.Error("started the Postgres container again after the hold for the full data volume, although no other node took "+
			"the leader lock: a cluster without a database would be worse", "reason", end)
		a.warn.set(wAutoDiskHandover, fmt.Sprintf("the Postgres data volume is full, and %s did not take the leader lock within %s of "+
			"the kill, so this node's Postgres was started again; free space on this node", cur.other, diskHoldMax))
	}
}

// diskBackstop kills the Postgres container when Patroni has reported this
// node's Postgres stopping for diskStopStuck while the data volume is full:
// the shutdown that hangs in crash recovery (see the top of this file).
func (a *Agent) diskBackstop(ctx context.Context, v patroniView) {
	am := a.am
	d, _, fresh := a.diskReading()
	stopping := v.asked && v.err == nil && v.status.Name == a.cfg.NodeID && v.status.State == "stopping"
	now := a.now()
	am.mu.Lock()
	held := am.diskHold != nil
	if held || !stopping || !fresh || !d.NoSpace() {
		am.diskStuckSince = time.Time{}
		am.mu.Unlock()
		return
	}
	if am.diskStuckSince.IsZero() {
		am.diskStuckSince = now
	}
	since := am.diskStuckSince
	am.mu.Unlock()
	if now.Sub(since) < diskStopStuck {
		return
	}
	other := "the other data node"
	if o, ok := a.cfg.OtherData(); ok {
		other = o.NodeID
	}
	why := fmt.Sprintf("Patroni has reported this node's Postgres stopping for %s while the data volume is full: a shutdown "+
		"that does not end", now.Sub(since).Round(time.Second))
	a.log.Error("the Postgres shutdown on the full data volume does not end; killing the container", "stopping_since", since)
	if a.diskKill(ctx, other, why) {
		a.warn.set(wAutoDiskHandover, fmt.Sprintf("the Postgres data volume is full and Patroni's stop of this node's Postgres did "+
			"not end within %s, so the container was killed at %s", diskStopStuck, now.UTC().Format(time.RFC3339)))
	}
	am.mu.Lock()
	am.diskStuckSince = time.Time{}
	am.mu.Unlock()
}
