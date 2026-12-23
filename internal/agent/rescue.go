package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
)

// The rescue window (D42). A node that served holds files the other node may
// not have: media uploaded to it in the last seconds before an unplanned
// failover never reached the other node, and the first push the other node
// makes once this node takes pushes again deletes them. So once a node that
// served starts taking pushes again, it keeps what pushes delete or replace
// for sync.rescue_window: its agent writes the window's end into the
// receive marker (filesync.Receive.RescueUntil), and the sidecar's forced
// command has rsync move such files into the rescue dir instead of removing
// them (filesync/rescue.go).
//
//   - "Served" is recorded where the node serves or may serve: the manual
//     leader and demoting roles, automatic mode's serving lease, and every
//     start guard. A fresh join, or a standby's agent starting again, never
//     records it, so it opens no window.
//   - The record (served, and the last window) is in the state dir, so a
//     window outlives the agent's restarts. A record that cannot be saved is
//     logged and shown in status, and kept in memory and tried again; one
//     that cannot be read counts as served (keeping too much is the safe
//     side).
//   - Every rescueScanEvery the agent removes the stamps older than
//     sync.rescue_keep, and nothing else, on whatever role the node has (a
//     node that serves may be the one that needs them), and counts what the
//     rest hold. Once that reaches sync.rescue_max, the window ends: the
//     marker is rewritten without it, which the forced command does not take
//     for a reason to stop a push that runs.

const (
	rescueFileName = "sync_rescue.json"
	// rescueScanEvery is how often the rescue dir is pruned and counted.
	rescueScanEvery = time.Minute
)

// rescueRecord is what the state dir keeps.
type rescueRecord struct {
	// Served: the node served, or may have, since it last took pushes.
	Served   bool      `json:"served"`
	ServedAt time.Time `json:"served_at,omitzero"`
	// Opened and Until bound the last window; Ended is when it ended early,
	// at sync.rescue_max.
	Opened time.Time `json:"opened,omitzero"`
	Until  time.Time `json:"until,omitzero"`
	Ended  time.Time `json:"ended,omitzero"`
}

func (r rescueRecord) open(now time.Time) bool {
	return !r.Until.IsZero() && r.Ended.IsZero() && now.Before(r.Until)
}

type rescueState struct {
	mu     sync.Mutex
	loaded bool
	rec    rescueRecord
	// gen counts the changes of rec, savedGen is the one on disk, and
	// saving is set while a save runs.
	gen, savedGen uint64
	saving        bool
	// marker is the window's end this process last wrote into the receive
	// marker, in Unix seconds (0: none).
	marker int64
	// kick asks rescueLoop for a scan now.
	kick chan struct{}
}

// rescueSaveWait bounds a caller's wait for the record's save: a state dir
// that does not answer must not hold up the tick or a start (D41).
var rescueSaveWait = time.Second

// rescueWriteFile writes the record (tests stand in a disk that does not
// answer).
var rescueWriteFile = writeFileAtomic

// rescueOn reports whether this node keeps what pushes delete.
func (a *Agent) rescueOn() bool {
	return a.rescueDir != "" && a.recvDir != "" && a.cfg.Sync.RescueWindow > 0
}

func (a *Agent) rescuePath() string { return filepath.Join(a.cfg.StateDir, rescueFileName) }

// rescueLoad reads the record; the agent does it when it is made, so that
// the tick does not.
func (a *Agent) rescueLoad() {
	if a.rescueDir == "" {
		return
	}
	a.rescue.mu.Lock()
	defer a.rescue.mu.Unlock()
	a.rescueLoadLocked()
}

// rescueLoadLocked reads the record once. The caller holds rescue.mu.
func (a *Agent) rescueLoadLocked() {
	r := &a.rescue
	if r.loaded {
		return
	}
	r.loaded = true
	data, err := os.ReadFile(a.rescuePath())
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err == nil {
		err = json.Unmarshal(data, &r.rec)
	}
	if err != nil {
		r.rec = rescueRecord{Served: true, ServedAt: a.now()}
		r.gen++
		a.log.Error("the rescue window's record is unreadable; this node counts as one that served, so the next time it "+
			"takes the other node's pushes it keeps what they delete", "file", a.rescuePath(), "error", err)
	}
}

// rescueSaveLocked starts a save of the record when it changed since the
// last save and none runs, and returns a function that waits for it, at
// most rescueSaveWait: call that after releasing rescue.mu. One save runs at
// a time, each of the record as it was when it began, so the file never
// goes back to an older record; a change made meanwhile, or one whose save
// failed, is saved by the next call (leader ticks, marker writes, scans).
func (a *Agent) rescueSaveLocked() func() {
	r := &a.rescue
	if r.saving || r.savedGen == r.gen {
		return func() {}
	}
	rec, gen := r.rec, r.gen
	r.saving = true
	done := make(chan struct{})
	go func() {
		defer close(done)
		data, err := json.Marshal(rec)
		if err == nil {
			err = rescueWriteFile(a.rescuePath(), append(data, '\n'), 0o600)
		}
		if errors.Is(err, errNotDurable) {
			err = nil // in place
		}
		r.mu.Lock()
		r.saving = false
		if err == nil {
			r.savedGen = gen
		}
		r.mu.Unlock()
		if err != nil {
			a.log.Error("cannot save the rescue window's record; if this agent restarts before it is saved, the node may "+
				"take the other node's pushes without keeping what they delete", "file", a.rescuePath(), "error", err)
			a.warn.set(wRescueSave, "the rescue window's record could not be saved to "+a.rescuePath()+" ("+err.Error()+
				"): if this agent restarts before it is, this node may take the other node's pushes without keeping what "+
				"they delete (D42); synha tries again")
			return
		}
		a.warn.clear(wRescueSave)
	}()
	return func() {
		select {
		case <-done:
		case <-time.After(rescueSaveWait):
			a.log.Warn("the rescue window's record is slow to save; going on without waiting for it",
				"file", a.rescuePath(), "waited", rescueSaveWait)
		}
	}
}

// rescueServed records that the node serves, or may: the next time it takes
// pushes, a window opens. It also saves a record that an earlier attempt
// could not; wait says whether to wait for that save (bounded).
func (a *Agent) rescueServed(wait bool) {
	if !a.rescueOn() {
		return
	}
	r := &a.rescue
	r.mu.Lock()
	a.rescueLoadLocked()
	if !r.rec.Served {
		r.rec.Served, r.rec.ServedAt = true, a.now()
		r.gen++
		a.log.Info("this node serves or may serve: once it takes the other node's pushes again, it keeps what they "+
			"delete or replace", "for", a.cfg.Sync.RescueWindow, "dir", a.rescueDir)
	}
	done := a.rescueSaveLocked()
	r.mu.Unlock()
	if wait {
		done()
	}
}

// rescueOpening is called just before the receive marker is written, with
// recv.mu held: it opens a window if the node served since it last took
// pushes, and returns the end of the window that is open, in Unix seconds,
// for the marker (0: none). It waits, bounded, for the record to be saved,
// and touches nothing on the synced volume: the scan makes sure of the
// rescue dir, and the forced command makes it if it is missing.
func (a *Agent) rescueOpening(now time.Time) int64 {
	if !a.rescueOn() {
		return 0
	}
	r := &a.rescue
	r.mu.Lock()
	a.rescueLoadLocked()
	if r.rec.Served {
		r.rec = rescueRecord{Opened: now, Until: now.Add(a.cfg.Sync.RescueWindow)}
		r.gen++
		a.log.Info("rescue window open: what the other node's pushes delete or replace on this node is kept",
			"until", r.rec.Until.UTC().Format(time.RFC3339), "dir", a.rescueDir, "keep", a.cfg.Sync.RescueKeep,
			"max", a.cfg.Sync.RescueMax.String())
	}
	done := a.rescueSaveLocked()
	var until int64
	if r.rec.open(now) {
		until = r.rec.Until.Unix()
	}
	r.mu.Unlock()
	done()
	if until != 0 {
		select {
		case r.kick <- struct{}{}:
		default:
		}
	}
	return until
}

// rescueMarked records the window's end written into the marker.
func (a *Agent) rescueMarked(until int64) {
	a.rescue.mu.Lock()
	a.rescue.marker = until
	a.rescue.mu.Unlock()
}

// rescueLoop prunes and counts the rescue dir every rescueScanEvery.
func (a *Agent) rescueLoop(ctx context.Context) {
	if a.rescueDir == "" {
		return
	}
	t := time.NewTicker(rescueScanEvery)
	defer t.Stop()
	for {
		a.rescueScan()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-a.rescue.kick:
		}
	}
}

// rescueScan removes the stamps older than sync.rescue_keep, counts what is
// left, shows it in status, and ends the window that is open once the count
// reaches sync.rescue_max. It runs whatever the node's role and whether
// rescue is on: files kept earlier still age out.
func (a *Agent) rescueScan() {
	if a.rescueDir == "" {
		return
	}
	now := a.now()
	r := &a.rescue
	r.mu.Lock()
	a.rescueLoadLocked()
	open := r.rec.open(now)
	r.mu.Unlock()
	if open && a.rescueOn() {
		if err := filesync.EnsureRescueDir(a.rescueDir); err != nil {
			// The forced command makes the dir itself if it is missing, and
			// keeps nothing if it is not a directory.
			a.log.Error("the rescue dir is not usable, so pushes from the other node may delete files on this node "+
				"without keeping them", "dir", a.rescueDir, "error", err)
			a.warn.set(wRescueDir, "the rescue dir "+a.rescueDir+" is not usable ("+err.Error()+"): pushes from the "+
				"other node may delete files on this node without keeping them (D42)")
		} else {
			a.warn.clear(wRescueDir)
		}
	} else {
		a.warn.clear(wRescueDir)
	}
	removed, perr := filesync.RescuePrune(a.rescueDir, now, a.cfg.Sync.RescueKeep)
	if len(removed) > 0 {
		a.log.Info("removed files that pushes deleted, kept longer than sync.rescue_keep", "stamps",
			strings.Join(removed, " "), "keep", a.cfg.Sync.RescueKeep, "dir", a.rescueDir)
	}
	u, serr := filesync.RescueScan(a.rescueDir)
	if err := errors.Join(perr, serr); err != nil {
		a.log.Error("cannot prune or count the rescue dir", "dir", a.rescueDir, "error", err)
		a.warn.set(wRescueScan, "the rescue dir "+a.rescueDir+" could not be pruned or counted: "+err.Error())
	} else {
		a.warn.clear(wRescueScan)
	}
	if u.Files > 0 {
		a.warn.set(wRescued, fmt.Sprintf("%d files (%s) that the other node's pushes deleted or replaced on this node "+
			"are kept in %s, the oldest since %s; each push's are removed %s after it (sync.rescue_keep). Restore the "+
			"media that is missing and remove the rest (runbooks: Restore media that a push deleted; D42)", u.Files,
			config.ByteSize(u.Bytes).Human(), a.rescueDir, u.Oldest.UTC().Format(time.RFC3339), a.cfg.Sync.RescueKeep))
	} else {
		a.warn.clear(wRescued)
	}

	r.mu.Lock()
	if r.rec.open(now) && a.cfg.Sync.RescueMax > 0 && u.Bytes >= int64(a.cfg.Sync.RescueMax) {
		r.rec.Ended = now
		r.gen++
		a.log.Warn("rescue window ended early: the rescue dir holds sync.rescue_max, so later pushes from the other "+
			"node delete files on this node without keeping them", "dir", a.rescueDir, "bytes", u.Bytes,
			"max", a.cfg.Sync.RescueMax.String())
	}
	done := a.rescueSaveLocked()
	if !r.rec.Ended.IsZero() && now.Before(r.rec.Until) {
		a.warn.set(wRescueCap, fmt.Sprintf("the rescue window ended early at %s, when %s held %s (sync.rescue_max): "+
			"pushes from the other node delete files on this node without keeping them; remove what is not needed "+
			"from it (D42)", r.rec.Ended.UTC().Format(time.RFC3339), a.rescueDir, a.cfg.Sync.RescueMax.String()))
	} else {
		a.warn.clear(wRescueCap)
	}
	stale := r.marker > now.Unix() && !r.rec.open(now)
	r.mu.Unlock()
	done()
	if stale {
		a.rescueUnmark()
	}
}

// rescueUnmark removes the window from the receive marker, when the marker
// still carries one that has ended early. It never writes a marker that is
// not there; one it cannot rewrite is tried again at the next scan.
func (a *Agent) rescueUnmark() {
	rv := &a.recv
	rv.mu.Lock()
	defer rv.mu.Unlock()
	// Again under recv.mu, which every write of the marker holds: a window
	// opened since the scan looked must stay in it.
	now := a.now()
	a.rescue.mu.Lock()
	stale := a.rescue.marker > now.Unix() && !a.rescue.rec.open(now)
	a.rescue.mu.Unlock()
	if !stale {
		return
	}
	err := filesync.UpdateReceiveRescue(a.recvDir, 0, receiveIOTimeout)
	if err != nil && !errors.Is(err, filesync.ErrReceiveClosed) {
		a.log.Error("cannot end the rescue window in the receive marker; pushes keep what they delete until it is",
			"error", err)
		return
	}
	a.rescueMarked(0)
}
