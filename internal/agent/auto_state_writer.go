package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"time"
)

// The auto-mode state file has one writer (G1, G4, G5 of the stall survey):
// a change is made in memory at once, and a goroutine writes the newest state,
// one write at a time. Nothing waits for the disk unless something must be on
// disk before an action:
//
//   - autoNote makes a change and returns at once. The watchdog's records
//     (a kill's pending restart, the lock deadline, a lapse, a hold), the
//     store's identity (cluster, seen epoch and revision) and the role are
//     written this way: a kill never waits for a disk that does not take
//     writes, nor does a read of the store or a tick.
//   - autoSave makes a change and waits, at most autoSaveWait, until it is on
//     disk: for the serving machine's Persist (rule 4: a give-up before its
//     release, a start before it is made) and an acknowledged store, which
//     must not be acted on, or answered, unless they are on disk. A write that
//     does not return in time fails the save, and the action is not taken.
//
// The memory copy is the truth whatever the writes do (m1 of the third
// review); a write that failed is tried again with the next change.

// autoSaveWait bounds autoSave's wait for the disk.
var autoSaveWait = 5 * time.Second

type stateWriter struct {
	// Guarded by autoMode.mu.
	want    uint64 // the newest change
	done    uint64 // the newest change a write ended for
	ok      uint64 // the newest change a write put on disk
	lastErr error  // the error of the write that ended last
	dirty   bool   // the last write failed: the next change, even none, writes again
	writing bool
	since   time.Time // when the write in flight began (real clock)
	closed  bool
	ended   chan struct{} // closed and replaced after each write

	// write writes the file; writeFileAtomic but in tests.
	write func(path string, data []byte, mode os.FileMode) error
}

// autoNote applies change to the state in memory and has the writer put it
// on disk; it does not wait. It returns the change's number, for autoFlush.
func (a *Agent) autoNote(change func(*autoStateDisk)) uint64 {
	am := a.am
	// saveMu makes the read, change and store one step; it is never held
	// across I/O, and change may take am.mu.
	am.saveMu.Lock()
	defer am.saveMu.Unlock()
	am.mu.Lock()
	next := am.disk
	am.mu.Unlock()
	before := next
	change(&next)
	am.mu.Lock()
	defer am.mu.Unlock()
	w := &am.sw
	if reflect.DeepEqual(next, before) && !w.dirty {
		return w.want
	}
	am.disk = next
	w.want++
	w.dirty = false
	if !w.writing && !w.closed {
		w.writing, w.since = true, time.Now()
		if w.ended == nil {
			w.ended = make(chan struct{})
		}
		go a.stateLoop()
	}
	return w.want
}

// autoSave applies change and waits, at most autoSaveWait, until the state
// with it is on disk.
func (a *Agent) autoSave(change func(*autoStateDisk)) error {
	return a.autoFlush(a.autoNote(change), autoSaveWait)
}

// autoFlush waits until change seq is on disk, at most wait; at once when a
// write has been in flight for longer than wait already, so that a disk that
// does not answer costs a caller one wait, not one per save.
func (a *Agent) autoFlush(seq uint64, wait time.Duration) error {
	am := a.am
	t := time.NewTimer(wait)
	defer t.Stop()
	am.mu.Lock()
	defer am.mu.Unlock()
	w := &am.sw
	for w.ok < seq {
		switch {
		case w.done >= seq:
			// The write that took this change failed; the next change, or
			// the next save, tries again.
			return w.lastErr
		case w.closed && !w.writing:
			return errors.New("the auto-mode state file is no longer written (the agent is stopping)")
		case w.writing && time.Since(w.since) > wait:
			return fmt.Errorf("the auto-mode state file has not been written for %s: the disk does not take writes", wait)
		}
		ch := w.ended
		am.mu.Unlock()
		select {
		case <-ch:
		case <-t.C:
			am.mu.Lock()
			return fmt.Errorf("the auto-mode state file was not written within %s", wait)
		}
		am.mu.Lock()
	}
	return nil
}

// stateLoop writes the newest state until no change is left unwritten.
func (a *Agent) stateLoop() {
	am := a.am
	for {
		am.mu.Lock()
		w := &am.sw
		write := w.write
		if write == nil {
			write = writeFileAtomic
		}
		if w.done >= w.want || w.closed {
			w.writing = false
			close(w.ended)
			w.ended = make(chan struct{})
			am.mu.Unlock()
			return
		}
		next, seq := am.disk, w.want
		w.since = time.Now()
		am.mu.Unlock()

		slow := time.AfterFunc(autoSaveWait, func() {
			a.warn.set(wAutoState, fmt.Sprintf("writing the auto-mode state file %s has taken more than %s: what must be on "+
				"disk first (a release, a start of Synapse) is not done meanwhile; the watchdog does not wait for it", am.path,
				autoSaveWait))
		})
		next.Version, next.NodeID, next.UpdatedAt = autoStateSchemaVersion, a.cfg.NodeID, a.now().UTC()
		data, err := json.MarshalIndent(next, "", "  ")
		if err == nil {
			err = write(am.path, append(data, '\n'), 0o600)
		}
		slow.Stop()

		am.mu.Lock()
		w.done, w.lastErr = seq, err
		switch {
		case err == nil || errors.Is(err, errNotDurable):
			// errNotDurable: in place, but perhaps not durable (m3); counts
			// as written.
			w.ok, w.lastErr, w.dirty = seq, nil, false
			am.diskErr = nil
		default:
			w.dirty = true
		}
		close(w.ended)
		w.ended = make(chan struct{})
		am.mu.Unlock()
		switch {
		case errors.Is(err, errNotDurable):
			a.warn.set(wAutoState, "the auto-mode state file was written, but its directory could not be synced: "+err.Error())
		case err != nil:
			a.warn.set(wAutoState, "cannot write the auto-mode state file: "+err.Error())
		default:
			a.warn.clear(wAutoState)
		}
	}
}

// autoStateClose writes no more and waits for the write in flight; with
// flush, it first waits, at most autoSaveWait, for every change to be
// written (tests: an agent replaced by a new process on the same files).
func (a *Agent) autoStateClose(flush bool) {
	am := a.am
	if am == nil {
		return
	}
	if flush {
		am.mu.Lock()
		seq := am.sw.want
		am.mu.Unlock()
		_ = a.autoFlush(seq, autoSaveWait)
	}
	am.mu.Lock()
	am.sw.closed = true
	for am.sw.writing {
		ch := am.sw.ended
		am.mu.Unlock()
		<-ch
		am.mu.Lock()
	}
	am.mu.Unlock()
}
