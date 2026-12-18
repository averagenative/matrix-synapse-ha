package filesync

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// The receiving side of a push decides whether it takes one (design D40):
// a node takes pushes only while its agent says it is a standby, so a former
// leader whose sync runs on, or whose agent is stuck, can never write into
// the node that serves now. The agent and the sidecar share a directory (the
// sidecar's /etc/synha-sshd, beside authorized_keys). In it:
//
//   - ReceiveMarker, written by the agent while its node may take pushes and
//     removed before the node starts Synapse. The sidecar's forced command
//     (synha-rrsync) refuses a push without it, and stops a push in progress
//     within a quarter of a second once it is gone or changed.
//   - ReceiveLock, which the forced command holds with a shared flock(2) for
//     as long as any process of the push lives (rsync inherits it), and
//     which the agent takes exclusively after removing the marker: once it
//     has it, no push runs and none can start.
const (
	ReceiveMarker = "receive"
	ReceiveLock   = "receive.lock"
)

// ErrPushRunning is CloseReceive's answer when a push still runs at the end
// of its wait.
var ErrPushRunning = errors.New("a push from the other node is still running into this node")

// Receive is the marker's content. The forced command takes pushes only when
// Accept is true; the rest says who wrote it, for people, except
// RescueUntil.
type Receive struct {
	Accept bool      `json:"accept"`
	Node   string    `json:"node"`
	Epoch  uint64    `json:"epoch"`
	Since  time.Time `json:"since"`
	Nonce  string    `json:"nonce"`
	// RescueUntil is when the rescue window ends, in Unix seconds (D42):
	// until then the forced command keeps what a push deletes or replaces
	// in RescueDirName. Zero (left out): no window. The forced command
	// ignores a value that is not an integer, and does not stop a push
	// when only this field changes.
	RescueUntil int64 `json:"rescue_until,omitempty"`
}

// ErrReceiveClosed is UpdateReceiveRescue's answer when the marker is not in
// place: it never writes one.
var ErrReceiveClosed = errors.New("the receive marker is not in place")

// OpenReceive lets the node take pushes: it makes sure the lock file exists,
// then writes the marker (replacing it whole, so the forced command never
// reads half a file). Each marker carries a new nonce, so that the forced
// command sees a marker removed and written again between two looks as
// changed. A file system that does not answer makes it fail after wait; the
// write may then still land, but no other operation on the marker begins
// until it has returned (see receiver).
func OpenReceive(dir string, r Receive, wait time.Duration) error {
	var n [8]byte
	if _, err := rand.Read(n[:]); err != nil {
		return err
	}
	r.Accept, r.Nonce = true, hex.EncodeToString(n[:])
	rc := receiverFor(dir)
	return rc.do(wait, "write the receive marker", func() error { return rc.openReceive(dir, r) })
}

func (rc *receiver) openReceive(dir string, r Receive) error {
	rc.step("lock")
	lock := filepath.Join(dir, ReceiveLock)
	f, err := os.OpenFile(lock, os.O_RDONLY|os.O_CREATE, 0o644) // #nosec G302 G304 -- locked by the sync sidecar; holds nothing
	if err != nil {
		return fmt.Errorf("create the receive lock: %w", err)
	}
	_ = f.Close()
	return rc.writeMarker(dir, r)
}

// UpdateReceiveRescue sets the rescue window's end in the marker that is in
// place (D42), keeping the rest of it, its nonce included, so that a push
// that runs goes on. It never writes a marker that is not there
// (ErrReceiveClosed): only OpenReceive lets the node take pushes.
func UpdateReceiveRescue(dir string, until int64, wait time.Duration) error {
	rc := receiverFor(dir)
	return rc.do(wait, "update the receive marker", func() error {
		rc.step("read")
		data, err := os.ReadFile(filepath.Join(dir, ReceiveMarker)) // #nosec G304 -- the agent's own marker
		if errors.Is(err, fs.ErrNotExist) {
			return ErrReceiveClosed
		}
		if err != nil {
			return fmt.Errorf("read the receive marker: %w", err)
		}
		var r Receive
		if err := json.Unmarshal(data, &r); err != nil || !r.Accept {
			return fmt.Errorf("the receive marker in place is not one this agent wrote: %q", data)
		}
		r.RescueUntil = until
		return rc.writeMarker(dir, r)
	})
}

// writeMarker replaces the marker whole, so the forced command never reads
// half a file.
func (rc *receiver) writeMarker(dir string, r Receive) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	rc.step("write")
	tmp, err := os.CreateTemp(dir, "."+ReceiveMarker+".*")
	if err != nil {
		return fmt.Errorf("write the receive marker: %w", err)
	}
	_, werr := tmp.Write(append(data, '\n'))
	cerr := tmp.Close()
	// Read by the sync sidecar, whatever user its forced command runs as.
	if err := errors.Join(werr, cerr, os.Chmod(tmp.Name(), 0o644)); err != nil { // #nosec G302 -- holds nothing secret
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("write the receive marker: %w", err)
	}
	rc.step("rename")
	if err := os.Rename(tmp.Name(), filepath.Join(dir, ReceiveMarker)); err != nil {
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("write the receive marker: %w", err)
	}
	return nil
}

// CloseReceive stops the node taking pushes: it removes the marker, then
// waits up to wait for every push that runs to end (the forced command stops
// one within about a second of the marker going). nil means that no push
// runs and none can start until OpenReceive; ErrPushRunning that one still
// ran when the wait ended, the marker being removed. Any other error leaves
// the marker as it may be: in particular, while an earlier operation on it
// has not returned (a write the file system did not answer, which may still
// land), CloseReceive fails without touching it, since a removal before that
// write lands would be undone by it.
func CloseReceive(dir string, wait time.Duration) error {
	deadline := time.Now().Add(wait)
	rc := receiverFor(dir)
	return rc.do(wait+receiveIOGrace, "remove the receive marker", func() error { return rc.closeReceive(dir, deadline) })
}

// ReceivePresent reports whether the marker is in place, looking in turn
// with the other operations on it, within wait.
func ReceivePresent(dir string, wait time.Duration) (bool, error) {
	rc := receiverFor(dir)
	var present bool
	err := rc.do(wait, "look for the receive marker", func() error {
		rc.step("stat")
		_, err := os.Lstat(filepath.Join(dir, ReceiveMarker))
		if err == nil {
			present = true
			return nil
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	})
	return present, err
}

// receiveIOGrace is how long the marker's file operations may take beyond a
// wait before the file system counts as not answering.
const receiveIOGrace = 500 * time.Millisecond

// A receiver runs the file operations on one directory's marker one at a
// time in this process, including one whose caller stopped waiting for it:
// a write of the marker that the file system did not answer may land at any
// later time, so nothing else may touch the marker until it has returned. A
// removal that ran meanwhile would be undone by it, and the node could start
// Synapse with pushes allowed, the order the marker exists to rule out.
type receiver struct {
	// slot is held by the operation that runs, from before its first file
	// operation until its last has returned.
	slot chan struct{}
	mu   sync.Mutex
	// what holds slot, since when (for the error of one that waits).
	what  string
	since time.Time
	hook  atomic.Pointer[func(step string)]
}

var (
	receiversMu sync.Mutex
	receivers   = map[string]*receiver{}
)

func receiverFor(dir string) *receiver {
	key := filepath.Clean(dir)
	receiversMu.Lock()
	defer receiversMu.Unlock()
	rc := receivers[key]
	if rc == nil {
		rc = &receiver{slot: make(chan struct{}, 1)}
		receivers[key] = rc
	}
	return rc
}

// SetReceiveHook makes each file operation on the marker in dir call hook
// first, with its step: "lock", "write" and "rename" (OpenReceive), "read",
// "write" and "rename" (UpdateReceiveRescue), "remove" (CloseReceive),
// "stat" (ReceivePresent). For tests: a hook that blocks
// stands in for a file system that does not answer. nil removes it.
func SetReceiveHook(dir string, hook func(step string)) {
	rc := receiverFor(dir)
	if hook == nil {
		rc.hook.Store(nil)
		return
	}
	rc.hook.Store(&hook)
}

func (rc *receiver) step(name string) {
	if h := rc.hook.Load(); h != nil {
		(*h)(name)
	}
}

// do runs f once no other operation on the marker runs, and returns its
// error; or one saying that the file system does not answer, when f could
// not begin within d (it then never runs) or has not returned after d (it
// goes on, and holds back every later operation until it returns).
func (rc *receiver) do(d time.Duration, what string, f func() error) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case rc.slot <- struct{}{}:
	default:
		select {
		case rc.slot <- struct{}{}:
		case <-t.C:
			rc.mu.Lock()
			held, since := rc.what, rc.since
			rc.mu.Unlock()
			return fmt.Errorf("could not %s: an attempt to %s begun %s ago has not returned (the file system does not answer)",
				what, held, time.Since(since).Round(time.Millisecond))
		}
	}
	rc.mu.Lock()
	rc.what, rc.since = what, time.Now()
	rc.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		err := f()
		<-rc.slot
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-t.C:
		return fmt.Errorf("could not %s within %s: the file system does not answer", what, d)
	}
}

func (rc *receiver) closeReceive(dir string, deadline time.Time) error {
	rc.step("remove")
	if err := os.Remove(filepath.Join(dir, ReceiveMarker)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove the receive marker: %w", err)
	}
	f, err := os.Open(filepath.Join(dir, ReceiveLock))
	if errors.Is(err, fs.ErrNotExist) {
		// The forced command refuses every push without the lock file.
		return nil
	}
	if err != nil {
		return fmt.Errorf("open the receive lock: %w", err)
	}
	defer func() { _ = f.Close() }()
	return waitNoPush(f, deadline)
}

// ReceiveOpen reports whether the marker is in place (for status and tests).
func ReceiveOpen(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, ReceiveMarker))
	return err == nil
}

// ReadReceive returns the marker in place (for status and tests).
func ReadReceive(dir string) (Receive, error) {
	var r Receive
	data, err := os.ReadFile(filepath.Join(dir, ReceiveMarker)) // #nosec G304 -- the agent's own marker
	if err != nil {
		return r, err
	}
	err = json.Unmarshal(data, &r)
	return r, err
}
