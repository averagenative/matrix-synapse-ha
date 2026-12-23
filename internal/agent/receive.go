package agent

import (
	"errors"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
)

// The receiving side of sync (D40): a node takes pushes from the other node
// only while it is a standby, and none once its Synapse starts. The agent
// keeps the receive marker beside the sidecar's authorized_keys
// (filesync.OpenReceive); the sidecar's forced command refuses a push
// without it and stops one in progress once it goes. So a former leader
// whose sync runs on, or whose agent is stuck, cannot overwrite the config
// or delete the media of the node that serves now, whatever the sender does.
//
//   - The tick opens the marker, after the gate has answered, while the
//     node's Synapse is known not to run and may not run, and no start was
//     tried meanwhile; otherwise it removes it, without waiting.
//   - Both start guards remove it and wait, bounded, until no push runs
//     (receiveClose) before anything else is done for the start; a push
//     still running refuses the start, and the next start tries again.
//   - The marker's file operations run one at a time, a write the file
//     system did not answer included (filesync's receiver): a removal
//     behind one fails, and so refuses the start, until it has returned.
//   - While the node may run Synapse, every tick looks for the marker, and
//     removes it, loudly, if it is there (it never should be).

// receiveWait bounds the start guards' wait for a push into this node to end.
// The forced command stops one within about 1.3 s of the marker going (a
// look every 0.25 s, then SIGTERM, and SIGKILL a second later).
var receiveWait = 3 * time.Second

// receiveIOTimeout bounds the tick's write, removal or look for the marker,
// and receiveRetry is how long the tick leaves the marker alone after one
// failed: a volume that does not answer must not slow every tick (the start
// guards remove it whatever the tick did).
var receiveIOTimeout = 2 * time.Second

const receiveRetry = 30 * time.Second

type receiveState struct {
	mu sync.Mutex
	// open is what this process last made of the marker: unknown at start
	// (whatever an earlier process left) and after an operation on it that
	// failed (a write that timed out may still land), else open or closed.
	open receiveOpen
	// gen counts start guards and the starts they let through, so that the
	// tick does not open the marker after a start it did not see; starts
	// counts those whose start has not returned.
	gen    uint64
	starts int
	// retryAt: the tick leaves the marker alone until then.
	retryAt time.Time
}

type receiveOpen int8

const (
	receiveUnknown receiveOpen = iota
	receiveClosed
	receiveIsOpen
)

// receiveGen is read before the gate is asked; receiveSet opens the marker
// only if no start guard ran since.
func (a *Agent) receiveGen() uint64 {
	a.recv.mu.Lock()
	defer a.recv.mu.Unlock()
	return a.recv.gen
}

// receiveSet opens the marker when standby is true, no start guard ran since
// gen and no start is in flight; otherwise it removes it, without waiting
// for a push that runs (the start guards wait).
func (a *Agent) receiveSet(gen uint64, standby bool, epoch uint64) {
	if a.recvDir == "" {
		return
	}
	r := &a.recv
	r.mu.Lock()
	defer r.mu.Unlock()
	now := a.now()
	if now.Before(r.retryAt) {
		return
	}
	if standby && r.gen == gen && r.starts == 0 {
		if r.open == receiveIsOpen {
			return
		}
		// D42: a node that served keeps what pushes delete, for a while.
		until := a.rescueOpening(now)
		err := filesync.OpenReceive(a.recvDir, filesync.Receive{Node: a.cfg.NodeID, Epoch: epoch, Since: now,
			RescueUntil: until}, receiveIOTimeout)
		if err != nil {
			r.open = receiveUnknown
			r.retryAt = now.Add(receiveRetry)
			a.log.Error("cannot let the other node push files to this node", "error", err)
			a.warn.set(wReceiveOpen, "this node does not take file pushes from the other node: the receive marker could "+
				"not be written ("+err.Error()+"), so its media and config fall behind; synha tries again in "+
				receiveRetry.String())
			return
		}
		a.warn.clear(wReceiveOpen)
		a.warn.clear(wReceiveFound)
		r.open = receiveIsOpen
		a.rescueMarked(until)
		if until != 0 {
			a.log.Info("this node takes file pushes from the other node, and keeps what they delete or replace",
				"until", time.Unix(until, 0).UTC().Format(time.RFC3339), "dir", a.rescueDir)
			return
		}
		a.log.Info("this node takes file pushes from the other node")
		return
	}
	a.warn.clear(wReceiveOpen)
	if r.open == receiveClosed {
		// The node may run Synapse, or is about to: nothing in this
		// process writes the marker now, so it is never found. If it is
		// (a write that landed late by a way this process did not see, or
		// another process), the other node could be writing into a node
		// that serves.
		present, err := filesync.ReceivePresent(a.recvDir, receiveIOTimeout)
		if err != nil {
			r.open = receiveUnknown
			r.retryAt = now.Add(receiveRetry)
			a.log.Error("cannot make sure that the other node cannot push files to this node; a start removes the "+
				"receive marker first", "error", err)
			return
		}
		if !present {
			return
		}
		a.log.Error("FOUND THE RECEIVE MARKER while this node may run Synapse, so the other node's sync could write "+
			"into it; removing it now. Report this: synha removes the marker before every start and never writes it "+
			"while the node may serve", "dir", a.recvDir)
		a.warn.set(wReceiveFound, "the marker that lets the other node push files into this node was found while "+
			"this node may run Synapse, and removed: check this node's config and media against the other node, and "+
			"report it (D40)")
	}
	err := filesync.CloseReceive(a.recvDir, 0)
	if err != nil && !errors.Is(err, filesync.ErrPushRunning) {
		r.open = receiveUnknown
		r.retryAt = now.Add(receiveRetry)
		a.log.Error("cannot remove the marker that lets the other node push files to this node; a start removes it first",
			"error", err)
		return
	}
	if r.open == receiveIsOpen {
		a.log.Info("this node no longer takes file pushes from the other node")
	}
	r.open = receiveClosed
}

// receiveClose is the start guards' first step on the data path (D40):
// the marker is removed, so that the sidecar takes no new push and stops the
// one that runs, and the guard waits, at most receiveWait, until none runs.
// It returns the function that ends the start for the tick (call it once the
// start returned or was refused after this); an error refuses the start.
func (a *Agent) receiveClose() (func(), error) {
	if a.recvDir == "" {
		return func() {}, nil
	}
	a.rescueServed(false) // D42: the node is about to serve; no wait on the start's path
	r := &a.recv
	r.mu.Lock()
	r.gen++
	r.starts++
	t0 := a.now()
	err := filesync.CloseReceive(a.recvDir, receiveWait)
	if err == nil || errors.Is(err, filesync.ErrPushRunning) {
		r.open = receiveClosed
	} else {
		r.open = receiveUnknown
	}
	r.mu.Unlock()
	var once sync.Once
	end := func() {
		once.Do(func() {
			r.mu.Lock()
			r.gen++
			r.starts--
			r.mu.Unlock()
		})
	}
	if err != nil {
		end()
		why := "the receive marker could not be removed (" + err.Error() + ")"
		if errors.Is(err, filesync.ErrPushRunning) {
			why = "a file push from the other node into this node did not end within " + receiveWait.String()
		}
		a.warn.set(wReceive, "Synapse is not started: "+why+"; a push must not write into a node whose Synapse runs "+
			"(D40); every start attempt tries again")
		return nil, errors.New("Synapse is not started: " + why)
	}
	a.warn.clear(wReceive)
	if d := a.now().Sub(t0); d > 100*time.Millisecond {
		a.log.Info("waited for a file push from the other node to stop before the start", "took", d.Round(time.Millisecond))
	}
	return end, nil
}
