package agent

// Synapse's serving lease file (design D39). In automatic mode the agent
// writes, to synapse.lease_dir, when the serving lease it holds lets Synapse
// run until; the Synapse container mounts that directory read-only, and its
// start gate (deploy/compose/synapse-start.sh), which stays the container's
// main process, stops Synapse when that time has come: SIGTERM at the
// deadline, SIGKILL kill_after seconds later. So Synapse stops at the end of
// its lease without the container engine, and without the agent.
//
// The deadline is the machine's own stop point (serve.State.Status's StopIn
// from the same clock sample as the step), never later, on the boot clock and
// on the wall clock as the start token has them (D33): the gate stops Synapse
// when either has come. When the machine says Synapse may not run, the file
// says so at once (an expired lease).
//
// The file is written whole and renamed into place, without fsync: it lives
// on a tmpfs, and a host that goes down takes Synapse with it. The writes
// run in a goroutine of their own, one at a time, so the tick and the guard
// never wait for them; only a start waits, a bounded time, for the lease it
// was granted to be in the file (a start without it would be refused by the
// gate). A write that has not finished after leaseWriteSlow is shown in
// status.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/serve"
)

const (
	// leaseFileName is the lease file's name in synapse.lease_dir.
	leaseFileName = "lease"
	// leaseEnv names the lease file in the Synapse container's environment;
	// the start gate watches the file only when it is set.
	leaseEnv = "SYNHA_SERVE_LEASE"
	// leaseWriteSlow is how long a write of the lease file may take before
	// status says so; leaseFlushWait how long a start waits for its lease
	// to be written.
	leaseWriteSlow = time.Second
	leaseFlushWait = 2 * time.Second
	// leaseLater: a deadline later than the one in the file by less than
	// this is not written (every value is at most the machine's stop point,
	// so one a little early is still right).
	leaseLater = 100 * time.Millisecond
)

// leaseFile is the lease file's content. The gate reads boot_id, boot_until,
// boot_written, not_after and kill_after; the rest is for people.
type leaseFile struct {
	BootID      string  `json:"boot_id"`
	BootUntil   float64 `json:"boot_until"`
	BootWritten float64 `json:"boot_written"`
	NotAfter    float64 `json:"not_after"`
	NotAfterUTC string  `json:"not_after_utc,omitempty"`
	KillAfter   float64 `json:"kill_after"`
	Node        string  `json:"node"`
	Epoch       uint64  `json:"epoch,omitempty"`
	Expired     bool    `json:"expired,omitempty"`
}

// leaseWriter writes the newest lease, one write at a time.
type leaseWriter struct {
	file      string
	warn      func(msg string) // "" clears
	slowAfter time.Duration

	mu      sync.Mutex
	want    leaseFile
	have    bool
	wantSeq uint64
	doneSeq uint64
	doneErr error
	writing bool
	closed  bool
	done    chan struct{} // closed and replaced after each write
}

// close ends the writes and waits for the one in flight (for tests, whose
// directory goes away).
func (w *leaseWriter) close() {
	w.mu.Lock()
	w.closed = true
	for w.writing {
		ch := w.done
		w.mu.Unlock()
		<-ch
		w.mu.Lock()
	}
	w.mu.Unlock()
}

func newLeaseWriter(dir string, warn func(string)) *leaseWriter {
	return &leaseWriter{file: filepath.Join(dir, leaseFileName), warn: warn, slowAfter: leaseWriteSlow, done: make(chan struct{})}
}

// leaseFor is the lease the machine's state s grants at now.
func leaseFor(s serve.State, now serve.Clock, node string, killAfter time.Duration) (leaseFile, bool) {
	l := leaseFile{BootID: now.Boot.ID, KillAfter: killAfter.Seconds(), Node: node}
	if now.Boot.ID == "" {
		// No boot clock now: the file keeps the lease it has, which ends
		// on its own.
		return l, false
	}
	st := s.Status(now)
	stopIn := st.StopIn
	if !s.MayRun(now) {
		// Expired: it ends now, so that the watcher sends SIGTERM at once
		// and SIGKILL kill_after later, as the agent's own stop does.
		// offer, and the watcher, keep it from ending later than the
		// lease before it.
		l.Expired, stopIn = true, 0
	}
	l.Epoch = st.Epoch
	l.BootUntil = (now.Boot.Up + stopIn).Seconds()
	l.BootWritten = now.Boot.Up.Seconds()
	until := now.Wall.Add(stopIn)
	l.NotAfter = float64(until.UnixNano()) / 1e9
	l.NotAfterUTC = until.UTC().Format(time.RFC3339Nano)
	return l, true
}

// offer makes l the lease to write, unless the file is to say nearly the
// same. It never blocks.
func (w *leaseWriter) offer(l leaseFile) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if l.Expired && w.have && !w.want.Expired && w.want.BootID == l.BootID {
		// An expired lease ends now, or when the one before it ends if
		// that is earlier: never later than a lease the machine granted.
		if w.want.BootUntil < l.BootUntil {
			l.BootUntil = w.want.BootUntil
		}
		if w.want.NotAfter < l.NotAfter {
			l.NotAfter, l.NotAfterUTC = w.want.NotAfter, w.want.NotAfterUTC
		}
	}
	if w.have && sameLease(w.want, l) {
		return
	}
	w.want, w.have = l, true
	w.wantSeq++
	if !w.writing && !w.closed {
		w.writing = true
		go w.loop()
	}
}

// sameLease: writing b over a would change nothing that matters: the same
// expiry, or deadlines at most leaseLater later on both clocks. A deadline
// that is earlier at all is always written, so that the file never ends after
// the machine's stop point; one that is later by less than leaseLater is not,
// which leaves the file that much earlier than the stop point, never later.
func sameLease(a, b leaseFile) bool {
	if a.Expired || b.Expired {
		return a.Expired == b.Expired && a.BootID == b.BootID
	}
	tol := leaseLater.Seconds()
	later := func(old, new float64) bool { return new >= old && new-old < tol }
	return a.BootID == b.BootID && a.Epoch == b.Epoch && a.KillAfter == b.KillAfter &&
		later(a.BootUntil, b.BootUntil) && later(a.NotAfter, b.NotAfter)
}

func (w *leaseWriter) loop() {
	for {
		w.mu.Lock()
		if w.doneSeq == w.wantSeq || w.closed {
			w.writing = false
			close(w.done)
			w.done = make(chan struct{})
			w.mu.Unlock()
			return
		}
		l, seq := w.want, w.wantSeq
		w.mu.Unlock()

		slow := time.AfterFunc(w.slowAfter, func() {
			w.warn(fmt.Sprintf("writing Synapse's serving lease file %s has taken more than %s; its lease watcher stops "+
				"Synapse at the end of the lease it last read (D39)", w.file, w.slowAfter))
		})
		err := writeLeaseFile(w.file, l)
		slow.Stop()
		if err != nil {
			w.warn(fmt.Sprintf("Synapse's serving lease file could not be written (%v); its lease watcher stops Synapse at "+
				"the end of the lease it last read, and a start of Synapse is refused (D39)", err))
		} else {
			w.warn("")
		}

		w.mu.Lock()
		w.doneSeq, w.doneErr = seq, err
		close(w.done)
		w.done = make(chan struct{})
		w.mu.Unlock()
	}
}

// flush waits, at most wait, until the lease offered last is in the file.
func (w *leaseWriter) flush(wait time.Duration) error {
	t := time.NewTimer(wait)
	defer t.Stop()
	w.mu.Lock()
	seq := w.wantSeq
	for w.doneSeq < seq {
		ch := w.done
		w.mu.Unlock()
		select {
		case <-ch:
		case <-t.C:
			return fmt.Errorf("the serving lease file %s of Synapse was not written within %s", w.file, wait)
		}
		w.mu.Lock()
	}
	err := w.doneErr
	w.mu.Unlock()
	if err != nil {
		return fmt.Errorf("the serving lease file of Synapse could not be written: %w", err)
	}
	return nil
}

func writeLeaseFile(file string, l leaseFile) error {
	data, err := json.Marshal(l)
	if err != nil {
		return err
	}
	dir := filepath.Dir(file)
	// Readable by the Synapse container whatever user its gate runs as.
	if err := os.MkdirAll(dir, 0o755); err != nil { // #nosec G301 -- holds nothing secret
		return err
	}
	tmp := file + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil { // #nosec G306 -- read by the Synapse container
		return err
	}
	return os.Rename(tmp, file)
}

// publishLease offers the lease the machine grants now (D39). Called with
// a.am.mu held, after every step.
func (a *Agent) publishLease(s serve.State, now serve.Clock) {
	w := a.am.leaseW
	if w == nil {
		return
	}
	if l, ok := leaseFor(s, now, a.cfg.NodeID, config.CeilSecond(a.cfg.Synapse.StopTimeout)); ok {
		w.offer(l)
	}
}

// flushLease waits for the lease of a start just granted to be in the file.
func (a *Agent) flushLease() error {
	if a.am.leaseW == nil {
		return errors.New("synapse.lease_dir is not set, so Synapse's lease watcher has no lease to watch (D39)")
	}
	return a.am.leaseW.flush(leaseFlushWait)
}

// leaseWatcherProblem says what keeps the Synapse container's start gate
// from watching the serving lease in dir (D39): "" when SYNHA_SERVE_LEASE
// names the lease file and the directory is mounted read-only.
func leaseWatcherProblem(ct engine.Container, dir string) string {
	want := path.Join(dir, leaseFileName)
	env, set := "", false
	for _, e := range ct.Env {
		if v, ok := strings.CutPrefix(e, leaseEnv+"="); ok {
			env, set = v, true
		}
	}
	switch {
	case !set || env == "":
		return leaseEnv + " is not set in its environment, so its start gate does not watch the serving lease"
	case path.Clean(env) != want:
		return fmt.Sprintf("%s is %s, not %s", leaseEnv, env, want)
	}
	for _, m := range ct.Mounts {
		if path.Clean(m.Destination) != path.Clean(dir) {
			continue
		}
		if m.RW {
			return fmt.Sprintf("it mounts the serving lease directory %s read-write; mount it read-only", dir)
		}
		return ""
	}
	return fmt.Sprintf("it does not mount the serving lease directory at %s", dir)
}

// leaseWatcherMessage is the status text of a Synapse container without the
// lease watcher.
func leaseWatcherMessage(problem string) string {
	return "the Synapse container does not run synha's lease watcher (" + problem + "), so a Synapse whose serving " +
		"lease has ended runs on while the container engine does not answer; recreate it from the compose file of this " +
		"release (`compose up --no-start --force-recreate synapse`). In automatic mode Synapse is not started here until then (D39)"
}
