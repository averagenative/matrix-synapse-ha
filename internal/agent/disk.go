package agent

// The Postgres data volume (D37). A primary whose volume is full can stay up
// and keep answering: the WAL goes on while recycled segments last, so
// pg_is_in_recovery() and a WAL-only write probe both look fine, but every
// table or index that needs a new block fails with "could not extend file".
// Patroni sees a healthy primary and does nothing. The agent looks at the
// volume from inside the Postgres container (it does not mount it): df, and a
// test write of one new block as the database's user. Status names the
// condition on every data node, in both modes. In automatic mode a leader
// whose test write keeps failing hands leadership to the other node, when
// that node can take it: Synapse stops, the standby catches up, and this
// node's Postgres is killed and held stopped (disk_stepdown.go), not
// Patroni's switchover, whose demotion checkpoints, and a checkpoint on a
// full volume PANICs.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

const (
	// diskEvery is how often the volume is looked at.
	diskEvery = 10 * time.Second
	// diskTimeout bounds one look (through the probe shell in the
	// container, postgres.Manager.Disk; slow under load).
	diskTimeout = 20 * time.Second
	// diskFresh is how old a reading may be and still count.
	diskFresh = 6 * diskEvery
	// diskStepDownAfter consecutive failed test writes make a leader in
	// automatic mode hand over: about half a minute.
	diskStepDownAfter = 3
	// diskStepDownBackoff spaces handovers for a full volume.
	diskStepDownBackoff = 30 * time.Minute
	// Below diskCriticalMin or diskCriticalFrac of the volume, whichever is
	// larger, the volume counts as almost full (a problem); below
	// diskLowFrac, as low (a warning).
	diskCriticalMin  = 64 << 20
	diskCriticalFrac = 0.01
	diskLowFrac      = 0.10
	// diskBlock is one Postgres block: with less than that free the volume
	// is full whatever the test write said, or when it was not run.
	diskBlock = 8192
)

// DiskProber is a Postgres that can look at its data volume.
type DiskProber interface {
	Disk(ctx context.Context) (postgres.Disk, error)
}

// diskWatch is what the agent knows about its data volume.
type diskWatch struct {
	mu sync.Mutex
	// at is the last good reading's time; err the last look's error.
	at   time.Time
	disk postgres.Disk
	err  error
	// failures counts consecutive readings whose test write found no space.
	failures int
	// stepAt is the last handover requested for a full volume; judged, the
	// reading the last decision was made on (one decision per reading, so
	// that the peer and Patroni are asked at most once a look).
	stepAt time.Time
	judged time.Time
}

type diskLevel int

const (
	diskUnknown diskLevel = iota
	diskOK
	diskLow
	diskAlmostFull
	diskWriteFails
	diskFull
)

// diskVerdict grades a reading and says why in words.
func diskVerdict(d postgres.Disk) (diskLevel, string) {
	if d.SizeBytes <= 0 {
		return diskUnknown, ""
	}
	free := fmt.Sprintf("%s of %s free", byteSize(d.AvailBytes), byteSize(d.SizeBytes))
	critical := max(int64(diskCriticalMin), int64(float64(d.SizeBytes)*diskCriticalFrac))
	switch {
	case d.NoSpace():
		return diskFull, fmt.Sprintf("the Postgres data volume is full: a test write of one block failed (%s); %s. "+
			"Postgres cannot grow any table, so most of Synapse's writes fail", d.WriteErr, free)
	case d.WriteErr != "":
		return diskWriteFails, fmt.Sprintf("writes to the Postgres data volume fail: a test write of one block failed (%s); %s", d.WriteErr, free)
	case d.AvailBytes < diskBlock && !d.Probed:
		// The probe writes only once the directory holds a database: after
		// a restart on a full volume Postgres may not get that far.
		return diskFull, fmt.Sprintf("the Postgres data volume is full: %s, less than one block; the test write could not be run "+
			"(the data directory holds no database)", free)
	case d.AvailBytes < diskBlock:
		return diskFull, fmt.Sprintf("the Postgres data volume is full: %s, less than one block", free)
	case d.AvailBytes < critical:
		return diskAlmostFull, fmt.Sprintf("the Postgres data volume is almost full: %s", free)
	case float64(d.AvailBytes) < float64(d.SizeBytes)*diskLowFrac:
		return diskLow, fmt.Sprintf("the Postgres data volume is low on space: %s", free)
	}
	return diskOK, ""
}

// byteSize is n in binary units, for people.
func byteSize(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit && exp < 4; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTP"[exp])
}

// diskLoop looks at the data volume every diskEvery until ctx ends.
func (a *Agent) diskLoop(ctx context.Context) {
	if _, ok := a.postgres().(DiskProber); !ok {
		return
	}
	t := time.NewTicker(diskEvery)
	defer t.Stop()
	for {
		a.diskCheck(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// diskPatroniFresh is how recent an answer from Patroni as this node must be
// for a look at the data volume in automatic mode (diskWaitsForPatroni).
const diskPatroniFresh = 30 * time.Second

// diskWaitsForPatroni reports whether, in automatic mode on a data node, the
// look waits because Patroni has not answered as this node lately. The
// probe's shell is a process in the Postgres container. Before Patroni runs
// there, the container runs only the start guard, which waits for etcd and
// then clears a stale postmaster.pid; a shell started then would be one more
// process of the new container instance, holding a PID that a stale
// postmaster.pid may name, and Postgres's crash recovery in single-user mode
// refuses to start while the PID in that file is alive (see
// remove_stale_pid in synha-guard.py, which removes such a file when the
// guard is the container's main process). The look does not wait for
// Postgres itself: a volume so full that Postgres crashes in a loop, while
// Patroni keeps answering, must still be reported.
func (a *Agent) diskWaitsForPatroni() bool {
	if a.am == nil || a.am.witness {
		return false
	}
	a.am.mu.Lock()
	v := a.am.view
	a.am.mu.Unlock()
	return !v.asked || v.status.Name != a.cfg.NodeID || a.now().Sub(v.at) > diskPatroniFresh
}

// diskCheck takes one look at the data volume and updates the warnings.
func (a *Agent) diskCheck(ctx context.Context) {
	p, ok := a.postgres().(DiskProber)
	if !ok {
		return
	}
	if a.diskWaitsForPatroni() {
		// No look: like a failed one, it neither counts nor resets.
		a.diskWarnings()
		return
	}
	dctx, cancel := context.WithTimeout(ctx, diskTimeout)
	d, err := p.Disk(dctx)
	cancel()
	if ctx.Err() != nil {
		return
	}
	w := &a.disk
	w.mu.Lock()
	w.err = err
	if err == nil {
		was := w.disk.NoSpace()
		w.at, w.disk = a.now(), d
		// A look that failed (the container is stopped, the probe shell
		// did not answer in time) neither counts nor resets the run of
		// failed writes.
		if d.NoSpace() {
			w.failures++
		} else {
			w.failures = 0
		}
		if d.Probed && d.WriteErr == "" {
			defer a.diskGaveUpClear()
		}
		switch {
		case d.NoSpace() && !was:
			a.log.Warn("the Postgres data volume is full: a test write failed", "error", d.WriteErr,
				"avail_bytes", d.AvailBytes, "size_bytes", d.SizeBytes)
		case !d.NoSpace() && was:
			a.log.Info("the Postgres data volume accepts writes again", "avail_bytes", d.AvailBytes)
		}
	} else if !errors.Is(err, postgres.ErrNotRunning) {
		a.log.Debug("could not look at the Postgres data volume", "error", err)
	}
	w.mu.Unlock()
	a.diskWarnings()
}

// diskReading is the last good reading while it is fresh.
func (a *Agent) diskReading() (postgres.Disk, time.Time, bool) {
	w := &a.disk
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.at.IsZero() || a.now().Sub(w.at) > diskFresh {
		return postgres.Disk{}, w.at, false
	}
	return w.disk, w.at, true
}

// diskWarnings sets postgres.disk_full or postgres.disk_low from the
// reading.
func (a *Agent) diskWarnings() {
	d, _, ok := a.diskReading()
	lvl, msg := diskVerdict(d)
	if !ok {
		lvl = diskUnknown
	}
	switch {
	case lvl >= diskAlmostFull:
		a.warn.set(wDiskFull, msg)
		a.warn.clear(wDiskLow)
	case lvl == diskLow:
		a.warn.set(wDiskLow, msg)
		a.warn.clear(wDiskFull)
	default:
		a.warn.clear(wDiskFull)
		a.warn.clear(wDiskLow)
	}
	if lvl != diskFull {
		// A handover for a full volume is history once it has room.
		a.warn.clear(wAutoDiskHandover)
	}
}

// diskIsFull reports whether the fresh reading grades the volume full.
func (a *Agent) diskIsFull() bool {
	d, _, ok := a.diskReading()
	lvl, _ := diskVerdict(d)
	return ok && lvl == diskFull
}

// diskProblem is the volume as a problem for status: full, almost full, or
// failing writes; "" otherwise.
func (a *Agent) diskProblem() string {
	d, _, ok := a.diskReading()
	if !ok {
		return ""
	}
	if lvl, msg := diskVerdict(d); lvl >= diskAlmostFull {
		return msg
	}
	return ""
}

// diskReport is the reading for the peer API and status, or nil.
func (a *Agent) diskReport() *api.DataVolume {
	w := &a.disk
	w.mu.Lock()
	d, at := w.disk, w.at
	w.mu.Unlock()
	if at.IsZero() {
		return nil
	}
	return &api.DataVolume{SizeBytes: d.SizeBytes, AvailBytes: d.AvailBytes, WriteError: d.WriteErr,
		NoSpace: d.NoSpace(), Probed: d.Probed, AgeSeconds: a.now().Sub(at).Seconds()}
}

// peerDiskBlocker says why the other node's data volume does not let it
// take over from a full one, or "".
func peerDiskBlocker(ns api.NodeState, err error) string {
	switch {
	case err != nil:
		return "its agent did not answer: " + err.Error()
	case ns.DataVolume == nil:
		return "it does not report its data volume (an older version, or its Postgres container is not running)"
	case ns.DataVolume.AgeSeconds > diskFresh.Seconds():
		return fmt.Sprintf("its last look at its data volume is %.0fs old", ns.DataVolume.AgeSeconds)
	}
	dv := ns.DataVolume
	// An older peer does not report Probed: it reads as a write not tried.
	lvl, msg := diskVerdict(postgres.Disk{SizeBytes: dv.SizeBytes, AvailBytes: dv.AvailBytes, WriteErr: dv.WriteError, Probed: dv.Probed})
	if dv.NoSpace && lvl < diskFull {
		lvl, msg = diskFull, "its data volume is full"
	}
	switch {
	case lvl == diskUnknown:
		return "it reports no size for its data volume"
	case lvl >= diskAlmostFull:
		return "on that node, " + msg
	}
	return ""
}

// autoDiskStepDown hands leadership over when this leader's data volume
// stays full (D37): diskStepDownAfter failed test writes in a row, the other
// node a streaming replica within the lag limit whose own volume is not
// full, and no such handover in the last diskStepDownBackoff. The handover is
// diskHandOver's: Synapse stops here first, the standby catches up, this
// node's Postgres is killed and held, and the other node claims the next
// epoch.
func (a *Agent) autoDiskStepDown(ctx context.Context, pc PatroniClient) {
	w := &a.disk
	w.mu.Lock()
	failures, last, at, judged := w.failures, w.stepAt, w.at, w.judged
	w.mu.Unlock()
	if _, _, fresh := a.diskReading(); failures < diskStepDownAfter || !fresh {
		a.warn.clear(wAutoDiskHandover)
		return
	}
	if !at.After(judged) {
		return
	}
	w.mu.Lock()
	w.judged = at
	w.mu.Unlock()
	other, ok := a.cfg.OtherData()
	if !ok {
		a.warn.set(wAutoDiskHandover, "the Postgres data volume stays full, and auto.members lists no other data node to hand over to")
		return
	}
	if !last.IsZero() && a.now().Sub(last) < diskStepDownBackoff {
		a.warn.set(wAutoDiskHandover, fmt.Sprintf("the Postgres data volume stays full; a handover to %s was requested at %s "+
			"and is not requested again before %s; free space on this node", other.NodeID,
			last.UTC().Format(time.RFC3339), last.Add(diskStepDownBackoff).UTC().Format(time.RFC3339)))
		return
	}
	cl, err := a.autoRefreshCluster(ctx, pc, true)
	why := handoverBlocker(cl, err, other.NodeID, a.cfg.Auto.Patroni.MaximumLagOnFailover)
	if why == "" {
		why = a.peerDiskBlocker(ctx, other.NodeID)
	}
	if why != "" {
		a.log.Warn("the Postgres data volume stays full, but leadership is not handed over", "to", other.NodeID, "reason", why)
		a.warn.set(wAutoDiskHandover, fmt.Sprintf("the Postgres data volume stays full, but leadership is not handed to %s: %s; "+
			"this node keeps serving with failing writes until space is freed", other.NodeID, why))
		return
	}
	w.mu.Lock()
	w.stepAt = a.now()
	w.mu.Unlock()
	a.log.Warn("handing leadership to the other data node: the Postgres data volume is full", "to", other.NodeID,
		"failed_writes", failures)
	a.diskHandOver(ctx, other.NodeID)
}

// peerDiskBlocker asks the other node's agent about its data volume.
func (a *Agent) peerDiskBlocker(ctx context.Context, other string) string {
	peer, pi := a.peerClient()
	if peer == nil {
		return "no peer is registered, so its data volume is not known"
	}
	if pi.NodeID != other {
		return fmt.Sprintf("the registered peer is %s, not %s", pi.NodeID, other)
	}
	pctx, cancel := context.WithTimeout(ctx, autoStatusTimeout)
	defer cancel()
	ns, err := peer.State(pctx)
	return peerDiskBlocker(ns, err)
}

// ByteSize is n in binary units, for people.
func ByteSize(n int64) string { return byteSize(n) }
