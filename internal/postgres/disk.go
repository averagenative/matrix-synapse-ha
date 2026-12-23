package postgres

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// Disk is the file system of the data directory as the database's own user
// sees it, and whether that user could write a new block there.
type Disk struct {
	// SizeBytes and AvailBytes are df's size and the space left to
	// unprivileged users (the database runs as one).
	SizeBytes  int64
	AvailBytes int64
	// Probed is whether a write was tried: only once the directory holds a
	// database, since an initdb or a base backup needs it empty.
	Probed bool
	// WriteErr is why the test write failed; "" when it worked or was not
	// tried.
	WriteErr string
}

// NoSpace reports whether the test write failed for lack of space.
func (d Disk) NoSpace() bool {
	return strings.Contains(d.WriteErr, "No space left on device") || strings.Contains(d.WriteErr, "Disk quota exceeded")
}

// diskUser runs the probe: the official images' database user, so that
// space reserved for root does not hide a full file system.
const diskUser = "postgres"

// diskProbe is a shell function that prints df's line for the data
// directory $d, then writes and removes one 8 KiB block in pg_stat_tmp, a
// directory that initdb and base backups create and whose contents base
// backups and pg_rewind skip. A new block is what a table or index that
// grows needs; a write probe that only touches the WAL succeeds while
// recycled segments last, so it would not see this. Nothing is tried before
// the directory holds a database: an initdb or a base backup needs it empty,
// and no directory is created. Its last line is "probe: ...".
const diskProbe = `probe() {
df -Pk "$d" | tail -n 1
t="$d/pg_stat_tmp"
if [ ! -f "$d/PG_VERSION" ] || [ ! -d "$t" ]; then echo "probe: none"; return 0; fi
f="$t/synha_disk_probe"
err=$(dd if=/dev/zero of="$f" bs=8192 count=1 2>&1 >/dev/null)
rc=$?
rm -f "$f"
if [ "$rc" -eq 0 ]; then echo "probe: ok"; else echo "probe: failed: $(echo "$err" | head -n 1)"; fi
}`

// diskScript runs the probe once: the one-shot exec, for an engine that
// cannot stream.
const diskScript = `d="$1"
` + diskProbe + `
probe`

// diskLoopScript is the probe session's shell: for every line read it runs
// the probe and then echoes the line, which ends that probe's output. Its
// stderr goes to its stdout, so a message from df or dd is part of the
// reading (and fails to parse) rather than sitting unread on another stream.
const diskLoopScript = `d="$1"
exec 2>&1
` + diskProbe + `
while IFS= read -r m; do probe; echo "$m"; done`

// ErrNoDataDir is returned by Disk when no data directory is configured.
var ErrNoDataDir = errors.New("no data directory is configured")

// Disk looks at the data directory's file system from inside the Postgres
// container, which works while the database itself is down. Where the engine
// can stream, a long-lived shell in the container answers every look
// (diskSession): on Podman every exec leaves helper processes alive for five
// minutes, so an exec per look, every ten seconds, would keep about sixty of
// them alive per node.
func (m *Manager) Disk(ctx context.Context) (Disk, error) {
	if m.opts.DataDir == "" {
		return Disk{}, ErrNoDataDir
	}
	ct, err := m.container(ctx)
	if err != nil {
		return Disk{}, err
	}
	if !ct.Running {
		return Disk{}, ErrNotRunning
	}
	if st, ok := m.eng.(engine.Streamer); ok {
		out, err := m.diskSession(st).probe(ctx, ct.ID)
		if err != nil {
			return Disk{}, err
		}
		return parseDisk(out)
	}
	res, err := m.eng.Exec(ctx, ct.ID, engine.ExecOptions{
		Cmd:  []string{"sh", "-c", diskScript, "sh", m.opts.DataDir},
		User: diskUser,
	})
	if err != nil {
		return Disk{}, fmt.Errorf("run df in the Postgres container: %w", err)
	}
	if err := res.Err(); err != nil {
		return Disk{}, fmt.Errorf("df in the Postgres container: %w", err)
	}
	return parseDisk(res.Stdout)
}

func (m *Manager) diskSession(st engine.Streamer) *diskSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.disk == nil {
		m.disk = newDiskSession(st, m.opts.DataDir)
	}
	return m.disk
}

// diskSession keeps one shell running in the Postgres container, as the
// database's user, that answers a probe for every line written to it
// (diskLoopScript). One probe at a time.
//
// A probe writes a random marker line and reads the output up to the line
// that repeats it. It is bounded by its context (diskProbeMax when the
// context has none): when the shell does not answer in time (a frozen
// container, a hung file system) the session is closed and the next probe
// opens a new one. When the stream ends (the container was killed, stopped
// or recreated) the probe fails and the next one opens a new session in the
// container it is given. An attempt that does not end in an answer (the exec
// cannot be made, the new shell dies at once, or a probe times out) starts a
// backoff, diskBackoffMin doubling to diskBackoffMax, during which probes
// fail without an exec: on Podman even an exec that ends at once leaves its
// helpers for five minutes. A new container ID ends the backoff. A session
// that answered for at least diskSessionMinLife and then ended (the container
// restarted) is reopened at once.
type diskSession struct {
	streamer engine.Streamer
	dir      string
	now      func() time.Time

	sem chan struct{}
	cur *psqlConn
	// curID is the container that cur and the backoff are for.
	curID string
	// opened is when cur was opened.
	opened  time.Time
	backoff time.Duration
	nextTry time.Time
	lastErr error
}

const (
	// diskProbeMax bounds a probe whose caller set no deadline.
	diskProbeMax   = 30 * time.Second
	diskBackoffMin = 10 * time.Second
	diskBackoffMax = 5 * time.Minute
	// diskMaxOutput bounds one probe's output.
	diskMaxOutput = 64 << 10
)

func newDiskSession(st engine.Streamer, dir string) *diskSession {
	return &diskSession{streamer: st, dir: dir, now: time.Now, sem: make(chan struct{}, 1)}
}

// close ends the session; a later probe opens a new one.
func (s *diskSession) close() {
	s.sem <- struct{}{}
	defer func() { <-s.sem }()
	s.drop()
}

func (s *diskSession) drop() {
	if s.cur != nil {
		s.cur.close()
		s.cur = nil
	}
}

// diskSessionMinLife: a session that answered and then ended sooner than
// this counts as a failed attempt (backoff), so that a shell that keeps
// dying does not cost an exec per probe.
const diskSessionMinLife = time.Minute

// fail starts or extends the backoff after an attempt without an answer.
func (s *diskSession) fail(err error) error {
	switch {
	case s.backoff == 0:
		s.backoff = diskBackoffMin
	case s.backoff < diskBackoffMax:
		s.backoff = min(s.backoff*2, diskBackoffMax)
	}
	s.nextTry, s.lastErr = s.now().Add(s.backoff), err
	return err
}

func (s *diskSession) open(ctx context.Context, containerID string) (*psqlConn, error) {
	sess, err := s.streamer.ExecStream(ctx, containerID, engine.ExecOptions{
		Cmd:  []string{"sh", "-c", diskLoopScript, "sh", s.dir},
		User: diskUser,
	})
	if err != nil {
		return nil, fmt.Errorf("start the disk probe shell: %w", err)
	}
	c := &psqlConn{
		sess: sess,
		out:  make(chan string, 64),
		dead: make(chan struct{}),
		quit: make(chan struct{}),
	}
	go pump(sess.Stdout(), c.out, c.quit, c.dead)
	// Nothing is expected on stderr (the shell sends it to stdout), but it
	// must be drained; it ends when the session does.
	go func() { _, _ = io.Copy(io.Discard, sess.Stderr()) }()
	return c, nil
}

// probe runs one probe in the container with the given ID and returns its
// output, as diskScript would print it.
func (s *diskSession) probe(ctx context.Context, containerID string) (string, error) {
	select {
	case s.sem <- struct{}{}:
	case <-ctx.Done():
		return "", fmt.Errorf("waiting for the previous disk probe: %w", ctx.Err())
	}
	defer func() { <-s.sem }()
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, diskProbeMax)
		defer cancel()
	}
	if s.curID != containerID {
		// Another container: what held the old one says nothing of it.
		s.drop()
		s.backoff, s.nextTry, s.lastErr = 0, time.Time{}, nil
		s.curID = containerID
	}
	if s.cur != nil && s.cur.isDead() {
		s.drop()
	}
	if s.cur == nil {
		if s.lastErr != nil && s.now().Before(s.nextTry) {
			return "", fmt.Errorf("%w (not tried again before %s)", s.lastErr, s.nextTry.Format(time.TimeOnly))
		}
		c, err := s.open(ctx, containerID)
		if err != nil {
			return "", s.fail(err)
		}
		s.cur, s.opened = c, s.now()
	}
	c := s.cur
	stop := context.AfterFunc(ctx, c.close)
	out, err := diskExchange(c)
	if !stop() || ctx.Err() != nil {
		// The deadline closed the stream under the exchange: the shell
		// did not answer in time.
		s.drop()
		return "", s.fail(fmt.Errorf("the disk probe did not answer in time: %w", context.Cause(ctx)))
	}
	if err != nil {
		s.drop()
		if c.proven && s.now().Sub(s.opened) >= diskSessionMinLife {
			// It answered for a while: the container went away. The
			// next probe opens a new session at once.
			return "", err
		}
		return "", s.fail(err)
	}
	c.proven = true
	s.backoff, s.nextTry, s.lastErr = 0, time.Time{}, nil
	return out, nil
}

// diskExchange writes one marker line and reads the output up to the line
// that repeats it.
func diskExchange(c *psqlConn) (string, error) {
	var nb [8]byte
	if _, err := rand.Read(nb[:]); err != nil {
		return "", err
	}
	mark := "SYNHA_DISK_" + hex.EncodeToString(nb[:])
	if _, err := io.WriteString(c.sess.Stdin(), mark+"\n"); err != nil {
		return "", fmt.Errorf("write to the disk probe shell: %w", err)
	}
	var out strings.Builder
	for {
		line, ok := <-c.out
		if !ok {
			return "", fmt.Errorf("the disk probe shell ended (the container stopped?): %w", io.EOF)
		}
		if strings.TrimRight(line, "\n") == mark {
			return out.String(), nil
		}
		if out.Len()+len(line) > diskMaxOutput {
			return "", errors.New("the disk probe printed too much")
		}
		out.WriteString(line)
	}
}

// parseDisk reads diskScript's output.
func parseDisk(out string) (Disk, error) {
	var d Disk
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if len(lines) < 2 {
		return d, fmt.Errorf("unexpected df output %q", out)
	}
	// Filesystem 1024-blocks Used Available Capacity Mounted-on; the first
	// and last may hold spaces, so count from the capacity column.
	f := strings.Fields(lines[0])
	ci := -1
	for i, s := range f {
		if i >= 3 && strings.HasSuffix(s, "%") {
			ci = i
			break
		}
	}
	if ci < 0 {
		return d, fmt.Errorf("unexpected df output %q", lines[0])
	}
	size, err1 := strconv.ParseInt(f[ci-3], 10, 64)
	avail, err2 := strconv.ParseInt(f[ci-1], 10, 64)
	if err := errors.Join(err1, err2); err != nil {
		return d, fmt.Errorf("unexpected df output %q: %w", lines[0], err)
	}
	d.SizeBytes, d.AvailBytes = size*1024, avail*1024
	switch p := lines[len(lines)-1]; {
	case p == "probe: none":
	case p == "probe: ok":
		d.Probed = true
	case strings.HasPrefix(p, "probe: failed: "):
		d.Probed, d.WriteErr = true, strings.TrimPrefix(p, "probe: failed: ")
		if d.WriteErr == "" {
			d.WriteErr = "the test write failed"
		}
	default:
		return d, fmt.Errorf("unexpected probe output %q", p)
	}
	return d, nil
}
