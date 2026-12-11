package postgres

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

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

// diskScript prints df's line for the data directory, then writes and
// removes one 8 KiB block in pg_stat_tmp, a directory that initdb and base
// backups create and whose contents base backups and pg_rewind skip. A new
// block is what a table or index that grows needs; a write probe that only
// touches the WAL succeeds while recycled segments last, so it would not see
// this. Nothing is tried before the directory holds a database: an initdb or
// a base backup needs it empty, and no directory is created.
const diskScript = `d="$1"
df -Pk "$d" | tail -n 1
t="$d/pg_stat_tmp"
if [ ! -f "$d/PG_VERSION" ] || [ ! -d "$t" ]; then echo "probe: none"; exit 0; fi
f="$t/synha_disk_probe"
err=$(dd if=/dev/zero of="$f" bs=8192 count=1 2>&1 >/dev/null)
rc=$?
rm -f "$f"
if [ "$rc" -eq 0 ]; then echo "probe: ok"; else echo "probe: failed: $(echo "$err" | head -n 1)"; fi`

// ErrNoDataDir is returned by Disk when no data directory is configured.
var ErrNoDataDir = errors.New("no data directory is configured")

// Disk looks at the data directory's file system from inside the Postgres
// container, which works while the database itself is down.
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
