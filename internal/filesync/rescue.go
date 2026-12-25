package filesync

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

// The rescue window (design D42). After a node served, the first pushes it
// takes from the other node delete the files the other node does not have:
// among them, media uploaded to it in the last seconds before an unplanned
// failover, which the other node never received. For a while after such a
// node starts taking pushes again, its agent writes a time into the receive
// marker (Receive.RescueUntil). Until then, the sidecar's forced command
// (synha-rrsync) adds --backup-dir to the push it runs, so rsync moves each
// file the push deletes or replaces into RescueDirName under the root, in a
// directory of its own per push (a stamp: the UTC time and the forced
// command's PID), instead of removing it. On the same file system that is a
// rename: modes, owners and times stay as they were, and nothing is copied.
//
// RescueDirName is directly under the root, so outside every pushed tree:
// the pushed paths are strictly inside the root (relUnder refuses the root
// itself and any path in the rescue dir), and the sender excludes it, so
// even a push of the whole root neither sends, deletes nor backs up into it.
// The agent keeps it owner-only, removes a stamp once it is older than
// sync.rescue_keep, and nothing else: entries whose names are not stamps
// stay, and no walk follows a symbolic link.

// RescueDirName is the rescue directory's name under the sync root.
const RescueDirName = ".synha-rescue"

// rescueStampRE matches the name synha-rrsync gives each push's directory.
var rescueStampRE = regexp.MustCompile(`^([0-9]{8}T[0-9]{6}Z)\.[0-9]{1,10}$`)

// RescueStampTime returns the time in a stamp's name, and false when name is
// not a stamp.
func RescueStampTime(name string) (time.Time, bool) {
	m := rescueStampRE.FindStringSubmatch(name)
	if m == nil {
		return time.Time{}, false
	}
	t, err := time.Parse("20060102T150405Z", m[1])
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// RescueUsage is what the stamps in the rescue directory hold.
type RescueUsage struct {
	Stamps int
	// Files and Bytes count regular files (symbolic links are not
	// followed); a file with several names in it counts once per name.
	Files int
	Bytes int64
	// Oldest is the oldest stamp's time; zero when there is none.
	Oldest time.Time
}

// openRescue opens dir as an os.Root, which no symbolic link inside it can
// lead out of, once it is sure that dir itself is a directory and not a
// symbolic link.
func openRescue(dir string) (*os.Root, error) {
	fi, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("%s is not a directory (%s)", dir, fi.Mode().Type())
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	rfi, err := root.Stat(".")
	if err != nil || !os.SameFile(fi, rfi) {
		_ = root.Close()
		return nil, fmt.Errorf("%s changed while it was opened", dir)
	}
	return root, nil
}

// ownerOf and chownRescue are variables for tests.
var (
	ownerOf     = owner
	chownRescue = func(f *os.File, uid, gid int) error { return f.Chown(uid, gid) }
)

// EnsureRescueDir makes the rescue directory if it is missing, and makes
// sure it is a directory, not a symbolic link, that only its owner can read
// (the forced command runs as root, so rsync can write into it). The agent
// runs as root, so the directory is given the owner and group of its parent,
// the Synapse data directory: a backup that runs as that owner and archives
// the data directory can then read it. The mode stays 0700, so no one else
// can. The change is best effort (a container without CAP_CHOWN keeps root
// as the owner, as before); root writes into the directory either way.
func EnsureRescueDir(dir string) error {
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("create the rescue dir: %w", err)
	}
	root, err := openRescue(dir)
	if err != nil {
		return fmt.Errorf("the rescue dir: %w", err)
	}
	defer func() { _ = root.Close() }()
	f, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("the rescue dir: %w", err)
	}
	defer func() { _ = f.Close() }()
	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("the rescue dir: %w", err)
	}
	if perm := fi.Mode().Perm(); perm&0o077 != 0 {
		if err := f.Chmod(perm &^ 0o077); err != nil {
			return fmt.Errorf("make the rescue dir owner-only: %w", err)
		}
	}
	if pfi, perr := os.Stat(filepath.Dir(dir)); perr == nil {
		uid, gid, ok := ownerOf(fi)
		puid, pgid, pok := ownerOf(pfi)
		if ok && pok && (uid != puid || gid != pgid) {
			_ = chownRescue(f, puid, pgid)
		}
	}
	return nil
}

// RescueScan adds up what the stamps in dir hold. A missing dir holds
// nothing. It goes on past entries it cannot read and returns the first
// such error with what it could count.
func RescueScan(dir string) (RescueUsage, error) {
	var u RescueUsage
	root, err := openRescue(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return u, nil
	}
	if err != nil {
		return u, err
	}
	defer func() { _ = root.Close() }()
	fsys := root.FS()
	stamps, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return u, err
	}
	var first error
	for _, e := range stamps {
		t, ok := RescueStampTime(e.Name())
		if !ok || !e.IsDir() {
			continue
		}
		u.Stamps++
		if u.Oldest.IsZero() || t.Before(u.Oldest) {
			u.Oldest = t
		}
		// WalkDir does not follow symbolic links: a link to a directory is
		// an entry, not a directory.
		_ = fs.WalkDir(fsys, e.Name(), func(_ string, d fs.DirEntry, err error) error {
			if err != nil {
				if first == nil {
					first = err
				}
				return nil
			}
			if d.Type().IsRegular() {
				if fi, err := d.Info(); err == nil {
					u.Files++
					u.Bytes += fi.Size()
				}
			}
			return nil
		})
	}
	return u, first
}

// RescuePrune removes the stamps in dir whose time is more than keep before
// now, with everything in them, and returns their names. It removes nothing
// else: an entry whose name is not a stamp, or that is not a directory,
// stays, and it never follows a symbolic link (a link in a stamp is removed
// as a link).
func RescuePrune(dir string, now time.Time, keep time.Duration) ([]string, error) {
	root, err := openRescue(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	stamps, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return nil, err
	}
	var removed []string
	var errs []error
	for _, e := range stamps {
		t, ok := RescueStampTime(e.Name())
		if !ok || !e.IsDir() || now.Sub(t) <= keep {
			continue
		}
		if err := removeTree(root, e.Name()); err != nil {
			errs = append(errs, fmt.Errorf("remove %s: %w", e.Name(), err))
			continue
		}
		removed = append(removed, e.Name())
	}
	return removed, errors.Join(errs...)
}

// removeTree removes name in root and everything under it, children first,
// through root: nothing outside it is reached, whatever links it holds.
func removeTree(root *os.Root, name string) error {
	var paths []string
	var errs []error
	_ = fs.WalkDir(root.FS(), name, func(p string, _ fs.DirEntry, err error) error {
		if err != nil {
			errs = append(errs, err)
			return nil
		}
		paths = append(paths, p)
		return nil
	})
	for i := len(paths) - 1; i >= 0; i-- {
		if err := root.Remove(paths[i]); err != nil && !errors.Is(err, fs.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
