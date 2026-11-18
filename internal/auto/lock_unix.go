//go:build unix

package auto

import (
	"os"
	"syscall"
)

// withEnrolmentLock runs fn while holding an exclusive flock on the
// enrolment lock file in dir. The agent and the CLI run in the same
// container, so they see the same lock.
func withEnrolmentLock(dir string, fn func() error) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(Path(dir, fileEnrolmentLock), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()
	return fn()
}
