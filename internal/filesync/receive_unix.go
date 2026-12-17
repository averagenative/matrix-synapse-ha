//go:build unix

package filesync

import (
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"
)

// waitNoPush takes the receive lock exclusively, polling until deadline, and
// lets it go at once: once it was had, no push held it.
func waitNoPush(f *os.File, deadline time.Time) error {
	fd := int(f.Fd())
	for {
		err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			_ = syscall.Flock(fd, syscall.LOCK_UN)
			return nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("lock the receive lock: %w", err)
		}
		if time.Now().After(deadline) {
			return ErrPushRunning
		}
		time.Sleep(50 * time.Millisecond)
	}
}
