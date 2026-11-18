//go:build !unix

package auto

import "sync"

var enrolmentMu sync.Mutex

// withEnrolmentLock runs fn under a process-wide mutex. synha runs on Linux;
// this exists so the package builds elsewhere.
func withEnrolmentLock(_ string, fn func() error) error {
	enrolmentMu.Lock()
	defer enrolmentMu.Unlock()
	return fn()
}
