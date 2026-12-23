//go:build !unix

package filesync

import (
	"os"
	"time"
)

// waitNoPush: the sidecar's forced command runs only on Linux, so no push
// holds the lock elsewhere.
func waitNoPush(*os.File, time.Time) error { return nil }
