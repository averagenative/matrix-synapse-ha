package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
)

// A switchover's final file sync is tried again, briefly, when ssh could not
// resolve the peer's name for a reason the resolver calls temporary
// (filesync.ErrNameTemporary, D55), and only then: ssh never connected, so
// the failed try sent and deleted nothing, and the next one starts the cycle
// over with its own deletion-limit dry run. Every other failure (an
// authentication or host key failure, a push the peer's rrsync refused, an
// rsync error, the deletion limit, a missing sentinel) aborts at once, as
// before. Synapse stays stopped and the loop's sync stays paused throughout,
// and nothing that follows the final sync starts before it has succeeded.
//
// The bound. finalSyncTries tries at most, finalSyncRetryPause between two,
// and no try starts once finalSyncRetryWindow has passed since the first
// began. A try that fails because no DNS server answered takes the
// resolver's own timeout (5 s with musl's defaults, as in CI: 5.4 s), so in
// that case the window allows one more try, started at about 7.4 s, and the
// final sync gives up within about 13 s instead of 5.4 s. A resolver that
// fails at once (SERVFAIL) gets all three tries in about 4 s. In automatic
// mode the switchover's own budget is the hold it set when it stopped
// Synapse (autoHandoverWait, 60 s), during which this node claims nothing:
// it covers the stop, the final sync, the release and Patroni's switchover
// request (switchoverTimeout: 35 s with loop_wait 10 s), which leaves about
// 25 s for the stop and the sync. Failed tries and pauses before a try that
// succeeds take at most the window, 10 s of it; an abort ends the hold
// (autoResume). In manual mode nothing is timed between the stop and the
// point of no return; the retries only lengthen the outage by as much.
// Variables for tests.
var (
	finalSyncTries       = 3
	finalSyncRetryPause  = 2 * time.Second
	finalSyncRetryWindow = 10 * time.Second
)

// finalSync runs the switchover's final sync, trying it again on a temporary
// name resolution failure within the bound above.
func finalSync(ctx context.Context, syncer Syncer, log *slog.Logger) error {
	start := time.Now()
	for try := 1; ; try++ {
		err := syncer.Cycle(ctx)
		if err == nil {
			if try > 1 {
				log.Info("final file sync succeeded on another try", "tries", try, "took", time.Since(start).Round(time.Millisecond))
			}
			return nil
		}
		if !errors.Is(err, filesync.ErrNameTemporary) {
			return err
		}
		took := time.Since(start).Round(100 * time.Millisecond)
		if try >= finalSyncTries || time.Since(start)+finalSyncRetryPause >= finalSyncRetryWindow {
			if try == 1 {
				return err
			}
			return fmt.Errorf("%w (%d tries in %s: the peer's name did not resolve, a temporary DNS failure, each time)", err, try, took)
		}
		log.Warn("final file sync: the peer's name did not resolve, a temporary DNS failure; trying again",
			"try", try, "of", finalSyncTries, "in", finalSyncRetryPause, "error", err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (stopped before try %d: %w)", err, try+1, ctx.Err())
		case <-time.After(finalSyncRetryPause):
		}
	}
}
