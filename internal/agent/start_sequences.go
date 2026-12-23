package agent

import (
	"context"
	"fmt"
	"time"
)

// sequencesTimeout bounds the pre-start step that writes Synapse's
// sequences to the WAL.
var sequencesTimeout = 10 * time.Second

// logSequences is a pre-start step of both modes, run by the start guard
// every time before the engine is asked to start Synapse (D38): the value
// of every sequence of the Synapse database is written to the WAL,
// unchanged, on the local primary.
//
// Postgres WAL-logs a sequence 32 values ahead of what it hands out, so a
// promoted standby starts with its sequences up to 32 ahead of where the old
// primary's own pages are. Synapse reads its stream positions from those
// sequences when it starts and gives clients tokens from them, without
// writing anything. Once written to the WAL here, the value reaches the
// other node, so that its Synapse, when it leads again, does not start
// below the tokens clients hold ("from the future": no to-device messages,
// so no room keys, until the stream catches up).
//
// A failure refuses the start; the next start attempt runs the step again,
// and status says why Synapse is not started.
func (a *Agent) logSequences(ctx context.Context) error {
	sctx, cancel := context.WithTimeout(ctx, sequencesTimeout)
	defer cancel()
	t0 := a.now()
	logged, total, err := a.postgres().LogSequences(sctx)
	if err != nil {
		a.warn.set(wSequences, "Synapse is not started: the values of its database sequences could not be written to the WAL ("+
			err.Error()+"); every start attempt tries again")
		return fmt.Errorf("the values of Synapse's sequences could not be written to the WAL: %w", err)
	}
	a.warn.clear(wSequences)
	a.log.Info("wrote the values of Synapse's sequences to the WAL before the start", "written", logged, "sequences", total,
		"took", a.now().Sub(t0).Round(time.Millisecond))
	return nil
}
