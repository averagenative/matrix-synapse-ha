package agent

// Patroni's effective settings are checked, not assumed (design D22).
//
// Patroni applies ttl, loop_wait, retry_timeout, maximum_lag_on_failover,
// synchronous_mode and check_timeline (always true, design D49) from
// patroni.yml only when it first creates the cluster in
// the store; after that the store's dynamic configuration is what runs, and
// `patronictl edit-config` or the other node's first start can change it.
// The agent reads it at the start of a term and every few minutes, reports
// any difference from this node's configuration (and pause mode) in status,
// and on the leader writes this node's values back. None of this affects
// Synapse: the serving lease does not depend on Patroni's timings.

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/patroni"
)

// patroniConfigEvery is how often the dynamic configuration is read.
const patroniConfigEvery = 5 * time.Minute

// patroniConfigRetry is how soon a read that failed is tried again. The
// first read of a start often comes before Patroni's REST API listens; a
// standby never has a new term to ask for another, so without this it would
// show that error for the whole of patroniConfigEvery.
const patroniConfigRetry = 10 * time.Second

// patroniConfigRetries is how many failed reads in a row are tried again that
// soon. The read waits for Patroni inside the tick, so while Patroni does not
// answer at all every early retry costs the tick its timeout: after a minute
// of failures the read goes back to patroniConfigEvery (a new term still asks
// for one at once).
const patroniConfigRetries = 6

// patroniConfigState is the last read. Guarded by autoMode.mu.
type patroniConfigState struct {
	// due asks for a read at the next tick (a new term).
	due bool
	at  time.Time
	err error
	// fails counts the failed reads in a row.
	fails int
	cfg   patroni.DynamicConfig
	diffs []string
	// converged says what the leader last changed.
	converged   string
	convergedAt time.Time
}

// PatroniConfigStatus is the dynamic configuration check in status.
type PatroniConfigStatus struct {
	CheckedAt   time.Time `json:"checked_at,omitzero"`
	Error       string    `json:"error,omitempty"`
	Differences []string  `json:"differences,omitempty"`
	Paused      bool      `json:"paused,omitempty"`
	// Converged is the last change this node, as leader, wrote back.
	Converged   string    `json:"converged,omitempty"`
	ConvergedAt time.Time `json:"converged_at,omitzero"`
}

// wantedPatroniConfig is this node's configuration, as Patroni names it.
func (a *Agent) wantedPatroniConfig() map[string]any {
	p := a.cfg.Auto.Patroni
	return map[string]any{
		"ttl":                     int(p.TTL / time.Second),
		"loop_wait":               int(p.LoopWait / time.Second),
		"retry_timeout":           int(p.RetryTimeout / time.Second),
		"maximum_lag_on_failover": p.MaximumLagOnFailover,
		"synchronous_mode":        a.cfg.Replication.Synchronous,
		// Not configurable (D49): clusters created before it get it from the
		// leader's write-back.
		"check_timeline": true,
	}
}

// patroniConfigDiffs compares the store's configuration with this node's.
func (a *Agent) patroniConfigDiffs(dc patroni.DynamicConfig) (diffs []string, patch map[string]any) {
	want := a.wantedPatroniConfig()
	have := map[string]any{
		"ttl": dc.TTL, "loop_wait": dc.LoopWait, "retry_timeout": dc.RetryTimeout,
		"maximum_lag_on_failover": dc.MaximumLagOnFailover, "synchronous_mode": dc.SynchronousMode,
		"check_timeline": dc.CheckTimeline,
	}
	missing := map[string]bool{}
	for _, k := range dc.Missing {
		missing[k] = true
	}
	patch = map[string]any{}
	keys := make([]string, 0, len(want))
	for k := range want {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		switch {
		case missing[k]:
			diffs = append(diffs, fmt.Sprintf("%s is not set in Patroni's dynamic configuration (this node: %v)", k, want[k]))
		case fmt.Sprint(have[k]) != fmt.Sprint(want[k]):
			diffs = append(diffs, fmt.Sprintf("%s is %v in Patroni's dynamic configuration, %v in this node's configuration", k, have[k], want[k]))
		default:
			continue
		}
		patch[k] = want[k]
	}
	return diffs, patch
}

// autoCheckPatroniConfig reads the dynamic configuration when it is due and,
// on a leader, writes back what differs.
func (a *Agent) autoCheckPatroniConfig(ctx context.Context, pc PatroniClient) {
	am := a.am
	now := a.now()
	am.mu.Lock()
	due := am.pcfg.due || am.pcfg.at.IsZero() || now.Sub(am.pcfg.at) >= patroniConfigEvery
	leader := am.role == autoRoleLeader
	am.mu.Unlock()
	if !due {
		return
	}
	qctx, cancel := context.WithTimeout(ctx, autoQueryTimeout)
	dc, err := pc.Config(qctx)
	cancel()
	var diffs []string
	var patch map[string]any
	if err == nil {
		diffs, patch = a.patroniConfigDiffs(dc)
	}
	am.mu.Lock()
	am.pcfg.due, am.pcfg.at, am.pcfg.err, am.pcfg.cfg, am.pcfg.diffs = false, now, err, dc, diffs
	if err != nil {
		// Read again soon, on any role (read-only: only a leader writes),
		// but not for ever.
		if am.pcfg.fails++; am.pcfg.fails <= patroniConfigRetries {
			am.pcfg.at = now.Add(-patroniConfigEvery + patroniConfigRetry)
		}
	} else {
		am.pcfg.fails = 0
	}
	am.mu.Unlock()
	if err != nil || len(patch) == 0 || !leader {
		return
	}
	a.log.Warn("Patroni's dynamic configuration differs from this node's; writing this node's values back", "differences", diffs)
	qctx, cancel = context.WithTimeout(ctx, autoQueryTimeout)
	perr := pc.PatchConfig(qctx, patch)
	cancel()
	am.mu.Lock()
	defer am.mu.Unlock()
	if perr != nil {
		am.pcfg.converged = "could not write the configuration back: " + perr.Error()
	} else {
		am.pcfg.converged = fmt.Sprintf("wrote %v", patch)
		// Read again soon to confirm.
		am.pcfg.at = now.Add(-patroniConfigEvery + 10*time.Second)
	}
	am.pcfg.convergedAt = now
}

// patroniConfigStatus is the check's part of status, and its problems.
func (a *Agent) patroniConfigStatus() (*PatroniConfigStatus, []string) {
	am := a.am
	am.mu.Lock()
	p := am.pcfg
	am.mu.Unlock()
	if p.at.IsZero() {
		return nil, nil
	}
	ps := &PatroniConfigStatus{CheckedAt: p.at, Differences: p.diffs, Paused: p.err == nil && p.cfg.Paused,
		Converged: p.converged, ConvergedAt: p.convergedAt}
	var problems []string
	if p.err != nil {
		ps.Error = p.err.Error()
		return ps, nil
	}
	for _, d := range p.diffs {
		problems = append(problems, "Patroni's settings differ from this node's: "+d)
	}
	if ps.Paused {
		problems = append(problems, "Patroni is paused (maintenance mode): it neither fails over nor demotes a primary that loses the store; "+
			"resume it with `patronictl resume`")
	}
	return ps, problems
}
