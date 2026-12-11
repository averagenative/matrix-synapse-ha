package agent

// How long a read of the store may take, and how long reads have taken (the
// timing budget in design.md, "Timing budget").
//
// Every read of the leader record and Patroni's lock (the tick's, the
// watcher's, the database watchdog's guard's) has the budget
// config.StoreReadBudget (3.67 s with the defaults), derived from the serving
// lease: a read that fails after its whole budget between two that take
// theirs still renews the lease before the stop begins. The etcd client lets
// each attempt on one member wait that long, and overlaps attempts instead of
// abandoning them (etcdgw, hedged reads): the next member is asked when the
// ones asked have not answered within a quarter of the budget, or at once
// when one fails. So a member that is dead or hangs costs a quarter of the
// budget, and one that answers slowly is not cut short. A slow read is safe:
// the lease counts from the read's start (D20). Only a missing one is not.
//
// The reads' durations are kept for a minute, for status and a warning once
// they reach half the budget: an operator sees a slow link before it stops
// Synapse.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	// storeLatencyWindow is how long read durations are kept for status.
	storeLatencyWindow = time.Minute
	// storeSlowShare is the share of the budget at which reads are reported
	// as slow.
	storeSlowShare = 0.5
)

// storeBudget is how long one read (or write) of the store may take.
func (a *Agent) storeBudget() time.Duration { return a.cfg.StoreReadBudget() }

// readSample is one read of the store: when it began (real time), how long it
// took, and whether it was answered.
type readSample struct {
	at  time.Time
	d   time.Duration
	ok  bool
	err string
}

// storeLatency keeps the reads of the last storeLatencyWindow.
type storeLatency struct {
	mu      sync.Mutex
	samples []readSample
	// slow: the last summary found the reads slow (logged on a change).
	slow bool
}

// noteSlow records whether the reads are slow now and reports whether that
// changed.
func (l *storeLatency) noteSlow(slow bool) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	changed := l.slow != slow
	l.slow = slow
	return changed
}

func (l *storeLatency) add(s readSample) {
	l.mu.Lock()
	defer l.mu.Unlock()
	cut := 0
	for cut < len(l.samples) && s.at.Sub(l.samples[cut].at) > storeLatencyWindow {
		cut++
	}
	l.samples = append(l.samples[cut:], s)
}

// StoreReadStatus is how long the agent's reads of the store took lately.
type StoreReadStatus struct {
	// Budget is how long one read may take before it counts as failed.
	Budget string `json:"budget"`
	// Last is the last read's duration; Max the longest answered read of the
	// last minute, and Reads and Failed how many reads were made and failed
	// in that minute. Slow: Max reached half the budget.
	Last   string `json:"last,omitempty"`
	Max    string `json:"max,omitempty"`
	Reads  int    `json:"reads"`
	Failed int    `json:"failed"`
	Slow   bool   `json:"slow,omitempty"`
	// LastError is the last failed read's error.
	LastError string `json:"last_error,omitempty"`
}

// summary describes the last minute's reads at now against budget.
func (l *storeLatency) summary(now time.Time, budget time.Duration) *StoreReadStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := &StoreReadStatus{Budget: budget.String()}
	var longest time.Duration
	for _, s := range l.samples {
		if now.Sub(s.at) > storeLatencyWindow {
			continue
		}
		st.Reads++
		if !s.ok {
			st.Failed++
			st.LastError = s.err
			continue
		}
		longest = max(longest, s.d)
	}
	if n := len(l.samples); n > 0 {
		st.Last = l.samples[n-1].d.Round(time.Millisecond).String()
	}
	if longest > 0 {
		st.Max = longest.Round(time.Millisecond).String()
	}
	st.Slow = float64(longest) >= storeSlowShare*float64(budget)
	return st
}

// recordRead keeps one read's duration and keeps the slow-store warning in
// step with the last minute's reads.
func (a *Agent) recordRead(start time.Time, err error) {
	if err != nil && errors.Is(err, context.Canceled) {
		// Cut short by the agent itself (a tick that ended, the agent
		// stopping): it says nothing about the store.
		return
	}
	s := readSample{at: start, d: time.Since(start), ok: err == nil}
	if err != nil {
		s.err = err.Error()
	}
	a.am.reads.add(s)
	budget := a.storeBudget()
	st := a.am.reads.summary(time.Now(), budget)
	if a.am.reads.noteSlow(st.Slow) {
		if st.Slow {
			a.log.Warn("reads of the coordination store are slow", "longest", st.Max, "budget", budget.String(),
				"reads", st.Reads, "failed", st.Failed)
		} else {
			a.log.Info("reads of the coordination store are fast again", "budget", budget.String())
		}
	}
	if st.Slow {
		a.warn.set(wAutoStoreSlow, fmt.Sprintf("reads of the coordination store took up to %s in the last minute (%d of %d failed); "+
			"a read that takes %s counts as failed, and Synapse stops after about %s without an answered read "+
			"(auto.serve_lease %s): check the link between the sites and etcd's health (`synha auto check`)",
			st.Max, st.Failed, st.Reads, budget, a.cfg.Auto.ServeLease-a.stopBudget(), a.cfg.Auto.ServeLease))
	} else {
		a.warn.clear(wAutoStoreSlow)
	}
}

// renewAfter is how old the lease's last confirmation must be before the
// tick's watcher reads the store itself: max(2 x interval, the read budget,
// watchRenewAfter), so that it does not read beside a tick that reads on
// time, but at most budget + interval, so that the watcher's reads meet the
// same inequality as the tick's (autoTickWatched).
func (a *Agent) renewAfter(interval time.Duration) time.Duration {
	b := a.storeBudget()
	return min(max(2*interval, watchRenewAfter, b), b+interval)
}
