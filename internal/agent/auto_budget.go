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
	// serving: this node held its record active when the read ended.
	serving bool
}

// storeLatency keeps the reads of the last storeLatencyWindow.
type storeLatency struct {
	mu      sync.Mutex
	samples []readSample
	// lastOK is the latest start of an answered read while this node served
	// (zero otherwise); gaps are, for each answered read that began after
	// it, how old lastOK was when this one answered: how close the serving
	// lease came to its stop (the lease counts from a read's start). A
	// standby records none.
	lastOK time.Time
	gaps   []gapSample
	// slow: the last summary found the reads slow (logged on a change).
	slow bool
}

type gapSample struct {
	at  time.Time
	gap time.Duration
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
	if !s.ok || !s.at.After(l.lastOK) {
		return
	}
	if !l.lastOK.IsZero() {
		cut = 0
		for cut < len(l.gaps) && s.at.Sub(l.gaps[cut].at) > storeLatencyWindow {
			cut++
		}
		l.gaps = append(l.gaps[cut:], gapSample{at: s.at, gap: s.at.Add(s.d).Sub(l.lastOK)})
	}
	l.lastOK = time.Time{}
	if s.serving {
		l.lastOK = s.at
	}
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
	// LongestGap is the longest time in the last minute from the start of
	// an answered read to the answer of the next one: how close the serving
	// lease came to StopAfter, when the stop of Synapse begins without an
	// answered read (auto.serve_lease minus the stop budget).
	LongestGap string `json:"longest_gap,omitempty"`
	StopAfter  string `json:"stop_after,omitempty"`
}

// summary describes the last minute's reads at now against budget, and the
// longest gap between confirmations against stopAfter.
func (l *storeLatency) summary(now time.Time, budget, stopAfter time.Duration) *StoreReadStatus {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := &StoreReadStatus{Budget: budget.String(), StopAfter: stopAfter.String()}
	var gap time.Duration
	for _, g := range l.gaps {
		if now.Sub(g.at) <= storeLatencyWindow {
			gap = max(gap, g.gap)
		}
	}
	if gap > 0 {
		st.LongestGap = gap.Round(time.Millisecond).String()
	}
	// slowest includes the failed reads: one that ran into the budget is
	// as slow as a read gets, while one refused at once says nothing about
	// the link.
	var longest, slowest time.Duration
	for _, s := range l.samples {
		if now.Sub(s.at) > storeLatencyWindow {
			continue
		}
		st.Reads++
		slowest = max(slowest, s.d)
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
	st.Slow = float64(slowest) >= storeSlowShare*float64(budget)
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
	s := readSample{at: start, d: time.Since(start), ok: err == nil, serving: a.serveStatus().Standing == "active"}
	if err != nil {
		s.err = err.Error()
	}
	a.am.reads.add(s)
	budget := a.storeBudget()
	st := a.am.reads.summary(time.Now(), budget, a.stopAfter())
	if a.am.reads.noteSlow(st.Slow) {
		if st.Slow {
			a.log.Warn("reads of the coordination store are slow", "longest", st.Max, "budget", budget.String(),
				"reads", st.Reads, "failed", st.Failed)
		} else {
			a.log.Info("reads of the coordination store are fast again", "budget", budget.String())
		}
	}
	if st.Slow {
		gap := ""
		if st.LongestGap != "" {
			gap = fmt.Sprintf(", and the serving lease went up to %s without a renewal", st.LongestGap)
		}
		a.warn.set(wAutoStoreSlow, fmt.Sprintf("reads of the coordination store took up to %s in the last minute (%d of %d failed)%s; "+
			"a read that takes %s counts as failed, and Synapse stops after %s without an answered read "+
			"(auto.serve_lease %s): check the link between the sites and etcd's health (`synha auto check`)",
			st.Max, st.Failed, st.Reads, gap, budget, a.stopAfter(), a.cfg.Auto.ServeLease))
	} else {
		a.warn.clear(wAutoStoreSlow)
	}
}

// stopAfter is how long one confirmation lets Synapse run: the serving
// lease minus the stop budget.
func (a *Agent) stopAfter() time.Duration { return a.cfg.Auto.ServeLease - a.stopBudget() }

// renewAfter is how old the lease's last confirmation must be before the
// tick's watcher reads the store itself: max(2 x interval, watchRenewAfter),
// so that it does not read beside a tick that reads on time, but at most
// budget + interval, so that the watcher's reads meet the same inequality as
// the tick's (autoTickWatched). On a slow link the tick's read is often
// still out by then, and the watcher's read is a second chance beside it: a
// lost packet that holds up one read seldom holds up both.
func (a *Agent) renewAfter(interval time.Duration) time.Duration {
	return min(max(2*interval, watchRenewAfter), a.storeBudget()+interval)
}
