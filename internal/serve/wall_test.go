package serve

import (
	"testing"
	"time"
)

// After a suspend the monotonic clock has not moved but the wall clock has.
// The lease must count as over. (The lead's test of the wall-clock check,
// formerly internal/agent/auto_lease_wall_test.go against serveLease.over.)
func TestServeLeaseEndsOnWallClockJump(t *testing.T) {
	r := newRig(t)
	r.start(Persisted{}, false)
	r.claimed(nil, 0, 1)
	r.adv(time.Second)
	r.mustRun(true)
	// Same monotonic reading, wall clock an hour later.
	thawed := r.now
	thawed.Wall = thawed.Wall.Add(time.Hour)
	if r.s.MayRun(thawed) {
		t.Fatal("lease still valid an hour of wall time after confirmation")
	} else if why := r.s.WhyNot(thawed); why == "" {
		t.Fatal("no reason given")
	}
	// A wall clock stepped backwards does not extend a lease that the
	// monotonic clock has ended.
	back := r.now
	back.Mono += params.Lease
	back.Wall = back.Wall.Add(-time.Hour)
	if r.s.MayRun(back) {
		t.Fatal("lease valid past its stop time")
	}
}
