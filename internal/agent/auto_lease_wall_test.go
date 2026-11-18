package agent

import (
	"testing"
	"time"
)

// After a suspend the monotonic clock has not moved but the wall clock has.
// The lease must count as over.
func TestServeLeaseEndsOnWallClockJump(t *testing.T) {
	begin := time.Now()
	l := serveLease{epoch: 3, deadline: begin.Add(20 * time.Second), confirmedAt: begin}
	budget := 7 * time.Second
	if over, _ := l.over(begin.Add(time.Second), budget); over {
		t.Fatal("lease over one second after confirmation")
	}
	// Same monotonic reading plus 1 s, wall clock an hour later.
	thawed := time.Unix(0, begin.Add(time.Hour).UnixNano())
	if over, why := l.over(thawed, budget); !over {
		t.Fatal("lease still valid an hour of wall time after confirmation")
	} else if why == "" {
		t.Fatal("no reason given")
	}
	// A wall clock stepped backwards does not extend a lease that the
	// monotonic clock has ended.
	if over, _ := l.over(begin.Add(14*time.Second), budget); !over {
		t.Fatal("lease valid past its stop time")
	}
}
