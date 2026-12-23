package agent

import (
	"testing"
	"time"
)

// The reads of the last minute, and how long the serving lease went without
// a renewal: from the start of an answered read while serving to the answer
// of the next one.
func TestStoreLatencySummary(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	at := func(s float64) time.Time { return t0.Add(time.Duration(s * float64(time.Second))) }
	sec := func(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }
	var l storeLatency
	// A standby's reads record no gap.
	l.add(readSample{at: at(0), d: sec(0.1), ok: true})
	l.add(readSample{at: at(5), d: sec(0.1), ok: true})
	if st := l.summary(at(6), sec(3.5), sec(13)); st.LongestGap != "" || st.Reads != 2 {
		t.Fatalf("standby: %+v", st)
	}
	// Serving: answered at 10 (1 s), at 12 (1.5 s), a failure at 14, answered at 18 (2.5 s).
	l.add(readSample{at: at(10), d: sec(1), ok: true, serving: true})
	l.add(readSample{at: at(12), d: sec(1.5), ok: true, serving: true})
	l.add(readSample{at: at(14), d: sec(3.5), ok: false, err: "deadline", serving: true})
	l.add(readSample{at: at(18), d: sec(2.5), ok: true, serving: true})
	st := l.summary(at(21), sec(3.5), sec(13))
	if st.LongestGap != "8.5s" || st.Max != "2.5s" || st.Failed != 1 || st.Reads != 6 || !st.Slow || st.StopAfter != "13s" {
		t.Fatalf("serving: %+v", st)
	}
	// The lease ended in an outage: the first answer after it, while no
	// longer serving, still counts against the last serving read.
	l.add(readSample{at: at(40), d: sec(0.2), ok: true})
	if st := l.summary(at(41), sec(3.5), sec(13)); st.LongestGap != "22.2s" {
		t.Fatalf("after the outage: %+v", st)
	}
	l.add(readSample{at: at(50), d: sec(0.2), ok: true})
	// Reads that fail after the whole budget are slow, though none answered;
	// reads refused at once are not.
	var f storeLatency
	f.add(readSample{at: at(0), d: sec(0.01), ok: false, err: "refused"})
	if st := f.summary(at(1), sec(3.5), sec(13)); st.Slow || st.Failed != 1 || st.Max != "" {
		t.Fatalf("refused: %+v", st)
	}
	f.add(readSample{at: at(1), d: sec(3.5), ok: false, err: "deadline"})
	if st := f.summary(at(5), sec(3.5), sec(13)); !st.Slow || st.Failed != 2 || st.Max != "" {
		t.Fatalf("timed out: %+v", st)
	}
	// A minute later only the newest reads count, and no gap.
	if st := l.summary(at(101), sec(3.5), sec(13)); st.LongestGap != "" || st.Reads != 1 || st.Slow {
		t.Fatalf("a minute later: %+v", st)
	}
}
