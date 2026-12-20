package auto

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

func TestTimelineKey(t *testing.T) {
	// The hook (deploy/images/postgres-patroni/synha_timeline.py, COUNTER_KEY)
	// writes the same key.
	if got := TimelineKey("synha"); got != "/synha/synha/timeline" {
		t.Fatalf("TimelineKey = %q", got)
	}
}

func TestParseTimelineRecord(t *testing.T) {
	for _, c := range []struct {
		in   string
		want int64
		ok   bool
	}{
		{`{"timeline":3,"node":"node-b","nonce":"ab","at":1797000000}`, 3, true},
		{`{"timeline":7,"seeded_by":"node-a","at":1}`, 7, true},
		{`{"timeline":0}`, 0, false},
		{`{"timeline":"3"}`, 0, false},
		{`garbage`, 0, false},
		{`{}`, 0, false},
	} {
		r, err := ParseTimelineRecord([]byte(c.in))
		if (err == nil) != c.ok || r.Timeline != c.want {
			t.Errorf("ParseTimelineRecord(%s) = %+v, %v", c.in, r, err)
		}
	}
}

func TestTimelineRaise(t *testing.T) {
	now := time.Unix(1797000000, 0)
	for _, c := range []struct {
		name  string
		cur   string
		found bool
		known int64
		write bool
	}{
		{"missing key", "", false, 3, true},
		{"lower", `{"timeline":2,"node":"node-a"}`, true, 3, true},
		{"equal", `{"timeline":3,"node":"node-a"}`, true, 3, false},
		{"higher: never lowered", `{"timeline":5,"node":"node-a"}`, true, 3, false},
		{"unreadable", `garbage`, true, 3, true},
		{"nothing known", "", false, 0, false},
	} {
		r, write := TimelineRaise([]byte(c.cur), c.found, c.known, "node-b", now)
		if write != c.write {
			t.Errorf("%s: write = %v", c.name, write)
			continue
		}
		if write && (r.Timeline != c.known || r.SeededBy != "node-b" || r.Node != "" || r.At != now.Unix()) {
			t.Errorf("%s: record %+v", c.name, r)
		}
	}
}

func TestTimelineHookState(t *testing.T) {
	on := map[string]string{TimelineLabel: "1"}
	for _, c := range []struct {
		ct   engine.Container
		want string
	}{
		{engine.Container{Labels: on}, TimelineHookOn},
		{engine.Container{Labels: on, Env: []string{"SYNHA_X=1"}}, TimelineHookOn},
		{engine.Container{Labels: on, Env: []string{"SYNHA_TIMELINE_RESERVATION=off"}}, TimelineHookOff},
		{engine.Container{}, TimelineHookMissing},
		{engine.Container{Labels: map[string]string{TimelineLabel: "0"}}, TimelineHookMissing},
	} {
		if got := TimelineHookState(c.ct); got != c.want {
			t.Errorf("TimelineHookState(%+v) = %s, want %s", c.ct, got, c.want)
		}
	}
}

func TestAssessTimeline(t *testing.T) {
	both := map[string]string{"node-a": TimelineHookOn, "node-b": TimelineHookOn}
	rec := func(s string) []byte { return []byte(s) }
	for _, c := range []struct {
		name  string
		f     TimelineFacts
		level string
		says  []string
	}{
		{"agrees", TimelineFacts{Record: rec(`{"timeline":3,"node":"node-b","at":1797000000}`), Found: true,
			Leader: "node-b", LeaderTL: 3, Hooks: both},
			TimelineOK, []string{"reserved up to 3 by node-b's promotion at 2026-", "the leader node-b runs on it"}},
		{"raised by an agent", TimelineFacts{Record: rec(`{"timeline":3,"seeded_by":"node-a"}`), Found: true,
			Leader: "node-b", LeaderTL: 3, Hooks: both},
			TimelineOK, []string{"(raised by node-a's agent)"}},
		{"collision", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-a"}`), Found: true,
			Leader: "node-b", LeaderTL: 2, Hooks: both},
			TimelineWarn, []string{"the leader node-b runs on timeline 2, which node-a's promotion reserved", "when node-a comes back as a replica, run `synha rejoin` on it"}},
		{"unreserved leader", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-a"}`), Found: true,
			Leader: "node-b", LeaderTL: 3, Hooks: both},
			TimelineWarn, []string{"above the reserved 2"}},
		{"burnt number", TimelineFacts{Record: rec(`{"timeline":4,"node":"node-a"}`), Found: true,
			Leader: "node-b", LeaderTL: 3, Hooks: both},
			TimelineNote, []string{"numbers up to 4 are taken"}},
		{"no leader", TimelineFacts{Record: rec(`{"timeline":4,"node":"node-a"}`), Found: true, Hooks: both},
			TimelineOK, []string{"reserved up to 4"}},
		{"missing key", TimelineFacts{Leader: "node-b", LeaderTL: 1, Hooks: both},
			TimelineNote, []string{"no timeline is reserved yet"}},
		{"unreadable key", TimelineFacts{Record: rec("x"), Found: true, Leader: "node-b", LeaderTL: 1, Hooks: both},
			TimelineWarn, []string{"unreadable value"}},
		{"read error", TimelineFacts{ReadErr: errors.New("no quorum"), Hooks: both},
			TimelineWarn, []string{"not readable: no quorum"}},
		{"rolling upgrade", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-b"}`), Found: true, Leader: "node-b", LeaderTL: 2,
			Hooks: map[string]string{"node-a": TimelineHookMissing, "node-b": TimelineHookOn}},
			TimelineWarn, []string{"node-a runs a Patroni image without the timeline hook", "finish the rolling upgrade"}},
		{"turned off", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-b"}`), Found: true, Leader: "node-b", LeaderTL: 2,
			Hooks: map[string]string{"node-a": TimelineHookOff, "node-b": TimelineHookOn}},
			TimelineWarn, []string{"node-a turns the timeline hook off"}},
		{"both without the hook", TimelineFacts{Record: rec(`{"timeline":2,"seeded_by":"node-b"}`), Found: true, Leader: "node-b", LeaderTL: 2,
			Hooks: map[string]string{"node-a": TimelineHookMissing, "node-b": TimelineHookMissing}},
			TimelineWarn, []string{"node-a and node-b run a Patroni image without the timeline hook: their promotions"}},
		{"both turned off", TimelineFacts{Record: rec(`{"timeline":2,"seeded_by":"node-b"}`), Found: true, Leader: "node-b", LeaderTL: 2,
			Hooks: map[string]string{"node-a": TimelineHookOff, "node-b": TimelineHookOff}},
			TimelineWarn, []string{"node-a and node-b turn the timeline hook off (SYNHA_TIMELINE_RESERVATION=off): their promotions"}},
		{"neither known yet", TimelineFacts{Record: rec(`{"timeline":2,"seeded_by":"node-b"}`), Found: true, Leader: "node-b", LeaderTL: 2,
			Hooks: map[string]string{"node-a": "", "node-b": ""}},
			TimelineOK, []string{"whether node-a and node-b run the hook is not known yet"}},
		{"peer not known yet", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-b"}`), Found: true, Leader: "node-b", LeaderTL: 2,
			Hooks: map[string]string{"node-a": "", "node-b": TimelineHookOn}},
			TimelineOK, []string{"whether node-a runs the hook is not known yet"}},
		{"both warnings", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-a"}`), Found: true,
			Leader: "node-b", LeaderTL: 2, Hooks: map[string]string{"node-a": TimelineHookOn, "node-b": TimelineHookMissing}},
			TimelineWarn, []string{"which node-a's promotion reserved", "node-b runs a Patroni image without"}},
		{"a warning wins over a note", TimelineFacts{Record: rec(`{"timeline":4,"node":"node-a"}`), Found: true,
			Leader: "node-b", LeaderTL: 3, Hooks: map[string]string{"node-a": TimelineHookOn, "node-b": TimelineHookMissing}},
			TimelineWarn, []string{"numbers up to 4 are taken", "node-b runs a Patroni image without"}},
		{"collision confirmed by node-a's Led", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-a"}`), Found: true,
			Leader: "node-b", LeaderTL: 2, Hooks: both, Led: map[string]TimelineLed{"node-a": {Timeline: 2, Epoch: 4}}},
			TimelineProblem, []string{"node-a led on timeline 2, the timeline the leader node-b runs on", "Run `synha rejoin` on node-a"}},
		{"the leader's exact timeline counts over Patroni's", TimelineFacts{Record: rec(`{"timeline":3,"node":"node-b"}`), Found: true,
			Leader: "node-b", LeaderTL: 2, LeaderExactTL: 3, Hooks: both, Led: map[string]TimelineLed{"node-a": {Timeline: 3}}},
			TimelineProblem, []string{"node-a led on timeline 3, the timeline the leader node-b runs on"}},
		{"Patroni's stale timeline does not count when the exact one is known", TimelineFacts{Record: rec(`{"timeline":3,"node":"node-b"}`),
			Found: true, Leader: "node-b", LeaderTL: 2, LeaderExactTL: 3, Hooks: both, Led: map[string]TimelineLed{"node-a": {Timeline: 2}}},
			TimelineOK, []string{"the leader node-b runs on it"}},
		{"led on a lower timeline", TimelineFacts{Record: rec(`{"timeline":3,"node":"node-b"}`), Found: true,
			Leader: "node-b", LeaderTL: 3, Hooks: both, Led: map[string]TimelineLed{"node-a": {Timeline: 2}, "node-b": {Timeline: 3}}},
			TimelineOK, []string{"the leader node-b runs on it"}},
		{"the leader's own Led", TimelineFacts{Record: rec(`{"timeline":3,"node":"node-b"}`), Found: true,
			Leader: "node-b", LeaderTL: 3, Hooks: both, Led: map[string]TimelineLed{"node-b": {Timeline: 3}}},
			TimelineOK, []string{"the leader node-b runs on it"}},
		{"held", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-a"}`), Found: true, Leader: "node-b", LeaderTL: 2, Hooks: both,
			Led:   map[string]TimelineLed{"node-a": {Timeline: 2}},
			Holds: map[string]TimelineHold{"node-a": {Timeline: 2, Leader: "node-b", Epoch: 5}}},
			TimelineProblem, []string{"node-a is held (D45): it led on timeline 2, and Patroni then made it a replica of node-b",
				"until `synha rejoin` runs on it"}},
		{"held, rejoin running", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-a"}`), Found: true, Leader: "node-b", LeaderTL: 2,
			Hooks: both, Holds: map[string]TimelineHold{"node-a": {Timeline: 2, Leader: "node-b", Rejoin: time.Unix(1797000000, 0)}}},
			TimelineProblem, []string{"a `synha rejoin` started at 2026-"}},
		{"held with no leader", TimelineFacts{Record: rec(`{"timeline":2,"node":"node-a"}`), Found: true, Hooks: both,
			Holds: map[string]TimelineHold{"node-a": {Timeline: 2, Leader: "node-b"}}},
			TimelineProblem, []string{"node-a is held (D45)"}},
	} {
		got := AssessTimeline(c.f)
		if got.Level != c.level {
			t.Errorf("%s: level %s, want %s (%s)", c.name, got.Level, c.level, got.Message)
		}
		for _, s := range c.says {
			if !strings.Contains(got.Message, s) {
				t.Errorf("%s: message %q does not say %q", c.name, got.Message, s)
			}
		}
	}
}
