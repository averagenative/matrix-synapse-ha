package auto

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// Unique timeline numbers (design D45). Patroni's pre_promote hook in the
// Patroni image (synha_timeline.py) reserves the number of every promotion
// under TimelineKey before Postgres takes it; the agents raise the key to the
// highest timeline their nodes know (after a whole-etcd rebuild, and in a
// cluster upgraded from an image without the hook), and status compares it
// with the leader's timeline.

// TimelineKey is the highest timeline number a promotion took or an agent
// knows of.
func TimelineKey(cluster string) string { return "/synha/" + cluster + "/timeline" }

// TimelineRecord is the value of TimelineKey. The hook writes Timeline, Node
// (the promoting node), Nonce and At; an agent that raises the counter writes
// Timeline, SeededBy and At.
type TimelineRecord struct {
	Timeline int64  `json:"timeline"`
	Node     string `json:"node,omitempty"`
	Nonce    string `json:"nonce,omitempty"`
	At       int64  `json:"at,omitempty"`
	SeededBy string `json:"seeded_by,omitempty"`
}

// ParseTimelineRecord reads TimelineKey's value; an error for anything the
// hook would not read as a number (it overwrites such a value).
func ParseTimelineRecord(b []byte) (TimelineRecord, error) {
	var r TimelineRecord
	if err := json.Unmarshal(b, &r); err != nil {
		return TimelineRecord{}, fmt.Errorf("not a timeline record: %w", err)
	}
	if r.Timeline < 1 {
		return TimelineRecord{}, fmt.Errorf("not a timeline record: timeline %d", r.Timeline)
	}
	return r, nil
}

// TimelineRaise returns the record an agent writes to raise the counter to
// known, the highest timeline its node knows, and whether to write it: when
// the key is missing or unreadable, or holds a lower number. The counter
// never goes down.
func TimelineRaise(cur []byte, found bool, known int64, self string, now time.Time) (TimelineRecord, bool) {
	if known < 1 {
		return TimelineRecord{}, false
	}
	if found {
		if r, err := ParseTimelineRecord(cur); err == nil && r.Timeline >= known {
			return TimelineRecord{}, false
		}
	}
	return TimelineRecord{Timeline: known, SeededBy: self, At: now.Unix()}, true
}

// TimelineLabel is the label of a Patroni image that has the hook.
const TimelineLabel = "io.github.averagenative.synha.timeline-reservation"

// Whether a node's Patroni reserves timeline numbers, from its container.
const (
	TimelineHookOn      = "on"
	TimelineHookOff     = "off"    // SYNHA_TIMELINE_RESERVATION=off in the container
	TimelineHookMissing = "absent" // the image predates the hook
)

// TimelineHookState says whether the Patroni container ct runs the hook: its
// image has TimelineLabel, and its environment does not turn it off (the
// start guard reads the same variable).
func TimelineHookState(ct engine.Container) string {
	if ct.Labels[TimelineLabel] != "1" {
		return TimelineHookMissing
	}
	if slices.Contains(ct.Env, "SYNHA_TIMELINE_RESERVATION=off") {
		return TimelineHookOff
	}
	return TimelineHookOn
}

// Levels of a TimelineAssessment.
const (
	TimelineOK      = "ok"
	TimelineNote    = "note"
	TimelineWarn    = "warn"
	TimelineProblem = "problem"
)

// TimelineAssessment compares the counter with the leader's timeline and the
// nodes' hooks.
type TimelineAssessment struct {
	Level   string
	Message string
}

// TimelineFacts are what AssessTimeline looks at.
type TimelineFacts struct {
	Record   []byte // TimelineKey's value
	Found    bool
	ReadErr  error
	Leader   string // Patroni's leader, "" when none or not known
	LeaderTL int64  // its timeline, 0 when not known
	// Hooks maps each data node to TimelineHookState, or "" when not known.
	Hooks map[string]string
}

// AssessTimeline says what status and `auto check` show about timeline
// numbers: a warning when the leader runs on a number another node's
// promotion reserved (the leader's own reserved nothing; if the other node
// promoted too, the two collided), when the leader's number is above the
// counter (its promotion reserved nothing), when the counter is unreadable,
// or when a data node does not run the hook; a note when numbers above the
// leader's are reserved (a promotion that did not complete burns its number).
// TimelineProblem is for what is known to be a collision.
func AssessTimeline(f TimelineFacts) TimelineAssessment {
	worst := TimelineAssessment{Level: TimelineOK}
	var parts []string
	raise := func(level, format string, args ...any) {
		parts = append(parts, fmt.Sprintf(format, args...))
		if levelRank(level) > levelRank(worst.Level) {
			worst.Level = level
		}
	}

	var rec TimelineRecord
	recOK := false
	switch {
	case f.ReadErr != nil:
		raise(TimelineWarn, "the reserved timeline (%s) is not readable: %v", "/synha/<cluster>/timeline", f.ReadErr)
	case !f.Found:
		raise(TimelineNote, "no timeline is reserved yet; the agents record the highest one their nodes know within minutes")
	default:
		r, err := ParseTimelineRecord(f.Record)
		if err != nil {
			raise(TimelineWarn, "the reserved timeline holds an unreadable value (%v); the next promotion or agent overwrites it", err)
		} else {
			rec, recOK = r, true
		}
	}
	if recOK {
		parts = append(parts, "reserved up to "+describeTimelineRecord(rec))
		switch {
		case f.Leader == "" || f.LeaderTL < 1:
		case f.LeaderTL > rec.Timeline:
			raise(TimelineWarn, "the leader %s runs on timeline %d, above the reserved %d: its promotion reserved no number "+
				"(a node without the hook, or the reservation was lost with etcd's data); the agents raise the reservation",
				f.Leader, f.LeaderTL, rec.Timeline)
		case f.LeaderTL == rec.Timeline && rec.Node != "" && rec.Node != f.Leader:
			// The leader's own promotion reserved nothing (it runs without the
			// hook). Whether rec.Node promoted too, or its promotion was
			// cancelled after the reservation, is not known here: a warning.
			raise(TimelineWarn, "the leader %s runs on timeline %d, which %s's promotion reserved: %s's own promotion "+
				"reserved no number. If %s promoted too, the two diverge on the same timeline: when %s comes back as a "+
				"replica, run `synha rejoin` on it", f.Leader, rec.Timeline, rec.Node, f.Leader, rec.Node, rec.Node)
		case f.LeaderTL < rec.Timeline:
			raise(TimelineNote, "the leader %s runs on timeline %d; numbers up to %d are taken (a promotion that did not "+
				"complete keeps its number)", f.Leader, f.LeaderTL, rec.Timeline)
		default:
			parts = append(parts, fmt.Sprintf("the leader %s runs on it", f.Leader))
		}
	}

	var missing, off, unknown []string
	for _, n := range sortedKeys(f.Hooks) {
		switch f.Hooks[n] {
		case TimelineHookOn:
		case TimelineHookMissing:
			missing = append(missing, n)
		case TimelineHookOff:
			off = append(off, n)
		default:
			unknown = append(unknown, n)
		}
	}
	if len(missing) == 1 {
		raise(TimelineWarn, "%s runs a Patroni image without the timeline hook: its promotions reserve no number and can "+
			"take one another node took; finish the rolling upgrade", missing[0])
	} else if len(missing) > 1 {
		raise(TimelineWarn, "%s run a Patroni image without the timeline hook: their promotions reserve no number and can "+
			"take the same one; finish the rolling upgrade", strings.Join(missing, " and "))
	}
	if len(off) == 1 {
		raise(TimelineWarn, "%s turns the timeline hook off (SYNHA_TIMELINE_RESERVATION=off): its promotions reserve no number",
			off[0])
	} else if len(off) > 1 {
		raise(TimelineWarn, "%s turn the timeline hook off (SYNHA_TIMELINE_RESERVATION=off): their promotions reserve no number",
			strings.Join(off, " and "))
	}
	if len(unknown) > 0 && len(missing)+len(off) == 0 {
		verb := "runs"
		if len(unknown) > 1 {
			verb = "run"
		}
		parts = append(parts, fmt.Sprintf("whether %s %s the hook is not known yet", strings.Join(unknown, " and "), verb))
	}
	worst.Message = strings.Join(parts, "; ")
	return worst
}

func describeTimelineRecord(r TimelineRecord) string {
	s := fmt.Sprintf("%d", r.Timeline)
	switch {
	case r.Node != "":
		s += " by " + r.Node + "'s promotion"
	case r.SeededBy != "":
		s += " (raised by " + r.SeededBy + "'s agent)"
	}
	if r.At > 0 {
		s += " at " + time.Unix(r.At, 0).UTC().Format(time.RFC3339)
	}
	return s
}

func levelRank(l string) int {
	switch l {
	case TimelineNote:
		return 1
	case TimelineWarn:
		return 2
	case TimelineProblem:
		return 3
	}
	return 0
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
