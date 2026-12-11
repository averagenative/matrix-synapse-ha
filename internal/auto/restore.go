package auto

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// GuardSummary is what the start guard of the Patroni image logs about a data
// directory while it waits, in the line "synha-guard: this data directory:
// ...": pg_controldata's view, then how far the WAL goes, read from the WAL
// itself. docs/auto-runbooks.md ("Restore after losing etcd entirely")
// chooses the node to restore from with these lines; ChooseRestoreNode
// applies the same rules.
type GuardSummary struct {
	SystemID string
	// State is pg_controldata's "Database cluster state".
	State string
	// Checkpoint, CheckpointTimeline and MinRecoveryEnd are pg_control's.
	// They lag behind the WAL, so the choice does not use them.
	Checkpoint         postgres.LSN
	CheckpointTimeline int
	MinRecoveryEnd     postgres.LSN
	// WALTimeline is the newest timeline the data directory has WAL of,
	// and LastRecord the start of the last valid record on it. Both are
	// zero when the guard could not read the WAL; WALUnreadable says why.
	WALTimeline   int
	LastRecord    postgres.LSN
	WALUnreadable string
	// ForkTimeline and ForkLocation are where WALTimeline branched off,
	// from its history file; ForkTimeline is zero for timeline 1 and when
	// the guard did not read the file.
	ForkTimeline int
	ForkLocation postgres.LSN
}

const guardSummaryMarker = "this data directory: "

var (
	ansiEscape    = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)
	guardWALRead  = regexp.MustCompile(`^WAL timeline (\d+)(?: \(from timeline (\d+) at ([0-9A-Fa-f]+/[0-9A-Fa-f]+)\))?, last WAL record ([0-9A-Fa-f]+/[0-9A-Fa-f]+)$`)
	guardWALStart = regexp.MustCompile(`, WAL (timeline \d|unreadable: )`)
)

// ParseGuardSummary reads the guard's line: the whole log line, or the part
// after "this data directory: ". A line of an older guard, without the WAL
// part, parses with WALUnreadable set.
func ParseGuardSummary(line string) (GuardSummary, error) {
	var g GuardSummary
	line = strings.TrimSpace(ansiEscape.ReplaceAllString(line, ""))
	if _, rest, ok := strings.Cut(line, guardSummaryMarker); ok {
		line = rest
	}
	control, wal := line, ""
	if loc := guardWALStart.FindStringIndex(line); loc != nil {
		control, wal = line[:loc[0]], line[loc[0]+len(", "):]
	}
	for _, part := range strings.Split(control, ", ") {
		var err error
		switch {
		case strings.HasPrefix(part, "system identifier "):
			g.SystemID = strings.TrimPrefix(part, "system identifier ")
			_, err = strconv.ParseUint(g.SystemID, 10, 64)
		case strings.HasPrefix(part, "state "):
			g.State = strings.TrimPrefix(part, "state ")
		case strings.HasPrefix(part, "latest checkpoint "):
			g.Checkpoint, err = postgres.ParseLSN(strings.TrimPrefix(part, "latest checkpoint "))
		case strings.HasPrefix(part, "timeline "):
			g.CheckpointTimeline, err = strconv.Atoi(strings.TrimPrefix(part, "timeline "))
		case strings.HasPrefix(part, "minimum recovery end "):
			g.MinRecoveryEnd, err = postgres.ParseLSN(strings.TrimPrefix(part, "minimum recovery end "))
		}
		if err != nil {
			return GuardSummary{}, fmt.Errorf("guard line %q: %q: %w", line, part, err)
		}
	}
	if g.SystemID == "" || g.State == "" || g.CheckpointTimeline == 0 {
		return GuardSummary{}, fmt.Errorf("guard line %q: no system identifier, state or timeline", line)
	}
	switch m := guardWALRead.FindStringSubmatch(wal); {
	case wal == "":
		g.WALUnreadable = "the guard does not report the WAL (an image older than this rule)"
	case strings.HasPrefix(wal, "WAL unreadable: "):
		g.WALUnreadable = strings.TrimPrefix(wal, "WAL unreadable: ")
	case m == nil:
		return GuardSummary{}, fmt.Errorf("guard line %q: cannot read the WAL part %q", line, wal)
	default:
		g.WALTimeline, _ = strconv.Atoi(m[1])
		if m[2] != "" {
			g.ForkTimeline, _ = strconv.Atoi(m[2])
			g.ForkLocation, _ = postgres.ParseLSN(m[3])
		}
		g.LastRecord, _ = postgres.ParseLSN(m[4])
	}
	return g, nil
}

// wasPrimary says whether pg_controldata's state is that of a server that
// ran as the primary (or stopped as one): a standby's says "in recovery"
// ("shut down in recovery", "in archive recovery"). The second result is
// false for a state that says neither, such as "starting up".
func wasPrimary(state string) (primary, known bool) {
	switch state {
	case "in production", "shut down", "shutting down", "in crash recovery":
		return true, true
	case "shut down in recovery", "in archive recovery":
		return false, true
	}
	return false, false
}

// RestoreCandidate is a data node and its guard's line.
type RestoreCandidate struct {
	Node  string
	Guard GuardSummary
}

// RestoreChoice is the node to restore the cluster from.
type RestoreChoice struct {
	Node string
	// Either is set when both nodes hold the same WAL: either will do.
	Either bool
	Why    string
}

// ErrRestoreUndecided wraps the reasons ChooseRestoreNode stops.
var ErrRestoreUndecided = errors.New("the guards' lines do not decide which node to restore from")

// ChooseRestoreNode chooses the node with the newer data from the guards'
// lines, by the rules of docs/auto-runbooks.md: the higher WAL timeline,
// then the later last WAL record; on the same timeline the states must
// agree with that (a standby's WAL cannot go further than its primary's),
// or it stops. pg_control's checkpoint, minimum recovery end and timeline
// are not used: after Patroni demotes a primary and restarts it as a
// standby, they can be older than the standby's although it holds more
// WAL.
func ChooseRestoreNode(a, b RestoreCandidate) (RestoreChoice, error) {
	undecided := func(format string, args ...any) (RestoreChoice, error) {
		return RestoreChoice{}, fmt.Errorf("%w: %s", ErrRestoreUndecided, fmt.Sprintf(format, args...))
	}
	ga, gb := a.Guard, b.Guard
	if ga.SystemID != gb.SystemID {
		return undecided("the system identifiers differ (%s %s, %s %s): the nodes hold unrelated databases", a.Node, ga.SystemID, b.Node, gb.SystemID)
	}
	for _, c := range []RestoreCandidate{a, b} {
		if c.Guard.WALUnreadable != "" {
			return undecided("%s's WAL was not read: %s", c.Node, c.Guard.WALUnreadable)
		}
	}
	at := func(c RestoreCandidate) string {
		return fmt.Sprintf("%s (timeline %d, last WAL record %s, state %s)", c.Node, c.Guard.WALTimeline, c.Guard.LastRecord, c.Guard.State)
	}

	if ga.WALTimeline != gb.WALTimeline {
		hi, lo := a, b
		if gb.WALTimeline > ga.WALTimeline {
			hi, lo = b, a
		}
		why := fmt.Sprintf("the higher WAL timeline: %s; %s", at(hi), at(lo))
		if f := hi.Guard; f.ForkTimeline == lo.Guard.WALTimeline && lo.Guard.LastRecord >= f.ForkLocation {
			// The switch point is where the new timeline begins: a
			// record that starts there or later is one the winner does
			// not have.
			why += fmt.Sprintf("; %s has WAL from %s on, where timeline %d branched off: what it wrote from there is lost",
				lo.Node, f.ForkLocation, f.WALTimeline)
		}
		return RestoreChoice{Node: hi.Node, Why: why}, nil
	}

	if ga.ForkTimeline != 0 && gb.ForkTimeline != 0 && (ga.ForkTimeline != gb.ForkTimeline || ga.ForkLocation != gb.ForkLocation) {
		return undecided("both are on timeline %d, but it branched off at different places (%s from timeline %d at %s, %s from timeline %d at %s): two histories",
			ga.WALTimeline, a.Node, ga.ForkTimeline, ga.ForkLocation, b.Node, gb.ForkTimeline, gb.ForkLocation)
	}
	pa, knownA := wasPrimary(ga.State)
	pb, knownB := wasPrimary(gb.State)
	if !knownA || !knownB {
		return undecided("a state says neither primary nor standby: %s; %s", at(a), at(b))
	}
	if pa && pb {
		return undecided("both were primaries on timeline %d: %s; %s", ga.WALTimeline, at(a), at(b))
	}
	switch {
	case ga.LastRecord == gb.LastRecord && pa:
		return RestoreChoice{Node: a.Node, Why: fmt.Sprintf("the same WAL, and %s was the primary: %s; %s", a.Node, at(a), at(b))}, nil
	case ga.LastRecord == gb.LastRecord && pb:
		return RestoreChoice{Node: b.Node, Why: fmt.Sprintf("the same WAL, and %s was the primary: %s; %s", b.Node, at(b), at(a))}, nil
	case ga.LastRecord == gb.LastRecord:
		return RestoreChoice{Node: a.Node, Either: true, Why: fmt.Sprintf("the same WAL, either will do: %s; %s", at(a), at(b))}, nil
	}
	ahead, behind := a, b
	if gb.LastRecord > ga.LastRecord {
		ahead, behind = b, a
	}
	if p, _ := wasPrimary(behind.Guard.State); p {
		return undecided("on timeline %d %s was the primary, but %s's WAL goes further, which a standby's cannot: %s; %s",
			ga.WALTimeline, behind.Node, ahead.Node, at(ahead), at(behind))
	}
	return RestoreChoice{Node: ahead.Node, Why: fmt.Sprintf("the later last WAL record on the same timeline: %s; %s", at(ahead), at(behind))}, nil
}
