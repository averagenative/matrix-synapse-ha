package auto

import (
	"errors"
	"strings"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// Guard lines built from what pg_controldata and pg_waldump -q of Postgres 17
// printed for real data directories (captured 2026-12-11 in the Patroni
// image), formatted as synha-guard.py formats them:
//
//   - demotedPrimary: a primary that stopped with an immediate shutdown after
//     writes its standby never got, was restarted with standby.signal (as
//     Patroni demotes) and killed. Its latest checkpoint is the base
//     backup's, the same as the standby's.
//   - stoppedStandby: its standby, stopped before those writes.
//   - promotedStandby: that standby promoted and killed before a checkpoint:
//     pg_control still says timeline 1, the WAL is on timeline 2.
//   - demotedPrimary2, stoppedStandby2, promotedStandby2: the same cluster
//     shapes from the second capture (smaller WAL).
const (
	sysid           = "7718060283763392565"
	demotedPrimary  = "system identifier " + sysid + ", state in archive recovery, latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/11342570, WAL timeline 1, last WAL record 0/11342548"
	stoppedStandby  = "system identifier " + sysid + ", state shut down in recovery, latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/7BC0C90, WAL timeline 1, last WAL record 0/7BC0C68"
	demotedPrimary2 = "system identifier " + sysid + ", state in archive recovery, latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/31884F0, WAL timeline 1, last WAL record 0/31884C8"
	stoppedStandby2 = "system identifier " + sysid + ", state shut down in recovery, latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/3139F08, WAL timeline 1, last WAL record 0/3139EE0"
	promotedStandby = "system identifier " + sysid + ", state in production, latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/3139F40, WAL timeline 2 (from timeline 1 at 0/3139F08), last WAL record 0/313D068"
)

func mustGuard(t *testing.T, line string) GuardSummary {
	t.Helper()
	g, err := ParseGuardSummary(line)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func choose(t *testing.T, a, b string) (RestoreChoice, error) {
	t.Helper()
	return ChooseRestoreNode(RestoreCandidate{"node-a", mustGuard(t, a)}, RestoreCandidate{"node-b", mustGuard(t, b)})
}

func TestParseGuardSummary(t *testing.T) {
	// A whole log line as `compose logs` shows it, colour reset included.
	g := mustGuard(t, "synha-e2e-a-postgres  | synha-guard: this data directory: "+promotedStandby+"\x1b[0m")
	want := GuardSummary{
		SystemID: sysid, State: "in production", Checkpoint: 0x2000080, CheckpointTimeline: 1, MinRecoveryEnd: 0x3139F40,
		WALTimeline: 2, LastRecord: 0x313D068, ForkTimeline: 1, ForkLocation: 0x3139F08,
	}
	if g != want {
		t.Fatalf("got %+v\nwant %+v", g, want)
	}

	g = mustGuard(t, demotedPrimary)
	if g.State != "in archive recovery" || g.WALTimeline != 1 || g.ForkTimeline != 0 || g.LastRecord != 0x11342548 {
		t.Fatalf("got %+v", g)
	}

	// The reason may hold commas and the words the control part uses.
	g = mustGuard(t, "system identifier "+sysid+", state shut down, latest checkpoint 0/5000028, timeline 4, minimum recovery end 0/0, "+
		`WAL unreadable: pg_waldump from 0/5000028 on timeline 4: pg_waldump: error: could not find file "000000040000000000000005": No such file or directory, state x`)
	if g.State != "shut down" || g.CheckpointTimeline != 4 || g.WALTimeline != 0 ||
		!strings.HasPrefix(g.WALUnreadable, "pg_waldump from 0/5000028 on timeline 4: ") || !strings.HasSuffix(g.WALUnreadable, ", state x") {
		t.Fatalf("got %+v", g)
	}

	// A line of the guard before it read the WAL (run deg10).
	g = mustGuard(t, "synha-guard: this data directory: system identifier 7718060283763392565, state in production, latest checkpoint 0/23669F80, timeline 5, minimum recovery end 0/0\x1b[0m")
	if g.WALUnreadable == "" || g.Checkpoint != 0x23669F80 || g.CheckpointTimeline != 5 {
		t.Fatalf("got %+v", g)
	}

	for _, bad := range []string{
		"",
		"state in production, timeline 5",
		"system identifier x, state in production, timeline 5",
		"system identifier 1, state in production, latest checkpoint 0/X, timeline 5",
		"system identifier 1, state in production, timeline 5, WAL timeline 5, last WAL record nowhere",
	} {
		if g, err := ParseGuardSummary(bad); err == nil {
			t.Errorf("ParseGuardSummary(%q) = %+v, want an error", bad, g)
		}
	}
}

func TestChooseRestoreNodeDemotedPrimary(t *testing.T) {
	// The case pg_control alone gets wrong: both "in recovery", the same
	// timeline and the same latest checkpoint; only the WAL shows that the
	// demoted primary has the writes the standby never got.
	for _, c := range [][2]string{{demotedPrimary, stoppedStandby}, {demotedPrimary2, stoppedStandby2}} {
		got, err := choose(t, c[1], c[0])
		if err != nil || got.Node != "node-b" || got.Either {
			t.Fatalf("got %+v, %v; want node-b", got, err)
		}
		if !strings.Contains(got.Why, "the later last WAL record on the same timeline") {
			t.Errorf("why: %s", got.Why)
		}
	}
}

func TestChooseRestoreNodePromotionBeforeCheckpoint(t *testing.T) {
	// pg_control says timeline 1 on both; the WAL says the promoted standby
	// is on timeline 2. The demoted primary has WAL past the switch point:
	// what it wrote from there is lost, as in any failover.
	got, err := choose(t, demotedPrimary2, promotedStandby)
	if err != nil || got.Node != "node-b" {
		t.Fatalf("got %+v, %v; want node-b", got, err)
	}
	for _, w := range []string{"the higher WAL timeline", "node-a has WAL from 0/3139F08 on, where timeline 2 branched off"} {
		if !strings.Contains(got.Why, w) {
			t.Errorf("why %q lacks %q", got.Why, w)
		}
	}
	// The standby stopped before the switch point lost nothing.
	got, err = choose(t, promotedStandby, stoppedStandby2)
	if err != nil || got.Node != "node-a" || strings.Contains(got.Why, "lost") {
		t.Fatalf("got %+v, %v; want node-a, nothing lost", got, err)
	}
}

// guardLine builds a line with the given state, WAL timeline and last record.
func guardLine(state string, tli int, last string) string {
	return "system identifier " + sysid + ", state " + state + ", latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/0, " +
		"WAL timeline " + string(rune('0'+tli)) + ", last WAL record " + last
}

func TestChooseRestoreNodeStops(t *testing.T) {
	for _, c := range []struct {
		name, a, b, want string
	}{
		{"unrelated databases", demotedPrimary, strings.Replace(stoppedStandby, sysid, "7718060283763392566", 1), "the system identifiers differ"},
		{"WAL not read", demotedPrimary, "system identifier " + sysid + ", state shut down in recovery, latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/0, WAL unreadable: no WAL segment in /x",
			"node-b's WAL was not read: no WAL segment in /x"},
		{"older guard", demotedPrimary, "system identifier " + sysid + ", state shut down in recovery, latest checkpoint 0/2000080, timeline 1, minimum recovery end 0/0",
			"node-b's WAL was not read: the guard does not report the WAL"},
		{"standby ahead of its primary", guardLine("in production", 1, "0/3000000"), guardLine("shut down in recovery", 1, "0/3000028"),
			"node-a was the primary, but node-b's WAL goes further"},
		{"two primaries", guardLine("in production", 1, "0/3000000"), guardLine("shut down", 1, "0/3000028"), "both were primaries on timeline 1"},
		{"two primaries, same WAL", guardLine("in crash recovery", 1, "0/3000000"), guardLine("shutting down", 1, "0/3000000"), "both were primaries"},
		{"unknown state", guardLine("starting up", 1, "0/3000000"), guardLine("shut down in recovery", 1, "0/3000028"), "neither primary nor standby"},
		{"two histories", promotedStandby, strings.Replace(promotedStandby, "at 0/3139F08", "at 0/3139F40", 1), "branched off at different places"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := choose(t, c.a, c.b)
			if !errors.Is(err, ErrRestoreUndecided) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %+v, %v; want a stop with %q", got, err, c.want)
			}
		})
	}
}

func TestChooseRestoreNodeSameWAL(t *testing.T) {
	got, err := choose(t, guardLine("shut down in recovery", 3, "0/3000000"), guardLine("in production", 3, "0/3000000"))
	if err != nil || got.Node != "node-b" || got.Either {
		t.Fatalf("got %+v, %v; want node-b, the primary", got, err)
	}
	got, err = choose(t, guardLine("shut down in recovery", 3, "0/3000000"), guardLine("in archive recovery", 3, "0/3000000"))
	if err != nil || !got.Either {
		t.Fatalf("got %+v, %v; want either", got, err)
	}
	// The primary that is ahead wins, whichever order.
	for _, swap := range []bool{false, true} {
		a, b := guardLine("in production", 3, "0/3000100"), guardLine("shut down in recovery", 3, "0/3000000")
		want := "node-a"
		if swap {
			a, b, want = b, a, "node-b"
		}
		got, err := choose(t, a, b)
		if err != nil || got.Node != want {
			t.Fatalf("got %+v, %v; want %s", got, err, want)
		}
	}
}

func TestGuardSummaryLocations(t *testing.T) {
	g := mustGuard(t, promotedStandby)
	if g.ForkLocation.String() != "0/3139F08" || g.LastRecord != postgres.LSN(0x313D068) {
		t.Fatalf("got %v %v", g.ForkLocation, g.LastRecord)
	}
}
