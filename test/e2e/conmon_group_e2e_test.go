//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// groupConmon on a ps listing: a container's helper, exec helpers whose
// command comes from the process spec, from the child, or is gone, and a
// process that is not conmon. Runs without containers.
func TestConmonGrouping(t *testing.T) {
	ps := strings.Join([]string{
		"  100     1   500 /usr/bin/conmon --api-version 1 -c aaa -u aaa -r /usr/bin/crun -n synha-e2e-a-synapse-postgres --exit-dir /x",
		"  101     1    40 /usr/bin/conmon --api-version 1 -c aaa -u e1 -r /usr/bin/crun -n synha-e2e-a-synapse-postgres -e --exec-attach --exec-process-spec /spec/e1",
		"  102     1    60 /usr/bin/conmon --api-version 1 -c aaa -u e2 -r /usr/bin/crun -n synha-e2e-a-synapse-postgres -e --exec-attach --exec-process-spec /spec/e2",
		"  103     1    20 /usr/bin/conmon --api-version 1 -c aaa -u e3 -r /usr/bin/crun -n synha-e2e-a-synapse-postgres -e --exec-process-spec /spec/gone",
		"  104   103    19 sh -c dd if=/dev/zero of=/var/lib/postgresql/data/e2e-filler-3 bs=64k",
		"  105     1   290 /usr/bin/conmon --api-version 1 -c bbb -u e4 -r /usr/bin/crun -n synha-e2e-b-synha-agent -e --exec-process-spec /spec/gone2",
		"  106     1     5 /usr/bin/psql -X -q",
	}, "\n")
	read := func(p string) ([]byte, error) {
		switch p {
		case "/spec/e1", "/spec/e2":
			return []byte(`{"args":["psql","-X","-q","-At"],"cwd":"/"}`), nil
		}
		return nil, errors.New("gone")
	}
	n, groups := groupConmon(ps, read, -1)
	if n != 5 {
		t.Fatalf("%d helpers, want 5: %+v", n, groups)
	}
	got := describeConmon(groups, 12)
	for _, want := range []string{
		"2 x synha-e2e-a-synapse-postgres exec: psql -X -q -At (age 40-60s)",
		"1 x synha-e2e-a-synapse-postgres the container (age 500-500s)",
		"1 x synha-e2e-a-synapse-postgres exec, running: sh -c dd if=/dev/zero",
		"1 x synha-e2e-b-synha-agent exec, command gone (age 290-290s)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if !strings.HasPrefix(got, "2 x ") {
		t.Errorf("largest group not first: %s", got)
	}
	if d := describeConmon(groups, 2); !strings.HasSuffix(d, "and 2 more in 2 groups") {
		t.Errorf("bounded: %s", d)
	}
	// Only the exec helpers at most 40 s old: the two of ages 20 and 40.
	if n, groups := groupConmon(ps, read, 40); n != 2 || len(groups) != 2 {
		t.Errorf("maxAge 40: %d helpers in %+v, want 2 in 2 groups", n, groups)
	}
	if n, all := countConmon(ps, 40); n != 2 || all != 5 {
		t.Errorf("countConmon(40) = %d, %d; want 2, 5", n, all)
	}
}

// conmonListing is a ps listing at second t of a scenario: every
// container's own helper, the exec helpers of earlier scenarios (one pair
// per second of the five minutes before the start), and two helpers per
// exec the scenario made at the given seconds, while they live (five
// minutes).
func conmonListing(t float64, execs []float64) string {
	var b strings.Builder
	pid := 1000
	line := func(age float64, exec bool) {
		pid++
		flags := "-n synha-e2e-a-synapse-postgres --exit-dir /x"
		if exec {
			flags = "-n synha-e2e-a-synapse-postgres -e --exec-attach --exec-process-spec /gone"
		}
		fmt.Fprintf(&b, "%d 1 %d /usr/bin/conmon --api-version 1 -c c -u u %s\n", pid, int(age), flags)
	}
	for range 13 {
		line(10000, false)
	}
	for before := 1.5; before < 300; before++ {
		if age := t + before; age < 300 {
			line(age, true)
			line(age, true)
		}
	}
	for _, at := range execs {
		if age := t - at; age >= 0 && age < 300 {
			line(age, true)
			line(age, true)
		}
	}
	return b.String()
}

// watchPeak runs a conmonWatch over a scenario of secs seconds, sampled
// every two seconds and at the end, as watchConmon does.
func watchPeak(secs int, execs []float64) *conmonWatch {
	start := time.Date(2026, 12, 19, 21, 0, 0, 0, time.UTC)
	w := &conmonWatch{start: start}
	for t := 0; t < secs; t += 2 {
		w.sample(conmonListing(float64(t), execs), start.Add(time.Duration(t)*time.Second))
	}
	w.sample(conmonListing(float64(secs), execs), start.Add(time.Duration(secs)*time.Second))
	return w
}

// spread is n execs evenly over secs seconds.
func spread(n, secs int) []float64 {
	var out []float64
	for k := range n {
		out = append(out, (float64(k)+0.5)*float64(secs)/float64(n))
	}
	return out
}

// TestConmonWatchCatchesLoop drives the watch with listings: the helpers of
// earlier scenarios do not count however many there are, each scenario's
// measured figures (conmonLimits) pass its bound, and a loop of one exec a
// second for a minute (for the whole scenario if it is shorter) on top of
// the least of the product's share it measured fails it. The bound is on the
// product's share, without the test monitor's helpers (monitorHelpers).
func TestConmonWatchCatchesLoop(t *testing.T) {
	// secs: about how long the scenario ran; least and most: the fewest and
	// the most exec helpers created during it alive at once in the runs
	// conmonLimits names (two per exec, the monitor's included), where most
	// is under today's conditions (clones are fast). productLeast: the
	// least of the product's share in the run that measured least, where
	// the runs' exec tallies say how much of it was the monitor's; 0 where
	// they do not say, which is the hardest case (the loop alone must fail
	// the bound). It matters only where the loop alone (2 helpers a second
	// for min(60, secs) s) does not exceed the bound.
	for _, p := range []struct {
		name                            string
		secs, least, most, productLeast int
	}{
		{"EtcdMemberLosesData", 109, 36, 36, 0},
		{"ReplicaTooFarBehind", 197, 64, 102, 0},
		{"WholeEtcdLost", 194, 84, 86, 0},
		// 130 with the monitor's helpers (about 30 of them): 100. The loop
		// alone, 120, is under the bound 160.
		{"LeaderDiskFullStaysUp", 139, 130, 152, 100},
		{"LeaderDiskFullCrashes", 45, 56, 58, 0},
		{"EngineStallWithPatroniFrozen", 133, 40, 40, 0},
		{"SlowDiskOnLeader", 272, 10, 60, 0},
		{"AgentDiskStallWithPatroniFrozen", 130, 0, 40, 0},
		// 100 in d44-deg2, 27 of the monitor's execs (54 helpers) among
		// them: the product's share was 46. The loop alone, 120, is not
		// above the bound 120.
		{"ReplicaStuckStarting", 153, 100, 100, 46},
		{"PatroniFrozen", 48, 16, 18, 0},
		// 24 to 30 with the monitor's in d43-auto5 to d46-auto; the loop
		// alone through the 43 s scenario, 86, is above the bound 44.
		{"NoQuorum", 43, 24, 30, 0},
	} {
		limit, ok := conmonLimits[p.name]
		if !ok {
			t.Errorf("%s: no bound in conmonLimits", p.name)
			continue
		}
		if w := watchPeak(p.secs, spread(p.most/2, p.secs)); w.peak != p.most || w.peak > limit {
			t.Errorf("%s: measured %d counts as %d, bound %d", p.name, p.most, w.peak, limit)
		}
		loop := min(60, p.secs)
		execs := spread(p.productLeast/2, p.secs)
		for s := range loop {
			execs = append(execs, float64(s)+0.25)
		}
		if w := watchPeak(p.secs, execs); w.peak <= limit {
			t.Errorf("%s: a loop of one exec a second for %d s on top of %d helpers counts %d, not above the bound %d",
				p.name, loop, p.productLeast, w.peak, limit)
		} else {
			t.Logf("%s: bound %d; measured %d to %d; with the loop %d", p.name, limit, p.least, p.most, w.peak)
		}
	}
	// The earlier scenarios' helpers alone: 2 per second of the last five
	// minutes, none counted; all conmon processes are.
	w := watchPeak(60, nil)
	if w.peak != 0 || w.allStart < 500 {
		t.Errorf("leftovers: peak %d (want 0), all at the start %d", w.peak, w.allStart)
	}
}

// execTarget finds the container (or compose service) after the options of
// `podman exec` and `compose exec`.
func TestExecTarget(t *testing.T) {
	for _, c := range []struct {
		args      []string
		ct, first string
	}{
		{[]string{"synha-e2e-a-synapse-postgres", "psql", "-X"}, "synha-e2e-a-synapse-postgres", "psql"},
		{[]string{"-i", "synha-e2e-a-synha-agent", "synha", "status"}, "synha-e2e-a-synha-agent", "synha"},
		{[]string{"-T", "etcd", "etcdctl", "endpoint"}, "etcd", "etcdctl"},
		{[]string{"-u", "postgres", "-e", "A=1", "ct", "sh"}, "ct", "sh"},
		{[]string{"-i"}, "", ""},
	} {
		ct, cmd := execTarget(c.args)
		first := ""
		if len(cmd) > 0 {
			first = cmd[0]
		}
		if ct != c.ct || first != c.first {
			t.Errorf("execTarget(%q) = %q, %q; want %q, %q", c.args, ct, cmd, c.ct, c.first)
		}
	}
}

// keepLogs saves the containers that `compose up --force-recreate` names (or
// all of the node's, when it names none) and the node's own containers that
// `engine rm` names; IDs and other containers are left out.
func TestKeepLogsTargets(t *testing.T) {
	all := []string{svcAgent, svcPostgres, svcEtcd}
	for _, c := range []struct {
		args, want []string
	}{
		{[]string{"--no-start", "--force-recreate", svcPostgres}, []string{svcPostgres}},
		{[]string{"-d", "--no-deps", "--force-recreate", svcEtcd, svcAgent}, []string{svcEtcd, svcAgent}},
		{[]string{"--no-start", "--force-recreate"}, all},
	} {
		if got := recreatedServices(c.args, all); !slices.Equal(got, c.want) {
			t.Errorf("recreatedServices(%q) = %q, want %q", c.args, got, c.want)
		}
	}
	n := &node{prefix: "synha-e2e-a-", services: all}
	pg, etcd := n.container(svcPostgres), n.container(svcEtcd)
	got := n.ownContainers([]string{"-f", "-v", pg, "3f2a9c", "synha-e2e-b-synapse-postgres", "synha-e2e-a-e2e-walrm", etcd})
	if !slices.Equal(got, []string{pg, etcd}) {
		t.Errorf("ownContainers = %q, want %q", got, []string{pg, etcd})
	}
}

// pgStateAt classifies by the monitor's intervals: answering wins, then
// stopped, else down; oneEvery and topCounts format the report.
func TestExecTallyHelpers(t *testing.T) {
	t0 := time.Date(2026, 12, 19, 20, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	ans := []interval{{from: at(0), to: at(10)}, {from: at(30), to: at(40)}}
	stopped := []interval{{from: at(15), to: at(20)}}
	for s, want := range map[int]int{5: pgUp, 10: pgUp, 12: pgDown, 17: pgStopped, 25: pgDown, 35: pgUp} {
		if got := pgStateAt(at(s), ans, stopped); got != want {
			t.Errorf("at %ds: %d, want %d", s, got, want)
		}
	}
	if d := spanOf(ans); d != 20*time.Second {
		t.Errorf("spanOf = %v", d)
	}
	if s := oneEvery(4, 10*time.Second); s != "one every 2.5s" {
		t.Errorf("oneEvery = %q", s)
	}
	if s := oneEvery(0, time.Minute); s != "none" {
		t.Errorf("oneEvery(0) = %q", s)
	}
	if s := topCounts(map[string]int{"psql": 3, "sh": 5, "dd": 1, "ip": 1}, 2); s != "sh x 5, psql x 3, 2 more" {
		t.Errorf("topCounts = %q", s)
	}
	// An exec during a `synha` command on the same node counts as the
	// command's; on the other node, or after it, it does not.
	noteSynha("unit-a-synha-agent", at(100), at(103))
	for _, c := range []struct {
		agent string
		s     int
		want  bool
	}{{"unit-a-synha-agent", 101, true}, {"unit-a-synha-agent", 103, true}, {"unit-a-synha-agent", 104, false}, {"unit-b-synha-agent", 101, false}} {
		if got := synhaRunning(c.agent, at(c.s)); got != c.want {
			t.Errorf("synhaRunning(%s, %ds) = %v", c.agent, c.s, got)
		}
	}
}

// fakeStreamer refuses execs while paused, as the engine does for a paused
// container, and starts them otherwise.
type fakeStreamer struct{ paused *bool }

func (f fakeStreamer) ExecStream(context.Context, string, engine.ExecOptions) (engine.StreamSession, error) {
	if *f.paused {
		return nil, errors.New("create exec: can only create exec sessions on running containers: container state improper")
	}
	return nil, nil
}

// The monitor's execs count only when the engine started them: one refused
// has no exec event to match.
func TestCountingStreamerCountsStarted(t *testing.T) {
	const ct = "unit-counting-synapse-postgres"
	paused := false
	s := countingStreamer{fakeStreamer{&paused}, ct}
	from := time.Now()
	cmd := engine.ExecOptions{Cmd: []string{"psql", "-X"}}
	for i := range 6 {
		paused = i%3 == 1 // the 2nd and the 5th are refused
		_, err := s.ExecStream(context.Background(), ct, cmd)
		if (err != nil) != paused {
			t.Fatalf("exec %d: err %v, paused %v", i, err, paused)
		}
	}
	n := 0
	for _, r := range harnessExecsBetween(from, time.Now()) {
		if r.container == ct {
			n++
			if r.who != "monitor" || r.what != "psql" {
				t.Errorf("record %+v", r)
			}
		}
	}
	if n != 4 {
		t.Errorf("%d execs counted, want the 4 started", n)
	}
}

// TestMonitorHelpers: the subtraction of the monitor's own helpers. A
// session that ended counts two helpers for five minutes after it began, an
// open one counts one, the test's execs none, and the watch never takes the
// count below zero.
func TestMonitorHelpers(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	harnessExecs.mu.Lock()
	saved := harnessExecs.recs
	harnessExecs.recs = nil
	harnessExecs.mu.Unlock()
	t.Cleanup(func() {
		harnessExecs.mu.Lock()
		harnessExecs.recs = saved
		harnessExecs.mu.Unlock()
	})
	open, ended := &atomic.Bool{}, &atomic.Bool{}
	open.Store(true)
	add := func(at time.Time, who string, o *atomic.Bool) {
		harnessExecs.mu.Lock()
		harnessExecs.recs = append(harnessExecs.recs, execRec{at, "c", who, "psql", o})
		harnessExecs.mu.Unlock()
	}
	add(t0.Add(10*time.Second), "monitor", ended)  // finished: 2
	add(t0.Add(20*time.Second), "monitor", open)   // open: 1
	add(t0.Add(30*time.Second), "monitor", nil)    // one-shot, finished: 2
	add(t0.Add(40*time.Second), "test", nil)       // the test's: 0
	add(t0.Add(-10*time.Minute), "monitor", ended) // older than the linger: 0
	add(t0.Add(-10*time.Minute), "monitor", open)  // still open, however old: 1
	now := t0.Add(60 * time.Second)
	if got := monitorHelpers(now, 3600); got != 2+1+2+1 {
		t.Errorf("monitorHelpers = %d, want 6", got)
	}
	// maxAge keeps only the sessions created within that many seconds.
	if got := monitorHelpers(now, 55); got != 2+1+2 {
		t.Errorf("monitorHelpers(maxAge 55) = %d, want 5", got)
	}
	// A session that ends counts two instead of one.
	open.Store(false)
	if got := monitorHelpers(now, 55); got != 2+2+2 {
		t.Errorf("after the open session ended: %d, want 6", got)
	}
	// The product's peak is the helpers minus the monitor's, and never below
	// zero: the monitor's count can exceed the listing's at the edge of the
	// window (a session is noted just before the engine creates it).
	start := time.Date(2026, 12, 19, 21, 0, 0, 0, time.UTC)
	listing := conmonListing(10, spread(10, 10)) // 20 helpers
	for _, c := range []struct {
		mon, peak, peakMon, raw int
	}{{0, 20, 0, 20}, {6, 14, 6, 20}, {20, 0, 0, 20}, {50, 0, 0, 20}} {
		w := &conmonWatch{start: start, monitor: func(time.Time, int) int { return c.mon }}
		w.sample(listing, start.Add(10*time.Second))
		if w.peak != c.peak || w.peakMon != c.peakMon || w.rawPeak != c.raw {
			t.Errorf("monitor %d: peak %d (%d monitor's), raw %d; want %d (%d), %d",
				c.mon, w.peak, w.peakMon, w.rawPeak, c.peak, c.peakMon, c.raw)
		}
	}
}
