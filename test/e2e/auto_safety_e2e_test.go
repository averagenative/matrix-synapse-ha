//go:build e2e

package e2e

// Scenarios of the serving lease and the database watchdog (design D20 to
// D23): a planned switchover, a short loss of the agent's access to Patroni,
// a switchover made with patronictl behind the agents' backs, a frozen
// Patroni on the leader and a paused leader cut off the link. Each starts
// from the state the previous scenario left, like the rest of the suite, and
// the invariant monitor's check after each one fails it on any overlap.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

// patronictl runs patronictl in the node's Postgres container, with the
// configuration the image's entrypoint hands Patroni.
func (n *node) patronictl(args ...string) cmdResult {
	n.e.t.Helper()
	r, err := n.cliExec(2*time.Minute, svcPostgres, append([]string{"patronictl", "-c", "/run/patroni/patroni.yml"}, args...)...)
	n.e.logf("%s: patronictl %s: %s", n, strings.Join(args, " "), r)
	if err != nil {
		n.e.t.Fatalf("%s: patronictl %s: %v", n, strings.Join(args, " "), err)
	}
	return r
}

// hostPID is the host PID of the main process of one of the node's
// containers.
func (n *node) hostPID(svc string) string {
	n.e.t.Helper()
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", "{{.State.Pid}}", n.container(svc))
	pid := strings.TrimSpace(r.stdout)
	if err != nil || r.code != 0 || pid == "" || pid == "0" {
		n.e.t.Fatalf("%s: host PID of %s: %v\n%s", n, svc, err, r)
	}
	return pid
}

// needPodman skips a scenario that reaches into a container's processes or
// network namespace from the host, which this harness does through `podman
// unshare` (rootless Podman). It reports whether the scenario may run.
func (c *autoCluster) needPodman(scenario string) bool {
	if c.e.a.h.cli == "podman" {
		return true
	}
	c.reportf("%s: skipped, it needs rootless Podman's `podman unshare` to signal a process or edit a network namespace", scenario)
	c.t().Skip("needs podman unshare")
	return false
}

// signalPatroni sends sig to Patroni in the node's Postgres container, and not
// to Postgres. Started as the container's PID 1, Patroni only reaps zombies
// there and runs its HA loop and REST API in a child started through Python's
// multiprocessing (by fork or by way of a fork server), and it detaches the
// postmaster, which also ends up a child of PID 1. So every Python process
// but PID 1 is signalled; when there is none, Patroni does not fork and PID 1
// is. It returns the host PIDs it signalled.
func (n *node) signalPatroni(sig string) []string {
	n.e.t.Helper()
	ctx, cancel := ctxFor(30 * time.Second)
	r, err := n.cli(ctx, "top", n.container(svcPostgres), "pid", "ppid", "hpid", "args")
	cancel()
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: processes of the Postgres container: %v\n%s", n, err, r)
	}
	n.e.logf("%s: processes of the Postgres container:\n%s", n, r.stdout)
	var targets []string
	pid1 := ""
	for _, line := range strings.Split(strings.TrimSpace(r.stdout), "\n")[1:] {
		f := strings.Fields(line)
		if len(f) < 4 {
			continue
		}
		args := strings.Join(f[3:], " ")
		if !strings.Contains(args, "python") && !strings.Contains(args, "patroni") {
			continue
		}
		if f[0] == "1" {
			pid1 = f[2]
			continue
		}
		targets = append(targets, f[2])
	}
	if len(targets) == 0 {
		if pid1 == "" {
			n.e.t.Fatalf("%s: no Patroni process in the Postgres container:\n%s", n, r.stdout)
		}
		targets = []string{pid1}
	}
	n.cliMust(context.Background(), append([]string{"unshare", "kill", "-" + sig}, targets...)...)
	n.e.logf("%s: sent SIG%s to Patroni (host PIDs %s)", n, sig, strings.Join(targets, " "))
	if sig == "STOP" {
		// The freeze is in effect: every signalled process is stopped (state
		// T in /proc/<pid>/stat, after the command name in parentheses).
		for _, pid := range targets {
			state := ""
			for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
				b, err := os.ReadFile("/proc/" + pid + "/stat")
				if err != nil {
					state = err.Error()
					break
				}
				s := string(b)
				if i := strings.LastIndexByte(s, ')'); i >= 0 && i+2 < len(s) {
					state = s[i+2 : i+3]
				}
				if state == "T" {
					break
				}
			}
			if state != "T" {
				n.e.t.Fatalf("%s: Patroni process %s is not stopped after SIGSTOP (state %q)", n, pid, state)
			}
		}
	}
	return targets
}

// blockAgentToPatroni drops, in the agent container's network namespace, the
// agent's packets to Patroni's REST port on every address of the Postgres
// container, or removes that rule again.
func (n *node) blockAgentToPatroni(block bool) {
	n.e.t.Helper()
	pid := n.hostPID(svcAgent)
	nft := func(args ...string) {
		n.cliMust(context.Background(), append([]string{"unshare", "nsenter", "-t", pid, "-n", "nft"}, args...)...)
	}
	if !block {
		nft("delete", "table", "inet", "synha_e2e_blip")
		n.e.logf("%s: the agent reaches Patroni's REST API again", n)
		return
	}
	ctx, cancel := ctxFor(30 * time.Second)
	r, err := n.cli(ctx, "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", n.container(svcPostgres))
	cancel()
	ips := strings.Fields(r.stdout)
	if err != nil || r.code != 0 || len(ips) == 0 {
		n.e.t.Fatalf("%s: addresses of the Postgres container: %v\n%s", n, err, r)
	}
	nft("add", "table", "inet", "synha_e2e_blip")
	nft("add", "chain", "inet", "synha_e2e_blip", "out", "{ type filter hook output priority 0; policy accept; }")
	nft("add", "rule", "inet", "synha_e2e_blip", "out", "ip", "daddr", "{ "+strings.Join(ips, ", ")+" }",
		"tcp", "dport", strconv.Itoa(autoPatroniREST), "drop")
	n.e.logf("%s: the agent's packets to Patroni's REST API (%s port %d) are dropped", n, strings.Join(ips, ", "), autoPatroniREST)
}

// postgresKilledSince returns the die events of the node's Postgres container
// since t: Patroni restarts Postgres inside the container, so only the
// watchdog (or a power cut) ends the container itself.
func (c *autoCluster) postgresKilledSince(n *node, t time.Time) []time.Time {
	return c.e.mon.diesSince(n.container(svcPostgres), t)
}

// postgresKilledWithin is postgresKilledSince that waits up to within for
// the die event. Postgres can stop accepting writes before the agent's kill
// ends the container (Patroni demotes it as the lock lapses, and the agent's
// fence follows): the monitor sees the stop on its own session, and a check
// made at that moment read "killed never" although the die event came 0.6 s
// later (run 51487832949, FrozenStaleLock on Postgres 17: writes ended +0.94 s
// after the thaw, the agent logged its kill at +0.56 s, and the die event is
// stamped +1.2 s). A container that is not killed never gets the event, so a
// scenario that expects a kill still fails, after within.
func (c *autoCluster) postgresKilledWithin(n *node, t time.Time, within time.Duration) []time.Time {
	for end := time.Now().Add(within); ; time.Sleep(250 * time.Millisecond) {
		if kills := c.postgresKilledSince(n, t); len(kills) > 0 || time.Now().After(end) {
			return kills
		}
	}
}

// The conmon watch (watchConmon) guards against an exec loop: every exec
// into a Postgres container leaves two of Podman's conmon helpers alive for
// about five minutes after it ends, so an agent whose psql session retried
// every few seconds while Postgres was down inside its running container
// once exhausted the machine. The agent now holds its queries while Patroni
// reports Postgres down and backs off to 30 s otherwise.
//
// The watch counts the exec helpers created during the scenario (by their
// age) that are alive at once, not the growth of all conmon processes: the
// growth also subtracts the helpers of earlier scenarios that expire, so the
// same scenario measured +19 after a slow clone in BringUp and +58 after a
// fast one (runs d43-deg4 and d43-deg6, peak 139 and 140).
//
// The helpers of the test's invariant monitor do not count: its psql
// session to each data node's Postgres reopens after 1 s doubling to 5 s
// while Postgres is down in its running container, so its share grows with
// how long that lasts, and the watch is for what the product does. The
// harness knows each of its sessions (countingStreamer): two helpers for one
// that ended, one for one still open (monitorHelpers). In run 51399547773
// (CI, Podman) that was 26 of NoQuorum's 51.
//
// conmonLimits holds each scenario's bound on the rest. The figures are the
// most such helpers alive at once in earlier runs, from the engine's exec
// events (two helpers per exec into a Postgres container, which is how they
// grew where nothing expired: EtcdMemberLosesData, 18 execs and +36 in four
// runs), measured with the monitor's helpers included: without them a count
// can only be lower, so the bounds stay, and each still fails the loop
// below. NoQuorum's bound is derived from the agents' back-offs instead
// (its comment). Runs:
// d43-deg, d43-deg2 to 6, d43-abc, d43-abc2, d43-b (degraded suite),
// d43-auto, d43-auto3, d43-auto4 (automatic suite). Every bound still fails
// a loop of one exec a second for a minute (120 helpers) on top of the least
// the scenario measured without the monitor's helpers, taken as none where
// the runs' exec tallies do not say (TestConmonWatchCatchesLoop; where the
// loop alone is not above the bound, ReplicaStuckStarting and
// LeaderDiskFullStaysUp, the tallies' product share is used). The old
// limits were on the growth, which in effect allowed the new figure's excess over the
// growth on top (up to the helpers of the previous scenarios still alive);
// where a bound below is above the old number, its comment says why.
var conmonLimits = map[string]int{
	// 36 in all four runs: nine `synha auto check` calls, two execs each.
	// Old: +40 on the growth, which was also 36; the room above 36 is
	// for one or two more checks (four helpers each) if the repair takes
	// longer.
	"EtcdMemberLosesData": 50,
	// 102 in three runs with the old slow clone for `synha rejoin` (41 s
	// to streaming), 64 with the fast one (d43-deg6: the test's psql 15,
	// the monitor's 10, the rest the power cut's restart and the CLI's
	// checks). Old: +40 on the growth, which those runs passed only while
	// BringUp's slow clone had left helpers to expire (in effect about
	// 120 in d43-deg4); d43-deg6, after a fast BringUp, measured +58.
	// The bound passes the slow clone too.
	"ReplicaTooFarBehind": 110,
	// 100 in d44-deg2 (bound then 110), nearly all from execs into the
	// standby's Postgres while it was starting (2m18s): the monitor's 27
	// and the agent's 18. The stuck time is fixed by the agent's bound of
	// two minutes, so the figure should vary little; the room above it is
	// for a slower rebuild.
	"ReplicaStuckStarting": 120,
	// 84 to 86 in three runs. Old: +90 on the growth (+0 to +68).
	"WholeEtcdLost": 110,
	// 130 to 152 in four runs with both clones slow (the first onto the
	// tmpfs volume took 66 s to 73 s, nearly all the leader's spread
	// checkpoint); clones are fast now. Old: +115 on the growth, which in
	// d43-deg5 (142 created, +86) allowed about 170 in effect.
	"LeaderDiskFullStaysUp": 160,
	// 56 to 58 in three runs. Old: +115 on the growth.
	"LeaderDiskFullCrashes": 80,
	// 40 in all four runs (d43-deg3, d43-deg5, d43-abc, d43-b). Old: +40
	// on the growth (+0 to +28), in effect 52 to 80.
	"EngineStallWithPatroniFrozen": 55,
	// 10, 38 and 60 in three runs (it runs longest at 272 s). Old: +40 on
	// the growth (+0 to +28), in effect 70 to 100.
	"SlowDiskOnLeader": 80,
	// Not measured yet: as EngineStallWithPatroniFrozen, whose frozen
	// Patroni it shares.
	"AgentDiskStallWithPatroniFrozen": 55,
	// 16 to 18 in three runs. Old: +40 on the growth.
	"PatroniFrozen": 30,
	// Derived, not measured: what the agents' back-offs allow. Each data
	// node has one window in which its Postgres container runs without a
	// server: the leader's from its demotion, or from the watchdog's kill
	// when Patroni does not demote in time (run 51399547773: 25 s, from the
	// kill until Patroni had started Postgres again after quorum returned),
	// the standby's from its boot until its Postgres accepts connections
	// (12 s to 17 s). Take 60 s for each. In it the agent makes at most:
	//   - psql (postgres/session.go): the session's shared back-off, 1 s
	//     doubling to 30 s, from the first attempt: at 0, 1, 3, 7, 15 and
	//     31 s, so 5 that fail (2 helpers each) and 1 that stays open (1):
	//     11. The sequence write before a Synapse start goes through the
	//     same session first, so it adds none.
	//   - the data volume's shell (D37, postgres/disk.go): reopened at once,
	//     then 10 s doubling: at 0, 10 and 30 s, 2 failed and 1 open: 5.
	//   - the watchdog's one-shot probe (agent/auto_fence.go), only on the
	//     node whose agent saw it lead (an agent that did not uses the
	//     session alone), at most once per fenceProbeReuse (10 s): 6 execs,
	//     12.
	// The leader's node 28, the standby's 16: 44. The scenario's `synha
	// status` calls ask the daemon and open no session. Measured without
	// the monitor's: about 25 in run 51399547773 (51 with them; the leader
	// was killed by the watchdog); 24 to 30 with them in d43-auto5 to
	// d46-auto (Patroni demoted the leader itself). A loop of one exec a
	// second through a 43 s scenario adds 86 and fails.
	"NoQuorum": 44,
}

// conmonRates is, for a scenario whose count of exec helpers grows with its
// duration, the allowance per second on top of conmonRateBase (a helper of an
// exec lives about five minutes). It is for the checks the scenario's own
// `synha auto check` calls and the agents' sessions make: EtcdMemberLosesData
// grew 0.15, 0.17 and 0.19 helpers a second in three runs (PR 12's CI runs,
// 2026-12-25: 53 in 285 s against the old fixed 50, in a run that
// took 294 s instead of 229 s because its checks were slow). The bound is
// max(its conmonLimits figure, conmonRateBase + rate x seconds), at most
// conmonRateCap. A loop of one exec a second makes 2 helpers a second, over
// six times the rate allowed.
var conmonRates = map[string]float64{"EtcdMemberLosesData": 0.3}

const (
	conmonRateBase = 15
	conmonRateCap  = 110
)

// conmonDefaultLimit is the bound of a scenario conmonLimits does not name.
const conmonDefaultLimit = 40

// watchConmon samples the conmon processes every two seconds until the
// returned function is called, which reports the most exec helpers created
// during the scenario that were alive at once, with the scenario's bound
// (conmonLimits), and all conmon processes at the start, peak and end; it
// fails the scenario above the bound. Only on Podman; elsewhere it does
// nothing.
func (c *autoCluster) watchConmon(scenario string) func() {
	limit, ok := conmonLimits[scenario]
	if !ok {
		limit = conmonDefaultLimit
	}
	return c.watchConmonLimit(scenario, limit)
}

// conmonPS is one listing of every process, as countConmon and groupConmon
// read it.
func conmonPS() string {
	out, _ := exec.Command("ps", "-e", "-o", "pid=,ppid=,etimes=,args=").Output()
	return string(out)
}

// isConmonExec reports whether a conmon command line serves an exec
// session rather than a container.
func isConmonExec(args []string) bool {
	return slices.Contains(args, "-e") || slices.Contains(args, "--exec")
}

// countConmon counts, in a `ps -e -o pid=,ppid=,etimes=,args=` listing, the
// conmon helpers of exec sessions at most maxAge seconds old, and all conmon
// processes.
func countConmon(out string, maxAge int) (newExec, all int) {
	for _, l := range strings.Split(out, "\n") {
		f := strings.Fields(l)
		if len(f) < 4 || filepath.Base(f[3]) != "conmon" {
			continue
		}
		all++
		if age, err := strconv.Atoi(f[2]); err == nil && age <= maxAge && isConmonExec(f[3:]) {
			newExec++
		}
	}
	return newExec, all
}

// conmonWatch is one scenario's watch, fed one listing per sample.
type conmonWatch struct {
	start time.Time
	// monitor, when set, is how many of the exec helpers at most maxAge
	// seconds old at now the invariant monitor made (monitorHelpers): they
	// are the test's, and the bound is on the rest.
	monitor                func(now time.Time, maxAge int) int
	allStart, allPeak, all int
	// peak is the most exec helpers created since start alive at once,
	// without the monitor's (peakMon of them were the monitor's then);
	// rawPeak is the most with them.
	peak, peakMon, rawPeak int
	peakAt, rawPeakAt      time.Time
	samples                int
}

// sample takes one listing made at now and reports whether it set a new
// peak. A helper counts as created during the scenario when its age in whole
// seconds is at most the time since the start, rounded up.
func (w *conmonWatch) sample(out string, now time.Time) bool {
	elapsed := int((now.Sub(w.start) + time.Second - 1) / time.Second)
	n, all := countConmon(out, elapsed)
	mon := 0
	if w.monitor != nil {
		mon = min(w.monitor(now, elapsed), n)
	}
	if w.samples == 0 {
		w.allStart, w.allPeak = all, all
	}
	w.samples++
	w.all, w.allPeak = all, max(w.allPeak, all)
	if n > w.rawPeak {
		w.rawPeak, w.rawPeakAt = n, now
	}
	if n-mon > w.peak {
		w.peak, w.peakMon, w.peakAt = n-mon, mon, now
		return true
	}
	return false
}

// watchConmonLimit is watchConmon with the bound given.
func (c *autoCluster) watchConmonLimit(scenario string, limit int) func() {
	if c.e.a.h.cli != "podman" {
		return func() {}
	}
	w := &conmonWatch{start: time.Now(), monitor: monitorHelpers}
	w.sample(conmonPS(), w.start)
	// The new helpers at the peak, by container and command: taken at a
	// new peak, at most every 10 s unless the count grew by 10 since the
	// last.
	var atPeak []conmonGroup
	var atPeakN int
	var atPeakT time.Time
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-time.After(2 * time.Second):
			}
			out, now := conmonPS(), time.Now()
			if w.sample(out, now) && (now.Sub(atPeakT) >= 10*time.Second || w.peak-atPeakN >= 10) {
				atPeakN, atPeak = groupConmon(out, os.ReadFile, int(now.Sub(w.start).Seconds())+1)
				atPeakT = now
			}
		}
	}()
	return func() {
		close(stop)
		<-done
		out, now := conmonPS(), time.Now()
		w.sample(out, now)
		rel := func(at time.Time) string {
			if at.IsZero() {
				return "-"
			}
			return "+" + at.Sub(w.start).Round(time.Second).String()
		}
		if rate, ok := conmonRates[scenario]; ok {
			limit = min(max(limit, conmonRateBase+int(rate*now.Sub(w.start).Seconds())), conmonRateCap)
		}
		c.reportf("%s: conmon exec helpers created during the scenario: at most %d alive at once (%s); without the test "+
			"monitor's, at most %d (%s, when %d were the monitor's; limit %d); all conmon processes: %d at the start, peak %d, %d at the end",
			scenario, w.rawPeak, rel(w.rawPeakAt), w.peak, rel(w.peakAt), w.peakMon, limit, w.allStart, w.allPeak, w.all)
		if atPeak != nil {
			c.reportf("%s: those helpers near the peak (%d at %s): %s", scenario, atPeakN, atPeakT.Format("15:04:05"),
				describeConmon(atPeak, 12))
		}
		if w.peak > limit {
			n, groups := groupConmon(out, os.ReadFile, int(now.Sub(w.start).Seconds())+1)
			c.reportf("%s: the scenario's exec helpers at the end (%d): %s", scenario, n, describeConmon(groups, 12))
			if !c.execsReported {
				// Who made them: the engine's exec events, split.
				c.reportExecs(scenario, w.start, now)
			}
			c.t().Errorf("%s: %d conmon exec helpers created during the scenario besides the test monitor's were alive at once, "+
				"more than %d; something execs into containers in a loop", scenario, w.peak, limit)
		}
	}
}

// conmonGroup counts the conmon helpers of one container that run one
// thing, and their ages.
type conmonGroup struct {
	container, what string
	n               int
	minAge, maxAge  int // seconds
}

// groupConmon groups the conmon processes of a listing of
// `ps -e -o pid=,ppid=,etimes=,args=` by the container they serve (conmon's
// -n) and what they run: "the container" for a container's own helper, else
// the command of the exec session, from its process spec
// (--exec-process-spec, read with read) or, once that file is gone, from the
// helper's child; "exec, command gone" when neither is left. With maxAge 0 or
// more it takes only the exec helpers at most that many seconds old. The
// groups come largest first.
func groupConmon(out string, read func(string) ([]byte, error), maxAge int) (int, []conmonGroup) {
	type proc struct {
		pid, age int
		args     []string
	}
	var helpers []proc
	child := map[int][]string{}
	for _, l := range strings.Split(out, "\n") {
		f := strings.Fields(l)
		if len(f) < 4 {
			continue
		}
		pid, _ := strconv.Atoi(f[0])
		ppid, _ := strconv.Atoi(f[1])
		age, _ := strconv.Atoi(f[2])
		if filepath.Base(f[3]) == "conmon" {
			if maxAge < 0 || (age <= maxAge && isConmonExec(f[3:])) {
				helpers = append(helpers, proc{pid, age, f[3:]})
			}
		} else if _, seen := child[ppid]; !seen {
			child[ppid] = f[3:]
		}
	}
	argAfter := func(args []string, flag string) string {
		if i := slices.Index(args, flag); i >= 0 && i+1 < len(args) {
			return args[i+1]
		}
		return ""
	}
	at := map[[2]string]int{}
	var groups []conmonGroup
	for _, h := range helpers {
		what := "the container"
		if isConmonExec(h.args) {
			what = "exec, command gone"
			var spec struct {
				Args []string `json:"args"`
			}
			if b, err := read(argAfter(h.args, "--exec-process-spec")); err == nil && json.Unmarshal(b, &spec) == nil && len(spec.Args) > 0 {
				what = "exec: " + truncate(strings.Join(spec.Args, " "), 90)
			} else if k, ok := child[h.pid]; ok {
				what = "exec, running: " + truncate(strings.Join(k, " "), 90)
			}
		}
		key := [2]string{argAfter(h.args, "-n"), what}
		i, ok := at[key]
		if !ok {
			i = len(groups)
			at[key] = i
			groups = append(groups, conmonGroup{container: key[0], what: what, minAge: h.age, maxAge: h.age})
		}
		g := &groups[i]
		g.n++
		g.minAge, g.maxAge = min(g.minAge, h.age), max(g.maxAge, h.age)
	}
	slices.SortStableFunc(groups, func(a, b conmonGroup) int { return b.n - a.n })
	return len(helpers), groups
}

// describeConmon is the first most groups in one line.
func describeConmon(groups []conmonGroup, most int) string {
	var parts []string
	for i, g := range groups {
		if i == most {
			rest := 0
			for _, r := range groups[i:] {
				rest += r.n
			}
			parts = append(parts, fmt.Sprintf("and %d more in %d groups", rest, len(groups)-i))
			break
		}
		parts = append(parts, fmt.Sprintf("%d x %s %s (age %d-%ds)", g.n, orNone(g.container), g.what, g.minAge, g.maxAge))
	}
	return strings.Join(parts, "; ")
}

// noQuorumWatched is noQuorum with the conmon count watched: the leader's
// Postgres is down inside its running container for a while.
func (c *autoCluster) noQuorumWatched() {
	stop := c.watchConmon("NoQuorum")
	defer stop()
	c.noQuorum()
}

// noKills fails the scenario if the watchdog killed a node's Postgres since t:
// in these scenarios every Postgres can accept writes only while its node
// holds the lock.
func (c *autoCluster) noKills(scenario string, t time.Time, nodes ...*node) {
	for _, n := range nodes {
		if kills := c.postgresKilledSince(n, t); len(kills) > 0 {
			c.t().Errorf("%s: the watchdog killed %s's Postgres at %s", scenario, n, c.e.mon.rel(kills[0]))
		}
	}
}

// waitLockRenewedAfterMove moves etcd's leader to the witness, with the
// agents' placement (D43) held until the returned function runs, and waits
// until the node holding the lock has renewed it since, so that the lease's
// remaining time is what the next expiry will be (see leaderIsolated).
func (c *autoCluster) waitLockRenewedAfterMove(holder *node) (release func()) {
	cluster := holder.autoConfig().Auto.Cluster
	release = c.placeLeaderOn(c.w, "leadership on the witness")
	moved := time.Now()
	var prev time.Duration
	renewed := false
	c.e.waitFor(time.Minute, "the leader lock renewed by "+holder.id+" after the etcd leader moved", func() (bool, string) {
		ttl, err := c.e.lockTTL(cluster)
		if err != nil {
			return false, err.Error()
		}
		if prev > 0 && ttl > prev {
			renewed = true
		}
		prev = ttl
		return renewed && time.Since(moved) > 2*time.Second, fmt.Sprintf("remaining %v", ttl)
	})
	return release
}

// lockSample is one reading of the leader lock's lease. etcd answered at
// some moment between asked and returned (a `podman exec` of etcdctl takes
// from a few hundred milliseconds to seconds under load), with the remaining
// life rounded down to whole seconds, so the lease expires in
// [asked+remaining, returned+remaining+1s).
type lockSample struct {
	asked, returned    time.Time
	lease              int64
	granted, remaining time.Duration
	gone               bool   // the lease had expired, or the leader key was no longer on it
	failed             string // the reading failed: why
	via                string // the endpoint that answered (lockReader), with the attempts that failed before it
}

func (s lockSample) String(t0 time.Time) string {
	exec := s.returned.Sub(s.asked).Round(time.Millisecond)
	via := ""
	if s.via != "" {
		via = ", " + s.via
	}
	switch {
	case s.failed != "":
		return fmt.Sprintf("asked %s returned %s (exec %v): failed: %s", since(t0, s.asked), since(t0, s.returned), exec, s.failed)
	case s.gone:
		return fmt.Sprintf("asked %s returned %s (exec %v%s): lease %x gone", since(t0, s.asked), since(t0, s.returned), exec, via, s.lease)
	}
	return fmt.Sprintf("asked %s returned %s (exec %v%s): lease %x TTL %v remaining %v", since(t0, s.asked), since(t0, s.returned),
		exec, via, s.lease, s.granted, s.remaining)
}

// lockWindow is what the readings say about the lock's expiry: no earlier
// than lo, and before hi. Zero lo means no reading succeeded.
type lockWindow struct {
	lo, hi   time.Time
	first    time.Duration // the remaining life in the first reading used
	samples  []lockSample
	restarts []string // readings that did not fit the window before them, and so restarted it
}

func (w lockWindow) width() time.Duration { return w.hi.Sub(w.lo) }

// margin is how long before the earliest possible expiry the fence came, or
// "unknown" when no reading gave a window (w.lo is then the zero time and the
// difference would print as an overflowed duration).
func (w lockWindow) margin(fence time.Time) string {
	if w.lo.IsZero() {
		return "unknown"
	}
	return w.lo.Sub(fence).Round(time.Millisecond).String()
}

// lastReadError is the error of the last reading that failed, or "".
func (w lockWindow) lastReadError() string {
	for i := len(w.samples) - 1; i >= 0; i-- {
		if w.samples[i].failed != "" {
			return w.samples[i].failed
		}
	}
	return ""
}

// String describes the window relative to t0.
func (w lockWindow) String(t0 time.Time) string {
	if w.lo.IsZero() {
		return fmt.Sprintf("unknown (%d readings, none usable)", len(w.samples))
	}
	var lo, hi time.Duration
	for i, s := range w.samples {
		d := s.returned.Sub(s.asked)
		if i == 0 || d < lo {
			lo = d
		}
		if d > hi {
			hi = d
		}
	}
	return fmt.Sprintf("between %s and %s (%d readings, etcdctl exec %v to %v)", since(t0, w.lo), since(t0, w.hi), len(w.samples),
		lo.Round(time.Millisecond), hi.Round(time.Millisecond))
}

// startLockExpiry samples the leader lock's lease in the background, from
// the witness's own etcd member, once a fault has stopped its renewals. It
// keeps sampling until the window for the expiry is under a second wide, the
// lease is gone, the window has passed, or limit is up; the returned
// function waits for that and gives the window.
//
// Each reading bounds the expiry (see lockSample) and the window is the
// intersection of the bounds. A reading that does not fit (the lease's
// remaining life or granted TTL went up, another lease, a bound outside the
// window) means something renewed or extended the lease after the fault:
// the window starts again from that reading, and the restart is recorded.
func (c *autoCluster) startLockExpiry(cluster string, limit time.Duration) func() lockWindow {
	done := make(chan lockWindow, 1)
	go func() { done <- c.sampleLockExpiry(cluster, limit) }()
	return func() lockWindow { return <-done }
}

var lockTTLRE = regexp.MustCompile(`lease ([0-9a-f]+) granted with TTL\((\d+)s\), remaining\((-?\d+)s\)(?:, attached keys\(\[(.*)\]\))?`)

// lockRead is one etcdctl call of the lock sampler (lockReader): the output,
// when the attempt that answered was asked and returned (the first attempt's
// start and the last one's end when none answered), which endpoint answered
// after which failed attempts, and the error when none answered.
type lockRead struct {
	out             string
	asked, returned time.Time
	via             string
	err             error
}

// lockReader returns the lock sampler's etcdctl. It reads only the witness's
// own etcd member, from inside the witness's etcd container: an endpoint on
// the far side of a cut would cost a dial timeout inside the measured
// interval.
//
// The member is addressed by the link address the harness gave that
// container, not by its name: every reading of a LeaderPaused run in CI (PR
// 24, auto, podman, pg 17, 2026-12-27) took 5.06 to 5.10 s, which is Go's
// resolver timeout for a nameserver that does not answer before it asks the
// next, so the expiry was known only to within 5.4 s and the run was
// inconclusive (an earlier run had every reading fail at a 2 s dial timeout).
// The member's certificate names only the member's names (auto.CertHosts),
// so a read by address skips the server-name check; the client still
// authenticates with its own certificate, and the address is the container's
// own. Dial and command timeouts are short (1 s and 3 s: nothing is resolved
// and the connection is local). When that attempt fails, the loopback
// address is tried, then the name with the earlier timeouts (5 s and 6 s), each
// at once. A slow success costs only its own reading's width: the window is
// taken from the times asked and returned of the attempt that answered,
// which etcd evaluated in between.
func (c *autoCluster) lockReader() func(args ...string) lockRead {
	port := c.e.etcdClientPort
	type attempt struct {
		label, endpoint string
		byAddress       bool
		dial, command   time.Duration
	}
	var attempts []attempt
	if ip := c.w.linkIPs[svcEtcd]; ip != "" {
		attempts = append(attempts, attempt{"its link address " + ip, fmt.Sprintf("https://%s:%d", ip, port), true, time.Second, 3 * time.Second})
	}
	attempts = append(attempts,
		attempt{"the loopback address", fmt.Sprintf("https://127.0.0.1:%d", port), true, time.Second, 3 * time.Second},
		attempt{"its name " + c.w.member, fmt.Sprintf("https://%s:%d", c.w.member, port), false, 5 * time.Second, 6 * time.Second})
	return func(args ...string) lockRead {
		var rd lockRead
		var failed []string
		first := time.Time{}
		for _, a := range attempts {
			full := []string{"etcdctl", "--endpoints=" + a.endpoint,
				"--cacert=/etc/synha-etcd/ca.crt", "--cert=/etc/synha-etcd/node.crt", "--key=/etc/synha-etcd/node.key",
				"--dial-timeout=" + a.dial.String(), "--command-timeout=" + a.command.String()}
			if a.byAddress {
				full = append(full, "--insecure-skip-tls-verify")
			}
			full = append(full, args...)
			rd.asked = time.Now()
			if first.IsZero() {
				first = rd.asked
			}
			r, err := c.w.cliExec(a.dial+a.command+10*time.Second, svcEtcd, full...)
			rd.returned = time.Now()
			if err == nil && r.code != 0 {
				err = fmt.Errorf("exit %d: %s", r.code, strings.TrimSpace(r.output()))
			}
			if err == nil {
				rd.out, rd.via = r.stdout, "via "+a.label
				if len(failed) > 0 {
					rd.via += " after " + strings.Join(failed, "; ")
				}
				return rd
			}
			failed = append(failed, fmt.Sprintf("%s failed in %v: %s", a.label, rd.returned.Sub(rd.asked).Round(time.Millisecond),
				truncate(err.Error(), 200)))
		}
		rd.asked, rd.err = first, errors.New(strings.Join(failed, "; "))
		return rd
	}
}

func (c *autoCluster) sampleLockExpiry(cluster string, limit time.Duration) lockWindow {
	key := "/service/" + cluster + "/leader"
	end := time.Now().Add(limit)
	etcdctl := c.lockReader()
	var w lockWindow
	var lease int64
	for lease == 0 && time.Now().Before(end) {
		rd := etcdctl("get", key, "-w", "json")
		out, err := rd.out, rd.err
		var g struct {
			Kvs []struct {
				Lease int64 `json:"lease"`
			} `json:"kvs"`
		}
		if err == nil {
			err = json.Unmarshal([]byte(out), &g)
		}
		if err == nil && len(g.Kvs) > 0 {
			lease = g.Kvs[0].Lease
		}
		if lease == 0 {
			w.samples = append(w.samples, lockSample{asked: rd.asked, returned: rd.returned, via: rd.via,
				failed: fmt.Sprintf("no leased leader key: %v %s", err, strings.TrimSpace(out))})
			time.Sleep(300 * time.Millisecond)
		}
	}
	var prev lockSample
	for lease != 0 && time.Now().Before(end) {
		s := lockSample{lease: lease}
		rd := etcdctl("lease", "timetolive", strconv.FormatInt(lease, 16), "--keys")
		s.asked, s.returned, s.via = rd.asked, rd.returned, rd.via
		out, err := rd.out, rd.err
		m := lockTTLRE.FindStringSubmatch(out)
		switch {
		case err != nil:
			s.failed = err.Error()
		case strings.Contains(out, "already expired"):
			s.gone = true
		case m == nil:
			s.failed = "unexpected output: " + strings.TrimSpace(out)
		default:
			g, _ := strconv.Atoi(m[2])
			r, _ := strconv.Atoi(m[3])
			s.granted, s.remaining = time.Duration(g)*time.Second, time.Duration(r)*time.Second
			s.gone = r < 0 || !slices.Contains(strings.Fields(m[4]), key)
		}
		w.samples = append(w.samples, s)
		if s.gone {
			// The lock was over by the time etcd answered.
			if w.hi.IsZero() || s.returned.Before(w.hi) {
				w.hi = s.returned
			}
			break
		}
		if s.failed != "" {
			time.Sleep(300 * time.Millisecond)
			continue
		}
		lo, hi := s.asked.Add(s.remaining), s.returned.Add(s.remaining+time.Second)
		switch {
		case prev.returned.IsZero():
			w.lo, w.hi, w.first = lo, hi, s.remaining
		case s.remaining > prev.remaining || s.granted != prev.granted || lo.After(w.hi) || hi.Before(w.lo):
			w.restarts = append(w.restarts, fmt.Sprintf("reading %d (remaining %v, TTL %v) does not fit the one before "+
				"(remaining %v, TTL %v) or the window: the lease was renewed or extended after the fault",
				len(w.samples), s.remaining, s.granted, prev.remaining, prev.granted))
			w.lo, w.hi = lo, hi
		default:
			if lo.After(w.lo) {
				w.lo = lo
			}
			if hi.Before(w.hi) {
				w.hi = hi
			}
		}
		prev = s
		if w.width() < time.Second || time.Now().After(w.hi) {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	return w
}

// judgeFence fails the scenario unless the fence (what) came before the
// earliest moment the lock could expire. A fence at or after the latest
// moment is a safety failure. A fence inside the window is inconclusive and
// fails the scenario too, so that an imprecise reading never passes
// silently. Every reading is logged.
func (c *autoCluster) judgeFence(scenario, what string, t0, fence time.Time, w lockWindow) {
	t := c.t()
	t.Helper()
	var b strings.Builder
	for i, s := range w.samples {
		fmt.Fprintf(&b, "\n    reading %d: %s", i+1, s.String(t0))
	}
	for _, r := range w.restarts {
		fmt.Fprintf(&b, "\n    restart: %s", r)
	}
	readings := b.String()
	t.Logf("%s: the lock's expiry from t0 = the fault: %s%s", scenario, w.String(t0), readings)
	switch {
	case w.lo.IsZero():
		t.Errorf("%s: inconclusive: reading the lock's lease failed every time after the fault (%d readings), so the margin between the fence and the lock's expiry is unknown. Last read error: %s; %s %s%s",
			scenario, len(w.samples), truncate(w.lastReadError(), 300), what, since(t0, fence), readings)
	case !fence.Before(w.hi):
		t.Errorf("%s: SAFETY: %s %s, after the lock had expired at the latest (%s)%s",
			scenario, what, since(t0, fence), w.String(t0), readings)
	case !fence.Before(w.lo):
		t.Errorf("%s: inconclusive: expiry known only to within %v (%s); %s %s, inside that window%s",
			scenario, w.width().Round(time.Millisecond), w.String(t0), what, since(t0, fence), readings)
	}
}

// newLeaderTimes returns when the node's Postgres first became writable since
// t (with the start of the last certain not-writable sample before that) and
// when its Synapse first started since t.
func (c *autoCluster) newLeaderTimes(n *node, t time.Time) (writableBegan, time.Time) {
	var wb writableBegan
	var syn time.Time
	c.e.waitFor(time.Minute, "the monitor has "+n.id+"'s takeover", func() (bool, string) {
		ws := c.e.mon.writableBeganSince(n, t)
		s, ok := first(c.e.mon.synapseStartsSince(n, t))
		if len(ws) == 0 || !ok {
			return false, fmt.Sprintf("writable %d, Synapse started %v", len(ws), ok)
		}
		wb, syn = ws[0], s
		return true, ""
	})
	return wb, syn
}

// --- a planned switchover ---------------------------------------------------------

// plannedSwitchover runs `synha switchover` on the leader. The old leader
// marks the record released after its Synapse is down, so the new leader
// starts Synapse without waiting for the lease, and nothing is lost.
func (c *autoCluster) plannedSwitchover() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	nw.waitPatroniStreaming(time.Minute)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the switchover")
	item := c.uploadMedia()
	lease := old.autoConfig().Auto.ServeLease

	t0 := time.Now()
	c.e.mon.note("synha switchover on %s", old)
	r := old.synhaOK("switchover")
	done := time.Now()
	if !strings.Contains(r.stdout, "Switched over: "+nw.id+" is leader") {
		t.Fatalf("unexpected switchover output:\n%s", r)
	}
	c.epoch++
	c.leader = nw
	st := nw.waitAutoLeader(2*time.Minute, c.epoch)

	stop, ok := c.e.mon.synapseStoppedAt(old)
	if !ok || stop.Before(t0) {
		t.Fatalf("the monitor saw no stop of %s's Synapse during the switchover", old)
	}
	wb, start := c.newLeaderTimes(nw, t0)
	gap := start.Sub(stop)
	c.reportf("PlannedSwitchover: `synha switchover` took %v; %s's Synapse stopped %s, %s writable %s, its Synapse started %s "+
		"(%v after the old one stopped; the lease is %v), epoch %d",
		done.Sub(t0).Round(time.Millisecond), old, since(t0, stop), nw, since(t0, wb.from), since(t0, start),
		gap.Round(time.Millisecond), lease, st.Node.Epoch)
	if gap >= lease {
		t.Errorf("%s waited %v after the old Synapse stopped: a planned switchover releases the record, so no lease wait is due", nw, gap)
	}
	// From the agent's log: the claim over the released record owes no wait.
	if claims, epochs := nw.claimsSince(t0); len(claims) == 0 {
		t.Errorf("no claim in %s's agent log since the switchover began", nw)
	} else if after := start.Sub(claims[0]); after >= nw.fullWait()-500*time.Millisecond {
		t.Errorf("%s started Synapse %v after its claim of epoch %d: the claim over a released record waited", nw,
			after.Round(100*time.Millisecond), epochs[0])
	} else {
		c.reportf("PlannedSwitchover: %s claimed epoch %d %s and started Synapse %v later (no wait; a wait is %v)",
			nw, epochs[0], since(t0, claims[0]), after.Round(100*time.Millisecond), nw.fullWait())
	}
	c.noKills("PlannedSwitchover", t0, old, nw)
	c.waitLeaderRecord(time.Minute, fmt.Sprintf("%s at epoch %d, not released", nw.id, c.epoch), func(rec *agent.LeaderRecordStatus) bool {
		return rec != nil && rec.Node == nw.id && rec.Epoch == c.epoch && !rec.Released
	})
	// The final sync carried the media uploaded just before.
	c.waitMediaOn(nw, item)
	c.assertLeaderEndpoints()
	c.verifyServes(nw, "PlannedSwitchover", nil)
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("PlannedSwitchover: no acknowledged message lost; workload: %s", outage(failed))
	old.waitAutoStandby(5*time.Minute, c.epoch)
}

// --- a switchover and back with a stream idle ---------------------------------------

// streamPositionsAfterSwitchback switches over and back with the to-device
// stream idle on the peer (sequences_e2e_test.go), while the workload runs.
func (c *autoCluster) streamPositionsAfterSwitchback() {
	t0 := time.Now()
	switchbackCase{e: c.e, user: "e2e", password: c.password, switchover: c.quietSwitchover, reportf: c.reportf}.run(c.leader)
	c.noKills("StreamPositionsAfterSwitchback", t0, c.leader, c.leader.peer)
	c.verifyServes(c.leader, "StreamPositionsAfterSwitchback", nil)
}

// quietSwitchover runs `synha switchover` on from, which must lead, and
// waits until its peer serves and from streams from it.
func (c *autoCluster) quietSwitchover(from *node) {
	t := c.t()
	if c.leader != from {
		t.Fatalf("switchover from %s, but %s leads", from, c.leader)
	}
	nw := from.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	nw.waitPatroniStreaming(time.Minute)
	c.e.mon.note("synha switchover on %s", from)
	r := from.synhaOK("switchover")
	if !strings.Contains(r.stdout, "Switched over: "+nw.id+" is leader") {
		t.Fatalf("unexpected switchover output:\n%s", r)
	}
	c.epoch++
	c.leader = nw
	nw.waitAutoLeader(2*time.Minute, c.epoch)
	from.waitAutoStandby(5*time.Minute, c.epoch)
}

// --- the agent cannot reach Patroni for a few seconds --------------------------------

// agentBlip drops the leader agent's packets to Patroni's REST API for 5 s.
// Patroni's answers are unknown, not no, and the store still confirms the
// lease: Synapse keeps running and nothing is restarted.
func (c *autoCluster) agentBlip() {
	if !c.needPodman("AgentBlip") {
		return
	}
	t := c.t()
	ld := c.leader
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the blip")
	t0 := time.Now()
	c.e.mon.note("drop %s agent's packets to Patroni for 5s", ld)
	ld.blockAgentToPatroni(true)
	// Status asks Patroni too and waits for it up to its own timeout: ask in
	// the background, so that the blip lasts 5 s.
	type stRes struct {
		r   agent.StatusReport
		err error
	}
	midc := make(chan stRes, 1)
	go func() {
		time.Sleep(2 * time.Second)
		r, _, err := ld.status()
		midc <- stRes{r, err}
	}()
	time.Sleep(5 * time.Second)
	ld.blockAgentToPatroni(false)
	m := <-midc
	mid, err := m.r, m.err
	t1 := time.Now()
	c.e.mon.note("%s agent reaches Patroni again", ld)
	if err != nil || !strings.Contains(strings.Join(mid.Problems, "\n"), "Patroni does not answer") {
		t.Errorf("status during the blip does not show that Patroni does not answer: %v %v", err, mid.Problems)
	}
	time.Sleep(10 * time.Second)
	st := ld.waitAutoLeader(time.Minute, c.epoch)
	if s := c.e.mon.synapseStopsSince(ld, t0); len(s) > 0 {
		t.Errorf("Synapse on %s stopped at %s: a 5s blip must not stop it", ld, c.e.mon.rel(s[0]))
	}
	if s := c.e.mon.synapseStartsSince(ld, t0); len(s) > 0 {
		t.Errorf("Synapse on %s started at %s: a 5s blip must not restart it", ld, c.e.mon.rel(s[0]))
	}
	c.noKills("AgentBlip", t0, ld, ld.peer)
	ok, failed := c.wl.window(t0, time.Now())
	if len(failed) > 0 {
		t.Errorf("the workload failed during the blip (%d succeeded):\n%s", ok, describeSends(failed, 20))
	}
	c.reportf("AgentBlip: %s's agent got no answer from Patroni for %v; Synapse kept running at epoch %d, %d sends, none failed",
		ld, t1.Sub(t0).Round(time.Millisecond), st.Node.Epoch, ok)
}

// --- a switchover made with patronictl behind the agents' backs --------------------

// patroniSwitchoverBehindOurBack runs `patronictl switchover` directly. The
// agents learn of it only from Patroni and the store; Synapse never runs on
// both nodes, and the new leader waits for the lease unless the old leader
// released the record before the claim.
func (c *autoCluster) patroniSwitchoverBehindOurBack() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the switchover")
	lastSeq, _ := c.lastReplicated(nw)
	t0 := time.Now()
	c.e.mon.note("patronictl switchover on %s", old)
	r := old.patronictl("switchover", "--leader", old.id, "--candidate", nw.id, "--force")
	if r.code != 0 || !strings.Contains(r.stdout+r.stderr, "Successfully switched over") {
		t.Fatalf("patronictl switchover failed:\n%s", r)
	}
	c.epoch++
	c.leader = nw
	st := nw.waitAutoLeader(3*time.Minute, c.epoch)
	stop, ok := c.e.mon.synapseStoppedAt(old)
	if !ok || stop.Before(t0) {
		t.Fatalf("the monitor saw no stop of %s's Synapse", old)
	}
	wb, start := c.newLeaderTimes(nw, t0)
	waited := "it claimed the record after the old leader released it"
	if start.Sub(stop) >= old.autoConfig().Auto.ServeLease {
		waited = "it claimed the record before the old leader released it and waited for the lease"
	}
	c.reportf("PatroniSwitchoverBehindOurBack: %s's Synapse stopped %s, %s writable %s, its Synapse started %s "+
		"(%v after the old one stopped: %s), epoch %d",
		old, since(t0, stop), nw, since(t0, wb.from), since(t0, start), start.Sub(stop).Round(time.Millisecond), waited, st.Node.Epoch)
	if !stop.Before(start) {
		t.Errorf("ORDER BROKEN: %s's Synapse started %s, before the old one stopped (%s)", nw, since(t0, start), since(t0, stop))
	}
	c.noKills("PatroniSwitchoverBehindOurBack", t0, old, nw)
	c.assertLeaderEndpoints()
	lost := c.verifyServes(nw, "PatroniSwitchoverBehindOurBack", func(s wlSend) bool { return s.via == old.id && s.seq > lastSeq })
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("PatroniSwitchoverBehindOurBack: %d acknowledged messages lost; workload: %s", len(lost), outage(failed))
	old.waitAutoStandby(5*time.Minute, c.epoch)
}

// --- Patroni frozen on the leader ---------------------------------------------------

// patroniFrozen stops Patroni's process on the leader with SIGSTOP, leaving
// Postgres running. Patroni no longer renews the lock and never demotes; its
// REST API does not answer. The leader's agent kills the Postgres container
// when the lock has less than two seconds left, before the lock expires, and
// so before the other node's Postgres can become writable.
func (c *autoCluster) patroniFrozen() {
	if !c.needPodman("PatroniFrozen") {
		return
	}
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	stopConmon := c.watchConmon("PatroniFrozen")
	defer stopConmon()
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the freeze")
	lastSeq, _ := c.lastReplicated(nw)
	cluster := old.autoConfig().Auto.Cluster
	defer c.waitLockRenewedAfterMove(old)()
	t0 := time.Now()
	c.e.mon.note("SIGSTOP Patroni on %s", old)
	old.signalPatroni("STOP")
	// Read the lock's life after the freeze: a renewal just before it would
	// make an earlier reading too short.
	lockExpiry := c.startLockExpiry(cluster, 45*time.Second)

	var killed time.Time
	c.e.waitFor(2*time.Minute, old.id+"'s Postgres container killed by its agent", func() (bool, string) {
		k, ok := first(c.postgresKilledSince(old, t0))
		killed = k
		return ok, "not yet"
	})
	w := lockExpiry()
	c.reportf("PatroniFrozen: %s's agent killed its Postgres %s after the freeze, %v before the lock could expire, %s",
		old, since(t0, killed), w.margin(killed), w.String(t0))
	c.judgeFence("PatroniFrozen", "the frozen leader's Postgres was killed", t0, killed, w)

	// Usually the lock expires before the restarted Patroni is back, and the
	// other node takes over; a fast restart may keep the lock here.
	var leader *node
	c.e.waitFor(4*time.Minute, "a leader after the freeze", func() (bool, string) {
		for _, n := range []*node{nw, old} {
			if r, _, err := n.status(); err == nil && r.Node.Role == "leader" && r.Healthy && r.Node.Synapse.Healthy && r.Node.Traffic.Announced {
				leader = n
				return true, ""
			}
		}
		return false, "none yet"
	})
	st := leader.waitAutoLeader(time.Minute, 0)
	if leader == old {
		c.epoch = st.Node.Epoch
		c.reportf("PatroniFrozen: the restarted Patroni on %s renewed the lock before it expired; %s stays the leader at epoch %d",
			old, old, c.epoch)
		nw.waitAutoStandby(3*time.Minute, c.epoch)
		return
	}
	c.leader, c.epoch = nw, st.Node.Epoch
	wb, start := c.newLeaderTimes(nw, t0)
	synStop, _ := c.e.mon.synapseStoppedAt(old)
	c.reportf("PatroniFrozen: timeline from the freeze: %s's Postgres killed %s, its Synapse stopped %s; %s writable %s "+
		"(last seen not writable %s), its Synapse started %s (epoch %d); margin from the kill to the last not-writable sample %v",
		old, since(t0, killed), since(t0, synStop), nw, since(t0, wb.from), since(t0, wb.notBefore), since(t0, start), c.epoch,
		wb.notBefore.Sub(killed).Round(time.Millisecond))
	if wb.notBefore.IsZero() || !killed.Before(wb.notBefore) {
		t.Errorf("ORDER BROKEN: %s's Postgres died %s, not before %s was last seen not writable (%s)",
			old, since(t0, killed), nw, since(t0, wb.notBefore))
	}
	lost := c.verifyServes(nw, "PatroniFrozen", func(s wlSend) bool {
		return s.via == old.id && (s.seq > lastSeq || !s.start.Before(t0))
	})
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("PatroniFrozen: %d acknowledged messages lost (sent through %s after %s had them); workload: %s",
		len(lost), old, nw, outage(failed))
	// The agent started the container again; Patroni rejoins as a replica.
	old.waitAutoStandby(5*time.Minute, c.epoch)
	c.assertLeaderEndpoints()
	r := old.mustStatus()
	if r.Auto.Fence == nil || r.Auto.Fence.Kills < 1 {
		t.Errorf("%s's status does not report the kill: %+v", old, r.Auto.Fence)
	}
}

// --- a paused leader cut off the link ---------------------------------------------------

// leaderPaused pauses Patroni, cuts the leader off the link and resumes from
// the other side. A paused Patroni never demotes; the leader's agent stops
// Synapse on its lease and kills Postgres before the lock expires, and the
// other node takes over once the lock has expired, after the lease wait.
func (c *autoCluster) leaderPaused() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the pause")
	lastSeq, _ := c.lastReplicated(nw)
	cluster := old.autoConfig().Auto.Cluster

	if r := old.patronictl("pause", "--wait"); r.code != 0 || !strings.Contains(r.stdout+r.stderr, "Success: cluster management is paused") {
		t.Fatalf("patronictl pause failed:\n%s", r)
	}
	old.waitStatus(time.Minute, "Patroni paused", func(r agent.StatusReport) (bool, string) {
		return r.Auto != nil && r.Auto.Patroni != nil && r.Auto.Patroni.Paused, "not yet"
	})
	defer c.waitLockRenewedAfterMove(old)()
	c.e.sealNetworks()
	t0 := time.Now()
	c.e.mon.note("cut paused %s off the link", old)
	old.cutLink()
	// Read the lock's life after the cut, from the side that keeps quorum: a
	// renewal just before the cut would make an earlier reading too short.
	lockExpiry := c.startLockExpiry(cluster, 45*time.Second)
	old.assertCutOff(nw, c.w)
	// The operator resumes on the side that keeps quorum. Right after the
	// cut that side's Patroni may still be talking to the cut-off etcd member
	// and answer 409; patronictl then prints "Failed" and exits 0. Try again
	// until it reports success.
	c.e.waitFor(time.Minute, "patronictl resume on "+nw.id, func() (bool, string) {
		r := nw.patronictl("resume")
		out := r.stdout + r.stderr
		return r.code == 0 && strings.Contains(out, "Success: cluster management is resumed"), out
	})
	resumed := time.Now()

	var killed time.Time
	c.e.waitFor(2*time.Minute, old.id+"'s Postgres container killed by its agent", func() (bool, string) {
		k, ok := first(c.postgresKilledSince(old, t0))
		killed = k
		return ok, "not yet"
	})
	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	c.epoch++
	c.leader = nw
	synStop, ok := c.e.mon.synapseStoppedAt(old)
	if !ok || synStop.Before(t0) {
		t.Fatalf("the monitor saw no stop of %s's Synapse", old)
	}
	wb, start := c.newLeaderTimes(nw, t0)
	w := lockExpiry()
	c.reportf("LeaderPaused: timeline from the cut (resumed on %s %s): %s's Synapse stopped %s, its Postgres killed %s "+
		"(%v before the lock could expire, %s); %s writable %s (last seen not writable %s), its Synapse started %s (epoch %d)",
		nw, since(t0, resumed), old, since(t0, synStop), since(t0, killed), w.margin(killed), w.String(t0),
		nw, since(t0, wb.from), since(t0, wb.notBefore), since(t0, start), st.Node.Epoch)
	c.judgeFence("LeaderPaused", "the paused leader's Postgres was killed", t0, killed, w)
	if wb.notBefore.IsZero() || !killed.Before(wb.notBefore) {
		t.Errorf("ORDER BROKEN: %s's Postgres died %s, not before %s was last seen not writable (%s)",
			old, since(t0, killed), nw, since(t0, wb.notBefore))
	}
	if !synStop.Before(start) {
		t.Errorf("ORDER BROKEN: %s's Synapse started %s, before the old one stopped (%s)", nw, since(t0, start), since(t0, synStop))
	}
	lost := c.verifyServes(nw, "LeaderPaused", func(s wlSend) bool {
		return s.via == old.id && (s.seq > lastSeq || !s.start.Before(t0))
	})
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("LeaderPaused: %d acknowledged messages lost; workload: %s", len(lost), outage(failed))

	c.e.mon.note("heal the link of %s", old)
	healed := time.Now()
	old.healLink()
	old.waitAutoStandby(5*time.Minute, c.epoch)
	if r := nw.mustStatus(); r.Auto.Patroni == nil || r.Auto.Patroni.Paused {
		t.Errorf("the cluster is still paused after the resume: %+v", r.Auto.Patroni)
	}
	c.assertLeaderEndpoints()
	c.reportf("LeaderPaused: after the heal %s is a streaming replica again in %v", old, time.Since(healed).Round(time.Second))

	// The kill left the killed postmaster's Unix socket lock file in the
	// container, which the next start keeps; the start guard removes it
	// before Patroni starts (D25; auto7, where a new process had its PID).
	guard := c.containerLogs(old, svcPostgres, killed)
	var removed []string
	for _, l := range strings.Split(guard, "\n") {
		if strings.Contains(l, "synha-guard: removed a stale socket lock file") {
			removed = append(removed, strings.TrimSpace(l))
		}
	}
	if len(removed) == 0 {
		t.Errorf("%s's start guard logged no removal of the killed postmaster's socket lock file; its postgres log since the kill ends:\n%s",
			old, lastLines(guard, 40))
	} else {
		c.reportf("LeaderPaused: %s's start guard after the kill: %s", old, strings.Join(removed, " | "))
	}
}

// unpauseAll thaws the containers (podman unpause, which takes them in the
// order given). The agent, thawed first, can act before the command reaches
// the rest: in run 51493801941 (Postgres 17, FrozenStaleLock) the thawed
// agent fenced the node's Postgres within the 0.4 s it took the command to
// get there, and `podman unpause` then said the container "is not paused"
// and exited 125. That is the product's fence working, and what the scenario
// asserts afterwards; a container that is no longer paused is not an error.
// One that is still paused after the command is: it is asked again, and the
// test fails if it stays paused.
func (n *node) unpauseAll(names []string) {
	n.e.t.Helper()
	ctx, cancel := ctxFor(2 * time.Minute)
	r, err := n.cli(ctx, append([]string{"unpause"}, names...)...)
	cancel()
	n.e.logf("%s: %s", n, r)
	if err == nil && r.code == 0 {
		return
	}
	var still []string
	for _, name := range names {
		ictx, icancel := ctxFor(30 * time.Second)
		pr, perr := n.cli(ictx, "inspect", "--format", "{{.State.Paused}}", name)
		icancel()
		if perr != nil || strings.TrimSpace(pr.stdout) != "false" {
			still = append(still, name)
		}
	}
	if len(still) == 0 {
		n.e.logf("%s: unpause exited %d (%v), and no container is paused any more: the thawed containers acted before the command reached the rest", n, r.code, err)
		return
	}
	n.cliMust(context.Background(), append([]string{"unpause"}, still...)...)
}
