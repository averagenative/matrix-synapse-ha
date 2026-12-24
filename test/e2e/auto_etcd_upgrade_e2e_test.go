//go:build e2e

package e2e

// The rolling-upgrade runbook's etcd steps (docs/auto-runbooks.md, "Steps:
// etcd"), as an operator runs them to move to etcd v3.5.37 (design D44):
// one member at a time, the witness first, SYNHA_ETCD_IMAGE in the node's
// .env, `compose up -d --force-recreate etcd`, then `synha auto check` until
// it shows 3 of 3 members. The cluster runs the compose files' image; the
// scenario first takes every member back to the image it upgrades from
// (going back, and a cluster whose data both releases wrote), then up again.

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

// etcdUpgradeFrom is the release EtcdRollingUpgrade upgrades from, unless
// SYNHA_E2E_ETCD_UPGRADE_FROM names another image: the compose files'
// default before D44.
const etcdUpgradeFrom = "quay.io/coreos/etcd:v3.5.21"

// etcdSkewWarning is what `synha auto check` says while the members run
// different etcd versions.
const etcdSkewWarning = "members run different etcd versions"

// setEnv sets a variable in the node's .env file, as the runbook has the
// operator do, and in the environment the harness gives compose, where a
// SYNHA_E2E_* value would otherwise win.
func (n *node) setEnv(key, val string) {
	vars := slices.DeleteFunc(slices.Clone(n.envVars), func(v string) bool { return strings.HasPrefix(v, key+"=") })
	n.envVars = append(vars, key+"="+val)
	if err := os.WriteFile(n.envFile, []byte(strings.Join(n.envVars, "\n")+"\n"), 0o600); err != nil {
		n.e.t.Fatal(err)
	}
}

// etcdImageOf is the image n's etcd container was created from.
func (n *node) etcdImageOf() string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", "{{.Config.Image}}", n.container(svcEtcd))
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: inspect etcd: %v\n%s", n, err, r)
	}
	return strings.TrimSpace(r.stdout)
}

// etcdVersionsOn is the etcd version of every member that answers through
// via's etcd container.
func (c *autoCluster) etcdVersionsOn(via *node) map[*node]string {
	out, _ := c.e.etcdctlOn(via, "endpoint", "status", "-w", "json")
	var st []struct {
		Endpoint string `json:"Endpoint"`
		Status   struct {
			Version string `json:"version"`
		} `json:"Status"`
	}
	_ = json.Unmarshal([]byte(out), &st)
	res := map[*node]string{}
	for _, s := range st {
		for _, m := range c.e.nodes() {
			if strings.Contains(s.Endpoint, "//"+m.member+":") {
				res[m] = s.Status.Version
			}
		}
	}
	return res
}

// imageVersionRE takes the version from an image reference like
// quay.io/coreos/etcd:v3.5.37.
var imageVersionRE = regexp.MustCompile(`:v(\d+\.\d+\.\d+)$`)

// imageVersion is the etcd version an image reference names, empty when its
// tag is not one.
func imageVersion(image string) string {
	if m := imageVersionRE.FindStringSubmatch(image); m != nil {
		return m[1]
	}
	return ""
}

// etcdRollingUpgrade takes every etcd member from the image the cluster runs
// to etcdUpgradeFrom and back, by the runbook's steps, and requires what the
// runbook promises: no failed send, no change of the serving node or its
// epoch, no Patroni demotion and no kill, `auto check` with 3 of 3 members
// after each step, warning about the version skew exactly while the members
// differ, and each member at the version of its image. It reports the time
// of each step and etcd's elections (a recreate of the leader's member hands
// leadership over). Afterwards etcd's leadership is back on the standby's
// member, or the serving node's agent backs off and says so
// (etcdUpgradePlacement).
func (c *autoCluster) etcdRollingUpgrade() {
	const scenario = "EtcdRollingUpgrade"
	t := c.t()
	c.assertFullHealth(scenario)
	ld, sb := c.leader, c.leader.peer
	c.waitPlacement(scenario, sb, 3*time.Minute)
	to := c.w.etcdImageOf()
	for _, n := range c.e.nodes() {
		if img := n.etcdImageOf(); img != to {
			t.Fatalf("%s: %s's etcd runs %s, the witness's %s: the members must start from one image", scenario, n, img, to)
		}
	}
	from := os.Getenv("SYNHA_E2E_ETCD_UPGRADE_FROM")
	if from == "" {
		from = etcdUpgradeFrom
	}
	if from == to {
		c.reportf("%s: the cluster already runs %s, the image to upgrade from; nothing to do", scenario, to)
		return
	}
	epoch := c.epoch
	term0 := c.raftTermOn(ld)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the etcd upgrade")
	t0 := time.Now()
	order := []*node{c.w, sb, ld}
	var steps []string
	// sbSteps is when each step on the standby began: its recreates.
	var sbSteps []time.Time
	for _, phase := range []struct{ label, image string }{{"back to", from}, {"up to", to}} {
		for i, n := range order {
			c.waitEtcdLeaderStable(scenario)
			if n == sb {
				sbSteps = append(sbSteps, time.Now())
			}
			steps = append(steps, phase.label+" "+c.etcdUpgradeStep(scenario, n, phase.image, i < len(order)-1))
		}
	}

	ok, failed := c.wl.window(t0, time.Time{})
	if len(failed) > 0 {
		t.Errorf("%s: the workload failed during the rolling etcd upgrade (%d succeeded):\n%s", scenario, ok, describeSends(failed, 20))
	}
	c.noServingChange(scenario, t0, epoch)
	if demoted := c.demotionsSince(t0, ld, sb); len(demoted) > 0 {
		t.Errorf("%s: Patroni demoted:\n%s", scenario, strings.Join(demoted, "\n"))
	}
	c.noKills(scenario, t0, ld, sb)
	elections := c.electionLines(t0, c.e.nodes()...)
	term1 := c.raftTermOn(ld)
	c.reportf("%s: %s to %s and back, the witness first, then %s, then %s: %s; raft term %d to %d, %d election lines; "+
		"%d sends, %d failed; %s serves at epoch %d", scenario, to, from, sb, ld, strings.Join(steps, "; "), term0, term1,
		len(elections), ok, len(failed), ld, epoch)
	c.etcdUpgradePlacement(scenario, t0, sbSteps)
}

// placeLossLimit and placeBackoff are the agent's: placeLossLimit losses in
// a row of the member it keeps etcd's leadership on stop its moves for
// placeBackoff (internal/agent/etcd_placement.go).
const (
	placeLossLimit = 2
	placeBackoff   = 10 * time.Minute
)

// etcdUpgradePlacement checks where etcd's leadership ends after the two
// passes of EtcdRollingUpgrade (D43). Each recreate of the standby's member
// hands its leadership to another member, which the serving node's agent
// counts as a loss of its placement. A placement starts when the agent's
// move is confirmed or when one of its rounds (every 10 s) finds the member
// leading, after an election too. When a round found the standby's member
// leading between its two recreates, the second recreate is the second loss
// in a row, and the agent stops moving for placeBackoff; when none did,
// there is one loss and the agent moves leadership back. Which of the two
// happens depends on when the rounds fall, so either outcome passes:
//   - leadership back on the standby's member within 3 minutes; or
//   - a back-off the agent explains: it logged it, and the serving node's
//     status (JSON and text) says that placement is backing off, why, until
//     when, and which member leads meanwhile, the member etcd names; its
//     `auto check` warns the same in the row "etcd leadership" and still
//     exits 0.
//
// It reports which, with the placements of the standby's member that began
// between its recreates (sbSteps), so the two shapes can be told apart in
// the report.
func (c *autoCluster) etcdUpgradePlacement(scenario string, t0 time.Time, sbSteps []time.Time) {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	// A back-off that began before the passes may still run.
	since := t0.Add(-placeBackoff)
	read := func() []placeEvent { return parsePlacementLog(strings.Split(ld.logsSince(svcAgent, since), "\n")) }
	var evs []placeEvent
	var backoff *placeEvent
	var lastRead time.Time
	c.e.waitFor(3*time.Minute, "etcd leadership on "+sb.id+"'s member, or a back-off of the placement logged on "+ld.id+" (D43)",
		func() (bool, string) {
			leader, _, err := c.e.etcdLeader()
			if err == nil && leader == sb {
				return true, ""
			}
			if time.Since(lastRead) >= 5*time.Second {
				lastRead, evs = time.Now(), read()
				if backoff = activeBackoff(evs, time.Now()); backoff != nil {
					return true, ""
				}
			}
			if err != nil {
				return false, err.Error()
			}
			return false, "leader " + leader.id
		})
	evs = read()
	between := "the standby's recreates not recorded"
	if len(sbSteps) == 2 {
		seen := "no placement round saw it lead"
		if st := placeStartsBetween(placeStarts(evs, sb.id), sbSteps[0], sbSteps[1]); len(st) > 0 {
			seen = describePlaceStarts(st)
		}
		between = fmt.Sprintf("between the recreates of %s's member at %s and %s, %s", sb, sbSteps[0].Format("15:04:05.0"),
			sbSteps[1].Format("15:04:05.0"), seen)
	}
	losses := describeLosses(placeEventsSince(evs, t0, placeLoss))
	if backoff == nil {
		// Leadership is back on the standby's member: by the agent's move,
		// or by an election that a round then found.
		how := "found there by a round"
		if m := lastMoveTo(placeEventsSince(evs, t0, placeMoved), sb.id); m != nil {
			how = "moved there by the agent at " + m.at.Local().Format("15:04:05.0")
		}
		if b := activeBackoff(evs, time.Now()); b != nil {
			how += fmt.Sprintf(", during a back-off logged at %s until %s", b.at.Local().Format("15:04:05.0"), b.until)
		}
		c.reportf("%s: placement afterwards: etcd leadership back on %s's member (%s); losses since the passes began: %s; %s",
			scenario, sb, how, losses, between)
		return
	}

	// The back-off: logged with the loss that started it, and explained in
	// status until it ends.
	// The agent counts the back-off from the start of the round that found the
	// loss (trackLocked gets the round's own `now`) and logs it when the round's
	// answers are in, which can take placeStatusTimeout (5 s,
	// internal/agent/etcd_placement.go) when etcd is slow to answer: the logged
	// until then falls up to 5 s short of placeBackoff after the log line. CI run
	// 51467346293 (podman) had a round of 3.9 s (until 00:28:03Z, logged
	// 00:18:06.88Z, 9m56s) while the runner's DNS stalled after the recreates.
	// The slack is one round's bound plus the 2 s of rounding (until is logged in
	// whole seconds); the upper bound is unchanged.
	const roundBound = 5 * time.Second
	checked := map[time.Time]bool{}
	verify := func(b *placeEvent) {
		if checked[b.at] {
			return
		}
		checked[b.at] = true
		if d := b.untilAt.Sub(b.at); d < placeBackoff-roundBound-2*time.Second || d > placeBackoff+2*time.Second {
			t.Errorf("%s: the agent backs off until %s, %v after it logged the back-off at %s; want about %v", scenario,
				b.until, d.Round(time.Second), b.at.UTC().Format(time.RFC3339Nano), placeBackoff)
		}
		if l := lossBefore(evs, *b); l == nil || l.inARow != placeLossLimit {
			t.Errorf("%s: the back-off logged at %s does not follow a loss logged with in_a_row=%d: %v", scenario,
				b.at.UTC().Format(time.RFC3339Nano), placeLossLimit, l)
		}
	}
	// Losses keep counting during a back-off, so a recreate of a member
	// later in the passes can renew it with a new until (CI run 51507807334,
	// docker: 04:34:46 until 04:44:46Z, renewed 04:35:17 until 04:45:16Z;
	// internal/agent/etcd_placement.go counts the losses of a placement and
	// re-arms at placeLossLimit). Status explains the latest back-off, so every
	// read of status compares with the latest one logged before it, and each
	// back-off logged is held to the bounds above once.
	why := ""
	refresh := func() {
		evs = read()
		if b := activeBackoff(evs, time.Now()); b != nil {
			backoff = b
		}
		verify(backoff)
		why = fmt.Sprintf("leadership left the member it was kept on %d times in a row; moving again after %s", placeLossLimit,
			backoff.until)
	}
	refresh()
	var electedBack bool
	ld.waitStatus(time.Minute, "status says that the placement backs off", func(r agent.StatusReport) (bool, string) {
		refresh()
		if r.Auto == nil || r.Auto.EtcdLeader == nil {
			return false, "no etcd leader in status"
		}
		l := r.Auto.EtcdLeader
		if l.Member == sb.id && l.Placement == "placed" {
			// An election put it back during the back-off.
			electedBack = true
			return true, ""
		}
		leader, _, err := c.e.etcdLeader()
		if err != nil {
			return false, err.Error()
		}
		return l.Placement == "backing off" && l.Why == why && l.Target == sb.id && l.Member == leader.id,
			fmt.Sprintf("%+v; etcd names %s's member", *l, leader)
	})
	if electedBack {
		c.reportf("%s: placement afterwards: backing off until %s (logged at %s), and etcd leadership back on %s's member by an "+
			"election meanwhile; losses since the passes began: %s; %s", scenario, backoff.until,
			backoff.at.Local().Format("15:04:05.0"), sb, losses, between)
		return
	}
	var line string
	c.e.waitFor(time.Minute, ld.id+"'s `synha status` says that the placement backs off and which member leads", func() (bool, string) {
		refresh()
		leader, _, err := c.e.etcdLeader()
		if err != nil {
			return false, err.Error()
		}
		r := ld.synha("status")
		line = leadershipLine(r.stdout)
		return strings.Contains(line, "leadership: "+leader.id+"'s member") && strings.Contains(line, "; backing off: "+why),
			fmt.Sprintf("etcd names %s's member; status says %q", leader, line)
	})
	var row string
	c.e.waitFor(time.Minute, ld.id+"'s `synha auto check --patroni` warns that the placement backs off", func() (bool, string) {
		refresh()
		r := ld.synhaLog(false, "auto", "check", "--patroni")
		res, detail, ok := checkRowResult(r.stdout, "etcd leadership")
		row = res + " " + detail
		return r.code == 0 && ok && res == "warn" && strings.Contains(detail, "; backing off: "+why) &&
				strings.HasSuffix(detail, `It ends by itself (runbook "Steps: etcd")`),
			fmt.Sprintf("exit %d, row %q", r.code, row)
	})
	c.reportf("%s: placement afterwards: backing off until %s (logged at %s); losses since the passes began: %s; %s; "+
		"status on %s: %q; auto check: %q", scenario, backoff.until, backoff.at.Local().Format("15:04:05.0"), losses, between, ld,
		line, row)
}

// etcdElectionTimeout is ETCD_ELECTION_TIMEOUT as synha renders it
// (etcdElectionMS in internal/auto/etcd.go); etcd randomises a member's own
// timer between once and twice this.
const etcdElectionTimeout = 5 * time.Second

// etcdStableFor is how long the etcd leader and term must have been unchanged
// before a step stops or recreates a member: the election timeout, 5 s of
// margin for the harness's own reads, so that a leader that was elected
// moments ago is not the member that goes away next. CI run 51517809203
// (podman, pg 17): the witness was recreated at 05:58:05, node-b's member
// became leader at 05:58:09.7, was stopped at about 05:58:16.5, handed
// leadership to nobody (node-a's member began its election 9.3 s later) and
// Patroni on node-a demoted after about 7 s without a store. Why the stop of
// a leader of 7 s made no transfer is not in the logs (it may be that etcd
// transfers only to a peer connected for a while: not checked); the
// no-demotion assertion stays as it was.
const etcdStableFor = etcdElectionTimeout + 5*time.Second

// waitEtcdLeaderStable waits until one member has led at one raft term for
// etcdStableFor, reading every second, for up to 2 minutes, and reports how
// long it waited.
func (c *autoCluster) waitEtcdLeaderStable(scenario string) {
	t := c.t()
	began := time.Now()
	var since time.Time
	var lastTerm uint64
	var lastLeader *node
	for time.Since(began) < 2*time.Minute {
		leader, _, err := c.e.etcdLeader()
		term := c.e.etcdTerm()
		if err == nil && leader != nil && term != 0 && leader == lastLeader && term == lastTerm {
			if time.Since(since) >= etcdStableFor {
				if w := time.Since(began); w > etcdStableFor {
					c.reportf("%s: waited %v for etcd's leader (%s, term %d) to be stable for %v before the next step", scenario,
						w.Round(time.Second), leader, term, etcdStableFor)
				}
				return
			}
		} else {
			lastLeader, lastTerm, since = leader, term, time.Now()
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s: etcd's leader and term did not hold still for %v within 2m (last: %v at term %d)", scenario, etcdStableFor, lastLeader, lastTerm)
}

// etcdUpgradeStep moves n's etcd member to image by the runbook's three
// steps and checks it; mixed is whether the members still differ afterwards.
func (c *autoCluster) etcdUpgradeStep(scenario string, n *node, image string, mixed bool) string {
	t := c.t()
	start := time.Now()
	// 1. SYNHA_ETCD_IMAGE in .env.
	n.setEnv("SYNHA_ETCD_IMAGE", image)
	// 2. compose up -d --force-recreate etcd (attached to the link before it
	// starts, as on a real host).
	c.e.mon.note("%s: recreate %s's etcd from %s", scenario, n, image)
	n.recreateLinked(svcEtcd)
	recreated := time.Now()
	// 3. auto check (--patroni on a data node) until 3 of 3 members.
	var args []string
	if n.data {
		args = []string{"--patroni"}
	}
	r := n.waitAutoCheck(2*time.Minute, args, "3 of 3 members; can lose 1 more")
	healthy := time.Now()
	if got := n.etcdImageOf(); got != image {
		t.Errorf("%s: %s's etcd runs %s after the recreate, not %s", scenario, n, got, image)
	}
	ver := c.etcdVersionsOn(n)[n]
	if want := imageVersion(image); want != "" && ver != want {
		t.Errorf("%s: %s's etcd member reports version %q, not %s's %s", scenario, n, ver, image, want)
	}
	if skew := strings.Contains(r.stdout, etcdSkewWarning); skew != mixed {
		t.Errorf("%s: after %s's etcd moved to %s, auto check warns about the version skew: %v, want %v:\n%s",
			scenario, n, image, skew, mixed, r.stdout)
	}
	return fmt.Sprintf("%s (%s) recreated in %v, 3 of 3 after %v more, skew warning %v",
		n, ver, recreated.Sub(start).Round(100*time.Millisecond), healthy.Sub(recreated).Round(100*time.Millisecond), mixed)
}

// imageVersion and setEnv, which EtcdRollingUpgrade relies on: the version
// comes from a vX.Y.Z tag only, and setEnv replaces the variable in the
// .env file and the compose environment, keeping the others in order. Runs
// without containers.
func TestEtcdUpgradeHelpers(t *testing.T) {
	for image, want := range map[string]string{
		"quay.io/coreos/etcd:v3.5.37":         "3.5.37",
		"quay.io/coreos/etcd:v3.5.21":         "3.5.21",
		"localhost:5000/etcd:v3.6.0":          "3.6.0",
		"quay.io/coreos/etcd:latest":          "",
		"quay.io/coreos/etcd@sha256:7457819f": "",
		"quay.io/coreos/etcd:v3.5.37-arm64":   "",
	} {
		if got := imageVersion(image); got != want {
			t.Errorf("imageVersion(%q) = %q, want %q", image, got, want)
		}
	}
	n := &node{e: &env{t: t}, envFile: filepath.Join(t.TempDir(), ".env"),
		envVars: []string{"PRIVATE_ADDR=10.0.0.1", "SYNHA_ETCD_IMAGE=quay.io/coreos/etcd:v3.5.37", "API_PORT=7480"}}
	n.setEnv("SYNHA_ETCD_IMAGE", "quay.io/coreos/etcd:v3.5.21")
	n.setEnv("SYNHA_ETCD_IMAGE", "quay.io/coreos/etcd:v3.5.37")
	want := "PRIVATE_ADDR=10.0.0.1\nAPI_PORT=7480\nSYNHA_ETCD_IMAGE=quay.io/coreos/etcd:v3.5.37\n"
	if b, err := os.ReadFile(n.envFile); err != nil || string(b) != want {
		t.Errorf(".env is %q (%v), want %q", b, err, want)
	}
	if got := strings.Join(n.envVars, "\n") + "\n"; got != want {
		t.Errorf("envVars %q, want %q", got, want)
	}
}

// Kinds of placeEvent: the lines of the serving node's placement (D43) that
// etcdUpgradePlacement reads.
const (
	placeLoss    = "loss"
	placeBacks   = "back-off"
	placeMoving  = "moving"
	placeMoved   = "moved"
	placeNoMove  = "move failed"
	placeLogComp = "component=etcd-placement"
)

// placeEvent is one placement line of an agent's log.
type placeEvent struct {
	at   time.Time
	kind string
	// A loss: member is the node whose member the agent kept leadership
	// on, now the member that leads instead, term the term it saw, since
	// the term at which the placement began, held how long it lasted, and
	// inARow the losses in a row with this one.
	member, now  string
	term, since  uint64
	held         time.Duration
	inARow       int
	until        string // a back-off: until when, as logged (RFC 3339)
	untilAt      time.Time
	from, to     string // a move: the nodes, from the members' names
	msg, rawLine string
}

func (e placeEvent) String() string {
	at := e.at.Local().Format("15:04:05.0")
	switch e.kind {
	case placeLoss:
		return fmt.Sprintf("%s %s's member lost it to %s at term %d (placed at term %d, held %v, %d in a row)", at, e.member,
			e.now, e.term, e.since, e.held, e.inARow)
	case placeBacks:
		return fmt.Sprintf("%s backs off until %s", at, e.until)
	default:
		return fmt.Sprintf("%s %s %s to %s", at, e.kind, e.from, e.to)
	}
}

// slogAttrs is the key=value pairs of a log line of slog's text handler,
// from its time= on; a quoted value is unquoted.
func slogAttrs(line string) map[string]string {
	i := strings.Index(line, "time=")
	if i < 0 {
		return nil
	}
	out := map[string]string{}
	rest := line[i:]
	for rest != "" {
		k, v, ok := strings.Cut(rest, "=")
		if !ok || k == "" || strings.ContainsAny(k, " \"") {
			break
		}
		if strings.HasPrefix(v, `"`) {
			q, err := strconv.QuotedPrefix(v)
			if err != nil {
				break
			}
			uq, _ := strconv.Unquote(q)
			out[k] = uq
			rest = strings.TrimLeft(v[len(q):], " ")
			continue
		}
		val, r, _ := strings.Cut(v, " ")
		out[k] = val
		rest = strings.TrimLeft(r, " ")
	}
	return out
}

// memberNode is the node in a member's name as the placement logs it, like
// "the standby's member (node-b)".
func memberNode(name string) string {
	if i := strings.LastIndex(name, "("); i >= 0 && strings.HasSuffix(name, ")") {
		return name[i+1 : len(name)-1]
	}
	return name
}

// parsePlacementLog is the placement's lines among an agent's log lines, in
// order.
func parsePlacementLog(lines []string) []placeEvent {
	var out []placeEvent
	for _, l := range lines {
		if !strings.Contains(l, placeLogComp) {
			continue
		}
		a := slogAttrs(l)
		at, err := time.Parse(time.RFC3339Nano, a["time"])
		if err != nil || a["component"] != "etcd-placement" {
			continue
		}
		e := placeEvent{at: at, msg: a["msg"], rawLine: l}
		switch {
		case strings.HasPrefix(e.msg, "etcd leadership left the member this node kept it on"):
			e.kind, e.member, e.now = placeLoss, a["member"], memberNode(a["now"])
			e.term, _ = strconv.ParseUint(a["term"], 10, 64)
			e.since, _ = strconv.ParseUint(a["since"], 10, 64)
			e.held, _ = time.ParseDuration(a["held"])
			e.inARow, _ = strconv.Atoi(a["in_a_row"])
		case strings.HasPrefix(e.msg, "etcd leadership placement backs off"):
			e.kind, e.until = placeBacks, a["until"]
			if e.untilAt, err = time.Parse(time.RFC3339, e.until); err != nil {
				continue
			}
		case e.msg == "moving etcd leadership":
			e.kind, e.from, e.to = placeMoving, memberNode(a["from"]), memberNode(a["to"])
		case e.msg == "etcd leadership moved":
			e.kind, e.from, e.to = placeMoved, memberNode(a["from"]), memberNode(a["to"])
		case e.msg == "could not move etcd leadership":
			e.kind, e.from, e.to = placeNoMove, memberNode(a["from"]), memberNode(a["to"])
		default:
			continue
		}
		out = append(out, e)
	}
	return out
}

// placeEventsSince is the events of kind at or after t.
func placeEventsSince(evs []placeEvent, t time.Time, kind string) []placeEvent {
	var out []placeEvent
	for _, e := range evs {
		if e.kind == kind && !e.at.Before(t) {
			out = append(out, e)
		}
	}
	return out
}

// activeBackoff is the last back-off logged that still runs at now, nil
// when none does.
func activeBackoff(evs []placeEvent, now time.Time) *placeEvent {
	var out *placeEvent
	for i := range evs {
		if evs[i].kind == placeBacks && now.Before(evs[i].untilAt) {
			out = &evs[i]
		}
	}
	return out
}

// lossBefore is the loss logged last at or before b, nil when none is.
func lossBefore(evs []placeEvent, b placeEvent) *placeEvent {
	var out *placeEvent
	for i := range evs {
		if evs[i].kind == placeLoss && !evs[i].at.After(b.at) {
			out = &evs[i]
		}
	}
	return out
}

// lastMoveTo is the last confirmed move to node's member, nil when none.
func lastMoveTo(moved []placeEvent, node string) *placeEvent {
	var out *placeEvent
	for i := range moved {
		if moved[i].to == node {
			out = &moved[i]
		}
	}
	return out
}

// placeStart is when a placement of a node's member began, as the log
// shows it: at a confirmed move of the agent's, or when a round found the
// member leading (after an election).
type placeStart struct {
	at    time.Time
	term  uint64 // the term at which it began, 0 when not logged
	moved bool
}

// placeStarts is the placements of node's member that the log shows: each
// loss gives one (it began held before the loss, at term since), and each
// confirmed move to the member one. A move within 2 s of a loss's start is
// the same placement. A placement found by a round that has not ended is
// not logged, nor is one whose member led again before the next round saw
// it lose.
func placeStarts(evs []placeEvent, node string) []placeStart {
	var out []placeStart
	moves := map[int]bool{}
	for _, e := range evs {
		if e.kind != placeLoss || e.member != node {
			continue
		}
		s := placeStart{at: e.at.Add(-e.held), term: e.since}
		for j, m := range evs {
			if m.kind == placeMoved && m.to == node && absDur(m.at.Sub(s.at)) <= 2*time.Second {
				s.moved, moves[j] = true, true
			}
		}
		out = append(out, s)
	}
	for j, m := range evs {
		if m.kind == placeMoved && m.to == node && !moves[j] {
			out = append(out, placeStart{at: m.at, moved: true})
		}
	}
	slices.SortFunc(out, func(a, b placeStart) int { return a.at.Compare(b.at) })
	return out
}

func absDur(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// placeStartsBetween is the placements that began in [from, to).
func placeStartsBetween(st []placeStart, from, to time.Time) []placeStart {
	var out []placeStart
	for _, s := range st {
		if !s.at.Before(from) && s.at.Before(to) {
			out = append(out, s)
		}
	}
	return out
}

// describePlaceStarts says how the placements began, for the report.
func describePlaceStarts(st []placeStart) string {
	var parts []string
	for _, s := range st {
		how := "a round found it leading after an election"
		if s.moved {
			how = "the agent moved leadership there"
		}
		term := ""
		if s.term > 0 {
			term = fmt.Sprintf(" (term %d)", s.term)
		}
		parts = append(parts, fmt.Sprintf("at about %s%s %s", s.at.Local().Format("15:04:05"), term, how))
	}
	return strings.Join(parts, "; ")
}

// describeLosses lists the losses for the report.
func describeLosses(losses []placeEvent) string {
	if len(losses) == 0 {
		return "none"
	}
	parts := make([]string, len(losses))
	for i, l := range losses {
		parts[i] = l.String()
	}
	return strings.Join(parts, "; ")
}

// leadershipLine is the line of `synha status` that says where etcd's
// leadership is (etcdLeaderLine in internal/cli/status.go), trimmed; "" when
// there is none.
func leadershipLine(stdout string) string {
	for _, l := range strings.Split(stdout, "\n") {
		if i := strings.Index(l, "leadership: "); i >= 0 {
			return strings.TrimSpace(l[i:])
		}
	}
	return ""
}

// etcdUpgradePlacement's reading of the serving node's placement lines,
// without containers: the lines of d45-auto2, where a round found the
// standby's member leading between its recreates and the agent backed off,
// and of d44-auto, where none did and the agent moved leadership back.
func TestEtcdUpgradePlacementLog(t *testing.T) {
	ts := func(s string) time.Time {
		t.Helper()
		v, err := time.Parse(time.RFC3339Nano, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	backedOff := []string{
		`time=2026-12-20T22:53:38.012Z level=INFO msg="moving etcd leadership" node=node-a component=etcd-placement from="the witness's member (node-w)" to="the standby's member (node-b)" term=23 why="the standby's member (node-b) is healthy and caught up" past_expiry=false`,
		`2026-12-20T17:53:38.515578582-05:00 time=2026-12-20T22:53:38.515Z level=INFO msg="etcd leadership moved" node=node-a component=etcd-placement from="the witness's member (node-w)" to="the standby's member (node-b)" took=503ms past_expiry=false`,
		`time=2026-12-20T22:53:50.000Z level=INFO msg="reads of the coordination store" node=node-a component=store`,
		`time=2026-12-20T22:54:08.004Z level=WARN msg="etcd leadership left the member this node kept it on, without a move of this node's" node=node-a component=etcd-placement member=node-b now="the witness's member (node-w)" term=26 since=24 held=29s in_a_row=1`,
		`time=2026-12-20T22:54:28.007Z level=WARN msg="etcd leadership left the member this node kept it on, without a move of this node's" node=node-a component=etcd-placement member=node-b now="this node's member (node-a)" term=28 since=27 held=10s in_a_row=2`,
		`time=2026-12-20T22:54:28.008Z level=WARN msg="etcd leadership placement backs off: the member it keeps leadership on lost it twice in a row" node=node-a component=etcd-placement until=2026-12-20T23:04:28Z`,
		`time=2026-12-20T22:54:38.015Z level=WARN msg="etcd leadership left the member this node kept it on, without a move of this node's" node=node-a component=etcd-placement member=node-a now="the witness's member (node-w)" term=29 since=28 held=10s in_a_row=1`,
		`component=etcd-placement but no time`,
		`time=2026-12-20T22:54:40.000Z level=INFO msg="etcd leadership moved" node=node-a component=etcd-placement-test from="x (node-w)" to="y (node-b)"`,
		``,
	}
	evs := parsePlacementLog(backedOff)
	var kinds []string
	for _, e := range evs {
		kinds = append(kinds, e.kind)
	}
	if got, want := strings.Join(kinds, ","), "moving,moved,loss,loss,back-off,loss"; got != want {
		t.Fatalf("kinds %s, want %s", got, want)
	}
	if e := evs[1]; e.from != "node-w" || e.to != "node-b" || !e.at.Equal(ts("2026-12-20T22:53:38.515Z")) {
		t.Errorf("move %+v", e)
	}
	if e := evs[3]; e.member != "node-b" || e.now != "node-a" || e.term != 28 || e.since != 27 || e.held != 10*time.Second ||
		e.inARow != 2 {
		t.Errorf("second loss %+v", e)
	}
	b := activeBackoff(evs, ts("2026-12-20T22:55:00Z"))
	if b == nil || b.until != "2026-12-20T23:04:28Z" || b.untilAt.Sub(b.at) < placeBackoff-time.Second {
		t.Fatalf("back-off %v", b)
	}
	if b := activeBackoff(evs, ts("2026-12-20T23:04:28Z")); b != nil {
		t.Errorf("back-off still runs at its end: %v", b)
	}
	if l := lossBefore(evs, *b); l == nil || l.inARow != placeLossLimit || l.member != "node-b" {
		t.Errorf("loss before the back-off %v", l)
	}
	starts := placeStarts(evs, "node-b")
	if len(starts) != 2 || !starts[0].moved || starts[0].term != 24 || starts[1].moved || starts[1].term != 27 ||
		!starts[1].at.Equal(ts("2026-12-20T22:54:18.007Z")) {
		t.Fatalf("starts %+v", starts)
	}
	between := placeStartsBetween(starts, ts("2026-12-20T22:54:00.091Z"), ts("2026-12-20T22:54:28.153Z"))
	if got := describePlaceStarts(between); len(between) != 1 ||
		!strings.HasSuffix(got, " (term 27) a round found it leading after an election") {
		t.Errorf("between the recreates: %q", got)
	}
	if got := describePlaceStarts(starts[:1]); !strings.HasSuffix(got, " (term 24) the agent moved leadership there") {
		t.Errorf("a moved placement: %q", got)
	}
	if got := describeLosses(placeEventsSince(evs, ts("2026-12-20T22:54:10Z"), placeLoss)); strings.Count(got, "lost it to") != 2 ||
		!strings.Contains(got, "node-b's member lost it to node-a at term 28 (placed at term 27, held 10s, 2 in a row)") {
		t.Errorf("losses %q", got)
	}

	movedBack := []string{
		`time=2026-12-20T14:25:31.228Z level=INFO msg="moving etcd leadership" node=node-a component=etcd-placement from="the witness's member (node-w)" to="the standby's member (node-b)" term=24 why="the standby's member (node-b) is healthy and caught up" past_expiry=false`,
		`time=2026-12-20T14:25:31.732Z level=INFO msg="etcd leadership moved" node=node-a component=etcd-placement from="the witness's member (node-w)" to="the standby's member (node-b)" took=503ms past_expiry=false`,
		`time=2026-12-20T14:25:51.231Z level=WARN msg="etcd leadership left the member this node kept it on, without a move of this node's" node=node-a component=etcd-placement member=node-b now="this node's member (node-a)" term=26 since=25 held=19s in_a_row=1`,
		`time=2026-12-20T14:26:41.231Z level=INFO msg="moving etcd leadership" node=node-a component=etcd-placement from="the witness's member (node-w)" to="the standby's member (node-b)" term=30 why="the standby's member (node-b) is healthy and caught up" past_expiry=false`,
		`time=2026-12-20T14:26:41.735Z level=INFO msg="etcd leadership moved" node=node-a component=etcd-placement from="the witness's member (node-w)" to="the standby's member (node-b)" took=503ms past_expiry=false`,
		`time=2026-12-20T14:26:50.000Z level=WARN msg="could not move etcd leadership" node=node-a component=etcd-placement from="the witness's member (node-w)" to="the standby's member (node-b)" took=6s error="context deadline exceeded" after="afterwards no leader is known" past_expiry=false`,
	}
	evs = parsePlacementLog(movedBack)
	if len(evs) != 6 || evs[5].kind != placeNoMove || activeBackoff(evs, ts("2026-12-20T14:27:00Z")) != nil {
		t.Fatalf("events %v", evs)
	}
	starts = placeStarts(evs, "node-b")
	if len(starts) != 2 || !starts[0].moved || starts[0].term != 25 || !starts[1].moved || starts[1].term != 0 ||
		!starts[1].at.Equal(ts("2026-12-20T14:26:41.735Z")) {
		t.Fatalf("starts %+v", starts)
	}
	if between := placeStartsBetween(starts, ts("2026-12-20T14:25:44.572Z"), ts("2026-12-20T14:26:17.588Z")); len(between) != 0 {
		t.Errorf("between the recreates: %+v", between)
	}
	if m := lastMoveTo(placeEventsSince(evs, ts("2026-12-20T14:25:40Z"), placeMoved), "node-b"); m == nil ||
		!m.at.Equal(ts("2026-12-20T14:26:41.735Z")) {
		t.Errorf("last move %v", m)
	}
	if m := lastMoveTo(evs, "node-a"); m != nil {
		t.Errorf("a move to node-a: %v", m)
	}
	// A move to another member when a placement began does not make it
	// the agent's.
	evs = parsePlacementLog([]string{
		`time=2026-12-20T14:30:00.500Z level=INFO msg="etcd leadership moved" node=node-a component=etcd-placement from="the witness's member (node-w)" to="this node's member (node-a)" took=503ms`,
		`time=2026-12-20T14:30:10.000Z level=WARN msg="etcd leadership left the member this node kept it on, without a move of this node's" node=node-a component=etcd-placement member=node-b now="this node's member (node-a)" term=40 since=39 held=10s in_a_row=1`,
	})
	if starts := placeStarts(evs, "node-b"); len(starts) != 1 || starts[0].moved {
		t.Errorf("starts %+v", starts)
	}

	a := slogAttrs(`2026-12-20T17:00:00-05:00 time=2026-12-20T22:00:00Z level=WARN msg="a \"quoted\" word = here" k=v n="x (y)" empty="" last=1`)
	if a["msg"] != `a "quoted" word = here` || a["k"] != "v" || a["n"] != "x (y)" || a["empty"] != "" || a["last"] != "1" ||
		a["time"] != "2026-12-20T22:00:00Z" {
		t.Errorf("attrs %q", a)
	}
	if a := slogAttrs("no attributes here"); a != nil {
		t.Errorf("attrs of a line without time= %q", a)
	}
	stdout := "Node       node-a  leader  epoch 14  healthy\n" +
		"etcd       3 of 3 members\n" +
		"           node-w https://site-w.e2e:2379: healthy, etcd leader, version 3.5.37\n" +
		"           leadership: node-w's member (term 29); kept on the standby node's member; backing off: leadership left the " +
		"member it was kept on 2 times in a row; moving again after 2026-12-20T23:04:28Z\n"
	if got := leadershipLine(stdout); !strings.HasPrefix(got, "leadership: node-w's member (term 29); kept on the standby") ||
		!strings.HasSuffix(got, "moving again after 2026-12-20T23:04:28Z") {
		t.Errorf("leadership line %q", got)
	}
	if got := leadershipLine("Node node-a\n"); got != "" {
		t.Errorf("leadership line without one: %q", got)
	}
}
