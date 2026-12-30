//go:build e2e

package e2e

// Degraded and repair scenarios of automatic mode (chaos-harness design D11,
// tasks 5.18 to 5.24). TestE2EAutoDegraded brings up its own three-site
// cluster, as TestE2EAutoFailover does, and then puts it into states that are
// not clean crashes: a member that comes back without its data, a replica that
// can no longer catch up, a coordination store that is full, a whole site that
// freezes and thaws, a slow and lossy link, the loss of every etcd member's
// data, a slow disk on the leader, and a hung engine or a stalled agent disk
// together with a frozen Patroni (auto_throttle_e2e_test.go). Each scenario injects the fault with container-level tools, checks
// what `synha status` and `synha auto check` report while the cluster is
// degraded, runs the repair the runbook (docs/auto-runbooks.md) gives, and
// ends with the cluster in full health: three etcd members tolerating one
// failure, a leader that serves, a streaming standby, messages and files that
// flow. The invariant monitor runs for the whole time; only FrozenWholeNode
// declares an expected window, for the documented limit of a whole node that
// is frozen past the lock's ttl (auto-mode-failover design D21).
//
// The suite uses test-only settings so that the faults can be reached in
// minutes: replication.max_slot_wal_keep_size 32MB with wal_keep_size 64MB,
// and an etcd quota of 16 MiB (ETCD_QUOTA_BACKEND_BYTES appended to each
// member's etcd.env before its container is created).
//
// SYNHA_E2E_SCENARIOS, a comma-separated list of scenario names, runs only
// those (after BringUp), in the suite's order. Two run only when the list
// names them, after every other scenario: TimelineRollingUpgrade
// (auto_timeline_e2e_test.go), in a run started on a Patroni image without
// the timeline hook, and TimelineCollision, the double promotion that found
// design D45 (auto_timeline_lab_e2e_test.go), which gives the whole run a
// lock ttl of 60s: with the suite's 30s, the agent's database watchdog can
// kill the old leader's second promotion during the loss of quorum, which
// makes another variant (SlowLink's). TimelineStaleReplicaPromotes and
// TimelineGapRefused, regular scenarios, require D49's refusals and
// `synha promote --yes` at the suite's ttl; TimelineStandoff requires the
// agent's failover of D53 to end a leaderless cluster within 3 minutes.

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
)

// degradedQuota is the etcd backend quota of this suite (etcd's default is
// 2 GiB), small enough to fill in seconds.
const degradedQuota = 16 << 20

func TestE2EAutoDegraded(t *testing.T) {
	e := newAutoEnv(t)
	// Small WAL retention, so that ReplicaTooFarBehind and
	// ReplicaStuckStarting can outrun it with about 226 MB of WAL. Not
	// smaller: a rewind needs the WAL from the last common checkpoint's redo
	// point, which can lie a spread checkpoint before the divergence, and
	// pg_rewind keeps the rewound node's own copy only from the checkpoint
	// record on. With 16MB, a double promotion in SlowLink once left node-a
	// rewound but unable to start: the segment was gone on both nodes.
	e.clusterConfig = map[string]any{
		"replication.max_slot_wal_keep_size":    "32MB",
		"auto.patroni.parameters.wal_keep_size": "64MB",
	}
	if scenarioNamed("TimelineCollision") {
		// The old leader's lock has to outlive the lab's loss of quorum
		// (about 25 s from its last renewal to Patroni's demote).
		e.clusterConfig["auto.patroni.ttl"] = timelineLabTTL.String()
	}
	// EngineStallOnLeader stalls an agent's engine socket: the data nodes'
	// agents reach their engine through a proxy for the whole run (made
	// with the suite's t, so that it outlives each scenario).
	for _, n := range []*node{e.a, e.b} {
		n.engineProxy = startStallProxy(t, n.name, n.h.socket)
	}
	c := &autoCluster{e: e, a: e.a, b: e.b, w: e.w, excused: map[string]string{}}
	c.beforeEtcd = c.applyEtcdQuota
	// Every I/O limit on the host before any scenario throttles anything
	// (auto_throttle_e2e_test.go): the end of the run must find no other.
	c.ioBaseline = scanIOMax()
	if len(c.ioBaseline) > 0 {
		t.Logf("io.max limits on the host before the run (not the suite's): %v", c.ioBaseline)
	}
	defer func() {
		c.wl.stop()
		for _, line := range c.summary {
			t.Log("SUMMARY " + line)
		}
		if c.wl != nil {
			for _, n := range c.wl.notes {
				t.Log("workload note: " + n)
			}
		}
	}()
	// Runs first (deferred last), also after a failed scenario, before the
	// containers are removed: no throttle of the suite outlives it.
	defer func() {
		if len(c.throttles) > 0 {
			c.liftThrottles()
			c.assertNoThrottle("end of run")
		}
	}()
	scenarios := []struct {
		name string
		run  func()
	}{
		{"BringUp", c.degradedBringUp},
		{"EtcdMemberLosesData", c.etcdMemberLosesData},
		{"ReplicaTooFarBehind", c.replicaTooFarBehind},
		{"EtcdNoSpace", c.etcdNoSpace},
		{"FrozenWholeNode", c.frozenWholeNode},
		{"FrozenStaleLock", c.frozenStaleLock},
		{"SlowLink", c.slowLink},
		{"EngineStallOnLeader", c.engineStallOnLeader},
		{"CertExpiry", c.certExpiry},
		{"EtcdLeaderRestart", c.etcdLeaderRestart},
		{"ExpiredEtcdLeader", c.expiredEtcdLeader},
		{"WholeEtcdLost", c.wholeEtcdLost},
		// Unique timeline numbers (D45, auto_timeline_e2e_test.go).
		{"TimelineSkip", c.timelineSkip},
		{"TimelinePlaceholderStart", c.timelinePlaceholderStart},
		{"TimelineReseed", c.timelineReseed},
		{"LeaderDiskFullStaysUp", c.leaderDiskFullStaysUp},
		{"LeaderDiskFullCrashes", c.leaderDiskFullCrashes},
		{"SlowDiskOnLeader", c.slowDiskOnLeader},
		{"EngineStallWithPatroniFrozen", c.engineStallWithPatroniFrozen},
		{"AgentDiskStallWithPatroniFrozen", c.agentDiskStallWithPatroniFrozen},
		// It waits out the agent's bound of two minutes and rebuilds the
		// standby.
		{"ReplicaStuckStarting", c.replicaStuckStarting},
		// A walreceiver that connects for good (D45,
		// auto_walrcv_e2e_test.go). Last, so that a failure here stops no
		// older scenario.
		{"HungWalReceiver", c.hungWalReceiver},
		{"TimelineStaleReplicaPromotes", c.timelineStaleReplicaPromotes},
		// The gap case of D49, which only the pre_promote hook refuses.
		{"TimelineGapRefused", c.timelineGapRefused},
		// The WAL position standoff (D53), which the agent of the node on
		// the newest timeline ends.
		{"TimelineStandoff", c.timelineStandoff},
	}
	// Only when named: TimelineRollingUpgrade needs a run started on a
	// Patroni image without the timeline hook, and TimelineCollision a lock
	// ttl of 60s.
	if scenarioNamed("TimelineRollingUpgrade") {
		scenarios = append(scenarios, struct {
			name string
			run  func()
		}{"TimelineRollingUpgrade", c.timelineRollingUpgrade})
	}
	if scenarioNamed("TimelineCollision") {
		scenarios = append(scenarios, struct {
			name string
			run  func()
		}{"TimelineCollision", c.timelineCollision})
	}
	selected := scenarioSelector()
	c.execsReported = true
	for _, s := range scenarios {
		if !selected(s.name) {
			c.reportf("%s: not selected (SYNHA_E2E_SCENARIOS)", s.name)
			continue
		}
		ok := t.Run(s.name, func(t *testing.T) {
			restore := e.use(t)
			defer restore()
			e.mon.note("scenario %s begins", s.name)
			start := time.Now()
			// Also after a failure: the agents' execs into Postgres.
			defer func() { c.reportExecs(s.name, start, time.Now()) }()
			s.run()
			e.mon.check(t, s.name)
			c.reportf("%s passed in %v", s.name, time.Since(start).Round(time.Second))
		})
		if !ok {
			c.reportf("%s FAILED; the later scenarios start from its end state and are not run", s.name)
			t.Fatalf("scenario %s failed; the later scenarios start from its end state and are not run", s.name)
		}
	}
	e.mon.check(t, "end of run")
}

// degradedBringUp is the suite's bring-up, plus a check that every etcd
// member runs with the suite's quota.
func (c *autoCluster) degradedBringUp() {
	c.bringUp()
	for _, n := range c.e.nodes() {
		if q := n.containerEnv(svcEtcd, "ETCD_QUOTA_BACKEND_BYTES"); q != strconv.Itoa(degradedQuota) {
			c.t().Fatalf("%s: etcd runs with ETCD_QUOTA_BACKEND_BYTES=%q, want %d: the env_file override did not apply", n, q, degradedQuota)
		}
	}
	c.reportf("BringUp: every etcd member runs with a quota of %d bytes; max_slot_wal_keep_size 32MB, wal_keep_size 64MB", degradedQuota)
}

// --- helpers ----------------------------------------------------------------------

// applyEtcdQuota appends the suite's quota to the node's etcd.env, unless its
// last line already sets it: the variable's last value wins. synha renders
// etcd.env again when it seals the member's state and on `member rejoin` and
// `auto render`, which drops the line, so it is applied before every creation
// of an etcd container.
func (c *autoCluster) applyEtcdQuota(n *node) {
	line := fmt.Sprintf("ETCD_QUOTA_BACKEND_BYTES=%d", degradedQuota)
	n.cliExecMust(svcAgent, "sh", "-c", fmt.Sprintf("tail -n 1 /etc/synha/auto/etcd.env | grep -qx '%s' || echo '%s' >> /etc/synha/auto/etcd.env", line, line))
}

// containerEnv returns the last value of an environment variable of one of
// the node's containers, as the engine created it.
func (n *node) containerEnv(svc, key string) string {
	n.e.t.Helper()
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", "{{range .Config.Env}}{{println .}}{{end}}", n.container(svc))
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: environment of %s: %v\n%s", n, svc, err, r)
	}
	val := ""
	for _, l := range strings.Split(r.stdout, "\n") {
		if k, v, ok := strings.Cut(strings.TrimSpace(l), "="); ok && k == key {
			val = v
		}
	}
	return val
}

// volumeOf returns the name of the volume mounted at dest in one of the
// node's containers.
func (n *node) volumeOf(svc, dest string) string {
	n.e.t.Helper()
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", `{{range .Mounts}}{{if eq .Destination "`+dest+`"}}{{.Name}}{{end}}{{end}}`, n.container(svc))
	v := strings.TrimSpace(r.stdout)
	if err != nil || r.code != 0 || v == "" {
		n.e.t.Fatalf("%s: the volume at %s in %s: %v\n%s", n, dest, svc, err, r)
	}
	return v
}

// engineRm removes one of the node's containers through the engine
// (`engine rm -f`, as the runbooks give it: podman-compose has no rm).
func (n *node) engineRm(svc string) {
	n.cliMust(context.Background(), "rm", "-f", n.container(svc))
}

// recreateLinked is `compose up -d --force-recreate svc` with the new
// container attached to the link before it starts, as upLinked does.
func (n *node) recreateLinked(svc string) {
	n.composeMust("up", "--no-start", "--force-recreate", svc)
	n.attachSite(svc)
	n.composeMust("up", "-d", svc)
}

// etcdMember is one entry of `etcdctl member list -w json`.
type etcdMember struct {
	ID       uint64   `json:"ID"`
	Name     string   `json:"name"`
	PeerURLs []string `json:"peerURLs"`
}

// etcdMembers lists the etcd members, asking through via's etcd container.
func (c *autoCluster) etcdMembers(via *node) []etcdMember {
	var ms []etcdMember
	c.e.waitFor(time.Minute, "the etcd member list through "+via.id, func() (bool, string) {
		out, err := c.e.etcdctlOn(via, "member", "list", "-w", "json")
		if err != nil {
			return false, err.Error()
		}
		var ml struct {
			Members []etcdMember `json:"members"`
		}
		if err := json.Unmarshal([]byte(out), &ml); err != nil {
			return false, err.Error() + ": " + out
		}
		ms = ml.Members
		return true, ""
	})
	return ms
}

func memberID(ms []etcdMember, name string) (uint64, bool) {
	for _, m := range ms {
		if m.Name == name {
			return m.ID, true
		}
	}
	return 0, false
}

// etcdStateOf reads the node's etcd-state.yaml from its configuration
// directory.
func (c *autoCluster) etcdStateOf(n *node) auto.EtcdState {
	st, err := auto.LoadEtcdState(filepath.Join(n.dir, "config", "auto"))
	if err != nil {
		c.t().Fatalf("%s: %v", n, err)
	}
	return st
}

// checkRows returns the FAIL and warn rows of `synha auto check` output,
// with their spacing collapsed.
func checkRows(out string) []string {
	var rows []string
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, "  FAIL  ") || strings.Contains(l, "  warn  ") {
			rows = append(rows, strings.Join(strings.Fields(l), " "))
		}
	}
	return rows
}

// etcdMemberDownReported is whether a node's `synha status` and `synha auto
// check` show n's etcd member down and the quorum unable to lose another
// (what etcdMemberLosesData asserts).
func etcdMemberDownReported(status, check cmdResult, n *node) bool {
	return status.code == 0 && strings.Contains(status.stdout, "tolerates no further failure") && strings.Contains(status.stdout, n.id) &&
		check.code == 0 && regexp.MustCompile(`etcd `+regexp.QuoteMeta(n.member)+`:\d+\s+warn\s+not reachable`).MatchString(check.stdout) &&
		regexp.MustCompile(`etcd quorum\s+warn\s+2 of 3 members; the cluster cannot lose another member`).MatchString(check.stdout)
}

// degradedReport runs `synha status` and `synha auto check` (with args) on n,
// reports what they say, and returns both results and the status report.
func (c *autoCluster) degradedReport(scenario string, n *node, args ...string) (status, check cmdResult, rep agent.StatusReport) {
	status = n.synhaLog(true, "status")
	check = n.synha(append([]string{"auto", "check"}, args...)...)
	rep, _, _ = n.status()
	var warns []string
	for _, w := range rep.Warnings {
		warns = append(warns, w.Message)
	}
	c.reportf("%s: %s reports: `synha status` exits %d, problems [%s], warnings [%s]; `synha auto check %s` exits %d, rows [%s]",
		scenario, n, status.code, strings.Join(rep.Problems, " | "), strings.Join(warns, " | "),
		strings.Join(args, " "), check.code, strings.Join(checkRows(check.stdout), " | "))
	return status, check, rep
}

// assertFullHealth waits until the cluster is back to full health and checks
// that messages and files flow: the leader serves at c.epoch, the standby
// streams, every node sees 3 of 3 etcd members that tolerate one failure, and
// `synha auto check` passes on all three.
func (c *autoCluster) assertFullHealth(scenario string) {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	ld.waitAutoLeader(3*time.Minute, c.epoch)
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	for _, n := range c.e.nodes() {
		r := n.waitQuorum(2*time.Minute, 3)
		if q := quorumOf(r); !q.HasQuorum || q.Tolerates != 1 {
			t.Fatalf("%s: quorum %+v, want 3 healthy members tolerating 1 failure", n, q)
		}
		n.waitAutoCheck(2*time.Minute, nil, "3 of 3 members; can lose 1 more")
	}
	ld.waitStatus(time.Minute, sb.id+" listed as a streaming replica", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.Patroni == nil {
			return false, "no Patroni view"
		}
		for _, m := range r.Auto.Patroni.Members {
			if m.Name == sb.id && isReplica(m.Role) && m.State == "streaming" {
				return true, ""
			}
		}
		return false, "not listed as a streaming replica"
	})
	c.assertLeaderEndpoints()
	c.wl.waitAcked(2*time.Minute, time.Now(), 10, scenario+": messages flow through "+ld.id)
	item := c.uploadMedia()
	c.waitMediaOn(sb, item)
	c.verifyServes(ld, scenario, nil)
	c.reportf("%s: full health: %s leads at epoch %d, %s streams, 3 of 3 etcd members tolerating 1 failure, "+
		"`auto check` passes on all three, messages and files flow", scenario, ld, c.epoch, sb)
}

// waitAnyLeader waits until one data node serves, makes it c.leader with its
// epoch, and returns it.
func (c *autoCluster) waitAnyLeader(timeout time.Duration) *node {
	var leader *node
	c.e.waitFor(timeout, "a serving leader", func() (bool, string) {
		var detail []string
		for _, n := range c.e.dataNodes() {
			r, _, err := n.status()
			if err != nil {
				detail = append(detail, n.id+": "+err.Error())
				continue
			}
			if r.Node.Role == "leader" && r.Healthy && r.Node.Synapse.Healthy && r.Node.Traffic.Announced {
				leader = n
				return true, ""
			}
			detail = append(detail, fmt.Sprintf("%s: %s, problems %s", n.id, r.Node.Role, strings.Join(r.Problems, "; ")))
		}
		return false, strings.Join(detail, " | ")
	})
	st := leader.waitAutoLeader(time.Minute, 0)
	c.leader, c.epoch = leader, st.Node.Epoch
	return leader
}

// noServingChange fails the scenario if the leader's Synapse stopped or
// started, or the standby's Synapse started, since t, or the epoch moved. It
// reports whether nothing changed.
func (c *autoCluster) noServingChange(scenario string, since time.Time, epoch uint64) bool {
	t := c.t()
	ok := true
	ld, sb := c.leader, c.leader.peer
	if s := c.e.mon.synapseStopsSince(ld, since); len(s) > 0 {
		ok = false
		t.Errorf("%s: Synapse on the leader %s stopped at %s", scenario, ld, c.e.mon.rel(s[0]))
	}
	if s := c.e.mon.synapseStartsSince(ld, since); len(s) > 0 {
		ok = false
		t.Errorf("%s: Synapse on the leader %s started at %s", scenario, ld, c.e.mon.rel(s[0]))
	}
	if s := c.e.mon.synapseStartsSince(sb, since); len(s) > 0 {
		ok = false
		t.Errorf("%s: Synapse on the standby %s started at %s", scenario, sb, c.e.mon.rel(s[0]))
	}
	if b, _ := c.e.mon.writableSince(sb, since); len(b) > 0 {
		ok = false
		t.Errorf("%s: the standby %s's Postgres became writable at %s", scenario, sb, c.e.mon.rel(b[0]))
	}
	if r := ld.mustStatus(); r.Node.Epoch != epoch {
		ok = false
		t.Errorf("%s: the epoch moved from %d to %d", scenario, epoch, r.Node.Epoch)
	}
	return ok
}

// psqlOn runs SQL in a database of the node's Postgres through the CLI, with
// a timeout for long statements.
func (n *node) psqlOn(timeout time.Duration, db, sql string) (cmdResult, error) {
	return n.cliExec(timeout, svcPostgres, "psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-U", "synapse", "-d", db, "-c", sql)
}

func (n *node) psqlMust(timeout time.Duration, db, sql string) string {
	n.e.t.Helper()
	r, err := n.psqlOn(timeout, db, sql)
	n.e.logf("%s: psql %s: %s", n, db, r)
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: psql %q failed: %v\n%s", n, sql, err, r)
	}
	return strings.TrimSpace(r.stdout)
}

// --- an etcd member loses its data (D11.1) ----------------------------------------

// etcdMemberLosesData wipes the standby's etcd volume while its member leads
// etcd, repairs it, then does the same to the witness's member. The leader
// keeps serving at the same epoch throughout.
func (c *autoCluster) etcdMemberLosesData() {
	stopConmon := c.watchConmon("EtcdMemberLosesData")
	defer stopConmon()
	t0, epoch := time.Now(), c.epoch
	c.wl.waitAcked(time.Minute, t0, 10, "the workload runs before the fault")
	sb := c.leader.peer
	c.wipeEtcdMember("EtcdMemberLosesData/standby", sb, true)
	c.wipeEtcdMember("EtcdMemberLosesData/witness", c.w, false)

	ok, failed := c.wl.window(t0, time.Time{})
	if len(failed) > 0 {
		c.t().Errorf("the workload failed while etcd members were repaired (%d succeeded):\n%s", ok, describeSends(failed, 20))
	}
	c.noServingChange("EtcdMemberLosesData", t0, epoch)
	c.reportf("EtcdMemberLosesData: %s served at epoch %d through both repairs; %d sends, %d failed", c.leader, epoch, ok, len(failed))

	// The agents seal the repaired members' state again in their next
	// housekeeping round, which runs every five minutes.
	for _, n := range []*node{sb, c.w} {
		cfg := n.autoConfig()
		since := time.Now()
		c.e.waitFor(6*time.Minute, n.id+": etcd-state.yaml sealed again", func() (bool, string) {
			st := c.etcdStateOf(n)
			return auto.EtcdStateSealed(cfg, st), fmt.Sprintf("state %s, initial cluster %s", st.ClusterState, st.InitialCluster)
		})
		st := c.etcdStateOf(n)
		c.reportf("EtcdMemberLosesData: %s's etcd-state.yaml is sealed again (data directory %s, generation %d), %v after the check began",
			n, st.DataDir, st.Generation, time.Since(since).Round(time.Second))
	}
	c.assertFullHealth("EtcdMemberLosesData")
}

// wipeEtcdMember removes n's etcd container and volume and creates it again
// (D11.1's fault), checks that the member refuses to start and what the
// cluster reports, and repairs it with `member replace` and `member rejoin`.
func (c *autoCluster) wipeEtcdMember(scenario string, n *node, lead bool) {
	t := c.t()
	ld := c.leader
	// The repair's membership changes run without a move of etcd's
	// leadership in between (D43).
	defer c.holdPlacement(scenario)()
	if lead {
		c.e.moveEtcdLeader(n)
	}
	before := c.etcdMembers(ld)
	oldID, ok := memberID(before, n.id)
	if !ok {
		t.Fatalf("%s: %s is not in the etcd member list: %+v", scenario, n, before)
	}
	gen := c.etcdStateOf(n).Generation
	vol := n.volumeOf(svcEtcd, auto.EtcdDataDir)

	t0 := time.Now()
	c.e.mon.note("%s: %s's etcd loses its data (volume %s, member %x, etcd leader: %v)", scenario, n, vol, oldID, lead)
	n.composeMust("stop", svcEtcd)
	n.engineRm(svcEtcd)
	n.cliMust(context.Background(), "volume", "rm", vol)
	c.etcdUp(n)

	// The member refuses to start: it never answers, and its container
	// exits or restarts.
	var refusal string
	c.e.waitFor(2*time.Minute, n.id+"'s etcd refuses to start", func() (bool, string) {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := n.cli(ctx, "logs", "--tail", "40", n.container(svcEtcd))
		cancel()
		for _, l := range strings.Split(r.output(), "\n") {
			if strings.Contains(l, `"level":"fatal"`) || strings.Contains(l, "cannot fetch cluster info") ||
				strings.Contains(l, "could not retrieve cluster information") {
				refusal = l
				return true, ""
			}
		}
		return false, lastLines(r.output(), 3)
	})
	c.reportf("%s: %s's etcd refuses to start without its data: %s", scenario, n, truncate(refusal, 400))

	// What the cluster reports, seen from the leader and from n.
	ld.waitStatus(time.Minute, "2 of 3 etcd members and the warning", func(r agent.StatusReport) (bool, string) {
		q := quorumOf(r)
		return q.HasQuorum && q.Healthy == 2 && q.Tolerates == 0 && hasWarning(r, "tolerates no further failure"), fmt.Sprintf("quorum %+v", q)
	})
	for _, o := range append([]*node{ld}, n) {
		status, check, rep := c.degradedReport(scenario, o)
		// One sample can be a stall of the runner's name resolution, not what
		// the product reports (run 51493801941: the witness's own `synha
		// status` could not resolve site-b.e2e or reach site-a.e2e and said
		// "0 of 3 members healthy", while node-a, 22 s earlier, said 2 of 3).
		// A report that is wrong is looked at again up to three more times,
		// 10 s apart; the last one is the one asserted.
		for try := 0; try < 3 && !etcdMemberDownReported(status, check, n); try++ {
			c.reportf("%s: the report on %s does not show %s's member down yet (try %d): status exit %d, check exit %d; looking again", scenario, o, n, try+1, status.code, check.code)
			time.Sleep(10 * time.Second)
			status, check, rep = c.degradedReport(scenario, o)
		}
		if status.code != 0 || !strings.Contains(status.stdout, "tolerates no further failure") || !strings.Contains(status.stdout, n.id) {
			t.Errorf("%s: `synha status` on %s does not warn that %s's member is down and nothing more may fail:\n%s", scenario, o, n, status)
		}
		// The cluster works: an unreachable member and the lost tolerance
		// are warnings, and the check passes.
		if check.code != 0 || !regexp.MustCompile(`etcd `+regexp.QuoteMeta(n.member)+`:\d+\s+warn\s+not reachable`).MatchString(check.stdout) ||
			!regexp.MustCompile(`etcd quorum\s+warn\s+2 of 3 members; the cluster cannot lose another member`).MatchString(check.stdout) {
			t.Errorf("%s: `synha auto check` on %s does not say that %s's member is unreachable and quorum cannot lose another:\n%s", scenario, o, n, check)
		}
		if strings.Contains(check.stdout, "members report different clusters") {
			t.Errorf("%s: `synha auto check` on %s reports two etcd clusters:\n%s", scenario, o, check)
		}
		if o == ld && (!rep.Healthy || rep.Node.Role != "leader" || !rep.Node.Synapse.Healthy) {
			t.Errorf("%s: the leader %s does not serve: %s", scenario, ld, describe(rep))
		}
	}
	// The wiped member never forms a cluster of its own: its endpoint does not
	// answer at any point while it is broken, and the others keep one cluster
	// ID.
	for range 5 {
		r, err := ld.cliExec(time.Minute, svcEtcd, "etcdctl", fmt.Sprintf("--endpoints=https://%s:%d", n.member, c.e.etcdClientPort),
			"--cacert=/etc/synha-etcd/ca.crt", "--cert=/etc/synha-etcd/node.crt", "--key=/etc/synha-etcd/node.key",
			"--command-timeout=3s", "--dial-timeout=2s", "endpoint", "status", "-w", "json")
		if err == nil && r.code == 0 {
			t.Fatalf("%s: %s's etcd answers without its data, as a cluster of its own: %s", scenario, n, r)
		}
		time.Sleep(2 * time.Second)
	}

	// The repair, as the runbook gives it, in one run. etcd's strict
	// reconfiguration check can refuse the add after the remove (HTTP 503
	// "etcdserver: unhealthy cluster") on the member that takes it, until that
	// member's own connections to the others have lasted 5 s; the refusal
	// proposes nothing (CI of PR 19: node-a refused every add for two minutes
	// while the witness would have accepted). The command now moves the add to
	// the next member that answers at once, and asks them in turn for up to a
	// minute (D55), so no rerun is left for the test to make: the command's
	// remaining failures are a minute of refusals from every member, which
	// D55 calls something to look at rather than wait out, and an add of
	// unknown outcome, which against a healthy cluster is a fault for CI to
	// show (the operator's rerun for it is unit-tested in internal/cli).
	r := ld.synha("auto", "member", "replace", n.id)
	if r.code != 0 || !containsAll(r.stdout, "Removed "+n.id, "Added "+n.id+" back") {
		t.Fatalf("%s: `member replace %s` on %s did not succeed in one run (exit %d):\n%s", scenario, n.id, ld, r.code, r)
	}
	c.reportf("%s: `member replace %s` on %s: %s", scenario, n.id, ld, memberAddRotation(r.stdout))
	r = n.synhaOK("auto", "member", "rejoin", "--yes")
	wantDir := fmt.Sprintf("%s/gen-%d", auto.EtcdDataDir, gen+1)
	if !strings.Contains(r.stdout, "initial-cluster-state existing, data directory "+wantDir) {
		t.Fatalf("%s: unexpected member rejoin output (want data directory %s):\n%s", scenario, wantDir, r)
	}
	if c.beforeEtcd != nil {
		c.beforeEtcd(n)
	}
	n.recreateLinked(svcEtcd)
	for _, o := range c.e.nodes() {
		o.waitAutoCheck(3*time.Minute, nil, "3 of 3 members; can lose 1 more")
	}
	repaired := time.Now()
	after := c.etcdMembers(ld)
	newID, ok := memberID(after, n.id)
	if !ok || newID == oldID || len(after) != 3 {
		t.Fatalf("%s: after the repair the member list is %+v; want %s under a new member ID (it was %x)", scenario, after, n, oldID)
	}
	if st := c.etcdStateOf(n); st.DataDir != wantDir {
		t.Errorf("%s: %s's etcd-state.yaml names data directory %q, want %q", scenario, n, st.DataDir, wantDir)
	}
	c.reportf("%s: repaired with `member replace` on %s, `member rejoin --yes` and the recreate on %s: 3 of 3 members %v after the fault; "+
		"%s is member %x (was %x) in %s", scenario, ld, n, repaired.Sub(t0).Round(time.Second), n, newID, oldID, wantDir)
}

var (
	addRefusedFirstRE = regexp.MustCompile(`etcd refuses the add for now \(unhealthy cluster\) on (\S+): the member that takes it`)
	addRefusedTooRE   = regexp.MustCompile(`etcd on (\S+) refuses it too\.`)
	addAcceptedRE     = regexp.MustCompile(`etcd on (\S+) accepted the add\.`)
	addListedRE       = regexp.MustCompile(`etcd lists a member with peer URL (\S+) already \(member (\S+)\)`)
)

// memberAddRotation says, from `member replace`'s output, whether the add was
// moved between members (D55): which members refused it in the first round,
// whether all of them did and were asked again in turn (the command prints no
// line for later refusals), which member accepted, and whether an earlier
// try's add was found listed. "member add rotation (D55)" starts the text, so
// that CI logs show how often the rotation is exercised.
func memberAddRotation(out string) string {
	var refused []string
	for _, l := range strings.Split(out, "\n") {
		if m := addRefusedFirstRE.FindStringSubmatch(l); m != nil {
			refused = append(refused, m[1])
		} else if m := addRefusedTooRE.FindStringSubmatch(l); m != nil {
			refused = append(refused, m[1])
		}
	}
	text := "member add rotation (D55): "
	if len(refused) == 0 {
		text += "not exercised, the first member asked (the command's own node's member) accepted the add"
	} else {
		text += fmt.Sprintf("refused (unhealthy cluster, not applied) in the first round by %s", strings.Join(refused, ", "))
		if strings.Contains(out, "again in turn every") || strings.Contains(out, "Asking again every") {
			text += "; every member asked refused, and they were asked again in turn"
		}
		if m := addAcceptedRE.FindStringSubmatch(out); m != nil {
			text += "; accepted by " + m[1]
		}
	}
	if m := addListedRE.FindStringSubmatch(out); m != nil {
		text += fmt.Sprintf("; an earlier try's add was found listed (member %s with peer URL %s), not added again", m[2], m[1])
	}
	return text
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// --- a replica falls too far behind (D11.3) -----------------------------------------

// replicaTooFarBehind stops the standby's Postgres, writes more WAL on the
// leader than max_slot_wal_keep_size lets the standby's slot hold, and starts
// the standby again. It cannot catch up. The leader is then lost for longer
// than the lock's ttl: the stale replica must not take over. The leader comes
// back, and `synha rejoin` on the standby repairs it.
func (c *autoCluster) replicaTooFarBehind() {
	stopConmon := c.watchConmon("ReplicaTooFarBehind")
	defer stopConmon()
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the fault")
	slot := strings.ReplaceAll(sb.id, "-", "_")

	t0 := time.Now()
	c.e.mon.note("ReplicaTooFarBehind: stop %s's Postgres", sb)
	sb.composeMust("stop", svcPostgres)
	written, rows := fillWAL(ld, "e2e_filler")
	slots := ld.psqlMust(time.Minute, "postgres", "SELECT slot_name, active, coalesce(wal_status, ''), coalesce(restart_lsn::text, '') FROM pg_replication_slots")
	c.reportf("ReplicaTooFarBehind: with %s's Postgres stopped, %s wrote %s bytes of WAL (%s rows); its slots: %s",
		sb, ld, written, rows, strings.ReplaceAll(slots, "\n", "; "))

	c.e.mon.note("ReplicaTooFarBehind: start %s's Postgres", sb)
	sb.composeMust("start", svcPostgres)
	walGone := postgresLogLine(sb, t0, "has already been removed", 2*time.Minute)
	c.reportf("ReplicaTooFarBehind: %s's Postgres log: %s", sb, walGone)

	// It stays behind: Patroni runs it in recovery, not streaming.
	time.Sleep(20 * time.Second)
	sbStatus, _, sbRep := c.degradedReport("ReplicaTooFarBehind", sb, "--patroni")
	ldStatus, ldCheck, ldRep := c.degradedReport("ReplicaTooFarBehind", ld, "--patroni")
	slots = ld.psqlMust(time.Minute, "postgres", "SELECT slot_name, active, coalesce(wal_status, ''), coalesce(restart_lsn::text, '') FROM pg_replication_slots")
	lag := lagOf(ldRep, sb.id)
	c.reportf("ReplicaTooFarBehind: %s's slots now: %s; Patroni's lag for %s: %d bytes (maximum_lag_on_failover %d)",
		ld, strings.ReplaceAll(slots, "\n", "; "), sb, lag, ld.autoConfig().Auto.Patroni.MaximumLagOnFailover)
	if sbRep.Node.Postgres.Streaming {
		t.Fatalf("ReplicaTooFarBehind: %s streams although the WAL it needs is gone: %s", sb, describe(sbRep))
	}
	if sbStatus.code != 1 || !hasProblem(sbRep, "does not stream from it") {
		t.Errorf("ReplicaTooFarBehind: `synha status` on %s must exit 1 and say that it does not stream from the leader:\n%s", sb, sbStatus)
	}
	if !hasWarning(ldRep, sb.id+" is ") || !hasWarning(ldRep, "more than auto.patroni.maximum_lag_on_failover") {
		t.Errorf("ReplicaTooFarBehind: `synha status` on the leader %s does not warn that %s is too far behind to fail over to:\n%s",
			ld, sb, ldStatus)
	}
	if strings.Contains(slots, slot+"|f|lost") && !strings.Contains(ldCheck.stdout, "was invalidated") {
		// The check ran before the slots were read, and a checkpoint can
		// invalidate the slot between the two (run 51487832949, Postgres 17:
		// the check said "unreserved: about to lose WAL", 0.4 s later the
		// slot was lost). An invalidated slot stays lost, so a check that
		// runs now must say so; one that still does not is the failure.
		_, ldCheck, _ = c.degradedReport("ReplicaTooFarBehind", ld, "--patroni")
	}
	if strings.Contains(slots, slot+"|f|lost") && !strings.Contains(ldCheck.stdout, "was invalidated") {
		t.Errorf("ReplicaTooFarBehind: %s's slot %s is lost, but `synha auto check` on %s does not FAIL on it:\n%s", sb, slot, ld, ldCheck)
	}

	// The leader is lost: the replica, far beyond maximum_lag_on_failover,
	// must not take over.
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	c.e.mon.note("ReplicaTooFarBehind: power cut at %s", ld)
	killed := ld.powerCut()
	cluster := ld.autoConfig().Auto.Cluster
	c.e.waitFor(2*time.Minute, "the leader lock expires", func() (bool, string) {
		ttl, err := c.e.lockTTL(cluster)
		return err != nil && strings.Contains(err.Error(), "no leased leader key"), fmt.Sprintf("%v %v", ttl, err)
	})
	expired := time.Now()
	p := sb.autoConfig().Auto.Patroni
	time.Sleep(2*p.LoopWait + 15*time.Second)
	if b, _ := c.e.mon.writableSince(sb, killed); len(b) > 0 {
		t.Fatalf("ReplicaTooFarBehind: the stale replica %s became writable at %s", sb, c.e.mon.rel(b[0]))
	}
	if s := c.e.mon.synapseStartsSince(sb, killed); len(s) > 0 {
		t.Fatalf("ReplicaTooFarBehind: the stale replica %s started Synapse at %s", sb, c.e.mon.rel(s[0]))
	}
	st, _, rep := c.degradedReport("ReplicaTooFarBehind", sb)
	if st.code != 1 || !hasProblem(rep, "no member holds the leader lock") {
		t.Errorf("ReplicaTooFarBehind: `synha status` on %s, with no leader, must exit 1 and say that nothing serves:\n%s", sb, st)
	}
	c.reportf("ReplicaTooFarBehind: the lock expired %s after the power cut of %s; %s did not take over in the %v after that",
		since(killed, expired), ld, sb, time.Since(expired).Round(time.Second))

	c.e.mon.note("ReplicaTooFarBehind: %s boots", ld)
	booted := time.Now()
	ld.boot()
	rep = ld.waitAutoLeader(5*time.Minute, 0)
	if rep.Node.Epoch < c.epoch {
		t.Fatalf("ReplicaTooFarBehind: %s leads again at epoch %d, below %d", ld, rep.Node.Epoch, c.epoch)
	}
	c.epoch = rep.Node.Epoch
	c.reportf("ReplicaTooFarBehind: %s leads again at epoch %d, %v after it booted", ld, c.epoch, time.Since(booted).Round(time.Second))
	c.verifyServes(ld, "ReplicaTooFarBehind", nil)

	// The repair: rebuild the replica.
	time.Sleep(10 * time.Second)
	if r, _, err := sb.status(); err == nil && r.Node.Postgres.Streaming {
		t.Fatalf("ReplicaTooFarBehind: %s streams again by itself after %s took over again: %s", sb, ld, describe(r))
	}
	c.e.mon.note("ReplicaTooFarBehind: synha rejoin on %s", sb)
	rj := time.Now()
	r := sb.synhaOK("rejoin", "--yes")
	if !strings.Contains(r.stdout, "Rejoined as a streaming standby of "+ld.id) {
		t.Fatalf("ReplicaTooFarBehind: unexpected rejoin output:\n%s", r)
	}
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	if got := sb.psqlMust(time.Minute, "postgres", "SELECT count(*) FROM e2e_filler"); got != rows {
		t.Fatalf("ReplicaTooFarBehind: %s has %s filler rows after the rebuild, the leader %s", sb, got, rows)
	}
	c.reportf("ReplicaTooFarBehind: `synha rejoin --yes` on %s rebuilt it; streaming %v later, with the leader's %s filler rows",
		sb, time.Since(rj).Round(time.Second), rows)
	// The runbook's "Verify": no FAIL for the slot in `auto check --patroni`
	// on the replica.
	sb.waitAutoCheck(2*time.Minute, []string{"--patroni"})
	if s := c.e.mon.synapseStartsSince(sb, t0); len(s) > 0 {
		t.Errorf("ReplicaTooFarBehind: Synapse started on the replica %s at %s", sb, c.e.mon.rel(s[0]))
	}
	ld.psqlMust(time.Minute, "postgres", "DROP TABLE e2e_filler")
	c.assertFullHealth("ReplicaTooFarBehind")
}

// fillWAL writes about 226 MB of WAL on the leader into a new table, switches
// the WAL segment and checkpoints twice, so that the leader keeps only the
// WAL its retention settings hold. It returns the bytes of WAL written and
// the table's row count.
func fillWAL(ld *node, table string) (written, rows string) {
	startLSN := ld.psqlMust(time.Minute, "postgres", "SELECT pg_current_wal_lsn()")
	ld.psqlMust(time.Minute, "postgres", fmt.Sprintf("DROP TABLE IF EXISTS %s; CREATE TABLE %s (id int, pad text)", table, table))
	// Rows of about 1 KiB stay below the TOAST threshold, so they are
	// neither compressed nor moved out of line: the WAL is about as large.
	for i := 0; i < 4; i++ {
		ld.psqlMust(5*time.Minute, "postgres", fmt.Sprintf(
			"INSERT INTO %s SELECT g, repeat(md5(g::text), 32) FROM generate_series(%d, %d) g", table, i*50000+1, (i+1)*50000))
	}
	ld.psqlMust(time.Minute, "postgres", "SELECT pg_switch_wal()")
	ld.psqlMust(5*time.Minute, "postgres", "CHECKPOINT")
	ld.psqlMust(5*time.Minute, "postgres", "CHECKPOINT")
	written = ld.psqlMust(time.Minute, "postgres", fmt.Sprintf("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '%s')", startLSN))
	rows = ld.psqlMust(time.Minute, "postgres", "SELECT count(*) FROM "+table)
	return written, rows
}

// postgresLogLine waits up to within for a line of n's Postgres container
// log since since that contains text, from the engine's log (no exec), and
// returns it, or a note that none came.
func postgresLogLine(n *node, since time.Time, text string, within time.Duration) string {
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := n.cli(ctx, "logs", "--since", since.Format(time.RFC3339), n.container(svcPostgres))
		cancel()
		for _, l := range strings.Split(r.output(), "\n") {
			if strings.Contains(l, text) {
				return truncate(strings.TrimSpace(l), 300)
			}
		}
	}
	return fmt.Sprintf("(no line with %q in %v)", text, within)
}

// --- a replica that cannot reach a consistent state ----------------------------------

// replicaStartStuck mirrors internal/agent's bound: how long Patroni may
// report a replica's Postgres starting before `synha status` reports it.
const replicaStartStuck = 2 * time.Minute

// stuckStartingText is what that report says.
const stuckStartingText = "Patroni has reported its Postgres starting for"

// replicaStuckStarting stops the standby's Postgres, deletes the WAL segments
// in its data directory, writes more WAL on the leader than the leader keeps,
// and starts the standby again. To reach a consistent state its Postgres has
// to stream from the redo point of its last restartpoint, which the leader
// no longer has: Patroni reports it starting for good. That is the state a
// double promotion and pg_rewind left node-a in, in SlowLink, when the
// segment with the last common checkpoint's redo point was gone on both
// nodes; this scenario makes it on purpose. `synha status` on the standby
// reports it after replicaStartStuck, not before, with the `synha rejoin`
// hint, and `synha rejoin` repairs it.
func (c *autoCluster) replicaStuckStarting() {
	stopConmon := c.watchConmon("ReplicaStuckStarting")
	defer stopConmon()
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the fault")

	t0 := time.Now()
	c.e.mon.note("ReplicaStuckStarting: stop %s's Postgres and delete its WAL segments", sb)
	sb.composeMust("stop", svcPostgres)
	removed := c.removeWALSegments(sb)
	if removed == 0 {
		t.Fatalf("ReplicaStuckStarting: no WAL segment found in %s's data directory", sb)
	}
	written, rows := fillWAL(ld, "e2e_filler_stuck")
	c.reportf("ReplicaStuckStarting: deleted %d WAL segments of %s's stopped Postgres; %s then wrote %s bytes of WAL (%s rows)",
		removed, sb, ld, written, rows)

	c.e.mon.note("ReplicaStuckStarting: start %s's Postgres", sb)
	started := time.Now()
	sb.composeMust("start", svcPostgres)
	c.reportf("ReplicaStuckStarting: %s's Postgres log: %s", sb, postgresLogLine(sb, t0, "has already been removed", 2*time.Minute))

	// Polled every 10 s: each `synha status` is an exec into the agent's
	// container, and on Podman its helpers outlive it by a minute or more.
	var rep agent.StatusReport
	var stuckAt time.Duration
	var early []string
	for deadline := started.Add(replicaStartStuck + 90*time.Second); ; time.Sleep(10 * time.Second) {
		r, _, err := sb.status()
		if err == nil {
			rep = r
			if hasProblem(r, stuckStartingText) {
				stuckAt = time.Since(started)
				break
			}
			if r.Auto != nil && r.Auto.Patroni != nil && r.Auto.Patroni.State != "starting" && time.Since(started) > time.Minute {
				early = append(early, r.Auto.Patroni.State)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("ReplicaStuckStarting: `synha status` on %s does not report it stuck starting %v after its Postgres started "+
				"(Patroni states seen after the first minute other than starting: %v): %s", sb, time.Since(started).Round(time.Second),
				early, describe(rep))
		}
	}
	// The agent counts from its first answer saying starting, which comes
	// after the start.
	if stuckAt < replicaStartStuck {
		t.Errorf("ReplicaStuckStarting: reported %v after the start, before the bound %v", stuckAt.Round(time.Second), replicaStartStuck)
	}
	state := ""
	if rep.Auto != nil && rep.Auto.Patroni != nil {
		state = rep.Auto.Patroni.State
	}
	if rep.Healthy || rep.Node.Postgres.Streaming || state != "starting" {
		t.Errorf("ReplicaStuckStarting: %s: healthy %v, streaming %v, Patroni state %q; want unhealthy, not streaming, starting",
			sb, rep.Healthy, rep.Node.Postgres.Streaming, state)
	}
	var p string
	for _, x := range rep.Problems {
		if strings.Contains(x, stuckStartingText) {
			p = x
		}
	}
	for _, want := range []string{"replica of " + ld.id, "`synha rejoin`", "a requested WAL segment has already been removed"} {
		if !strings.Contains(p, want) {
			t.Errorf("ReplicaStuckStarting: the report does not say %q: %s", want, p)
		}
	}
	st, _, _ := c.degradedReport("ReplicaStuckStarting", sb)
	if st.code != 1 {
		t.Errorf("ReplicaStuckStarting: `synha status` on %s exits %d, want 1:\n%s", sb, st.code, st)
	}
	c.reportf("ReplicaStuckStarting: `synha status` on %s reported it stuck %v after its Postgres started (bound %v)",
		sb, stuckAt.Round(time.Second), replicaStartStuck)

	c.e.mon.note("ReplicaStuckStarting: synha rejoin on %s", sb)
	rj := time.Now()
	r := sb.synhaOK("rejoin", "--yes")
	if !strings.Contains(r.stdout, "Rejoined as a streaming standby of "+ld.id) {
		t.Fatalf("ReplicaStuckStarting: unexpected rejoin output:\n%s", r)
	}
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	if got := sb.psqlMust(time.Minute, "postgres", "SELECT count(*) FROM e2e_filler_stuck"); got != rows {
		t.Fatalf("ReplicaStuckStarting: %s has %s filler rows after the rebuild, the leader %s", sb, got, rows)
	}
	if r, _, err := sb.status(); err != nil || hasProblem(r, stuckStartingText) {
		t.Errorf("ReplicaStuckStarting: `synha status` on %s still reports it stuck after the rebuild (%v): %s", sb, err, describe(r))
	}
	c.reportf("ReplicaStuckStarting: `synha rejoin --yes` on %s rebuilt it; streaming %v later, with the leader's %s filler rows",
		sb, time.Since(rj).Round(time.Second), rows)
	if b, _ := c.e.mon.writableSince(sb, t0); len(b) > 0 {
		t.Errorf("ReplicaStuckStarting: the replica %s became writable at %s", sb, c.e.mon.rel(b[0]))
	}
	if s := c.e.mon.synapseStartsSince(sb, t0); len(s) > 0 {
		t.Errorf("ReplicaStuckStarting: Synapse started on the replica %s at %s", sb, c.e.mon.rel(s[0]))
	}
	ld.psqlMust(time.Minute, "postgres", "DROP TABLE e2e_filler_stuck")
	c.assertFullHealth("ReplicaStuckStarting")
}

// removeWALSegments deletes the WAL segment files (and .partial ones) in n's
// Postgres data directory, through a short-lived container of the agent's
// image, as wipeVolume does. n's Postgres container must be stopped. It
// returns how many it deleted, and fails the test if any is left.
func (c *autoCluster) removeWALSegments(n *node) int {
	vol := n.volumeOf(svcPostgres, diskFullData)
	image := strings.TrimSpace(n.cliMust(context.Background(), "inspect", "--format", "{{.Config.Image}}", n.container(svcAgent)).stdout)
	const seg = `'^[0-9A-F]{24}(\.partial)?$'`
	script := `n=0; for f in /pg/pg_wal/*; do if echo "${f##*/}" | grep -qE ` + seg + `; then rm -f "$f" && n=$((n+1)); fi; done; ` +
		`echo "$n $(ls /pg/pg_wal | grep -cE ` + seg + `)"`
	r := n.cliMust(context.Background(), "run", "--rm", "--name", n.prefix+"e2e-walrm", "--user", "0", "--entrypoint", "sh",
		"-v", vol+":/pg", image, "-c", script)
	var removed, left int
	if _, err := fmt.Sscan(strings.TrimSpace(r.stdout), &removed, &left); err != nil || left != 0 {
		c.t().Fatalf("%s: removing the WAL segments: %v, %d left:\n%s", n, err, left, r)
	}
	return removed
}

// --- etcd runs out of space (D11.2) -------------------------------------------------

// etcdOpts are the runbook's etcdctl flags inside an etcd container.
func (c *autoCluster) etcdOpts() []string {
	return []string{"--cacert=/etc/synha-etcd/ca.crt", "--cert=/etc/synha-etcd/node.crt", "--key=/etc/synha-etcd/node.key",
		fmt.Sprintf("--endpoints=https://127.0.0.1:%d", c.e.etcdClientPort)}
}

// runbookEtcdctl runs `compose exec -T etcd etcdctl $E args` on the node, as
// the runbook "etcd is out of space" gives it.
func (c *autoCluster) runbookEtcdctl(n *node, args ...string) cmdResult {
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	r, err := n.compose(ctx, append(append([]string{"exec", "-T", svcEtcd, "etcdctl"}, c.etcdOpts()...), args...)...)
	c.e.logf("%s: %s", n, r)
	if err != nil {
		c.t().Fatalf("%s: etcdctl %s: %v", n, strings.Join(args, " "), err)
	}
	return r
}

// etcdNoSpace fills etcd's 16 MiB quota until the NOSPACE alarm, records what
// the leader does, checks the reports, attempts a switchover, follows the
// runbook's repair and proves that failover works again with a power cut at
// the leader.
func (c *autoCluster) etcdNoSpace() {
	t := c.t()
	ld, sb, w := c.leader, c.leader.peer, c.w
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the fault")
	epoch := c.epoch

	// One key written again and again: each revision is kept until
	// compaction, as history grows in a cluster whose compaction does not
	// keep up.
	value := strings.Repeat(randomHex(t, 512), 1000) // 1 MB
	t0 := time.Now()
	c.e.mon.note("EtcdNoSpace: fill etcd's quota")
	puts := 0
	var full string
	for ; puts < 64; puts++ {
		r, err := w.cliExecStdin(time.Minute, value, svcEtcd, append(append([]string{"etcdctl"}, c.etcdOpts()...),
			"--command-timeout=20s", "put", "/e2e/filler")...)
		if err != nil {
			t.Fatalf("EtcdNoSpace: put: %v", err)
		}
		if r.code != 0 {
			full = r.output()
			break
		}
	}
	if !strings.Contains(full, "database space exceeded") {
		t.Fatalf("EtcdNoSpace: after %d puts of 1 MB the quota of %d bytes is not exceeded: %s", puts, degradedQuota, full)
	}
	alarmed := time.Now()
	alarms := c.runbookEtcdctl(w, "alarm", "list")
	c.reportf("EtcdNoSpace: after %d puts of 1 MB (%v) etcd refuses writes: %s; alarm list: %s", puts,
		alarmed.Sub(t0).Round(time.Millisecond), truncate(lastLines(full, 1), 200), strings.TrimSpace(alarms.stdout))

	// What the leader does, for longer than the lock's ttl and the lease.
	for _, n := range c.e.nodes() {
		n.waitStatus(time.Minute, "reports the NOSPACE alarm", func(r agent.StatusReport) (bool, string) {
			return hasProblem(r, "NOSPACE"), strings.Join(r.Problems, "; ")
		})
	}
	observe := 2*c.ttl + 10*time.Second
	time.Sleep(observe)
	var demoted bool
	if s := c.e.mon.synapseStopsSince(ld, alarmed); len(s) > 0 {
		demoted = true
		c.reportf("EtcdNoSpace: the leader %s stopped Synapse %s after the alarm", ld, since(alarmed, s[0]))
	}
	if _, e := c.e.mon.writableSince(ld, alarmed); len(e) > 0 {
		demoted = true
		c.reportf("EtcdNoSpace: the leader %s's Postgres stopped being writable %s after the alarm", ld, since(alarmed, e[0]))
	}
	if b, _ := c.e.mon.writableSince(sb, alarmed); len(b) > 0 {
		t.Fatalf("EtcdNoSpace: %s became writable at %s during the alarm", sb, c.e.mon.rel(b[0]))
	}
	ok, failed := c.wl.window(alarmed, time.Time{})
	if !demoted {
		c.noServingChange("EtcdNoSpace", alarmed, epoch)
	}
	if !demoted {
		c.reportf("EtcdNoSpace: the leader %s kept serving at epoch %d for %v of the alarm (more than the lock's ttl %v): "+
			"%d sends, %d failed", ld, epoch, observe, c.ttl, ok, len(failed))
	} else {
		c.reportf("EtcdNoSpace: workload during the alarm: %d sends, %d failed (%s)", ok, len(failed), outage(failed))
	}
	for _, n := range c.e.nodes() {
		args := []string{}
		if n.data {
			args = []string{"--patroni"}
		}
		st, check, _ := c.degradedReport("EtcdNoSpace", n, args...)
		if st.code != 1 || !strings.Contains(st.stdout, "NOSPACE") {
			t.Errorf("EtcdNoSpace: `synha status` on %s must exit 1 and name the NOSPACE alarm:\n%s", n, st)
		}
		if check.code != 1 || !regexp.MustCompile(`etcd alarms\s+FAIL\s+active: .*NOSPACE`).MatchString(check.stdout) {
			t.Errorf("EtcdNoSpace: `synha auto check` on %s must FAIL on the NOSPACE alarm:\n%s", n, check)
		}
	}

	// A planned switchover cannot move the leader while etcd refuses writes.
	if !demoted {
		sw := time.Now()
		r := ld.synha("switchover")
		c.reportf("EtcdNoSpace: `synha switchover` on %s during the alarm exits %d after %v: %s", ld, r.code,
			time.Since(sw).Round(time.Millisecond), truncate(strings.ReplaceAll(r.output(), "\n", " "), 400))
		if r.code == 0 {
			t.Errorf("EtcdNoSpace: `synha switchover` succeeded although etcd refuses writes:\n%s", r)
		}
		// Serving again: status still has the alarm as a problem.
		rep := ld.waitStatus(2*time.Minute, "serving again at the same epoch", func(r agent.StatusReport) (bool, string) {
			return r.Node.Role == "leader" && r.Node.Epoch == epoch && r.Node.Synapse.Running && r.Node.Synapse.Healthy &&
				r.Node.Traffic.Announced, fmt.Sprintf("%s epoch %d Synapse %+v", r.Node.Role, r.Node.Epoch, r.Node.Synapse)
		})
		stops, starts := c.e.mon.synapseStopsSince(ld, sw), c.e.mon.synapseStartsSince(ld, sw)
		down := "no stop"
		if len(stops) > 0 && len(starts) > 0 {
			down = fmt.Sprintf("down for %v", starts[0].Sub(stops[0]).Round(time.Millisecond))
		}
		_, swFailed := c.wl.window(sw, time.Now())
		c.reportf("EtcdNoSpace: after the refused switchover %s serves at epoch %d; its Synapse stopped %d time(s) for it (%s); workload: %s",
			ld, rep.Node.Epoch, len(stops), down, outage(swFailed))
	}

	// The runbook's repair.
	rep := time.Now()
	c.e.mon.note("EtcdNoSpace: compact, defragment and disarm")
	st := c.runbookEtcdctl(ld, "endpoint", "status", "-w", "table")
	c.e.logf("endpoint status:\n%s", st.stdout)
	js := c.runbookEtcdctl(ld, "endpoint", "status", "-w", "json")
	var es []struct {
		Status struct {
			Header struct {
				Revision int64 `json:"revision"`
			} `json:"header"`
			DBSize int64 `json:"dbSize"`
		} `json:"Status"`
	}
	if err := json.Unmarshal([]byte(js.stdout), &es); err != nil || len(es) == 0 || es[0].Status.Header.Revision == 0 {
		t.Fatalf("EtcdNoSpace: the current revision from `endpoint status -w json`: %v\n%s", err, js)
	}
	rev := es[0].Status.Header.Revision
	if r := c.runbookEtcdctl(ld, "compact", strconv.FormatInt(rev, 10)); r.code != 0 {
		t.Fatalf("EtcdNoSpace: compact %d failed:\n%s", rev, r)
	}
	for _, n := range []*node{w, sb, ld} {
		if r := c.runbookEtcdctl(n, "defrag"); r.code != 0 || !strings.Contains(r.stdout, "Finished defragmenting") {
			t.Fatalf("EtcdNoSpace: defrag on %s failed:\n%s", n, r)
		}
	}
	if r := c.runbookEtcdctl(ld, "alarm", "disarm"); r.code != 0 {
		t.Fatalf("EtcdNoSpace: alarm disarm failed:\n%s", r)
	}
	for _, n := range c.e.nodes() {
		n.waitAutoCheck(2*time.Minute, nil, "etcd alarms")
		if r := n.synha("auto", "check"); regexp.MustCompile(`etcd alarms\s+FAIL`).MatchString(r.stdout) {
			t.Fatalf("EtcdNoSpace: `synha auto check` on %s still FAILs on the alarm after the repair:\n%s", n, r)
		}
	}
	if r := c.runbookEtcdctl(ld, "alarm", "list"); strings.TrimSpace(r.stdout) != "" {
		t.Fatalf("EtcdNoSpace: `alarm list` prints %q after the disarm", r.stdout)
	}
	js = c.runbookEtcdctl(ld, "endpoint", "status", "-w", "json")
	_ = json.Unmarshal([]byte(js.stdout), &es)
	c.reportf("EtcdNoSpace: the runbook's compact (revision %d), defrag (witness, standby, leader) and disarm took %v; database now %d bytes",
		rev, time.Since(rep).Round(time.Second), es[0].Status.DBSize)
	if r := c.runbookEtcdctl(ld, "del", "/e2e/filler"); r.code != 0 {
		t.Fatalf("EtcdNoSpace: delete the filler key:\n%s", r)
	}
	if l := c.waitAnyLeader(3 * time.Minute); l != ld {
		c.reportf("EtcdNoSpace: after the repair %s leads, not %s", l, ld)
	}

	// Failover works again.
	c.provenFailover("EtcdNoSpace")
	c.assertFullHealth("EtcdNoSpace")
}

// provenFailover cuts the leader's power, waits until the other node serves
// at the next epoch, and boots the old leader as a standby.
func (c *autoCluster) provenFailover(scenario string) {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(2*time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	lastSeq, _ := c.lastReplicated(nw)
	c.e.mon.note("%s: power cut at %s to prove failover", scenario, old)
	killed := old.powerCut()
	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	c.epoch, c.leader = st.Node.Epoch, nw
	syn, _ := first(c.e.mon.synapseStartsSince(nw, killed))
	lost := c.verifyServes(nw, scenario, func(s wlSend) bool { return s.via == old.id && s.seq > lastSeq })
	c.reportf("%s: failover works: after a power cut at %s, %s serves at epoch %d (Synapse started %s); %d acknowledged messages lost",
		scenario, old, nw, c.epoch, since(killed, syn), len(lost))
	back := time.Now()
	old.boot()
	old.waitAutoStandby(5*time.Minute, c.epoch)
	if s := c.e.mon.synapseStartsSince(old, back); len(s) > 0 {
		t.Fatalf("%s: the old leader %s started Synapse after it booted", scenario, old)
	}
}

// --- the whole leader site freezes and thaws ----------------------------------------

// probeWrite is one attempt of startWriteProbe.
type probeWrite struct {
	// at is, for a commit, the server's clock read in the same session
	// right after the commit returned; for a failure, the second it ended.
	at time.Time
	ok bool
	// err is psql's first line of output on a failure.
	err string
}

// startWriteProbe runs, inside the node's Postgres container, a loop that
// commits a row into postgres.e2e_probe and then reads the server's clock,
// about 15 times a second, until 40 attempts in a row fail or d passes. Frozen with
// the container, it shows exactly which commits the database accepted after
// a thaw. The returned channel yields every attempt when the loop ends.
func (n *node) startWriteProbe(d time.Duration) <-chan []probeWrite {
	script := fmt.Sprintf(`end=$(( $(date +%%s) + %d )); fails=0
while [ "$(date +%%s)" -lt "$end" ] && [ "$fails" -lt 40 ]; do
  if out=$(psql -X -q -At -v ON_ERROR_STOP=1 -U synapse -d postgres -c "INSERT INTO e2e_probe DEFAULT VALUES" -c "SELECT extract(epoch from clock_timestamp())" 2>&1); then
    echo "ok $out"; fails=0
  else
    echo "fail $(date +%%s) $(echo "$out" | head -n 1)"; fails=$((fails+1))
  fi
  sleep 0.05
done`, int(d.Seconds()))
	out := make(chan []probeWrite, 1)
	go func() {
		r, _ := n.cliExec(d+time.Minute, svcPostgres, "sh", "-c", script)
		var ws []probeWrite
		for _, l := range strings.Split(r.stdout, "\n") {
			f := strings.Fields(l)
			if len(f) < 2 {
				continue
			}
			sec, err := strconv.ParseFloat(f[1], 64)
			if err != nil {
				continue
			}
			w := probeWrite{at: time.Unix(0, int64(sec*1e9)), ok: f[0] == "ok"}
			if !w.ok {
				w.err = strings.Join(f[2:], " ")
			}
			ws = append(ws, w)
		}
		out <- ws
	}()
	return out
}

// frozenWholeNode pauses every container of the leader site until the other
// node has taken over and the lock's ttl plus the serving lease have passed,
// then thaws it. This is the documented limit of design D21: a whole node
// frozen past the ttl runs for a moment on thaw before anything on it can
// act, and with asynchronous replication its Postgres accepts commits for up
// to about two seconds. The monitor's window for this scenario is declared
// expected; the scenario measures the overlap and asserts how soon the old
// leader's Synapse and Postgres stop after the thaw.
func (c *autoCluster) frozenWholeNode() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the freeze")
	lastSeq, _ := c.lastReplicated(nw)
	cfg := old.autoConfig()
	lease := cfg.Auto.ServeLease
	// The bounds after the thaw. Synapse: the agent's serving deadline has
	// passed, so it stops Synapse at once, which takes at most the stop
	// timeout; a few seconds for the engine. Postgres: the design's "about
	// two seconds", with as much again for the agent's watchdog or Patroni's
	// demote to take effect.
	synBound := cfg.SynapseStopBudget() + 3*time.Second
	pgBound := 5 * time.Second

	old.psqlMust(time.Minute, "postgres", "CREATE TABLE IF NOT EXISTS e2e_probe (t timestamptz NOT NULL DEFAULT clock_timestamp())")
	probe := old.startWriteProbe(5 * time.Minute)
	c.e.waitFor(time.Minute, "the write probe commits on "+old.id, func() (bool, string) {
		n, _ := strconv.Atoi(strings.TrimSpace(nw.psqlMust(time.Minute, "postgres", "SELECT count(*) FROM e2e_probe")))
		return n >= 10, fmt.Sprintf("%d rows replicated", n)
	})

	var names []string
	for _, s := range old.services {
		if old.running(s) {
			names = append(names, old.container(s))
		}
	}
	release := c.e.mon.expect(fmt.Sprintf("FrozenWholeNode: every container of %s is paused past the lock's ttl and the serving lease; "+
		"on thaw its Synapse and Postgres run until they notice (auto-mode-failover design D21, a documented limit)", old))
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	c.e.mon.note("FrozenWholeNode: pause every container of %s", old)
	paused := time.Now()
	old.cliMust(context.Background(), append([]string{"pause"}, names...)...)
	thawed := false
	defer func() {
		if !thawed {
			ctx, cancel := ctxFor(time.Minute)
			_, _ = old.cli(ctx, append([]string{"unpause"}, names...)...)
			cancel()
		}
	}()
	// The freeze is in effect: the engine reports every container paused.
	for _, name := range names {
		ctx, cancel := ctxFor(30 * time.Second)
		r, err := old.cli(ctx, "inspect", "--format", "{{.State.Status}}", name)
		cancel()
		if err != nil || r.code != 0 || strings.TrimSpace(r.stdout) != "paused" {
			t.Fatalf("FrozenWholeNode: %s is not paused after `pause`: %v %s", name, err, r.output())
		}
	}
	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	took := time.Now()
	c.epoch, c.leader = st.Node.Epoch, nw
	wb, nwSyn := c.newLeaderTimes(nw, paused)
	// What the new leader reports while the old site is frozen: its etcd
	// member is unreachable, and nothing more may fail.
	if st, check, rep := c.degradedReport("FrozenWholeNode", nw); !hasWarning(rep, "tolerates no further failure") ||
		!regexp.MustCompile(`etcd quorum\s+warn\s+2 of 3 members; the cluster cannot lose another member`).MatchString(check.stdout) {
		t.Errorf("FrozenWholeNode: with %s frozen, `synha status` on %s must warn that the store tolerates no further failure, and "+
			"`synha auto check` must warn that 2 of 3 members answer:\n%s\n%s", old, nw, st, check)
	}
	// Frozen past ttl + lease, and a little after the new leader serves.
	until := paused.Add(c.ttl + lease + 5*time.Second)
	if u := took.Add(5 * time.Second); u.After(until) {
		until = u
	}
	time.Sleep(time.Until(until))
	c.e.mon.note("FrozenWholeNode: unpause %s", old)
	thaw := time.Now()
	old.unpauseAll(names)
	thawed = true

	var synStop time.Time
	c.e.waitFor(2*time.Minute, old.id+"'s Synapse stops after the thaw", func() (bool, string) {
		s, ok := c.e.mon.synapseStoppedAt(old)
		synStop = s
		return ok && s.After(thaw), "still running"
	})
	var writes []probeWrite
	select {
	case writes = <-probe:
	case <-time.After(3 * time.Minute):
		t.Fatalf("FrozenWholeNode: the write probe on %s did not end within 3m of the thaw", old)
	}
	// The expected window closes only once the monitor, too, sees the old
	// primary not writable: its session may come back to the thawed
	// container late.
	c.e.waitFor(time.Minute, "the monitor sees "+old.id+"'s Postgres not writable", func() (bool, string) {
		_, ok := c.e.mon.writableEndedAt(old)
		return ok, "still writable"
	})
	var lastOK, firstFail time.Time
	afterThaw := 0
	var failWhy string
	for _, w := range writes {
		switch {
		case w.ok && !w.at.Before(thaw):
			afterThaw++
			lastOK = w.at
		case !w.ok && firstFail.IsZero() && !w.at.Before(thaw.Truncate(time.Second)):
			firstFail, failWhy = w.at, w.err
		}
	}
	release()
	released = true
	kills := c.postgresKilledSince(old, thaw)
	how := "Patroni demoted it (no kill)"
	if len(kills) > 0 {
		how = fmt.Sprintf("its agent killed the Postgres container %s after the thaw", since(thaw, kills[0]))
	}
	pgWindow := time.Duration(0)
	if afterThaw > 0 {
		pgWindow = lastOK.Sub(thaw)
	}
	c.reportf("FrozenWholeNode: %s paused for %v (ttl %v, lease %v); %s writable %s and its Synapse started %s after the pause; "+
		"on thaw %s's Synapse stopped %s (bound %v), its Postgres committed %d probe rows after the thaw, the last %v after it "+
		"(bound %v), and the first failed probe said %q; %s",
		old, thaw.Sub(paused).Round(time.Millisecond), c.ttl, lease, nw, since(paused, wb.from), since(paused, nwSyn),
		old, since(thaw, synStop), synBound, afterThaw, pgWindow.Round(time.Millisecond), pgBound, failWhy, how)
	c.reportf("FrozenWholeNode: overlap with %s serving: Synapse \"running\" on both (one frozen) for %v, of which %v after the thaw; "+
		"commits accepted by the old primary after the thaw for %v",
		nw, synStop.Sub(nwSyn).Round(time.Millisecond), synStop.Sub(thaw).Round(time.Millisecond), pgWindow.Round(time.Millisecond))
	if synStop.Sub(thaw) > synBound {
		t.Errorf("FrozenWholeNode: %s's Synapse stopped %v after the thaw, more than %v", old, synStop.Sub(thaw).Round(time.Millisecond), synBound)
	}
	if pgWindow > pgBound {
		t.Errorf("FrozenWholeNode: %s's Postgres accepted commits for %v after the thaw, more than %v", old, pgWindow.Round(time.Millisecond), pgBound)
	}

	// When the frozen node's etcd member led the raft group, the thaw can
	// cost the new leader's Patroni its lock for a moment (deg8: Patroni on
	// node-a "acquired session lock as a leader" again 0.3 s after node-b's
	// etcd logged a heartbeat 2m8s late); its agent then gives the record
	// up, releases it and claims again at the next epoch. That is the
	// agent following Patroni, not a failover: the same node must lead.
	takeover := c.epoch
	if l := c.waitAnyLeader(3 * time.Minute); l != nw {
		t.Errorf("FrozenWholeNode: after the thaw %s leads at epoch %d, not %s", l, c.epoch, nw)
	} else if c.epoch != takeover {
		c.reportf("FrozenWholeNode: %s claimed again at epoch %d (taken over at %d): its Patroni lost the lock and took it again at the thaw",
			nw, c.epoch, takeover)
	}
	old.waitAutoStandby(5*time.Minute, c.epoch)
	lost := c.verifyServes(nw, "FrozenWholeNode", func(s wlSend) bool {
		return s.via == old.id && (s.seq > lastSeq || !s.start.Before(paused))
	})
	_, failed := c.wl.window(paused, time.Now())
	c.reportf("FrozenWholeNode: %d acknowledged messages lost; workload: %s; %s rejoined as a streaming replica", len(lost), outage(failed), old)
	nw.psqlMust(time.Minute, "postgres", "DROP TABLE e2e_probe")
	c.assertFullHealth("FrozenWholeNode")
}

// frozenStaleLock is design D36: a whole node frozen past the lock's ttl
// thaws holding Patroni's leader key again, after the other node took over,
// claimed and served. In the field a thawed etcd member that led raft before
// the freeze can revoke the new leader's lease, and the thawed Patroni,
// whose view is from before the freeze, then creates the key again
// (.notes/etcd-thaw-repro.md). That race is not reproducible on demand, so
// the test makes its result directly: while the old node is still frozen it
// puts the leader key naming the old node, on a fresh lease, and thaws at
// once. Without D36 the old node's Patroni keeps the key, the new leader's
// Patroni demotes and is rewound onto the old timeline, and everything it
// acknowledged is lost. With it the old node's agent notices the lapse,
// kills its Postgres and keeps it stopped, claims nothing, and deletes the
// key; the new leader's Patroni takes the lock again and its agent claims;
// the old node rejoins as a replica of the new timeline.
func (c *autoCluster) frozenStaleLock() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	cfg := old.autoConfig()
	cluster := cfg.Auto.Cluster
	synBound := cfg.SynapseStopBudget() + 3*time.Second
	pgBound := 5 * time.Second
	// The witness leads raft, so that the thawed member cannot revoke a
	// lease (the field's race) and the test's own key is the only change.
	defer c.placeLeaderOn(c.w, "FrozenStaleLock")()
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the freeze")
	lastSeq, _ := c.lastReplicated(nw)
	oldTL := patroniTimeline(old)
	old.psqlMust(time.Minute, "postgres", "CREATE TABLE IF NOT EXISTS e2e_probe (t timestamptz NOT NULL DEFAULT clock_timestamp())")
	probe := old.startWriteProbe(6 * time.Minute)
	c.e.waitFor(time.Minute, "the write probe commits on "+old.id, func() (bool, string) {
		n, _ := strconv.Atoi(strings.TrimSpace(nw.psqlMust(time.Minute, "postgres", "SELECT count(*) FROM e2e_probe")))
		return n >= 10, fmt.Sprintf("%d rows replicated", n)
	})

	var names []string
	for _, s := range old.services {
		if old.running(s) {
			names = append(names, old.container(s))
		}
	}
	release := c.e.mon.expect(fmt.Sprintf("FrozenStaleLock: every container of %s is paused past the lock's ttl; on thaw its Synapse "+
		"and Postgres run until they notice (design D21's window)", old))
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	c.e.mon.note("FrozenStaleLock: pause every container of %s", old)
	paused := time.Now()
	old.cliMust(context.Background(), append([]string{"pause"}, names...)...)
	thawed := false
	defer func() {
		if !thawed {
			ctx, cancel := ctxFor(time.Minute)
			_, _ = old.cli(ctx, append([]string{"unpause"}, names...)...)
			cancel()
		}
	}()
	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	takeover := st.Node.Epoch
	c.epoch, c.leader = takeover, nw
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs through "+nw.id)
	nwTL := patroniTimeline(nw)

	// The thaw race's outcome: the key names the frozen node, on a fresh
	// lease, and the thaw follows at once. Written from the witness, through
	// its own member only (the frozen node's member does not answer).
	out, err := c.etcdctlWitnessOnly("lease", "grant", "30")
	m := regexp.MustCompile(`lease ([0-9a-f]+) granted`).FindStringSubmatch(out)
	if err != nil || m == nil {
		t.Fatalf("FrozenStaleLock: lease grant: %v %s", err, out)
	}
	c.e.mon.note("FrozenStaleLock: put the leader key naming %s on lease %s, then unpause it", old, m[1])
	if _, err := c.etcdctlWitnessOnly("put", "/service/"+cluster+"/leader", old.id, "--lease="+m[1]); err != nil {
		t.Fatalf("FrozenStaleLock: put the leader key: %v", err)
	}
	thaw := time.Now()
	old.unpauseAll(names)
	thawed = true
	// While the lapse is not resolved, the old node's status exits 1 and
	// names it (D36). Watched from the thaw on: the lapse may end within
	// tens of seconds.
	type lapseLook struct {
		at      time.Time
		code    int
		problem string
	}
	// The poller uses no t: it must neither fail the test from its own
	// goroutine nor outlive it (stopped and waited for on every return).
	lapseSeen := make(chan lapseLook, 1)
	stopPoll := make(chan struct{})
	var polling sync.WaitGroup
	polling.Add(1)
	defer func() {
		close(stopPoll)
		polling.Wait()
	}()
	go func() {
		defer polling.Done()
		var got lapseLook
		defer func() { lapseSeen <- got }()
		for end := time.Now().Add(2 * time.Minute); time.Now().Before(end); {
			rep, code, err := old.statusQuiet()
			if err == nil {
				for _, p := range rep.Problems {
					if strings.Contains(p, "leader lock ended at") && strings.Contains(p, "(D36)") {
						got = lapseLook{at: time.Now(), code: code, problem: p}
						return
					}
				}
			}
			select {
			case <-stopPoll:
				return
			case <-time.After(time.Second):
			}
		}
	}()

	var synStop time.Time
	c.e.waitFor(2*time.Minute, old.id+"'s Synapse stops after the thaw", func() (bool, string) {
		s, ok := c.e.mon.synapseStoppedAt(old)
		synStop = s
		return ok && s.After(thaw), "still running"
	})
	var writes []probeWrite
	select {
	case writes = <-probe:
	case <-time.After(3 * time.Minute):
		t.Fatalf("FrozenStaleLock: the write probe on %s did not end within 3m of the thaw", old)
	}
	c.e.waitFor(time.Minute, "the monitor sees "+old.id+"'s Postgres not writable", func() (bool, string) {
		_, ok := c.e.mon.writableEndedAt(old)
		return ok, "still writable"
	})
	var lastOK time.Time
	afterThaw := 0
	for _, w := range writes {
		if w.ok && !w.at.Before(thaw) {
			afterThaw++
			lastOK = w.at
		}
	}
	release()
	released = true
	kills := c.postgresKilledWithin(old, thaw, 30*time.Second)
	if len(kills) == 0 {
		t.Errorf("FrozenStaleLock: %s's agent did not kill its Postgres after the thaw", old)
	}
	pgWindow := time.Duration(0)
	if afterThaw > 0 {
		pgWindow = lastOK.Sub(thaw)
	}

	// The new leader leads again, at a later epoch, on its own timeline.
	l := c.waitAnyLeader(4 * time.Minute)
	if l != nw {
		t.Fatalf("FrozenStaleLock: after the thaw %s leads at epoch %d, not %s: the stale node took over", l, c.epoch, nw)
	}
	served := time.Now()
	nwTLAfter := patroniTimeline(nw)
	old.waitAutoStandby(5*time.Minute, c.epoch)
	rejoined := time.Now()
	// After the thaw the old node neither started Synapse nor became
	// writable again once its Postgres was killed.
	if s := c.e.mon.synapseStartsSince(old, thaw); len(s) > 0 {
		t.Errorf("FrozenStaleLock: %s started Synapse at %s after the thaw", old, c.e.mon.rel(s[0]))
	}
	if len(kills) > 0 {
		if b, _ := c.e.mon.writableSince(old, kills[0].Add(time.Second)); len(b) > 0 {
			t.Errorf("FrozenStaleLock: %s's Postgres became writable at %s, after its agent killed it", old, c.e.mon.rel(b[0]))
		}
	}
	if nwTLAfter < nwTL || nwTL <= oldTL {
		t.Errorf("FrozenStaleLock: timelines: %s %d before the freeze, %s %d at the takeover and %d after the thaw: the new history did not survive",
			old, oldTL, nw, nwTL, nwTLAfter)
	}
	look := <-lapseSeen
	switch {
	case look.at.IsZero():
		t.Errorf("FrozenStaleLock: `synha status` on %s never named the lapse (D36) within 2m of the thaw", old)
	case look.code != 1:
		t.Errorf("FrozenStaleLock: `synha status` on %s named the lapse but exited %d, not 1: %s", old, look.code, look.problem)
	default:
		c.reportf("FrozenStaleLock: %s's status exited 1 %s after the thaw: %s", old, look.at.Sub(thaw).Round(time.Second),
			truncate(look.problem, 300))
	}
	// The agent's own account of it.
	ctx, cancel := ctxFor(30 * time.Second)
	r, _ := old.cli(ctx, "logs", "--since", thaw.Add(-5*time.Second).Format(time.RFC3339), old.container(svcAgent))
	cancel()
	logs := r.output()
	lapsed := strings.Contains(logs, "LEADER LOCK LAPSED")
	deleted := strings.Contains(logs, "DELETED PATRONI'S LEADER KEY")
	if !lapsed {
		t.Errorf("FrozenStaleLock: %s's agent did not log the lapse after the thaw:\n%s", old, lastLines(logs, 40))
	}
	lost := c.verifyServes(nw, "FrozenStaleLock", func(s wlSend) bool {
		return s.via == old.id && (s.seq > lastSeq || !s.start.Before(paused))
	})
	_, failed := c.wl.window(paused, time.Now())
	c.reportf("FrozenStaleLock: %s paused %v; %s took over at epoch %d (timeline %d; %s was on %d); on thaw %s's Synapse stopped %s "+
		"(bound %v), its Postgres committed %d probe rows after the thaw, the last %v after it (bound %v), killed %s; lapse logged %v, "+
		"key deleted by the agent %v; %s leads at epoch %d on timeline %d %s after the thaw; %s rejoined as a replica %s after the thaw",
		old, thaw.Sub(paused).Round(time.Second), nw, takeover, nwTL, old, oldTL, old, since(thaw, synStop), synBound, afterThaw,
		pgWindow.Round(time.Millisecond), pgBound, firstSince(thaw, kills), lapsed, deleted, nw, c.epoch, nwTLAfter,
		served.Sub(thaw).Round(time.Second), old, rejoined.Sub(thaw).Round(time.Second))
	c.reportf("FrozenStaleLock: %d acknowledged messages lost; workload: %s", len(lost), outage(failed))
	if synStop.Sub(thaw) > synBound {
		t.Errorf("FrozenStaleLock: %s's Synapse stopped %v after the thaw, more than %v", old, synStop.Sub(thaw).Round(time.Millisecond), synBound)
	}
	if pgWindow > pgBound {
		t.Errorf("FrozenStaleLock: %s's Postgres accepted commits for %v after the thaw, more than %v", old, pgWindow.Round(time.Millisecond), pgBound)
	}
	nw.psqlMust(time.Minute, "postgres", "DROP TABLE e2e_probe")
	c.assertFullHealth("FrozenStaleLock")
}

// statusQuiet is `synha status --json` on n without the test's t, for a
// poller in its own goroutine: it returns the report, the exit code, and an
// error when the command did not run or its output is not a report.
func (n *node) statusQuiet() (agent.StatusReport, int, error) {
	return n.statusWithin(30 * time.Second)
}

// statusWithin is statusQuiet with its own timeout.
func (n *node) statusWithin(timeout time.Duration) (agent.StatusReport, int, error) {
	rep, _, code, err := n.statusWithinRaw(timeout)
	return rep, code, err
}

// statusWithinRaw is statusWithin that also returns what the command
// printed on stdout, for fields the report type does not have.
func (n *node) statusWithinRaw(timeout time.Duration) (agent.StatusReport, string, int, error) {
	ctx, cancel := ctxFor(timeout)
	defer cancel()
	env := append(os.Environ(), "SYNHA_CONTAINER="+n.container(svcAgent), "SYNHA_ENGINE="+n.h.cli)
	noteExec(n.container(svcAgent), "test", []string{"synha", "status"})
	began := time.Now()
	r, err := run(ctx, env, filepath.Join(n.e.root, "deploy/compose/synha"), "status", "--json")
	noteSynha(n.container(svcAgent), began, time.Now())
	var rep agent.StatusReport
	if err != nil {
		return rep, r.stdout, r.code, err
	}
	if err := json.Unmarshal([]byte(r.stdout), &rep); err != nil {
		return rep, r.stdout, r.code, fmt.Errorf("parse status (exit %d): %w", r.code, err)
	}
	return rep, r.stdout, r.code, nil
}

// etcdctlWitness is etcdctl in the witness's etcd container, through the
// witness's own member only: a member on a paused or cut node would cost a
// dial timeout. It is a test's observation of what etcd holds, not a test of
// the witness: when the witness's container does not answer in time even
// after etcdctlOnlyVia's retries (the runner's by-name stall, which has
// outlasted them), the same command is run in each data node's etcd
// container, through that node's own member, and the endpoint that answered
// is logged. It fails when none answers. A caller that needs the witness's
// own member uses etcdctlWitnessOnly.
func (c *autoCluster) etcdctlWitness(args ...string) (string, error) {
	out, err := c.etcdctlOnlyVia(c.w, args...)
	if err == nil || !etcdctlDialError(err) {
		return out, err
	}
	errs := []string{c.w.id + ": " + err.Error()}
	for _, n := range c.e.dataNodes() {
		out, nerr := c.etcdctlOnlyVia(n, args...)
		if nerr == nil {
			c.e.mon.note("etcdctl %s: the witness did not answer (%s); %s's etcd member did", args[0], strings.TrimSpace(err.Error()), n)
			return out, nil
		}
		errs = append(errs, n.id+": "+nerr.Error())
	}
	return "", fmt.Errorf("no etcd member answered (%s)", strings.Join(errs, "; "))
}

// etcdctlWitnessOnly is etcdctlWitness without the fall back to the data
// nodes' members, for a caller that needs the witness's own member (a data
// node's member may be frozen or cut at that moment).
func (c *autoCluster) etcdctlWitnessOnly(args ...string) (string, error) {
	return c.etcdctlOnlyVia(c.w, args...)
}

// etcdctlDialError reports whether err is the runner's by-name stall or a
// request that hit its deadline, as opposed to an answer from etcd.
func etcdctlDialError(err error) bool {
	m := err.Error()
	return strings.Contains(m, "context deadline exceeded") || strings.Contains(m, "DeadlineExceeded")
}

// etcdctlOnlyVia is etcdctl in n's etcd container, through n's own member
// only.
func (c *autoCluster) etcdctlOnlyVia(n *node, args ...string) (string, error) {
	full := append([]string{"etcdctl", fmt.Sprintf("--endpoints=https://%s:%d", n.member, c.e.etcdClientPort),
		"--cacert=/etc/synha-etcd/ca.crt", "--cert=/etc/synha-etcd/node.crt", "--key=/etc/synha-etcd/node.key",
		"--command-timeout=5s", "--dial-timeout=3s"}, args...)
	// A dial that does not complete within its 3 s is the runner's by-name
	// stall, not an answer from etcd (CI run 51524433076, podman,
	// TimelineCollision: one read 15 s after a container stop, while the
	// witness's etcd logged nothing wrong), and so is a request that hits its
	// 5 s deadline just after an etcd leader election (TimelineReseed, twice on
	// 2026-12-25). It is asked again, 3 attempts 5 s apart, on those messages
	// only; any other failure is returned at once. A put or delete asked
	// twice leaves the same state.
	var r cmdResult
	var err error
	for attempt := 1; ; attempt++ {
		r, err = n.cliExec(time.Minute, svcEtcd, full...)
		if err == nil && r.code != 0 {
			err = fmt.Errorf("exit %d: %s", r.code, strings.TrimSpace(r.output()))
		}
		if err == nil || attempt == 3 || !etcdctlDialError(err) {
			return r.stdout, err
		}
		time.Sleep(5 * time.Second)
	}
}

// patroniTimeline is the timeline the node's Patroni reports, 0 when its
// status has none.
func patroniTimeline(n *node) int64 {
	if r := n.mustStatus(); r.Auto != nil && r.Auto.Patroni != nil {
		return r.Auto.Patroni.Timeline
	}
	return 0
}

// firstSince describes the first of ts relative to t0, or "never".
func firstSince(t0 time.Time, ts []time.Time) string {
	if len(ts) == 0 {
		return "never"
	}
	return since(t0, ts[0])
}

// --- a slow, lossy link ------------------------------------------------------------------

// shaped is one container interface with netem on it. The agent may kill
// and start a container while the link is shaped (it fences Postgres that
// way): the started container has a new main process and a new network
// namespace, without the shaping. So every tc and nsenter call reads the
// container's PID again (livePID), and pid is the PID whose namespace holds
// the shaping.
type shaped struct {
	n        *node
	svc, dev string
	pid      string
	others   []string // the other sites' addresses, which the filters send to netem
	// match are more u32 selectors for every filter: only packets that
	// also match them go to netem (TimelineCollision's block of new TCP
	// connections, auto_timeline_lab_e2e_test.go).
	match []string
}

// tc runs tc in the network namespace of the process pid.
func (s *shaped) tc(pid string, args ...string) (cmdResult, error) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	return s.n.cli(ctx, append([]string{"unshare", "nsenter", "-t", pid, "-n", "tc"}, args...)...)
}

// install puts the shaping into the network namespace of the process pid
// (a prio qdisc whose third band has netem with spec, and one u32 filter per
// address of the other sites, with s.match), on the container's link
// interface, and makes that namespace s's.
func (s *shaped) install(pid string, spec []string) error {
	s.pid = pid
	s.dev = s.n.linkDev(s.svc, pid)
	for _, cmd := range s.cmds(spec) {
		r, err := s.tc(pid, cmd...)
		if err != nil {
			return fmt.Errorf("tc %s: %w\n%s", strings.Join(cmd, " "), err, r)
		}
		if r.code != 0 {
			return fmt.Errorf("tc %s: exit %d\n%s", strings.Join(cmd, " "), r.code, r)
		}
	}
	return nil
}

// cmds are install's tc commands for s.dev.
func (s *shaped) cmds(spec []string) [][]string {
	cmds := [][]string{
		{"qdisc", "add", "dev", s.dev, "root", "handle", "1:", "prio", "bands", "3", "priomap", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1", "1"},
		append([]string{"qdisc", "add", "dev", s.dev, "parent", "1:3", "handle", "30:", "netem"}, spec...),
	}
	for _, ip := range s.others {
		f := []string{"filter", "add", "dev", s.dev, "parent", "1:0", "protocol", "ip", "prio", "1", "u32",
			"match", "ip", "dst", ip + "/32"}
		f = append(f, s.match...)
		cmds = append(cmds, append(f, "flowid", "1:3"))
	}
	return cmds
}

// livePID is the host PID of the main process of one of the node's
// containers now. A container that the agent killed is started again within
// seconds: it waits up to a minute for one that runs.
func (n *node) livePID(svc string) (string, error) {
	var last string
	for end := time.Now().Add(time.Minute); ; time.Sleep(time.Second) {
		ctx, cancel := ctxFor(30 * time.Second)
		r, err := n.cli(ctx, "inspect", "--format", "{{.State.Pid}}", n.container(svc))
		cancel()
		pid := strings.TrimSpace(r.stdout)
		if err == nil && r.code == 0 && pid != "" && pid != "0" {
			return pid, nil
		}
		last = fmt.Sprintf("%v %s", err, strings.TrimSpace(r.output()))
		if time.Now().After(end) {
			return "", fmt.Errorf("%s: %s does not run (host PID %q): %s", n, svc, pid, last)
		}
	}
}

var (
	pingSentRE = regexp.MustCompile(`(\d+) packets transmitted, (\d+) received`)
	pingRTTRE  = regexp.MustCompile(`rtt min/avg/max/mdev = ([0-9.]+)/`)
)

// pingCount is how many echo requests verifyLink sends from each interface.
const pingCount = 4

// rtt pings dst from the interface's network namespace (the host's ping, as
// for tc) and returns the shortest round trip, the number of replies and
// ping's output.
func (s *shaped) rtt(dst string) (time.Duration, int, string) {
	// The container as it is now: one that restarted since it was shaped
	// answers fast, and verifyLink says so.
	pid, err := s.n.livePID(s.svc)
	if err != nil {
		return 0, 0, err.Error()
	}
	if pid != s.pid {
		s.n.e.logf("%s: %s restarted since it was shaped (host PID %s, now %s): its network namespace has no netem", s.n, s.svc, s.pid, pid)
	}
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := s.n.cli(ctx, "unshare", "nsenter", "-t", pid, "-n",
		"ping", "-n", "-q", "-c", strconv.Itoa(pingCount), "-i", "0.5", "-W", "8", dst)
	out := strings.TrimSpace(r.output())
	if err != nil {
		return 0, 0, err.Error() + " " + out
	}
	m := pingSentRE.FindStringSubmatch(out)
	if m == nil {
		return 0, 0, out
	}
	got, _ := strconv.Atoi(m[2])
	rm := pingRTTRE.FindStringSubmatch(out)
	if rm == nil {
		return 0, got, out
	}
	ms, _ := strconv.ParseFloat(rm[1], 64)
	return time.Duration(ms * float64(time.Millisecond)), got, out
}

// verifyLink checks that a link fault is in effect: from every shaped
// interface at once it pings the etcd container of the next site over the
// link, and it fails the test unless every interface got a reply and the
// shortest round trip of each is at least least. Each round trip crosses two
// shaped interfaces, the sender's and the receiver's, so one interface whose
// netem did not take the setting shows up as a short round trip. It returns
// the measurements for the report.
func (c *autoCluster) verifyLink(phase string, ss []*shaped, least time.Duration) string {
	nodes := c.e.nodes()
	type result struct {
		s     *shaped
		dst   string
		short time.Duration
		got   int
		out   string
	}
	results := make([]result, len(ss))
	done := make(chan struct{})
	for i, s := range ss {
		var to *node
		for j, n := range nodes {
			if n == s.n {
				to = nodes[(j+1)%len(nodes)]
			}
		}
		go func() {
			defer func() { done <- struct{}{} }()
			dst := to.linkIPs[svcEtcd]
			short, got, out := s.rtt(dst)
			results[i] = result{s: s, dst: to.id + " " + dst, short: short, got: got, out: out}
		}()
	}
	for range ss {
		<-done
	}
	var parts, bad []string
	for _, r := range results {
		parts = append(parts, fmt.Sprintf("%s %s -> %s %v (%d/%d)", r.s.n.id, r.s.svc, r.dst, r.short.Round(time.Millisecond), r.got, pingCount))
		if r.got == 0 || r.short < least {
			bad = append(bad, fmt.Sprintf("%s %s (%s) -> %s: shortest round trip %v, %d of %d replies: %s",
				r.s.n.id, r.s.svc, r.s.dev, r.dst, r.short, r.got, pingCount, r.out))
		}
	}
	if len(bad) > 0 {
		c.t().Fatalf("%s: the link fault is not in effect: every round trip over the link must take at least %v:\n%s",
			phase, least, strings.Join(bad, "\n"))
	}
	report := strings.Join(parts, ", ")
	c.e.logf("%s: round trips over the link: %s", phase, report)
	return report
}

// linkDev returns the interface of one of the node's containers that holds
// its address on the link.
func (n *node) linkDev(svc, pid string) string {
	n.e.t.Helper()
	r := n.cliMust(context.Background(), "unshare", "nsenter", "-t", pid, "-n", "ip", "-o", "-4", "addr", "show")
	for _, l := range strings.Split(r.stdout, "\n") {
		f := strings.Fields(l)
		if len(f) >= 4 && f[2] == "inet" && strings.HasPrefix(f[3], n.linkIPs[svc]+"/") {
			dev, _, _ := strings.Cut(f[1], "@")
			return dev
		}
	}
	n.e.t.Fatalf("%s: no interface of %s has the link address %s:\n%s", n, svc, n.linkIPs[svc], r.stdout)
	return ""
}

// shapeLink puts netem with spec on the link interface of every linked
// container of every site, for packets to the other sites only (a prio qdisc
// whose third band has netem, and one u32 filter per address of the other
// sites). Each packet between two sites is delayed and dropped once, by its
// sender. It returns what it shaped.
func (c *autoCluster) shapeLink(spec ...string) []*shaped {
	var out []*shaped
	for _, n := range c.e.nodes() {
		var others []string
		for _, o := range c.e.nodes() {
			if o == n {
				continue
			}
			for _, ip := range o.linkIPs {
				others = append(others, ip)
			}
		}
		for _, svc := range n.linked() {
			s := &shaped{n: n, svc: svc, others: others}
			pid, err := n.livePID(svc)
			if err == nil {
				err = s.install(pid, spec)
			}
			if err != nil {
				c.unshapeLink(append(out, s))
				c.t().Fatalf("%s: shaping %s: %v", n, svc, err)
			}
			out = append(out, s)
		}
	}
	c.e.logf("netem %s on %d link interfaces", strings.Join(spec, " "), len(out))
	return out
}

// changeLink replaces the netem settings of shapeLink's interfaces. A
// container that restarted since it was shaped is shaped again, with spec,
// in its new network namespace; the report says so.
func (c *autoCluster) changeLink(ss []*shaped, spec ...string) {
	for _, s := range ss {
		pid, err := s.n.livePID(s.svc)
		if err != nil {
			c.reportf("SlowLink: netem %s not set on %s %s: %v", strings.Join(spec, " "), s.n, s.svc, err)
			continue
		}
		if pid != s.pid {
			old := s.pid
			if err := s.install(pid, spec); err != nil {
				c.reportf("SlowLink: %s %s restarted (host PID %s, now %s); shaping it again failed: %v", s.n, s.svc, old, pid, err)
			} else {
				c.reportf("SlowLink: %s %s restarted while the link was shaped (host PID %s, now %s): shaped again with %s",
					s.n, s.svc, old, pid, strings.Join(spec, " "))
			}
			continue
		}
		if r, err := s.tc(pid, append([]string{"qdisc", "change", "dev", s.dev, "parent", "1:3", "handle", "30:", "netem"}, spec...)...); err != nil || r.code != 0 {
			c.reportf("SlowLink: tc qdisc change on %s %s failed: %v %s", s.n, s.svc, err, r.output())
		}
	}
	c.e.logf("netem changed to %s", strings.Join(spec, " "))
}

// unshapeLink removes what shapeLink added. A container that restarted since
// it was shaped has a new network namespace without it: nothing to remove.
func (c *autoCluster) unshapeLink(ss []*shaped) {
	for _, s := range ss {
		if s.pid == "" {
			continue
		}
		pid, err := s.n.livePID(s.svc)
		if err != nil {
			c.e.logf("%s: %s: %v; its shaping is not removed", s.n, s.svc, err)
			continue
		}
		if pid != s.pid {
			c.e.logf("%s: %s restarted since it was shaped (host PID %s, now %s): its network namespace has no netem", s.n, s.svc, s.pid, pid)
			continue
		}
		if r, err := s.tc(pid, "qdisc", "del", "dev", s.dev, "root"); err != nil || r.code != 0 {
			c.e.logf("%s: tc qdisc del on %s: %v %s", s.n, s.svc, err, r.output())
		}
	}
}

// raftTerm returns the highest raft term the etcd members report.
func (c *autoCluster) raftTerm() uint64 {
	out, _ := c.e.etcdctl("endpoint", "status", "-w", "json")
	var st []struct {
		Status struct {
			RaftTerm uint64 `json:"raftTerm"`
		} `json:"Status"`
	}
	_ = json.Unmarshal([]byte(out), &st)
	var term uint64
	for _, s := range st {
		term = max(term, s.Status.RaftTerm)
	}
	return term
}

// slowEdgeBack is how long the edge phase of SlowLink waits, from the moment
// it looks, for a node to serve again by itself after a stop of Synapse:
// Patroni's demotion and its promotion with the session lock it kept took
// about 20 s (deg11, deg13, deg16). Past it the cluster may stay leaderless
// while the shaping lasts (see slowEdgeRecover); that is reported, not failed.
const slowEdgeBack = 60 * time.Second

// slowEdgeRecover is how soon after the edge's shaping is removed a node
// must serve, when none did while it was on: Patroni's lock ttl of 30 s, a
// loop_wait of 10 s to notice, the promotion, and Synapse's start, with room.
const slowEdgeRecover = 2 * time.Minute

// slowLink degrades the link between the sites in steps. Up to the supported
// limit, 200 ms ± 50 ms one way with 2% loss, for three minutes: nothing may
// fail over and Synapse must not restart. At the edge, 300 ms ± 100 ms with
// 5% loss, for three minutes: Patroni may run out of its etcd retries and
// demote itself although it keeps the lock (deg11, deg13, deg16), so only
// safety is required: never two Synapses or two writable primaries (the
// invariant monitor), no acknowledged message lost, and after a stop a node
// serves again by itself within slowEdgeBack. Then 2 s of latency for two
// minutes, recording what happens. Then the link is restored and the cluster
// must return to full health by itself.
func (c *autoCluster) slowLink() {
	if !c.needPodman("SlowLink") {
		return
	}
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the link degrades")
	epoch := c.epoch
	term0 := c.raftTerm()

	c.e.mon.note("SlowLink: 200ms ± 50ms and 2%% loss between the sites")
	t0 := time.Now()
	ss := c.shapeLink("delay", "200ms", "50ms", "loss", "2%")
	shapedNow := true
	defer func() {
		if shapedNow {
			c.unshapeLink(ss)
		}
	}()
	// Each round trip crosses two interfaces, each adding 200ms ± 50ms: at
	// least 300ms. Unshaped, it is under a millisecond.
	rtt1 := c.verifyLink("SlowLink 200ms", ss, 250*time.Millisecond)
	out, _ := c.e.etcdctl("endpoint", "health", "-w", "table")
	c.e.logf("etcd endpoint health through the slow link:\n%s", out)
	hold := 3 * time.Minute
	var sampled []string
	slowShown := false
	for end := t0.Add(hold); time.Now().Before(end); time.Sleep(30 * time.Second) {
		r, _, err := ld.status()
		if err != nil {
			sampled = append(sampled, "status: "+err.Error())
			continue
		}
		reads := "store reads not reported"
		if r.Auto != nil && r.Auto.StoreReads != nil {
			sr := r.Auto.StoreReads
			reads = fmt.Sprintf("store reads %d in a minute, longest %s, %d failed, budget %s, slow %v, lease unrenewed up to %s of %s",
				sr.Reads, sr.Max, sr.Failed, sr.Budget, sr.Slow, sr.LongestGap, sr.StopAfter)
			slowShown = slowShown || sr.Slow
		}
		sampled = append(sampled, fmt.Sprintf("%s %s healthy=%v quorum %d/%d, lag %d, %s", time.Now().Format("15:04:05"), r.Node.Role,
			r.Healthy, quorumOf(r).Healthy, quorumOf(r).Total, lagOf(r, sb.id), reads))
	}
	term1 := c.raftTerm()
	ok, failed := c.wl.window(t0, time.Time{})
	st, _, rep := c.degradedReport("SlowLink", ld)
	if hasProblem(rep, "no quorum") {
		t.Errorf("SlowLink: `synha status` on %s reports no quorum while etcd keeps its leader and %s serves:\n%s", ld, ld, st)
	}
	unchanged := c.noServingChange("SlowLink", t0, epoch)
	if len(failed) > 0 {
		t.Errorf("SlowLink: the workload failed with 200ms latency and 2%% loss on the link (%d succeeded):\n%s", ok, describeSends(failed, 20))
		c.slowLinkLogs(ld, failed)
	}
	outcome := fmt.Sprintf("%s kept serving at epoch %d, no Synapse restart, no failover", ld, epoch)
	if !unchanged {
		outcome = fmt.Sprintf("%s did NOT keep serving unchanged from epoch %d (see the errors above)", ld, epoch)
	}
	c.reportf("SlowLink: %v of 200ms ± 50ms one-way latency and 2%% loss between every pair of sites (the supported limit): %s; "+
		"etcd raft term %d -> %d; %d sends, %d failed; status showed the reads slow: %v; "+
		"round trips measured after shaping: %s; leader samples: %s",
		hold, outcome, term0, term1, ok, len(failed), slowShown, rtt1, strings.Join(sampled, "; "))

	// The edge's report covers everything up to t1, when its shaping changes.
	t1 := c.slowLinkEdge(ss)
	// The 2 s phase starts from a healthy, caught-up pair. After a hand-over
	// the old leader is not a streaming standby yet, and with the new leader
	// alone on the link the 2 s phase failed over back to the un-rewound old
	// leader (CI run 51517809203, pg 17: 84 acknowledged messages lost) or
	// fenced the new leader while the old one was rewinding from it (pg 15:
	// pg_rewind hung 13 minutes). And with nothing handed over the 5% loss
	// still starves the standby: CI run 51524433076 (pg 17) entered the 2 s
	// phase with a backlog of about 7 MB, and the failover discarded 104 s of
	// acknowledged writes. So the shaping is removed for the catch-up, the
	// old leader gets to stream (rejoin only for the documented strand), and
	// the leader's own pg_stat_replication must show the standby streaming
	// within 64 KB for three reads in a row before the 2 s shaping begins.
	c.slowLinkCatchUp(ss, t0, ld)
	ld, sb = c.leader, c.leader.peer

	// 2 s of latency: recorded, not required to keep serving.
	c.e.mon.note("SlowLink: 2s latency between the sites")
	c.changeLink(ss, "delay", "2000ms")
	// The 2 s phase lasts 2 minutes from its own start, not from t1: the
	// catch-up above can take minutes.
	t2 := time.Now()
	// 2 s each way: 4 s; an interface left at 300ms ± 100ms gives about 2.3 s.
	rtt2 := c.verifyLink("SlowLink 2s", ss, 3*time.Second)
	sampled = nil
	for end := t2.Add(2 * time.Minute); time.Now().Before(end); time.Sleep(20 * time.Second) {
		var parts []string
		for _, n := range c.e.dataNodes() {
			r, _, err := n.status()
			if err != nil {
				parts = append(parts, n.id+": "+err.Error())
				continue
			}
			lease := ""
			if r.Auto != nil && r.Auto.Lease != nil {
				l := r.Auto.Lease
				lease = fmt.Sprintf(" lease epoch %d valid %v confirmed %s ago stop in %s", l.Epoch, l.Valid, l.ConfirmedAgo, l.StopIn)
			}
			if r.Auto != nil && r.Auto.StoreReads != nil {
				sr := r.Auto.StoreReads
				lease += fmt.Sprintf(" reads %d failed %d longest %s gap %s", sr.Reads, sr.Failed, sr.Max, sr.LongestGap)
			}
			parts = append(parts, fmt.Sprintf("%s %s epoch %d Synapse %v%s problems [%s]", n.id, r.Node.Role, r.Node.Epoch,
				r.Node.Synapse.Running, lease, truncate(strings.Join(r.Problems, "; "), 200)))
		}
		sampled = append(sampled, time.Now().Format("15:04:05")+" "+strings.Join(parts, " | "))
	}
	term2 := c.raftTerm()
	ok, failed = c.wl.window(t2, time.Time{})
	stops, starts := c.e.mon.synapseStopsSince(ld, t2), c.e.mon.synapseStartsSince(sb, t2)
	c.reportf("SlowLink: 2s one-way latency for 2m: %s's Synapse stopped %d time(s), %s's started %d time(s); etcd raft term %d -> %d; "+
		"workload %d sends, %s; round trips measured after the change: %s; samples: %s", ld, len(stops), sb, len(starts), term1, term2, ok,
		outage(failed), rtt2, strings.Join(sampled, "; "))

	c.e.mon.note("SlowLink: the link is restored")
	c.unshapeLink(ss)
	shapedNow = false
	healed := time.Now()
	leader := c.waitAnyLeader(5 * time.Minute)
	lost := c.verifyServes(leader, "SlowLink", func(s wlSend) bool { return leader != ld && s.via == ld.id && !s.start.Before(t1) })
	c.reportf("SlowLink: after the link was restored %s leads at epoch %d (%v later); %d acknowledged messages lost",
		leader, c.epoch, time.Since(healed).Round(time.Second), len(lost))
	c.peerSummary("SlowLink", t0, healed)
	c.slowLinkRejoinIfStranded(t0, "after the restore", nil)
	c.assertFullHealth("SlowLink")
}

// slowLinkSettle is how long, once a phase's shaping has changed, one node
// must serve at one epoch with no stop of Synapse on either node before
// SlowLink takes that node and epoch as the ones to expect: two of Patroni's
// loop_waits (10 s in the suites), so that a demotion Patroni decided while
// the link was shaped (its etcd retries run for up to retry_timeout, also
// 10 s) shows first. CI of PR 22 (degraded-b, podman, pg 15, 2026-12-27): the edge
// phase was judged with node-a serving at epoch 6; node-a's Patroni, whose
// etcd retries had run under the shaping, logged "demoting self because DCS
// is not accessible" 40 ms after the shaping was removed, promoted again with
// the session lock it kept 3 s later, and node-a served at epoch 7. The wait
// for node-a at epoch 6 then timed out after 3 minutes on a healthy cluster.
const slowLinkSettle = 20 * time.Second

// waitSettledLeader waits until exactly one data node serves (autoLeaderCond)
// at an epoch of at least floor, and that node has served at that one epoch,
// with no stop of Synapse on either data node, for slowLinkSettle. It makes
// that node c.leader with its epoch, and returns it and how long the wait
// took. Two nodes serving at once is never settled (and is the invariant
// monitor's failure); an epoch below floor is never accepted.
func (c *autoCluster) waitSettledLeader(timeout time.Duration, floor uint64) (*node, time.Duration) {
	began := time.Now()
	var cur *node
	var epoch uint64
	var from time.Time
	what := fmt.Sprintf("one data node serving at epoch %d or later, unchanged and with no stop of Synapse for %v", floor, slowLinkSettle)
	c.e.waitFor(timeout, what, func() (bool, string) {
		var serving []*node
		var at uint64
		var detail []string
		for _, n := range c.e.dataNodes() {
			r, _, err := n.status()
			if err != nil {
				detail = append(detail, n.id+": "+err.Error())
				continue
			}
			ok, why := autoLeaderCond(0)(r)
			if ok && r.Node.Epoch < floor {
				ok, why = false, fmt.Sprintf("epoch %d, below %d", r.Node.Epoch, floor)
			}
			if ok {
				serving, at = append(serving, n), r.Node.Epoch
				continue
			}
			detail = append(detail, fmt.Sprintf("%s: %s at epoch %d: %s", n.id, r.Node.Role, r.Node.Epoch, truncate(why, 300)))
		}
		now := time.Now()
		if len(serving) != 1 {
			cur = nil
			return false, fmt.Sprintf("%d nodes serve; %s", len(serving), strings.Join(detail, " | "))
		}
		if serving[0] != cur || at != epoch {
			cur, epoch, from = serving[0], at, now
		}
		for _, n := range c.e.dataNodes() {
			if s := c.e.mon.synapseStopsSince(n, from); len(s) > 0 {
				last := s[len(s)-1]
				from = last.Add(time.Nanosecond)
				return false, fmt.Sprintf("%s serves at epoch %d, but %s's Synapse stopped at %s", cur, epoch, n, c.e.mon.rel(last))
			}
		}
		if held := now.Sub(from); held < slowLinkSettle {
			return false, fmt.Sprintf("%s serves at epoch %d, unchanged for %v so far", cur, epoch, held.Round(time.Second))
		}
		return true, ""
	})
	c.leader, c.epoch = cur, epoch
	return cur, time.Since(began)
}

// slowLinkSettled waits for the cluster to settle after a change of the
// shaping (waitSettledLeader, from the node and epoch last recorded) and
// returns the node that serves. When the serving node or its epoch moved
// since they were recorded, the node now serving must at once show every
// acknowledged message, with none newly excused, and the move is reported
// with both epochs. The move came after the phase that was judged: the edge
// phase excuses only what its old leader acknowledged during the edge, and
// holds that to maximum_lag_on_failover (slowLinkHandover); a loss in a later
// move is not excused.
func (c *autoCluster) slowLinkSettled(when string) *node {
	prev, prevEpoch := c.leader, c.epoch
	ld, took := c.waitSettledLeader(3*time.Minute+slowLinkSettle, prevEpoch)
	if ld == prev && c.epoch == prevEpoch {
		return ld
	}
	c.verifyServes(ld, "SlowLink "+when, nil)
	c.reportf("SlowLink: %s, the serving node moved after it was recorded: %s at epoch %d then, %s at epoch %d once settled "+
		"(the same node at the same epoch with no stop of Synapse for %v, %v after the wait began); %s serves every acknowledged "+
		"message, none newly excused", when, prev, prevEpoch, ld, c.epoch, slowLinkSettle, took.Round(time.Second), ld)
	return ld
}

// slowLinkRejoinIfStranded gives the old leader the 5 minutes assertFullHealth
// gives a standby to stream again. When it does not, and only when the logs
// show the documented double-promotion strand, it runs `synha rejoin` on it
// (docs/auto-runbooks.md, "A replica cannot catch up") and requires that it
// streams within the same 5 minutes afterwards. The strand: during the edge
// phase the node that took over lost the store too, demoted itself and
// promoted again, so the old leader's pg_rewind found no common ancestor with
// the second timeline and its Postgres stays in recovery. CI run 51507807334
// (podman, pg 17): node-a "starting" for 5 minutes after node-b promoted on
// timelines 5 and 6, and "pg_rewind: error: could not find common ancestor of
// the source and target cluster's timelines" at every retry. Any other reason
// for not streaming still fails, in assertFullHealth.
//
// The node that leads and its epoch are taken once the cluster has settled
// after the shaping changed (slowLinkSettled), not from before. edgeFrom is
// the node that served before the edge phase, for the report; nil after the
// restore.
func (c *autoCluster) slowLinkRejoinIfStranded(since time.Time, when string, edgeFrom *node) {
	t := c.t()
	ld := c.slowLinkSettled(when)
	sb := ld.peer
	handedOver := edgeFrom != nil && edgeFrom != ld
	cond := autoStandbyCond(c.epoch)
	began := time.Now()
	deadline := began.Add(5 * time.Minute)
	why := "no status read"
	for {
		if rep, _, err := sb.status(); err == nil {
			ok, w := cond(rep)
			if ok {
				if when != "after the restore" {
					after := "after the edge phase (the leader did not change)"
					if handedOver {
						after = "after the edge phase (the leader changed)"
					}
					c.reportf("SlowLink: %s, %s streams from %s again %v %s (no rejoin needed)", when, sb, ld,
						time.Since(began).Round(time.Second), after)
				}
				return
			}
			why = w
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Second)
	}
	logsOf := func(n *node) string {
		ctx, cancel := ctxFor(time.Minute)
		defer cancel()
		r, _ := n.cli(ctx, "logs", "--since", since.Format(time.RFC3339Nano), n.container(svcPostgres))
		return r.output()
	}
	promotions := strings.Count(logsOf(ld), "promoted self to leader by acquiring session lock")
	noAncestor := strings.Contains(logsOf(sb), "could not find common ancestor of the source and target cluster's timelines")
	if promotions < 2 || !noAncestor {
		// Not the documented strand: before the 2 s phase this fails here;
		// after the restore assertFullHealth fails with the reason.
		if when != "after the restore" {
			t.Fatalf("SlowLink: %s, %s is not streaming from %s after 5m (%s) and the logs do not show the double-promotion "+
				"strand (%s promoted %d time(s), \"could not find common ancestor\" on %s: %v)", when, sb, ld, why, ld, promotions, sb, noAncestor)
		}
		c.reportf("SlowLink: %s is not streaming 5m after the restore and the logs do not show the double-promotion strand "+
			"(%s promoted %d time(s) since the scenario began, \"could not find common ancestor\" on %s: %v)", sb, ld, promotions, sb, noAncestor)
		return
	}
	c.e.mon.note("SlowLink: synha rejoin on %s (double promotion)", sb)
	rj := time.Now()
	r := sb.synhaOK("rejoin", "--yes")
	if !strings.Contains(r.stdout, "Rejoined as a streaming standby of "+ld.id) {
		t.Fatalf("SlowLink: unexpected rejoin output after the double promotion:\n%s", r)
	}
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	c.reportf("SlowLink: rejoin was needed (double promotion): %s was not streaming after 5m (%s), %s had promoted %d times "+
		"since the scenario began and pg_rewind on %s found no common ancestor; `synha rejoin --yes` made it a streaming standby %v later "+
		"(%v after the wait began)",
		sb, when, ld, promotions, sb, time.Since(rj).Round(time.Second), time.Since(began).Round(time.Second))
}

// slowLinkCatchUpMax bounds the catch-up before the 2 s phase, which runs with
// the shaping removed. The shaped link was the problem: at the supported limit
// (200 ms ± 50 ms each way, 2% loss) one TCP stream carries about 58 KB/s while
// the workload writes about 47 KB/s, so the 18 MB backlog the edge phase left
// (CI run of 2026-12-25, pg 17: "catchup", lag 18748784 after 10 minutes) never
// drained. Unshaped, the link carries far more than the workload writes and
// even a pg_rewind of the old leader takes seconds.
const slowLinkCatchUpMax = 10 * time.Minute

// slowLinkCatchUpLag and slowLinkCatchUpReads are what "caught up" means for
// the 2 s phase: the leader's pg_stat_replication lists the standby as
// streaming with lag under 64 KB (a few seconds of the workload's WAL, far
// under the 16 MiB failover bound, so a failover then loses at most a few
// messages) on 3 reads 5 s apart (two Patroni loops, so one lucky reading is
// not enough).
const (
	slowLinkCatchUpLag   = 64 * 1024
	slowLinkCatchUpReads = 3
)

// slowLinkCatchUp prepares the 2 s phase (see slowLink): the shaping is removed,
// the cluster settles, the old leader streams again (slowLinkRejoinIfStranded,
// with its rejoin fallback), and the leader's own view must show the standby
// streaming and caught up. It reports how long that took and the peak lag.
// edgeFrom is the node that served before the edge phase.
func (c *autoCluster) slowLinkCatchUp(ss []*shaped, t0 time.Time, edgeFrom *node) {
	t := c.t()
	began := time.Now()
	// The catch-up is a precondition of the 2 s phase, not the thing under test:
	// the edge phase left a backlog the supported link cannot drain while the
	// workload keeps writing. Netem stays installed with no delay and no loss,
	// and the 2 s phase changes it again.
	c.e.mon.note("SlowLink: shaping removed until the standby has caught up")
	c.changeLink(ss, "delay", "0ms")
	c.slowLinkRejoinIfStranded(t0, "before the 2 s phase", edgeFrom)
	ld, sb := c.leader, c.leader.peer
	var peak int64
	good := 0
	var last string
	for deadline := time.Now().Add(slowLinkCatchUpMax); ; time.Sleep(5 * time.Second) {
		lag, state := int64(-1), "no status"
		if r, _, err := ld.status(); err == nil {
			state = "standby not listed by the leader"
			for _, ri := range r.Node.Postgres.Replicas {
				if ri.Name == sb.id {
					lag, state = ri.LagBytes, ri.State
				}
			}
		}
		if lag > peak {
			peak = lag
		}
		last = fmt.Sprintf("%s: state %q, lag %d", time.Now().Format("15:04:05"), state, lag)
		if state == "streaming" && lag >= 0 && lag < slowLinkCatchUpLag {
			if good++; good >= slowLinkCatchUpReads {
				break
			}
		} else {
			good = 0
		}
		if time.Now().After(deadline) {
			t.Fatalf("SlowLink: %s was not caught up on %s's view within %v with the shaping removed (last reading %s; peak lag %d)",
				sb, ld, slowLinkCatchUpMax, last, peak)
		}
	}
	c.reportf("SlowLink: before the 2 s phase %s was streaming from %s with lag under %d bytes on %d reads 5 s apart after %v with the shaping removed for the catch-up wait; peak lag %d bytes; last reading %s",
		sb, ld, slowLinkCatchUpLag, slowLinkCatchUpReads, time.Since(began).Round(time.Second), peak, last)
}

// slowLinkLogs logs what ld's Postgres (Patroni) and agent said from 40 s
// before the first burst of failed sends: who stopped first, Patroni (a
// demotion; Postgres read-only before Synapse stops) or the agent (its
// lease; Synapse first).
func (c *autoCluster) slowLinkLogs(ld *node, failed []wlSend) {
	t := c.t()
	// The first burst, not a lone send lost to the link.
	at := failed[0].start
	for i := 0; i+1 < len(failed); i++ {
		if failed[i+1].start.Sub(failed[i].start) < time.Second {
			at = failed[i].start
			break
		}
	}
	from := at.Add(-40 * time.Second)
	for _, svc := range []string{svcPostgres, svcAgent} {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := ld.cli(ctx, "logs", "--since", from.Format(time.RFC3339), "--until",
			at.Add(20*time.Second).Format(time.RFC3339), ld.container(svc))
		cancel()
		var keep []string
		for _, l := range strings.Split(r.output(), "\n") {
			if strings.Contains(l, "WARN") || strings.Contains(l, "ERROR") || strings.Contains(l, "demot") ||
				strings.Contains(l, "lock") || strings.Contains(l, "promot") || strings.Contains(l, "DCS") {
				keep = append(keep, l)
			}
		}
		t.Logf("SlowLink: %s's %s log from 40s before the failed sends at %s:\n%s", ld, svc, at.Format("15:04:05.000"), lastLines(strings.Join(keep, "\n"), 60))
	}
}

// slowLinkEdge holds the link at the edge, 300 ms ± 100 ms one way with 5%
// loss, for three minutes and requires safety only (see slowLink). The
// shaping stays on until slowLink changes it at the time this returns, so
// what the edge brings about after the hold is judged here too: in d44-deg2
// Patroni demoted itself 1.8 s after the hold and Synapse was down for 33 s,
// and a report made at the hold's end said neither. It waits until no stop
// of Synapse on either node is left without a start after it and a node
// serves, then reports whether Patroni demoted itself and how long Synapse
// was down up to that moment, and leaves c.leader and c.epoch at the node
// that serves.
func (c *autoCluster) slowLinkEdge(ss []*shaped) (end time.Time) {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	epoch := c.epoch
	c.e.mon.note("SlowLink edge: 300ms ± 100ms and 5%% loss between the sites")
	te := time.Now()
	c.changeLink(ss, "delay", "300ms", "100ms", "loss", "5%")
	// Each round trip crosses two interfaces, each adding 300ms ± 100ms: at
	// least 400ms; one left at 200ms ± 50ms gives at least 350ms.
	rtt := c.verifyLink("SlowLink edge 300ms", ss, 300*time.Millisecond)
	hold := 3 * time.Minute
	// Both nodes' replication state every edgeSampleEvery through the hold:
	// the last reading of each before its agent stops answering is what the
	// hand-over below is judged against.
	var samples []edgeSample
	for next := time.Now(); time.Now().Before(te.Add(hold)); time.Sleep(time.Second) {
		if !time.Now().Before(next) {
			for _, n := range []*node{ld, sb} {
				samples = append(samples, c.takeEdgeSample(n))
			}
			next = time.Now().Add(edgeSampleEvery)
		}
	}
	// Every stop of Synapse, on either node, is followed by a start on either
	// node within slowEdgeBack. A stop late in the hold or after it is waited
	// for, and so is one that comes meanwhile.
	var down time.Duration
	var downs []string
	var leaderless []string
	var shapingOff time.Time
	handled := map[*node]int{}
	pending := func() bool {
		for _, n := range []*node{ld, sb} {
			if len(c.e.mon.synapseStopsSince(n, te)) > handled[n] {
				return true
			}
		}
		return false
	}
	settle := func() {
		for pending() {
			for _, n := range []*node{ld, sb} {
				stops := c.e.mon.synapseStopsSince(n, te)
				for _, stop := range stops[handled[n]:] {
					var back time.Time
					served := func() (bool, string) {
						for _, m := range []*node{ld, sb} {
							for _, s := range c.e.mon.synapseStartsSince(m, stop) {
								if back.IsZero() || s.Before(back) {
									back = s
								}
							}
						}
						return !back.IsZero(), "no Synapse start yet"
					}
					what := "a node serves again after the stop at " + c.e.mon.rel(stop)
					// While the shaping is on, no node serving is allowed (D50:
					// the demoted old leader is restarted at once with all its
					// WAL, and while it cannot reach etcd the other node sees
					// it ahead and does not promote; nothing is lost). The
					// wait is slowEdgeBack from now, not from the stop, which
					// may be long past; then the shaping is removed, and a node
					// must serve within slowEdgeRecover of that.
					if shapingOff.IsZero() {
						for end := time.Now().Add(slowEdgeBack); ; time.Sleep(500 * time.Millisecond) {
							if ok, _ := served(); ok || time.Now().After(end) {
								break
							}
							if c.e.beforePoll != nil {
								c.e.beforePoll()
							}
						}
						if back.IsZero() {
							c.e.mon.note("SlowLink edge: no node serves; shaping removed")
							c.changeLink(ss, "delay", "0ms")
							shapingOff = time.Now()
						}
					}
					if back.IsZero() {
						c.e.waitFor(slowEdgeRecover, what+" and the shaping was removed at "+c.e.mon.rel(shapingOff), served)
					}
					if !shapingOff.IsZero() && back.After(shapingOff.Add(slowEdgeRecover)) {
						t.Errorf("SlowLink edge: no node served until %s, more than %v after the shaping was removed at %s",
							c.e.mon.rel(back), slowEdgeRecover, c.e.mon.rel(shapingOff))
					}
					if !shapingOff.IsZero() && back.After(shapingOff) {
						leaderless = append(leaderless, fmt.Sprintf("after the stop at %s no node served for %v while the shaping was on, "+
							"and %v after it was removed", c.e.mon.rel(stop), shapingOff.Sub(stop).Round(time.Second), back.Sub(shapingOff).Round(100*time.Millisecond)))
					}
					down += back.Sub(stop)
					downs = append(downs, fmt.Sprintf("%s at %s for %v", n, c.e.mon.rel(stop), back.Sub(stop).Round(100*time.Millisecond)))
				}
				handled[n] = len(stops)
			}
		}
	}
	// Who serves: the node whose Synapse runs, once no stop is pending; a
	// stop while its messages are read is waited for in turn.
	var cur *node
	var lost []wlSend
	var lostAll []wlSend
	for {
		settle()
		cur = ld
		if !c.e.mon.synapseRunning(ld) && c.e.mon.synapseRunning(sb) {
			cur = sb
		}
		c.leader = cur
		c.epoch = cur.mustStatus().Node.Epoch
		// Safety at the edge: the node that served before keeps or regains
		// the lead and loses nothing. Only when the other node serves is
		// what the old leader acknowledged and the standby had not received
		// excused, as in the 2 s phase; slowLinkHandover then holds that loss
		// to the design's bound.
		var allow func(wlSend) bool
		if cur != ld {
			allow = func(s wlSend) bool { return s.via == ld.id && !s.start.Before(te) }
		}
		lost = c.verifyServesTolerating(cur, "SlowLink edge", allow, 2*time.Minute)
		lostAll = append(lostAll, lost...)
		if !pending() {
			break
		}
	}
	end = time.Now()
	// Patroni's own account of a demotion, on either node, while the edge's
	// shaping was on.
	var demotions []string
	pgLogs := map[*node]string{}
	for _, n := range []*node{ld, sb} {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := n.cli(ctx, "logs", "--since", te.Format(time.RFC3339Nano), "--until", end.Format(time.RFC3339Nano), n.container(svcPostgres))
		cancel()
		pgLogs[n] = r.output()
		for _, l := range strings.Split(r.output(), "\n") {
			if strings.Contains(l, "demoting self because DCS is not accessible") {
				demotions = append(demotions, n.id+": "+l)
			}
		}
	}
	// The agent's demote cap (D50), reported: a cut ends such a shutdown
	// after its shutdown checkpoint, so the restart that follows should
	// show no crash recovery ("automatic recovery in progress"; a kill by
	// the watchdog in the phase shows it too).
	var cuts []string
	var cutNodes []string
	for _, n := range []*node{ld, sb} {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := n.cli(ctx, "logs", "--since", te.Format(time.RFC3339Nano), "--until", end.Format(time.RFC3339Nano), n.container(svcAgent))
		cancel()
		mine := 0
		for _, l := range strings.Split(r.output(), "\n") {
			// The cut's own line, not "could not cut ...".
			if strings.Contains(l, "cut Patroni's shutdown of this primary short: immediate shutdown") {
				cuts = append(cuts, n.id+": "+l)
				mine++
			}
		}
		if mine > 0 {
			cutNodes = append(cutNodes, fmt.Sprintf("%s %d (crash recovery in its Postgres log in the phase: %v)", n, mine,
				strings.Contains(pgLogs[n], "automatic recovery in progress")))
		}
	}
	ok, failed := c.wl.window(te, end)
	demoted := "Patroni did not demote itself"
	if len(demotions) > 0 {
		demoted = fmt.Sprintf("Patroni demoted itself %d time(s) (\"DCS is not accessible\"), first: %s", len(demotions),
			truncate(demotions[0], 160))
	}
	if len(cuts) > 0 {
		demoted += fmt.Sprintf("; the agent cut the shutdown short %d time(s) (D50: %s), first: %s", len(cuts),
			strings.Join(cutNodes, ", "), truncate(cuts[0], 200))
	} else if len(demotions) > 0 {
		demoted += "; the agent did not cut a shutdown short"
	}
	synapse := "Synapse did not stop"
	if len(downs) > 0 {
		synapse = fmt.Sprintf("Synapse was down %v in all (%s)", down.Round(100*time.Millisecond), strings.Join(downs, ", "))
	}
	if len(leaderless) > 0 {
		ahead := 0
		for _, l := range pgLogs {
			ahead += strings.Count(l, "is ahead of my wal position")
		}
		synapse += fmt.Sprintf("; LEADERLESS while the shaping was on (allowed, D50: no promotion while the old leader's WAL is ahead): %s; "+
			"the standby's Patroni logged \"ahead of my wal position\" %d time(s)", strings.Join(leaderless, "; "), ahead)
	}
	c.reportf("SlowLink edge: %v of 300ms ± 100ms one-way latency and 5%% loss (beyond the supported limit; safety only), "+
		"judged until the shaping changed %v after the hold: %s; Patroni's demotions and promotions in all: %s; %s; %s serves at epoch %d (before: %s at %d); workload %d sends, %s; "+
		"%d acknowledged messages lost; round trips: %s",
		hold, end.Sub(te.Add(hold)).Round(100*time.Millisecond), demoted, patroniEvents(te, pgLogs), synapse, cur, c.epoch, ld, epoch, ok, outage(failed), len(lostAll), rtt)
	c.slowLinkHandover(te, ld, sb, cur, samples, lostAll, pgLogs)
	return end
}

// edgeSampleEvery is how often the edge phase reads both nodes' replication
// state: several readings before a demotion within the 3 minute hold, and
// not so often that the agents are loaded.
const edgeSampleEvery = 10 * time.Second

// edgeSample is one node's replication state as its agent reported it.
type edgeSample struct {
	at        time.Time
	node      string
	role      string
	recovery  bool
	streaming bool
	recvLSN   string
	curLSN    string
	state     string // the standby's state as the primary sees it
	lag       int64  // the standby's lag in bytes as the primary sees it, -1 if not shown
	err       string
}

func (c *autoCluster) takeEdgeSample(n *node) edgeSample {
	s := edgeSample{at: time.Now(), node: n.id, lag: -1}
	r, _, err := n.status()
	if err != nil {
		s.err = err.Error()
		return s
	}
	pg := r.Node.Postgres
	s.role, s.recovery, s.streaming, s.recvLSN, s.curLSN = r.Node.Role, pg.InRecovery, pg.Streaming, pg.ReceiveLSN, pg.CurrentLSN
	for _, ri := range pg.Replicas {
		if ri.Name == n.peer.id {
			s.state, s.lag = ri.State, ri.LagBytes
		}
	}
	if s.lag < 0 {
		s.lag = lagOf(r, n.peer.id)
	}
	return s
}

// String shows the reading relative to the start of the edge.
func (s edgeSample) String(te time.Time) string {
	at := s.at.Sub(te).Round(time.Second)
	switch {
	case s.err != "":
		return fmt.Sprintf("+%s %s: no status (%s)", at, s.node, truncate(s.err, 60))
	case s.recovery:
		return fmt.Sprintf("+%s %s standby streaming=%v receive %s", at, s.node, s.streaming, s.recvLSN)
	}
	return fmt.Sprintf("+%s %s %s at %s, standby %q lag %d", at, s.node, s.role, s.curLSN, s.state, s.lag)
}

var (
	lsnPattern    = `([0-9A-Fa-f]+/[0-9A-Fa-f]+)`
	redoDoneRE    = regexp.MustCompile(`redo done at ` + lsnPattern)
	recoveryAtRE  = regexp.MustCompile(`consistent recovery state reached at ` + lsnPattern)
	localLSNRE    = regexp.MustCompile(`Local timeline=\d+ lsn=` + lsnPattern)
	patroniTimeRE = regexp.MustCompile(`(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),(\d{3}) `)
)

// lsnBytes turns "X/Y" into a byte position.
func lsnBytes(s string) (uint64, bool) {
	hi, lo, ok := strings.Cut(s, "/")
	if !ok {
		return 0, false
	}
	h, err1 := strconv.ParseUint(hi, 16, 32)
	l, err2 := strconv.ParseUint(lo, 16, 32)
	return h<<32 | l, err1 == nil && err2 == nil
}

// patroniLineTime is the time Patroni stamped on a log line (UTC in the
// containers), or zero.
func patroniLineTime(line string) time.Time {
	m := patroniTimeRE.FindStringSubmatch(line)
	if m == nil {
		return time.Time{}
	}
	t, err := time.ParseInLocation("2006-01-02 15:04:05.000", m[1]+"."+m[2], time.UTC)
	if err != nil {
		return time.Time{}
	}
	return t
}

// lastLineTime is the Patroni time of the last line in log that has the text.
func lastLineTime(log, text string) time.Time {
	var at time.Time
	for _, l := range strings.Split(log, "\n") {
		if strings.Contains(l, text) {
			at = patroniLineTime(l)
		}
	}
	return at
}

// patroniEvents lists every Patroni demotion for a lost store and every
// promotion by the lock in the nodes' logs, in time order, relative to te:
// "node-a demoted +1m5s, node-a promoted +1m30s, ...".
func patroniEvents(te time.Time, logs map[*node]string) string {
	type ev struct {
		at   time.Time
		text string
	}
	var evs []ev
	for n, log := range logs {
		for _, l := range strings.Split(log, "\n") {
			what := ""
			switch {
			case strings.Contains(l, "demoting self because DCS is not accessible"):
				what = "demoted"
			case strings.Contains(l, "promoted self to leader"):
				what = "promoted"
			default:
				continue
			}
			at := patroniLineTime(l)
			evs = append(evs, ev{at, fmt.Sprintf("%s %s +%s", n.id, what, at.Sub(te).Round(time.Second))})
		}
	}
	sort.Slice(evs, func(i, j int) bool { return evs[i].at.Before(evs[j].at) })
	var out []string
	for _, e := range evs {
		out = append(out, e.text)
	}
	if len(out) == 0 {
		return "none"
	}
	return strings.Join(out, ", ")
}

// slowLinkHandover judges the edge phase when the other node ended up
// serving: the old leader's Patroni demoted itself, the standby took the lock
// and what it had not received is gone (design: asynchronous failover). The
// design bounds that loss by maximum_lag_on_failover, so the WAL the old
// leader had and the standby did not must not exceed it; and the standby
// must have been streaming at its last reading, because a standby that had
// stopped receiving and took over is the timeline and hung-walreceiver
// family (D45), not this one. The report gives the lag readings, the
// discarded WAL, the seconds of acknowledged writes lost and how long the
// old leader's shutdown took, from its demotion to the standby's promotion.
func (c *autoCluster) slowLinkHandover(te time.Time, ld, sb, cur *node, samples []edgeSample, lost []wlSend, logs map[*node]string) {
	t := c.t()
	if cur == ld {
		return
	}
	var parts []string
	var lastStandby *edgeSample
	// sb may have led once and demoted itself before it led for good; its
	// readings after that first promotion are of a node that was no longer
	// the standby whose streaming is being judged.
	var firstPromote time.Time
	for _, l := range strings.Split(logs[sb], "\n") {
		if strings.Contains(l, "promoted self to leader by acquiring session lock") {
			firstPromote = patroniLineTime(l)
			break
		}
	}
	for i := range samples {
		parts = append(parts, samples[i].String(te))
		if !firstPromote.IsZero() && !samples[i].at.Before(firstPromote) {
			continue
		}
		if samples[i].err == "" && samples[i].node == sb.id && samples[i].recovery {
			lastStandby = &samples[i]
		}
	}
	// The old leader's shutdown that the standby's promotion answers is the
	// LAST demotion before that promotion: with the link at the edge the old
	// leader can demote, win the lock back and demote again before the
	// standby promotes (CI run 51524433076, pg 15: two demotions, the first
	// stopped at 0/44EA750 and the second at 0/4BB9DE8; the report took the
	// first and printed 120 bytes for 335 lost messages). Where it stopped is
	// the first "consistent recovery state reached at" after that demotion
	// (its restart as a standby reports the position).
	promoteAt := lastLineTime(logs[sb], "promoted self to leader by acquiring session lock")
	ldLines := strings.Split(logs[ld], "\n")
	demoteIdx := -1
	for i, l := range ldLines {
		if strings.Contains(l, "demoting self because DCS is not accessible") {
			if at := patroniLineTime(l); promoteAt.IsZero() || at.IsZero() || at.Before(promoteAt) {
				demoteIdx = i
			}
		}
	}
	demoteAt := time.Time{}
	if demoteIdx >= 0 {
		demoteAt = patroniLineTime(ldLines[demoteIdx])
	}
	var discarded int64 = -1
	var how string
	if m := redoDoneRE.FindAllStringSubmatch(logs[sb], -1); len(m) > 0 && demoteIdx >= 0 {
		promoted, ok1 := lsnBytes(m[len(m)-1][1])
		var final uint64
		var ok2 bool
		var at string
		after := strings.Join(ldLines[demoteIdx:], "\n")
		if m := recoveryAtRE.FindStringSubmatch(after); m != nil {
			final, ok2 = lsnBytes(m[1])
			at = m[1]
		} else if m := localLSNRE.FindStringSubmatch(after); m != nil {
			final, ok2 = lsnBytes(m[1])
			at = m[1]
		}
		if ok1 && ok2 {
			discarded = 0
			if final > promoted {
				discarded = int64(final - promoted)
			}
			how = fmt.Sprintf("%s stopped at %s after its last demotion before the promotion, %s promoted at %s", ld, at, sb, m[len(m)-1][1])
		}
	}
	var lostSpan time.Duration
	if len(lost) > 0 {
		first, last := lost[0].start, lost[0].end
		for _, s := range lost {
			if s.start.Before(first) {
				first = s.start
			}
			if s.end.After(last) {
				last = s.end
			}
		}
		lostSpan = last.Sub(first)
	}
	shutdown := "unknown (no demotion or promotion line in the logs)"
	if !demoteAt.IsZero() && !promoteAt.IsZero() {
		shutdown = promoteAt.Sub(demoteAt).Round(100 * time.Millisecond).String()
	}
	maxLag := ld.autoConfig().Auto.Patroni.MaximumLagOnFailover
	discardedText := "not readable from the logs"
	if discarded >= 0 {
		discardedText = fmt.Sprintf("%d bytes (%s; maximum_lag_on_failover %d)", discarded, how, maxLag)
	}
	c.reportf("SlowLink edge hand-over: %s serves instead of %s; %d acknowledged messages lost, spanning %s of writes; discarded WAL: %s; "+
		"%s's shutdown, from its last demotion before %s's promotion to that promotion: %s; replication samples: %s",
		cur, ld, len(lost), lostSpan.Round(100*time.Millisecond), discardedText, ld, sb, shutdown, strings.Join(parts, "; "))
	if discarded > maxLag {
		t.Errorf("SlowLink edge: %s took over and %d bytes of WAL were discarded (%s), more than maximum_lag_on_failover (%d): "+
			"Patroni must not promote a standby that far behind", sb, discarded, how, maxLag)
	}
	switch {
	case lastStandby == nil:
		t.Errorf("SlowLink edge: no reading of %s as a standby during the hold, so whether it was streaming is unknown; samples: %s",
			sb, strings.Join(parts, "; "))
	case !lastStandby.streaming:
		t.Errorf("SlowLink edge: %s was not streaming at its last reading as a standby before its first promotion (%s): a standby that had stopped receiving "+
			"and took over is the timeline family (D45), not asynchronous loss", sb, lastStandby.String(te))
	}
}

// --- etcd loses all its data (D11.7) -----------------------------------------------------

// guardSummary is the start guard's "this data directory: ..." line, and
// the reason it waits.
type guardSummary struct {
	line  string
	waits string
	auto.GuardSummary
}

// guardSummaryOf waits for the start guard's summary of the node's data
// directory in the Postgres container's log since t.
func (c *autoCluster) guardSummaryOf(n *node, since time.Time) guardSummary {
	var g guardSummary
	c.e.waitFor(2*time.Minute, n.id+"'s start guard describes its data directory", func() (bool, string) {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := n.cli(ctx, "logs", "--since", since.Format(time.RFC3339), n.container(svcPostgres))
		cancel()
		g = guardSummary{}
		for _, l := range strings.Split(r.output(), "\n") {
			if _, rest, ok := strings.Cut(l, "synha-guard: Patroni not started: "); ok {
				g.waits = rest
			}
			if _, rest, ok := strings.Cut(l, "synha-guard: this data directory: "); ok {
				g.line = rest
			}
		}
		return g.line != "" && g.waits != "", lastLines(r.output(), 5)
	})
	parsed, err := auto.ParseGuardSummary(g.line)
	if err != nil {
		c.e.t.Fatalf("%s: %v", n, err)
	}
	g.GuardSummary = parsed
	return g
}

// wipeVolume removes everything in one of the node's volumes, through a
// short-lived container of the agent's image (the volume's files belong to
// the containers' users). The containers that use it must be stopped.
func (c *autoCluster) wipeVolume(n *node, vol string) {
	image := strings.TrimSpace(n.cliMust(context.Background(), "inspect", "--format", "{{.Config.Image}}", n.container(svcAgent)).stdout)
	n.cliMust(context.Background(), "run", "--rm", "--name", n.prefix+"e2e-wipe", "--user", "0", "--entrypoint", "sh",
		"-v", vol+":/wipe", image, "-c", "rm -rf /wipe/* /wipe/.[!.]* && ls -A /wipe | wc -l")
}

// wholeEtcdLost empties every etcd member's data while the cluster runs and
// follows the runbook "Restore after losing etcd entirely" from its first
// step, command by command: Patroni is stopped on both data nodes before
// anything else, etcd is removed, reset and started again empty, the agents
// hold the new store as lost (Synapse and the Postgres containers stay
// stopped) until `accept-store` on both, then Postgres starts, the guards
// wait, and `bootstrap restore` on the node the runbook's rules choose
// creates the cluster again from its data.
func (c *autoCluster) wholeEtcdLost() {
	// Both data nodes' Postgres is down inside running containers while the
	// guards wait (up to a minute here), and Patroni restarts it while it
	// demotes: at the monitor's documented 0.4 helpers a second per node
	// that is about 50 more than the usual allowance of 40.
	stopConmon := c.watchConmon("WholeEtcdLost")
	defer stopConmon()
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before etcd is lost")
	epochBefore := c.epoch
	cluster := ld.autoConfig().Auto.Cluster
	lease := ld.autoConfig().Auto.ServeLease

	// The fault: every member's etcd stops, and its data is gone. The
	// containers and volumes stay, as after losing the disk below etcd, so
	// that the runbook's first step runs as written.
	c.e.mon.note("WholeEtcdLost: every etcd member stops and loses its data")
	t0 := time.Now()
	// The lease is measured from the moment the second member is down: until
	// then the cluster has quorum and the leader's reads are answered. (Each
	// `compose stop etcd` takes about 10 s.)
	var quorumGone time.Time
	for i, n := range c.e.nodes() {
		n.composeMust("stop", svcEtcd)
		if i == 1 {
			quorumGone = time.Now()
		}
	}
	for _, n := range c.e.nodes() {
		c.wipeVolume(n, n.volumeOf(svcEtcd, auto.EtcdDataDir))
	}
	gone := time.Now()
	var synStop, pgStop time.Time
	c.e.waitFor(3*time.Minute, ld.id+" stops serving without etcd", func() (bool, string) {
		var ok1, ok2 bool
		synStop, ok1 = c.e.mon.synapseStoppedAt(ld)
		pgStop, ok2 = c.e.mon.writableEndedAt(ld)
		ok1, ok2 = ok1 && !synStop.Before(t0), ok2 && !pgStop.Before(t0)
		return ok1 && ok2, fmt.Sprintf("Synapse down %v, Postgres not writable %v", ok1, ok2)
	})
	c.reportf("WholeEtcdLost: etcd stopped and emptied on all three nodes in %v (quorum lost %s); %s stopped Synapse %s and its "+
		"Postgres was not writable %s after etcd began to stop (serving lease %v, ttl %v)", gone.Sub(t0).Round(time.Millisecond),
		since(t0, quorumGone), ld, since(t0, synStop), since(t0, pgStop), lease, c.ttl)
	if synStop.Sub(quorumGone) > lease+5*time.Second {
		t.Errorf("WholeEtcdLost: %s's Synapse ran %v after etcd lost quorum, longer than the serving lease %v and 5s for the stops",
			ld, synStop.Sub(quorumGone).Round(time.Millisecond), lease)
	}
	// "Before you start", 1: quorum is lost on every node.
	for _, n := range c.e.nodes() {
		st, check, rep := c.degradedReport("WholeEtcdLost", n)
		if st.code != 1 || !hasProblem(rep, "no quorum") {
			t.Errorf("WholeEtcdLost: `synha status` on %s without etcd must exit 1 and say that the store has no quorum:\n%s", n, st)
		}
		if check.code != 1 || !regexp.MustCompile(`etcd quorum\s+FAIL`).MatchString(check.stdout) {
			t.Errorf("WholeEtcdLost: `synha auto check` on %s without etcd must FAIL on the quorum:\n%s", n, check)
		}
	}

	// Step 1: Patroni first, on both data nodes; then etcd and its data on
	// all three.
	c.e.mon.note("WholeEtcdLost: runbook step 1")
	step1 := time.Now()
	for _, n := range []*node{sb, ld} {
		n.composeMust("stop", svcPostgres)
	}
	for _, n := range c.e.nodes() {
		vol := n.volumeOf(svcEtcd, auto.EtcdDataDir)
		n.composeMust("stop", svcEtcd)
		n.cliMust(context.Background(), "rm", "-f", n.container(svcEtcd))
		n.cliMust(context.Background(), "volume", "rm", vol)
	}
	// Step 2: reset etcd on all three.
	for _, n := range c.e.nodes() {
		if r := n.synhaOK("auto", "member", "reset", "--yes"); !strings.Contains(r.stdout, "Reset "+n.id+"'s etcd state to a new cluster") {
			t.Fatalf("WholeEtcdLost: unexpected `synha auto member reset --yes` output on %s:\n%s", n, r)
		}
	}
	// Step 3: start etcd on all three.
	for _, n := range c.e.nodes() {
		if c.beforeEtcd != nil {
			c.beforeEtcd(n)
		}
		n.recreateLinked(svcEtcd)
	}
	// Step 4: `auto check` until 3 of 3 and nothing FAILs.
	for _, n := range c.e.nodes() {
		n.waitAutoCheck(3*time.Minute, nil, "3 of 3 members")
	}
	empty := time.Now()
	initKey := "/service/" + cluster + "/initialize"
	noCluster := func(when string) {
		out, err := c.e.etcdctl("get", initKey)
		if err != nil {
			t.Fatalf("WholeEtcdLost: %s, could not read %s from etcd (nothing was read, so nothing is claimed about a cluster): %v", when, initKey, err)
		}
		if strings.TrimSpace(out) != "" {
			t.Fatalf("WholeEtcdLost: %s, etcd holds %s = %q: a Patroni created a cluster by itself", when, initKey, out)
		}
		for _, n := range c.e.dataNodes() {
			if b, _ := c.e.mon.writableSince(n, gone); len(b) > 0 {
				t.Fatalf("WholeEtcdLost: %s, %s's Postgres became writable at %s without a designation", when, n, c.e.mon.rel(b[0]))
			}
			if s := c.e.mon.synapseStartsSince(n, gone); len(s) > 0 {
				t.Fatalf("WholeEtcdLost: %s, %s started Synapse at %s", when, n, c.e.mon.rel(s[0]))
			}
		}
	}
	// Both agents hold the new, empty store as lost and keep Postgres
	// stopped; status says so and names the runbook.
	for _, n := range c.e.dataNodes() {
		n.waitStatus(2*time.Minute, "holds the new store as lost", func(r agent.StatusReport) (bool, string) {
			return r.Auto != nil && r.Auto.StoreLost != "", strings.Join(r.Problems, "; ")
		})
		st, _, rep := c.degradedReport("WholeEtcdLost/empty etcd", n)
		if st.code != 1 || !hasProblem(rep, "the coordination store is held as lost") ||
			!hasProblem(rep, "Restore after losing etcd entirely") || !hasProblem(rep, "synha auto accept-store") {
			t.Errorf("WholeEtcdLost: `synha status` on %s with the new etcd must exit 1, say that the store is held as lost and "+
				"name the runbook and `accept-store`:\n%s", n, st)
		}
		if n.running(svcPostgres) {
			t.Errorf("WholeEtcdLost: %s's Postgres container runs although its agent holds the store as lost", n)
		}
	}
	time.Sleep(15 * time.Second)
	noCluster("with etcd back empty")
	for _, n := range c.e.dataNodes() {
		if s := c.e.mon.startsSince(n.container(svcPostgres), step1); len(s) > 0 {
			t.Errorf("WholeEtcdLost: %s's Postgres container was started at %s, after step 1 stopped it", n, c.e.mon.rel(s[0]))
		}
	}
	c.reportf("WholeEtcdLost: etcd runs again, empty, with 3 of 3 members %v after the fault; both agents hold it as lost with "+
		"Postgres stopped; no node created a cluster by itself", since(t0, empty))

	// Step 4, continued: acknowledge the new etcd on both data nodes.
	for _, n := range c.e.dataNodes() {
		r := n.synhaOK("auto", "accept-store", "--yes")
		if !containsAll(r.stdout, n.id+"'s agent confirmed etcd cluster", "It no longer holds the store as lost") {
			t.Fatalf("WholeEtcdLost: unexpected `synha auto accept-store` output on %s:\n%s", n, r)
		}
		c.reportf("WholeEtcdLost: `accept-store` on %s: %s", n, truncate(strings.ReplaceAll(strings.TrimSpace(r.stdout), "\n", " "), 400))
	}
	for _, n := range c.e.dataNodes() {
		if r := n.mustStatus(); r.Auto == nil || r.Auto.StoreLost != "" {
			t.Errorf("WholeEtcdLost: %s still holds the store as lost after `accept-store`: %s", n, describe(r))
		}
		if n.running(svcPostgres) {
			t.Errorf("WholeEtcdLost: %s's agent started Postgres after `accept-store`; the runbook starts it in step 5", n)
		}
	}

	// Step 5: the Patroni containers start again; their guards describe the
	// data directories and wait.
	restarted := time.Now()
	guards := map[*node]guardSummary{}
	for _, n := range c.e.dataNodes() {
		n.composeMust("start", svcPostgres)
	}
	statuses := map[*node]agent.StatusReport{}
	for _, n := range c.e.dataNodes() {
		g := c.guardSummaryOf(n, restarted)
		guards[n] = g
		n.composeMust("logs", "--tail", "20", svcPostgres)
		statuses[n] = n.mustStatus()
		c.reportf("WholeEtcdLost: %s's guard: %s; it waits: %s; `synha status` shows %s %s epoch %d", n, g.line, truncate(g.waits, 200),
			n, statuses[n].Node.Role, statuses[n].Node.Epoch)
		if !strings.Contains(g.waits, "no node is designated") {
			t.Errorf("WholeEtcdLost: %s's guard does not wait for a designation: %s", n, g.waits)
		}
	}
	time.Sleep(10 * time.Second)
	noCluster("after the Patroni containers started")

	// Step 6: choose the node, by the runbook's rules
	// (auto.ChooseRestoreNode). The agents' roles are reported only: the
	// rules do not use them.
	choice, err := auto.ChooseRestoreNode(auto.RestoreCandidate{Node: ld.id, Guard: guards[ld].GuardSummary},
		auto.RestoreCandidate{Node: sb.id, Guard: guards[sb].GuardSummary})
	if err != nil {
		t.Fatalf("WholeEtcdLost: %v (status shows %s %s epoch %d and %s %s epoch %d)", err,
			ld, statuses[ld].Node.Role, statuses[ld].Node.Epoch, sb, statuses[sb].Node.Role, statuses[sb].Node.Epoch)
	}
	chosen := ld
	if choice.Node == sb.id {
		chosen = sb
	}
	c.reportf("WholeEtcdLost: the runbook's rules choose %s (%s); status shows %s %s epoch %d and %s %s epoch %d", chosen, choice.Why,
		ld, statuses[ld].Node.Role, statuses[ld].Node.Epoch, sb, statuses[sb].Node.Role, statuses[sb].Node.Epoch)
	if chosen != ld && !choice.Either {
		t.Errorf("WholeEtcdLost: the runbook's rules choose %s, but %s led last", chosen, ld)
		chosen = ld
	}
	other := chosen.peer

	// Steps 7 to 9.
	c.e.mon.note("WholeEtcdLost: synha auto bootstrap restore on %s", chosen)
	// The restore checks etcd's quorum before it writes anything, with one
	// short probe per member; on a stalled runner that probe has failed while
	// etcd was healthy. It is asked again only on that refusal, which changes
	// nothing.
	chosen.waitQuorum(2*time.Minute, 3)
	for end := time.Now().Add(time.Minute); ; {
		r := chosen.synha("auto", "bootstrap", "restore", "--sysid", guards[chosen].SystemID, "--yes")
		if r.code == 0 {
			break
		}
		if !strings.Contains(r.output(), "etcd has no quorum") || time.Now().After(end) {
			t.Fatalf("WholeEtcdLost: synha auto bootstrap restore on %s exited %d: %s", chosen, r.code, r.output())
		}
		c.e.mon.note("WholeEtcdLost: bootstrap restore saw no quorum; asking again")
		time.Sleep(5 * time.Second)
	}
	designated := time.Now()
	c.restoreForcedDelay(chosen, cluster, initKey, designated)
	chosen.composeMust("logs", "--tail", "20", svcPostgres)
	st := chosen.waitAutoLeader(5*time.Minute, 0)
	c.leader, c.epoch = chosen, st.Node.Epoch
	if b, _ := c.e.mon.writableSince(other, gone); len(b) > 0 {
		t.Errorf("WholeEtcdLost: %s, which was not designated, became writable at %s", other, c.e.mon.rel(b[0]))
	}
	other.waitAutoStandby(5*time.Minute, c.epoch)
	if c.epoch <= epochBefore {
		t.Errorf("WholeEtcdLost: %s serves at epoch %d after the restore, not above %d before the loss", chosen, c.epoch, epochBefore)
	}
	syn, _ := first(c.e.mon.synapseStartsSince(chosen, designated))
	if r := chosen.synha("auto", "bootstrap", "restore", "--sysid", guards[chosen].SystemID, "--yes"); r.code == 0 {
		t.Errorf("WholeEtcdLost: a second `bootstrap restore` was accepted although the cluster exists again:\n%s", r)
	} else {
		c.reportf("WholeEtcdLost: a second `bootstrap restore` is refused: %s", truncate(strings.ReplaceAll(r.output(), "\n", " "), 300))
	}
	chosen.synhaOK("auto", "bootstrap", "clear")
	for _, n := range c.e.dataNodes() {
		n.synhaLog(true, "status")
	}
	lost := c.verifyServes(chosen, "WholeEtcdLost", nil)
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("WholeEtcdLost: after `bootstrap restore --sysid %s --yes` on %s it serves at epoch %d (before the loss: %d); Synapse "+
		"started %s after the designation; %v after the designation and %v after the fault %s streams; %d acknowledged messages lost; "+
		"workload: %s", guards[chosen].SystemID, chosen, c.epoch, epochBefore, since(designated, syn), time.Since(designated).Round(time.Second),
		time.Since(t0).Round(time.Second), other, len(lost), outage(failed))
	// Verify: `auto check --patroni` on both data nodes.
	for _, n := range c.e.dataNodes() {
		n.waitAutoCheck(2*time.Minute, []string{"--patroni"})
	}
	c.assertFullHealth("WholeEtcdLost")
}

// restoreForcedDelay checks that the node that was not designated waits for
// the designated node's leader lock, not only for the cluster (deg15: the
// designated node's Patroni wrote the initialize key, its crash recovery
// then failed, and the other node's guard, seeing the cluster, started its
// Patroni, which took the lock and promoted). The designated node's Patroni
// writes the initialize key before its crash recovery and start, and takes
// the lock only after them: as soon as the initialize key appears, the
// designated node's Postgres container is frozen for restoreDelay, longer
// than several polls of the other node's guard. Meanwhile nobody may take
// the lock and the other node's guard must say that it waits. Then the
// designated node must be the first to hold the lock.
func (c *autoCluster) restoreForcedDelay(chosen *node, cluster, initKey string, designated time.Time) {
	const restoreDelay = 20 * time.Second
	t := c.t()
	other := chosen.peer
	leaderKey := "/service/" + cluster + "/leader"
	read := func(key string) (string, error) {
		out, err := c.etcdctlWitness("get", key, "--print-value-only")
		return strings.TrimSpace(out), err
	}
	var initAt time.Time
	for deadline := time.Now().Add(2 * time.Minute); initAt.IsZero() && time.Now().Before(deadline); {
		if v, err := read(initKey); err == nil && v != "" {
			initAt = time.Now()
		} else {
			time.Sleep(100 * time.Millisecond)
		}
	}
	if initAt.IsZero() {
		t.Fatalf("WholeEtcdLost: no initialize key within 2 minutes of the designation of %s", chosen)
	}
	c.e.mon.note("WholeEtcdLost: freeze %s's Postgres container for %s", chosen, restoreDelay)
	chosen.cliMust(context.Background(), "pause", chosen.container(svcPostgres))
	paused := time.Now()
	thawed := false
	defer func() {
		if !thawed {
			ctx, cancel := ctxFor(time.Minute)
			_, _ = chosen.cli(ctx, "unpause", chosen.container(svcPostgres))
			cancel()
		}
	}()
	holder, herr := read(leaderKey)
	before := herr == nil && holder == ""
	c.reportf("WholeEtcdLost: the initialize key appeared %s after the designation; %s's Postgres container was frozen %s "+
		"later; the leader key then: %q (%v), so the freeze landed %s the lock", initAt.Sub(designated).Round(time.Millisecond), chosen,
		paused.Sub(initAt).Round(time.Millisecond), holder, herr, map[bool]string{true: "before", false: "after (or at)"}[before])
	for time.Since(paused) < restoreDelay {
		if v, err := read(leaderKey); err == nil && v != "" && v != chosen.id {
			t.Errorf("WholeEtcdLost: %s holds the leader lock while the designated %s is frozen", v, chosen)
			break
		}
		time.Sleep(time.Second)
	}
	logs := c.containerLogs(other, svcPostgres, designated)
	waits := strings.Contains(logs, "is designated to restore it")
	if before && !waits {
		t.Errorf("WholeEtcdLost: %s's guard did not log the wait for %s's lock:\n%s", other, chosen, lastLines(logs, 10))
	}
	chosen.cliMust(context.Background(), "unpause", chosen.container(svcPostgres))
	thawed = true
	thawAt := time.Now()
	var first string
	c.e.waitFor(5*time.Minute, "a node holds Patroni's leader lock", func() (bool, string) {
		v, err := read(leaderKey)
		if err == nil && v != "" {
			first = v
			return true, ""
		}
		return false, fmt.Sprintf("leader key %q (%v)", v, err)
	})
	if first != chosen.id {
		t.Errorf("WholeEtcdLost: %s took the leader lock first, not the designated %s", first, chosen)
	}
	c.reportf("WholeEtcdLost: %s was frozen %s; %s's guard logged the wait: %v; the first lock holder is %s, %s after the thaw",
		chosen, thawAt.Sub(paused).Round(time.Second), other, waits, first, time.Since(thawAt).Round(time.Second))
}

// --- certificates near expiry and expired (D11.5) ------------------------------------

// parsePEMCert parses the first certificate of a PEM file.
func parsePEMCert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	blk, _ := pem.Decode(b)
	if blk == nil {
		t.Fatalf("%s: no PEM block", path)
	}
	cert, err := x509.ParseCertificate(blk.Bytes)
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return cert
}

// issueCert writes n a certificate from the issuing node's CA key, with the
// subject, names and key of its current one and the given validity, as its
// node.crt and the copies in etcd/ and patroni/tls/: what an operator would
// find on a node whose certificate is close to expiry or past it. It returns
// the certificate.
func (c *autoCluster) issueCert(issuer, n *node, notBefore, notAfter time.Time) *x509.Certificate {
	t := c.t()
	idir, ndir := filepath.Join(issuer.dir, "config", "auto"), filepath.Join(n.dir, "config", "auto")
	ca := parsePEMCert(t, filepath.Join(idir, auto.FileCACert))
	kb, err := os.ReadFile(filepath.Join(idir, auto.FileCAKey))
	if err != nil {
		t.Fatal(err)
	}
	blk, _ := pem.Decode(kb)
	if blk == nil {
		t.Fatal("ca.key: no PEM block")
	}
	var key any
	if key, err = x509.ParseECPrivateKey(blk.Bytes); err != nil {
		if key, err = x509.ParsePKCS8PrivateKey(blk.Bytes); err != nil {
			t.Fatalf("ca.key: %v", err)
		}
	}
	cur := parsePEMCert(t, filepath.Join(ndir, auto.FileCert))
	sn, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: sn, Subject: cur.Subject, NotBefore: notBefore, NotAfter: notAfter,
		KeyUsage: cur.KeyUsage, ExtKeyUsage: cur.ExtKeyUsage, BasicConstraintsValid: true,
		DNSNames: cur.DNSNames, IPAddresses: cur.IPAddresses,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, cur.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	for _, p := range []string{auto.FileCert, filepath.Join(auto.DirEtcd, auto.FileCert), filepath.Join(auto.DirPatroni, auto.DirPatroniTLS, auto.FileCert)} {
		path := filepath.Join(ndir, p)
		if _, err := os.Stat(path); err != nil {
			continue
		}
		// Renamed into place, as synha writes it, so that etcd's mount sees
		// the new file.
		tmp := path + ".e2e"
		if err := os.WriteFile(tmp, certPEM, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, path); err != nil {
			t.Fatal(err)
		}
	}
	cert, _ := x509.ParseCertificate(der)
	c.e.logf("issued %s a certificate valid from %s to %s (serial %x)", n, notBefore.UTC().Format(time.RFC3339),
		notAfter.UTC().Format(time.RFC3339), sn)
	return cert
}

// etcdLeaderStatusIs is a waitStatus condition: etcd's leadership is placed
// on ld's member for a reason that contains why, and no problem names etcd's
// leader.
func etcdLeaderStatusIs(r agent.StatusReport, ld *node, why string) (bool, string) {
	if r.Auto == nil || r.Auto.EtcdLeader == nil {
		return false, "no etcd leader in status"
	}
	for _, p := range r.Problems {
		if strings.Contains(p, "etcd's leader is") {
			return false, "problem: " + p
		}
	}
	l := r.Auto.EtcdLeader
	return l.Member == ld.id && l.Placement == "placed" && strings.Contains(l.Why, why), fmt.Sprintf("%+v", *l)
}

// etcdServingSerial opens a fresh TLS connection to n's etcd client port,
// with the issuing node's client certificate, and returns the serial of the
// certificate etcd presents.
func (c *autoCluster) etcdServingSerial(issuer, n *node) (*big.Int, error) {
	dir := filepath.Join(issuer.dir, "config", "auto")
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, auto.FileCert), filepath.Join(dir, auto.FileKey))
	if err != nil {
		return nil, err
	}
	d := &net.Dialer{Timeout: 5 * time.Second}
	// Only the presented certificate is read; whether it verifies is what
	// the scenario looks at.
	conn, err := tls.DialWithDialer(d, "tcp", net.JoinHostPort(n.privateAddr, strconv.Itoa(c.e.etcdClientPort)),
		&tls.Config{Certificates: []tls.Certificate{pair}, InsecureSkipVerify: true}) //nolint:gosec // the test reads the serial only
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return conn.ConnectionState().PeerCertificates[0].SerialNumber, nil
}

// certExpiry puts a certificate on the standby that expires in 60 days, then
// in 20, then one that has expired, checks what the cluster reports, and
// renews every certificate as the runbook "Renew certificates" says. etcd's
// leadership (D43): with 60 days left it stays on the standby's member; with
// 20, less than placeCertMargin, the serving node's agent moves it to its own
// member at once, so that the restart of the standby's etcd with the expired
// certificate costs no election and the epoch does not move; once renewed,
// it goes back to the standby's.
func (c *autoCluster) certExpiry() {
	t := c.t()
	issuer := c.a
	if !issuer.fileExists("/etc/synha/auto/" + auto.FileCAKey) {
		t.Fatalf("CertExpiry: %s has no %s", issuer, auto.FileCAKey)
	}
	if c.leader == c.b {
		// The member that renews by enrolling again is the one that does not
		// hold the CA; make it the standby.
		c.e.mon.note("CertExpiry: switchover to %s", c.a)
		c.b.synhaOK("switchover")
		c.epoch++
		c.leader = c.a
		c.a.waitAutoLeader(2*time.Minute, c.epoch)
	}
	ld, sb := c.leader, c.leader.peer
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the certificates change")
	t0, epoch := time.Now(), c.epoch
	now := time.Now()

	// 60 days: a warning.
	c.issueCert(issuer, sb, now.Add(-time.Hour), now.Add(60*24*time.Hour))
	r := sb.waitAutoCheck(time.Minute, nil, "node.crt expires")
	if !regexp.MustCompile(`certificate validity\s+warn\s+node\.crt expires`).MatchString(r.stdout) {
		t.Errorf("CertExpiry: with 60 days left `synha auto check` on %s does not warn on node.crt:\n%s", sb, r)
	}
	st, _, rep := c.degradedReport("CertExpiry/60d", sb)
	if !hasWarning(rep, "certificate: node.crt expires") {
		t.Errorf("CertExpiry: with 60 days left `synha status` on %s does not warn:\n%s", sb, st)
	}
	// More than the 30 days placement needs: leadership stays on (or goes
	// to) the standby's member.
	c.waitPlacement("CertExpiry/60d", sb, 2*time.Minute).check(c)

	// 20 days: check FAILs, status warns, the cluster works.
	c.issueCert(issuer, sb, now.Add(-time.Hour), now.Add(20*24*time.Hour))
	_, check, rep := c.degradedReport("CertExpiry/20d", sb)
	if check.code != 1 || !regexp.MustCompile(`certificate validity\s+FAIL\s+node\.crt expires .*at least 30 days`).MatchString(check.stdout) {
		t.Errorf("CertExpiry: with 20 days left `synha auto check` on %s must FAIL on node.crt:\n%s", sb, check)
	}
	if !hasWarning(rep, "certificate: node.crt expires") {
		t.Errorf("CertExpiry: with 20 days left `synha status` on %s does not warn: %v", sb, rep.Warnings)
	}
	sb.waitAutoStandby(time.Minute, c.epoch)
	// Less than 30 days: the serving node's agent moves leadership off the
	// standby's member within a round or two (placeEvery), not held back by
	// its minute between moves, and keeps it on its own.
	moved := c.waitPlacement("CertExpiry/20d", ld, 45*time.Second).check(c)
	if moved.from == sb && !strings.Contains(moved.moving, "has a certificate that expires at") {
		t.Errorf("CertExpiry: %s's agent moved leadership off %s's member without naming the certificate: %q", ld, sb, moved.moving)
	}
	ld.waitStatus(time.Minute, "status says why leadership is not on the standby's member", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.EtcdLeader == nil {
			return false, "no etcd leader in status"
		}
		l := r.Auto.EtcdLeader
		return l.Member == ld.id && l.Target == ld.id && l.Placement == "placed" &&
			strings.Contains(l.Why, "has a certificate that expires at"), fmt.Sprintf("%+v", *l)
	})

	// Expired.
	c.e.mon.note("CertExpiry: %s's certificate has expired", sb)
	exp := c.issueCert(issuer, sb, now.Add(-48*time.Hour), now.Add(-time.Hour))
	time.Sleep(20 * time.Second)
	q := quorumOf(ld.mustStatus())
	c.reportf("CertExpiry: 20s after %s's certificate (and etcd's copy) expired, without a restart, %s sees %d of %d etcd members healthy",
		sb, ld, q.Healthy, q.Total)
	// Its member still completes new handshakes, with the expired
	// certificate: the serving node's probe reads it.
	ld.waitStatus(time.Minute, "status names the expired certificate, and no problem with etcd's leader", func(r agent.StatusReport) (bool, string) {
		return etcdLeaderStatusIs(r, ld, "has a certificate that expired at")
	})
	// Long-lived connections keep working; a restarted member must present
	// the expired certificate to everyone, as after a reboot. Its member
	// does not lead, so the restart costs no election.
	if l, _, err := c.e.etcdLeader(); err != nil || l != ld {
		t.Errorf("CertExpiry: before the restart of %s's etcd, %v's member leads etcd (%v), not %s's", sb, l, err, ld)
	}
	term0, restarted := c.raftTermOn(ld), time.Now()
	c.e.mon.note("CertExpiry: restart %s's etcd with the expired certificate", sb)
	sb.composeMust("restart", svcEtcd)
	ld.waitStatus(2*time.Minute, sb.id+"'s etcd member lost", func(r agent.StatusReport) (bool, string) {
		q := quorumOf(r)
		return q.HasQuorum && q.Healthy == 2, fmt.Sprintf("quorum %+v", q)
	})
	if term1, el := c.raftTermOn(ld), c.electionLines(restarted, ld, c.w); term1 != term0 || len(el) > 0 {
		t.Errorf("CertExpiry: the restart of %s's etcd cost an election (raft term %d to %d):\n%s", sb, term0, term1, strings.Join(el, "\n"))
	}
	if d := c.demotionsSince(restarted, ld); len(d) > 0 {
		t.Errorf("CertExpiry: Patroni on %s demoted after the restart of %s's etcd:\n%s", ld, sb, strings.Join(d, "\n"))
	}
	// A member that has not become ready completes no TLS handshake on its
	// client port (etcd serves it only once ready), and it cannot become
	// ready while the others refuse its certificate: the probe gets no
	// certificate, and status says it does not answer.
	ld.waitStatus(time.Minute, "status says the restarted member does not answer, and no problem with etcd's leader", func(r agent.StatusReport) (bool, string) {
		return etcdLeaderStatusIs(r, ld, "does not answer this node")
	})
	for _, n := range []*node{sb, ld} {
		_, check, _ := c.degradedReport("CertExpiry/expired", n)
		if n == sb && (check.code != 1 || !strings.Contains(check.stdout, "node.crt EXPIRED")) {
			t.Errorf("CertExpiry: `synha auto check` on %s must FAIL with EXPIRED:\n%s", sb, check)
		}
	}
	if serial, err := c.etcdServingSerial(issuer, sb); err != nil || serial.Cmp(exp.SerialNumber) != 0 {
		c.reportf("CertExpiry: %s's etcd presents serial %v (%v); the expired one is %x", sb, serial, err, exp.SerialNumber)
	}
	ld.waitAutoLeader(time.Minute, epoch)

	// The runbook "Renew certificates".
	c.e.mon.note("CertExpiry: renew every certificate")
	renewed := time.Now()
	r = issuer.synhaOK("auto", "renew")
	c.e.logf("%s", r)
	newSerial := map[*node]*big.Int{}
	for _, n := range []*node{c.b, c.w} {
		r := issuer.synhaOK("auto", "allow-enroll", n.id)
		joins := parseJoinCommands(r.stdout)
		j, ok := joins[n.id]
		if !ok {
			t.Fatalf("CertExpiry: allow-enroll printed no join command for %s:\n%s", n, r)
		}
		cmd := []string{"auto", "join"}
		if !n.data {
			cmd = []string{"witness", "init"}
		}
		r = n.synhaOK(append(cmd, "--peer", issuer.member+":7480", "--token", j[0], "--ca-hash", j[1])...)
		if !strings.Contains(r.stdout, "Enrolled "+n.id) {
			t.Fatalf("CertExpiry: unexpected enrolment output on %s:\n%s", n, r)
		}
	}
	for _, n := range c.e.nodes() {
		newSerial[n] = parsePEMCert(t, filepath.Join(n.dir, "config", "auto", auto.FileCert)).SerialNumber
		n.composeMust("restart", svcAgent)
	}
	for _, n := range c.e.nodes() {
		n.waitAgent()
	}
	// etcd reads the new certificates by itself.
	for _, n := range c.e.nodes() {
		c.e.waitFor(time.Minute, n.id+"'s etcd presents its new certificate", func() (bool, string) {
			s, err := c.etcdServingSerial(issuer, n)
			if err != nil {
				return false, err.Error()
			}
			return s.Cmp(newSerial[n]) == 0, fmt.Sprintf("serial %x, want %x", s, newSerial[n])
		})
	}
	for _, n := range c.e.nodes() {
		n.waitQuorum(2*time.Minute, 3)
	}
	c.reportf("CertExpiry: after `auto renew` on %s, `allow-enroll` and the join on %s and %s and an agent restart on each, every etcd member "+
		"presents its new certificate to a fresh connection without an etcd restart, and 3 of 3 members are healthy (%v)",
		issuer, c.b, c.w, time.Since(renewed).Round(time.Second))
	// Renewed: leadership goes back to the standby's member.
	c.waitPlacement("CertExpiry/renewed", sb, 3*time.Minute).check(c)
	if s := c.e.mon.synapseStopsSince(ld, t0); len(s) > 0 {
		t.Errorf("CertExpiry: Synapse on the leader %s stopped at %s before the planned switchover", ld, c.e.mon.rel(s[0]))
	}

	// Patroni reads its copy when its container starts: the standby's, a
	// switchover, then the other's.
	c.e.mon.note("CertExpiry: rolling Patroni restart")
	sb.composeMust("restart", svcPostgres)
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	// Patroni's cluster view, which the switchover asks, can still list the
	// standby as stopped for a few seconds after its walreceiver streams.
	sb.waitPatroniStreaming(time.Minute)
	sw := time.Now()
	r = ld.synhaOK("switchover")
	c.epoch++
	c.leader = sb
	sb.waitAutoLeader(2*time.Minute, c.epoch)
	ld.composeMust("restart", svcPostgres)
	ld.waitAutoStandby(5*time.Minute, c.epoch)
	if s := c.e.mon.synapseStopsSince(ld, t0); len(s) != 1 || s[0].Before(sw) {
		t.Errorf("CertExpiry: Synapse on %s stopped %d time(s) (%v); want once, for the switchover at %s", ld, len(s), s, c.e.mon.rel(sw))
	}
	c.reportf("CertExpiry: the rolling Patroni restart (standby, `synha switchover`, the old leader) moved the leader to %s at epoch %d; "+
		"Synapse stopped only for the switchover", c.leader, c.epoch)
	// The runbook's "Verify": the certificate rows show no warning.
	for _, n := range c.e.nodes() {
		r := n.waitAutoCheck(2*time.Minute, nil, "certificate validity")
		if !regexp.MustCompile(`certificate validity\s+ok\s`).MatchString(r.stdout) {
			t.Errorf("CertExpiry: after the renewal `synha auto check` on %s does not show the certificates as ok:\n%s", n, r)
		}
	}
	c.assertFullHealth("CertExpiry")
}

// --- the leader's disk fills (D11.4) ---------------------------------------------------

// diskFullSize is the size of the tmpfs that holds the leader's Postgres data
// in LeaderDiskFullStaysUp and LeaderDiskFullCrashes.
const diskFullSize = "1g"

// diskFullData is where the Postgres container keeps its data.
const diskFullData = "/var/lib/postgresql/data"

// onDiskFullVolume reports whether n's Postgres runs on the size-limited
// tmpfs volume of diskFullSize, and what `df` says about it.
func (c *autoCluster) onDiskFullVolume(n *node) (bool, string) {
	if !n.running(svcPostgres) {
		return false, ""
	}
	r, err := n.cliExec(30*time.Second, svcPostgres, "df", "-k", diskFullData)
	if err != nil || r.code != 0 {
		return false, ""
	}
	df := strings.TrimSpace(r.stdout)
	f := strings.Fields(lastLines(df, 1))
	if len(f) < 4 || f[0] != "tmpfs" {
		return false, df
	}
	kb, err := strconv.Atoi(f[1])
	return err == nil && kb <= 1<<20, df
}

// diskFullLeader makes the leader's Postgres data sit on a size-limited
// volume (a tmpfs of 1 GB: rootless Podman cannot make a loop device) and
// returns that node, its peer and the last message the peer has replicated.
// A node that is already on the volume is used as it is. Otherwise the
// standby's data moves onto a new volume (Patroni clones it from the leader)
// and a switchover makes it the leader. The scenario does not depend on where
// the previous one left the cluster. A tmpfs volume loses its content when its
// container stops, so these scenarios run last.
func (c *autoCluster) diskFullLeader(scenario string) (small, other *node, lastSeq int) {
	var df string
	for _, n := range []*node{c.leader, c.leader.peer} {
		if on, d := c.onDiskFullVolume(n); on {
			small, df = n, d
			break
		}
	}
	if small == nil {
		small = c.leader.peer
		small.waitAutoStandby(time.Minute, c.epoch)
		// The standby's data on a tmpfs volume of the same name.
		vol := small.volumeOf(svcPostgres, diskFullData)
		// The tmpfs is mounted when the container starts, after compose's :z
		// relabelled the empty directory below it, so on an SELinux host it needs
		// the shared container label itself, or the entrypoint's chown of the data
		// directory is denied. Its root is the postgres user's, mode 0700, as the
		// entrypoint makes it.
		uid := strings.TrimSpace(small.cliExecMust(svcPostgres, "id", "-u", "postgres"))
		gid := strings.TrimSpace(small.cliExecMust(svcPostgres, "id", "-g", "postgres"))
		opts := fmt.Sprintf("o=size=%s,uid=%s,gid=%s,mode=0700", diskFullSize, uid, gid)
		if _, err := os.Stat("/sys/fs/selinux/enforce"); err == nil {
			opts += `,context="system_u:object_r:container_file_t:s0"`
		}
		c.e.mon.note("%s: %s's Postgres data moves to a %s tmpfs volume", scenario, small, diskFullSize)
		small.composeMust("stop", svcPostgres)
		small.engineRm(svcPostgres)
		// A pin left by an earlier scenario holds the old volume.
		_, _ = small.cli(context.Background(), "rm", "-f", "-v", c.diskFullPin(small))
		small.cliMust(context.Background(), "volume", "rm", vol)
		small.cliMust(context.Background(), "volume", "create", "--opt", "type=tmpfs", "--opt", "device=tmpfs", "--opt", opts, vol)
		c.pinDiskFullVolume(scenario, small, vol)
		small.upLinked(svcPostgres)
		small.waitAutoStandby(5*time.Minute, c.epoch)
		on, d := c.onDiskFullVolume(small)
		df = d
		if !on {
			c.t().Fatalf("%s: %s's Postgres data is not on a tmpfs volume of at most %s:\n%s", scenario, small, diskFullSize, df)
		}
	}
	// The node was already on the volume (an earlier scenario made it): its
	// pin was removed with that scenario's cleanup, so pin again. A running
	// pin is kept.
	c.pinDiskFullVolume(scenario, small, small.volumeOf(svcPostgres, diskFullData))
	c.reportf("%s: %s's Postgres data is on a %s tmpfs volume: %s", scenario, small, diskFullSize, strings.ReplaceAll(df, "\n", " | "))
	other = small.peer
	small.waitAutoStandby(time.Minute, c.epoch)
	if c.leader != small {
		c.e.mon.note("%s: switchover to %s", scenario, small)
		small.waitPatroniStreaming(time.Minute)
		c.leader.synhaOK("switchover")
		c.epoch++
		c.leader = small
		small.waitAutoLeader(2*time.Minute, c.epoch)
		other.waitAutoStandby(5*time.Minute, c.epoch)
	}
	c.wl.waitAcked(time.Minute, time.Now(), 10, scenario+": the workload runs through "+small.id)
	lastSeq, _ = c.lastReplicated(other)
	return small, other, lastSeq
}

// diskFullPin is the name of the container that pins n's tmpfs data volume.
func (c *autoCluster) diskFullPin(n *node) string { return n.prefix + "e2e-diskpin" }

// pinDiskFullVolume starts a small container that mounts vol and sleeps, so
// that the volume's mount count never drops to zero. The agent kills the
// Postgres container and starts the same container again; rootless Podman
// unmounts a tmpfs-type named volume when its last container exits, and the
// restart would get a new, empty tmpfs. With the pin, the data and the filler
// survive the kill. An existing pin that runs is kept. The removal is
// registered with the scenario's cleanup, which runs when the scenario ends
// (also after a failure), before the end-of-suite teardown (compose down -v,
// removeByPrefix) and before any later `volume rm` of vol.
func (c *autoCluster) pinDiskFullVolume(scenario string, n *node, vol string) {
	name := c.diskFullPin(n)
	c.t().Cleanup(func() {
		ctx, cancel := ctxFor(time.Minute)
		defer cancel()
		_, _ = n.cli(ctx, "rm", "-f", "-v", name)
	})
	if r, err := n.cli(context.Background(), "inspect", "--format", "{{.State.Running}}", name); err == nil && r.code == 0 && strings.TrimSpace(r.stdout) == "true" {
		return
	}
	_, _ = n.cli(context.Background(), "rm", "-f", "-v", name)
	n.cliMust(context.Background(), "run", "-d", "--name", name, "--security-opt", "label=disable", "-v", vol+":/pin", helperImage, "sleep", "86400")
	c.reportf("%s: %s's tmpfs volume %s is pinned by container %s, so it is not unmounted when its Postgres container stops", scenario, n, vol, name)
}

// guardEmptyLine returns the line in n's Postgres container log since t0 in
// which the guard says the data directory is empty, or "".
func (c *autoCluster) guardEmptyLine(n *node, t0 time.Time) string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, _ := n.cli(ctx, "logs", "--since", t0.Format(time.RFC3339Nano), n.container(svcPostgres))
	for _, l := range strings.Split(r.output(), "\n") {
		if strings.Contains(l, "this data directory is empty") {
			return strings.TrimSpace(l)
		}
	}
	return ""
}

// fillDiskFull writes a file of zeros into the data volume until nothing is
// left, and returns what `df` shows.
func (c *autoCluster) fillDiskFull(scenario string, n *node) string {
	c.e.mon.note("%s: fill %s's data volume", scenario, n)
	// dd ends with "No space left on device" by design.
	n.cliExecMust(svcPostgres, "sh", "-c", "dd if=/dev/zero of="+diskFullData+"/e2e-filler bs=1M 2>/dev/null; sync; true")
	df := strings.ReplaceAll(strings.TrimSpace(n.cliExecMust(svcPostgres, "df", "-k", diskFullData)), "\n", " | ")
	c.reportf("%s: %s's data volume after the fill: %s", scenario, n, df)
	return df
}

// preallocateWAL leaves pg_wal with several recycled future segments: it
// writes WAL, switches to a new segment a few times, then checkpoints, which
// renames the old segments to the next names. Postgres then needs no new disk
// space for WAL until it has used them. It returns the listing it checked.
func (c *autoCluster) preallocateWAL(scenario string, n *node) string {
	const want = 3
	var ahead []string
	for round := 0; round < 5; round++ {
		for i := 0; i < 4; i++ {
			n.psqlMust(time.Minute, "postgres", "SELECT count(pg_logical_emit_message(true, 'e2e', repeat('x', 100000))) FROM generate_series(1, 20)")
			n.psqlMust(time.Minute, "postgres", "SELECT pg_switch_wal()")
		}
		n.psqlMust(time.Minute, "postgres", "CHECKPOINT")
		cur := n.psqlMust(time.Minute, "postgres", "SELECT pg_walfile_name(pg_current_wal_lsn())")
		ahead = nil
		for _, f := range strings.Fields(n.cliExecMust(svcPostgres, "ls", "-1", diskFullData+"/pg_wal")) {
			if len(f) == 24 && regexp.MustCompile(`^[0-9A-F]{24}$`).MatchString(f) && f > cur {
				ahead = append(ahead, f)
			}
		}
		if len(ahead) >= want {
			break
		}
	}
	if len(ahead) < want {
		c.t().Fatalf("%s: %s's pg_wal holds only %d recycled segments beyond the current one, want at least %d: %v", scenario, n, len(ahead), want, ahead)
	}
	c.reportf("%s: %s's pg_wal holds %d recycled segments beyond the current one: %s", scenario, n, len(ahead), strings.Join(ahead, " "))
	return strings.Join(ahead, " ")
}

// dropFutureWAL removes the recycled segments ahead of the current one from
// n's pg_wal, so that the next segment needs a new file and new space. Those
// files hold no WAL yet; Postgres creates them again when it needs them. It
// returns the names it removed.
func (c *autoCluster) dropFutureWAL(scenario string, n *node) []string {
	cur := n.psqlMust(time.Minute, "postgres", "SELECT pg_walfile_name(pg_current_wal_lsn())")
	var drop []string
	for _, f := range strings.Fields(n.cliExecMust(svcPostgres, "ls", "-1", diskFullData+"/pg_wal")) {
		// The same timeline and a later segment: ahead of the insert position.
		if len(f) == 24 && regexp.MustCompile(`^[0-9A-F]{24}$`).MatchString(f) && f[:8] == cur[:8] && f > cur {
			drop = append(drop, f)
		}
	}
	for _, f := range drop {
		n.cliExecMust(svcPostgres, "rm", "-f", diskFullData+"/pg_wal/"+f)
	}
	c.reportf("%s: removed %d recycled WAL segments ahead of %s on %s: %s", scenario, len(drop), cur, n, strings.Join(drop, " "))
	return drop
}

// containerLogs returns n's log of svc since t.
func (c *autoCluster) containerLogs(n *node, svc string, t time.Time) string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, _ := n.cli(ctx, "logs", "--since", t.Format(time.RFC3339), n.container(svc))
	return r.output()
}

// waitOtherServes waits until other leads with its Synapse healthy, up to
// timeout, and reports whether it did.
func waitOtherServes(other *node, timeout time.Duration, each func()) bool {
	for deadline := time.Now().Add(timeout); time.Now().Before(deadline); time.Sleep(3 * time.Second) {
		if each != nil {
			each()
		}
		if r, _, err := other.status(); err == nil && r.Node.Role == "leader" && r.Healthy && r.Node.Synapse.Healthy {
			return true
		}
	}
	return false
}

// diskFullRepair frees the space and waits for small to stream again: by
// itself, or after `synha rejoin --yes` if pg_rewind cannot run. It reports
// which.
func (c *autoCluster) diskFullRepair(scenario string, small *node) {
	c.e.mon.note("%s: free the space on %s", scenario, small)
	freed := time.Now()
	small.cliExecMust(svcPostgres, "sh", "-c", "rm -f "+diskFullData+"/e2e-filler*")
	how := "by itself"
	deadline := time.Now().Add(3 * time.Minute)
	for {
		r, _, err := small.status()
		if err == nil && r.Node.Role == "standby" && r.Node.Postgres.InRecovery && r.Node.Postgres.Streaming {
			break
		}
		if time.Now().After(deadline) {
			how = "after `synha rejoin --yes`"
			small.synhaOK("rejoin", "--yes")
			break
		}
		time.Sleep(3 * time.Second)
	}
	small.waitAutoStandby(5*time.Minute, c.epoch)
	c.reportf("%s: with the space freed %s streams again %s, %v later", scenario, small, how, time.Since(freed).Round(time.Second))
}

// diskFullStaysUpBound is the longest the workload may fail from the fill to
// the other node serving: three probes of 10 s, the standby's catch-up (up to
// 30 s), the kill, the other node's promotion and Synapse's start.
const diskFullStaysUpBound = 150 * time.Second

// diskStepDownLog is the order in which the full node's agent logs the
// step-down (internal/agent/disk_stepdown.go).
//
// alt is a second line that is the same step. Two parts of the agent stop a
// Synapse that must not run, in the same tick: the lease watcher logs "Synapse
// stopped: it must not run here" only when it did the stop itself; when the
// gate stopped it first, the gate's "stopping Synapse: it must not run on this
// node" is the record of the stop and the watcher finds it down and logs
// nothing (run 51487832949, Postgres 15: the gate's line at +0.012 s after the
// decision, no watcher line; the rest of the order was as asserted).
var diskStepDownLog = []struct{ name, line, alt string }{
	{"the decision", "handing leadership to the other data node: the Postgres data volume is full", ""},
	{"Synapse stopped", "Synapse stopped", "stopping Synapse: it must not run on this node"},
	{"the catch-up", "the standby has everything this node acknowledged", ""},
	{"the kill", "KILLING POSTGRES: the data volume is full", ""},
	{"the key delete", "deleted Patroni's leader key, which named this node", ""},
	{"the restart", "started the Postgres container again after the hold for the full data volume", ""},
}

// logLineTime is the time= field of an agent log line.
func logLineTime(l string) (time.Time, bool) {
	m := regexp.MustCompile(`time=(\S+)`).FindStringSubmatch(l)
	if m == nil {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, m[1])
	return t, err == nil
}

// diskNoteHistory reports whether the full node's agent log holds the
// hand-over and, after it, the line that says the hand-over to other is
// history (a test write worked again, so status no longer carries the note of
// the step-down). avail is avail_bytes from the last "accepts writes again"
// line between the two, or "unknown".
func diskNoteHistory(log, other string) (avail string, ok bool) {
	to := regexp.MustCompile(`\sto=` + regexp.QuoteMeta(other) + `(\s|$)`)
	free := regexp.MustCompile(`\savail_bytes=(\d+)`)
	handedOver := false
	avail = "unknown"
	for _, l := range strings.Split(log, "\n") {
		switch {
		case strings.Contains(l, diskStepDownLog[0].line):
			handedOver = true
		case !handedOver:
		case strings.Contains(l, "the Postgres data volume accepts writes again"):
			if m := free.FindStringSubmatch(l); m != nil {
				avail = m[1]
			}
		case strings.Contains(l, "the handover for the full volume is history") && to.MatchString(l):
			return avail, true
		}
	}
	return "", false
}

// leaderDiskFullStaysUp fills the leader's data volume while pg_wal holds
// recycled future segments. Postgres needs no new space for WAL, so it stays
// up and only the heap fails ("could not extend file"). The agent's write
// probe sees it and steps down: Synapse stops, the standby catches up, the
// agent kills its Postgres container, holds it stopped and deletes Patroni's
// leader key; the other node's Patroni takes the lock and its agent serves.
func (c *autoCluster) leaderDiskFullStaysUp() {
	const scenario = "LeaderDiskFullStaysUp"
	t := c.t()
	// The standby's Postgres is down inside its running container while
	// Patroni clones it onto the tmpfs volume, and again after the
	// step-down: the killed container's tmpfs volume loses its content, so
	// Patroni clones a second time, and a top-up file of this test's that
	// lands on the new volume before Patroni looks at it holds that clone
	// back until the repair removes it (9 s in run d43-deg4). The monitor
	// retries meanwhile; its bound is in conmonLimits.
	stopConmon := c.watchConmon(scenario)
	defer stopConmon()
	small, other, lastSeq := c.diskFullLeader(scenario)
	c.preallocateWAL(scenario, small)
	epoch := c.epoch

	t0 := time.Now()
	c.fillDiskFull(scenario, small)
	full := time.Now()
	c.reportf("%s: the fill took %v", scenario, full.Sub(t0).Round(time.Millisecond))

	// While the volume is full `synha status` on it must say so, and during
	// the hold it names the hold. Space that Postgres frees (a checkpoint
	// removing a WAL segment) is filled again at once, as whatever filled
	// the volume would. This goes on until the other node serves, also after
	// the full node's agent has logged that the handover is history: what
	// fills a volume does not stop for that, the log keeps the evidence (path
	// B below), and the repair below then has a full volume to free.
	reported, holdSeen := false, ""
	topUps := 0
	handed := waitOtherServes(other, diskFullStaysUpBound+time.Minute, func() {
		topUps++
		_, _ = small.cliExec(30*time.Second, svcPostgres, "sh", "-c",
			fmt.Sprintf("dd if=/dev/zero of=%s/e2e-filler-%d bs=64k 2>/dev/null; true", diskFullData, topUps))
		r, _, err := small.status()
		if err != nil {
			return
		}
		for _, p := range r.Problems {
			if holdSeen == "" && strings.Contains(p, "is kept stopped until "+other.id+" holds the leader lock") {
				holdSeen = p
			}
		}
		if reported {
			return
		}
		if hasProblem(r, "Postgres data volume") {
			reported = true
			if st, _, rep := c.degradedReport(scenario, small); st.code != 1 || !hasProblem(rep, "Postgres data volume") {
				t.Errorf("%s: `synha status` on %s with its disk full must exit 1 and name the Postgres data volume:\n%s", scenario, small, st)
			}
		}
	})
	if !reported {
		st, _, rep := c.degradedReport(scenario, small)
		t.Errorf("%s: `synha status` on %s never named the Postgres data volume while it was full (exit %d, problems %v)", scenario, small, st.code, rep.Problems)
	}
	if !handed {
		c.degradedReport(scenario, small)
		t.Fatalf("%s: %s did not take over within %v of %s's disk filling", scenario, other, diskFullStaysUpBound+time.Minute, small)
	}
	wb, syn := c.newLeaderTimes(other, t0)
	st := other.waitAutoLeader(time.Minute, 0)
	if st.Node.Epoch <= epoch {
		t.Errorf("%s: %s leads at epoch %d, want one after %d", scenario, other, st.Node.Epoch, epoch)
	}
	c.epoch, c.leader = st.Node.Epoch, other
	_, failed := c.wl.window(full, time.Now())
	span := time.Duration(0)
	if len(failed) > 0 {
		span = failed[len(failed)-1].end.Sub(failed[0].start)
	}
	c.reportf("%s: %s writable %s and its Synapse started %s after the fill (epoch %d); workload: %s", scenario, other,
		since(full, wb.from), since(full, syn), c.epoch, outage(failed))
	if span > diskFullStaysUpBound {
		t.Errorf("%s: the workload failed for %v from the fill to %s serving, want at most %v (3 probes of 10 s, the catch-up, the kill, the promotion, Synapse's start)",
			scenario, span.Round(time.Second), other, diskFullStaysUpBound)
	}
	lost := c.verifyServes(other, scenario, func(s wlSend) bool { return s.via == small.id && s.seq > lastSeq })
	c.reportf("%s: %d acknowledged messages lost", scenario, len(lost))

	// The order, from the full node's agent log: the decision, Synapse
	// stopped, the catch-up, the kill, the key delete, the restart once the
	// other node held the lock; and the other node's claim after the kill.
	var ag string
	var at [6]time.Time
	c.e.waitFor(2*time.Minute, small.id+"'s agent logs the restart after the hold", func() (bool, string) {
		ag = c.containerLogs(small, svcAgent, t0)
		return strings.Contains(ag, diskStepDownLog[len(diskStepDownLog)-1].line), lastLines(ag, 5)
	})
	lines := strings.Split(ag, "\n")
	next := 0
	for i, step := range diskStepDownLog {
		for ; next < len(lines); next++ {
			if strings.Contains(lines[next], step.line) || (step.alt != "" && strings.Contains(lines[next], step.alt)) {
				at[i], _ = logLineTime(lines[next])
				break
			}
		}
		if next == len(lines) {
			t.Errorf("%s: %s's agent log has no %q (%s) after the previous step:\n%s", scenario, small, step.line, step.name, lastLines(ag, 40))
			break
		}
	}
	claim := time.Time{}
	for _, l := range strings.Split(c.containerLogs(other, svcAgent, t0), "\n") {
		if strings.Contains(l, "claimed the leader record") {
			claim, _ = logLineTime(l)
			break
		}
	}
	switch {
	case claim.IsZero():
		t.Errorf("%s: %s's agent log has no claim of the leader record since the fill", scenario, other)
	case !at[3].IsZero() && claim.Before(at[3]):
		t.Errorf("%s: %s claimed at %s, before %s's Postgres was killed at %s", scenario, other, claim.Format(time.RFC3339Nano), small, at[3].Format(time.RFC3339Nano))
	}
	rel := func(x time.Time) string {
		if x.IsZero() {
			return "never"
		}
		return "+" + x.Sub(full).Round(10*time.Millisecond).String()
	}
	c.reportf("%s: after the fill: decision %s, Synapse stopped %s, standby caught up %s, kill %s, key deleted %s, %s claimed %s, "+
		"%s's container started again %s", scenario, rel(at[0]), rel(at[1]), rel(at[2]), rel(at[3]), rel(at[4]), other, rel(claim), small, rel(at[5]))

	// Postgres stayed up until the kill: no PANIC between the fill and the
	// kill ("could not extend file" is what the heap got). After the kill
	// the container's crash recovery on the full volume may PANIC: not
	// checked.
	panics, extend := 0, 0
	if !at[3].IsZero() {
		ctx, cancel := ctxFor(30 * time.Second)
		r, _ := small.cli(ctx, "logs", "--since", t0.Format(time.RFC3339Nano), "--until", at[3].Format(time.RFC3339Nano), small.container(svcPostgres))
		cancel()
		for _, l := range strings.Split(r.output(), "\n") {
			if strings.Contains(l, "PANIC") {
				panics++
			}
			if strings.Contains(l, "could not extend file") {
				extend++
			}
		}
		if panics > 0 {
			t.Errorf("%s: %s's Postgres PANICked between the fill and the kill, but pg_wal held recycled segments:\n%s", scenario, small, lastLines(r.output(), 20))
		}
	}
	c.reportf("%s: %s's Postgres logged %d PANIC lines and %d \"could not extend file\" lines between the fill and the kill", scenario, small, panics, extend)
	if ag := c.containerLogs(small, svcAgent, t0); !strings.Contains(ag, "the Postgres data volume is full") {
		t.Errorf("%s: %s's agent did not log that the Postgres data volume is full:\n%s", scenario, small, lastLines(ag, 30))
	}

	// Status on both nodes after the handover: the full node names its
	// volume and the step-down; the other node serves.
	if holdSeen != "" {
		c.reportf("%s: %s's status during the hold: %s", scenario, small, holdSeen)
	} else {
		c.reportf("%s: %s's status was not read during the hold (it lasts from the kill until %s holds the lock)", scenario, small, other)
	}
	// Two paths, each right for the product. A, preferred: the data volume is
	// still full after the container restarted, and status names the full
	// volume and the step-down. The volume is pinned (pinDiskFullVolume), so
	// the killed container's tmpfs is not unmounted and the filler survives.
	// Without the pin the restarted container got a new, empty tmpfs, and
	// whether the node looked full depended on whether this test's top-up
	// refilled it before Patroni cloned. B: space was freed on the pinned
	// volume all the same after the restart, by the node itself and not by
	// this test (seen in CI: about 475 MB ten seconds after the handover), a
	// test write worked, and the agent dropped the note as history; a later
	// top-up may have filled the volume again, without bringing the note back.
	// B needs both lines in the agent's log (diskNoteHistory). A "Patroni does
	// not answer" problem is no verdict: the wait goes on. Neither within the
	// bound fails the scenario.
	var sr agent.StatusReport
	path, handedText := "", ""
	noteWasHistory := false // path B
	waitEnd := time.Now().Add(time.Minute)
	for path == "" {
		rep, _, err := small.status()
		why := ""
		if err != nil {
			why = fmt.Sprintf("status on %s: %v", small, err)
		} else {
			sr = rep
			handedText = ""
			for _, p := range rep.Problems {
				if strings.Contains(p, "this node gave up leadership at ") && strings.Contains(p, " to "+other.id+" because its Postgres data volume was full") {
					handedText = p
				}
				if strings.Contains(p, "almost full") {
					t.Errorf("%s: %s's full volume reads almost full: %q", scenario, small, p)
				}
			}
			if handedText != "" && hasProblem(rep, "the Postgres data volume is full") {
				path = "A: the volume was still full after the restart (pinned, so its tmpfs was not unmounted) and status names the full volume and the step-down"
			} else {
				why = fmt.Sprintf("status names the full volume with the step-down; problems %v", rep.Problems)
			}
		}
		if path == "" {
			if avail, ok := diskNoteHistory(c.containerLogs(small, svcAgent, t0), other.id); ok {
				noteWasHistory = true
				path = "B: the volume accepted a test write again after the restart (avail_bytes=" + avail +
					", not freed by this test) and the agent logged that the handover for the full volume is history"
			}
		}
		if path != "" {
			break
		}
		if time.Now().After(waitEnd) {
			t.Errorf("%s: %s's status after the handover must name the full volume and the step-down within a minute, or its agent log the handover as history: %s; problems %v, warnings %v",
				scenario, small, why, sr.Problems, sr.Warnings)
			path = "none (failed)"
			break
		}
		time.Sleep(3 * time.Second)
	}
	// The pin held: the restarted Postgres container found its data, so its
	// guard did not log that the data directory is empty
	// (deploy/images/postgres-patroni/synha-guard.py).
	if line := c.guardEmptyLine(small, t0); line != "" {
		t.Errorf("%s: the pin did not hold the tmpfs volume: after the restart %s's Postgres container logged %q", scenario, small, line)
	}
	c.reportf("%s: %s's data volume is pinned by %s; path %s", scenario, small, c.diskFullPin(small), path)
	or, _, err := other.status()
	if err != nil || or.Node.Role != "leader" || !or.Healthy {
		t.Errorf("%s: %s's status after the handover: role %s, healthy %v, problems %v (%v)", scenario, other, or.Node.Role, or.Healthy, or.Problems, err)
	}
	c.reportf("%s: status on %s: %q; problems %v. Status on %s: %s, healthy %v, problems %v", scenario, small, handedText, sr.Problems,
		other, or.Node.Role, or.Healthy, or.Problems)

	c.diskFullRepair(scenario, small)
	freed := time.Now()
	small.waitStatus(time.Minute, "the note of the step-down clears once a test write works", func(r agent.StatusReport) (bool, string) {
		for _, p := range r.Problems {
			if strings.Contains(p, "gave up leadership") {
				return false, p
			}
		}
		return true, ""
	})
	if noteWasHistory {
		// The wait above only saw that the note did not come back.
		c.reportf("%s: %s's note of the step-down was already history before this test freed the space (path B): its clearing "+
			"after the repair is not checked, only that it is still absent", scenario, small)
	} else {
		c.reportf("%s: %s's note of the step-down cleared %v after it streamed again", scenario, small, time.Since(freed).Round(time.Second))
	}
	c.assertFullHealth(scenario)
}

// diskFullCrashBound is the longest the workload may fail from Postgres
// dying on a full disk to the other node serving: Patroni failed over in
// 7.7 s in the run that showed it, so this leaves room for the lock's ttl,
// the serving lease and Synapse's start.
const diskFullCrashBound = 120 * time.Second

// leaderDiskFullCrashes removes the leader's recycled WAL segments, fills its
// data volume, then forces WAL to need a new segment: Postgres cannot create
// "pg_wal/xlogtemp.N", PANICs, and Patroni fails over (the deg10 outcome).
// Without the removal a checkpoint can keep recycling segments as fast as
// they are used, and Postgres stays up (the deg12 outcome, which
// LeaderDiskFullStaysUp covers).
func (c *autoCluster) leaderDiskFullCrashes() {
	const scenario = "LeaderDiskFullCrashes"
	t := c.t()
	// The same two clones as in LeaderDiskFullStaysUp (see there).
	stopConmon := c.watchConmon(scenario)
	defer stopConmon()
	small, other, lastSeq := c.diskFullLeader(scenario)
	epoch := c.epoch

	t0 := time.Now()
	c.dropFutureWAL(scenario, small)
	c.fillDiskFull(scenario, small)
	full := time.Now()

	// Each round writes a little WAL and ends the segment; with no recycled
	// segment left, the next one needs a new file.
	crashed := time.Time{}
	var got string
	for i := 0; i < 300 && time.Since(full) < 2*time.Minute; i++ {
		r, err := small.psqlOn(30*time.Second, "postgres",
			"SELECT pg_logical_emit_message(true, 'e2e', repeat('x', 1000)); SELECT pg_switch_wal()")
		out := r.output()
		if err != nil || r.code != 0 || strings.Contains(out, "PANIC") || strings.Contains(out, "terminat") {
			crashed = time.Now()
			got = strings.TrimSpace(out)
			if err != nil {
				got = strings.TrimSpace(got + " " + err.Error())
			}
			break
		}
	}
	if crashed.IsZero() {
		t.Errorf("%s: %s's Postgres took every WAL switch for %v after the volume filled; it did not crash", scenario, small, time.Since(full).Round(time.Second))
		crashed = time.Now()
	}
	c.reportf("%s: %s's Postgres failed %v after the fill; the writer got: %s", scenario, small, crashed.Sub(full).Round(time.Millisecond),
		truncate(strings.ReplaceAll(got, "\n", " "), 300))

	served := waitOtherServes(other, 300*time.Second+c.ttl+small.autoConfig().Auto.ServeLease+time.Minute, nil)
	if !served {
		c.degradedReport(scenario, small)
		t.Fatalf("%s: %s did not take over after %s's Postgres died on a full disk", scenario, other, small)
	}
	wb, syn := c.newLeaderTimes(other, t0)
	st := other.waitAutoLeader(time.Minute, 0)
	if st.Node.Epoch <= epoch {
		t.Errorf("%s: %s leads at epoch %d, want one after %d", scenario, other, st.Node.Epoch, epoch)
	}
	c.epoch, c.leader = st.Node.Epoch, other
	_, failed := c.wl.window(crashed, time.Now())
	span := time.Duration(0)
	if len(failed) > 0 {
		span = failed[len(failed)-1].end.Sub(failed[0].start)
	}
	c.reportf("%s: failover: %s writable %s and its Synapse started %s after the crash (epoch %d); workload: %s", scenario, other,
		since(crashed, wb.from), since(crashed, syn), c.epoch, outage(failed))
	if span > diskFullCrashBound {
		t.Errorf("%s: the workload failed for %v from the crash to %s serving, want at most %v", scenario, span.Round(time.Second), other, diskFullCrashBound)
	}
	lost := c.verifyServes(other, scenario, func(s wlSend) bool { return s.via == small.id && s.seq > lastSeq })
	c.reportf("%s: %d acknowledged messages lost", scenario, len(lost))
	pg := c.containerLogs(small, svcPostgres, t0)
	var lines []string
	for _, l := range strings.Split(pg, "\n") {
		if strings.Contains(l, "PANIC") || strings.Contains(l, "No space left on device") {
			lines = append(lines, strings.TrimSpace(l))
		}
	}
	if len(lines) == 0 {
		t.Errorf("%s: %s's Postgres log has no PANIC or \"No space left on device\" line since the fill", scenario, small)
	} else {
		c.reportf("%s: %s's Postgres logged %d such lines, the first: %s", scenario, small, len(lines), truncate(lines[0], 300))
	}

	// The full node reports itself. Its Postgres may be down, and then the
	// agent may not see the disk: exit 1 is the least that must hold.
	var st1 cmdResult
	var rep agent.StatusReport
	named := false
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(5 * time.Second) {
		if r, _, err := small.status(); err == nil && hasProblem(r, "Postgres data volume") {
			named = true
		}
		if named || time.Now().After(deadline) {
			break
		}
	}
	st1, _, rep = c.degradedReport(scenario, small)
	if st1.code != 1 {
		t.Errorf("%s: `synha status` on %s with its disk full must exit 1, got %d:\n%s", scenario, small, st1.code, st1)
	}
	if !hasProblem(rep, "Postgres data volume") {
		c.reportf("%s: %s's status does not name the Postgres data volume (Postgres running: %v); problems: %v",
			scenario, small, small.running(svcPostgres), rep.Problems)
		if small.running(svcPostgres) {
			t.Errorf("%s: %s's Postgres container runs but `synha status` does not name the Postgres data volume; problems: %v", scenario, small, rep.Problems)
		}
	}

	c.diskFullRepair(scenario, small)
	c.assertFullHealth(scenario)
}

// --- the leader's container engine does not answer (D39) ---------------------------------------

// engineStallOnLeader: the serving leader's agent loses its container engine
// (every call through its engine socket hangs, as in the Podman API stall
// of seq-final-deg) and the node is cut off the link. The agent cannot stop
// Synapse through the engine; Synapse's lease watcher (D39) stops it at the
// stop point of the last lease the agent wrote, without the engine. The
// other node takes over, and its Synapse starts only after the old one is
// down; the monitor samples no overlap. The agent's status says the engine
// does not answer while it lasts. Afterwards the engine answers again, the
// link heals, and the old leader is a replica again.
func (c *autoCluster) engineStallOnLeader() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	if old.engineProxy == nil {
		t.Fatalf("%s's agent does not reach its engine through the stall proxy", old)
	}
	nw.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the engine stall")
	lastSeq, _ := c.lastReplicated(nw)
	c.e.sealNetworks()

	c.e.mon.note("stall %s's engine socket, then cut %s off the link", old, old)
	t0 := time.Now()
	old.engineProxy.stall(true)
	stalled := true
	defer func() {
		if stalled {
			old.engineProxy.stall(false)
		}
	}()
	old.cutLink()
	t1 := time.Now()
	old.assertCutOff(nw, c.w)

	// The agent's status says so while the engine does not answer.
	warned := ""
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline) && warned == ""; time.Sleep(2 * time.Second) {
		if r, _, err := old.status(); err == nil && hasWarning(r, "the container engine does not answer") {
			for _, w := range r.Warnings {
				if strings.Contains(w.Message, "the container engine does not answer") {
					warned = w.Key + ": " + truncate(w.Message, 200)
				}
			}
		}
	}
	if warned == "" {
		t.Errorf("EngineStallOnLeader: %s's status did not say that the container engine does not answer", old)
	}

	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	c.epoch = st.Node.Epoch
	c.leader = nw
	var sb, sa time.Time
	c.e.waitFor(time.Minute, "the monitor has the old Synapse down and the new one up", func() (bool, string) {
		var ok1, ok2 bool
		sb, ok1 = c.e.mon.synapseStoppedAt(old)
		ok1 = ok1 && !sb.Before(t0)
		sa, ok2 = first(c.e.mon.synapseStartsSince(nw, t0))
		return ok1 && ok2, fmt.Sprintf("old Synapse stopped %v, new Synapse started %v", ok1, ok2)
	})
	if !sb.Before(sa) {
		t.Errorf("ORDER BROKEN: %s's Synapse stopped %s, after %s's Synapse started %s", old, since(t0, sb), nw, since(t0, sa))
	}
	// The watcher stopped it, not the engine: exit status 78 and its line.
	ctx, cancel := ctxFor(30 * time.Second)
	r, _ := old.cli(ctx, "inspect", "--format", "{{.State.ExitCode}}", old.container(svcSynapse))
	cancel()
	code := strings.TrimSpace(r.stdout)
	logs := c.containerLogs(old, svcSynapse, t0)
	// "withdrew" when the agent's tick wrote the expiry before the
	// watcher's own clock reached the end: the same end (D39).
	why := strings.Contains(logs, "the serving lease ended") || strings.Contains(logs, "synha withdrew the serving lease")
	if code != "78" || !why {
		t.Errorf("EngineStallOnLeader: %s's Synapse exited %q; want 78 from its lease watcher\n%s", old, code, truncate(logs, 2000))
	}
	// The lease it enforced, as the agent last wrote it.
	ctx, cancel = ctxFor(30 * time.Second)
	lr, _ := old.cli(ctx, "exec", old.container(svcAgent), "cat", "/synha-lease/lease")
	cancel()
	var lease struct {
		NotAfterUTC string `json:"not_after_utc"`
	}
	stopPoint := "unknown"
	if err := json.Unmarshal([]byte(lr.stdout), &lease); err == nil {
		if d, err := time.Parse(time.RFC3339Nano, lease.NotAfterUTC); err == nil {
			stopPoint = fmt.Sprintf("%s (Synapse down %v after it; %s's Synapse started %v after it)", since(t0, d),
				sb.Sub(d).Round(time.Millisecond), nw, sa.Sub(d).Round(time.Millisecond))
		}
	}
	c.reportf("EngineStallOnLeader: engine of %s stalled and the node cut off the link at %s (cut took %v); the lease's stop point %s; "+
		"old Synapse down %s (exit %s), %s Synapse started %s, %v later; epoch %d; status: %s",
		old, c.e.mon.rel(t0), t1.Sub(t0).Round(time.Millisecond), stopPoint, since(t0, sb), code, nw, since(t0, sa),
		sa.Sub(sb).Round(time.Millisecond), c.epoch, warned)
	c.noKills("EngineStallOnLeader", t0, nw)

	c.e.mon.note("the engine of %s answers again; heal its link", old)
	healed := time.Now()
	old.engineProxy.stall(false)
	stalled = false
	old.healLink()
	old.waitAutoStandby(5*time.Minute, c.epoch)
	if starts := c.e.mon.synapseStartsSince(old, t0); len(starts) > 0 {
		t.Errorf("%s started Synapse at %s after its engine stalled", old, c.e.mon.rel(starts[0]))
	}
	old.waitStatus(2*time.Minute, "the engine warning gone", func(r agent.StatusReport) (bool, string) {
		return !hasWarning(r, "the container engine does not answer"), "still warns"
	})
	c.assertLeaderEndpoints()
	// As in LeaderIsolated: what the cut-off old leader acknowledged after
	// the last message the other node had may be lost.
	lost := c.verifyServes(nw, "EngineStallOnLeader", func(s wlSend) bool {
		return s.via == old.id && (s.seq > lastSeq || !s.start.Before(t0))
	})
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("EngineStallOnLeader: after the heal %s is a replica again in %v; %d acknowledged messages lost, all acknowledged by "+
		"the cut-off %s after the last one %s had before the cut; workload: %s", old, time.Since(healed).Round(time.Second),
		len(lost), old, nw, outage(failed))
}
