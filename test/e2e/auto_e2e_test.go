//go:build e2e

package e2e

// End-to-end scenarios of automatic mode (design D19 to D23). A new
// three-site cluster is brought up the way deploy/compose/auto/README.md
// says, then driven through a planned `synha switchover`, a switchover and
// back with a stream idle, a short loss of the agent's access to Patroni, a `patronictl switchover` behind the agents'
// backs, the loss of the leader site, the old leader's return, the loss of
// the standby site and of the witness, a partition of the leader, a frozen
// Patroni on the leader, a paused leader cut off the link and the loss of
// quorum, in that order (auto_safety_e2e_test.go has the scenarios of the
// serving lease and the watchdog); each scenario starts from the state the
// previous one leaves. Apart from the switchover command, every failover,
// demotion and rejoin is Patroni's and the agents' own.
//
// The invariant monitor runs for the whole time and declares no expected
// windows: any overlap of Synapse on the two data nodes, or of writable
// Postgres above the monitor's resolution, fails the scenario in which it
// shows. A background workload sends a message every 200 ms to whichever
// node's /leader endpoint answers, and every scenario checks what it was
// told against what the new leader serves.
//
// SYNHA_E2E_SCENARIOS, a comma-separated list of scenario names, runs only
// those (after BringUp), in the suite's order.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

func TestE2EAutoFailover(t *testing.T) {
	e := newAutoEnv(t)
	c := &autoCluster{e: e, a: e.a, b: e.b, w: e.w, excused: map[string]string{}}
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
	scenarios := []struct {
		name string
		run  func()
	}{
		{"BringUp", c.bringUp},
		{"EtcdLeaderPlacement", c.etcdLeaderPlacement},
		{"EtcdLeaderPlacementServing", c.etcdLeaderPlacementServing},
		{"PlannedSwitchover", c.plannedSwitchover},
		{"StreamPositionsAfterSwitchback", c.streamPositionsAfterSwitchback},
		{"AgentBlip", c.agentBlip},
		{"AgentRestartOnLeader", c.agentRestartOnLeader},
		{"AgentUpgradeOnLeader", c.agentUpgradeOnLeader},
		{"PatroniSwitchoverBehindOurBack", c.patroniSwitchoverBehindOurBack},
		{"LeaderSiteLost", c.leaderSiteLost},
		{"OldLeaderReturns", c.oldLeaderReturns},
		{"TakeoverWaitAgentRestart", c.takeoverWaitAgentRestart},
		{"OperatorStartsSynapse", c.operatorStartsSynapse},
		{"SynapseStartBackoff", c.synapseStartBackoff},
		{"StandbySiteLost", c.standbySiteLost},
		{"StandbySiteLostLeaderOnServing", c.standbySiteLostLeaderOnServing},
		{"WitnessLost", c.witnessLost},
		{"WitnessLostWhileLeading", c.witnessLostWhileLeading},
		{"LeaderIsolated", c.leaderIsolated},
		{"PatroniFrozen", c.patroniFrozen},
		{"LeaderPaused", c.leaderPaused},
		{"NoQuorum", c.noQuorumWatched},
		{"EtcdRollingUpgrade", c.etcdRollingUpgrade},
	}
	selected := scenarioSelector()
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
			s.run()
			e.mon.check(t, s.name)
			if !t.Failed() {
				c.reportf("%s passed in %v", s.name, time.Since(start).Round(time.Second))
			}
		})
		if !ok {
			c.reportf("%s FAILED; the later scenarios start from its end state and are not run", s.name)
			t.Fatalf("scenario %s failed; the later scenarios start from its end state and are not run", s.name)
		}
	}
	e.mon.check(t, "end of run")
}

// scenarioSelector reads SYNHA_E2E_SCENARIOS, a comma-separated list of
// scenario names, and returns whether a scenario runs: BringUp always, the
// others only if listed, or every scenario if the list is empty. Scenarios
// start from the state the one before leaves, so a subset fits a scenario
// that does not depend on its predecessors, or a prefix of the suite.
func scenarioSelector() func(name string) bool {
	only := map[string]bool{}
	for _, s := range strings.Split(os.Getenv("SYNHA_E2E_SCENARIOS"), ",") {
		if s = strings.TrimSpace(s); s != "" {
			only[s] = true
		}
	}
	return func(name string) bool {
		return len(only) == 0 || name == "BringUp" || only[name]
	}
}

// scenarioNamed reports whether SYNHA_E2E_SCENARIOS names the scenario: a
// lab runs only then, never as part of every scenario.
func scenarioNamed(name string) bool {
	for _, s := range strings.Split(os.Getenv("SYNHA_E2E_SCENARIOS"), ",") {
		if strings.TrimSpace(s) == name {
			return true
		}
	}
	return false
}

type autoCluster struct {
	e       *env
	a, b, w *node
	leader  *node
	epoch   uint64
	ttl     time.Duration

	mx *matrixClient
	// password is the Matrix user's, for more devices.
	password string
	room     string
	sent     []string
	media    []mediaItem
	wl       *workload
	// excused are acknowledged workload messages that a failover lost, with
	// the scenario that accounted for them.
	excused map[string]string
	summary []string
	// beforeEtcd, when set, runs before each etcd container of the cluster
	// is created (a suite's change to etcd.env).
	beforeEtcd func(n *node)
	// throttles are the I/O throttles a scenario put on the suite's
	// containers (auto_throttle_e2e_test.go), and ioBaseline every limit
	// in a cgroup's io.max when the suite began.
	throttles  []*ioThrottle
	ioBaseline map[string]string
	// execsReported is set where every scenario's execs are reported
	// (reportExecs, the degraded suite), so the conmon watch does not
	// report them again when its bound trips.
	execsReported bool
}

func (c *autoCluster) t() *testing.T { return c.e.t }

func (c *autoCluster) reportf(format string, args ...any) {
	line := fmt.Sprintf(format, args...)
	c.summary = append(c.summary, line)
	c.e.logf("%s", line)
}

// envValue returns a variable of the node's environment file.
func (n *node) envValue(key string) string {
	for _, v := range n.envVars {
		if k, val, ok := strings.Cut(v, "="); ok && k == key {
			return val
		}
	}
	return ""
}

// --- bring-up ---------------------------------------------------------------------

// bringUp follows "Bring up a new cluster" in deploy/compose/auto/README.md.
// assertWALKeepSize checks that both data nodes' Postgres runs with the
// wal_keep_size synha renders (design D46): 1GB, or the suite's
// auto.patroni.parameters.wal_keep_size. Patroni takes it only from the
// dynamic configuration, which it wrote to etcd from bootstrap.dcs when it
// created the cluster, so this is the check that the value got there.
func (c *autoCluster) assertWALKeepSize(when string) {
	want := "1GB"
	if v, ok := c.e.clusterConfig["auto.patroni.parameters.wal_keep_size"]; ok {
		want = fmt.Sprint(v)
	}
	var got []string
	for _, n := range []*node{c.a, c.b} {
		v, err := n.sqlCLI("SHOW wal_keep_size")
		if err != nil || v != want {
			c.t().Fatalf("%s: %s's Postgres runs with wal_keep_size %q (%v), want %s", when, n, v, err, want)
		}
		got = append(got, n.String()+" "+v)
	}
	c.reportf("%s: wal_keep_size %s", when, strings.Join(got, ", "))
}

func (c *autoCluster) bringUp() {
	t, a, b, w := c.t(), c.a, c.b, c.w

	// 1. The first data node.
	a.prepareAuto()
	c.ttl = a.autoConfig().Auto.Patroni.TTL
	a.composeMust("run", "--rm", "-e", "SYNAPSE_SERVER_NAME="+serverName, "-e", "SYNAPSE_REPORT_STATS=no", svcSynapse, "generate")
	a.composeMust("run", "--rm", "--entrypoint", "sh", svcSynapse, "-c", readmeDatabaseScript)
	a.composeMust("up", "--no-start", svcSynapse)
	a.upLinked(svcAgent, svcSSHD)
	a.waitAgent()
	r := a.synhaOK("auto", "init")
	joins := parseJoinCommands(r.stdout)
	if len(joins) != 2 || joins[b.id][0] == "" || joins[w.id][0] == "" || joins[b.id][1] != joins[w.id][1] ||
		!strings.Contains(r.stdout, "Created the cluster material for node-a") {
		t.Fatalf("unexpected auto init output (want one join command for %s and one for %s, with one CA pin):\n%s", b, w, r)
	}
	if tok := strings.TrimSpace(a.cliExecMust(svcAgent, "cat", "/etc/synha/cluster-token")); tok == "" || strings.Contains(r.stdout, tok) {
		t.Fatalf("auto init printed the cluster token, or created none:\n%s", r)
	}
	pin := joins[b.id][1]
	if r := a.synha("auto", "init"); r.code == 0 || !strings.Contains(r.output(), "already exists") {
		t.Fatalf("a second auto init must be refused:\n%s", r)
	}
	a.composeMust("restart", svcAgent)
	c.etcdUp(a)
	// The next step calls this agent's peer API (a join, a witness init):
	// `restart` returns before the new process listens (CI run 51472381421,
	// podman: node-b's agent logged "agent starting" 4.8 s after its container
	// started, and `witness init` was refused with "connection refused").
	a.waitAgent()

	// 2. The second data node.
	b.prepareAuto()
	b.composeMust("up", "--no-start", svcSynapse)
	b.upLinked(svcAgent, svcSSHD)
	b.waitAgent()
	for _, n := range []*node{a, b} {
		c.e.waitFor(time.Minute, n.id+": sync sidecar host key", func() (bool, string) {
			r, err := n.cliExec(10*time.Second, svcSSHD, "test", "-s", "/etc/synha-sshd/ssh_host_ed25519_key.pub")
			return err == nil && r.code == 0, "not yet"
		})
	}
	if r := b.synha("auto", "join", "--peer", a.member+":7480", "--token", "wrong-"+joins[b.id][0], "--ca-hash", pin); r.code == 0 ||
		!strings.Contains(r.output(), "nothing was changed") {
		t.Fatalf("auto join with a wrong token must be refused and change nothing:\n%s", r)
	}
	// The witness's token is bound to the witness.
	if r := b.synha("auto", "join", "--peer", a.member+":7480", "--token", joins[w.id][0], "--ca-hash", pin); r.code == 0 ||
		!strings.Contains(r.output(), "nothing was changed") {
		t.Fatalf("auto join with the witness's token must be refused and change nothing:\n%s", r)
	}
	r = b.synhaOK("auto", "join", "--peer", a.member+":7480", "--token", joins[b.id][0], "--ca-hash", pin)
	if !strings.Contains(r.stdout, "Enrolled node-b as the data of the cluster, with material from node-a") {
		t.Fatalf("unexpected auto join output:\n%s", r)
	}
	// A join token works once.
	if r := b.synha("auto", "join", "--peer", a.member+":7480", "--token", joins[b.id][0], "--ca-hash", pin); r.code == 0 ||
		!strings.Contains(r.output(), "not valid") {
		t.Fatalf("a used join token must be refused:\n%s", r)
	}
	b.composeMust("restart", svcAgent)
	c.etcdUp(b)
	// The next step calls this agent's peer API (a join, a witness init):
	// `restart` returns before the new process listens (CI run 51472381421,
	// podman: node-b's agent logged "agent starting" 4.8 s after its container
	// started, and `witness init` was refused with "connection refused").
	b.waitAgent()

	// 3. The witness.
	w.prepareAuto()
	w.upLinked(svcAgent)
	w.waitAgent()
	r = w.synhaOK("witness", "init", "--peer", a.member+":7480", "--token", joins[w.id][0], "--ca-hash", pin)
	if !containsAll(r.stdout, "Placement rule", "Enrolled node-w as the witness of the cluster, with material from node-a") {
		t.Fatalf("unexpected witness init output:\n%s", r)
	}
	w.composeMust("restart", svcAgent)
	c.etcdUp(w)
	// The next step calls this agent's peer API (a join, a witness init):
	// `restart` returns before the new process listens (CI run 51472381421,
	// podman: node-b's agent logged "agent starting" 4.8 s after its container
	// started, and `witness init` was refused with "connection refused").
	w.waitAgent()
	if r := w.cliExecMust(svcAgent, "sh", "-c", "ls /etc/synha/auto"); strings.Contains(r, "secrets.yaml") || strings.Contains(r, "patroni") {
		t.Fatalf("the witness received data-node secrets: %s", r)
	}
	if r := w.cliExecMust(svcAgent, "ls", "/etc/synha"); strings.Contains(r, "cluster-token") {
		t.Fatalf("the witness keeps a cluster token: %s", r)
	}

	// 4. Check every node.
	for _, n := range []*node{a, b, w} {
		n.waitAutoCheck(3*time.Minute, nil, "3 of 3 members; can lose 1 more")
	}

	// 5. Designate the first node, start its Patroni, create the database
	// Synapse uses, and only then start the second node's Patroni.
	a.synhaOK("auto", "bootstrap", "new")
	a.upLinked(svcPostgres)
	a.waitAutoCheck(3*time.Minute, []string{"--patroni"}, "role primary, state running")
	if logs := a.composeMust("logs", svcPostgres); !strings.Contains(logs.output(), "designated to create a new database") {
		t.Fatalf("%s: the start guard did not log why it started Patroni:\n%s", a, logs.output())
	}
	sql := fmt.Sprintf("ALTER ROLE synapse PASSWORD '%s';\n"+
		"CREATE DATABASE synapse OWNER synapse ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0;\n",
		a.envValue("POSTGRES_PASSWORD"))
	rr, err := a.cliExecStdin(time.Minute, sql, svcPostgres, "psql", "-U", "synapse", "-d", "postgres")
	c.e.logf("%s: create the database: %s", a, rr)
	if err != nil || rr.code != 0 || !containsAll(rr.stdout, "ALTER ROLE", "CREATE DATABASE") {
		t.Fatalf("create the Synapse database on %s failed: %v\n%s", a, err, rr)
	}
	b.upLinked(svcPostgres)

	c.epoch, c.leader = 1, a
	a.waitAutoLeader(5*time.Minute, 1)
	b.waitAutoStandby(5*time.Minute, 1)
	ws := w.waitQuorum(time.Minute, 3)
	if q := quorumOf(ws); !q.HasQuorum || q.Tolerates != 1 {
		t.Fatalf("the witness reports quorum %+v, want 3 healthy members tolerating 1 failure", q)
	}
	if rec := ws.Auto.LeaderRecord; rec == nil || rec.Node != a.id || rec.Epoch != 1 {
		t.Fatalf("the leader record in etcd is %+v, want node-a at epoch 1", rec)
	}
	if ws.Auto.LockHolder != a.id {
		t.Fatalf("the witness reports the leader lock held by %q, want %s", ws.Auto.LockHolder, a.id)
	}
	for _, n := range []*node{a, b, w} {
		n.waitStatus(time.Minute, "status exits 0", func(agent.StatusReport) (bool, string) {
			r := n.synha("status")
			return r.code == 0, r.String()
		})
	}
	c.assertLeaderEndpoints()
	if starts := c.e.mon.synapseStartsSince(b, c.e.mon.start); len(starts) > 0 {
		t.Fatalf("Synapse started on the standby %s during bring-up", b)
	}
	c.assertWALKeepSize("BringUp")
	c.reportf("BringUp: Postgres %s", assertPostgresMajor(c.t(), "BringUp", a, b))

	// A Matrix user, a room, messages and media through the leader.
	hs := a.cliExecMust(svcAgent, "cat", "/data/homeserver.yaml")
	m := regexp.MustCompile(`(?m)^registration_shared_secret:\s*"?([^"\s]+)"?`).FindStringSubmatch(hs)
	if m == nil {
		t.Fatal("homeserver.yaml has no registration_shared_secret")
	}
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	c.mx = newMatrixClient(a.synapseURL())
	pw := randomHex(t, 12)
	c.password = pw
	if err := c.mx.register(ctx, m[1], "e2e", pw); err != nil {
		t.Fatal(err)
	}
	if err := c.mx.login(ctx, "e2e", pw); err != nil {
		t.Fatal(err)
	}
	if err := c.mx.unlimit(ctx); err != nil {
		t.Fatal(err)
	}
	room, err := c.mx.createRoom(ctx, "synha e2e auto")
	if err != nil {
		t.Fatal(err)
	}
	c.room = room
	c.sendMessages(10)
	item := c.uploadMedia()
	c.verifyServes(a, "BringUp", nil)

	// The standby must have the configuration and the media before it can
	// take over.
	c.waitConfigSynced(b)
	c.waitMediaOn(b, item)
	c.wl = startWorkload(c.e, c.mx, c.room)
	c.wl.waitAcked(time.Minute, time.Now(), 25, "the workload runs through the leader")
	c.reportf("BringUp: %s leads at epoch 1, %s streams, the witness sees 3 of 3 etcd members", a, b)
}

// etcdUp creates and starts the node's etcd container on the link, after
// the suite's hook.
func (c *autoCluster) etcdUp(n *node) {
	if c.beforeEtcd != nil {
		c.beforeEtcd(n)
	}
	n.upLinked(svcEtcd)
}

// cliExecMust runs a command in a container through the CLI and returns its
// output.
func (n *node) cliExecMust(svc string, cmd ...string) string {
	n.e.t.Helper()
	r, err := n.cliExec(time.Minute, svc, cmd...)
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: exec %s %v: %v\n%s", n, svc, cmd, err, r)
	}
	return r.stdout
}

// assertLeaderEndpoints checks the /leader endpoint of each running data
// node: 200 with the epoch on the leader, 503 elsewhere.
func (c *autoCluster) assertLeaderEndpoints() {
	t := c.t()
	for _, n := range c.e.dataNodes() {
		if !n.running(svcAgent) {
			continue
		}
		code, epoch, err := n.leaderEndpoint()
		if err != nil {
			t.Fatalf("%s: GET /leader: %v", n, err)
		}
		if n == c.leader {
			if code != 200 || epoch != fmt.Sprint(c.epoch) {
				t.Fatalf("%s: /leader = %d epoch %q, want 200 epoch %d", n, code, epoch, c.epoch)
			}
		} else if code != 503 {
			t.Fatalf("%s: /leader = %d on a node that does not lead, want 503", n, code)
		}
	}
}

// --- messages, media, verification ---------------------------------------------------

func (c *autoCluster) client(n *node) *matrixClient {
	return &matrixClient{base: n.synapseURL(), token: c.mx.token, userID: c.mx.userID, hc: c.mx.hc}
}

func (c *autoCluster) sendMessages(count int) {
	t := c.t()
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	mx := c.client(c.leader)
	for range count {
		body := fmt.Sprintf("e2e message %03d", len(c.sent)+1)
		if _, err := mx.send(ctx, c.room, body); err != nil {
			t.Fatalf("send through %s: %v", c.leader, err)
		}
		c.sent = append(c.sent, body)
	}
	c.e.logf("sent %d messages through %s (total %d)", count, c.leader, len(c.sent))
}

func (c *autoCluster) uploadMedia() mediaItem {
	t := c.t()
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	item := mediaItem{name: fmt.Sprintf("file-%d.bin", len(c.media)+1)}
	item.content = []byte(fmt.Sprintf("synha e2e media %d %s\n", len(c.media)+1, randomHex(t, 512)))
	mxc, err := c.client(c.leader).upload(ctx, item.name, item.content)
	if err != nil {
		t.Fatalf("upload through %s: %v", c.leader, err)
	}
	item.mxc = mxc
	c.media = append(c.media, item)
	c.e.logf("uploaded %s as %s through %s", item.name, mxc, c.leader)
	return item
}

func (c *autoCluster) waitMediaOn(n *node, item mediaItem) {
	c.e.waitFor(2*time.Minute, fmt.Sprintf("%s synced to %s", item.name, n), func() (bool, string) {
		return n.fileExists(mediaPath(item.mxc)), "not there yet"
	})
}

func (c *autoCluster) waitConfigSynced(n *node) {
	files := []string{"/data/homeserver.yaml", "/data/" + serverName + ".signing.key", "/data/" + serverName + ".log.config"}
	c.e.waitFor(2*time.Minute, "configuration synced to "+n.id, func() (bool, string) {
		want, got := c.leader.fileDigestsCLI(files...), n.fileDigestsCLI(files...)
		for _, f := range files {
			if want[f] == "" || want[f] != got[f] {
				return false, f + " differs"
			}
		}
		return true, ""
	})
}

// verifyServes checks, through n's Synapse, that every message the
// scenarios sent is in the room, that every acknowledged workload message is
// there too unless allow accepts its loss (it is then recorded as excused),
// and that every media file is intact. It returns the newly excused sends.
func (c *autoCluster) verifyServes(n *node, scenario string, allow func(wlSend) bool) []wlSend {
	return c.verifyServesTolerating(n, scenario, allow, 0)
}

// verifyServesTolerating is verifyServes for a phase in which Patroni may
// stop the serving node's Postgres while the history is read (SlowLink's
// edge phase, beyond the supported limit): Synapse then answers 5xx for the
// seconds until the node serves again. A read of the history that fails with
// a 5xx is asked again, for at most tolerate, until the node answers; the
// same loss checks then run on the history finally read. When the node does
// not answer within tolerate, the test fails and says that no node served,
// which is a different failure from one 5xx. Any other error, and every
// check of what the history holds, is as strict as in verifyServes. With
// tolerate 0 a 5xx is fatal.
func (c *autoCluster) verifyServesTolerating(n *node, scenario string, allow func(wlSend) bool, tolerate time.Duration) []wlSend {
	t := c.t()
	ctx, cancel := ctxFor(3*time.Minute + tolerate)
	defer cancel()
	mx := c.client(n)
	c.e.waitFor(2*time.Minute, n.id+": Synapse answers on its published port", func() (bool, string) {
		if err := mx.health(ctx); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
	// Only sends that were answered before the history is read can be
	// expected in it.
	var sends []wlSend
	if c.wl != nil {
		sends = c.wl.snapshot()
	}
	asOf := time.Now()
	got, err := mx.history(ctx, c.room)
	if tolerate > 0 {
		var me *matrixError
		first := err
		for deadline := time.Now().Add(tolerate); errors.As(err, &me) && me.Status >= 500; {
			if time.Now().After(deadline) {
				t.Fatalf("%s: %s: no node served: the room history still failed %v after the first error (%v), last: %v",
					scenario, n, tolerate, first, err)
			}
			c.e.mon.note("%s: %s answered the history read with %v while its Postgres is between a stop and a start; asked again", scenario, n, err)
			time.Sleep(3 * time.Second)
			c.e.waitFor(tolerate, n.id+": Synapse answers on its published port again", func() (bool, string) {
				if herr := mx.health(ctx); herr != nil {
					return false, herr.Error()
				}
				return true, ""
			})
			// Only sends answered before this read can be expected in it.
			if c.wl != nil {
				sends = c.wl.snapshot()
			}
			asOf = time.Now()
			got, err = mx.history(ctx, c.room)
		}
	}
	if err != nil {
		t.Fatalf("%s: %v", n, err)
	}
	present := map[string]bool{}
	for _, b := range got {
		present[b] = true
	}
	for _, body := range c.sent {
		if !present[body] {
			t.Fatalf("%s: %q, sent and acknowledged during bring-up, is missing", n, body)
		}
	}
	var lost, bad []wlSend
	acked := 0
	for _, s := range sends {
		if !s.acked || !s.end.Before(asOf) {
			continue
		}
		acked++
		switch {
		case present[s.body] || c.excused[s.body] != "":
		case allow != nil && allow(s):
			lost = append(lost, s)
			c.excused[s.body] = scenario
		default:
			bad = append(bad, s)
		}
	}
	if len(bad) > 0 {
		t.Fatalf("%s: %d acknowledged messages are missing and their loss is not explained by this scenario:\n%s",
			n, len(bad), describeSends(bad, 20))
	}
	for _, item := range c.media {
		data, err := mx.download(ctx, item.mxc)
		if err != nil {
			t.Fatalf("%s: %v", n, err)
		}
		if string(data) != string(item.content) {
			t.Fatalf("%s: %s differs from what was uploaded", n, item.name)
		}
	}
	c.e.logf("%s serves all %d scenario messages, %d of %d acknowledged workload messages (%d excused in all, %d now) and %d media files",
		n, len(c.sent), acked-len(c.excused), acked, len(c.excused), len(lost), len(c.media))
	return lost
}

// lastReplicated returns the number of the newest workload message in n's
// database, and when it was asked.
func (c *autoCluster) lastReplicated(n *node) (int, time.Time) {
	t := c.t()
	q := fmt.Sprintf(`SELECT ej.json FROM events e JOIN event_json ej USING (event_id) `+
		`WHERE e.room_id = '%s' AND e.type = 'm.room.message' ORDER BY e.stream_ordering DESC LIMIT 1`, c.room)
	out, err := n.sqlCLI(q)
	at := time.Now()
	if err != nil {
		t.Fatalf("%s: newest replicated message: %v", n, err)
	}
	var ev struct {
		Content struct {
			Body string `json:"body"`
		} `json:"content"`
	}
	_ = json.Unmarshal([]byte(out), &ev)
	seq, _ := workloadSeq(ev.Content.Body)
	return seq, at
}

// lagOf returns the replication lag Patroni reports for member, as the
// leader's status shows it.
func lagOf(r agent.StatusReport, member string) int64 {
	if r.Auto == nil || r.Auto.Patroni == nil {
		return -1
	}
	for _, m := range r.Auto.Patroni.Members {
		if m.Name == member {
			return m.LagBytes
		}
	}
	return -1
}

// firstUp polls a node's Synapse /health and /leader endpoints from now on
// and reports when each first succeeded.
type firstUp struct {
	health, leader time.Time
}

func (n *node) watchUp(ctx context.Context) <-chan firstUp {
	out := make(chan firstUp, 1)
	go func() {
		var f firstUp
		defer func() { out <- f }()
		mx := newMatrixClient(n.synapseURL())
		mx.hc.Timeout = 2 * time.Second
		for f.health.IsZero() || f.leader.IsZero() {
			select {
			case <-ctx.Done():
				return
			case <-time.After(200 * time.Millisecond):
			}
			if f.health.IsZero() && mx.health(ctx) == nil {
				f.health = time.Now()
			}
			if f.leader.IsZero() {
				if code, _, err := n.leaderEndpoint(); err == nil && code == 200 {
					f.leader = time.Now()
				}
			}
		}
	}()
	return out
}

func first(ts []time.Time) (time.Time, bool) {
	if len(ts) == 0 {
		return time.Time{}, false
	}
	return slices.MinFunc(ts, func(x, y time.Time) int { return x.Compare(y) }), true
}

func since(t0, t time.Time) string {
	return fmt.Sprintf("%+.3fs", t.Sub(t0).Seconds())
}

// outage describes the workload's failed attempts in a window: how many, and
// how long from the first to the last.
func outage(failed []wlSend) string {
	if len(failed) == 0 {
		return "no failed attempts"
	}
	return fmt.Sprintf("%d failed attempts from %s to %s (%v)", len(failed), failed[0].start.Format("15:04:05.000"),
		failed[len(failed)-1].end.Format("15:04:05.000"), failed[len(failed)-1].end.Sub(failed[0].start).Round(time.Millisecond))
}

// --- the leader site is lost ------------------------------------------------------------

func (c *autoCluster) leaderSiteLost() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	// D43: etcd's leadership is on the standby's member, so the power cut
	// costs no etcd election, and the lock expires one ttl after the old
	// leader's last renewal (the fast path of a failover).
	c.waitPlacement("LeaderSiteLost", nw, 3*time.Minute).check(c)
	term0 := c.raftTermOn(nw)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	lag := lagOf(old.mustStatus(), nw.id)
	lastSeq, measured := c.lastReplicated(nw)

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	up := nw.watchUp(ctx)
	c.e.mon.note("power cut at %s", old)
	killed := old.powerCut()
	c.reportf("LeaderSiteLost: just before the power cut %s had workload messages up to %d (asked %v before the cut); Patroni lag %d bytes",
		nw, lastSeq, killed.Sub(measured).Round(time.Millisecond), lag)

	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	c.epoch++
	c.leader = nw
	var f firstUp
	select {
	case f = <-up:
	case <-time.After(30 * time.Second):
		cancel()
		f = <-up
	}
	synStart, _ := first(c.e.mon.synapseStartsSince(nw, killed))
	writable, _ := first(func() []time.Time { b, _ := c.e.mon.writableSince(nw, killed); return b }())
	c.reportf("LeaderSiteLost: after the power cut at %s: %s writable %s, Synapse started %s, healthy %s, /leader 200 %s (epoch %d)",
		old, nw, since(killed, writable), since(killed, synStart), since(killed, f.health), since(killed, f.leader), st.Node.Epoch)
	// The term is read after the new Postgres became writable, that is after
	// the lock expired: the same term means no election before it.
	term1 := c.raftTermOn(nw)
	elections := c.electionLines(killed, nw, c.w)
	c.reportf("LeaderSiteLost: etcd's leader was %s's member at the cut; raft term %d before and %d after the lock expired; "+
		"election lines since the cut: %d", nw, term0, term1, len(elections))
	if term1 != term0 {
		t.Errorf("LeaderSiteLost: etcd held an election after the power cut although its leader was %s's member (term %d to %d):\n%s",
			nw, term0, term1, strings.Join(elections, "\n"))
	}
	// The old leader could not release its record: the takeover waits (D32 rule 3).
	c.checkTakeoverWait("LeaderSiteLost", nw, killed, synStart)

	// The witness's status reads the record within its own 5 s budget, so
	// one call can end with no record because the read timed out (CI: status
	// calls of 5 to 9 s after the site loss, against under 0.45 s normally).
	// It is asked again for up to a minute; a record that is there but not
	// node-b at this epoch is not retried, and fails at once.
	wsFrom := time.Now()
	var wsCalls int
	var wsLast time.Duration
	// Report only, never a failure: the first call that failed, showed no
	// record or took over 2 s, which later calls would otherwise hide (the
	// wait keeps only the last call's details), and the witness agent's
	// resolver state, read from the first call that took over 3 s (see
	// witnessResolverState). Both are reported after the wait, and also when
	// it fails.
	var wsFirst string
	var dnsCh chan string
	var dnsCall int
	var dnsTook time.Duration
	reported := false
	reportWitnessTrouble := func() {
		if reported {
			return
		}
		reported = true
		if wsFirst != "" {
			c.reportf("LeaderSiteLost: the first slow or failed witness status call (report only): %s", wsFirst)
		}
		if dnsCh != nil {
			c.reportf("LeaderSiteLost: the witness agent's resolver, read when status call %d took %v (report only): %s",
				dnsCall, dnsTook.Round(time.Millisecond), <-dnsCh)
		}
	}
	defer reportWitnessTrouble()
	c.e.waitFor(time.Minute, fmt.Sprintf("LeaderSiteLost: the witness shows the leader record %s at epoch %d", nw.id, c.epoch), func() (bool, string) {
		began := time.Now()
		rep, raw, code, err := c.w.statusWithinRaw(30 * time.Second)
		wsLast = time.Since(began)
		wsCalls++
		if wsFirst == "" && (err != nil || rep.Auto == nil || rep.Auto.LeaderRecord == nil || wsLast > 2*time.Second) {
			wsFirst = fmt.Sprintf("call %d, %v after the wait began: %s", wsCalls, began.Sub(wsFrom).Round(time.Millisecond),
				describeStatusCall(wsLast, code, err, raw))
		}
		if dnsCh == nil && wsLast > 3*time.Second {
			dnsCh, dnsCall, dnsTook = make(chan string, 1), wsCalls, wsLast
			go func() { dnsCh <- c.witnessResolverState(40 * time.Second) }()
		}
		if err != nil {
			return false, fmt.Sprintf("witness status failed after %v: %v", wsLast.Round(time.Millisecond), err)
		}
		if rep.Auto == nil {
			return false, "the witness's status has no auto section"
		}
		if rec := rep.Auto.LeaderRecord; rec != nil {
			if rec.Node != nw.id || rec.Epoch != c.epoch {
				t.Fatalf("the leader record is %+v, want %s at epoch %d (status read in %v; leader record error %q; etcd quorum %+v)",
					rec, nw.id, c.epoch, wsLast.Round(time.Millisecond), rep.Auto.LeaderRecordError, quorumOf(rep))
			}
			return true, ""
		}
		return false, fmt.Sprintf("no leader record in the witness's status (a failed read, an absent key or no etcd client): leader record error %q; etcd quorum %+v; the call took %v",
			rep.Auto.LeaderRecordError, quorumOf(rep), wsLast.Round(time.Millisecond))
	})
	if wsCalls > 1 || wsLast > 2*time.Second {
		c.reportf("LeaderSiteLost: the witness showed the leader record %s at epoch %d after %v and %d status calls (the last took %v)",
			nw, c.epoch, time.Since(wsFrom).Round(time.Millisecond), wsCalls, wsLast.Round(time.Millisecond))
	}
	reportWitnessTrouble()
	c.assertLeaderEndpoints()

	lost := c.verifyServes(nw, "LeaderSiteLost", func(s wlSend) bool { return s.via == old.id && s.seq > lastSeq })
	_, failed := c.wl.window(killed, time.Now())
	c.reportf("LeaderSiteLost: %d acknowledged messages lost, all sent after the last one %s had at the cut (within the replication lag); workload: %s",
		len(lost), nw, outage(failed))
	if len(lost) > 0 {
		c.e.logf("lost:\n%s", describeSends(lost, 20))
	}

	for _, n := range []*node{nw, c.w} {
		n.waitStatus(time.Minute, "warns that the cluster cannot lose another member", func(r agent.StatusReport) (bool, string) {
			q := quorumOf(r)
			return q.HasQuorum && q.Tolerates == 0 && hasWarning(r, "tolerates no further failure"), fmt.Sprintf("quorum %+v", q)
		})
		if r := n.synha("status"); !strings.Contains(r.stdout, "tolerates no further failure") {
			t.Fatalf("%s: status does not warn that the cluster cannot lose another member:\n%s", n, r)
		}
	}
	for _, s := range old.services {
		if starts := c.e.mon.startsSince(old.container(s), killed); len(starts) > 0 {
			t.Fatalf("%s started again after the power cut", old.container(s))
		}
	}
	c.noKills("LeaderSiteLost", killed, nw)
}

// statusCallDetail is the part of `synha status --json` that says why a read
// failed. It is decoded from the JSON, not taken from agent.StatusReport, so
// that the "no answer within" fields (D56: a member's probe, or the peer, that
// had not answered when the agent stopped waiting) are shown once the agent
// reports them, and the test builds against an agent that does not.
type statusCallDetail struct {
	Auto *struct {
		LeaderRecordError string `json:"leader_record_error"`
		Etcd              []struct {
			Endpoint       string `json:"endpoint"`
			Member         string `json:"member"`
			Reachable      bool   `json:"reachable"`
			Error          string `json:"error"`
			NoAnswerWithin string `json:"no_answer_within"`
		} `json:"etcd"`
		Quorum *struct {
			Total   int `json:"total"`
			Healthy int `json:"healthy"`
		} `json:"quorum"`
		LeaderRecord *struct {
			Node  string `json:"node"`
			Epoch uint64 `json:"epoch"`
		} `json:"leader_record"`
	} `json:"auto"`
	Peer *struct {
		NodeID         string `json:"node_id"`
		Reachable      bool   `json:"reachable"`
		Error          string `json:"error"`
		NoAnswerWithin string `json:"no_answer_within"`
	} `json:"peer"`
}

// describeStatusCall describes one `synha status --json` call for a report:
// how long it took, its exit code and error, the leader record or why it is
// missing, and each etcd member's and the peer's answer. The error text names
// the stage that stalled ("lookup site-w.e2e ...: i/o timeout" is the
// resolver, "dial tcp ...: i/o timeout" the network, a deadline once
// connected etcd).
func describeStatusCall(took time.Duration, code int, err error, raw string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "took %v, exit %d", took.Round(time.Millisecond), code)
	if err != nil {
		fmt.Fprintf(&b, ", error: %s", truncate(err.Error(), 300))
	}
	var d statusCallDetail
	if jerr := json.Unmarshal([]byte(raw), &d); jerr != nil {
		fmt.Fprintf(&b, "; output not readable as a report (%v): %q", jerr, truncate(strings.TrimSpace(raw), 300))
		return b.String()
	}
	if d.Auto == nil {
		b.WriteString("; no auto section")
	} else {
		a := d.Auto
		switch {
		case a.LeaderRecord != nil:
			fmt.Fprintf(&b, "; leader record %s at epoch %d", a.LeaderRecord.Node, a.LeaderRecord.Epoch)
		case a.LeaderRecordError != "":
			fmt.Fprintf(&b, "; no leader record: %s", truncate(a.LeaderRecordError, 300))
		default:
			b.WriteString("; no leader record and no error for it")
		}
		if a.Quorum != nil {
			fmt.Fprintf(&b, "; quorum %d of %d", a.Quorum.Healthy, a.Quorum.Total)
		}
		for _, m := range a.Etcd {
			fmt.Fprintf(&b, "; etcd %s (%s) reachable %v", orDash(m.Member), m.Endpoint, m.Reachable)
			if m.NoAnswerWithin != "" {
				fmt.Fprintf(&b, ", no answer within %s", m.NoAnswerWithin)
			}
			if m.Error != "" {
				fmt.Fprintf(&b, ", error: %s", truncate(m.Error, 200))
			}
		}
	}
	if p := d.Peer; p != nil {
		fmt.Fprintf(&b, "; peer %s reachable %v", orDash(p.NodeID), p.Reachable)
		if p.NoAnswerWithin != "" {
			fmt.Fprintf(&b, ", no answer within %s", p.NoAnswerWithin)
		}
		if p.Error != "" {
			fmt.Fprintf(&b, ", error: %s", truncate(p.Error, 200))
		}
	}
	return b.String()
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// witnessResolverState reads, inside the witness's agent container, what
// tells a resolver stall from a network one: /etc/resolv.conf, then for each
// member's name (the witness's own included: its agent asks its own member
// first, by name) a timed lookup through the C library (getent hosts; musl
// asks every nameserver at once) and through each nameserver alone (busybox
// nslookup NAME SERVER). The agent is built with CGO_ENABLED=0 and so uses
// Go's resolver, which asks the nameservers in order and waits 5 s for each:
// one that does not answer costs every lookup the agent's whole 5 s status
// budget. The image is alpine (deploy/images/agent/Containerfile), whose
// busybox and musl utilities give cat, getent, nslookup and timeout; nothing
// is added to it. Each lookup is bounded inside the container (timeout) and
// by its exec; steps that would start after budget are skipped and named.
// It runs in its own goroutine and never touches the test's t.
func (c *autoCluster) witnessResolverState(budget time.Duration) string {
	end := time.Now().Add(budget)
	var parts []string
	step := func(label string, timeout time.Duration, cmd ...string) (string, bool) {
		if time.Now().After(end) {
			parts = append(parts, label+": skipped (past the "+budget.String()+" budget)")
			return "", false
		}
		began := time.Now()
		r, err := c.w.cliExec(timeout, svcAgent, cmd...)
		took := time.Since(began).Round(time.Millisecond)
		out := strings.TrimSpace(r.output())
		switch {
		case err != nil:
			parts = append(parts, fmt.Sprintf("%s: %v, exec failed: %v %q", label, took, err, truncate(out, 160)))
		default:
			parts = append(parts, fmt.Sprintf("%s: %v, exit %d %q", label, took, r.code, truncate(nslookupAnswer(out), 200)))
		}
		return r.stdout, err == nil && r.code == 0
	}
	resolv, _ := step("cat /etc/resolv.conf", 10*time.Second, "cat", "/etc/resolv.conf")
	var servers []string
	for _, l := range strings.Split(resolv, "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == "nameserver" {
			servers = append(servers, f[1])
		}
	}
	var names []string
	for _, n := range c.e.nodes() {
		names = append(names, n.member)
	}
	for _, name := range names {
		step("getent hosts "+name, 15*time.Second, "timeout", "8", "getent", "hosts", name)
	}
	for _, srv := range servers {
		for _, name := range names {
			step("nslookup "+name+" "+srv, 12*time.Second, "timeout", "6", "nslookup", name, srv)
		}
	}
	return strings.Join(parts, "; ")
}

// nslookupAnswer drops busybox nslookup's lines about the server it asked,
// keeping the answer or the failure, on one line; other output passes
// through with its lines joined.
func nslookupAnswer(out string) string {
	var keep []string
	for _, l := range strings.Split(out, "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "Server:") || (strings.HasPrefix(l, "Address:") && strings.HasSuffix(l, ":53")) {
			continue
		}
		keep = append(keep, l)
	}
	return strings.Join(keep, " / ")
}

// --- the old leader returns ----------------------------------------------------------------

func (c *autoCluster) oldLeaderReturns() {
	t := c.t()
	old := c.leader.peer
	leader := c.etcdLeaderVia(c.leader)
	back := time.Now()
	c.e.mon.note("%s boots", old)
	old.boot()
	old.waitAutoStandby(5*time.Minute, c.epoch)
	c.w.waitStatus(2*time.Minute, "tolerance back to 1", func(r agent.StatusReport) (bool, string) {
		q := quorumOf(r)
		return q.Healthy == 3 && q.Tolerates == 1, fmt.Sprintf("quorum %+v", q)
	})
	c.leader.waitStatus(time.Minute, old.id+" listed as a streaming replica, no tolerance warning", func(r agent.StatusReport) (bool, string) {
		if hasWarning(r, "tolerates no further failure") {
			return false, "still warns"
		}
		if r.Auto == nil || r.Auto.Patroni == nil {
			return false, "no Patroni view"
		}
		for _, m := range r.Auto.Patroni.Members {
			if m.Name == old.id && isReplica(m.Role) && m.State == "streaming" {
				return true, ""
			}
		}
		return false, "not listed as a streaming replica"
	})
	if starts := c.e.mon.synapseStartsSince(old, back); len(starts) > 0 {
		t.Fatalf("the returned old leader %s started Synapse", old)
	}
	if began, _ := c.e.mon.writableSince(old, back); len(began) > 0 {
		t.Fatalf("the returned old leader's Postgres was writable at %s", c.e.mon.rel(began[0]))
	}
	c.assertLeaderEndpoints()
	// File sync towards it resumes.
	item := c.uploadMedia()
	c.waitMediaOn(old, item)
	c.verifyServes(c.leader, "OldLeaderReturns", nil)
	c.noKills("OldLeaderReturns", back, old, c.leader)
	c.reportf("OldLeaderReturns: %s is a streaming replica %v after it booted, never started Synapse, and receives files again",
		old, time.Since(back).Round(time.Second))
	c.peerReturn("OldLeaderReturns", old, leader, old.poweredOff, back, false)
	// The serving node's agent moves etcd's leadership from its own member
	// to the returned standby's (D43), with no failed send.
	c.waitPlacement("OldLeaderReturns", old, 3*time.Minute).check(c)
}

func isReplica(role string) bool {
	return role == "replica" || role == "sync_standby" || role == "quorum_standby"
}

// --- the standby site is lost -----------------------------------------------------------------

// standbySiteLost loses the standby site while etcd's leadership is on the
// standby's member, where the serving node's agent keeps it (D43). That is
// the case D43 leaves exposed: etcd elects a new leader, and while it has
// none the serving node's Patroni may run out of its keepalive's retries and
// demote (about 1 loss in 10 by the model, design D43). Safety only: whether
// Patroni demoted, and what it cost, is recorded. With the standby gone the
// agent keeps leadership on its own member; once the standby is back, on the
// standby's again.
func (c *autoCluster) standbySiteLost() {
	t := c.t()
	ld, sb := c.leader, c.leader.peer
	c.waitPlacement("StandbySiteLost", sb, 3*time.Minute).check(c)
	term0 := c.raftTermOn(ld)
	epoch0 := c.epoch
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	c.e.mon.note("power cut at %s (its etcd member leads)", sb)
	killed := sb.powerCut()
	from := killed.Add(-2 * time.Second)
	c.waitPatroniForgets(ld, sb)
	gone := time.Now()
	if l := c.waitAnyLeader(3 * time.Minute); l != ld {
		t.Fatalf("StandbySiteLost: %s leads after the standby %s was lost, not %s", l, sb, ld)
	}
	c.wl.waitAcked(time.Minute, gone, 25, "the workload runs after the standby left the cluster view")
	ok, failed := c.wl.window(from, time.Time{})
	elections := c.electionLines(killed, ld, c.w)
	elected := firstElected(elections)
	term1 := c.raftTermOn(ld)
	demoted := c.demotionsSince(killed, ld)
	stops := c.e.mon.synapseStopsSince(ld, killed)
	leaderless := "not seen"
	if !elected.IsZero() {
		leaderless = elected.Sub(killed).Round(10 * time.Millisecond).String()
	}
	c.noKills("StandbySiteLost", killed, ld)
	c.reportf("StandbySiteLost (etcd leader on the standby's member): etcd elected a leader %s after the cut (term %d to %d); "+
		"Patroni demotions: %d%s; Synapse stops on %s: %d; epoch %d to %d; workload %d sends, %s",
		leaderless, term0, term1, len(demoted), firstOf(demoted), ld, len(stops), epoch0, c.epoch, ok, outage(failed))
	// The standby gone, the serving node's agent keeps leadership on its
	// own member.
	c.waitPlacement("StandbySiteLost", ld, 2*time.Minute)

	leader := c.etcdLeaderVia(ld)
	c.e.mon.note("%s boots", sb)
	back := time.Now()
	sb.boot()
	sb.waitAutoStandby(5*time.Minute, c.epoch)
	if starts := c.e.mon.synapseStartsSince(sb, back); len(starts) > 0 {
		t.Fatalf("the returned standby %s started Synapse", sb)
	}
	c.peerReturn("StandbySiteLost", sb, leader, killed, back, false)
	c.waitPlacement("StandbySiteLost", sb, 3*time.Minute).check(c)
	c.verifyServes(ld, "StandbySiteLost", nil)
	c.noKills("StandbySiteLost", back, ld, sb)
	c.reportf("StandbySiteLost: %s streams again %v after it booted", sb, time.Since(back).Round(time.Second))
}

// --- the witness is lost ----------------------------------------------------------------------

func (c *autoCluster) witnessLost() {
	t := c.t()
	ld, w := c.leader, c.w
	// D43: etcd's leadership is on the standby's member, so losing the
	// witness costs no election at all.
	c.waitPlacement("WitnessLost", ld.peer, 3*time.Minute).check(c)
	term0 := c.raftTermOn(ld)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	c.e.mon.note("power cut at %s", w)
	killed := w.powerCut()
	from := killed.Add(-2 * time.Second)
	for _, n := range c.e.dataNodes() {
		n.waitStatus(time.Minute, "warns that the cluster cannot lose another member", func(r agent.StatusReport) (bool, string) {
			q := quorumOf(r)
			return q.HasQuorum && q.Healthy == 2 && q.Tolerates == 0 && hasWarning(r, "tolerates no further failure"), fmt.Sprintf("quorum %+v", q)
		})
	}
	if r := ld.synha("status"); !strings.Contains(r.stdout, "tolerates no further failure") || !strings.Contains(r.stdout, w.id) {
		t.Fatalf("status on the leader does not warn that the witness is down and nothing more may fail:\n%s", r)
	}
	// At least one lock ttl of traffic without the witness.
	need := int(c.ttl/workloadEvery) + 10
	c.wl.waitAcked(3*time.Minute, killed, need, fmt.Sprintf("%d acknowledged sends (more than one lock ttl) without the witness", need))
	ok, failed := c.wl.window(from, time.Time{})
	if len(failed) > 0 {
		t.Fatalf("the workload failed while the witness was down (%d succeeded):\n%s", ok, describeSends(failed, 20))
	}
	st := ld.waitAutoLeader(time.Minute, c.epoch)
	if stops := c.e.mon.synapseStopsSince(ld, killed); len(stops) > 0 {
		t.Fatalf("Synapse on the leader %s stopped at %s while the witness was down", ld, c.e.mon.rel(stops[0]))
	}
	term1 := c.raftTermOn(ld)
	if elections := c.electionLines(killed, ld, ld.peer); term1 != term0 || len(elections) > 0 {
		t.Errorf("WitnessLost: etcd held an election although its leader was %s's member (term %d to %d):\n%s",
			ld.peer, term0, term1, strings.Join(elections, "\n"))
	}
	if demoted := c.demotionsSince(killed, ld); len(demoted) > 0 {
		t.Errorf("WitnessLost: Patroni demoted:\n%s", strings.Join(demoted, "\n"))
	}
	c.reportf("WitnessLost: %s kept serving at epoch %d for %v without the witness; %d sends, none failed; raft term %d before and after",
		ld, st.Node.Epoch, time.Since(killed).Round(time.Second), ok, term1)

	leader := c.etcdLeaderVia(ld)
	c.e.mon.note("%s boots", w)
	booted := time.Now()
	w.boot()
	w.waitQuorum(2*time.Minute, 3)
	ld.waitStatus(time.Minute, "tolerance back to 1", func(r agent.StatusReport) (bool, string) {
		q := quorumOf(r)
		return q.Healthy == 3 && q.Tolerates == 1 && !hasWarning(r, "tolerates no further failure"), fmt.Sprintf("quorum %+v", q)
	})
	c.peerReturn("WitnessLost", w, leader, killed, booted, false)
	ok, failed = c.wl.window(from, time.Time{})
	if len(failed) > 0 {
		t.Fatalf("the workload failed while the witness was down or returning (%d succeeded):\n%s", ok, describeSends(failed, 20))
	}
	c.verifyServes(ld, "WitnessLost", nil)
	c.noKills("WitnessLost", killed, ld, ld.peer)
}

// --- the leader is cut off ------------------------------------------------------------------

func (c *autoCluster) leaderIsolated() {
	t := c.t()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the partition")
	lastSeq, _ := c.lastReplicated(nw)

	// The tight case: etcd's leader on the side that keeps quorum, so that
	// no etcd election renews the lock's lease after the cut and it expires
	// one ttl after the isolated node's last renewal. (A node that is cut off
	// while its own etcd member leads is the easier case: the members that
	// keep quorum elect a new leader, which gives every lease a full ttl
	// again.) Wait until the isolated node has renewed the lock after the
	// move, which ends the lease extension the move itself caused.
	cluster := old.autoConfig().Auto.Cluster
	defer c.placeLeaderOn(c.w, "LeaderIsolated")()
	moved := time.Now()
	var prev time.Duration
	renewed := false
	c.e.waitFor(time.Minute, "the leader lock renewed by "+old.id+" after the etcd leader moved", func() (bool, string) {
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
	c.e.sealNetworks()
	etcdLeader, _, _ := c.e.etcdLeader()

	c.e.mon.note("cut %s off the link (etcd leader %s)", old, etcdLeader)
	t0 := time.Now()
	old.cutLink()
	t1 := time.Now()
	// Read the lock's life once the cut is complete: a renewal during the
	// cut would make an earlier reading too short.
	lockExpiry := c.startLockExpiry(cluster, 45*time.Second)
	c.e.logf("%s is off the link (%v to disconnect %d containers)", old, t1.Sub(t0).Round(time.Millisecond), len(old.linked()))
	old.assertCutOff(nw, c.w)

	// The isolated node, seen through its own agent. If it keeps leading, the
	// partition is checked again before the scenario fails.
	isolated := func(r agent.StatusReport) (bool, string) {
		switch {
		case r.Node.Role == "leader":
			return false, "still leader"
		case r.Node.Synapse.Running:
			return false, "Synapse running"
		case quorumOf(r).HasQuorum:
			return false, fmt.Sprintf("quorum %+v", quorumOf(r))
		}
		return true, ""
	}
	for deadline := time.Now().Add(2 * time.Minute); ; {
		r, _, err := old.status()
		if err == nil {
			if ok, _ := isolated(r); ok {
				break
			}
		}
		if time.Now().After(deadline) {
			old.assertCutOff(nw, c.w)
			t.Fatalf("%s still serves 2m after it was cut off: %s", old, describe(r))
		}
		time.Sleep(time.Second)
	}
	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	c.epoch++
	c.leader = nw

	// The old leader is fenced when its Synapse and its Postgres went down
	// for the last time (a stop followed by another start would not count).
	var sb, pb, pa, sa time.Time
	c.e.waitFor(time.Minute, "the monitor has the whole handover", func() (bool, string) {
		var ok1, ok2, ok3, ok4 bool
		sb, ok1 = c.e.mon.synapseStoppedAt(old)
		pb, ok2 = c.e.mon.writableEndedAt(old)
		ok1, ok2 = ok1 && !sb.Before(t0), ok2 && !pb.Before(t0)
		began, _ := c.e.mon.writableSince(nw, t0)
		pa, ok3 = first(began)
		sa, ok4 = first(c.e.mon.synapseStartsSince(nw, t0))
		return ok1 && ok2 && ok3 && ok4, fmt.Sprintf("old Synapse stopped %v, old Postgres not writable %v, new writable %v, new Synapse started %v",
			ok1, ok2, ok3, ok4)
	})
	fence := sb
	if pb.After(fence) {
		fence = pb
	}
	c.reportf("LeaderIsolated: timeline from the cut of %s (%s to %s): old Synapse stopped %s, old Postgres not writable %s, "+
		"%s Postgres writable %s, %s Synapse started %s (epoch %d)",
		old, since(t0, t0), since(t0, t1), since(t0, sb), since(t0, pb), nw, since(t0, pa), nw, since(t0, sa), st.Node.Epoch)
	w := lockExpiry()
	c.reportf("LeaderIsolated: etcd leader at the cut %s, lock lease %v left after the cut (so the lock could pass %s); "+
		"margins: the old leader was fenced %v before the earliest of that, %v before the new Postgres became writable and %v before the new Synapse started",
		etcdLeader, w.first, w.String(t0), w.margin(fence),
		pa.Sub(fence).Round(time.Millisecond), sa.Sub(fence).Round(time.Millisecond))
	c.judgeFence("LeaderIsolated", "the isolated leader "+old.id+" was fenced", t0, fence, w)
	if !fence.Before(pa) || !fence.Before(sa) {
		t.Errorf("ORDER BROKEN: the isolated leader %s was not fenced (Synapse stopped %s, Postgres not writable %s) before %s "+
			"became writable (%s) and started Synapse (%s)", old, since(t0, sb), since(t0, pb), nw, since(t0, pa), since(t0, sa))
	}

	// The side that keeps quorum is never fenced; the isolated leader may be,
	// when its Patroni's demote is late (auto_fence.go, case 3).
	c.noKills("LeaderIsolated", t0, nw)
	lost := c.verifyServes(nw, "LeaderIsolated", func(s wlSend) bool {
		return s.via == old.id && (s.seq > lastSeq || !s.start.Before(t0))
	})
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("LeaderIsolated: %d acknowledged messages lost, all acknowledged by the isolated %s after the last one %s had before the cut; workload: %s",
		len(lost), old, nw, outage(failed))

	c.e.mon.note("heal the link of %s", old)
	healed := time.Now()
	old.healLink()
	old.waitAutoStandby(5*time.Minute, c.epoch)
	if starts := c.e.mon.synapseStartsSince(old, t0); len(starts) > 0 {
		t.Fatalf("the isolated old leader %s started Synapse at %s", old, c.e.mon.rel(starts[0]))
	}
	if began, _ := c.e.mon.writableSince(old, t0); len(began) > 0 {
		t.Fatalf("the isolated old leader's Postgres became writable at %s", c.e.mon.rel(began[0]))
	}
	c.assertLeaderEndpoints()
	c.reportf("LeaderIsolated: after the heal %s is a streaming replica again in %v and never served", old, time.Since(healed).Round(time.Second))
	// The returning member and its leader over a link that was silent for
	// the cut (D44).
	c.peerReturn("LeaderIsolated", old, etcdLeader, t0, healed, true)
}

// --- quorum is lost ---------------------------------------------------------------------------

func (c *autoCluster) noQuorum() {
	t := c.t()
	ld, sb, w := c.leader, c.leader.peer, c.w
	sb.waitAutoStandby(time.Minute, c.epoch)
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the power cut")
	lastSeq, _ := c.lastReplicated(sb)

	c.e.mon.note("power cut at %s and %s", sb, w)
	t0 := powerCutAll(sb, w)
	// Quorum is gone when the second of the two etcd members has died; the
	// leader's last renewal was no later than that.
	var quorumLost time.Time
	for _, n := range []*node{sb, w} {
		at, ok := first(c.e.mon.diesSince(n.container(svcEtcd), t0))
		if !ok {
			t.Fatalf("the monitor saw no die event of %s", n.container(svcEtcd))
		}
		if at.After(quorumLost) {
			quorumLost = at
		}
	}

	var synStop, pgStop time.Time
	c.e.waitFor(3*time.Minute, ld.id+" stops serving", func() (bool, string) {
		var ok1, ok2 bool
		synStop, ok1 = c.e.mon.synapseStoppedAt(ld)
		pgStop, ok2 = c.e.mon.writableEndedAt(ld)
		ok1, ok2 = ok1 && !synStop.Before(t0), ok2 && !pgStop.Before(t0)
		return ok1 && ok2, fmt.Sprintf("Synapse down for good %v, Postgres not writable %v", ok1, ok2)
	})
	restarts := len(c.e.mon.synapseStartsSince(ld, t0))
	// The bounds are the design's (D58), counted from the loss, which comes
	// after the start of the leader's last successful read of the store.
	// Synapse: its lease watcher kills it 2 s before the serving lease of
	// that read ends (D39). Postgres: Patroni demotes it, and when Patroni
	// is late the agent's watchdog kills it 2 s before the lock's end as
	// that read showed it (D21). The lock ends at most ttl after Patroni's
	// last renewal, which came before the loss, or ttl plus etcd's election
	// timeout after a change of etcd's leader shortly before the loss: a new
	// etcd leader gives every lease a full ttl plus the election timeout
	// (D43). In CI run 12b the agent had moved etcd's
	// leadership a second before the cut, Patroni did not demote in time,
	// and the watchdog's kill came 30.66 s after the loss: 2 s before the
	// lock's end as the agent had read it, about 3 s before its real end.
	lease := ld.autoConfig().Auto.ServeLease
	lockMax := c.ttl + etcdElectionTimeout
	synAfter, pgAfter := synStop.Sub(quorumLost), pgStop.Sub(quorumLost)
	pgEnd := "no die event of its Postgres container, so Patroni demoted it"
	for _, d := range c.e.mon.diesSince(ld.container(svcPostgres), t0) {
		if !d.After(pgStop.Add(time.Second)) {
			pgEnd = fmt.Sprintf("its Postgres container died %v after the loss: the agent killed it, not Patroni's demotion",
				d.Sub(quorumLost).Round(time.Millisecond))
			break
		}
	}
	var moves []string
	for _, e := range parsePlacementLog(strings.Split(ld.logsSince(svcAgent, quorumLost.Add(-lockMax)), "\n")) {
		if e.kind == placeMoved && !e.at.After(quorumLost) && quorumLost.Sub(e.at) <= lockMax {
			moves = append(moves, fmt.Sprintf("%s to %s %v before the loss", e.from, e.to, quorumLost.Sub(e.at).Round(time.Millisecond)))
		}
	}
	c.reportf("NoQuorum: power cut at %s and %s began at %s, quorum lost %s; %s stopped Synapse for good %s after quorum was lost "+
		"(restarted it %d times in between) and its Postgres was not writable %s after (%s); etcd leadership moves by %s's agent "+
		"in the %v before the loss: %s (bounds: Synapse the serving lease %v, Postgres ttl %v plus etcd's election timeout %v; D58)",
		sb, w, c.e.mon.rel(t0), since(t0, quorumLost), ld, synAfter.Round(time.Millisecond), restarts,
		pgAfter.Round(time.Millisecond), pgEnd, ld, lockMax, orNone(strings.Join(moves, ", ")), lease, c.ttl, etcdElectionTimeout)
	if synAfter > lease {
		t.Errorf("%s's Synapse stopped %v after quorum was lost, after the serving lease (%v) of its last read of the store, "+
			"which began before the loss, had ended (D39)", ld, synAfter.Round(time.Millisecond), lease)
	}
	if pgAfter > lockMax {
		t.Errorf("%s's Postgres was writable %v after quorum was lost, later than the leader lock can last (ttl %v plus "+
			"etcd's election timeout %v; D21, D43)", ld, pgAfter.Round(time.Millisecond), c.ttl, etcdElectionTimeout)
	}
	ld.waitStatus(time.Minute, "says quorum is lost", func(r agent.StatusReport) (bool, string) {
		return hasProblem(r, "no quorum") && !r.Node.Synapse.Running && !r.Node.Postgres.Writable,
			strings.Join(r.Problems, "; ")
	})
	if r := ld.synha("status"); r.code != 1 || !containsAll(r.stdout, "NO QUORUM", "the coordination store has no quorum") {
		t.Fatalf("status on the node left alone must exit 1 and say that quorum is lost:\n%s", r)
	}
	if code, _, err := ld.leaderEndpoint(); err != nil || code != 503 {
		t.Fatalf("%s: /leader = %d (%v) without quorum, want 503", ld, code, err)
	}

	c.e.mon.note("%s and %s boot", sb, w)
	back := time.Now()
	sb.boot()
	w.boot()
	var leader, standby *node
	c.e.waitFor(5*time.Minute, "a leader emerges", func() (bool, string) {
		var detail []string
		for _, n := range c.e.dataNodes() {
			r, _, err := n.status()
			if err != nil {
				detail = append(detail, n.id+": "+err.Error())
				continue
			}
			if r.Node.Role == "leader" && r.Healthy && r.Node.Synapse.Healthy && r.Node.Traffic.Announced {
				leader, standby = n, n.peer
				return true, ""
			}
			detail = append(detail, fmt.Sprintf("%s: %s, problems %s", n.id, r.Node.Role, strings.Join(r.Problems, "; ")))
		}
		return false, strings.Join(detail, " | ")
	})
	st := leader.waitAutoLeader(time.Minute, 0)
	c.leader, c.epoch = leader, st.Node.Epoch
	standby.waitAutoStandby(5*time.Minute, c.epoch)
	c.reportf("NoQuorum: after the boot %s leads at epoch %d, %v after %s and %s came back; %s streams",
		leader, c.epoch, time.Since(back).Round(time.Second), sb, w, standby)
	c.assertLeaderEndpoints()
	lost := c.verifyServes(leader, "NoQuorum", func(s wlSend) bool {
		return leader != ld && s.via == ld.id && (s.seq > lastSeq || !s.start.Before(t0))
	})
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("NoQuorum: %d acknowledged messages lost; workload: %s", len(lost), outage(failed))
}

// powerCutAll kills the running containers of several sites in one command.
func powerCutAll(nodes ...*node) time.Time {
	var names []string
	for _, n := range nodes {
		for _, s := range n.services {
			if n.running(s) {
				names = append(names, n.container(s))
			}
		}
	}
	at := time.Now()
	nodes[0].cliMust(context.Background(), append([]string{"kill"}, names...)...)
	for _, n := range nodes {
		n.e.waitFor(time.Minute, n.id+": every container down", func() (bool, string) {
			for _, s := range n.services {
				if n.running(s) {
					return false, s + " still running"
				}
			}
			return true, ""
		})
	}
	return at
}
