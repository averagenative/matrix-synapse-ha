//go:build e2e

package e2e

// End-to-end test of "Moving a manual-mode cluster to automatic mode" in
// deploy/compose/auto/README.md, and of "Going back". A two-node cluster is
// brought up in MANUAL mode from deploy/compose/compose.yaml, with a Matrix
// user, a room, messages, media and a background workload. Then the README's
// steps 1 to 6 are followed command by command: S creates the cluster
// material, L enrolls, the witness enrolls, L's Postgres moves to the Patroni
// image in the outage of step 4, S's follows, and both finish the migration.
// A failover then shows that the cluster is a working automatic-mode cluster,
// and "Going back" (the "After step 4" procedure) returns it to a manual pair.
//
// The test is the README's procedure, so every operator command it runs is
// the README's, mapped onto the harness:
//
//   - `compose ...` is the node's compose command with deploy/compose/auto/
//     compose.yaml (or, on the witness, witness/compose.yaml); `compose -f
//     ../compose.yaml ...` is the same with deploy/compose/compose.yaml. Both
//     files have the same project and container names here, as they have in
//     the README, which is what lets the containers and volumes carry over.
//   - `../synha X` is the node's synha wrapper (`../../synha` on the witness).
//   - One node.env serves both files (the README's copied .env).
//   - Wherever the README creates or recreates a container that sits on the
//     private link, the test creates it, attaches it to the link and the
//     site's address network, and only then starts it: the harness's stand-in
//     for a host's private address, which exists before any container starts.
//   - Commands that ask for confirmation get --yes (the harness has no
//     terminal), and `compose exec` gets -T for the same reason.
//
// Where the README cannot be followed as written, the test runs the closest
// correct command and says so in a comment that starts with "README:".
//
// The invariant monitor runs for the whole time and declares no expected
// window: the migration must not make two writers, not even in the outage.
// The workload sends a message every 200 ms through whichever node's /leader
// endpoint answers; its failed attempts must all lie inside the outage the
// README announces (step 4, and the stretch of "Going back" between stopping
// L's agent and L's manual agent serving).

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

const (
	// manualCompose is the file `compose -f ../compose.yaml` names.
	manualCompose = "deploy/compose/compose.yaml"
	// migSlack is how long after the homeserver serves again a failed
	// workload attempt is still accepted as part of the outage: the
	// workload's own timeout is longer than the gap between "the status
	// says healthy" and the attempt that began just before it.
	migSlack = 5 * time.Second
)

func TestE2EAutoMigration(t *testing.T) {
	e := newAutoEnv(t)
	m := &migrationRun{
		autoCluster: &autoCluster{e: e, a: e.a, b: e.b, w: e.w, excused: map[string]string{}},
		autoCfg:     map[*node][]byte{},
	}
	c := m.autoCluster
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
	phases := []struct {
		name string
		run  func()
	}{
		{"ManualBringUp", m.manualBringUp},
		{"Migrate", m.migrate},
		{"FailoverAfterMigration", func() {
			c.provenFailover("FailoverAfterMigration")
			c.assertFullHealth("FailoverAfterMigration")
		}},
		{"GoingBack", m.goingBack},
	}
	for _, p := range phases {
		ok := t.Run(p.name, func(t *testing.T) {
			restore := e.use(t)
			defer restore()
			e.mon.note("phase %s begins", p.name)
			start := time.Now()
			p.run()
			e.mon.check(t, p.name)
			c.reportf("%s passed in %v", p.name, time.Since(start).Round(time.Second))
		})
		if !ok {
			c.reportf("%s FAILED; the later phases start from its end state and are not run", p.name)
			t.Fatalf("phase %s failed; the later phases start from its end state and are not run", p.name)
		}
	}
	e.mon.check(t, "end of run")
}

// migrationRun is the autoCluster of the test and what the migration needs to
// remember between its steps.
type migrationRun struct {
	*autoCluster
	// autoCfg is each data node's configuration as an automatic-mode node
	// would have it (what prepareAuto writes), kept for the "add the auto:
	// section" edit of "Before you start".
	autoCfg map[*node][]byte
	// l and s are the README's L and S of the migration.
	l, s *node
	// joins and pin are what `auto init` on S printed.
	joins map[string][2]string
	pin   string

	manualEpoch      uint64
	migStart, migEnd time.Time
	// outageLo and outageHi bound the outage of step 4: from just before the
	// first stop command to a few seconds after L serves again.
	outageLo, outageHi time.Time
}

// --- compose and configuration helpers ------------------------------------------------

// withCompose runs f with the node's compose commands using file.
func (n *node) withCompose(file string, f func()) {
	prev := n.composeFile
	n.composeFile = file
	defer func() { n.composeFile = prev }()
	f()
}

// composeIn is composeMust with the given compose file.
func (n *node) composeIn(file string, args ...string) cmdResult {
	var r cmdResult
	n.withCompose(file, func() { r = n.composeMust(args...) })
	return r
}

// migUp is `compose [-f file] up -d [--force-recreate] svcs` for services on
// the private link: the containers are created, attached to the link and the
// site's address network, and then started (see the top of the file).
func (n *node) migUp(file string, force bool, svcs ...string) {
	n.withCompose(file, func() {
		create := []string{"up", "--no-start"}
		if force {
			create = append(create, "--force-recreate")
		}
		n.composeMust(append(create, svcs...)...)
		n.attachSite(svcs...)
		n.composeMust(append([]string{"up", "-d"}, svcs...)...)
	})
}

func (n *node) configPath() string { return filepath.Join(n.dir, "config", "config.yaml") }

// wantLeaseWatcher checks whether n's Synapse container was made from the
// automatic-mode file, with the lease watcher (D39), or from the manual one.
func (n *node) wantLeaseWatcher(want bool, when string) {
	n.e.t.Helper()
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	env := n.cliMust(ctx, "inspect", "--format", "{{range .Config.Env}}{{println .}}{{end}}", n.container(svcSynapse)).stdout
	if got := strings.Contains(env, "SYNHA_SERVE_LEASE=/synha-lease/lease"); got != want {
		n.e.t.Fatalf("%s: Synapse's container %s: SYNHA_SERVE_LEASE set %v, want %v (made from the wrong compose file)", n, when, got, want)
	}
}

// editConfig changes the node's config.yaml in place, keeping the rest of the
// file as it was, and checks the result: it must parse as it is (mode manual
// or auto) and, with its mode set to auto, as the commands of the migration
// check it.
func (n *node) editConfig(edit func(root *yaml.Node)) {
	t := n.e.t
	t.Helper()
	data, err := os.ReadFile(n.configPath())
	if err != nil {
		t.Fatal(err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil || doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 {
		t.Fatalf("%s: config.yaml is not a mapping: %v", n, err)
	}
	edit(doc.Content[0])
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Parse(out.Bytes())
	if err != nil {
		t.Fatalf("%s: the edited config.yaml does not validate: %v\n%s", n, err, out.String())
	}
	if len(cfg.Auto.Members) > 0 {
		cfg.Mode = config.ModeAuto
		if err := cfg.Validate(); err != nil {
			t.Fatalf("%s: the edited config.yaml is not complete for automatic mode: %v\n%s", n, err, out.String())
		}
	}
	if err := os.WriteFile(n.configPath(), out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func yamlGet(m *yaml.Node, key string) *yaml.Node {
	for i := 0; m != nil && i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

func yamlSet(m *yaml.Node, key string, val *yaml.Node) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1] = val
			return
		}
	}
	m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, val)
}

// setMode is "set mode: <mode> in config.yaml": only that key changes.
func (n *node) setMode(mode string) {
	n.e.logf("%s: set mode: %s in config.yaml", n, mode)
	n.editConfig(func(root *yaml.Node) {
		yamlSet(root, "mode", &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: mode})
	})
}

// writeManualConfig writes the node's manual-mode config.yaml, generated from
// deploy/compose/config.example.yaml as prepare() does, with the site's member
// name as the address of every advertised endpoint: the witness and etcd reach
// the nodes by it later, and a manual node's Postgres reaches its peer by it.
func (n *node) writeManualConfig() {
	t := n.e.t
	example, err := os.ReadFile(filepath.Join(n.e.root, "deploy/compose/config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := nodeConfig(example, map[string]any{
		"node_id":                    n.id,
		"mode":                       "manual",
		"listen.advertise":           n.member + ":7480",
		"peer.timeout":               peerTimeout.String(),
		"synapse.container":          n.container(svcSynapse),
		"synapse.stop_timeout":       stopTimeout.String(),
		"synapse.health_interval":    autoHealthInterval.String(),
		"postgres.container":         n.container(svcPostgres),
		"postgres.advertise_address": n.member + ":5432",
		"sync.interval":              syncInterval.String(),
		"sync.advertise_address":     n.member + ":2222",
		"fencing.poll_interval":      pollInterval.String(),
		"sync.config_paths[]":        map[string]string{"example.org": serverName},
	})
	if err != nil {
		t.Fatalf("generate the manual config for %s: %v", n, err)
	}
	if _, err := config.Parse(cfg); err != nil {
		t.Fatalf("the manual config for %s does not validate: %v\n%s", n, err, cfg)
	}
	if err := os.WriteFile(n.configPath(), cfg, 0o644); err != nil {
		t.Fatal(err)
	}
}

// addAutoSection is "In your existing config directory's config.yaml add the
// auto: section and the changes from config.example.yaml: the members,
// auto.patroni, and a synapse.stop_timeout": private_address, the whole
// auto: mapping and synapse.stop_timeout, taken from the configuration the
// node would have in automatic mode. Everything else stays, mode: manual
// included.
func (n *node) addAutoSection(generated []byte) {
	var gen yaml.Node
	if err := yaml.Unmarshal(generated, &gen); err != nil || gen.Kind != yaml.DocumentNode || len(gen.Content) != 1 {
		n.e.t.Fatalf("%s: the generated automatic-mode config is not a mapping: %v", n, err)
	}
	g := gen.Content[0]
	addr, auto, stop := yamlGet(g, "private_address"), yamlGet(g, "auto"), yamlGet(yamlGet(g, "synapse"), "stop_timeout")
	if addr == nil || auto == nil || stop == nil {
		n.e.t.Fatalf("%s: the generated automatic-mode config lacks private_address, auto or synapse.stop_timeout", n)
	}
	n.e.logf("%s: add the auto: section, private_address %s and synapse.stop_timeout %s to config.yaml", n, addr.Value, stop.Value)
	n.editConfig(func(root *yaml.Node) {
		yamlSet(root, "private_address", addr)
		yamlSet(root, "auto", auto)
		yamlSet(yamlGet(root, "synapse"), "stop_timeout", stop)
	})
}

// --- small checks ------------------------------------------------------------------------

// checkRowResult returns the result and detail of a row of `synha auto
// check`'s table.
func checkRowResult(out, name string) (result, detail string, ok bool) {
	for _, l := range strings.Split(out, "\n") {
		if rest, found := strings.CutPrefix(l, name+"  "); found {
			f := strings.Fields(rest)
			if len(f) > 0 {
				return f[0], strings.Join(f[1:], " "), true
			}
		}
	}
	return "", "", false
}

// wantRowsOK fails unless every named row of the check output is ok.
func (n *node) wantRowsOK(r cmdResult, names ...string) {
	n.e.t.Helper()
	for _, name := range names {
		res, detail, ok := checkRowResult(r.stdout, name)
		if !ok || res != "ok" {
			n.e.t.Fatalf("%s: `synha auto check` row %q is %q (%s), want ok:\n%s", n, name, res, detail, r)
		}
	}
}

// watchHealthy reports, on the returned channel, when the node's Synapse
// first answers /health from now on (a zero time when ctx ends first).
func (n *node) watchHealthy(ctx context.Context) <-chan time.Time {
	out := make(chan time.Time, 1)
	go func() {
		mx := newMatrixClient(n.synapseURL())
		mx.hc.Timeout = 2 * time.Second
		for {
			select {
			case <-ctx.Done():
				out <- time.Time{}
				return
			case <-time.After(200 * time.Millisecond):
			}
			if mx.health(ctx) == nil {
				out <- time.Now()
				return
			}
		}
	}()
	return out
}

// waitComposeLog waits until the full log of the node's service has want in
// it, and returns the log.
func (n *node) waitComposeLog(timeout time.Duration, svc, want string) string {
	n.e.t.Helper()
	var last string
	n.e.waitFor(timeout, fmt.Sprintf("%s: `compose logs %s` shows %q", n, svc, want), func() (bool, string) {
		ctx, cancel := ctxFor(time.Minute)
		defer cancel()
		r, err := n.compose(ctx, "logs", svc)
		if err != nil {
			return false, err.Error()
		}
		last = r.output()
		return strings.Contains(last, want), lastLines(last, 8)
	})
	return last
}

// assertStreaming checks, in the databases themselves, that the standby's
// Postgres is a replica and that the leader's Postgres has a walsender
// streaming to it.
func (m *migrationRun) assertStreaming(l, s *node, when string) {
	m.e.waitFor(2*time.Minute, fmt.Sprintf("%s keeps replicating from %s %s", s, l, when), func() (bool, string) {
		rec, err := s.sqlCLI("SELECT pg_is_in_recovery()")
		if err != nil || rec != "t" {
			return false, fmt.Sprintf("%s: pg_is_in_recovery %q %v", s, rec, err)
		}
		n, err := l.sqlCLI("SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming'")
		if err != nil || n == "0" || n == "" {
			return false, fmt.Sprintf("%s: streaming walsenders %q %v", l, n, err)
		}
		return true, ""
	})
}

// stillServing checks that the node serves as the leader of its mode.
func (m *migrationRun) stillServing(n *node, what string) agent.StatusReport {
	return n.waitStatus(2*time.Minute, "serves "+what, func(r agent.StatusReport) (bool, string) {
		switch {
		case r.Node.Role != "leader":
			return false, "role " + r.Node.Role
		case !r.Node.Synapse.Running || !r.Node.Synapse.Healthy:
			return false, "Synapse not healthy"
		}
		return true, ""
	})
}

// failedOutside returns the workload's failed attempts that started from from
// to to, and those among them that started before lo or after hi.
func (m *migrationRun) failedOutside(from, to, lo, hi time.Time) (all, outside []wlSend) {
	_, all = m.wl.window(from, to)
	for _, s := range all {
		if s.start.Before(lo) || s.start.After(hi) {
			outside = append(outside, s)
		}
	}
	return all, outside
}

// checkOutage fails unless every failed workload attempt, and every stop and
// start of n's Synapse, between from and to lies in [lo, hi].
func (m *migrationRun) checkOutage(what string, n *node, from, to, lo, hi time.Time) {
	t := m.t()
	all, outside := m.failedOutside(from, to, lo, hi)
	if len(outside) > 0 {
		t.Fatalf("%s: %d failed workload attempts lie outside the announced outage (%s to %s, with %v slack after it):\n%s",
			what, len(outside), lo.Format("15:04:05.000"), hi.Format("15:04:05.000"), migSlack, describeSends(outside, 20))
	}
	for _, at := range m.e.mon.synapseStopsSince(n, from) {
		if at.Before(lo) || at.After(hi) {
			t.Fatalf("%s: Synapse on %s stopped at %s, outside the announced outage", what, n, m.e.mon.rel(at))
		}
	}
	for _, at := range m.e.mon.synapseStartsSince(n, from) {
		if at.Before(lo) || at.After(hi) {
			t.Fatalf("%s: Synapse on %s started at %s, outside the announced outage", what, n, m.e.mon.rel(at))
		}
	}
	m.reportf("%s: workload during the outage: %s", what, outage(all))
}

// --- phase 1: a manual cluster -----------------------------------------------------------

// manualBringUp brings up a two-node manual-mode cluster from
// deploy/compose/README.md and puts data on it: what a live homeserver has
// before the owner moves it.
func (m *migrationRun) manualBringUp() {
	t, a, b := m.t(), m.a, m.b

	for _, n := range []*node{a, b} {
		// prepareAuto writes node.env, whose variables are a superset of the
		// manual file's (the README's one .env for both files), and the
		// automatic-mode config.yaml, which is kept for step "Before you
		// start" and replaced by the manual one.
		n.prepareAuto()
		gen, err := os.ReadFile(n.configPath())
		if err != nil {
			t.Fatal(err)
		}
		m.autoCfg[n] = gen
		n.writeManualConfig()
		n.composeFile = manualCompose
	}
	defer func() {
		for _, n := range []*node{a, b} {
			n.composeFile = autoComposeData
		}
	}()

	// L: deploy/compose/README.md, steps 3 to 5, and `synha init`.
	a.composeMust("run", "--rm", "-e", "SYNAPSE_SERVER_NAME="+serverName, "-e", "SYNAPSE_REPORT_STATS=no", svcSynapse, "generate")
	a.composeMust("run", "--rm", "--entrypoint", "sh", svcSynapse, "-c", readmeDatabaseScript)
	a.composeMust("up", "--no-start", svcSynapse, svcPostgres, svcAgent, svcSSHD)
	a.attachSite(svcPostgres, svcAgent, svcSSHD)
	a.composeMust("up", "-d", svcPostgres, svcAgent, svcSSHD)
	a.waitPostgresReady()
	a.waitAgent()
	r := a.synhaOK("init", "--yes")
	token := parseToken(r.stdout)
	if token == "" || !strings.Contains(r.stdout, "Initialised node-a: leader at epoch 1") {
		t.Fatalf("unexpected init output:\n%s", r)
	}
	m.leader, m.epoch = a, 1
	a.waitLeader(1)

	// S: Synapse and Postgres created but not started, the agent and the
	// sidecar running, then `synha join`.
	b.composeMust("up", "--no-start", svcSynapse, svcPostgres, svcAgent, svcSSHD)
	b.attachSite(svcPostgres, svcAgent, svcSSHD)
	b.composeMust("up", "-d", svcAgent, svcSSHD)
	b.waitAgent()
	for _, n := range []*node{a, b} {
		m.e.waitFor(time.Minute, n.id+": sync sidecar host key", func() (bool, string) {
			r, err := n.cliExec(10*time.Second, svcSSHD, "test", "-s", "/etc/synha-sshd/ssh_host_ed25519_key.pub")
			return err == nil && r.code == 0, "not yet"
		})
	}
	r = b.synhaOK("join", "--peer", a.member+":7480", "--token", token)
	if !strings.Contains(r.stdout, "Joined: node-b is a streaming standby of node-a at epoch 1") {
		t.Fatalf("unexpected join output:\n%s", r)
	}
	b.waitStandby(1)
	a.waitLeader(1)
	assertPostgresMajor(m.t(), "ManualBringUp", a, b)

	// A Matrix user, a room, messages and media through the leader.
	hs := a.cliExecMust(svcAgent, "cat", "/data/homeserver.yaml")
	sm := regexp.MustCompile(`(?m)^registration_shared_secret:\s*"?([^"\s]+)"?`).FindStringSubmatch(hs)
	if sm == nil {
		t.Fatal("homeserver.yaml has no registration_shared_secret")
	}
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	m.mx = newMatrixClient(a.synapseURL())
	pw := randomHex(t, 12)
	if err := m.mx.register(ctx, sm[1], "e2e", pw); err != nil {
		t.Fatal(err)
	}
	if err := m.mx.login(ctx, "e2e", pw); err != nil {
		t.Fatal(err)
	}
	if err := m.mx.unlimit(ctx); err != nil {
		t.Fatal(err)
	}
	room, err := m.mx.createRoom(ctx, "synha e2e migration")
	if err != nil {
		t.Fatal(err)
	}
	m.room = room
	m.sendMessages(10)
	item := m.uploadMedia()
	m.verifyServes(a, "ManualBringUp", nil)
	// The standby has the configuration and the media, and streams.
	m.waitConfigSynced(b)
	m.waitMediaOn(b, item)
	m.assertStreaming(a, b, "in manual mode")
	// The workload runs through the whole migration.
	m.wl = startWorkload(m.e, m.mx, m.room)
	m.wl.waitAcked(time.Minute, time.Now(), 25, "the workload runs through the manual leader")
	if starts := m.e.mon.synapseStartsSince(b, m.e.mon.start); len(starts) > 0 {
		t.Fatalf("Synapse started on the standby %s during the manual bring-up", b)
	}
	m.reportf("ManualBringUp: manual cluster up, %s leads at epoch 1, %s streams, %d messages and %d media file(s) before the migration",
		a, b, len(m.sent), len(m.media))
}

// --- phase 2: the migration -----------------------------------------------------------------

func (m *migrationRun) migrate() {
	m.l, m.s = m.a, m.b
	m.beforeYouStart()
	m.migStart = time.Now()
	m.e.mon.note("README step 1 begins")
	m.step1()
	m.step2()
	m.step3()
	m.step4()
	m.step5()
	m.step6()
	m.migEnd = time.Now()
	m.afterMigration()
}

// beforeYouStart is "Before you start".
func (m *migrationRun) beforeYouStart() {
	t, l, s := m.t(), m.l, m.s
	// `../synha status` on both data nodes shows a healthy leader and a
	// streaming standby. L is the leader.
	for _, n := range []*node{l, s} {
		// One failed Synapse health probe (1 of 3) right after a start, with
		// the workload and Synapse's background updates running, made a
		// single read exit 1 although the next probe passed 16 ms later (CI
		// run of PR 13, pg17). The status is asked again for up to 2 minutes.
		var last cmdResult
		ok := false
		deadline := time.Now().Add(2 * time.Minute)
		for !ok {
			last = n.synha("status")
			if ok = last.code == 0; ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: `synha status` is not healthy before the migration, still not after 2 minutes; the last output:\n%s", n, last)
			}
			time.Sleep(3 * time.Second)
		}
	}
	m.manualEpoch = l.waitLeader(1).Node.Epoch
	s.waitStandby(m.manualEpoch)

	// A backup of L's database that could be restored without synha. The
	// README names pg_dumpall; the superuser role is synapse here.
	r, err := l.cliExec(5*time.Minute, svcPostgres, "pg_dumpall", "-U", "synapse")
	if err != nil || r.code != 0 || !strings.Contains(r.stdout, "CREATE ROLE synapse") {
		t.Fatalf("%s: pg_dumpall failed or is not a dump of the cluster: %v\n%.2000s", l, err, r.output())
	}
	m.reportf("Migrate: backup of %s taken with pg_dumpall: %d bytes", l, len(r.stdout))

	// "Both data nodes' Synapse containers run synha's start gate ... A
	// container created from an older compose.yaml does not: recreate it from
	// ../compose.yaml of this release without starting it, first on S", then
	// on L with its agent stopped. The harness's containers come from this
	// release's file already; the test runs the recreate anyway, because a
	// live homeserver migrated from an older release has to, and measures
	// what it costs on L.
	for _, n := range []*node{s, l} {
		since := time.Now()
		if n == l {
			n.composeIn(manualCompose, "stop", svcAgent)
		}
		n.composeIn(manualCompose, "up", "--no-start", "--force-recreate", svcSynapse)
		if n == l {
			n.composeIn(manualCompose, "start", svcAgent)
		}
		if n == s {
			if n.running(svcSynapse) {
				t.Fatalf("%s: Synapse runs on the standby after the recreate", n)
			}
			continue
		}
		// The status can still say leader before the agent notices, so wait
		// for the container's start and for sends to succeed again.
		m.e.waitFor(2*time.Minute, l.id+"'s manual agent starts the recreated Synapse", func() (bool, string) {
			_, ok := first(m.e.mon.synapseStartsSince(l, since))
			return ok, ""
		})
		l.waitLeader(m.manualEpoch)
		start, _ := first(m.e.mon.synapseStartsSince(l, since))
		m.wl.waitAcked(2*time.Minute, start, 5, "the workload runs through "+l.id+"'s recreated Synapse")
		stop, _ := first(m.e.mon.synapseStopsSince(l, since))
		ok, failed := m.wl.window(since, time.Time{})
		down := "no send failed"
		if len(failed) > 0 {
			back := time.Now()
			for _, snd := range m.wl.snapshot() {
				if snd.acked && snd.start.After(failed[0].start) && snd.start.Before(back) {
					back = snd.start
				}
			}
			down = fmt.Sprintf("sends failed for %v (%d failed, %d succeeded)", back.Sub(failed[0].start).Round(100*time.Millisecond), len(failed), ok)
		}
		m.reportf("Migrate: before you start: recreating %s's Synapse container from ../compose.yaml with the agent stopped stopped it; "+
			"the agent, started again, started the new one %v later, and %s", l, start.Sub(stop).Round(100*time.Millisecond), down)
	}
	s.waitStandby(m.manualEpoch)

	// The boot helper (`compose --profile boot-helper stop boot-helper`) does
	// not run in the harness: there is nothing to stop.

	// The auto: section and the changes from config.example.yaml, on both
	// data nodes; mode: manual stays. The witness gets its own file in step 3.
	for _, n := range []*node{l, s} {
		n.addAutoSection(m.autoCfg[n])
	}
}

// step1 is "1. S: create the cluster material".
func (m *migrationRun) step1() {
	t, l, s, w := m.t(), m.l, m.s, m.w
	began := time.Now()
	tokenBefore := strings.TrimSpace(s.cliExecMust(svcAgent, "cat", "/etc/synha/cluster-token"))
	replBefore := strings.TrimSpace(s.cliExecMust(svcAgent, "cat", "/etc/synha/replication-password"))

	s.setMode("auto")
	r := s.synhaOK("auto", "init")
	m.joins = parseJoinCommands(r.stdout)
	if len(m.joins) != 2 || m.joins[l.id][0] == "" || m.joins[w.id][0] == "" || m.joins[l.id][1] != m.joins[w.id][1] ||
		!containsAll(r.stdout, "Created the cluster material for node-b", "--peer "+s.member+":7480") {
		t.Fatalf("unexpected auto init output (want the cluster material of %s and one join command for %s and one for %s, with one CA pin):\n%s",
			s, l, w, r)
	}
	m.pin = m.joins[l.id][1]
	// "notices that this Postgres is a replica, says that this is the standby
	// of a migration, and prints the join commands for L and the witness".
	if !containsAll(r.stdout, "this node's Postgres is a replica", "standby (S) of a manual-mode cluster") {
		t.Fatalf("auto init on %s did not say that this is the standby of a migration:\n%s", s, r)
	}
	// "Your cluster token and replication password are kept."
	tokenAfter := strings.TrimSpace(s.cliExecMust(svcAgent, "cat", "/etc/synha/cluster-token"))
	replAfter := strings.TrimSpace(s.cliExecMust(svcAgent, "cat", "/etc/synha/replication-password"))
	if tokenAfter != tokenBefore || replAfter != replBefore || strings.Contains(r.stdout, tokenBefore) {
		t.Fatalf("auto init on %s must keep the cluster token and the replication password and not print the token:\n%s", s, r)
	}
	// "compose up --no-start --force-recreate synapse": S's Synapse
	// container from this directory's file, with the lease watcher (D39).
	s.composeIn(autoComposeData, "up", "--no-start", "--force-recreate", svcSynapse)
	s.wantLeaseWatcher(true, "after the recreate in step 1")
	if s.running(svcSynapse) {
		t.Fatalf("%s: Synapse runs on the standby after the recreate in step 1", s)
	}
	s.migUp(autoComposeData, true, svcAgent)
	s.migUp(autoComposeData, false, svcEtcd)
	s.waitAgent()

	// "S keeps replicating from L as before", in the container the manual
	// file created, and L's manual agent keeps serving.
	if !s.running(svcPostgres) {
		t.Fatalf("%s's Postgres container stopped during step 1", s)
	}
	m.assertStreaming(l, s, "after step 1")
	m.stillServing(l, "after step 1 in manual mode")
	m.reportf("Migrate: step 1 done in %v: %s issued the cluster material and keeps replicating, %s serves as before",
		time.Since(began).Round(time.Second), s, l)
}

// step2 is "2. L: enroll, create the rewind role, start etcd".
func (m *migrationRun) step2() {
	t, l, s := m.t(), m.l, m.s
	began := time.Now()
	// The hello is one request with a 5 s limit and changes nothing, and the
	// token is used up only by the enroll step after it, so the same command
	// is run again on exactly that message (CI run 51529691423, podman, pg 17:
	// one hello timed out 15 s after the issuing agent's start; the runbook
	// says the same). Any other failure is fatal.
	var r cmdResult
	for attempt := 1; ; attempt++ {
		r = l.synha("auto", "join", "--peer", s.member+":7480", "--token", m.joins[l.id][0], "--ca-hash", m.pin)
		out := r.output()
		if r.code == 0 {
			break
		}
		hello := strings.Contains(out, "cannot talk to the issuing node") && strings.Contains(out, "/v1/auto/hello") &&
			strings.Contains(out, "context deadline exceeded") && strings.Contains(out, "nothing was changed")
		if !hello || attempt == 3 {
			t.Fatalf("%s: synha auto join failed (attempt %d):\n%s", l, attempt, r)
		}
		m.e.logf("%s: the hello timed out (attempt %d); the same join is run again in 5 s", l, attempt)
		time.Sleep(5 * time.Second)
	}
	if !containsAll(r.stdout, "Enrolled node-a as the data of the cluster, with material from node-b") {
		t.Fatalf("unexpected auto join output on %s:\n%s", l, r)
	}
	switch {
	case strings.Contains(r.stdout, "warning:"):
		// "If it prints a warning instead, run `../synha auto ensure-roles`
		// while L's Postgres runs".
		l.synhaOK("auto", "ensure-roles")
	case !containsAll(r.stdout, "role in the running Postgres", "leader (L)"):
		// "It prints that it did, and that L is the leader to convert first."
		t.Fatalf("auto join on %s must say that it created the rewind role in the running Postgres and that %s is the leader to convert first:\n%s", l, l, r)
	}
	l.migUp(autoComposeData, false, svcEtcd)

	// "Do not restart it": the manual agent keeps serving.
	m.stillServing(l, "after step 2 in manual mode")
	m.assertStreaming(l, s, "after step 2")
	m.reportf("Migrate: step 2 done in %v: %s enrolled and created the rewind role, its manual agent was not restarted",
		time.Since(began).Round(time.Second), l)
}

// step3 is "3. The witness, and the check".
func (m *migrationRun) step3() {
	t, l, s, w := m.t(), m.l, m.s, m.w
	began := time.Now()
	// The witness's .env and config/config.yaml, "as in Bring up a new
	// cluster, section 3".
	w.prepareAuto()
	w.migUp(autoComposeWitness, false, svcAgent)
	w.waitAgent()
	r := w.synhaOK("witness", "init", "--peer", s.member+":7480", "--token", m.joins[w.id][0], "--ca-hash", m.pin)
	if !containsAll(r.stdout, "Placement rule", "Enrolled node-w as the witness of the cluster, with material from node-b") {
		t.Fatalf("unexpected witness init output:\n%s", r)
	}
	w.composeMust("restart", svcAgent)
	w.migUp(autoComposeWitness, false, svcEtcd)

	// `../synha auto check` on both data nodes and `../../synha auto check`
	// on the witness: quorum 3 of 3 and nothing FAILs (the command exits 1
	// when something does).
	checks := map[*node]cmdResult{}
	for _, n := range []*node{l, s, w} {
		checks[n] = n.waitAutoCheck(3*time.Minute, nil, "3 of 3 members; can lose 1 more")
	}
	// On L, the `migration` row lists what step 4 will carry over, and the
	// role and `md5 passwords` rows are ok.
	l.wantRowsOK(checks[l], "rewind role", "replication role", "md5 passwords", "migration")
	if _, detail, _ := checkRowResult(checks[l].stdout, "migration"); !strings.Contains(detail, "manual-mode primary") {
		t.Fatalf("%s: the migration row of `synha auto check` does not say that this is the manual-mode primary: %q", l, detail)
	}
	m.stillServing(l, "after step 3 in manual mode")
	m.assertStreaming(l, s, "after step 3")
	// Nothing up to here may have cost a request.
	if all, _ := m.failedOutside(m.migStart, time.Time{}, m.migStart, time.Now()); len(all) > 0 {
		t.Fatalf("the workload failed %d times during steps 1 to 3, which cost no outage:\n%s", len(all), describeSends(all, 20))
	}
	m.reportf("Migrate: step 3 done in %v: etcd has quorum 3 of 3, `auto check` passes on all three, the migration row on %s says %q",
		time.Since(began).Round(time.Second), l, func() string { _, d, _ := checkRowResult(checks[l].stdout, "migration"); return d }())
}

// step4 is "4. L: adopt, then the outage".
func (m *migrationRun) step4() {
	t, l := m.t(), m.l
	began := time.Now()
	r := l.synhaOK("auto", "bootstrap", "adopt")
	if !containsAll(r.stdout, "Checked this node's Postgres: a primary", "Designated node-a to adopt this database") {
		t.Fatalf("unexpected auto bootstrap adopt output:\n%s", r)
	}
	// "(config/auto/adopted-parameters.yaml)".
	l.cliExecMust(svcAgent, "test", "-f", "/etc/synha/auto/adopted-parameters.yaml")

	// "Set mode: auto in L's config.yaml. Stop the agent first, so that
	// nothing restarts Synapse, then Synapse, then Postgres."
	l.setMode("auto")
	outageFrom := time.Now()
	m.e.mon.note("README step 4: the outage begins at %s", l)
	l.composeMust("stop", svcAgent)
	l.composeMust("stop", svcSynapse)
	hctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	healthy := make(chan time.Time, 1)
	go func() { healthy <- <-l.watchHealthy(hctx) }()
	l.composeMust("stop", svcPostgres)
	// "Then recreate the Synapse container from this directory's file (with
	// the lease watcher, without starting it), replace the Postgres
	// container with the Patroni one, and the agent with one in automatic
	// mode."
	l.composeIn(autoComposeData, "up", "--no-start", "--force-recreate", svcSynapse)
	l.wantLeaseWatcher(true, "after the recreate in step 4")
	l.migUp(autoComposeData, true, svcPostgres, svcAgent)

	// "Watch it": `compose logs postgres | grep -E 'starting Patroni|Patroni
	// not started'`, in the whole log; the test waits for the line.
	l.composeMust("logs", svcPostgres)
	guard := l.waitComposeLog(3*time.Minute, svcPostgres, "designated to adopt its primary data")
	if !strings.Contains(guard, "starting Patroni: ") {
		t.Fatalf("%s: the guard did not log `starting Patroni: ... designated to adopt its primary data`:\n%s", l, lastLines(guard, 30))
	}
	l.synha("status")
	st := l.waitAutoLeader(5*time.Minute, 0)
	served := time.Now()
	var healthyAt time.Time
	select {
	case healthyAt = <-healthy:
	case <-time.After(30 * time.Second):
	}
	m.epoch, m.leader = st.Node.Epoch, l

	// Patroni renamed postgresql.conf to postgresql.base.conf (what "Going
	// back" puts back).
	l.cliExecMust(svcPostgres, "test", "-f", "/var/lib/postgresql/data/postgresql.base.conf")
	// The leader record names L at an epoch no lower than the manual epoch.
	rec := st.Auto.LeaderRecord
	if rec == nil || rec.Node != l.id || rec.Epoch < m.manualEpoch {
		t.Fatalf("the leader record is %+v, want %s at an epoch of at least the manual epoch %d", rec, l, m.manualEpoch)
	}
	if st.Node.Epoch < m.manualEpoch {
		t.Fatalf("%s leads at epoch %d, below the manual epoch %d", l, st.Node.Epoch, m.manualEpoch)
	}
	synStop, _ := first(m.e.mon.synapseStopsSince(l, outageFrom))
	synStart, _ := first(m.e.mon.synapseStartsSince(l, outageFrom))
	m.reportf("Migrate: step 4 (the outage): Synapse stopped %s after the first stop command, started %s, healthy %s (Synapse stop to healthy %v); "+
		"serving leader per status %s; %s leads at epoch %d (manual epoch %d)",
		since(outageFrom, synStop), since(outageFrom, synStart), since(outageFrom, healthyAt), healthyAt.Sub(synStop).Round(100*time.Millisecond),
		since(outageFrom, served), l, st.Node.Epoch, m.manualEpoch)
	m.reportf("Migrate: step 4 took %v from `synha auto bootstrap adopt` to a serving leader", served.Sub(began).Round(time.Second))
	// The outage is step 4 and nothing else.
	m.outageLo, m.outageHi = outageFrom.Add(-time.Second), served.Add(migSlack)
	m.checkOutage("Migrate step 4", l, m.migStart, time.Now(), m.outageLo, m.outageHi)
	m.assertLeaderEndpoints()
	m.verifyServes(l, "Migrate step 4", nil)
	// "S keeps replicating from L ... through its old slot between steps 4
	// and 5."
	m.assertStreaming(l, m.s, "through its old slot after step 4")
	slots, _ := l.sqlCLI("SELECT coalesce(string_agg(slot_name || ' active=' || active, ', '), 'none') FROM pg_replication_slots")
	m.reportf("Migrate: replication slots on %s between steps 4 and 5: %s", l, slots)
}

// step5 is "5. S: convert the standby".
func (m *migrationRun) step5() {
	t, l, s := m.t(), m.l, m.s
	began := time.Now()
	s.composeMust("stop", svcPostgres)
	s.migUp(autoComposeData, true, svcPostgres)
	// As in step 4, the guard's line in the whole log.
	s.composeMust("logs", svcPostgres)
	guard := s.waitComposeLog(3*time.Minute, svcPostgres, "starting Patroni: ")
	if !strings.Contains(guard, "which this data directory belongs to") {
		t.Fatalf("%s: the guard did not find %s's cluster in etcd with the system identifier of its data:\n%s", s, l, lastLines(guard, 30))
	}
	// `../synha auto check --patroni`, then `../synha status`.
	s.waitAutoCheck(3*time.Minute, []string{"--patroni"})
	s.waitAutoStandby(5*time.Minute, m.epoch)
	if r := s.synha("status"); r.code != 0 {
		t.Fatalf("%s: `synha status` after step 5 must show the full automatic cluster and exit 0:\n%s", s, r)
	}
	l.waitStatus(time.Minute, s.id+" listed as a streaming replica", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil || r.Auto.Patroni == nil {
			return false, "no Patroni view"
		}
		for _, mem := range r.Auto.Patroni.Members {
			if mem.Name == s.id && isReplica(mem.Role) && mem.State == "streaming" {
				return true, ""
			}
		}
		return false, "not listed as a streaming replica"
	})
	m.reportf("Migrate: step 5 done in %v: %s runs under Patroni and streams from %s at epoch %d", time.Since(began).Round(time.Second), s, l, m.epoch)
}

// step6 is "6. Both: finish".
func (m *migrationRun) step6() {
	t, l, s := m.t(), m.l, m.s
	began := time.Now()
	// "On L, then on S".
	for _, n := range []*node{l, s} {
		r := n.synhaOK("auto", "finish-migration")
		if !containsAll(r.stdout, "Run this on the other data node too") {
			t.Fatalf("unexpected finish-migration output on %s:\n%s", n, r)
		}
		m.reportf("Migrate: finish-migration on %s: %s", n, strings.Join(strings.Fields(strings.SplitN(r.stdout, "Run this", 2)[0]), " "))
		n.waitAutoCheck(2*time.Minute, []string{"--patroni"})
	}
	// "It drops manual mode's replication slots that nothing uses any more".
	for _, n := range []*node{l, s} {
		out, err := n.sqlCLI(`SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'synha\_%'`)
		if err != nil || out != "0" {
			t.Fatalf("%s: %q manual-mode replication slots remain after finish-migration (%v)", n, out, err)
		}
	}
	m.reportf("Migrate: step 6 done in %v: no manual-mode replication slot remains on either node", time.Since(began).Round(time.Second))
}

// afterMigration checks what the migration has to leave behind: one writer
// throughout, an outage that is step 4 and nothing else, no lost message, a
// working automatic cluster.
func (m *migrationRun) afterMigration() {
	t, l, s := m.t(), m.l, m.s
	// One writer, one Synapse, throughout: S never served and never wrote.
	if starts := m.e.mon.synapseStartsSince(s, m.migStart); len(starts) > 0 {
		t.Fatalf("Synapse started on %s at %s during the migration", s, m.e.mon.rel(starts[0]))
	}
	if began, _ := m.e.mon.writableSince(s, m.migStart); len(began) > 0 {
		t.Fatalf("%s's Postgres was writable at %s during the migration", s, m.e.mon.rel(began[0]))
	}
	m.checkOutage("Migrate", l, m.migStart, m.migEnd, m.outageLo, m.outageHi)

	// Messages and media: everything sent before, and every acknowledged
	// workload message, is there; the media are intact.
	l.waitAutoLeader(time.Minute, m.epoch)
	s.waitAutoStandby(2*time.Minute, m.epoch)
	m.assertLeaderEndpoints()
	m.verifyServes(l, "Migrate", nil)
	// New files and messages flow to S in automatic mode.
	item := m.uploadMedia()
	m.waitMediaOn(s, item)
	m.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs through the automatic leader")
	m.e.waitFor(2*time.Minute, "the workload's messages reach "+s.id, func() (bool, string) {
		var newest int
		for _, snd := range m.wl.snapshot() {
			if snd.acked && snd.end.Before(time.Now().Add(-5*time.Second)) && snd.seq > newest {
				newest = snd.seq
			}
		}
		got, _ := m.lastReplicated(s)
		return got >= newest && newest > 0, fmt.Sprintf("%s has up to %d, acknowledged up to %d", s, got, newest)
	})
	for _, n := range []*node{l, s} {
		r := n.waitAutoCheck(2*time.Minute, []string{"--patroni"}, "3 of 3 members; can lose 1 more")
		if strings.Contains(r.stdout, "  FAIL  ") {
			t.Fatalf("%s: `auto check --patroni` has a FAIL row:\n%s", n, r)
		}
	}
	m.reportf("Migrate: after the migration %s leads at epoch %d (manual epoch %d), %s streams, %d scenario messages, %d media file(s) and every acknowledged workload message are served",
		l, m.epoch, m.manualEpoch, s, len(m.sent), len(m.media))
}

// --- phase 4: going back ---------------------------------------------------------------------

var lockLineRE = regexp.MustCompile(`(?m)^Lock\s+held by (\S+)`)

// goingBack is "Going back", "After step 4".
func (m *migrationRun) goingBack() {
	t, w := m.t(), m.w

	// "Call L the node that holds the leader lock now (`../synha status`, the
	// Lock line), and S the other one."
	holder := ""
	for _, n := range m.e.dataNodes() {
		r := n.synha("status")
		lm := lockLineRE.FindStringSubmatch(r.stdout)
		if lm == nil {
			t.Fatalf("%s: `synha status` has no `Lock ... held by` line:\n%s", n, r)
		}
		if holder != "" && holder != lm[1] {
			t.Fatalf("the nodes disagree on who holds the leader lock: %s and %s", holder, lm[1])
		}
		holder = lm[1]
	}
	var ln, sn *node
	for _, n := range m.e.dataNodes() {
		if n.id == holder {
			ln, sn = n, n.peer
		}
	}
	if ln == nil || ln != m.leader {
		t.Fatalf("the Lock line names %q; the test expects the leader %s", holder, m.leader)
	}
	m.reportf("GoingBack: L is %s (holds the leader lock), S is %s", ln, sn)
	// "Stop the boot helper on both data nodes if you use it": not in the harness.
	gbFrom := time.Now()
	m.e.mon.note("README going back begins")

	// 1. On S, stop the agent and then Patroni.
	sn.composeMust("stop", svcAgent)
	sn.composeMust("stop", svcPostgres)

	// 2. On L, stop the agent, then Synapse, then Patroni. From here the
	// homeserver is down until L's manual agent has started Synapse.
	outageFrom := time.Now()
	m.e.mon.note("README going back step 2: the outage begins at %s", ln)
	ln.composeMust("stop", svcAgent)
	ln.composeMust("stop", svcSynapse)
	hctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	healthy := make(chan time.Time, 1)
	go func() { healthy <- <-ln.watchHealthy(hctx) }()
	ln.composeMust("stop", svcPostgres)

	// 3. On all three nodes, stop etcd and remove it with its volume.
	for _, n := range []*node{ln, sn, w} {
		// harness: the README's `synha_etcd-data` (`synha-witness_etcd-data` on
		// the witness) is the compose project's name and the volume's; the
		// harness's projects are per site, so the volume is asked of the
		// container before the container goes.
		vol := n.volumeOf(svcEtcd, "/etcd-data")
		n.composeMust("stop", svcEtcd)
		n.cliMust(context.Background(), "rm", "-f", n.container(svcEtcd))
		n.cliMust(context.Background(), "volume", "rm", vol)
		m.etcdVolume(n, vol)
	}

	// 4. On L, put Postgres's own configuration back, remove Patroni's cached
	// settings, and start Postgres with the manual file.
	ln.composeIn(manualCompose, "run", "--rm", "--no-deps", "--entrypoint", "sh", svcPostgres,
		"-c", "cd /var/lib/postgresql/data && mv postgresql.base.conf postgresql.conf && rm -f patroni.dynamic.json")
	ln.migUp(manualCompose, true, svcPostgres)
	// The README's `until ... pg_isready -h 127.0.0.1 -q` line: `up -d`
	// returns as soon as the container has started.
	ln.waitPostgresReady()
	keep := ln.autoConfig().Replication.MaxSlotWALKeepSize
	// harness: -T, because the harness has no terminal; the role is the
	// default, postgres.superuser (synapse).
	ln.composeIn(manualCompose, "exec", "-T", svcPostgres, "psql", "-U", "synapse", "-d", "postgres",
		"-c", fmt.Sprintf("ALTER SYSTEM SET max_slot_wal_keep_size = '%s'", keep), "-c", "SELECT pg_reload_conf()")
	if got, err := ln.sqlCLI("SHOW max_slot_wal_keep_size"); err != nil || !strings.EqualFold(got, keep) {
		t.Fatalf("%s: max_slot_wal_keep_size is %q (%v) after the ALTER SYSTEM, want %s", ln, got, err, keep)
	}
	ln.setMode("manual")
	// The Synapse container from the manual file (D39: the automatic-mode
	// one refuses to start without a lease).
	ln.composeIn(manualCompose, "up", "--no-start", "--force-recreate", svcSynapse)
	ln.wantLeaseWatcher(false, "after the recreate from the manual file, going back")
	ln.migUp(manualCompose, true, svcAgent)
	ln.synha("status")
	st := m.manualLeaderUp(ln)
	served := time.Now()
	var healthyAt time.Time
	select {
	case healthyAt = <-healthy:
	case <-time.After(30 * time.Second):
	}
	m.leader, m.epoch = ln, st.Node.Epoch
	if st.Auto != nil {
		t.Fatalf("%s reports an automatic-mode status after it went back to manual mode", ln)
	}

	// 5. On S, set mode: manual, start the agent with the manual file, create
	// the manual Postgres container without starting it, and rebuild S from L.
	sn.setMode("manual")
	sn.composeIn(manualCompose, "up", "--no-start", "--force-recreate", svcSynapse)
	sn.wantLeaseWatcher(false, "after the recreate from the manual file, going back")
	sn.migUp(manualCompose, true, svcAgent)
	sn.composeIn(manualCompose, "up", "--no-start", "--force-recreate", svcPostgres)
	// harness: the container is attached to the link before `rejoin` starts it.
	sn.attachSite(svcPostgres)
	// The README waits until `status` no longer exits with 2 (the agent
	// answers); `synhaReachOK` also tolerates L not being reachable for a
	// moment.
	sn.waitAgent()
	rr := sn.synhaReachOK("rejoin", "--yes")
	if !strings.Contains(rr.stdout, "Rejoined as a streaming standby of "+ln.id) {
		t.Fatalf("unexpected rejoin output on %s:\n%s", sn, rr)
	}

	// 6. Drop the replication slots that Patroni kept, with the README's
	// commands: on L its slot for S, on S its slot for L (S has one when it
	// was the primary in automatic mode, as after FailoverAfterMigration).
	// Manual mode's slot is synha_<S>; Patroni's is a node ID alone with _
	// for - and . (for the IDs synha accepts, SlotName without its prefix).
	manualSlot := postgres.SlotName(sn.id)
	patroniSlotOf := func(n *node) string { return strings.TrimPrefix(postgres.SlotName(n.id), "synha_") }
	for _, d := range []struct{ on, of *node }{{ln, sn}, {sn, ln}} {
		r := d.on.composeIn(manualCompose, "exec", "-T", svcPostgres, "psql", "-U", "synapse", "-d", "postgres",
			"-c", fmt.Sprintf("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '%s'", patroniSlotOf(d.of)),
			"-c", "SELECT slot_name, active FROM pg_replication_slots")
		m.reportf("GoingBack: step 6 on %s:\n%s", d.on, strings.TrimSpace(r.stdout))
	}

	// 7. On the witness, stop the agent.
	w.composeMust("stop", svcAgent)

	// A working manual pair: L the manual leader serving Synapse, S a
	// streaming manual standby, everything present.
	ln.waitLeader(m.epoch)
	sn.waitStandby(m.epoch)
	m.assertStreaming(ln, sn, "after going back")
	if w.running(svcAgent) {
		t.Fatalf("the witness's agent still runs after step 7")
	}
	// After step 6 only manual mode's slot for S is left on L, and S has
	// none: a slot left on either would hold WAL there.
	const slotList = "SELECT coalesce(string_agg(slot_name || ' active=' || active, ', ' ORDER BY slot_name), 'none') FROM pg_replication_slots"
	var lSlots string
	m.e.waitFor(time.Minute, fmt.Sprintf("only %s, active, on %s", manualSlot, ln), func() (bool, string) {
		out, err := ln.sqlCLI(slotList)
		lSlots = out
		return err == nil && out == manualSlot+" active=true", fmt.Sprintf("%q %v", out, err)
	})
	sSlots, err := sn.sqlCLI(slotList)
	if err != nil || sSlots != "none" {
		t.Fatalf("%s: replication slots after step 6: %q %v; want none", sn, sSlots, err)
	}
	for _, n := range []*node{ln, sn, w} {
		if _, err := n.inspect(svcEtcd); err == nil {
			t.Fatalf("%s: an etcd container still exists after going back", n)
		}
	}
	if starts := m.e.mon.synapseStartsSince(sn, gbFrom); len(starts) > 0 {
		t.Fatalf("Synapse started on %s at %s while going back", sn, m.e.mon.rel(starts[0]))
	}
	if began, _ := m.e.mon.writableSince(sn, gbFrom); len(began) > 0 {
		t.Fatalf("%s's Postgres was writable at %s while going back", sn, m.e.mon.rel(began[0]))
	}
	synStop, _ := first(m.e.mon.synapseStopsSince(ln, outageFrom))
	synStart, _ := first(m.e.mon.synapseStartsSince(ln, outageFrom))
	m.reportf("GoingBack: downtime: first stop command (L's agent) to Synapse stopped %s, Synapse started %s, healthy %s (Synapse stop to healthy %v), "+
		"manual leader per status %s; %s leads at epoch %d, %s streams",
		since(outageFrom, synStop), since(outageFrom, synStart), since(outageFrom, healthyAt), healthyAt.Sub(synStop).Round(100*time.Millisecond),
		since(outageFrom, served), ln, m.epoch, sn)
	m.checkOutage("GoingBack", ln, gbFrom, time.Now(), outageFrom.Add(-time.Second), served.Add(migSlack))

	m.verifyServes(ln, "GoingBack", nil)
	// The pair works: a message sent now replicates, a file syncs, and the
	// workload goes on.
	m.sendMessages(1)
	body := m.sent[len(m.sent)-1]
	m.e.waitFor(2*time.Minute, fmt.Sprintf("%q replicated to %s", body, sn), func() (bool, string) {
		out, err := sn.sqlCLI(fmt.Sprintf("SELECT count(*) FROM event_json WHERE json LIKE '%%%s%%'", body))
		return err == nil && out != "0" && out != "", fmt.Sprintf("count %q %v", out, err)
	})
	item := m.uploadMedia()
	m.waitMediaOn(sn, item)
	m.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs through the manual leader")
	m.reportf("GoingBack: manual pair again: %s leads at epoch %d serving Synapse, %s is a streaming standby after `rejoin` (%s), the witness's agent is stopped, "+
		"no etcd container remains; replication slots on %s: %s; on %s: %s", ln, m.epoch, sn, strings.TrimSpace(rr.stdout), ln, lSlots, sn, sSlots)
}

// etcdVolume checks that the etcd volume the README removes is gone.
func (m *migrationRun) etcdVolume(n *node, vol string) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	if r, err := n.cli(ctx, "volume", "inspect", vol); err == nil && r.code == 0 {
		m.t().Fatalf("%s: the etcd volume %s still exists after `volume rm`", n, vol)
	}
}

// manualLeaderUp is the end of "Going back" step 4: "`status` shows L as the
// leader at its epoch; if it shows L as a standby, run `../synha promote` on
// L. The agent starts Synapse." It returns L's status once the manual leader
// serves.
func (m *migrationRun) manualLeaderUp(ln *node) agent.StatusReport {
	t := m.t()
	var last agent.StatusReport
	var promoted, forced bool
	started := time.Now()
	m.e.waitFor(5*time.Minute, ln.id+": the manual agent serves as the leader", func() (bool, string) {
		rep, r, err := ln.status()
		if err != nil {
			return false, r.String()
		}
		last = rep
		switch {
		case rep.Node.Role == "leader" && rep.Node.Synapse.Running && rep.Node.Synapse.Healthy:
			return true, ""
		case rep.Node.Role == "standby" && !promoted:
			promoted = true
			// The README's non-interactive form: promote asks to confirm the
			// lag check and, because S's agent is stopped until step 5, that
			// the old leader is down.
			pr := ln.synha("promote", "--yes", "--confirm-old-leader-down")
			if pr.code != 0 {
				t.Fatalf("%s: `synha promote` failed:\n%s", ln, pr)
			}
			return false, "promoted: " + strings.TrimSpace(pr.stdout)
		case rep.Node.Role == "leader" && !rep.Node.Synapse.Running && !forced && time.Since(started) > 30*time.Second &&
			rep.Node.Fence.Check == "start" && !rep.Node.Fence.Passed:
			forced = true
			// The README: a manual leader that restarts while its peer is
			// unreachable keeps Synapse down until it can confirm that no
			// other node was promoted (fencing.on_unconfirmed_start:
			// stay-down), and S's agent is stopped until step 5; then
			// `synha start --force`, since S is stopped for certain.
			fr := ln.synha("start", "--force")
			if fr.code != 0 {
				t.Fatalf("%s: `synha start --force` failed:\n%s", ln, fr)
			}
			return false, "started with --force: " + strings.TrimSpace(fr.stdout)
		}
		return false, fmt.Sprintf("role %s, Synapse running %v, fence %s %s", rep.Node.Role, rep.Node.Synapse.Running, rep.Node.Fence.Decision, rep.Node.Fence.Reason)
	})
	m.reportf("GoingBack: step 4 on %s: `synha promote` needed %v, `synha start --force` needed %v", ln, promoted, forced)
	return last
}
