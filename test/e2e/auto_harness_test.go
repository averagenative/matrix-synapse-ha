//go:build e2e

package e2e

// Harness of the automatic-mode suite (auto_e2e_test.go): two data sites and
// a witness, made from the shipped deploy/compose/auto/compose.yaml and
// deploy/compose/auto/witness/compose.yaml, unchanged, and driven through the
// shipped synha wrapper.
//
// Sites. Each site is its own compose project (synha-e2e-a, synha-e2e-b,
// synha-e2e-w) with a container-name prefix, its own config directory and its
// own host address, all set through the variables the files read. The
// containers of a site talk to each other on the project's network, as they
// would on one host.
//
// The private link between the sites is one engine network, synha-e2e-link.
// auto.members gives each member one address, and the cluster material is
// addressed by it: the certificates, etcd's peer and client URLs, Patroni's
// etcd hosts and REST connect address, and the defaults of the agent,
// Postgres and sync addresses. On a real host that address reaches every
// published port. Here each site's address is a name (site-a.e2e and so on)
// that every link-attached container of the site carries as a network alias,
// on a fixed IP: a client resolving it gets the site's container addresses and
// connects to the one that listens on the port, which is what a host's
// published ports amount to. etcd needs it too: it accepts a peer connection
// only when the names in the peer's certificate resolve to the connection's
// source address, and a site's etcd connects from its own link address.
//
// Each site also has an address network (synha-e2e-<site>-addr) on which the
// same containers carry the same alias, so that a site that is cut off the
// link still reaches its own services by its own address, as a host does when
// its link to the others is down. A partition disconnects a site from the
// link network only, while every container keeps running. On Podman the
// networks are first sealed against routed traffic (sealNetworks), and the
// suite checks that the cut-off site really cannot reach the others
// (assertCutOff): one engine routes between all of its networks, a real link
// that is down does not.
//
// Ports. The container ports are the defaults; etcd's are the same on every
// member, as auto.etcd requires. Each site publishes its ports on its own
// loopback address (PRIVATE_ADDR 127.0.0.11, .12 and .13), for the test's
// client traffic and the /leader endpoints only: nothing between the sites
// uses them. auto.patroni.rest_port is the container port 8008, because that
// is where the other site reaches Patroni over the link.
//
// Only the CLI (`podman exec`, which leaves nothing behind) is used to look
// into containers repeatedly; the engine API's exec is not, because on Podman
// each API exec keeps helper processes for minutes.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

const (
	autoComposeData    = "deploy/compose/auto/compose.yaml"
	autoComposeWitness = "deploy/compose/auto/witness/compose.yaml"
	// autoPatroniREST is the Patroni REST API's container port.
	autoPatroniREST = 8008
	// autoHealthInterval is synapse.health_interval in the generated
	// configuration (the example has 10s): it only paces health checks.
	autoHealthInterval = 2 * time.Second
)

// autoSite describes one site: its node name, whether it holds data, and the
// number that its loopback address and its link addresses are made from.
type autoSite struct {
	name string
	data bool
	num  int
}

var autoSites = []autoSite{{"a", true, 1}, {"b", true, 2}, {"w", false, 3}}

// autoLinked are the services of a site that are attached to the link, with
// the last digit of their addresses there.
var autoLinked = map[string]int{svcEtcd: 1, svcPostgres: 2, svcAgent: 3, svcSSHD: 4}

// newAutoEnv builds the three sites and the networks between them, without
// creating any container.
func newAutoEnv(t *testing.T) *env {
	t.Helper()
	if os.Getenv("SYNHA_E2E_MIXED") != "" || os.Getenv("SYNHA_E2E_TOPOLOGY") == "host" {
		t.Skip("the automatic-mode suite runs on one engine with the link topology")
	}
	e := baseEnv(t)
	e.topology = "link"
	want := os.Getenv("SYNHA_TEST_ENGINE")
	if want == "" {
		want = "auto"
	}
	h := e.openEngine(want, os.Getenv("SYNHA_TEST_SOCKET"))

	nodes := make([]*node, len(autoSites))
	for i, s := range autoSites {
		nodes[i] = e.newAutoNode(s, h)
	}
	e.a, e.b, e.w = nodes[0], nodes[1], nodes[2]
	e.a.peer, e.b.peer = e.b, e.a
	e.pickEtcdPorts()

	// Leftovers of an earlier run that was killed before it could clean up.
	e.teardown(false)
	t.Cleanup(func() { e.finish() })

	prefixes := e.createNetworks(append([]string{linkName}, e.a.addrNet, e.b.addrNet, e.w.addrNet)...)
	for i, s := range autoSites {
		n := nodes[i]
		n.linkIPs, n.addrIPs = map[string]string{}, map[string]string{}
		for svc, d := range autoLinked {
			if !n.data && (svc == svcPostgres || svc == svcSSHD) {
				continue
			}
			host := strconv.Itoa(s.num*10 + d)
			n.linkIPs[svc] = prefixes[linkName] + host
			n.addrIPs[svc] = prefixes[n.addrNet] + host
		}
	}
	e.mon = newMonitor(e)
	return e
}

func (e *env) newAutoNode(s autoSite, h *engineHandle) *node {
	n := &node{
		e: e, name: s.name, id: "node-" + s.name, h: h,
		project:     runPrefix + "-" + s.name,
		prefix:      runPrefix + "-" + s.name + "-",
		dir:         filepath.Join(e.dir, s.name),
		data:        s.data,
		member:      "site-" + s.name + ".e2e",
		addrNet:     runPrefix + "-" + s.name + "-addr",
		privateAddr: fmt.Sprintf("127.0.0.%d", 10+s.num),
	}
	n.envFile = filepath.Join(n.dir, "node.env")
	if s.data {
		n.composeFile = autoComposeData
		n.services = []string{svcAgent, svcSynapse, svcPostgres, svcEtcd, svcSSHD}
		for _, p := range []*int{&n.portSynapse, &n.portPostgres, &n.portAPI, &n.portLeader, &n.portSSHD, &n.portPatroni} {
			*p = freePort(e.t, n.privateAddr)
		}
	} else {
		n.composeFile = autoComposeWitness
		n.services = []string{svcAgent, svcEtcd}
		n.portAPI = freePort(e.t, n.privateAddr)
	}
	return n
}

// pickEtcdPorts chooses one client and one peer port that are free on every
// site's address: the defaults when they are.
func (e *env) pickEtcdPorts() {
	free := func(port int) bool {
		for _, n := range e.nodes() {
			l, err := net.Listen("tcp", net.JoinHostPort(n.privateAddr, strconv.Itoa(port)))
			if err != nil {
				return false
			}
			_ = l.Close()
		}
		return true
	}
	pick := func(def int, not int) int {
		if def != not && free(def) {
			return def
		}
		for range 50 {
			p := freePort(e.t, e.a.privateAddr)
			if p != not && free(p) {
				return p
			}
		}
		e.t.Fatal("no etcd port is free on every site's address")
		return 0
	}
	e.etcdClientPort = pick(2379, 0)
	e.etcdPeerPort = pick(2380, e.etcdClientPort)
}

// createNetworks creates internal networks, each with its own /24 so that
// containers can have fixed addresses on them, and returns each network's
// address prefix ("10.213.N.").
func (e *env) createNetworks(names ...string) map[string]string {
	t := e.t
	out := map[string]string{}
	next := 100 + mrand.IntN(100)
	for _, name := range names {
		var last cmdResult
		for tries := 0; ; tries++ {
			if tries == 30 {
				t.Fatalf("create network %s: no free subnet found; last attempt:\n%s", name, last)
			}
			subnet := fmt.Sprintf("10.213.%d.0/24", next)
			next = 100 + (next-100+1)%150
			ctx, cancel := ctxFor(time.Minute)
			r, err := e.a.cli(ctx, "network", "create", "--internal", "--subnet", subnet, name)
			cancel()
			if err != nil {
				t.Fatalf("create network %s: %v", name, err)
			}
			if r.code == 0 {
				e.logf("network %s: %s", name, subnet)
				out[name] = strings.TrimSuffix(subnet, "0/24")
				break
			}
			last = r
		}
	}
	return out
}

// --- files ----------------------------------------------------------------------

// prepareAuto writes the site's environment file and config/config.yaml,
// generated from the shipped config.example.yaml of its role.
func (n *node) prepareAuto() {
	t := n.e.t
	if err := os.MkdirAll(filepath.Join(n.dir, "config"), 0o755); err != nil {
		t.Fatal(err)
	}
	e := n.e
	socket := n.h.socket
	if n.engineProxy != nil {
		socket = n.engineProxy.path
	}
	vars := []string{
		"PRIVATE_ADDR=" + n.privateAddr,
		"ENGINE_SOCKET=" + socket,
		"CONTAINER_PREFIX=" + n.prefix,
		"SYNHA_CONFIG_DIR=" + filepath.Join(n.dir, "config"),
		fmt.Sprintf("API_PORT=%d", n.portAPI),
		fmt.Sprintf("ETCD_CLIENT_PORT=%d", e.etcdClientPort),
		fmt.Sprintf("ETCD_PEER_PORT=%d", e.etcdPeerPort),
	}
	if n.data {
		vars = append(vars,
			"POSTGRES_PASSWORD="+randomHex(t, 16),
			fmt.Sprintf("SYNAPSE_PORT=%s:%d", n.privateAddr, n.portSynapse),
			fmt.Sprintf("POSTGRES_PORT=%d", n.portPostgres),
			fmt.Sprintf("LEADER_PORT=%d", n.portLeader),
			fmt.Sprintf("SSHD_PORT=%d", n.portSSHD),
			fmt.Sprintf("PATRONI_REST_PORT=%d", n.portPatroni),
		)
	}
	for env, v := range map[string]string{
		"SYNHA_E2E_AGENT_IMAGE":   "SYNHA_IMAGE",
		"SYNHA_E2E_SSHD_IMAGE":    "SYNHA_SSHD_IMAGE",
		"SYNHA_E2E_PATRONI_IMAGE": "SYNHA_PATRONI_IMAGE",
		// Synapse runs on the data nodes only (the canary workflow).
		"SYNHA_E2E_SYNAPSE_IMAGE": "SYNHA_SYNAPSE_IMAGE",
		// The migration suite's manual pair (deploy/compose/compose.yaml).
		// The automatic compose file has no such variable and ignores it.
		"SYNHA_E2E_POSTGRES_IMAGE": "POSTGRES_IMAGE",
		// Every node runs etcd; unset, the compose files' default.
		"SYNHA_E2E_ETCD_IMAGE": "SYNHA_ETCD_IMAGE",
	} {
		if val := os.Getenv(env); val != "" && (n.data || v == "SYNHA_IMAGE" || v == "SYNHA_ETCD_IMAGE") {
			vars = append(vars, v+"="+val)
		}
	}
	// The suites test the Patroni image built from this tree (make
	// image-patroni), never the published one that the compose file defaults to.
	if n.data && os.Getenv("SYNHA_E2E_PATRONI_IMAGE") == "" {
		vars = append(vars, "SYNHA_PATRONI_IMAGE=localhost/synha-postgres-patroni:latest")
	}
	n.envVars = vars
	if err := os.WriteFile(n.envFile, []byte(strings.Join(vars, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	examplePath := "deploy/compose/auto/witness/config.example.yaml"
	set := map[string]any{
		"node_id":               n.id,
		"private_address":       n.member,
		"auto.members":          e.membersNode(),
		"auto.etcd.client_port": e.etcdClientPort,
		"auto.etcd.peer_port":   e.etcdPeerPort,
	}
	if n.data {
		examplePath = "deploy/compose/auto/config.example.yaml"
		set["auto.patroni.rest_port"] = autoPatroniREST
		set["synapse.container"] = n.container(svcSynapse)
		set["synapse.health_interval"] = autoHealthInterval.String()
		set["postgres.container"] = n.container(svcPostgres)
		set["sync.interval"] = syncInterval.String()
		set["sync.config_paths[]"] = map[string]string{"example.org": serverName}
	}
	// Cluster-wide settings a suite changes: the same on every member, the
	// witness included, or enrolment refuses.
	for k, v := range e.clusterConfig {
		set[k] = v
	}
	example, err := os.ReadFile(filepath.Join(e.root, examplePath))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := nodeConfig(example, set)
	if err != nil {
		t.Fatalf("generate config for %s: %v", n, err)
	}
	parsed, err := config.Parse(cfg)
	if err != nil {
		t.Fatalf("generated config for %s does not validate: %v\n%s", n, err, cfg)
	}
	if n.data {
		p := parsed.Auto.Patroni
		e.logf("%s: auto.patroni ttl %v, loop_wait %v, retry_timeout %v, poll %v; synapse.stop_timeout %v; serve_lease %v "+
			"(the agent rides out %v of unreadable etcd); fence_postgres %v",
			n, p.TTL, p.LoopWait, p.RetryTimeout, p.PollInterval, parsed.Synapse.StopTimeout, parsed.Auto.ServeLease,
			parsed.Auto.ServeLease-parsed.SynapseStopBudget(), parsed.Auto.FencePostgres)
	}
	if err := os.WriteFile(filepath.Join(n.dir, "config", "config.yaml"), cfg, 0o644); err != nil {
		t.Fatal(err)
	}
}

// membersNode is auto.members, the same on every node.
func (e *env) membersNode() *yaml.Node {
	var ms []config.Member
	for _, n := range e.nodes() {
		role := config.RoleData
		if !n.data {
			role = config.RoleWitness
		}
		ms = append(ms, config.Member{NodeID: n.id, Address: n.member, Role: role})
	}
	var doc yaml.Node
	if err := doc.Encode(ms); err != nil {
		e.t.Fatal(err)
	}
	return &doc
}

// autoConfig is the node's configuration as the agent reads it.
func (n *node) autoConfig() config.Config {
	n.e.t.Helper()
	data, err := os.ReadFile(filepath.Join(n.dir, "config", "config.yaml"))
	if err != nil {
		n.e.t.Fatal(err)
	}
	cfg, err := config.Parse(data)
	if err != nil {
		n.e.t.Fatal(err)
	}
	return cfg
}

// --- the link -------------------------------------------------------------------

// linked returns the node's services that are attached to the link.
func (n *node) linked() []string {
	var out []string
	for _, svc := range n.services {
		if _, ok := n.linkIPs[svc]; ok {
			out = append(out, svc)
		}
	}
	return out
}

// attachSite puts containers on the link and on the site's address network,
// each with its fixed addresses and the site's member address as alias.
func (n *node) attachSite(svcs ...string) {
	for _, s := range svcs {
		n.connectNet(linkName, n.linkIPs[s], s)
		n.connectNet(n.addrNet, n.addrIPs[s], s)
	}
}

func (n *node) connectNet(network, ip, svc string) {
	n.cliMust(context.Background(), "network", "connect", "--ip", ip, "--alias", n.member, network, n.container(svc))
}

// sealNetworks makes the link and the address networks reachable only by
// the containers attached to them. On Podman every network's bridge lives in
// one network namespace, which routes between them: a container cut off the
// link could still reach link addresses through its own project network's
// gateway (netavark accepts forwarded traffic from a container network and
// has no rule for internal ones), and Patroni, which caches resolved
// addresses, then keeps talking to etcd across the "partition". A real link
// that is down has no such route. A table of our own in that namespace drops
// any traffic routed onto these bridges from another interface; traffic
// bridged between their own ports is not affected. Docker isolates its
// bridges from each other already.
func (e *env) sealNetworks() {
	if e.a.h.cli != "podman" {
		return
	}
	rules := []string{
		"add table inet synha_e2e",
		"add chain inet synha_e2e forward { type filter hook forward priority -10; policy accept; }",
		"flush chain inet synha_e2e forward",
	}
	for _, name := range []string{linkName, e.a.addrNet, e.b.addrNet, e.w.addrNet} {
		ctx, cancel := ctxFor(30 * time.Second)
		r, err := e.a.cli(ctx, "network", "inspect", "--format", "{{.NetworkInterface}}", name)
		cancel()
		br := strings.TrimSpace(r.stdout)
		if err != nil || r.code != 0 || br == "" {
			e.t.Fatalf("bridge of %s: %v\n%s", name, err, r)
		}
		rules = append(rules, fmt.Sprintf("add rule inet synha_e2e forward oifname %q iifname != %q drop", br, br))
	}
	for _, rule := range rules {
		ctx, cancel := ctxFor(30 * time.Second)
		r, err := e.a.cli(ctx, "unshare", "--rootless-netns", "nft", "--", rule)
		cancel()
		if err != nil || r.code != 0 {
			e.t.Fatalf("seal the networks (%s): %v\n%s", rule, err, r)
		}
	}
	e.logf("sealed the link and address networks against routed traffic: %s", strings.Join(rules[3:], "; "))
}

// unsealNetworks removes sealNetworks' table. The network namespace is
// shared with every other rootless container of this user and outlives the
// run while any of them runs, and the bridge names in the rules are reused.
func (e *env) unsealNetworks() {
	if e.w == nil || e.a.h.cli != "podman" {
		return
	}
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := e.a.cli(ctx, "unshare", "--rootless-netns", "nft", "--", "delete table inet synha_e2e")
	if err == nil && r.code == 0 {
		e.logf("removed the sealing table")
	}
}

// cutLink disconnects every linked container of the site from the link; the
// containers keep running and keep their address network.
func (n *node) cutLink() {
	for _, s := range n.linked() {
		n.disconnectLink(s)
	}
}

// reachFromPostgres reports whether the site's Postgres container, where
// Patroni runs, can open a TCP connection to ip:port.
func (n *node) reachFromPostgres(ip string, port int) (bool, string) {
	script := fmt.Sprintf("import socket\ntry:\n    s = socket.create_connection((%q, %d), 2)\n    print('connected from', s.getsockname()[0])\nexcept OSError as e:\n    print('no:', e)\n", ip, port)
	r, err := n.cliExec(30*time.Second, svcPostgres, "/opt/patroni/bin/python", "-c", script)
	if err != nil {
		return false, err.Error()
	}
	out := strings.TrimSpace(r.stdout + r.stderr)
	return strings.HasPrefix(out, "connected"), out
}

// assertCutOff checks that the partition is real: Patroni's container on
// the site that was cut off cannot reach the other sites' etcd by their link
// addresses (Patroni caches resolved addresses, so a failing name lookup is
// not enough). It fails the test with the routes and firewall of the network
// namespace when it can.
func (n *node) assertCutOff(others ...*node) {
	t := n.e.t
	for _, o := range others {
		ok, out := n.reachFromPostgres(o.linkIPs[svcEtcd], n.e.etcdClientPort)
		if !ok {
			n.e.logf("%s cannot reach %s's etcd at %s: %s", n, o, o.linkIPs[svcEtcd], out)
			continue
		}
		var diag []string
		for _, args := range [][]string{
			{"exec", n.container(svcPostgres), "ip", "-4", "addr"},
			{"exec", n.container(svcPostgres), "ip", "-4", "route"},
			{"inspect", "--format", "{{json .NetworkSettings.Networks}}", n.container(svcPostgres)},
			{"unshare", "--rootless-netns", "ip", "-4", "route"},
			{"unshare", "--rootless-netns", "nft", "list", "ruleset"},
		} {
			ctx, cancel := ctxFor(30 * time.Second)
			r, _ := n.cli(ctx, args...)
			cancel()
			diag = append(diag, r.String())
		}
		t.Fatalf("THE PARTITION LEAKS: %s's Postgres container, cut off the link, reaches %s's etcd at %s:%d (%s)\n%s",
			n, o, o.linkIPs[svcEtcd], n.e.etcdClientPort, out, strings.Join(diag, "\n"))
	}
}

// healLink connects them again with the same addresses.
func (n *node) healLink() {
	for _, s := range n.linked() {
		n.connectNet(linkName, n.linkIPs[s], s)
	}
}

// upLinked runs `compose up -d` for services as the README says, after
// creating them and attaching them to the link and the address network, so
// that they start with the private link in place, as on a real host.
func (n *node) upLinked(svcs ...string) {
	n.composeMust(append([]string{"up", "--no-start"}, svcs...)...)
	n.attachSite(svcs...)
	// podman's rootless port forwarder can refuse a start with "rootlessport
	// conflict with ID 1" (CI run 51529691423, podman, pg 15, BringUp): the
	// containers exist and are attached, so the same `up -d` is run once more
	// on exactly that message. Any other failure is fatal.
	ctx, cancel := ctxFor(5 * time.Minute)
	r, err := n.compose(ctx, append([]string{"up", "-d"}, svcs...)...)
	cancel()
	n.e.logf("%s: %s", n, r)
	if err == nil && r.code != 0 && strings.Contains(r.output(), "rootlessport conflict") {
		n.e.logf("%s: rootlessport conflict; compose up -d is run once more", n)
		time.Sleep(3 * time.Second)
		n.composeMust(append([]string{"up", "-d"}, svcs...)...)
		return
	}
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: compose up -d %s failed: %v (exit %d)\n%s", n, strings.Join(svcs, " "), err, r.code, lastLines(r.output(), 15))
	}
}

// --- etcd ------------------------------------------------------------------------

// etcdctl runs etcdctl in the witness's etcd container, with that member's
// certificate, against every member.
//
// A call that ends in a dial or deadline error (the runner's by-name stall,
// which has outlasted a witness container for 27 s or more) is asked again
// there, 3 attempts 5 s apart, and then in each data node's etcd container;
// the monitor notes which answered. It fails when none does. A caller that
// needs one specific member uses etcdctlOn, which is strict. move-leader is
// never moved to another container: it is asked once, as its caller judges.
func (e *env) etcdctl(args ...string) (string, error) {
	out, err := e.etcdctlOn(e.w, args...)
	// A command over several endpoints (endpoint status, endpoint health)
	// exits non-zero when one member is down and still prints the others:
	// that partial answer is the caller's to judge, so anything printed is
	// returned as it is. Only a call that printed nothing is asked again.
	silent := func() bool { return err != nil && strings.TrimSpace(out) == "" && etcdctlDialError(err) }
	if len(args) == 0 || args[0] == "move-leader" || !silent() {
		return out, err
	}
	for attempt := 2; attempt <= 3 && silent(); attempt++ {
		time.Sleep(5 * time.Second)
		out, err = e.etcdctlOn(e.w, args...)
	}
	if !silent() {
		return out, err
	}
	errs := []string{e.w.id + ": " + err.Error()}
	for _, n := range e.dataNodes() {
		o, nerr := e.etcdctlOn(n, args...)
		if nerr == nil || strings.TrimSpace(o) != "" {
			e.mon.note("etcdctl %s: the witness did not answer; %s's etcd container did", args[0], n)
			return o, nerr
		}
		errs = append(errs, n.id+": "+nerr.Error())
	}
	return "", fmt.Errorf("no etcd container answered (%s)", strings.Join(errs, "; "))
}

// etcdctlOn is etcdctl in another node's etcd container, for when the
// witness's etcd is the one that is down.
func (e *env) etcdctlOn(n *node, args ...string) (string, error) {
	var eps []string
	for _, m := range e.nodes() {
		eps = append(eps, fmt.Sprintf("https://%s:%d", m.member, e.etcdClientPort))
	}
	full := append([]string{"etcdctl", "--endpoints=" + strings.Join(eps, ","),
		"--cacert=/etc/synha-etcd/ca.crt", "--cert=/etc/synha-etcd/node.crt", "--key=/etc/synha-etcd/node.key",
		"--command-timeout=5s", "--dial-timeout=3s"}, args...)
	r, err := n.cliExec(time.Minute, svcEtcd, full...)
	if err != nil {
		return "", err
	}
	if r.code != 0 {
		return r.stdout, fmt.Errorf("etcdctl %s: %s", strings.Join(args, " "), r.output())
	}
	return r.stdout, nil
}

// etcdLeader returns the node whose etcd member leads, and the member IDs by
// node.
func (e *env) etcdLeader() (*node, map[*node]uint64, error) {
	out, err := e.etcdctl("endpoint", "status", "-w", "json")
	var st []struct {
		Endpoint string `json:"Endpoint"`
		Status   struct {
			Header struct {
				MemberID uint64 `json:"member_id"`
			} `json:"header"`
			Leader uint64 `json:"leader"`
		} `json:"Status"`
	}
	if jerr := json.Unmarshal([]byte(out), &st); jerr != nil {
		return nil, nil, fmt.Errorf("endpoint status: %w: %s", errors.Join(err, jerr), out)
	}
	ids := map[*node]uint64{}
	var leaderID uint64
	for _, s := range st {
		for _, n := range e.nodes() {
			if strings.Contains(s.Endpoint, "//"+n.member+":") {
				ids[n] = s.Status.Header.MemberID
			}
		}
		if s.Status.Leader != 0 {
			leaderID = s.Status.Leader
		}
	}
	for n, id := range ids {
		if id == leaderID {
			return n, ids, nil
		}
	}
	return nil, ids, fmt.Errorf("no member leads: %s", out)
}

// moveEtcdLeader makes to's etcd member the etcd leader. It sends
// `etcdctl move-leader` again only when the raft term has not risen since
// before the previous send: a term that rose means that leadership moved,
// whatever the command said (it waits for the transferee to stay leader and
// ends with its 5 s command timeout when the serving node's placement agent
// moved leadership away again meanwhile), and a second move then counts as a
// second loss in a row for the placement, which backs off for 10 minutes
// (CI run 51517809203, docker pg 15, EtcdLeaderPlacement: moves at
// 05:33:44.5 and 05:33:50.1). After a send that raised the term it returns
// once leadership was seen on `to`, or, when it was not seen there, after
// the term rose and the command had ended: the move happened and who leads
// now is the caller's to check. A term that cannot be read counts as not
// risen.
func (e *env) moveEtcdLeader(to *node) {
	e.t.Helper()
	var sentAt uint64 // the term before the last send, 0 when none was sent
	e.waitFor(time.Minute, "etcd leadership on "+to.id, func() (bool, string) {
		leader, ids, err := e.etcdLeader()
		switch {
		case err != nil:
			return false, err.Error()
		case leader == to:
			return true, ""
		}
		term := e.etcdTerm()
		if sentAt != 0 && term > sentAt {
			e.logf("move-leader to %s: the raft term rose from %d to %d after it was sent; leadership is on %s now, not sent again", to, sentAt, term, leader)
			return true, ""
		}
		sentAt = term
		out, err := e.etcdctl("move-leader", strconv.FormatUint(ids[to], 16))
		return false, fmt.Sprintf("leader %s; move-leader: %s %v", leader, strings.TrimSpace(out), err)
	})
}

// etcdTerm is the highest raft term any member reports, 0 when none answers.
func (e *env) etcdTerm() uint64 {
	out, _ := e.etcdctl("endpoint", "status", "-w", "json")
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

// lockTTL returns the remaining time to live of the lease that holds
// Patroni's leader lock, as etcd's leader reports it.
func (e *env) lockTTL(cluster string) (time.Duration, error) {
	out, err := e.etcdctl("get", "/service/"+cluster+"/leader", "-w", "json")
	if err != nil {
		return 0, err
	}
	var g struct {
		Kvs []struct {
			Lease int64 `json:"lease"`
		} `json:"kvs"`
	}
	if err := json.Unmarshal([]byte(out), &g); err != nil {
		return 0, fmt.Errorf("leader key: %w: %s", err, out)
	}
	if len(g.Kvs) == 0 || g.Kvs[0].Lease == 0 {
		return 0, fmt.Errorf("no leased leader key: %s", out)
	}
	out, err = e.etcdctl("lease", "timetolive", strconv.FormatInt(g.Kvs[0].Lease, 16))
	if err != nil {
		return 0, err
	}
	m := regexp.MustCompile(`remaining\((-?\d+)s\)`).FindStringSubmatch(out)
	if m == nil {
		return 0, fmt.Errorf("unexpected lease output: %s", out)
	}
	secs, _ := strconv.Atoi(m[1])
	return time.Duration(secs) * time.Second, nil
}

// --- power ----------------------------------------------------------------------

// powerCut kills every running container of the site at once, as losing
// power would.
func (n *node) powerCut() time.Time {
	var names []string
	for _, s := range n.services {
		if n.running(s) {
			names = append(names, n.container(s))
		}
	}
	at := time.Now()
	n.poweredOff = at
	n.cliMust(context.Background(), append([]string{"kill"}, names...)...)
	n.e.waitFor(time.Minute, n.id+": every container down", func() (bool, string) {
		for _, s := range n.services {
			if n.running(s) {
				return false, s + " still running"
			}
		}
		return true, ""
	})
	return at
}

// boot starts what the engine starts when the site's host boots after a
// power cut: every container whose restart policy is not "no". Synapse has
// restart "no" and stays down.
func (n *node) boot() {
	var names []string
	for _, s := range n.services {
		ctx, cancel := ctxFor(30 * time.Second)
		r, err := n.cli(ctx, "inspect", "--format", "{{.HostConfig.RestartPolicy.Name}}", n.container(s))
		cancel()
		if err != nil || r.code != 0 {
			n.e.t.Fatalf("%s: inspect %s: %v\n%s", n, s, err, r)
		}
		switch strings.TrimSpace(r.stdout) {
		case "", "no":
			n.e.logf("%s: %s has restart %q and stays down", n, s, strings.TrimSpace(r.stdout))
		default:
			names = append(names, n.container(s))
		}
	}
	n.cliMust(context.Background(), append([]string{"start"}, names...)...)
}

// --- looking into containers --------------------------------------------------------

// cliExec runs a command in one of the node's containers through the engine
// CLI.
func (n *node) cliExec(timeout time.Duration, svc string, cmd ...string) (cmdResult, error) {
	ctx, cancel := ctxFor(timeout)
	defer cancel()
	return n.cli(ctx, append([]string{"exec", n.container(svc)}, cmd...)...)
}

// cliExecStdin is cliExec with stdin, as `podman exec -i ... <<SQL` is.
func (n *node) cliExecStdin(timeout time.Duration, stdin, svc string, cmd ...string) (cmdResult, error) {
	ctx, cancel := ctxFor(timeout)
	defer cancel()
	args := append([]string{"exec", "-i", n.container(svc)}, cmd...)
	noteExec(n.container(svc), "test", cmd)
	c := exec.CommandContext(ctx, n.h.cli, args...)
	c.WaitDelay = 5 * time.Second
	c.Stdin = strings.NewReader(stdin)
	var out, errb bytes.Buffer
	c.Stdout, c.Stderr = &out, &errb
	err := c.Run()
	r := cmdResult{cmd: n.h.cli + " " + strings.Join(args, " "), stdout: out.String(), stderr: errb.String()}
	var ee *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &ee) && ctx.Err() == nil:
		r.code, err = ee.ExitCode(), nil
	default:
		r.code = -1
	}
	return r, err
}

// sqlCLI runs a query in the node's Synapse database through the CLI.
func (n *node) sqlCLI(query string) (string, error) {
	r, err := n.cliExec(30*time.Second, svcPostgres, "psql", "-X", "-q", "-At", "-U", "synapse", "-d", "synapse", "-c", query)
	if err != nil {
		return "", err
	}
	if r.code != 0 {
		return "", fmt.Errorf("psql: %s", r.output())
	}
	return strings.TrimSpace(r.stdout), nil
}

// assertPostgresMajor reports the server version each node's Postgres runs
// and fails when SYNHA_E2E_PG_MAJOR is set and a node runs another major, so
// that a job asked for Postgres 15 cannot silently run 17 (a mistyped image,
// a stale local tag).
func assertPostgresMajor(t *testing.T, when string, nodes ...*node) string {
	t.Helper()
	want := os.Getenv("SYNHA_E2E_PG_MAJOR")
	var got []string
	for _, n := range nodes {
		num, err := n.sqlCLI("SHOW server_version_num")
		v, _ := n.sqlCLI("SHOW server_version")
		major, convErr := strconv.Atoi(num)
		major /= 10000
		if err != nil || convErr != nil || major == 0 {
			t.Fatalf("%s: %s: cannot read the Postgres version: %q (%v, %v)", when, n, num, err, convErr)
		}
		if want != "" && strconv.Itoa(major) != want {
			t.Fatalf("%s: %s runs Postgres %s (major %d), but SYNHA_E2E_PG_MAJOR asks for %s", when, n, v, major, want)
		}
		got = append(got, n.String()+" "+v)
	}
	out := strings.Join(got, ", ")
	nodes[0].e.logf("%s: Postgres %s (SYNHA_E2E_PG_MAJOR=%q)", when, out, want)
	return out
}

// fileExists reports whether a file exists in the agent container, which
// mounts the Synapse volume at /data.
func (n *node) fileExists(path string) bool {
	r, err := n.cliExec(30*time.Second, svcAgent, "test", "-f", path)
	return err == nil && r.code == 0
}

// fileDigestsCLI is fileDigests through the CLI.
func (n *node) fileDigestsCLI(paths ...string) map[string]string {
	r, err := n.cliExec(30*time.Second, svcAgent, append([]string{"sha256sum"}, paths...)...)
	sums := map[string]string{}
	if err != nil {
		return sums
	}
	for _, line := range strings.Split(r.stdout, "\n") {
		if f := strings.Fields(line); len(f) == 2 {
			sums[f[1]] = f[0]
		}
	}
	return sums
}

// --- status ---------------------------------------------------------------------------

// describe renders a status report for a failure message.
func describe(r agent.StatusReport) string {
	b, _ := json.Marshal(r)
	return string(b)
}

// quorum returns the status's etcd quorum, or a zero value.
func quorumOf(r agent.StatusReport) agent.QuorumStatus {
	if r.Auto == nil || r.Auto.Quorum == nil {
		return agent.QuorumStatus{}
	}
	return *r.Auto.Quorum
}

// hasWarning reports whether a status warning contains sub.
func hasWarning(r agent.StatusReport, sub string) bool {
	for _, w := range r.Warnings {
		if strings.Contains(w.Message, sub) {
			return true
		}
	}
	return false
}

// hasProblem reports whether a status problem contains sub.
func hasProblem(r agent.StatusReport, sub string) bool {
	for _, p := range r.Problems {
		if strings.Contains(p, sub) {
			return true
		}
	}
	return false
}

// waitAutoLeader waits until the node serves: Patroni's lock-holding primary
// with a confirmed epoch (any epoch when epoch is 0), Synapse running and
// healthy, announced, and nothing wrong in its status.
func (n *node) waitAutoLeader(timeout time.Duration, epoch uint64) agent.StatusReport {
	n.e.t.Helper()
	what := "serving leader"
	if epoch > 0 {
		what = fmt.Sprintf("serving leader at epoch %d", epoch)
	}
	return n.waitStatus(timeout, what, autoLeaderCond(epoch))
}

// autoLeaderCond is waitAutoLeader's condition on a status report.
func autoLeaderCond(epoch uint64) func(agent.StatusReport) (bool, string) {
	return func(r agent.StatusReport) (bool, string) {
		switch {
		case r.Node.Role != "leader":
			return false, "role " + r.Node.Role
		case r.Auto == nil || r.Auto.Epoch == nil || !r.Auto.Epoch.Confirmed:
			return false, "epoch not confirmed"
		case epoch > 0 && r.Node.Epoch != epoch:
			return false, fmt.Sprintf("epoch %d", r.Node.Epoch)
		case !r.Node.Synapse.Running || !r.Node.Synapse.Healthy:
			return false, "Synapse not healthy"
		case !r.Node.Traffic.Announced:
			return false, "not announced"
		case !r.Healthy:
			return false, "problems: " + strings.Join(r.Problems, "; ")
		}
		return true, ""
	}
}

// waitAutoStandby waits until the node is a streaming replica that does not
// run Synapse and knows the epoch, with nothing wrong in its status.
func (n *node) waitAutoStandby(timeout time.Duration, epoch uint64) agent.StatusReport {
	n.e.t.Helper()
	return n.waitStatus(timeout, fmt.Sprintf("streaming standby at epoch %d", epoch), autoStandbyCond(epoch))
}

// autoStandbyCond is waitAutoStandby's condition on a status report.
func autoStandbyCond(epoch uint64) func(agent.StatusReport) (bool, string) {
	return func(r agent.StatusReport) (bool, string) {
		switch {
		case r.Node.Role != "standby":
			return false, "role " + r.Node.Role
		case !r.Node.Postgres.InRecovery || !r.Node.Postgres.Streaming:
			return false, "not a streaming replica"
		case r.Node.Synapse.Running:
			return false, "Synapse running on a standby"
		case r.Node.Epoch != epoch:
			return false, fmt.Sprintf("epoch %d", r.Node.Epoch)
		case !r.Healthy:
			return false, "problems: " + strings.Join(r.Problems, "; ")
		}
		return true, ""
	}
}

// waitPatroniStreaming waits until Patroni's cluster view, as this node's agent
// reports it, lists this node as a streaming replica with a known lag. A
// switchover asks that view (handoverBlocker), not the replica's own
// pg_stat_wal_receiver that waitAutoStandby reads, and the view lags: Patroni
// writes a member's state to the store once a loop, so a replica that began
// streaming a moment ago can still be listed "stopped" from its demotion.
// CI run 51414724623 (docker, StreamPositionsAfterSwitchback) asked 1 s after
// the old leader's waitAutoStandby passed, while Patroni on that node waited
// out a 3.3 s etcd read timeout, and was refused with "it is stopped, not
// streaming". Nothing about the announcement is read here or there.
func (n *node) waitPatroniStreaming(timeout time.Duration) agent.StatusReport {
	n.e.t.Helper()
	return n.waitStatus(timeout, "Patroni lists "+n.id+" as a streaming replica", func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil {
			return false, "no auto status"
		}
		for _, m := range r.Auto.Patroni.Members {
			if m.Name == n.id {
				return m.State == "streaming" && m.LagBytes >= 0, fmt.Sprintf("Patroni lists it %q, lag %d", m.State, m.LagBytes)
			}
		}
		return false, "Patroni does not list it"
	})
}

// waitLeaderRecord waits until the witness's status shows the leader record
// that ok accepts, and fails with the record and the status's own reason for
// showing none (LeaderRecordError). One status call reads the store within 5 s
// (autoStatusTimeout); with a data node's etcd member down, a call can end with
// no record because the read timed out, as in CI run 51414724623 (podman,
// TakeoverWaitAgentRestart: a 9 s status call, then "the leader record is
// <nil>" while node-a had claimed epoch 8). The record is the question, not
// one call's luck, so the call is asked again until timeout.
func (c *autoCluster) waitLeaderRecord(timeout time.Duration, what string, ok func(*agent.LeaderRecordStatus) bool) {
	c.t().Helper()
	c.w.waitStatus(timeout, "the leader record is "+what, func(r agent.StatusReport) (bool, string) {
		if r.Auto == nil {
			return false, "no auto status"
		}
		if !ok(r.Auto.LeaderRecord) {
			return false, fmt.Sprintf("the leader record is %+v (read error %q)", r.Auto.LeaderRecord, r.Auto.LeaderRecordError)
		}
		return true, ""
	})
}

// waitQuorum waits until the node's status shows healthy of 3 etcd members.
func (n *node) waitQuorum(timeout time.Duration, healthy int) agent.StatusReport {
	n.e.t.Helper()
	return n.waitStatus(timeout, fmt.Sprintf("%d of 3 etcd members healthy", healthy), func(r agent.StatusReport) (bool, string) {
		q := quorumOf(r)
		if q.Total != 3 || q.Healthy != healthy {
			return false, fmt.Sprintf("quorum %+v", q)
		}
		return true, ""
	})
}

// waitAutoCheck waits until `synha auto check` passes with the given extra
// arguments and its output contains every one of want.
func (n *node) waitAutoCheck(timeout time.Duration, args []string, want ...string) cmdResult {
	n.e.t.Helper()
	var last cmdResult
	n.e.waitFor(timeout, fmt.Sprintf("%s: synha auto check %s shows %q", n, strings.Join(args, " "), want), func() (bool, string) {
		last = n.synhaLog(false, append([]string{"auto", "check"}, args...)...)
		return last.code == 0 && containsAll(last.stdout, want...), last.String()
	})
	n.e.logf("%s: %s", n, last)
	return last
}

// joinLineRE matches one join command that `synha auto init` and
// `synha auto allow-enroll` print, for example
// "  node-b: synha auto join --peer site-a.e2e:7480 --token 3f9a1c2e.8d... --ca-hash sha256:6b1f...".
var joinLineRE = regexp.MustCompile(`(?m)^\s+(\S+): synha (?:auto join|witness init) --peer \S+ --token (\S+) --ca-hash (\S+)\s*$`)

// parseJoinCommands returns the join token and CA pin printed for each
// member, by node ID.
func parseJoinCommands(out string) map[string][2]string {
	got := map[string][2]string{}
	for _, m := range joinLineRE.FindAllStringSubmatch(out, -1) {
		got[m[1]] = [2]string{m[2], m[3]}
	}
	return got
}
