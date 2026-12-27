//go:build e2e

package e2e

// Harness: the engine, the two compose projects, the private link, the
// synha CLI, and cleanup.
//
// Topology. Each node is its own compose project (synha-e2e-a and
// synha-e2e-b) made from the shipped deploy/compose/compose.yaml, with a
// container-name prefix, its own host ports and its own config directory,
// all set through the variables the compose file reads (CONTAINER_PREFIX,
// SYNHA_CONFIG_DIR, the *_PORT variables). Nothing in the file is forked.
//
// The private link between the nodes is, by default, one engine network
// (synha-e2e-link) that the test attaches each node's agent, Postgres and
// sync sidecar to. Each node advertises its container names on that
// network. This is what a WireGuard or LAN link is to real nodes: a network
// only the two nodes share, and it can be cut and healed with
// `network disconnect` and `network connect` while both nodes stay up,
// which the partition scenario needs and which needs no root. The ports
// compose.yaml publishes on PRIVATE_ADDR stay published (on 127.0.0.1, with
// distinct ports per node), and the test reaches each Synapse through its
// published port.
//
// The alternative, advertising each node's published ports on a host
// address, is what SYNHA_E2E_TOPOLOGY=host selects (and mixed-engine mode
// requires). It needs a non-loopback host address, because containers on
// rootless Podman cannot reach ports published on the host's 127.0.0.1, it
// exposes the private ports to that address's network for the duration of
// the run, and a partition cannot be made without root, so that scenario is
// skipped there.
//
// Environment:
//
//	SYNHA_TEST_ENGINE      docker, podman or auto (default)
//	SYNHA_TEST_SOCKET      engine socket (default: discovered; for Podman a
//	                       temporary `podman system service` is started if
//	                       none is listening)
//	SYNHA_TEST_COMPOSE     compose command (default: docker compose, or
//	                       podman-compose if installed, else podman compose)
//	SYNHA_E2E_AGENT_IMAGE  agent image (default: compose.yaml's default)
//	SYNHA_E2E_SSHD_IMAGE   sidecar image (default: compose.yaml's default)
//	SYNHA_E2E_LOG_DIR      if set, every container's log, the command
//	                       transcript and the invariant timeline are written
//	                       there at the end of the run, and the log of a
//	                       container the suite removes or recreates is
//	                       written there before (<container>.kept-<n>.log)
//	SYNHA_E2E_TOPOLOGY     link (default) or host
//	SYNHA_E2E_HOST_ADDR    host address for the host topology
//	SYNHA_E2E_MIXED        "docker-podman": node A on Docker, node B on
//	                       Podman (needs the host topology; UNTESTED)

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/averagenative/matrix-synapse-ha/internal/testenv"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

const (
	runPrefix  = "synha-e2e"
	serverName = "e2e.test"
	linkName   = runPrefix + "-link"
	// helperImage runs file cleanup; the agent and sidecar images are
	// built from it, so it is present.
	helperImage = "docker.io/library/alpine:3.25"

	// Timing used in the generated node configuration.
	pollInterval = 2 * time.Second
	stopTimeout  = 20 * time.Second
	peerTimeout  = 5 * time.Second
	syncInterval = 5 * time.Second
)

// --- environment --------------------------------------------------------------

// engineHandle is one container engine: the API client the monitor and
// helpers use, the CLI and compose command that create and change
// containers, and the socket the agents get.
type engineHandle struct {
	eng     *engine.Client
	cli     string
	compose []string
	socket  string
	svc     *exec.Cmd
	// logConf is, on Podman, a containers.conf that sets the log driver
	// k8s-file for every container the CLI or compose creates
	// (CONTAINERS_CONF_OVERRIDE); "" otherwise.
	logConf string
}

// podmanLogConf writes, for Podman, a containers.conf that makes the
// containers log to files (k8s-file) instead of journald, and returns its
// path. Podman's default log driver here is journald, whose rate limit
// dropped container log lines during the error floods of the degraded
// suite (user@1000.service: "Suppressed 2099 messages"), Postgres's PANIC
// among them. An operator's own CONTAINERS_CONF_OVERRIDE is left alone.
func podmanLogConf(dir string) string {
	if os.Getenv("CONTAINERS_CONF_OVERRIDE") != "" {
		return ""
	}
	p := filepath.Join(dir, "containers-k8s-file.conf")
	if err := os.WriteFile(p, []byte("[containers]\nlog_driver = \"k8s-file\"\n"), 0o644); err != nil {
		return ""
	}
	return p
}

type env struct {
	t        *testing.T
	root     string
	dir      string
	logDir   string
	topology string
	hostAddr string
	engines  []*engineHandle
	a, b     *node
	// w is the witness of the automatic-mode suite; nil in manual mode.
	w   *node
	mon *monitor
	// etcdClientPort and etcdPeerPort are shared by every member in
	// automatic mode, as auto.etcd requires.
	etcdClientPort, etcdPeerPort int
	// clusterConfig are configuration keys (as nodeConfig takes them) that
	// an automatic-mode suite sets on every member.
	clusterConfig map[string]any

	// pollEvery is how often waitFor looks (0: every half second), and
	// beforePoll, when set, runs before each look; the time it takes is
	// added to the wait's timeout. The upgrade rehearsal sets both: its
	// waits last a sync interval of 30 s, and on Podman every exec leaves
	// helper processes behind for five minutes (test/tools/guarded-run.sh).
	pollEvery  time.Duration
	beforePoll func()

	transcriptMu sync.Mutex
	transcript   bytes.Buffer

	// kept counts the logs keepLogs saved, per container.
	keptMu sync.Mutex
	kept   map[string]int
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := baseEnv(t)
	e.topology = os.Getenv("SYNHA_E2E_TOPOLOGY")
	if e.topology == "" {
		e.topology = "link"
	}
	mixed := os.Getenv("SYNHA_E2E_MIXED")
	switch {
	case mixed == "docker-podman":
		e.topology = "host"
	case mixed != "":
		t.Fatalf("SYNHA_E2E_MIXED=%q: only docker-podman is supported", mixed)
	}
	if e.topology != "link" && e.topology != "host" {
		t.Fatalf("SYNHA_E2E_TOPOLOGY=%q must be link or host", e.topology)
	}

	var engA, engB *engineHandle
	if mixed == "docker-podman" {
		engA = e.openEngine(engine.KindDocker, "")
		engB = e.openEngine(engine.KindPodman, "")
	} else {
		want := os.Getenv("SYNHA_TEST_ENGINE")
		if want == "" {
			want = "auto"
		}
		engA = e.openEngine(want, os.Getenv("SYNHA_TEST_SOCKET"))
		engB = engA
	}
	if e.topology == "host" {
		e.hostAddr = os.Getenv("SYNHA_E2E_HOST_ADDR")
		if e.hostAddr == "" {
			e.hostAddr = firstHostAddr()
		}
		if e.hostAddr == "" {
			t.Fatal("the host topology needs SYNHA_E2E_HOST_ADDR, a non-loopback address of this host")
		}
	}

	e.a = e.newNode("a", engA)
	e.b = e.newNode("b", engB)
	e.a.peer, e.b.peer = e.b, e.a

	// Leftovers of an earlier run that was killed before it could clean up.
	e.teardown(false)
	t.Cleanup(func() { e.finish() })

	if e.topology == "link" {
		e.a.cliMust(context.Background(), "network", "create", "--internal", linkName)
	}
	e.mon = newMonitor(e)
	return e
}

// baseEnv creates the run's temporary directory and registers the cleanup
// that removes it and stops any Podman API service the run started.
// Cleanups run last-registered first, so these go last, after the
// containers that use them.
func baseEnv(t *testing.T) *env {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "synha-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, root: root, dir: dir, logDir: os.Getenv("SYNHA_E2E_LOG_DIR")}
	t.Cleanup(func() {
		for _, h := range e.engines {
			if h.svc != nil {
				_ = h.svc.Process.Kill()
				_, _ = h.svc.Process.Wait()
			}
		}
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("remove %s: %v", dir, err)
		}
	})
	return e
}

// nodes returns every node of the run: the data nodes, then the witness.
func (e *env) nodes() []*node {
	out := []*node{}
	for _, n := range []*node{e.a, e.b, e.w} {
		if n != nil {
			out = append(out, n)
		}
	}
	return out
}

// dataNodes returns the nodes that run Synapse and Postgres.
func (e *env) dataNodes() []*node {
	var out []*node
	for _, n := range e.nodes() {
		if n.data {
			out = append(out, n)
		}
	}
	return out
}

// openEngine connects to an engine, starting a temporary Podman API service
// when Podman is wanted and none is listening.
func (e *env) openEngine(want, socket string) *engineHandle {
	t := e.t
	for _, h := range e.engines {
		if h.eng.Info().Kind == want {
			return h
		}
	}
	ctx := context.Background()
	h := &engineHandle{}
	eng, err := engine.Discover(ctx, want, socket)
	if err != nil && want != engine.KindDocker && socket == "" {
		if path, lookErr := exec.LookPath("podman"); lookErr == nil {
			sock := filepath.Join(e.dir, "podman.sock")
			svc := exec.Command(path, "system", "service", "--time=0", "unix://"+sock)
			if conf := podmanLogConf(e.dir); conf != "" {
				// Containers created through this API service (compose
				// providers that use the socket) log to files too.
				svc.Env = append(os.Environ(), "CONTAINERS_CONF_OVERRIDE="+conf)
			}
			svcLog := &testenv.Log{}
			svc.Stdout, svc.Stderr = svcLog, svcLog
			if startErr := svc.Start(); startErr != nil {
				t.Fatalf("start podman service: %v", startErr)
			}
			h.svc = svc
			// The socket exists at once; the service answers when its setup
			// is done, which took over 5 s on a CI runner. Ask until it does.
			err = testenv.Wait(testenv.ServiceBudget, svcLog, func() error {
				var derr error
				eng, derr = engine.Discover(ctx, engine.KindPodman, sock)
				return derr
			})
		}
	}
	if err != nil {
		if h.svc != nil {
			_ = h.svc.Process.Kill()
			_, _ = h.svc.Process.Wait()
		}
		testenv.SkipOrFail(t, wantKind(want), "no container engine available: %v", err)
	}
	h.eng = eng
	h.cli = eng.Info().Kind
	h.socket = eng.Info().Socket
	if h.cli == engine.KindPodman {
		h.logConf = podmanLogConf(e.dir)
	}
	if _, err := exec.LookPath(h.cli); err != nil {
		testenv.SkipOrFail(t, h.cli, "%s CLI not found", h.cli)
	}
	switch c := os.Getenv("SYNHA_TEST_COMPOSE"); {
	case c != "" && len(e.engines) == 0:
		h.compose = strings.Fields(c)
	case h.cli == engine.KindDocker:
		h.compose = []string{"docker", "compose"}
	default:
		if _, err := exec.LookPath("podman-compose"); err == nil {
			h.compose = []string{"podman-compose"}
		} else {
			h.compose = []string{"podman", "compose"}
		}
	}
	t.Logf("engine: %+v, compose: %s", eng.Info(), strings.Join(h.compose, " "))
	e.engines = append(e.engines, h)
	return h
}

func firstHostAddr() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, a := range addrs {
		ipn, ok := a.(*net.IPNet)
		if ok && ipn.IP.To4() != nil && !ipn.IP.IsLoopback() && !ipn.IP.IsLinkLocalUnicast() {
			return ipn.IP.String()
		}
	}
	return ""
}

// logf writes to the test log and the transcript.
func (e *env) logf(format string, args ...any) {
	e.t.Helper()
	msg := fmt.Sprintf(format, args...)
	e.t.Log(msg)
	e.transcriptMu.Lock()
	fmt.Fprintf(&e.transcript, "%s %s\n", time.Now().Format("15:04:05.000"), msg)
	e.transcriptMu.Unlock()
}

// --- commands -----------------------------------------------------------------

type cmdResult struct {
	cmd    string
	stdout string
	stderr string
	code   int
}

func (r cmdResult) output() string { return strings.TrimSpace(r.stdout + "\n" + r.stderr) }

func (r cmdResult) String() string {
	return fmt.Sprintf("$ %s\n[exit %d]\n%s", r.cmd, r.code, indent(r.output()))
}

func indent(s string) string {
	if s == "" {
		return ""
	}
	return "    " + strings.ReplaceAll(s, "\n", "\n    ")
}

// run runs a command. err is set only when it could not be run or timed out.
func run(ctx context.Context, environ []string, name string, args ...string) (cmdResult, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Env = environ
	cmd.WaitDelay = 5 * time.Second
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	err := cmd.Run()
	r := cmdResult{cmd: name + " " + strings.Join(args, " "), stdout: out.String(), stderr: errb.String()}
	var ee *exec.ExitError
	switch {
	case err == nil:
	case errors.As(err, &ee) && ctx.Err() == nil:
		r.code = ee.ExitCode()
		err = nil
	default:
		r.code = -1
	}
	return r, err
}

func ctxFor(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// --- nodes ----------------------------------------------------------------------

type node struct {
	e       *env
	name    string // a or b
	id      string // node_id
	project string
	prefix  string
	dir     string
	envFile string
	envVars []string
	h       *engineHandle
	// poweredOff is when powerCut last killed the node's containers.
	poweredOff time.Time
	peer       *node
	// composeFile is the shipped compose file the node is made from,
	// relative to the repository root.
	composeFile string
	// services are the node's compose services, for logs.
	services []string
	// data is set on nodes with Synapse and Postgres (not the witness).
	data bool

	portSynapse, portPostgres, portAPI, portLeader, portSSHD int
	privateAddr                                              string

	// Automatic mode only: the member address in auto.members (a name on
	// the link network), the Patroni REST host port, and each service's
	// addresses on the link and on the site's own address network.
	member      string
	portPatroni int
	linkIPs     map[string]string
	addrIPs     map[string]string
	addrNet     string
	// engineProxy, when set, stands between the agent and its engine
	// socket (automatic mode; the degraded suite's data nodes).
	engineProxy *stallProxy
}

// Services of a node, by compose service name.
const (
	svcSynapse  = "synapse"
	svcPostgres = "postgres"
	svcAgent    = "synha"
	svcSSHD     = "sync-sshd"
	// svcEtcd exists in automatic mode only.
	svcEtcd = "etcd"
)

var containerSuffix = map[string]string{
	svcSynapse:  "synapse",
	svcPostgres: "synapse-postgres",
	svcAgent:    "synha-agent",
	svcSSHD:     "synha-sshd",
	svcEtcd:     "synha-etcd",
}

func (e *env) newNode(name string, h *engineHandle) *node {
	n := &node{
		e: e, name: name, id: "node-" + name, h: h,
		project: runPrefix + "-" + name,
		prefix:  runPrefix + "-" + name + "-",
		dir:     filepath.Join(e.dir, name),

		composeFile: "deploy/compose/compose.yaml",
		services:    []string{svcAgent, svcSynapse, svcPostgres, svcSSHD},
		data:        true,
	}
	n.envFile = filepath.Join(n.dir, "node.env")
	n.privateAddr = "127.0.0.1"
	if e.topology == "host" {
		n.privateAddr = e.hostAddr
	}
	for _, p := range []*int{&n.portSynapse, &n.portPostgres, &n.portAPI, &n.portLeader, &n.portSSHD} {
		*p = freePort(e.t, n.privateAddr)
	}
	return n
}

// Published host ports come from below Linux's default ephemeral range
// (32768-60999). A port inside that range can be handed by the kernel to an
// outgoing connection or another listener between the probe here and the
// engine's bind, and the start then fails with "address already in use" (CI:
// rootlessport listen tcp 127.0.0.12:32871).
const (
	hostPortMin = 20000
	hostPortMax = 29999
)

// hostPorts hands out the range's ports in turn from a random start, so that
// one test process does not give a port out twice (until the range wraps,
// which also covers successive scenarios) and two processes on one host are
// unlikely to meet.
var hostPorts struct {
	sync.Mutex
	next int // offset of the next candidate from hostPortMin
	// skip reports ports the kernel's settings rule out; nil until the
	// first call.
	skip func(int) bool
}

// freePort returns a port in the range that nothing listens on at host, the
// address it is going to be published on.
func freePort(t *testing.T, host string) int {
	t.Helper()
	hostPorts.Lock()
	defer hostPorts.Unlock()
	const size = hostPortMax - hostPortMin + 1
	if hostPorts.skip == nil {
		hostPorts.next = mrand.IntN(size)
		hostPorts.skip = kernelPorts()
	}
	var last error
	for range size {
		port := hostPortMin + hostPorts.next
		hostPorts.next = (hostPorts.next + 1) % size
		if hostPorts.skip(port) {
			continue
		}
		l, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		if err != nil {
			last = err
			continue
		}
		_ = l.Close()
		return port
	}
	t.Fatalf("no free port in %d-%d on %s: %v", hostPortMin, hostPortMax, host, last)
	return 0
}

// kernelPorts reports the ports to leave alone according to the kernel's
// settings, both readable without root: those in ip_local_reserved_ports,
// which the host has set aside for a service of its own, and those in
// ip_local_port_range, for a host whose ephemeral range was moved down into
// ours. A range that covers all of ours is ignored: there is then nothing
// better to choose. A file that cannot be read rules nothing out.
func kernelPorts() func(int) bool {
	var out [][2]int
	if b, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_reserved_ports"); err == nil {
		// "8080,9148,30000-30100"
		for _, item := range strings.Split(strings.TrimSpace(string(b)), ",") {
			from, to, isRange := strings.Cut(item, "-")
			if !isRange {
				to = from
			}
			lo, err1 := strconv.Atoi(from)
			hi, err2 := strconv.Atoi(to)
			if err1 == nil && err2 == nil {
				out = append(out, [2]int{lo, hi})
			}
		}
	}
	if b, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range"); err == nil {
		if f := strings.Fields(string(b)); len(f) == 2 {
			lo, err1 := strconv.Atoi(f[0])
			hi, err2 := strconv.Atoi(f[1])
			if err1 == nil && err2 == nil && (lo > hostPortMin || hi < hostPortMax) {
				out = append(out, [2]int{lo, hi})
			}
		}
	}
	return func(port int) bool {
		return slices.ContainsFunc(out, func(r [2]int) bool { return port >= r[0] && port <= r[1] })
	}
}

func (n *node) container(svc string) string { return n.prefix + containerSuffix[svc] }

func (n *node) String() string { return n.id }

// advertised returns the address the peer uses for one of this node's
// services: its container name on the link network, or its published port
// on the host address.
func (n *node) advertised(svc string) string {
	if n.e.topology == "link" {
		port := map[string]string{svcAgent: "7480", svcPostgres: "5432", svcSSHD: "2222"}[svc]
		return n.container(svc) + ":" + port
	}
	port := map[string]int{svcAgent: n.portAPI, svcPostgres: n.portPostgres, svcSSHD: n.portSSHD}[svc]
	return net.JoinHostPort(n.privateAddr, strconv.Itoa(port))
}

// synapseURL is the node's Synapse through its published port: on
// 127.0.0.1 in manual mode, on the site's own address in automatic mode.
func (n *node) synapseURL() string {
	host := "127.0.0.1"
	if n.member != "" {
		host = n.privateAddr
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(n.portSynapse))
}

func (n *node) leaderURL() string {
	return "http://" + net.JoinHostPort(n.privateAddr, strconv.Itoa(n.portLeader)) + "/leader"
}

// prepare writes the node's .env file and config/config.yaml, generated
// from the shipped config.example.yaml.
func (n *node) prepare() {
	t := n.e.t
	if err := os.MkdirAll(filepath.Join(n.dir, "config"), 0o755); err != nil {
		t.Fatal(err)
	}
	pw := randomHex(t, 16)
	vars := []string{
		"PRIVATE_ADDR=" + n.privateAddr,
		"POSTGRES_PASSWORD=" + pw,
		"ENGINE_SOCKET=" + n.h.socket,
		"CONTAINER_PREFIX=" + n.prefix,
		"SYNHA_CONFIG_DIR=" + filepath.Join(n.dir, "config"),
		// compose.yaml publishes Synapse on every interface by default; the
		// short syntax lets the test keep it on loopback.
		fmt.Sprintf("SYNAPSE_PORT=127.0.0.1:%d", n.portSynapse),
		fmt.Sprintf("POSTGRES_PORT=%d", n.portPostgres),
		fmt.Sprintf("API_PORT=%d", n.portAPI),
		fmt.Sprintf("LEADER_PORT=%d", n.portLeader),
		fmt.Sprintf("SSHD_PORT=%d", n.portSSHD),
	}
	if v := os.Getenv("SYNHA_E2E_AGENT_IMAGE"); v != "" {
		vars = append(vars, "SYNHA_IMAGE="+v)
	}
	if v := os.Getenv("SYNHA_E2E_SSHD_IMAGE"); v != "" {
		vars = append(vars, "SYNHA_SSHD_IMAGE="+v)
	}
	// The manual pair's Postgres (make e2e, and the migration suite's manual
	// pair). The Patroni image of the automatic suites is built from the same
	// image: make image-patroni BASE_IMAGE=$SYNHA_E2E_POSTGRES_IMAGE.
	if v := os.Getenv("SYNHA_E2E_POSTGRES_IMAGE"); v != "" {
		vars = append(vars, "POSTGRES_IMAGE="+v)
	}
	n.envVars = vars
	if err := os.WriteFile(n.envFile, []byte(strings.Join(vars, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	example, err := os.ReadFile(filepath.Join(n.e.root, "deploy/compose/config.example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := nodeConfig(example, map[string]any{
		"node_id":                    n.id,
		"listen.advertise":           n.advertised(svcAgent),
		"peer.timeout":               peerTimeout.String(),
		"synapse.container":          n.container(svcSynapse),
		"synapse.stop_timeout":       stopTimeout.String(),
		"synapse.health_interval":    "2s",
		"postgres.container":         n.container(svcPostgres),
		"postgres.advertise_address": n.advertised(svcPostgres),
		"sync.interval":              syncInterval.String(),
		"sync.advertise_address":     n.advertised(svcSSHD),
		"fencing.poll_interval":      pollInterval.String(),
		"sync.config_paths[]":        map[string]string{"example.org": serverName},
	})
	if err != nil {
		t.Fatalf("generate config for %s: %v", n, err)
	}
	if _, err := config.Parse(cfg); err != nil {
		t.Fatalf("generated config for %s does not validate: %v\n%s", n, err, cfg)
	}
	if err := os.WriteFile(filepath.Join(n.dir, "config", "config.yaml"), cfg, 0o644); err != nil {
		t.Fatal(err)
	}
}

func randomHex(t *testing.T, n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}

// nodeConfig sets values in the example configuration, keeping its layout
// and comments. Keys are dotted paths; a key ending in [] names a sequence
// whose scalar items get the replacements in the map value. A value is a
// string, an int, such a replacement map, or a *yaml.Node that replaces the
// whole value (a list of mappings, say).
func nodeConfig(example []byte, set map[string]any) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(example, &doc); err != nil {
		return nil, err
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 {
		return nil, errors.New("unexpected document")
	}
	for key, val := range set {
		seq := strings.HasSuffix(key, "[]")
		path := strings.Split(strings.TrimSuffix(key, "[]"), ".")
		cur := doc.Content[0]
		for _, p := range path {
			if cur.Kind != yaml.MappingNode {
				return nil, fmt.Errorf("%s: %s is not a mapping", key, p)
			}
			var next *yaml.Node
			for i := 0; i+1 < len(cur.Content); i += 2 {
				if cur.Content[i].Value == p {
					next = cur.Content[i+1]
				}
			}
			if next == nil {
				// Optional keys are commented out in the example: add them.
				if _, isStr := val.(string); !isStr || seq {
					return nil, fmt.Errorf("%s: no key %s in the example", key, p)
				}
				next = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
				if p == path[len(path)-1] {
					next = &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str"}
				}
				cur.Content = append(cur.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: p}, next)
			}
			cur = next
		}
		switch v := val.(type) {
		case string:
			if cur.Kind != yaml.ScalarNode {
				return nil, fmt.Errorf("%s is not a scalar", key)
			}
			cur.Value, cur.Tag, cur.Style = v, "!!str", 0
		case int:
			if cur.Kind != yaml.ScalarNode {
				return nil, fmt.Errorf("%s is not a scalar", key)
			}
			cur.Value, cur.Tag, cur.Style = strconv.Itoa(v), "!!int", 0
		case *yaml.Node:
			if cur.Kind != v.Kind {
				return nil, fmt.Errorf("%s: the example has a different kind of value", key)
			}
			*cur = *v
		case map[string]string:
			if !seq || cur.Kind != yaml.SequenceNode {
				return nil, fmt.Errorf("%s is not a sequence", key)
			}
			for _, item := range cur.Content {
				for from, to := range v {
					item.Value = strings.ReplaceAll(item.Value, from, to)
				}
			}
		default:
			return nil, fmt.Errorf("%s: unsupported value %T", key, val)
		}
	}
	var out bytes.Buffer
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// processEnv is the environment for compose and the CLI: the test's own,
// plus the node's variables (later entries win), plus on Podman the
// containers.conf that logs to files (podmanLogConf).
func (n *node) processEnv() []string {
	env := append(os.Environ(), n.envVars...)
	if n.h != nil && n.h.logConf != "" {
		env = append(env, "CONTAINERS_CONF_OVERRIDE="+n.h.logConf)
	}
	return env
}

// compose runs a compose subcommand for this node's project.
func (n *node) compose(ctx context.Context, args ...string) (cmdResult, error) {
	full := append([]string{}, n.h.compose[1:]...)
	full = append(full, "-p", n.project, "-f", filepath.Join(n.e.root, n.composeFile))
	if n.envFile != "" {
		if _, err := os.Stat(n.envFile); err == nil {
			full = append(full, "--env-file", n.envFile)
		}
	}
	full = append(full, args...)
	if len(args) > 0 && args[0] == "exec" {
		if svc, cmd := execTarget(args[1:]); svc != "" {
			noteExec(n.container(svc), "test", cmd)
		}
	}
	if len(args) > 0 && args[0] == "up" && slices.Contains(args, "--force-recreate") {
		var names []string
		for _, svc := range recreatedServices(args[1:], n.services) {
			names = append(names, n.container(svc))
		}
		n.keepLogs(ctx, "compose up --force-recreate", names...)
	}
	env := n.processEnv()
	if len(n.envVars) == 0 {
		// Teardown of a project from an earlier run: compose needs the
		// required variables to parse the file at all.
		env = append(env, "PRIVATE_ADDR=127.0.0.1", "POSTGRES_PASSWORD=x", "ENGINE_SOCKET=/dev/null",
			"CONTAINER_PREFIX="+n.prefix, "SYNHA_CONFIG_DIR="+filepath.Join(n.dir, "config"))
	}
	return run(ctx, env, n.h.compose[0], full...)
}

func (n *node) composeMust(args ...string) cmdResult {
	n.e.t.Helper()
	ctx, cancel := ctxFor(5 * time.Minute)
	defer cancel()
	r, err := n.compose(ctx, args...)
	n.e.logf("%s: %s", n, r)
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: compose %s failed: %v (exit %d)\n%s", n, strings.Join(args, " "), err, r.code, lastLines(r.output(), 15))
	}
	return r
}

// cli runs the engine CLI.
func (n *node) cli(ctx context.Context, args ...string) (cmdResult, error) {
	env := os.Environ()
	if n.h.logConf != "" {
		env = append(env, "CONTAINERS_CONF_OVERRIDE="+n.h.logConf)
	}
	if len(args) > 0 && args[0] == "exec" {
		if ct, cmd := execTarget(args[1:]); ct != "" {
			noteExec(ct, "test", cmd)
		}
	}
	if len(args) > 0 && args[0] == "rm" {
		n.keepLogs(ctx, "rm", n.ownContainers(args[1:])...)
	}
	return run(ctx, env, n.h.cli, args...)
}

// recreatedServices are the services `compose up` args (after "up") name,
// or all of them when the args name none.
func recreatedServices(args, all []string) []string {
	var out []string
	for _, a := range args {
		if !strings.HasPrefix(a, "-") {
			out = append(out, a)
		}
	}
	if len(out) == 0 {
		return all
	}
	return out
}

// ownContainers are the args (of `engine rm`) that name one of the node's
// service containers; IDs and other containers are left out.
func (n *node) ownContainers(args []string) []string {
	var out []string
	for _, a := range args {
		for _, svc := range n.services {
			if a == n.container(svc) {
				out = append(out, a)
			}
		}
	}
	return out
}

// keepLogs writes the log of each named container that exists to the log
// directory before a command removes or recreates it: the engine keeps a
// container's log only as long as the container, and captureLogs at the end
// sees only the last one (a Postgres container recreated mid-suite takes
// its walreceiver's account of the earlier scenarios with it). The copies
// are <container>.kept-<n>.log, numbered per container in the order they
// were kept. Nothing happens without a log directory.
func (n *node) keepLogs(ctx context.Context, why string, names ...string) {
	if n.e.logDir == "" || len(names) == 0 {
		return
	}
	if err := os.MkdirAll(n.e.logDir, 0o755); err != nil {
		n.e.logf("%s: keep logs: %v", n, err)
		return
	}
	for _, name := range names {
		r, err := n.cli(ctx, "logs", "-t", name)
		if err != nil || r.code != 0 {
			continue
		}
		n.e.keptMu.Lock()
		if n.e.kept == nil {
			n.e.kept = map[string]int{}
		}
		n.e.kept[name]++
		file := fmt.Sprintf("%s.kept-%d.log", name, n.e.kept[name])
		n.e.keptMu.Unlock()
		text := r.stdout + r.stderr
		if err := os.WriteFile(filepath.Join(n.e.logDir, file), []byte(text), 0o644); err != nil {
			n.e.logf("%s: keep the log of %s: %v", n, name, err)
			continue
		}
		n.e.logf("%s: kept the log of %s (%d lines) as %s before %s", n, name, strings.Count(text, "\n"), file, why)
	}
}

// setRestart changes a container's restart policy in place. It reports
// false, having changed nothing, on engines that cannot (Podman before 5.1
// has no `update --restart`); callers skip the checks that depend on it.
func (n *node) setRestart(svc, policy string) bool {
	n.e.t.Helper()
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	r, err := n.cli(ctx, "update", "--restart="+policy, n.container(svc))
	n.e.logf("%s: %s", n, r)
	if err == nil && r.code != 0 && strings.Contains(r.output(), "unknown flag") {
		n.e.logf("%s: this engine cannot change a restart policy in place; skipping the check that needs it", n)
		return false
	}
	if err != nil || r.code != 0 {
		n.e.t.Fatalf("%s: set restart policy of %s to %s: %v\n%s", n, svc, policy, err, r)
	}
	return true
}

func (n *node) cliMust(ctx context.Context, args ...string) cmdResult {
	n.e.t.Helper()
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
	}
	r, err := n.cli(ctx, args...)
	n.e.logf("%s: %s", n, r)
	if err != nil || r.code != 0 {
		if err == nil {
			// The command ran and exited non-zero: say which code and what
			// it printed ("failed: <nil>" told nothing).
			err = fmt.Errorf("exit %d: %s", r.code, truncate(strings.TrimSpace(r.output()), 400))
		}
		n.e.t.Fatalf("%s: %s %s failed: %v", n, n.h.cli, strings.Join(args, " "), err)
	}
	return r
}

// synha runs the synha CLI through the shipped wrapper, as an operator
// would, without a terminal.
func (n *node) synha(args ...string) cmdResult {
	n.e.t.Helper()
	return n.synhaLog(len(args) == 0 || args[0] != "status", args...)
}

// synhaLog is synha, writing the command and its output to the transcript
// only when log is set (polling loops do not).
func (n *node) synhaLog(log bool, args ...string) cmdResult {
	n.e.t.Helper()
	ctx, cancel := ctxFor(10 * time.Minute)
	defer cancel()
	env := append(os.Environ(), "SYNHA_CONTAINER="+n.container(svcAgent), "SYNHA_ENGINE="+n.h.cli)
	// The wrapper execs into the agent container.
	noteExec(n.container(svcAgent), "test", append([]string{"synha"}, args...))
	began := time.Now()
	r, err := run(ctx, env, filepath.Join(n.e.root, "deploy/compose/synha"), args...)
	noteSynha(n.container(svcAgent), began, time.Now())
	if err != nil {
		n.e.t.Fatalf("%s: synha %s: %v\n%s", n, strings.Join(args, " "), err, r)
	}
	if log {
		n.e.logf("%s: %s", n, r)
	}
	return r
}

// synhaOK runs a synha command that must succeed.
func (n *node) synhaOK(args ...string) cmdResult {
	n.e.t.Helper()
	r := n.synha(args...)
	if r.code != 0 {
		n.e.t.Fatalf("%s: synha %s failed:\n%s", n, strings.Join(args, " "), r)
	}
	return r
}

// synhaReachOK runs a command that needs the peer and tolerates the peer
// being unreachable for a while: right after a link is restored or a
// container restarted, connections between containers can fail for some
// seconds, and the command then refuses without changing anything. Any
// other failure is fatal at once.
func (n *node) synhaReachOK(args ...string) cmdResult {
	n.e.t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		r := n.synha(args...)
		if r.code == 0 {
			return r
		}
		out := r.output()
		unchanged := strings.Contains(out, "nothing was changed") || strings.Contains(out, "keeps running here")
		unreachable := unchanged && (strings.Contains(out, "cannot reach") || strings.Contains(out, "unreachable"))
		if !unreachable || time.Now().After(deadline) {
			n.e.t.Fatalf("%s: synha %s failed:\n%s", n, strings.Join(args, " "), r)
		}
		n.e.logf("%s: the peer is not reachable yet; trying %s again", n, args[0])
		time.Sleep(3 * time.Second)
	}
}

// status asks the agent for `synha status --json`.
func (n *node) status() (agent.StatusReport, cmdResult, error) {
	n.e.t.Helper()
	r := n.synha("status", "--json")
	var rep agent.StatusReport
	if r.code == 2 || r.code < 0 {
		return rep, r, fmt.Errorf("status: %s", r.output())
	}
	if err := json.Unmarshal([]byte(r.stdout), &rep); err != nil {
		return rep, r, fmt.Errorf("parse status: %w\n%s", err, r)
	}
	return rep, r, nil
}

func (n *node) mustStatus() agent.StatusReport {
	n.e.t.Helper()
	rep, r, err := n.status()
	if err != nil {
		n.e.t.Fatalf("%s: %v\n%s", n, err, r)
	}
	return rep
}

// exec runs a command in one of the node's containers through the engine
// API.
func (n *node) exec(ctx context.Context, svc string, cmd ...string) (engine.Result, error) {
	ct, err := n.h.eng.Find(ctx, engine.Ref{Name: n.container(svc)})
	if err != nil {
		return engine.Result{}, err
	}
	if !ct.Running {
		return engine.Result{}, fmt.Errorf("%s is not running", ct.Name)
	}
	noteExec(ct.Name, "test", cmd)
	return n.h.eng.Exec(ctx, ct.ID, engine.ExecOptions{Cmd: cmd})
}

func (n *node) execMust(svc string, cmd ...string) string {
	n.e.t.Helper()
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	res, err := n.exec(ctx, svc, cmd...)
	if err == nil {
		err = res.Err()
	}
	if err != nil {
		n.e.t.Fatalf("%s: exec %s %v: %v", n, svc, cmd, err)
	}
	return res.Stdout
}

// sql runs a query in the node's Synapse database (a replica answers read
// queries) and returns psql's unaligned output.
func (n *node) sql(query string) (string, error) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcPostgres, "psql", "-X", "-q", "-At", "-U", "synapse", "-d", "synapse", "-c", query)
	if err != nil {
		return "", err
	}
	if err := res.Err(); err != nil {
		return "", err
	}
	return strings.TrimSpace(res.Stdout), nil
}

// inspect returns the container's state.
func (n *node) inspect(svc string) (engine.Container, error) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	return n.h.eng.Find(ctx, engine.Ref{Name: n.container(svc)})
}

func (n *node) running(svc string) bool {
	ct, err := n.inspect(svc)
	return err == nil && ct.Running
}

// leaderEndpoint fetches the node's unauthenticated /leader endpoint
// through its published port.
func (n *node) leaderEndpoint() (int, string, error) {
	c := &http.Client{Timeout: 5 * time.Second}
	resp, err := c.Get(n.leaderURL())
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, resp.Header.Get("X-Synha-Epoch"), nil
}

// --- bring-up -------------------------------------------------------------------

// The database block from deploy/compose/README.md, step 4, verbatim.
const readmeDatabaseScript = `
sed -i "/^database:/,/^[^ ]/{/^database:/d;/^ /d}" /data/homeserver.yaml
cat >> /data/homeserver.yaml <<EOF

database:
  name: psycopg2
  args:
    user: synapse
    password: $POSTGRES_PASSWORD
    database: synapse
    host: postgres
    cp_min: 5
    cp_max: 10
EOF`

// createFirstNode follows deploy/compose/README.md for the node that
// becomes the first leader: generate Synapse's configuration, point it at
// Postgres, create Synapse without starting it, start the rest.
func (n *node) createFirstNode() {
	n.prepare()
	n.composeMust("run", "--rm", "-e", "SYNAPSE_SERVER_NAME="+serverName, "-e", "SYNAPSE_REPORT_STATS=no", svcSynapse, "generate")
	n.composeMust("run", "--rm", "--entrypoint", "sh", svcSynapse, "-c", readmeDatabaseScript)
	n.composeMust("up", "--no-start", svcSynapse)
	n.composeMust("up", "-d", svcPostgres, svcAgent, svcSSHD)
	n.attachLink(svcPostgres, svcAgent, svcSSHD)
	n.waitPostgresReady()
	n.waitAgent()
}

// createStandbyNode follows the README for the second node: empty volumes,
// Synapse and Postgres created but not started (join fills the database),
// the agent and the sidecar running.
func (n *node) createStandbyNode() {
	n.prepare()
	n.composeMust("up", "--no-start", svcSynapse, svcPostgres)
	n.composeMust("up", "-d", svcAgent, svcSSHD)
	n.attachLink(svcPostgres, svcAgent, svcSSHD)
	n.waitAgent()
}

// attachLink connects containers to the private link network.
func (n *node) attachLink(svcs ...string) {
	if n.e.topology != "link" {
		return
	}
	for _, s := range svcs {
		n.cliMust(context.Background(), "network", "connect", linkName, n.container(s))
	}
}

// detachLink cuts containers off the private link network.
func (n *node) detachLink(svcs ...string) {
	for _, s := range svcs {
		n.disconnectLink(s)
	}
}

// rootlessReloadError is what rootless Podman prints when a network
// disconnect took effect but its port forwarder could not be told: CI run
// 51507807334 (podman, pg 15, LeaderIsolated) got exit 125 on the second of
// four disconnects in a row, 120 ms after the first.
const rootlessReloadError = "could not reload rootless port mappings"

// disconnectLink takes the service's container off the link network. A
// disconnect that fails with rootlessReloadError, and only that one, is tried
// again up to 3 times in all; every attempt that ends in exit 0 or in that
// error is followed by an inspect, and the call returns only when the
// container is no longer on the network. Any other failure, or a container
// still on the network after the third attempt, fails the test.
func (n *node) disconnectLink(svc string) {
	t := n.e.t
	t.Helper()
	ct := n.container(svc)
	const attempts = 3
	var last string
	for i := 1; i <= attempts; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		r, err := n.cli(ctx, "network", "disconnect", linkName, ct)
		cancel()
		n.e.logf("%s: %s", n, r)
		switch {
		case err != nil:
			t.Fatalf("%s: %s network disconnect %s %s failed: %v", n, n.h.cli, linkName, ct, err)
		case r.code != 0 && !strings.Contains(r.output(), rootlessReloadError):
			t.Fatalf("%s: %s network disconnect %s %s failed: exit %d: %s", n, n.h.cli, linkName, ct, r.code,
				truncate(strings.TrimSpace(r.output()), 400))
		}
		ictx, icancel := context.WithTimeout(context.Background(), time.Minute)
		ir, ierr := n.cli(ictx, "inspect", "--format", "{{json .NetworkSettings.Networks}}", ct)
		icancel()
		if ierr != nil || ir.code != 0 {
			t.Fatalf("%s: inspect %s after the disconnect failed: %v %s", n, ct, ierr, ir)
		}
		if !strings.Contains(ir.stdout, `"`+linkName+`"`) {
			if r.code != 0 {
				n.e.logf("%s: the disconnect of %s from %s ended in %q but the container is off the network (attempt %d of %d)",
					n, ct, linkName, rootlessReloadError, i, attempts)
			}
			return
		}
		last = strings.TrimSpace(r.output())
		time.Sleep(time.Second)
	}
	t.Fatalf("%s: %s is still on %s after %d disconnects; the last said: %s", n, ct, linkName, attempts, truncate(last, 400))
}

func (n *node) waitPostgresReady() {
	n.e.waitFor(3*time.Minute, n.id+": Postgres accepts TCP connections", func() (bool, string) {
		// Only the final server listens on TCP; the entrypoint's temporary
		// initialisation server does not.
		ctx, cancel := ctxFor(10 * time.Second)
		defer cancel()
		res, err := n.exec(ctx, svcPostgres, "pg_isready", "-h", "127.0.0.1", "-U", "synapse")
		if err != nil {
			return false, err.Error()
		}
		return res.ExitCode == 0, res.Stdout + res.Stderr
	})
}

func (n *node) waitAgent() {
	n.e.waitFor(2*time.Minute, n.id+": agent answers", func() (bool, string) {
		_, r, err := n.status()
		if err != nil {
			return false, r.output()
		}
		return true, ""
	})
}

// --- waiting --------------------------------------------------------------------

// waitFor polls cond until it holds or the timeout passes. detail is shown
// on timeout.
func (e *env) waitFor(timeout time.Duration, what string, cond func() (bool, string)) {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	every := e.pollEvery
	if every == 0 {
		every = 500 * time.Millisecond
	}
	var detail string
	for {
		if e.beforePoll != nil {
			t0 := time.Now()
			e.beforePoll()
			deadline = deadline.Add(time.Since(t0))
		}
		var ok bool
		ok, detail = cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out after %v waiting for %s; last: %s", timeout, what, detail)
		}
		time.Sleep(every)
	}
}

// waitStatus polls a node's status until cond holds.
func (n *node) waitStatus(timeout time.Duration, what string, cond func(agent.StatusReport) (bool, string)) agent.StatusReport {
	n.e.t.Helper()
	var last agent.StatusReport
	n.e.waitFor(timeout, n.id+": "+what, func() (bool, string) {
		rep, r, err := n.status()
		if err != nil {
			return false, r.String()
		}
		last = rep
		ok, why := cond(rep)
		if !ok {
			b, _ := json.Marshal(rep)
			return false, why + "; status: " + string(b)
		}
		return true, ""
	})
	return last
}

// waitLeader waits until the node is a healthy leader at the epoch.
func (n *node) waitLeader(epoch uint64) agent.StatusReport {
	n.e.t.Helper()
	return n.waitStatus(4*time.Minute, fmt.Sprintf("healthy leader at epoch %d", epoch), func(r agent.StatusReport) (bool, string) {
		switch {
		case r.Node.Role != "leader" || r.Node.Epoch != epoch:
			return false, fmt.Sprintf("%s at epoch %d", r.Node.Role, r.Node.Epoch)
		case !r.Healthy:
			return false, "unhealthy: " + strings.Join(r.Problems, "; ")
		case !r.Node.Synapse.Running || !r.Node.Synapse.Healthy:
			return false, "Synapse not healthy"
		}
		return true, ""
	})
}

// waitStandby waits until the node is a healthy, streaming standby at the
// epoch.
func (n *node) waitStandby(epoch uint64) agent.StatusReport {
	n.e.t.Helper()
	return n.waitStatus(4*time.Minute, fmt.Sprintf("streaming standby at epoch %d", epoch), func(r agent.StatusReport) (bool, string) {
		switch {
		case r.Node.Role != "standby" || r.Node.Epoch != epoch:
			return false, fmt.Sprintf("%s at epoch %d", r.Node.Role, r.Node.Epoch)
		case !r.Node.Postgres.InRecovery || !r.Node.Postgres.Streaming:
			return false, "not a streaming replica"
		case r.Node.Synapse.Running:
			return false, "Synapse running on a standby"
		case !r.Healthy:
			return false, "unhealthy: " + strings.Join(r.Problems, "; ")
		}
		return true, ""
	})
}

// --- teardown -------------------------------------------------------------------

// finish captures logs when the test failed (or always, with a log
// directory), checks the invariants one last time, and removes everything.
func (e *env) finish() {
	t := e.t
	if e.mon != nil {
		e.mon.stop()
		if t.Failed() {
			t.Logf("invariant timeline:\n%s", e.mon.render())
		}
	}
	if t.Failed() || e.logDir != "" {
		e.captureLogs()
	}
	e.teardown(true)
}

func (e *env) captureLogs() {
	t := e.t
	if e.logDir != "" {
		if err := os.MkdirAll(e.logDir, 0o755); err != nil {
			t.Logf("create log dir: %v", err)
		}
	}
	for _, n := range e.nodes() {
		for _, svc := range n.services {
			ctx, cancel := ctxFor(30 * time.Second)
			r, err := n.cli(ctx, "logs", "-t", n.container(svc))
			cancel()
			if err != nil || r.code != 0 {
				continue
			}
			text := r.stdout + r.stderr
			if e.logDir != "" {
				_ = os.WriteFile(filepath.Join(e.logDir, n.container(svc)+".log"), []byte(text), 0o644)
			}
			if t.Failed() {
				t.Logf("===== %s (last 150 lines) =====\n%s", n.container(svc), lastLines(text, 150))
			}
		}
	}
	if e.logDir != "" {
		e.transcriptMu.Lock()
		_ = os.WriteFile(filepath.Join(e.logDir, "transcript.log"), e.transcript.Bytes(), 0o644)
		e.transcriptMu.Unlock()
		if e.mon != nil {
			_ = os.WriteFile(filepath.Join(e.logDir, "timeline.log"), []byte(e.mon.render()), 0o644)
		}
	}
}

func lastLines(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// teardown removes every container, volume and network of the run. With
// verify set it reports anything it could not remove.
func (e *env) teardown(verify bool) {
	t := e.t
	ctx, cancel := ctxFor(5 * time.Minute)
	defer cancel()
	for _, n := range e.nodes() {
		// Agents may have left one-shot helpers behind (the agent was
		// killed while one ran); they hold the Postgres volumes.
		n.removeOneShots(ctx)
		// Config files written by the agents belong to the container's
		// root, which is not this user on rootful engines.
		if _, err := os.Stat(filepath.Join(n.dir, "config")); err == nil {
			r, err := n.cli(ctx, "run", "--rm", "--security-opt", "label=disable", "-v", n.dir+":/x", helperImage,
				"sh", "-c", "rm -rf /x/config")
			if err != nil || r.code != 0 {
				t.Logf("%s: clean config dir: %v %s", n, err, r)
			}
		}
		if r, err := n.compose(ctx, "down", "-v", "-t", "5", "--remove-orphans"); err != nil || r.code != 0 {
			t.Logf("%s: compose down: %v\n%s", n, err, r)
		}
	}
	for _, h := range e.engines {
		e.removeByPrefix(ctx, h)
	}
	e.unsealNetworks()
	if !verify {
		return
	}
	for _, h := range e.engines {
		if left := e.leftovers(ctx, h); left != "" {
			t.Errorf("left behind on %s: %s", h.cli, left)
		}
	}
}

// removeOneShots removes synha one-shot containers that mount this node's
// Postgres volumes.
func (n *node) removeOneShots(ctx context.Context) {
	r, err := n.cli(ctx, "ps", "-a", "-q", "--filter", "label=synha.oneshot=true")
	if err != nil || r.code != 0 {
		return
	}
	pg, _ := n.cli(ctx, "inspect", "--format", "{{.Id}}", n.container(svcPostgres))
	pgID := strings.TrimSpace(pg.stdout)
	for _, id := range strings.Fields(r.stdout) {
		vf, err := n.cli(ctx, "inspect", "--format", "{{json .HostConfig.VolumesFrom}}", id)
		if err != nil || vf.code != 0 {
			continue
		}
		out := vf.stdout
		if strings.Contains(out, n.container(svcPostgres)) || (len(pgID) >= 12 && strings.Contains(out, pgID[:12])) {
			_, _ = n.cli(ctx, "rm", "-f", "-v", id)
		}
	}
}

func (e *env) removeByPrefix(ctx context.Context, h *engineHandle) {
	c := func(args ...string) cmdResult {
		r, _ := run(ctx, os.Environ(), h.cli, args...)
		return r
	}
	for _, id := range strings.Fields(c("ps", "-a", "-q", "--filter", "name="+runPrefix).stdout) {
		c("rm", "-f", "-v", id)
	}
	for _, v := range strings.Fields(c("volume", "ls", "-q", "--filter", "name="+runPrefix).stdout) {
		c("volume", "rm", "-f", v)
	}
	for _, nw := range strings.Fields(c("network", "ls", "-q", "--filter", "name="+runPrefix).stdout) {
		c("network", "rm", "-f", nw)
	}
}

func (e *env) leftovers(ctx context.Context, h *engineHandle) string {
	var out []string
	for _, kind := range [][]string{
		{"ps", "-a", "--format", "{{.Names}}", "--filter", "name=" + runPrefix},
		{"volume", "ls", "--format", "{{.Name}}", "--filter", "name=" + runPrefix},
		{"network", "ls", "--format", "{{.Name}}", "--filter", "name=" + runPrefix},
	} {
		r, err := run(ctx, os.Environ(), h.cli, kind...)
		if err != nil {
			continue
		}
		for _, name := range strings.Fields(r.stdout) {
			out = append(out, kind[0]+":"+name)
		}
	}
	return strings.Join(out, ", ")
}

// --- small helpers ----------------------------------------------------------------

var tokenRE = regexp.MustCompile(`Cluster token \(keep it secret\): (\S+)`)

func parseToken(out string) string {
	m := tokenRE.FindStringSubmatch(out)
	if m == nil {
		return ""
	}
	return m[1]
}

// fileDigests returns sha256 sums of files in the node's Synapse volume, as
// the agent container (which mounts it at /data) sees them.
func (n *node) fileDigests(paths ...string) map[string]string {
	out := n.execMust(svcAgent, append([]string{"sha256sum"}, paths...)...)
	sums := map[string]string{}
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) == 2 {
			sums[f[1]] = f[0]
		}
	}
	return sums
}

func containsAll(s string, subs ...string) bool {
	return !slices.ContainsFunc(subs, func(sub string) bool { return !strings.Contains(s, sub) })
}

// wantKind is the engine kind a SYNHA_TEST_ENGINE value names, "" for any.
func wantKind(want string) string {
	if want == "auto" {
		return ""
	}
	return want
}
