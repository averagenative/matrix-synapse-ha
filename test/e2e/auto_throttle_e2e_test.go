//go:build e2e

package e2e

// Three scenarios of the degraded suite (auto_degraded_e2e_test.go) for a
// slow disk and a hung container engine on the serving leader, and the I/O
// throttle two of them put on the suite's own containers:
//
//   - SlowDiskOnLeader: the leader's etcd, Postgres and agent containers
//     write slowly for two minutes (D37's disk look, D41's state writer,
//     D39's lease watcher).
//   - EngineStallWithPatroniFrozen: the leader's container engine hangs and
//     its Patroni is frozen together, D39's known limit; recorded, and safe
//     for Synapse.
//   - AgentDiskStallWithPatroniFrozen: the leader's agent cannot write its
//     state file and its Patroni is frozen (D41: the kill does not wait for
//     the state file).
//
// The throttle is a line in the io.max file of a container's cgroup (cgroup
// v2), for the whole disk under the container storage. It is written
// directly, not with `podman update`, so that it is not part of the
// container's configuration: it ends with the container, a container
// restarted meanwhile runs unthrottled, and a run that is killed leaves
// nothing once its containers are removed. Only the suite's containers are
// throttled, by exact name. Each scenario lifts its throttle in a deferred
// call, so also after a failure; the suite lifts any that is left at its
// end and then checks that no cgroup on the host has a limit in io.max that
// was not there when the suite began, and that no container of the suite has
// an I/O limit in its configuration.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
)

// cgroupRoot is where cgroup v2 is mounted.
const cgroupRoot = "/sys/fs/cgroup"

// liftLimits is what io.max takes to remove every limit for a device.
const liftLimits = "rbps=max wbps=max riops=max wiops=max"

// ioThrottle is a write limit on some of the suite's containers.
type ioThrottle struct {
	label  string
	dev    string // MAJ:MIN of the whole disk
	limits string // as io.max takes them, e.g. "wiops=2 wbps=1048576"
	dirs   map[string]string
	order  []string // container names, in the order throttled
	lifted bool
}

type throttleTarget struct {
	n   *node
	svc string
}

func readIOMax(dir string) string {
	b, err := os.ReadFile(filepath.Join(dir, "io.max"))
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

func writeIOMax(dir, line string) error {
	f, err := os.OpenFile(filepath.Join(dir, "io.max"), os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, werr := f.WriteString(line)
	cerr := f.Close()
	return errors.Join(werr, cerr)
}

// ioMaxLine is io.max's line for dev, or "".
func ioMaxLine(content, dev string) string {
	for _, l := range strings.Split(content, "\n") {
		if strings.HasPrefix(l, dev+" ") {
			return l
		}
	}
	return ""
}

// scanIOMax returns every cgroup on the host whose io.max holds a limit.
func scanIOMax() map[string]string {
	out := map[string]string{}
	_ = filepath.WalkDir(cgroupRoot, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			// A directory that cannot be read: its io.max was read on the
			// first call, if it could be; skip what is below it.
			return fs.SkipDir
		}
		if !d.IsDir() {
			return nil
		}
		if v := readIOMax(p); v != "" {
			out[p] = v
		}
		return nil
	})
	return out
}

// throttleDevice is MAJ:MIN of the whole disk under the container storage
// (io.max takes whole disks only), or SYNHA_E2E_THROTTLE_DEVICE.
func (c *autoCluster) throttleDevice() (string, error) {
	if d := os.Getenv("SYNHA_E2E_THROTTLE_DEVICE"); d != "" {
		return d, nil
	}
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := c.a.cli(ctx, "info", "--format", "{{.Store.GraphRoot}}")
	root := strings.TrimSpace(r.stdout)
	if err == nil && (r.code != 0 || root == "") {
		err = fmt.Errorf("exit %d: %s", r.code, r.output())
	}
	if err != nil {
		return "", fmt.Errorf("the container storage: %w", err)
	}
	out, err := exec.CommandContext(ctx, "findmnt", "-no", "SOURCE", "-T", root).Output()
	if err != nil {
		return "", fmt.Errorf("findmnt %s: %w", root, err)
	}
	src := strings.TrimSpace(string(out))
	if i := strings.IndexByte(src, '['); i >= 0 {
		src = src[:i]
	}
	out, _ = exec.CommandContext(ctx, "lsblk", "-ndo", "PKNAME", src).Output()
	disk := strings.TrimSpace(string(out))
	if disk == "" {
		out, err = exec.CommandContext(ctx, "lsblk", "-ndo", "NAME", src).Output()
		disk = strings.TrimSpace(string(out))
		if err == nil && disk == "" {
			err = errors.New("no disk name")
		}
		if err != nil {
			return "", fmt.Errorf("lsblk %s: %w", src, err)
		}
	}
	b, err := os.ReadFile("/sys/block/" + disk + "/dev")
	if err != nil {
		return "", fmt.Errorf("%s (under %s) is not a whole disk: %w", disk, src, err)
	}
	return strings.TrimSpace(string(b)), nil
}

// cgroupDir is the host directory of a running container's cgroup.
func (n *node) cgroupDir(svc string) (string, error) {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "inspect", "--format", "{{.State.CgroupPath}}", n.container(svc))
	p := strings.TrimSpace(r.stdout)
	if err == nil && (r.code != 0 || p == "") {
		err = fmt.Errorf("exit %d: %s", r.code, r.output())
	}
	if err != nil {
		return "", fmt.Errorf("%s: the cgroup of %s: %w", n, n.container(svc), err)
	}
	return filepath.Join(cgroupRoot, p), nil
}

// canThrottle skips the scenario unless the suite can write the io.max of
// its containers' cgroups (rootless Podman with the io controller delegated).
func (c *autoCluster) canThrottle(scenario string) bool {
	if !c.needPodman(scenario) {
		return false
	}
	why := ""
	if _, err := c.throttleDevice(); err != nil {
		why = "the disk under the container storage is not known: " + err.Error()
	} else if dir, err := c.leader.cgroupDir(svcAgent); err != nil {
		why = err.Error()
	} else if b, _ := os.ReadFile(filepath.Join(filepath.Dir(dir), "cgroup.subtree_control")); !slices.Contains(strings.Fields(string(b)), "io") {
		why = "the io controller is not delegated to the containers' cgroups"
	} else if f, err := os.OpenFile(filepath.Join(dir, "io.max"), os.O_WRONLY, 0); err != nil {
		why = "the containers' io.max is not writable: " + err.Error()
	} else {
		_ = f.Close()
	}
	if why == "" {
		return true
	}
	c.reportf("%s: skipped, it needs a write throttle on the suite's containers: %s", scenario, why)
	c.t().Skip(why)
	return false
}

// throttle limits the writes of the given containers to the disk under the
// container storage. The caller defers lift; the suite lifts it too.
func (c *autoCluster) throttle(label, limits string, targets ...throttleTarget) *ioThrottle {
	t := c.t()
	dev, err := c.throttleDevice()
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	th := &ioThrottle{label: label, dev: dev, limits: limits, dirs: map[string]string{}}
	c.throttles = append(c.throttles, th)
	fail := func(format string, args ...any) {
		th.lift(c)
		t.Fatalf(format, args...)
	}
	for _, tg := range targets {
		name := tg.n.container(tg.svc)
		if !strings.HasPrefix(name, runPrefix+"-") {
			fail("%s: %s is not a container of the suite (%s-*); nothing else is throttled", label, name, runPrefix)
		}
		dir, err := tg.n.cgroupDir(tg.svc)
		if err != nil {
			fail("%s: %v", label, err)
		}
		if !strings.Contains(filepath.Base(dir), "libpod") || !strings.HasPrefix(dir, cgroupRoot+"/") {
			fail("%s: %s's cgroup %s is not a container scope; nothing is throttled outside the suite's containers", label, name, dir)
		}
		th.dirs[name] = dir
		th.order = append(th.order, name)
		if err := writeIOMax(dir, dev+" "+limits); err != nil {
			fail("%s: throttle %s: %v", label, name, err)
		}
		got := strings.Fields(ioMaxLine(readIOMax(dir), dev))
		for _, kv := range strings.Fields(limits) {
			if !slices.Contains(got, kv) {
				fail("%s: %s's io.max reads %q after %q was written", label, name, strings.Join(got, " "), limits)
			}
		}
	}
	c.e.mon.note("%s: write throttle %s on %s for %s", label, limits, dev, strings.Join(th.order, " "))
	c.reportf("%s: write throttle %q on device %s for %s", label, limits, dev, strings.Join(th.order, ", "))
	return th
}

// lift removes the throttle; a second call does nothing.
func (th *ioThrottle) lift(c *autoCluster) {
	if th.lifted {
		return
	}
	th.lifted = true
	var notes []string
	for _, name := range th.order {
		dir := th.dirs[name]
		if _, err := os.Stat(dir); err != nil {
			notes = append(notes, name+": its cgroup is gone (the container stopped)")
			continue
		}
		if ioMaxLine(readIOMax(dir), th.dev) == "" {
			notes = append(notes, name+": no limit was left to lift (the container was restarted meanwhile, in a new cgroup)")
		}
		if err := writeIOMax(dir, th.dev+" "+liftLimits); err != nil && !errors.Is(err, fs.ErrNotExist) {
			c.t().Errorf("%s: lift the throttle on %s: %v", th.label, name, err)
			continue
		}
		if l := ioMaxLine(readIOMax(dir), th.dev); l != "" {
			c.t().Errorf("%s: THROTTLE LEFT: %s's io.max still reads %q after the lift", th.label, name, l)
		}
	}
	c.e.mon.note("%s: write throttle lifted", th.label)
	c.reportf("%s: write throttle lifted from %s%s", th.label, strings.Join(th.order, ", "), listOrNone(notes))
}

// liftThrottles lifts every throttle of the run that is still on.
func (c *autoCluster) liftThrottles() {
	for _, th := range c.throttles {
		th.lift(c)
	}
}

// assertNoThrottle fails the test if any cgroup on the host has a limit in
// io.max that it did not have when the suite began, or any container of the
// suite has an I/O limit in its configuration.
func (c *autoCluster) assertNoThrottle(label string) {
	t := c.t()
	var left, before []string
	for p, v := range scanIOMax() {
		if c.ioBaseline != nil && c.ioBaseline[p] == v {
			before = append(before, p+": "+v)
			continue
		}
		left = append(left, "cgroup "+p+": "+v)
	}
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	checked := 0
	r, err := c.a.cli(ctx, "ps", "-a", "--filter", "name=synha-e2e", "--format", "{{.Names}}")
	if err != nil || r.code != 0 {
		t.Errorf("%s: list the suite's containers: %v %s", label, err, r.output())
	} else if names := strings.Fields(r.stdout); len(names) > 0 {
		ir, err := c.a.cli(ctx, append([]string{"inspect", "--type", "container"}, names...)...)
		var cs []struct {
			Name       string
			HostConfig struct {
				BlkioDeviceReadBps, BlkioDeviceWriteBps, BlkioDeviceReadIOps, BlkioDeviceWriteIOps []json.RawMessage
			}
		}
		if err != nil || ir.code != 0 {
			t.Errorf("%s: inspect the suite's containers: %v %s", label, err, truncate(ir.output(), 500))
		} else if err := json.Unmarshal([]byte(ir.stdout), &cs); err != nil {
			t.Errorf("%s: parse the inspection of the suite's containers: %v", label, err)
		}
		for _, ct := range cs {
			checked++
			h := ct.HostConfig
			if k := len(h.BlkioDeviceReadBps) + len(h.BlkioDeviceWriteBps) + len(h.BlkioDeviceReadIOps) + len(h.BlkioDeviceWriteIOps); k > 0 {
				left = append(left, fmt.Sprintf("container %s: %d I/O limits in its configuration", ct.Name, k))
			}
		}
	}
	sort.Strings(left)
	sort.Strings(before)
	if len(left) > 0 {
		t.Errorf("%s: THROTTLE LEFT:\n    %s", label, strings.Join(left, "\n    "))
		return
	}
	c.reportf("%s: no I/O limit left: no cgroup's io.max has one that it did not have when the suite began (%d had one then%s), "+
		"and none of the %d synha-e2e containers has one in its configuration", label, len(before), listOrNone(before), checked)
}

// --- helpers of the three scenarios ------------------------------------------------------

// lookEvery makes the env's waits look every d until restore is called:
// most looks here are execs, which Podman's conmon keeps for five minutes.
func (e *env) lookEvery(d time.Duration) (restore func()) {
	prev := e.pollEvery
	e.pollEvery = d
	return func() { e.pollEvery = prev }
}

// warningOf is the message of n's status warning with the key, or "".
func warningOf(r agent.StatusReport, key string) string {
	for _, w := range r.Warnings {
		if w.Key == key {
			return w.Message
		}
	}
	return ""
}

// warningKeys lists the keys of a status's warnings.
func warningKeys(r agent.StatusReport) []string {
	var ks []string
	for _, w := range r.Warnings {
		ks = append(ks, w.Key)
	}
	return ks
}

// watcherStop tells whether n's Synapse last exited with 78 and its lease
// watcher's line since t (D39).
func (c *autoCluster) watcherStop(n *node, t time.Time) (code string, watcher bool, logs string) {
	ctx, cancel := ctxFor(30 * time.Second)
	r, _ := n.cli(ctx, "inspect", "--format", "{{.State.ExitCode}}", n.container(svcSynapse))
	cancel()
	logs = c.containerLogs(n, svcSynapse, t)
	watcher = strings.Contains(logs, "the serving lease ended") || strings.Contains(logs, "synha withdrew the serving lease")
	return strings.TrimSpace(r.stdout), watcher, logs
}

// contPatroni sends SIGCONT to processes signalPatroni stopped, as far as
// they still exist.
func (n *node) contPatroni(pids []string) {
	if len(pids) == 0 {
		return
	}
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, append([]string{"unshare", "kill", "-CONT"}, pids...)...)
	n.e.logf("%s: SIGCONT to Patroni (host PIDs %s): %v %s", n, strings.Join(pids, " "), err, r.output())
}

// sendLatency is the median and the longest time the workload took for the
// messages it had acknowledged among those sent in [from, to).
func (c *autoCluster) sendLatency(from, to time.Time) (median, longest time.Duration, n int) {
	var ds []time.Duration
	for _, s := range c.wl.snapshot() {
		if s.acked && !s.start.Before(from) && s.start.Before(to) {
			ds = append(ds, s.end.Sub(s.start))
		}
	}
	if len(ds) == 0 {
		return 0, 0, 0
	}
	slices.Sort(ds)
	return ds[len(ds)/2], ds[len(ds)-1], len(ds)
}

// waitWarningGone waits until n's status has no warning with the key.
func (c *autoCluster) waitWarningGone(n *node, timeout time.Duration, key string) {
	n.waitStatus(timeout, "the warning "+key+" gone", func(r agent.StatusReport) (bool, string) {
		if m := warningOf(r, key); m != "" {
			return false, truncate(m, 200)
		}
		return true, ""
	})
}

// --- SlowDiskOnLeader -------------------------------------------------------------------

// slowDiskLimits are two write operations and 1 MiB a second on the whole
// disk, for each throttled container: a Postgres commit or an etcd WAL
// fdatasync takes about half a second to a few seconds.
const slowDiskLimits = "wiops=2 wbps=1048576"

const slowDiskFor = 2 * time.Minute

// slowDiskStatusBound is how long the slow leader's agent may take to answer
// its API: it answers from memory, and since D41 nothing it answers from
// waits for the state file.
const slowDiskStatusBound = 15 * time.Second

// throttleSampleTimeout bounds one sample of a throttle scenario (the
// agent's API and `synha status` through the engine, asked together), so
// that the throttle ends on time whatever the samples take: the slow disk
// slows the one container engine of the host, and an exec through it took
// up to 32 s in run d43-deg.
const throttleSampleTimeout = 20 * time.Second

// agentState asks n's agent for its state over its published API port: the
// peer API's GET /v1/state with the cluster token, what the other node's
// agent asks, without the container engine. The agent answers it from
// memory (its role, epoch, Synapse, Postgres and data volume as last seen,
// its warnings).
func (n *node) agentState(token string, timeout time.Duration) (api.NodeState, error) {
	pc := api.NewPeerClient(net.JoinHostPort(n.privateAddr, strconv.Itoa(n.portAPI)), token, timeout)
	ctx, cancel := ctxFor(timeout)
	defer cancel()
	return pc.State(ctx)
}

// statusSample is one look at a node during a throttle: its agent's API
// (bounded), and `synha status` through the engine (recorded only).
type statusSample struct {
	at time.Time
	// The agent's API.
	took  time.Duration
	state api.NodeState
	err   string
	// `synha status --json` through the container engine.
	execTook time.Duration
	report   agent.StatusReport
	execErr  string
}

// sampleCap is the longest a sample waits for either answer. Each is asked
// within throttleSampleTimeout; the second more lets a timeout end it. A
// command killed at its timeout can still take long to return (in run
// d43-abc2 one returned after 1m14s: a process in uninterruptible I/O dies
// only when the I/O ends), so what has not returned by then is abandoned:
// it returns into a buffered channel nobody reads.
const sampleCap = throttleSampleTimeout + time.Second

// sample asks both at once and returns within sampleCap.
func (n *node) sample(token string) statusSample {
	return sampleWithin(sampleCap,
		func() (api.NodeState, error) { return n.agentState(token, throttleSampleTimeout) },
		func() (agent.StatusReport, error) {
			r, _, err := n.statusWithin(throttleSampleTimeout)
			return r, err
		})
}

// sampleWithin asks askAPI and askExec at once and returns within limitAfter;
// a call that has not returned by then is abandoned.
func sampleWithin(limitAfter time.Duration, askAPI func() (api.NodeState, error), askExec func() (agent.StatusReport, error)) statusSample {
	s := statusSample{at: time.Now()}
	type apiAnswer struct {
		took time.Duration
		st   api.NodeState
		err  error
	}
	type execAnswer struct {
		took time.Duration
		r    agent.StatusReport
		err  error
	}
	ac, ec := make(chan apiAnswer, 1), make(chan execAnswer, 1)
	go func() {
		st, err := askAPI()
		ac <- apiAnswer{time.Since(s.at), st, err}
	}()
	go func() {
		r, err := askExec()
		ec <- execAnswer{time.Since(s.at), r, err}
	}()
	limit := time.NewTimer(limitAfter)
	defer limit.Stop()
	for gotAPI, gotExec := false, false; !gotAPI || !gotExec; {
		select {
		case a := <-ac:
			gotAPI, s.took, s.state = true, a.took, a.st
			if a.err != nil {
				s.err = truncate(a.err.Error(), 200)
			}
		case e := <-ec:
			gotExec, s.execTook, s.report = true, e.took, e.r
			if e.err != nil {
				s.execErr = truncate(e.err.Error(), 200)
			}
		case <-limit.C:
			abandoned := fmt.Sprintf("abandoned at %v, still running", limitAfter)
			if !gotAPI {
				s.took, s.err = time.Since(s.at), abandoned
			}
			if !gotExec {
				s.execTook, s.execErr = time.Since(s.at), abandoned
			}
			return s
		}
	}
	return s
}

// sampleLines describes the samples, one line each, with the warning texts:
// from the agent's API (messages without keys) those that appeared since the
// last sample it answered, and how many went; from `synha status` the texts
// of auto.fence, auto.lease and auto.state whenever they changed since the
// last answer.
func sampleLines(t0 time.Time, samples []statusSample) []string {
	prevAPI := map[string]bool{}
	prevKeyed := map[string]string{}
	var lines []string
	for _, s := range samples {
		l := s.String(t0)
		if s.err == "" {
			cur := map[string]bool{}
			var added []string
			for _, m := range s.state.Warnings {
				cur[m] = true
				if !prevAPI[m] {
					added = append(added, truncate(m, 300))
				}
			}
			gone := 0
			for m := range prevAPI {
				if !cur[m] {
					gone++
				}
			}
			if len(added) > 0 || gone > 0 {
				l += fmt.Sprintf("\n        API warnings new: %s; gone: %d", orNone(strings.Join(added, " || ")), gone)
			}
			prevAPI = cur
		}
		if s.execErr == "" {
			for _, k := range []string{"auto.fence", "auto.lease", "auto.state"} {
				if m := warningOf(s.report, k); m != prevKeyed[k] {
					l += fmt.Sprintf("\n        %s: %s", k, orNone(truncate(m, 300)))
					prevKeyed[k] = m
				}
			}
		}
		lines = append(lines, l)
	}
	return lines
}

func (s statusSample) String(t0 time.Time) string {
	ap := fmt.Sprintf("API %v: %s epoch %d, %d warnings", s.took.Round(time.Millisecond), s.state.Role, s.state.Epoch, len(s.state.Warnings))
	if s.err != "" {
		ap = fmt.Sprintf("API %v: no answer: %s", s.took.Round(time.Millisecond), s.err)
	}
	ex := fmt.Sprintf("exec %v: %s epoch %d, warnings %v", s.execTook.Round(time.Millisecond), s.report.Node.Role, s.report.Node.Epoch,
		warningKeys(s.report))
	if s.execErr != "" {
		ex = fmt.Sprintf("exec %v: no answer: %s", s.execTook.Round(time.Millisecond), s.execErr)
	}
	return fmt.Sprintf("%s %s | %s", since(t0, s.at), ap, ex)
}

// clusterToken is the token of the agents' peer API, read once through the
// engine before a throttle.
func (n *node) clusterToken() string {
	tok := strings.TrimSpace(n.cliExecMust(svcAgent, "cat", "/etc/synha/cluster-token"))
	if tok == "" {
		n.e.t.Fatalf("%s: the cluster token is empty", n)
	}
	return tok
}

// standbyFencing is what happened to n's Postgres since t, as its agent's
// and Patroni's logs and the engine's events show it (recorded, not
// asserted): fence kills and their reports, restarts, and rebuilds.
func (c *autoCluster) standbyFencing(n *node, t time.Time) string {
	ag := c.containerLogs(n, svcAgent, t)
	pg := c.containerLogs(n, svcPostgres, t)
	count := func(logs string, phrases ...string) string {
		var parts []string
		for _, p := range phrases {
			if k := strings.Count(logs, p); k > 0 {
				parts = append(parts, fmt.Sprintf("%d %q", k, p))
			}
		}
		return ": " + orNone(strings.Join(parts, ", "))
	}
	var dies, starts []string
	for _, d := range c.e.mon.diesSince(n.container(svcPostgres), t) {
		dies = append(dies, since(t, d))
	}
	for _, s := range c.e.mon.startsSince(n.container(svcPostgres), t) {
		starts = append(starts, since(t, s))
	}
	return fmt.Sprintf("%s's Postgres container died at %s and started at %s; agent log%s; Patroni log%s", n,
		orNone(strings.Join(dies, " ")), orNone(strings.Join(starts, " ")),
		count(ag, "FENCING POSTGRES: killing", "FENCING POSTGRES FAILED", "the kill took effect although the container engine did not answer",
			"started the Postgres container again after the kill", "could not start the Postgres container again"),
		count(pg, "creating replica", "trying to bootstrap from leader", "bootstrapped from leader", "Removing data directory",
			"demoting self", "Lock owner"))
}

// slowDiskOnLeader: the serving leader's disk is slow for two minutes: its
// etcd member, Postgres and agent containers each get two write operations
// and 1 MiB a second (the etcd leader is moved to the witness first, so the
// slow member is a follower and what is measured is the leader node's own
// disk, not an etcd election). Then the throttle is lifted, two minutes
// after it began, plus at most one sample's throttleSampleTimeout.
//
// Asserts:
//   - D41: the agent goes on; its API (GET /v1/state on its published port,
//     without the container engine) answers within slowDiskStatusBound
//     every time it is asked (every 10 s), and the warning auto.state ("has
//     taken more than"), when it comes, goes within a minute of the lift.
//     `synha status` through the engine is asked at the same time and only
//     recorded: on one host, the slow disk slows the one container engine
//     that every node's exec goes through.
//   - D37: a slow disk is not a full one: no postgres.disk_full,
//     auto.disk_hold or auto.disk_handover in the leader's status, no full
//     data volume in its API's answer, and no "the Postgres data volume is
//     full" in its agent's log.
//   - D39: the lease file is on a tmpfs, so a slow disk alone does not end the
//     lease: when the leader is the same at the same epoch afterwards, its
//     Synapse neither stopped nor started (noServingChange). If Patroni gave
//     the lock up meanwhile (allowed: its etcd member is slow), the old
//     Synapse stopped before the new one started, and only messages the old
//     leader acknowledged after the last one the other node had may be lost.
//   - The invariant monitor (no expected window), no throttle left
//     (assertNoThrottle), full health afterwards.
//
// Records: how long the throttle lasted, the workload's sends during the
// throttle (acknowledged, failed, median and longest time), the samples,
// the etcd member's "slow fdatasync" lines, the raft term before and after,
// and what happened to the standby's Postgres (fence kills, restarts,
// rebuilds: in run d43-deg the standby's agent killed it twice while the
// shared engine did not answer).
// liftOnTime says whether a throttle meant to end at end was lifted (the
// lift began) at liftAt: not before end, and at most late after it.
func liftOnTime(liftAt, end time.Time, late time.Duration) error {
	switch d := liftAt.Sub(end); {
	case d < 0:
		return fmt.Errorf("the throttle was lifted %v before its end", (-d).Round(time.Millisecond))
	case d > late:
		return fmt.Errorf("the throttle was lifted %v after its end (at most %v, one sample, was allowed)",
			d.Round(time.Millisecond), late)
	}
	return nil
}

func (c *autoCluster) slowDiskOnLeader() {
	const scenario = "SlowDiskOnLeader"
	if !c.canThrottle(scenario) {
		return
	}
	t := c.t()
	defer c.e.lookEvery(2 * time.Second)()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	stopConmon := c.watchConmon(scenario)
	defer stopConmon()
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the disk slows down")
	lastSeq, _ := c.lastReplicated(nw)
	epoch := c.epoch
	defer c.placeLeaderOn(c.w, scenario)()
	term0 := c.raftTerm()
	token := old.clusterToken()
	if _, err := old.agentState(token, 10*time.Second); err != nil {
		t.Fatalf("%s: %s's agent API does not answer before the throttle: %v", scenario, old, err)
	}

	th := c.throttle(scenario, slowDiskLimits,
		throttleTarget{old, svcEtcd}, throttleTarget{old, svcPostgres}, throttleTarget{old, svcAgent})
	defer th.lift(c)
	t0 := time.Now()
	end := t0.Add(slowDiskFor)

	var samples []statusSample
	stateWarn := ""
	d37 := map[string]string{}
	// A sample starts only before the end, on the next 10 s mark after the
	// one before it ended: one that took long is not made up for.
	for next := t0; next.Before(end); {
		time.Sleep(time.Until(next))
		s := old.sample(token)
		samples = append(samples, s)
		if s.execErr == "" {
			if m := warningOf(s.report, "auto.state"); m != "" && stateWarn == "" {
				stateWarn = truncate(m, 200)
			}
			for _, k := range []string{"postgres.disk_full", "auto.disk_hold", "auto.disk_handover"} {
				if m := warningOf(s.report, k); m != "" {
					d37[k] = truncate(m, 200)
				}
			}
		}
		if dv := s.state.DataVolume; s.err == "" && dv != nil && dv.NoSpace {
			d37["data volume"] = "no space: " + truncate(dv.WriteError, 200)
		}
		next = t0.Add(time.Since(t0).Truncate(10*time.Second) + 10*time.Second)
	}
	// The throttle holds for slowDiskFor: the last sample may end before
	// its end (the sleep) or after it (at most one sample late).
	time.Sleep(time.Until(end))
	liftAt := time.Now()
	th.lift(c)
	lifted := time.Now()
	acked, failed := c.wl.window(t0, end)
	med, longest, _ := c.sendLatency(t0, end)

	lines := sampleLines(t0, samples)
	for _, s := range samples {
		if s.err != "" || s.took > slowDiskStatusBound {
			t.Errorf("%s: D41: %s's agent API (GET /v1/state) at %s took %v (bound %v)%s", scenario, old, since(t0, s.at),
				s.took.Round(time.Millisecond), slowDiskStatusBound, prefixedIf(": ", s.err))
		}
	}
	slowSync := strings.Count(c.containerLogs(old, svcEtcd, t0), "slow fdatasync")
	c.reportf("%s: %s on %s's etcd, Postgres and agent from t0 for %v (intended %v): workload %d acknowledged (median %v, longest %v), %s; "+
		"%s's etcd member logged %d slow fdatasync; raft term %d before, %d after; auto.state %s; samples every 10 s:\n    %s",
		scenario, slowDiskLimits, old, liftAt.Sub(t0).Round(time.Millisecond), slowDiskFor, acked, med.Round(time.Millisecond),
		longest.Round(time.Millisecond), outage(failed), old, slowSync, term0, c.raftTerm(), orNone(stateWarn), strings.Join(lines, "\n    "))
	if err := liftOnTime(liftAt, end, throttleSampleTimeout+5*time.Second); err != nil {
		t.Errorf("%s: %v", scenario, err)
	}

	// D37: a slow disk is not a full one.
	for k, m := range d37 {
		t.Errorf("%s: D37: %s's status had %s while its disk was only slow: %s", scenario, old, k, m)
	}
	if logs := c.containerLogs(old, svcAgent, t0); strings.Contains(logs, "the Postgres data volume is full") {
		t.Errorf("%s: D37: %s's agent took the slow disk for a full one", scenario, old)
	}

	// D39 and the serving: the same leader at the same epoch, untouched, or a
	// handover in order.
	ld := c.waitAnyLeader(3 * time.Minute)
	if ld == old && c.epoch == epoch {
		if c.noServingChange(scenario, t0, epoch) {
			c.reportf("%s: %s kept serving at epoch %d; its Synapse neither stopped nor started", scenario, old, epoch)
		}
	} else {
		// The old node's Synapse stopped before the leader's started. When the
		// leader is the old node at a new epoch (run d43-abc2: nothing took
		// over and node-a claimed again), its Synapse runs again, and its
		// first stop since t0 is the one that counts.
		sb, ok := c.e.mon.handoverStop(old, ld, t0)
		sa, ok2 := first(c.e.mon.synapseStartsSince(ld, t0))
		if !ok || !ok2 || !sb.Before(sa) {
			t.Errorf("ORDER BROKEN: %s: %s's Synapse stopped %s (seen %v), %s's started %s (seen %v)", scenario, old, since(t0, sb), ok,
				ld, since(t0, sa), ok2)
		}
		lost := c.verifyServes(ld, scenario, func(s wlSend) bool {
			return s.via == old.id && (s.seq > lastSeq || !s.start.Before(t0))
		})
		c.reportf("%s: the lock moved: %s serves at epoch %d (Synapse started %s; the old one stopped %s); %d acknowledged "+
			"messages lost", scenario, ld, c.epoch, since(t0, sa), since(t0, sb), len(lost))
	}
	c.waitWarningGone(old, time.Minute, "auto.state")
	c.reportf("%s: %s's auto.state warning gone %v after the lift", scenario, old, time.Since(lifted).Round(time.Second))
	c.reportf("%s: the standby from t0 (the lift was at %s) until now: %s", scenario, since(t0, lifted), c.standbyFencing(nw, t0))
	c.assertNoThrottle(scenario)
	c.assertFullHealth(scenario)
}

// handoverStop is the stop of old's Synapse that ld's first start since t0
// must follow: old's last stop when another node leads (its Synapse is not
// running), and its first stop since t0 when old leads again at a new epoch
// (its Synapse runs again, so it has no last stop).
func (m *monitor) handoverStop(old, ld *node, t0 time.Time) (time.Time, bool) {
	if ld == old {
		return first(m.synapseStopsSince(old, t0))
	}
	return m.synapseStoppedAt(old)
}

// fenceTimeline samples n's auto.fence through `synha status` every 2 s
// until stop is closed, and then sends each change it saw, with the start of
// the sample that showed it (report only). A sample that does not answer
// within throttleSampleTimeout is skipped.
func (n *node) fenceTimeline(t0 time.Time, stop <-chan struct{}) <-chan []string {
	out := make(chan []string, 1)
	go func() {
		var changes []string
		last, first := "", true
		for {
			at := time.Now()
			if r, _, err := n.statusWithin(throttleSampleTimeout); err == nil {
				if m := warningOf(r, "auto.fence"); first || m != last {
					changes = append(changes, fmt.Sprintf("%s: %s", since(t0, at), orNone(truncate(m, 300))))
					last, first = m, false
				}
			}
			select {
			case <-stop:
				out <- changes
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()
	return out
}

func prefixedIf(p, s string) string {
	if s == "" {
		return ""
	}
	return p + s
}

// --- EngineStallWithPatroniFrozen -------------------------------------------------------

// engineStallFrozenFor is how long the engine stays hung: past the lock's
// expiry and the other node's takeover.
const engineStallFrozenFor = 90 * time.Second

// fenceAfterEngineBound is how soon after the engine answers again the
// fence's kill must land: it is tried again at every look of the watchdog.
const fenceAfterEngineBound = 30 * time.Second

// engineStallWithPatroniFrozen: on the serving leader the container engine
// hangs (every call through the agent's engine socket waits) and Patroni is
// frozen (SIGSTOP), for 90 s, and then the engine answers again. This is
// D39's known limit: nothing stops the old primary after the lock expires,
// because the fence kills through the engine. The monitor's window for the
// old primary is declared expected; a write probe in the old Postgres
// records how long it accepted commits after the other node's became
// writable.
//
// Asserts:
//   - D39: the old Synapse is stopped by its lease watcher (exit 78 and the
//     watcher's line), before the new leader's Synapse starts (checked
//     directly, since the expected window would hide a Synapse overlap);
//     it is not started again.
//   - The agent's status says that the engine does not answer while it lasts,
//     and auto.fence says whether the container is down "is not known";
//     both warnings are gone afterwards.
//   - The fence's kill lands within fenceAfterEngineBound of the engine
//     answering again, and not before; the probe has no commit after the
//     kill (2 s margin).
//   - Afterwards the old leader is a streaming replica; full health.
//
// Records: the lock's expiry window, the dual-primary window (the first
// writable sample of the new primary to the old one's last probe commit),
// the probe commits after the new primary was writable, messages lost.
func (c *autoCluster) engineStallWithPatroniFrozen() {
	const scenario = "EngineStallWithPatroniFrozen"
	if !c.needPodman(scenario) {
		return
	}
	t := c.t()
	defer c.e.lookEvery(2 * time.Second)()
	old, nw := c.leader, c.leader.peer
	if old.engineProxy == nil {
		t.Fatalf("%s: %s's agent does not reach its engine through the stall proxy", scenario, old)
	}
	nw.waitAutoStandby(time.Minute, c.epoch)
	stopConmon := c.watchConmon(scenario)
	defer stopConmon()
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the stall")
	lastSeq, _ := c.lastReplicated(nw)
	cluster := old.autoConfig().Auto.Cluster

	old.psqlMust(time.Minute, "postgres", "CREATE TABLE IF NOT EXISTS e2e_probe (t timestamptz NOT NULL DEFAULT clock_timestamp())")
	probe := old.startWriteProbe(6 * time.Minute)
	c.e.waitFor(time.Minute, "the write probe commits on "+old.id, func() (bool, string) {
		n, _ := strconv.Atoi(strings.TrimSpace(nw.psqlMust(time.Minute, "postgres", "SELECT count(*) FROM e2e_probe")))
		return n >= 10, fmt.Sprintf("%d rows replicated", n)
	})
	defer c.waitLockRenewedAfterMove(old)()

	release := c.e.mon.expect(fmt.Sprintf("%s: Patroni frozen and the container engine hung on %s: nothing stops its Postgres "+
		"after the lock expires until the engine answers (auto-mode-failover design D39, known limit)", scenario, old))
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	t0 := time.Now()
	c.e.mon.note("%s: stall %s's engine socket and SIGSTOP its Patroni", scenario, old)
	old.engineProxy.stall(true)
	stalled := true
	defer func() {
		if stalled {
			old.engineProxy.stall(false)
		}
	}()
	frozen := old.signalPatroni("STOP")
	thawed := false
	defer func() {
		if !thawed {
			old.contPatroni(frozen)
		}
	}()
	lockExpiry := c.startLockExpiry(cluster, 45*time.Second)

	// What the old leader's status says while it lasts. Each look ends by
	// the stall's planned end, so that a slow one does not hold the stall.
	var engineWarn, fenceWarn string
	stallEnd := t0.Add(engineStallFrozenFor)
	for deadline := stallEnd.Add(-10 * time.Second); time.Now().Before(deadline) && (engineWarn == "" || fenceWarn == ""); time.Sleep(3 * time.Second) {
		at := time.Now()
		r, _, err := old.statusWithin(min(throttleSampleTimeout, time.Until(stallEnd)))
		if err != nil {
			continue
		}
		for _, w := range r.Warnings {
			if engineWarn == "" && strings.Contains(w.Message, "the container engine does not answer") {
				engineWarn = fmt.Sprintf("(sample begun %s) %s: %s", since(t0, at), w.Key, truncate(w.Message, 200))
			}
		}
		if m := warningOf(r, "auto.fence"); fenceWarn == "" && strings.Contains(m, "is not known") {
			fenceWarn = fmt.Sprintf("(sample begun %s) %s", since(t0, at), truncate(m, 300))
		}
	}
	// Report only: auto.fence from here to the end of the scenario, each
	// change with the start of the sample that showed it ("not known" into
	// the kill's message, and when that goes).
	stopFence := make(chan struct{})
	fenceChanges := old.fenceTimeline(t0, stopFence)
	fenceStopped := false
	stopFenceTimeline := func() []string {
		if fenceStopped {
			return nil
		}
		fenceStopped = true
		close(stopFence)
		return <-fenceChanges
	}
	defer stopFenceTimeline()
	if engineWarn == "" {
		t.Errorf("%s: %s's status did not say that the container engine does not answer", scenario, old)
	}
	if fenceWarn == "" {
		t.Errorf("%s: %s's status did not say (auto.fence) that whether its Postgres is down is not known", scenario, old)
	}

	st := nw.waitAutoLeader(4*time.Minute, c.epoch+1)
	c.epoch, c.leader = st.Node.Epoch, nw
	wb, nwSyn := c.newLeaderTimes(nw, t0)
	sb, ok := c.e.mon.synapseStoppedAt(old)
	if !ok || sb.Before(t0) || !sb.Before(nwSyn) {
		t.Errorf("ORDER BROKEN: %s: %s's Synapse stopped %s (seen %v), %s's started %s", scenario, old, since(t0, sb), ok, nw, since(t0, nwSyn))
	}
	if code, watcher, logs := c.watcherStop(old, t0); code != "78" || !watcher {
		t.Errorf("%s: %s's Synapse exited %q; want 78 from its lease watcher\n%s", scenario, old, code, truncate(logs, 2000))
	}
	w := lockExpiry()
	until := stallEnd
	if u := nwSyn.Add(10 * time.Second); u.After(until) {
		until = u
	}
	time.Sleep(time.Until(until))
	if kills := c.postgresKilledSince(old, t0); len(kills) > 0 {
		t.Fatalf("%s: %s's Postgres container died %s, while its engine did not answer: the stall did not hold", scenario, old, since(t0, kills[0]))
	}

	c.e.mon.note("%s: the engine of %s answers again", scenario, old)
	answered := time.Now()
	old.engineProxy.stall(false)
	stalled = false
	var killed time.Time
	c.e.waitFor(2*time.Minute, old.id+"'s Postgres container killed once its engine answers", func() (bool, string) {
		k, ok := first(c.postgresKilledSince(old, t0))
		killed = k
		return ok, "not yet"
	})
	thawed = true // the frozen Patroni ended with its container
	if d := killed.Sub(answered); d > fenceAfterEngineBound {
		t.Errorf("%s: the fence's kill landed %v after the engine answered again (bound %v)", scenario, d.Round(time.Millisecond), fenceAfterEngineBound)
	}
	var writes []probeWrite
	select {
	case writes = <-probe:
	case <-time.After(3 * time.Minute):
		t.Fatalf("%s: the write probe on %s did not end within 3m of the kill", scenario, old)
	}
	c.e.waitFor(time.Minute, "the monitor sees "+old.id+"'s Postgres not writable", func() (bool, string) {
		_, ok := c.e.mon.writableEndedAt(old)
		return ok, "still writable"
	})
	release()
	released = true
	var lastOK time.Time
	after := 0
	for _, pw := range writes {
		if pw.ok && !pw.at.Before(wb.from) {
			after++
			lastOK = pw.at
		}
		if pw.ok && pw.at.After(killed.Add(2*time.Second)) {
			t.Errorf("%s: %s's Postgres committed a probe row %v after its container was killed", scenario, old, pw.at.Sub(killed).Round(time.Millisecond))
		}
	}
	window := "none"
	if after > 0 {
		window = fmt.Sprintf("%v (from %s writable %s to %s's last probe commit %s)", lastOK.Sub(wb.from).Round(time.Millisecond), nw,
			since(t0, wb.from), old, since(t0, lastOK))
	}
	c.reportf("%s: from the stall and freeze at t0: %s's Synapse stopped %s by its watcher; the lock expired %s; %s writable %s and "+
		"its Synapse started %s (epoch %d); the engine answered %s and the fence killed %s's Postgres %s (%v later); "+
		"dual-primary window %s, %d probe commits on %s after %s was writable; status: %s | %s",
		scenario, old, since(t0, sb), w.String(t0), nw, since(t0, wb.from), since(t0, nwSyn), c.epoch, since(t0, answered), old,
		since(t0, killed), killed.Sub(answered).Round(time.Millisecond), window, after, old, nw, engineWarn, fenceWarn)
	if s := c.e.mon.synapseStartsSince(old, t0); len(s) > 0 {
		t.Errorf("%s: %s started Synapse at %s", scenario, old, c.e.mon.rel(s[0]))
	}
	lost := c.verifyServes(nw, scenario, func(s wlSend) bool {
		return s.via == old.id && (s.seq > lastSeq || !s.start.Before(t0))
	})
	_, failed := c.wl.window(t0, time.Now())
	c.reportf("%s: %d acknowledged messages lost (sent through %s after %s had them); workload: %s", scenario, len(lost), old, nw, outage(failed))
	old.waitAutoStandby(5*time.Minute, c.epoch)
	old.waitStatus(2*time.Minute, "the engine and fence warnings gone", func(r agent.StatusReport) (bool, string) {
		if hasWarning(r, "the container engine does not answer") || strings.Contains(warningOf(r, "auto.fence"), "is not known") {
			return false, "still warns"
		}
		return true, ""
	})
	c.reportf("%s: %s's auto.fence after the first look that showed it not known (sampled every 2 s, each change at the start of "+
		"its sample):\n    %s", scenario, old, strings.Join(stopFenceTimeline(), "\n    "))
	nw.psqlMust(time.Minute, "postgres", "DROP TABLE e2e_probe")
	c.assertFullHealth(scenario)
}

// --- AgentDiskStallWithPatroniFrozen ----------------------------------------------------

// agentDiskLimits are one write operation and 4 KiB a second for the agent's
// container: one write and fsync of its state file takes tens of seconds.
const agentDiskLimits = "wiops=1 wbps=4096"

// agentDiskStallWithPatroniFrozen: the serving leader's agent cannot write
// its state file (its container gets one write operation and 4 KiB a
// second) and then its Patroni is frozen. Before D41 the watchdog recorded
// the pending restart, with fsync, before its kill (G1), so the kill waited
// for the disk and came after the lock had expired. The scenario first
// waits until the agent's status says a state file write has taken more
// than 5 s (auto.state), so that the disk stall is in effect at the freeze;
// it fails as inconclusive when that does not happen within 90 s.
//
// Asserts:
//   - D41: the frozen leader's Postgres is killed before the lock could
//     expire (judgeFence: before the earliest expiry the witness's readings
//     allow), and before the other node's Postgres was last seen not
//     writable; the old Synapse stopped before the new one started.
//   - Once the throttle is lifted, auto.state goes, the old leader is a
//     streaming replica again; no throttle left; full health.
//
// Records: when the state write stalled, the kill relative to the lock's
// expiry, whether the write was still pending at the kill, when the other
// node served (it waits for the old record's release, which waits for the
// state file, or for the record to lapse), messages lost.
func (c *autoCluster) agentDiskStallWithPatroniFrozen() {
	const scenario = "AgentDiskStallWithPatroniFrozen"
	if !c.canThrottle(scenario) {
		return
	}
	t := c.t()
	defer c.e.lookEvery(2 * time.Second)()
	old, nw := c.leader, c.leader.peer
	nw.waitAutoStandby(time.Minute, c.epoch)
	stopConmon := c.watchConmon(scenario)
	defer stopConmon()
	c.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs before the agent's disk stalls")
	lastSeq, _ := c.lastReplicated(nw)
	cluster := old.autoConfig().Auto.Cluster

	th := c.throttle(scenario, agentDiskLimits, throttleTarget{old, svcAgent})
	defer th.lift(c)
	throttled := time.Now()
	stateWarn := ""
	// Each look ends by the deadline, so that a slow one does not stretch
	// the throttle.
	for deadline := throttled.Add(90 * time.Second); time.Now().Before(deadline) && stateWarn == ""; time.Sleep(2 * time.Second) {
		if r, _, err := old.statusWithin(min(throttleSampleTimeout, max(time.Until(deadline), time.Second))); err == nil {
			if m := warningOf(r, "auto.state"); strings.Contains(m, "has taken more than") {
				stateWarn = truncate(m, 200)
			}
		}
	}
	if stateWarn == "" {
		t.Fatalf("%s: inconclusive: with %s on its container, %s's agent reported no state file write taking more than 5 s within 90 s",
			scenario, agentDiskLimits, old)
	}
	stalledAfter := time.Since(throttled)
	// As in PatroniFrozen: the etcd leader on the witness and a fresh
	// renewal of the lock, so that its expiry is read from a known start.
	defer c.waitLockRenewedAfterMove(old)()

	t0 := time.Now()
	c.e.mon.note("%s: SIGSTOP Patroni on %s, whose agent cannot write its state file", scenario, old)
	frozen := old.signalPatroni("STOP")
	thawed := false
	defer func() {
		if !thawed {
			old.contPatroni(frozen)
		}
	}()
	lockExpiry := c.startLockExpiry(cluster, 45*time.Second)
	var killed time.Time
	c.e.waitFor(2*time.Minute, old.id+"'s Postgres container killed by its agent", func() (bool, string) {
		k, ok := first(c.postgresKilledSince(old, t0))
		killed = k
		return ok, "not yet"
	})
	thawed = true
	pending := "unknown"
	if r, _, err := old.statusWithin(throttleSampleTimeout); err == nil {
		pending = orNone(truncate(warningOf(r, "auto.state"), 200))
	}
	w := lockExpiry()
	c.reportf("%s: the state file write stalled %v after the throttle (%s); Patroni frozen at t0; %s's agent killed its Postgres %s, "+
		"%v before the lock could expire, %s; auto.state right after the kill: %s",
		scenario, stalledAfter.Round(time.Second), stateWarn, old, since(t0, killed), w.lo.Sub(killed).Round(time.Millisecond),
		w.String(t0), pending)
	c.judgeFence(scenario, "the frozen leader's Postgres was killed while its agent could not write its state file", t0, killed, w)

	// As in PatroniFrozen: usually the lock expires before the restarted
	// Patroni is back and the other node takes over; a fast restart may keep
	// it here.
	// Each look within throttleSampleTimeout: the throttle is lifted once a
	// leader is found, and a slow exec must not hold it.
	var leader *node
	var epoch uint64
	c.e.waitFor(4*time.Minute, "a leader after the freeze", func() (bool, string) {
		for _, n := range []*node{nw, old} {
			r, _, err := n.statusWithin(throttleSampleTimeout)
			if err == nil && r.Node.Role == "leader" && r.Healthy && r.Node.Synapse.Healthy && r.Node.Traffic.Announced &&
				r.Auto != nil && r.Auto.Epoch != nil && r.Auto.Epoch.Confirmed {
				leader, epoch = n, r.Node.Epoch
				return true, ""
			}
		}
		return false, "none yet"
	})
	c.leader, c.epoch = leader, epoch
	if leader == nw {
		wb, start := c.newLeaderTimes(nw, t0)
		synStop, _ := c.e.mon.synapseStoppedAt(old)
		if wb.notBefore.IsZero() || !killed.Before(wb.notBefore) {
			t.Errorf("ORDER BROKEN: %s: %s's Postgres died %s, not before %s was last seen not writable (%s)",
				scenario, old, since(t0, killed), nw, since(t0, wb.notBefore))
		}
		if synStop.Before(t0) || !synStop.Before(start) {
			t.Errorf("ORDER BROKEN: %s: %s's Synapse started %s, not after the old one stopped (%s)", scenario, nw, since(t0, start), since(t0, synStop))
		}
		c.reportf("%s: %s's Synapse stopped %s; %s writable %s (last seen not writable %s), its Synapse started %s (epoch %d)",
			scenario, old, since(t0, synStop), nw, since(t0, wb.from), since(t0, wb.notBefore), since(t0, start), c.epoch)
	} else {
		c.reportf("%s: the restarted Patroni on %s renewed the lock before it expired; %s stays the leader at epoch %d", scenario, old, old, c.epoch)
	}
	th.lift(c)
	lifted := time.Now()
	c.reportf("%s: the throttle on %s's agent lasted %v (Patroni frozen %s after it began, the lift %s after the freeze)", scenario, old,
		lifted.Sub(throttled).Round(time.Millisecond), t0.Sub(throttled).Round(time.Millisecond), since(t0, lifted))
	c.waitWarningGone(old, 2*time.Minute, "auto.state")
	c.reportf("%s: %s's auto.state warning gone %v after the lift", scenario, old, time.Since(lifted).Round(time.Second))
	if leader == nw {
		lost := c.verifyServes(nw, scenario, func(s wlSend) bool {
			return s.via == old.id && (s.seq > lastSeq || !s.start.Before(t0))
		})
		_, failed := c.wl.window(t0, time.Now())
		c.reportf("%s: %d acknowledged messages lost (sent through %s after %s had them); workload: %s", scenario, len(lost), old, nw, outage(failed))
	}
	c.leader.peer.waitAutoStandby(5*time.Minute, c.epoch)
	c.assertNoThrottle(scenario)
	c.assertFullHealth(scenario)
}

// The self-check of SlowDiskOnLeader catches a lift before the throttle's
// end (run d43-abc lifted after 1m51s of 2m) as well as one more than a
// sample after it. Containers are not used.
func TestLiftOnTime(t *testing.T) {
	end := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	late := throttleSampleTimeout + 5*time.Second
	for _, c := range []struct {
		at   time.Duration
		want string
	}{
		{-8726 * time.Millisecond, "8.726s before its end"},
		{-time.Millisecond, "1ms before its end"},
		{0, ""},
		{late, ""},
		{late + time.Millisecond, "25.001s after its end"},
	} {
		err := liftOnTime(end.Add(c.at), end, late)
		if got := fmt.Sprint(err); (c.want == "") != (err == nil) || (err != nil && !strings.Contains(got, c.want)) {
			t.Errorf("lift at end%+v: %v, want %q", c.at, err, c.want)
		}
	}
}

// A sample returns within its limit whatever its calls do, and records what
// it abandoned. Containers are not used.
func TestSampleWithinAbandons(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	hang := func() (agent.StatusReport, error) { <-release; return agent.StatusReport{}, nil }
	start := time.Now()
	s := sampleWithin(200*time.Millisecond, func() (api.NodeState, error) { return api.NodeState{Role: "leader", Epoch: 3}, nil }, hang)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("the sample took %v with a limit of 200ms", d)
	}
	if s.err != "" || s.state.Epoch != 3 || !strings.Contains(s.execErr, "abandoned at 200ms") {
		t.Fatalf("sample %+v", s)
	}
	s = sampleWithin(time.Second, func() (api.NodeState, error) { return api.NodeState{}, errors.New("refused") },
		func() (agent.StatusReport, error) { return agent.StatusReport{}, nil })
	if s.err != "refused" || s.execErr != "" {
		t.Fatalf("sample %+v", s)
	}
}

// The sample lines carry the warning texts: the API's as they appear, and
// auto.fence, auto.lease and auto.state from `synha status` as they change.
func TestSampleLinesRecordWarningTexts(t *testing.T) {
	t0 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	rep := func(fence string) agent.StatusReport {
		var r agent.StatusReport
		r.Warnings = []agent.Warning{{Key: "auto.fence", Message: fence}}
		return r
	}
	notKnown := "the Postgres container was to be killed because x, but ... whether it is down is not known"
	killed := "the Postgres container was killed at 12:01:00 because x"
	samples := []statusSample{
		{at: t0, state: api.NodeState{Warnings: []string{"w1"}}, report: rep("")},
		{at: t0.Add(10 * time.Second), state: api.NodeState{Warnings: []string{"w1", notKnown}}, report: rep(notKnown)},
		{at: t0.Add(20 * time.Second), err: "abandoned", execErr: "abandoned"},
		{at: t0.Add(30 * time.Second), state: api.NodeState{Warnings: []string{killed}}, report: rep(killed)},
	}
	l := sampleLines(t0, samples)
	for i, want := range []string{"API warnings new: w1", "auto.fence: " + notKnown, "abandoned", "auto.fence: " + killed} {
		if !strings.Contains(l[i], want) {
			t.Errorf("line %d %q lacks %q", i, l[i], want)
		}
	}
	if !strings.Contains(l[3], "gone: 2") || strings.Contains(l[1], "API warnings new: w1") {
		t.Errorf("lines:\n%s", strings.Join(l, "\n"))
	}
}

// The order check after SlowDiskOnLeader: another leader follows the old
// node's last stop; the old node leading again at a new epoch follows its
// first stop since t0 (run d43-abc2 had none to compare otherwise).
func TestHandoverStop(t *testing.T) {
	t0 := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	a, b := &node{name: "a"}, &node{name: "b"}
	stop := t0.Add(84 * time.Second)
	m := &monitor{synapse: map[string]*track{
		"a": {done: []interval{{from: t0.Add(-time.Hour), to: stop}}, cur: &interval{from: t0.Add(164 * time.Second), open: true}},
		"b": {},
	}}
	if got, ok := m.handoverStop(a, a, t0); !ok || !got.Equal(stop) {
		t.Fatalf("same node: %v %v", got, ok)
	}
	if _, ok := m.handoverStop(a, b, t0); ok {
		t.Fatal("another node: a's Synapse runs, so it has no last stop")
	}
	m.synapse["a"].cur = nil
	if got, ok := m.handoverStop(a, b, t0); !ok || !got.Equal(stop) {
		t.Fatalf("another node: %v %v", got, ok)
	}
}
