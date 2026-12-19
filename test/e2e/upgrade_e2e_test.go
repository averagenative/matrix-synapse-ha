//go:build e2e

package e2e

// The rehearsal of the live manual-mode upgrade from commit 2342a78 to HEAD
// (D38 sequences, D40 receive marker). A two-node manual pair is made from
// the compose file the live nodes run (testdata/upgrade/compose.yaml: no
// start gate, no start token or lease volume, Synapse v1.167.0, Postgres
// 15.19) with images built from 2342a78, and upgraded as the runbook says:
// the standby first, then the leader in place, each node's agent and then
// its sidecar, with a message workload and media uploads running. Then the
// mixed states, a switchover and back, a rollback and a second upgrade, an
// unclean promote and rejoin, and the backup commands.
//
// `make e2e-upgrade` builds the images from `git archive` of each commit
// (testdata/upgrade/build-images.sh) and runs it. Environment:
//
//	SYNHA_E2E_OLD_AGENT_IMAGE, SYNHA_E2E_OLD_SSHD_IMAGE  images of the old commit
//	SYNHA_E2E_AGENT_IMAGE, SYNHA_E2E_SSHD_IMAGE          images of the new one
//	SYNHA_E2E_OLD_COMMIT, SYNHA_E2E_NEW_COMMIT           their short hashes, for the report
//
// Every finding is logged as a line starting with "REHEARSAL", and all of
// them again at the end.

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
)

const upgradeCompose = "test/e2e/testdata/upgrade/compose.yaml"

// The D38 line the new agent logs before every start of Synapse.
const d38Line = "wrote the values of Synapse's sequences to the WAL before the start"

type images struct{ agent, sshd string }

type rehearsal struct {
	*cluster
	old, new             images
	oldCommit, newCommit string

	wl     *workload
	wlRoom string
	ml     *mediaLoad

	reportMu sync.Mutex
	report   []string

	// conmonBase is the number of conmon processes when the test began.
	conmonBase int
}

func TestE2EUpgradeRehearsal(t *testing.T) {
	old := images{os.Getenv("SYNHA_E2E_OLD_AGENT_IMAGE"), os.Getenv("SYNHA_E2E_OLD_SSHD_IMAGE")}
	nw := images{os.Getenv("SYNHA_E2E_AGENT_IMAGE"), os.Getenv("SYNHA_E2E_SSHD_IMAGE")}
	if old.agent == "" || old.sshd == "" || nw.agent == "" || nw.sshd == "" {
		t.Skip("the upgrade rehearsal needs SYNHA_E2E_OLD_AGENT_IMAGE, SYNHA_E2E_OLD_SSHD_IMAGE, SYNHA_E2E_AGENT_IMAGE " +
			"and SYNHA_E2E_SSHD_IMAGE: run make e2e-upgrade")
	}
	e := newEnv(t)
	for _, n := range []*node{e.a, e.b} {
		n.composeFile = upgradeCompose
	}
	r := &rehearsal{
		cluster: &cluster{e: e, a: e.a, b: e.b},
		old:     old, new: nw,
		oldCommit: os.Getenv("SYNHA_E2E_OLD_COMMIT"), newCommit: os.Getenv("SYNHA_E2E_NEW_COMMIT"),
	}
	r.conmonBase = conmonCount()
	e.pollEvery = 2 * time.Second
	e.beforePoll = r.conmonGate
	e.logf("conmon processes at the start: %d", r.conmonBase)
	defer func() {
		r.ml.stop()
		r.wl.stop()
		e.logf("REHEARSAL SUMMARY (%d findings):\n%s", len(r.report), strings.Join(r.report, "\n"))
	}()
	steps := []struct {
		name string
		run  func()
	}{
		{"1-BringUpOld", r.bringUpOld},
		{"2-UpgradeStandby", r.upgradeStandby},
		{"3-MixedStates", r.mixedStates},
		{"4-UpgradeLeader", r.upgradeLeader},
		{"5-SwitchoverAndBack", r.switchoverAndBack},
		{"6-Rollback", r.rollback},
		{"7-UncleanPromote", r.uncleanPromote},
		{"8-Backups", r.backups},
	}
	for _, s := range steps {
		ok := t.Run(s.name, func(t *testing.T) {
			restore := e.use(t)
			defer restore()
			e.mon.note("step %s begins", s.name)
			start := time.Now()
			s.run()
			r.workloadSince(s.name, start)
			e.mon.check(t, s.name)
			if !t.Failed() {
				e.logf("step %s passed in %v", s.name, time.Since(start).Round(time.Second))
			}
		})
		if !ok {
			t.Fatalf("step %s failed; the later steps start from its end state and are not run", s.name)
		}
	}
	e.mon.check(t, "end of run")
}

func (r *rehearsal) reportf(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	r.reportMu.Lock()
	r.report = append(r.report, msg)
	r.reportMu.Unlock()
	r.e.logf("REHEARSAL %s", msg)
}

// --- the node's images, config and containers -----------------------------------

// setImages makes the node's compose project use im for the agent and the
// sidecar from now on (its next create or recreate).
func (n *node) setImages(im images) {
	n.e.t.Helper()
	var vars []string
	for _, v := range n.envVars {
		if !strings.HasPrefix(v, "SYNHA_IMAGE=") && !strings.HasPrefix(v, "SYNHA_SSHD_IMAGE=") {
			vars = append(vars, v)
		}
	}
	n.envVars = append(vars, "SYNHA_IMAGE="+im.agent, "SYNHA_SSHD_IMAGE="+im.sshd)
	if err := os.WriteFile(n.envFile, []byte(strings.Join(n.envVars, "\n")+"\n"), 0o600); err != nil {
		n.e.t.Fatal(err)
	}
}

// liveConfig sets the live nodes' timing in the generated config. The other
// keys are the example's, without those the old version does not know
// (oldUnknownKeys): the live nodes' config.yaml predates them, and the old
// agent refuses a config with a key it does not know.
func (n *node) liveConfig() {
	t := n.e.t
	p := filepath.Join(n.dir, "config", "config.yaml")
	cur, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := nodeConfig(cur, map[string]any{
		"synapse.stop_timeout":    "30s",
		"synapse.health_interval": "10s",
		"sync.interval":           "30s",
		"fencing.poll_interval":   "5s",
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg = withoutKeys(cfg, oldUnknownKeys...)
	if _, err := config.Parse(cfg); err != nil {
		t.Fatalf("%s: the live-shaped config does not validate: %v", n, err)
	}
	if err := os.WriteFile(p, cfg, 0o644); err != nil {
		t.Fatal(err)
	}
}

// oldUnknownKeys are the keys of the example that 2342a78 does not know: the
// rescue window's (D42, a59b231). Without them the new agent uses the same
// values (24h, 336h, 2GiB) by default.
var oldUnknownKeys = []string{"rescue_window", "rescue_keep", "rescue_max"}

// withoutKeys drops the lines that set any of the keys, at any depth.
func withoutKeys(cfg []byte, keys ...string) []byte {
	var out []string
	for _, l := range strings.Split(string(cfg), "\n") {
		k, _, found := strings.Cut(strings.TrimSpace(l), ":")
		if found && slices.Contains(keys, k) {
			continue
		}
		out = append(out, l)
	}
	return []byte(strings.Join(out, "\n"))
}

// createNode makes a node as the README says, with the old images.
func (r *rehearsal) createNode(n *node, first bool) {
	n.prepare()
	n.liveConfig()
	n.setImages(r.old)
	if first {
		n.composeMust("run", "--rm", "-e", "SYNAPSE_SERVER_NAME="+serverName, "-e", "SYNAPSE_REPORT_STATS=no", svcSynapse, "generate")
		n.composeMust("run", "--rm", "--entrypoint", "sh", svcSynapse, "-c", readmeDatabaseScript)
		n.composeMust("up", "--no-start", svcSynapse)
		n.composeMust("up", "-d", svcPostgres, svcAgent, svcSSHD)
		n.attachLink(svcPostgres, svcAgent, svcSSHD)
		n.waitPostgresReady()
	} else {
		n.composeMust("up", "--no-start", svcSynapse, svcPostgres)
		n.composeMust("up", "-d", svcAgent, svcSSHD)
		n.attachLink(svcPostgres, svcAgent, svcSSHD)
	}
	n.waitAgent()
}

// recreate gives one of n's services (the agent or the sidecar) the images
// im, as the runbook does: `compose up -d --no-deps --force-recreate <svc>`.
// It returns how long the command took.
func (r *rehearsal) recreate(n *node, svc string, im images) time.Duration {
	t := r.t()
	n.setImages(im)
	want := im.agent
	if svc == svcSSHD {
		want = im.sshd
	}
	t0 := time.Now()
	n.composeMust("up", "-d", "--no-deps", "--force-recreate", svc)
	took := time.Since(t0)
	n.attachLink(svc)
	ct, err := n.inspect(svc)
	if err != nil || !ct.Running || ct.Image != want {
		t.Fatalf("%s: %s after the recreate: running %v, image %q (want %q), error %v", n, svc, ct.Running, ct.Image, want, err)
	}
	switch svc {
	case svcAgent:
		n.waitAgent()
	case svcSSHD:
		r.e.waitFor(time.Minute, n.id+": sidecar host key", func() (bool, string) {
			ctx, cancel := ctxFor(10 * time.Second)
			defer cancel()
			res, err := n.exec(ctx, svcSSHD, "test", "-s", "/etc/synha-sshd/ssh_host_ed25519_key.pub")
			if err != nil {
				return false, err.Error()
			}
			return res.ExitCode == 0, "not yet"
		})
	}
	r.e.logf("%s: %s recreated with %s in %v", n, svc, want, took.Round(time.Millisecond))
	return took
}

func (r *rehearsal) imagesOf(n *node) string {
	ag, _ := n.inspect(svcAgent)
	sd, _ := n.inspect(svcSSHD)
	return fmt.Sprintf("agent %s, sidecar %s", ag.Image, sd.Image)
}

// hasMarker reports whether n's receive marker is in place, as the sidecar
// sees it.
func (r *rehearsal) hasMarker(n *node) bool {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcSSHD, "test", "-f", "/etc/synha-sshd/receive")
	if err != nil {
		r.t().Fatalf("%s: look for the marker: %v", n, err)
	}
	return res.ExitCode == 0
}

// lsDir lists a directory in n's agent container, for the report.
func (r *rehearsal) lsDir(n *node, dir string) string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcAgent, "ls", "-la", dir)
	if err != nil {
		return err.Error()
	}
	var out []string
	for _, l := range strings.Split(strings.TrimSpace(res.Stdout), "\n") {
		f := strings.Fields(l)
		if len(f) >= 9 && f[8] != "." && f[8] != ".." {
			out = append(out, f[0]+" "+f[4]+" "+f[8])
		}
	}
	return strings.Join(out, "; ")
}

// warnings reports every warning n's status shows, with its text.
func (r *rehearsal) warnings(n *node, when string) agent.StatusReport {
	st, res, err := n.status()
	if err != nil {
		r.t().Fatalf("%s: status: %v\n%s", n, err, res)
	}
	var ws []string
	for _, w := range st.Warnings {
		ws = append(ws, fmt.Sprintf("[%s] %s", w.Key, w.Message))
	}
	plain := n.synha("status")
	r.reportf("%s %s: role %s epoch %d healthy %v, `synha status` exit %d, version %q (%s); %d warnings%s; problems %q",
		n, when, st.Node.Role, st.Node.Epoch, st.Healthy, plain.code, st.Node.Version, r.imagesOf(n), len(ws),
		listOrNone(ws), st.Problems)
	return st
}

func listOrNone(items []string) string {
	if len(items) == 0 {
		return ""
	}
	return ":\n    " + strings.Join(items, "\n    ")
}

// sums returns sha256 sums of files in n's agent container.
func (r *rehearsal) sums(n *node, paths ...string) map[string]string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcAgent, append([]string{"sha256sum"}, paths...)...)
	if err != nil {
		r.t().Fatalf("%s: sha256sum: %v", n, err)
	}
	out := map[string]string{}
	for _, l := range strings.Split(res.Stdout, "\n") {
		if f := strings.Fields(l); len(f) == 2 {
			out[f[1]] = f[0]
		}
	}
	return out
}

func (r *rehearsal) cat(n *node, path string) string {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcAgent, "cat", path)
	if err != nil {
		return "(" + err.Error() + ")"
	}
	if res.ExitCode != 0 {
		return "(missing)"
	}
	return strings.TrimSpace(res.Stdout)
}

// rehearsalPoll is how often the rehearsal's own waits look. They wait for a
// file push, one every sync interval (30 s, as on the live nodes), and on
// Podman every exec, through the API or the CLI, leaves two helper processes
// for five minutes, which the guarded run counts (test/tools/guarded-run.sh):
// env.waitFor's half second, over such waits, tripped it in the first run.
const rehearsalPoll = 5 * time.Second

// poll is env.waitFor at rehearsalPoll.
func (r *rehearsal) poll(timeout time.Duration, what string, cond func() (bool, string)) {
	t := r.t()
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		t0 := time.Now()
		r.conmonGate()
		deadline = deadline.Add(time.Since(t0))
		ok, detail := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s; last: %s", timeout, what, detail)
		}
		time.Sleep(rehearsalPoll)
	}
}

// waitMedia waits until an uploaded file is on n.
func (r *rehearsal) waitMedia(n *node, item mediaItem) {
	r.poll(2*time.Minute, fmt.Sprintf("%s synced to %s", item.name, n), func() (bool, string) {
		return r.hasMedia(n, item), "not there yet"
	})
}

// pushThrough uploads a file on the leader and waits until it is on the
// standby: one push from the leader's sync into the standby's sidecar.
func (r *rehearsal) pushThrough(what string) {
	item := r.uploadMedia()
	t0 := time.Now()
	r.waitMedia(r.leader.peer, item)
	r.reportf("%s: a push from %s into %s was accepted (%s arrived %v after the upload; %s / %s)", what, r.leader,
		r.leader.peer, item.name, time.Since(t0).Round(time.Second), r.imagesOf(r.leader), r.imagesOf(r.leader.peer))
}

// configThrough changes homeserver.yaml on the leader (a comment line, which
// Synapse ignores) and waits until the three config files are the same on
// both nodes: one config push from the leader into the standby.
func (r *rehearsal) configThrough(what string) {
	l := r.leader
	mark := fmt.Sprintf("# synha rehearsal %s %s", l.id, time.Now().Format("15:04:05.000"))
	l.execMust(svcAgent, "sh", "-c", "echo '"+mark+"' >> /data/homeserver.yaml")
	t0 := time.Now()
	files := []string{"/data/homeserver.yaml", "/data/" + serverName + ".signing.key", "/data/" + serverName + ".log.config"}
	da := l.fileDigests(files...)
	r.poll(2*time.Minute, what+": the config files are the same on both nodes", func() (bool, string) {
		db := l.peer.fileDigests(files...)
		for _, f := range files {
			if da[f] == "" || da[f] != db[f] {
				return false, f + " differs"
			}
		}
		return true, ""
	})
	r.reportf("%s: a config change on %s arrived on %s %v later", what, l, l.peer, time.Since(t0).Round(time.Second))
}

// syncErrorSince waits until the leader's status shows a sync error newer
// than since, and returns it.
func (r *rehearsal) syncErrorSince(since time.Time, timeout time.Duration) string {
	var last string
	r.poll(timeout, r.leader.id+": a sync error", func() (bool, string) {
		st, res, err := r.leader.status()
		if err != nil {
			return false, res.output()
		}
		last = st.Node.Sync.LastError
		return last != "" && st.Node.Sync.LastErrorAt.After(since), "last error: " + last
	})
	return last
}

// hasMedia reports whether an uploaded file is on n.
func (r *rehearsal) hasMedia(n *node, item mediaItem) bool {
	ctx, cancel := ctxFor(30 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcAgent, "test", "-f", mediaPath(item.mxc))
	if err != nil {
		r.t().Fatalf("%s: %v", n, err)
	}
	return res.ExitCode == 0
}

// --- workload ------------------------------------------------------------------

// workloadSince reports what the message workload and the media uploads saw
// in a step.
func (r *rehearsal) workloadSince(step string, from time.Time) {
	if r.wl == nil {
		return
	}
	ok, failed := r.wl.window(from, time.Time{})
	mok, mfailed := r.ml.window(from)
	r.reportf("%s: workload %d messages acknowledged, %d failed%s; media uploads %d ok, %d failed%s", step, ok,
		len(failed), spans(failed), mok, len(mfailed), mediaSpans(mfailed))
}

// spans describes failed sends as time spans of consecutive failures.
func spans(failed []wlSend) string {
	if len(failed) == 0 {
		return ""
	}
	var out []string
	start, end := failed[0].start, failed[0].end
	for _, s := range failed[1:] {
		if s.start.Sub(end) > 2*workloadEvery+workloadSendTimeout/10 {
			out = append(out, fmt.Sprintf("%s-%s (%v)", start.Format("15:04:05.000"), end.Format("15:04:05.000"),
				end.Sub(start).Round(time.Millisecond)))
			start = s.start
		}
		end = s.end
	}
	out = append(out, fmt.Sprintf("%s-%s (%v)", start.Format("15:04:05.000"), end.Format("15:04:05.000"),
		end.Sub(start).Round(time.Millisecond)))
	return " [" + strings.Join(out, ", ") + "; first error: " + failed[0].err + "]"
}

// mediaLoad uploads a small file every few seconds to whichever node's
// /leader answers 200, as the message workload sends.
type mediaLoad struct {
	r      *rehearsal
	mx     *matrixClient
	mu     sync.Mutex
	ups    []mediaUp
	cancel context.CancelFunc
	done   chan struct{}
}

type mediaUp struct {
	at  time.Time
	via string
	mxc string
	err string
}

const mediaEvery = 3 * time.Second

func startMediaLoad(r *rehearsal) *mediaLoad {
	m := &mediaLoad{r: r, mx: &matrixClient{token: r.mx.token, userID: r.mx.userID, hc: &http.Client{Timeout: 10 * time.Second}},
		done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	go m.run(ctx)
	return m
}

func (m *mediaLoad) run(ctx context.Context) {
	defer close(m.done)
	tk := time.NewTicker(mediaEvery)
	defer tk.Stop()
	for i := 1; ; i++ {
		select {
		case <-ctx.Done():
			return
		case <-tk.C:
		}
		up := mediaUp{at: time.Now()}
		target := m.r.wl.route(ctx)
		if target == nil {
			up.err = "no data node announces itself as leader"
		} else {
			up.via = target.id
			m.mx.base = target.synapseURL()
			uctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			mxc, err := m.mx.upload(uctx, fmt.Sprintf("load-%d.bin", i), []byte(fmt.Sprintf("synha rehearsal media load %d\n", i)))
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				up.err = err.Error()
			} else {
				up.mxc = mxc
			}
		}
		m.mu.Lock()
		m.ups = append(m.ups, up)
		m.mu.Unlock()
	}
}

func (m *mediaLoad) stop() {
	if m == nil {
		return
	}
	m.cancel()
	<-m.done
}

func (m *mediaLoad) window(from time.Time) (ok int, failed []mediaUp) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, u := range m.ups {
		if u.at.Before(from) {
			continue
		}
		if u.err == "" {
			ok++
		} else {
			failed = append(failed, u)
		}
	}
	return ok, failed
}

func mediaSpans(failed []mediaUp) string {
	if len(failed) == 0 {
		return ""
	}
	return fmt.Sprintf(" [first at %s: %s; last at %s]", failed[0].at.Format("15:04:05.000"), failed[0].err,
		failed[len(failed)-1].at.Format("15:04:05.000"))
}

// uploads returns every upload of the media load that succeeded before before.
func (m *mediaLoad) uploads(before time.Time) []mediaUp {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []mediaUp
	for _, u := range m.ups {
		if u.err == "" && u.at.Before(before) {
			out = append(out, u)
		}
	}
	return out
}

// mediaComplete waits until every file the media load uploaded so far is on
// both nodes.
func (r *rehearsal) mediaComplete(what string) {
	r.mediaCompleteExcept(what, "", nil)
}

// mediaCompleteExcept is mediaComplete for the files that lost does not
// pick out; those are reported, present or not (why says why they may be
// missing).
func (r *rehearsal) mediaCompleteExcept(what, why string, lost func(mediaUp) bool) {
	var want, maybe []string
	for _, u := range r.ml.uploads(time.Now()) {
		if lost != nil && lost(u) {
			maybe = append(maybe, mediaPath(u.mxc)+" (uploaded via "+u.via+" at "+u.at.Format("15:04:05.000")+")")
		} else {
			want = append(want, mediaPath(u.mxc))
		}
	}
	if len(maybe) > 0 {
		var on []string
		for _, n := range []*node{r.a, r.b} {
			ctx, cancel := ctxFor(30 * time.Second)
			res, err := n.exec(ctx, svcAgent, "find", "/data/media_store/local_content", "-type", "f")
			cancel()
			if err != nil {
				r.t().Fatalf("%s: %v", n, err)
			}
			have := map[string]bool{}
			for _, l := range strings.Fields(res.Stdout) {
				have[l] = true
			}
			var there []string
			for _, m := range maybe {
				there = append(there, fmt.Sprintf("%v", have[strings.Fields(m)[0]]))
			}
			on = append(on, fmt.Sprintf("on %s: %s", n, strings.Join(there, " ")))
		}
		r.reportf("%s: %d files %s, not required:\n    %s\n  present %s", what, len(maybe), why,
			strings.Join(maybe, "\n    "), strings.Join(on, "; "))
	}
	for _, n := range []*node{r.a, r.b} {
		var missing []string
		r.poll(3*time.Minute, fmt.Sprintf("%s: the %d uploaded load files on %s", what, len(want), n), func() (bool, string) {
			ctx, cancel := ctxFor(30 * time.Second)
			defer cancel()
			res, err := n.exec(ctx, svcAgent, "find", "/data/media_store/local_content", "-type", "f")
			if err != nil {
				return false, err.Error()
			}
			have := map[string]bool{}
			for _, l := range strings.Fields(res.Stdout) {
				have[l] = true
			}
			missing = missing[:0]
			for _, p := range want {
				if !have[p] {
					missing = append(missing, p)
				}
			}
			return len(missing) == 0, fmt.Sprintf("%d missing, e.g. %v", len(missing), firstN(missing, 3))
		})
	}
	r.reportf("%s: all %d files of the media load are on both nodes", what, len(want))
}

func firstN(s []string, n int) []string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// --- probes -------------------------------------------------------------------------

// probe polls URLs every probeEvery and records each answer, to measure the
// gaps in a node's /leader 200s and Synapse's health across an upgrade.
type probe struct {
	urls   map[string]string
	mu     sync.Mutex
	log    map[string][]probeSample
	cancel context.CancelFunc
	done   chan struct{}
}

type probeSample struct {
	at time.Time
	ok bool
}

const probeEvery = 100 * time.Millisecond

func startProbe(urls map[string]string) *probe {
	p := &probe{urls: urls, log: map[string][]probeSample{}, done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	go func() {
		defer close(p.done)
		hc := &http.Client{Timeout: time.Second}
		tk := time.NewTicker(probeEvery)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
			}
			for name, u := range p.urls {
				ok := false
				if resp, err := hc.Get(u); err == nil {
					ok = resp.StatusCode == http.StatusOK
					_ = resp.Body.Close()
				}
				p.mu.Lock()
				p.log[name] = append(p.log[name], probeSample{time.Now(), ok})
				p.mu.Unlock()
			}
		}
	}()
	return p
}

// stop ends the probe and describes, per URL, every span without a 200.
func (p *probe) stop() map[string]string {
	p.cancel()
	<-p.done
	out := map[string]string{}
	for name, ss := range p.log {
		var gaps []string
		var from time.Time
		var longest time.Duration
		for _, s := range ss {
			switch {
			case !s.ok && from.IsZero():
				from = s.at
			case s.ok && !from.IsZero():
				d := s.at.Sub(from)
				longest = max(longest, d)
				gaps = append(gaps, fmt.Sprintf("%s for %v", from.Format("15:04:05.000"), d.Round(time.Millisecond)))
				from = time.Time{}
			}
		}
		if !from.IsZero() {
			gaps = append(gaps, fmt.Sprintf("%s until the end", from.Format("15:04:05.000")))
		}
		if len(gaps) == 0 {
			out[name] = fmt.Sprintf("no gap in %d samples", len(ss))
		} else {
			out[name] = fmt.Sprintf("%d gaps, longest %v: %s (%d samples)", len(gaps), longest.Round(time.Millisecond),
				strings.Join(gaps, ", "), len(ss))
		}
	}
	return out
}

// --- 1. bring-up on the old images -------------------------------------------------

func (r *rehearsal) bringUpOld() {
	t, a, b := r.t(), r.a, r.b
	r.createNode(a, true)
	res := a.synhaOK("init", "--yes")
	token := parseToken(res.stdout)
	if token == "" || !strings.Contains(res.stdout, "Initialised node-a: leader at epoch 1") {
		t.Fatalf("unexpected init output:\n%s", res)
	}
	r.epoch, r.leader = 1, a
	a.waitLeader(1)
	r.createNode(b, false)
	for _, n := range []*node{a, b} {
		r.e.waitFor(time.Minute, n.id+": sync sidecar host key", func() (bool, string) {
			ctx, cancel := ctxFor(10 * time.Second)
			defer cancel()
			res, err := n.exec(ctx, svcSSHD, "test", "-s", "/etc/synha-sshd/ssh_host_ed25519_key.pub")
			if err != nil {
				return false, err.Error()
			}
			return res.ExitCode == 0, "not yet"
		})
	}
	res = b.synhaOK("join", "--peer", a.advertised(svcAgent), "--token", token)
	if !strings.Contains(res.stdout, "Joined: node-b is a streaming standby of node-a at epoch 1") {
		t.Fatalf("unexpected join output:\n%s", res)
	}
	b.waitStandby(1)
	r.waitPeers()

	hs := a.execMust(svcAgent, "cat", "/data/homeserver.yaml")
	m := regexp.MustCompile(`(?m)^registration_shared_secret:\s*"?([^"\s]+)"?`).FindStringSubmatch(hs)
	if m == nil {
		t.Fatal("homeserver.yaml has no registration_shared_secret")
	}
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	r.user, r.password = "e2e", randomHex(t, 12)
	r.mx = newMatrixClient(a.synapseURL())
	if err := r.mx.register(ctx, m[1], r.user, r.password); err != nil {
		t.Fatal(err)
	}
	if err := r.mx.login(ctx, r.user, r.password); err != nil {
		t.Fatal(err)
	}
	if err := r.mx.unlimit(ctx); err != nil {
		t.Fatal(err)
	}
	var err error
	if r.room, err = r.mx.createRoom(ctx, "synha rehearsal"); err != nil {
		t.Fatal(err)
	}
	// The workload writes into a room of its own, so that the history of
	// r.room stays what verifyThrough expects.
	if r.wlRoom, err = r.mx.createRoom(ctx, "synha rehearsal workload"); err != nil {
		t.Fatal(err)
	}
	r.sendMessages(5)
	r.pushThrough("old leader, old standby")
	r.configThrough("old leader, old standby")
	r.wl = startWorkload(r.e, r.mx, r.wlRoom)
	r.ml = startMediaLoad(r)
	r.wl.waitAcked(time.Minute, time.Now(), 10, "the workload runs")
	for _, n := range []*node{a, b} {
		r.warnings(n, "on 2342a78")
	}
	r.idle("2342a78 agents on both nodes", idleFor)
}

// --- 2. the standby's upgrade ----------------------------------------------------------

func (r *rehearsal) upgradeStandby() {
	t, a, b := r.t(), r.a, r.b
	files := []string{"/etc/synha/config.yaml", "/var/lib/synha/state.json", "/var/lib/synha/peer.json"}
	before := r.sums(b, files...)
	stateBefore := r.cat(b, "/var/lib/synha/state.json")
	r.reportf("%s before the upgrade: /var/lib/synha: %s; /etc/synha-sshd: %s", b, r.lsDir(b, "/var/lib/synha"),
		r.lsDir(b, "/etc/synha-sshd"))

	took := r.recreate(b, svcAgent, images{r.new.agent, r.old.sshd})
	b.waitStandby(r.epoch)
	a.waitLeader(r.epoch)
	r.reportf("%s: agent recreated with the new image in %v; streaming standby at epoch %d", b, took.Round(time.Millisecond), r.epoch)
	r.warnings(b, "new agent, old sidecar")
	r.pushThrough("new agent and old sidecar on the standby")

	took = r.recreate(b, svcSSHD, r.new)
	r.reportf("%s: sidecar recreated with the new image in %v; marker in place: %v", b, took.Round(time.Millisecond), r.hasMarker(b))
	if !r.hasMarker(b) {
		t.Fatalf("%s: the new agent keeps no receive marker on the standby", b)
	}
	r.pushThrough("old leader into the upgraded standby (old sender, new receiver with the marker)")
	r.configThrough("old leader into the upgraded standby")
	b.waitStandby(r.epoch)
	a.waitLeader(r.epoch)
	r.warnings(b, "after its upgrade")
	r.warnings(a, "(old) beside the upgraded standby")

	after := r.sums(b, files...)
	for _, f := range files {
		r.reportf("%s: %s %s by the upgrade", b, f, map[bool]string{true: "unchanged", false: "CHANGED"}[before[f] == after[f]])
	}
	if before["/etc/synha/config.yaml"] != after["/etc/synha/config.yaml"] {
		t.Errorf("%s: the new agent changed config.yaml", b)
	}
	if stateAfter := r.cat(b, "/var/lib/synha/state.json"); stateAfter != stateBefore {
		r.reportf("%s: state.json before: %s\n    after: %s", b, stateBefore, stateAfter)
	}
	r.reportf("%s after the upgrade: /var/lib/synha: %s; /etc/synha-sshd: %s", b, r.lsDir(b, "/var/lib/synha"),
		r.lsDir(b, "/etc/synha-sshd"))
}

// --- 3. the mixed states ------------------------------------------------------------

func (r *rehearsal) mixedStates() {
	t, a, b := r.t(), r.a, r.b

	// Old agent, new sidecar, with the marker the new agent left.
	r.recreate(b, svcAgent, images{r.old.agent, r.new.sshd})
	b.waitStandby(r.epoch)
	stale := r.hasMarker(b)
	r.reportf("%s: old agent beside the new sidecar; the marker the new agent wrote is still there: %v", b, stale)
	if stale {
		r.pushThrough("old agent, new sidecar, stale marker")
	}

	// The same without a marker: a node whose agent never ran the new code.
	b.execMust(svcAgent, "rm", "-f", "/etc/synha-sshd/receive")
	t0 := time.Now()
	item := r.uploadMedia()
	errText := r.syncErrorSince(t0, 2*time.Minute)
	if r.hasMedia(b, item) {
		t.Fatalf("%s: old agent, new sidecar, no marker: the push was let in", b)
	}
	r.reportf("old agent, new sidecar, no marker: the push into %s is refused (%s not there); %s's sync error: %s",
		b, item.name, a, errText)
	if !strings.Contains(errText, "design D40") {
		r.reportf("NOTE: the old leader's sync error does not carry the forced command's D40 text")
	}
	r.warnings(a, "while its pushes are refused")

	// New agent and new sidecar again: the marker comes back and the
	// refused file arrives.
	r.recreate(b, svcAgent, r.new)
	b.waitStandby(r.epoch)
	t0 = time.Now()
	r.waitMedia(b, item)
	r.reportf("new agent back on %s: marker %v, the refused file arrived %v later", b, r.hasMarker(b), time.Since(t0).Round(time.Second))

	// New agent, old sidecar: the old sidecar takes every push, marker or
	// not (D40 is not enforced by it).
	r.recreate(b, svcSSHD, images{r.new.agent, r.old.sshd})
	r.pushThrough("new agent, old sidecar")
	r.recreate(b, svcSSHD, r.new)
	b.waitStandby(r.epoch)
	a.waitLeader(r.epoch)
	if !r.hasMarker(b) {
		t.Fatalf("%s: no marker at the end of the mixed states", b)
	}
	r.pushThrough("both new on the standby again")
}

// --- 4. the leader's upgrade in place -----------------------------------------------

func (r *rehearsal) upgradeLeader() {
	t, a, b := r.t(), r.a, r.b
	synBefore, err1 := a.inspect(svcSynapse)
	pgBefore, err2 := a.inspect(svcPostgres)
	if err1 != nil || err2 != nil || !synBefore.Running || !pgBefore.Running {
		t.Fatalf("%s: Synapse %v %v, Postgres %v %v before the upgrade", a, synBefore.Running, err1, pgBefore.Running, err2)
	}
	p := startProbe(map[string]string{"/leader": a.leaderURL(), "Synapse /health": a.synapseURL() + "/health"})
	time.Sleep(2 * time.Second)
	from := time.Now()
	took := r.recreate(a, svcAgent, images{r.new.agent, r.old.sshd})
	a.waitLeader(r.epoch)
	time.Sleep(5 * time.Second)
	gaps := p.stop()
	ok, failed := r.wl.window(from, time.Time{})
	synAfter, _ := a.inspect(svcSynapse)
	pgAfter, _ := a.inspect(svcPostgres)
	r.reportf("%s: agent recreated in place in %v; /leader: %s; Synapse /health: %s; workload in the window: %d ok, %d failed%s",
		a, took.Round(time.Millisecond), gaps["/leader"], gaps["Synapse /health"], ok, len(failed), spans(failed))
	r.reportf("%s: Synapse container %s, started %s -> %s, started %s; Postgres %s started %s -> %s started %s; epoch %d",
		a, synBefore.ID[:12], synBefore.StartedAt.Format(time.RFC3339Nano), synAfter.ID[:12], synAfter.StartedAt.Format(time.RFC3339Nano),
		pgBefore.ID[:12], pgBefore.StartedAt.Format(time.RFC3339Nano), pgAfter.ID[:12], pgAfter.StartedAt.Format(time.RFC3339Nano), r.epoch)
	if synAfter.ID != synBefore.ID || !synAfter.StartedAt.Equal(synBefore.StartedAt) || !synAfter.Running {
		t.Errorf("%s: Synapse was restarted or recreated by the agent's upgrade", a)
	}
	if pgAfter.ID != pgBefore.ID || !pgAfter.StartedAt.Equal(pgBefore.StartedAt) || !pgAfter.Running {
		t.Errorf("%s: Postgres was restarted or recreated by the agent's upgrade", a)
	}
	if strings.Contains(a.logsSince(svcAgent, from), d38Line) {
		t.Errorf("%s: the new agent wrote the sequences (a start) although Synapse was running", a)
	}
	r.warnings(a, "new agent, old sidecar")
	r.pushThrough("upgraded leader agent (old sidecar) into the new standby")

	took = r.recreate(a, svcSSHD, r.new)
	r.reportf("%s: sidecar recreated in %v; marker on the leader: %v", a, took.Round(time.Millisecond), r.hasMarker(a))
	r.pushThrough("both nodes new")
	r.configThrough("both nodes new")
	r.pushIntoLeaderRefused()
	r.reportf("a push from %s into the leader %s is refused (see the log line above)", b, a)
	b.waitStandby(r.epoch)
	a.waitLeader(r.epoch)
	r.warnings(a, "after its upgrade")
	r.warnings(b, "after both upgrades")
	r.mediaComplete("after both upgrades")
	r.idle("f6489db agents on both nodes", idleFor)
}

// --- 5. a switchover and back ---------------------------------------------------------

func (r *rehearsal) switchoverAndBack() {
	var switches int
	sw := func(from *node) {
		t := r.t()
		t0 := time.Now()
		r.quietSwitchover(from)
		switches++
		to := r.leader
		logs := to.logsSince(svcAgent, t0)
		var line string
		for _, l := range strings.Split(logs, "\n") {
			if strings.Contains(l, d38Line) {
				line = strings.TrimSpace(l)
			}
		}
		if line == "" {
			t.Errorf("%s: no D38 line in the agent log for the start after the switchover", to)
		}
		ok, failed := r.wl.window(t0, time.Time{})
		r.reportf("switchover %d (%s -> %s) took %v; D38: %s; workload: %d ok, %d failed%s", switches, from, to,
			time.Since(t0).Round(time.Millisecond), line, ok, len(failed), spans(failed))
		r.warnings(to, fmt.Sprintf("after switchover %d, Synapse started by the new agent", switches))
		r.pushIntoLeaderRefused()
		r.pushThrough(fmt.Sprintf("after switchover %d", switches))
		r.configThrough(fmt.Sprintf("after switchover %d", switches))
	}
	switchbackCase{e: r.e, user: r.user, password: r.password, switchover: sw, reportf: r.reportf}.run(r.leader)
	r.sendMessages(3)
	r.verifyThrough(r.leader)
	r.mediaComplete("after the switchover and back")
}

// --- 6. rollback, and the upgrade again -------------------------------------------------

func (r *rehearsal) rollback() {
	t, a, b := r.t(), r.a, r.b
	if r.leader != a {
		t.Fatalf("expected %s to lead", a)
	}
	// The standby first: the sidecar, then the agent (an old agent beside a
	// new sidecar refuses pushes once the marker is gone).
	r.recreate(b, svcSSHD, images{r.new.agent, r.old.sshd})
	r.recreate(b, svcAgent, r.old)
	b.waitStandby(r.epoch)
	r.reportf("%s rolled back: the old agent reads the new one's files; /var/lib/synha: %s; /etc/synha-sshd: %s; state.json: %s",
		b, r.lsDir(b, "/var/lib/synha"), r.lsDir(b, "/etc/synha-sshd"), r.cat(b, "/var/lib/synha/state.json"))
	r.warnings(b, "rolled back")
	r.pushThrough("new leader into the rolled-back standby")

	// The leader in place.
	synBefore, _ := a.inspect(svcSynapse)
	p := startProbe(map[string]string{"/leader": a.leaderURL(), "Synapse /health": a.synapseURL() + "/health"})
	time.Sleep(2 * time.Second)
	r.recreate(a, svcSSHD, images{r.new.agent, r.old.sshd})
	r.recreate(a, svcAgent, r.old)
	a.waitLeader(r.epoch)
	time.Sleep(5 * time.Second)
	gaps := p.stop()
	synAfter, _ := a.inspect(svcSynapse)
	r.reportf("%s rolled back in place: /leader %s; Synapse /health %s; Synapse container kept: %v",
		a, gaps["/leader"], gaps["Synapse /health"], synAfter.ID == synBefore.ID && synAfter.StartedAt.Equal(synBefore.StartedAt))
	r.reportf("%s rolled back: /var/lib/synha: %s; /etc/synha-sshd: %s", a, r.lsDir(a, "/var/lib/synha"), r.lsDir(a, "/etc/synha-sshd"))
	r.warnings(a, "rolled back")
	r.pushThrough("both rolled back")

	// The old code with whatever the new one left: a switchover and back.
	for _, from := range []*node{a, b} {
		t0 := time.Now()
		r.quietSwitchover(from)
		r.pushThrough(fmt.Sprintf("on 2342a78 after the switchover from %s", from))
		r.reportf("on 2342a78: switchover %s -> %s took %v; D38 line logged: %v", from, r.leader, time.Since(t0).Round(time.Millisecond),
			strings.Contains(r.leader.logsSince(svcAgent, t0), d38Line))
	}
	r.verifyThrough(r.leader)

	// The upgrade again, as the runbook says.
	r.recreate(b, svcAgent, images{r.new.agent, r.old.sshd})
	r.recreate(b, svcSSHD, r.new)
	b.waitStandby(r.epoch)
	r.recreate(a, svcAgent, images{r.new.agent, r.old.sshd})
	r.recreate(a, svcSSHD, r.new)
	a.waitLeader(r.epoch)
	r.pushThrough("upgraded again")
	r.mediaComplete("after the rollback and the second upgrade")
}

// --- 7. an unclean promote and rejoin on the new code ---------------------------------

func (r *rehearsal) uncleanPromote() {
	t0 := time.Now()
	r.failoverObserved(t0)
	var lines []string
	for _, n := range []*node{r.a, r.b} {
		lines = append(lines, fmt.Sprintf("%s: %d", n, strings.Count(n.logsSince(svcAgent, t0), d38Line)))
	}
	r.reportf("unclean promote and rejoin: rejoin method %v; D38 lines since: %s", r.rejoinMethods, strings.Join(lines, ", "))
	r.warnings(r.a, "after the rejoin and the switch back")
	r.warnings(r.b, "after the promote and the switch back")
	r.pushIntoLeaderRefused()
	r.pushThrough("after the rejoin")
	// The leader is killed within seconds of t0, and serves again only after
	// the promote, the rejoin and a switchover, minutes later. What it took
	// in the sync interval before the kill was never pushed, and the new
	// leader's next push into it, as a standby, deletes it there
	// (docs/failure-modes.md, "Media since the last sync is missing after an
	// unplanned failover").
	r.mediaCompleteExcept("after the unclean promote", "uploaded on the killed leader in the sync interval before the kill",
		func(u mediaUp) bool {
			return u.via == r.a.id && u.at.After(t0.Add(-35*time.Second)) && u.at.Before(t0.Add(30*time.Second))
		})
}

// failoverObserved is cluster.failoverAndReturn with the files the leader
// took in the sync interval before its death followed throughout: where they
// are after the promote, before the rejoin, after it and after the switch
// back, checked every rehearsalPoll in between, and the old leader's sidecar
// log for the interval in which one disappeared there. Where each file ends
// up is reported: in place, or kept in a node's rescue dir (D42).
func (r *rehearsal) failoverObserved(t0 time.Time) {
	t := r.t()
	a, b := r.a, r.b
	if r.leader != a {
		t.Fatalf("expected %s to be leader", a)
	}
	r.sendMessages(5)
	r.waitReplicated(b)

	// The leader's host dies.
	r.e.mon.note("kill %s", a)
	killed := time.Now()
	ctx := context.Background()
	a.cliMust(ctx, "kill", a.container(svcSynapse), a.container(svcPostgres), a.container(svcAgent), a.container(svcSSHD))
	r.e.waitFor(time.Minute, a.id+": containers down", func() (bool, string) {
		for _, s := range []string{svcSynapse, svcPostgres, svcAgent, svcSSHD} {
			if a.running(s) {
				return false, s + " still running"
			}
		}
		return true, ""
	})
	var atRisk []string
	for _, u := range r.ml.uploads(killed) {
		if u.via == a.id && u.at.After(killed.Add(-35*time.Second)) {
			atRisk = append(atRisk, mediaPath(u.mxc))
		}
	}
	r.reportf("killed %s at %s; the media load's uploads through it in the 35 s before: %d %v", a, killed.Format("15:04:05.000"),
		len(atRisk), atRisk)
	fw := startFileWatch([]*node{a, b}, atRisk)
	check := func(when string) {
		r.reportf("at-risk files %s: %s", when, fw.now())
	}

	// Without the statement that the old leader is down, nothing happens.
	res := b.synha("promote")
	if res.code == 0 || !containsAll(res.output(), "--confirm-old-leader-down", "nothing was changed") {
		t.Fatalf("promote without confirmation against an unreachable leader must fail and change nothing:\n%s", res)
	}
	res = b.synhaOK("promote", "--confirm-old-leader-down")
	want := fmt.Sprintf("Promoted: node-b is leader at epoch %d", r.epoch+1)
	if !strings.Contains(res.stdout, want) {
		t.Fatalf("unexpected promote output, want %q:\n%s", want, res)
	}
	r.epoch++
	r.leader = b
	b.waitLeader(r.epoch)
	r.verifyThrough(b)
	for _, sv := range []string{svcSynapse, svcPostgres, svcAgent, svcSSHD} {
		if starts := r.e.mon.startsSince(a.container(sv), killed); len(starts) > 0 {
			t.Fatalf("%s started again on its own after the kill", a.container(sv))
		}
	}
	r.warnings(b, "after the promote (Synapse started by the new agent)")
	check("after the promote (the old leader is down)")

	// The old leader's host reboots: the engine starts the agent and the
	// sidecar; Synapse and Postgres are left to the agent.
	r.e.mon.note("reboot %s", a)
	a.cliMust(ctx, "start", a.container(svcAgent), a.container(svcSSHD))
	st := a.waitStatus(3*time.Minute, fmt.Sprintf("demoting at epoch %d", r.epoch), func(st agent.StatusReport) (bool, string) {
		if st.Node.Role != "demoting" || st.Node.Epoch != r.epoch {
			return false, fmt.Sprintf("%s at epoch %d", st.Node.Role, st.Node.Epoch)
		}
		return true, ""
	})
	if st.Node.Postgres.Writable || st.Node.Synapse.Running {
		t.Fatalf("%s is demoting but Synapse running %v, Postgres writable %v", a, st.Node.Synapse.Running, st.Node.Postgres.Writable)
	}
	for _, sv := range []string{svcSynapse, svcPostgres} {
		if starts := r.e.mon.startsSince(a.container(sv), killed); len(starts) > 0 {
			t.Fatalf("the returned old leader started %s", a.container(sv))
		}
	}
	r.warnings(a, "back, before the rejoin")
	check("before the rejoin")
	if res := a.synha("status"); res.code != 1 || !strings.Contains(res.stdout, "synha rejoin") {
		t.Fatalf("status on the returned old leader must exit 1 and say to rejoin:\n%s", res)
	}
	if res := a.synha("rejoin"); res.code == 0 || !containsAll(res.output(), "--yes", "nothing was changed") {
		t.Fatalf("rejoin without confirmation must fail and change nothing:\n%s", res)
	}

	r.e.mon.note("rejoin %s", a)
	rejoinAt := time.Now()
	res = a.synhaReachOK("rejoin", "--yes")
	mm := regexp.MustCompile(`method: ([a-z ]+)\)`).FindStringSubmatch(res.stdout)
	if mm == nil {
		t.Fatalf("unexpected rejoin output:\n%s", res)
	}
	r.rejoinMethods = append(r.rejoinMethods, "after failover: "+mm[1])
	a.waitStandby(r.epoch)
	check("after the rejoin")

	r.sendMessages(5)
	r.waitReplicated(a)
	r.e.mon.note("switchover %s -> %s", b, a)
	res = b.synhaReachOK("switchover")
	if !strings.Contains(res.stdout, fmt.Sprintf("Switched over: node-a is leader at epoch %d", r.epoch+1)) {
		t.Fatalf("unexpected switchover output:\n%s", res)
	}
	r.epoch++
	r.leader = a
	a.waitLeader(r.epoch)
	b.waitStandby(r.epoch)
	r.verifyThrough(a)
	r.waitPeers()
	check("after the switch back")
	end := fw.now()
	changes := fw.stop()
	r.reportf("at-risk files, every change seen (checked every %v from the kill):\n    %s", watchEvery,
		strings.Join(changes.lines, "\n    "))
	// D42: a file the new leader's first push deleted on the old leader is
	// kept under the old leader's .synha-rescue; status counts it.
	r.reportf("where the at-risk files end up (in place in /data, kept in /data/.synha-rescue/<stamp>, or absent): %s", end)
	r.warnings(a, "after the switch back (sync.rescued counts what it keeps)")
	for _, gone := range changes.goneOnA {
		ctx, cancel := ctxFor(30 * time.Second)
		lg, _ := a.cli(ctx, "logs", "-t", "--since", gone.from.Add(-2*time.Second).Format(time.RFC3339),
			"--until", gone.to.Add(2*time.Second).Format(time.RFC3339), a.container(svcSSHD))
		cancel()
		r.reportf("%s disappeared on %s between %s and %s (the rejoin began at %s); %s's sidecar log in that interval:\n%s",
			gone.file, a, gone.from.Format("15:04:05.000"), gone.to.Format("15:04:05.000"), rejoinAt.Format("15:04:05.000"),
			a, orNone(strings.TrimSpace(lg.output())))
	}
}

// watchEvery is how often fileWatch looks: one exec per node whose agent
// runs, beside the test's own (see conmonGate).
const watchEvery = 10 * time.Second

// fileWatch checks, every watchEvery, which of some files each node has
// (through its agent, when it runs) and records every change.
type fileWatch struct {
	nodes  []*node
	files  []string
	mu     sync.Mutex
	last   map[string]string // node id + file -> "present", "absent" or "unknown: ..."
	seen   map[string]time.Time
	lines  []string
	gone   []goneFile
	cancel context.CancelFunc
	done   chan struct{}
}

type goneFile struct {
	file     string
	from, to time.Time
}

type watchResult struct {
	lines   []string
	goneOnA []goneFile
}

func startFileWatch(nodes []*node, files []string) *fileWatch {
	fw := &fileWatch{nodes: nodes, files: files, last: map[string]string{}, seen: map[string]time.Time{}, done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	fw.cancel = cancel
	go func() {
		defer close(fw.done)
		for {
			fw.sample()
			select {
			case <-ctx.Done():
				return
			case <-time.After(watchEvery):
			}
		}
	}()
	return fw
}

// look returns, for each file n has, where: "present" in its place, "kept
// in .synha-rescue/<stamp>" when a push deleted or replaced it and n kept it
// (D42), or both. Files it has in neither are not in the map.
func (fw *fileWatch) look(n *node) (map[string]string, error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	script := `for f; do
	[ -f "$f" ] && echo "present $f"
	for k in /data/.synha-rescue/*/"${f#/data/}"; do [ -f "$k" ] && echo "kept $f $k"; done
done; true`
	res, err := n.exec(ctx, svcAgent, append([]string{"sh", "-c", script, "sh"}, fw.files...)...)
	if err != nil {
		return nil, err
	}
	have := map[string]string{}
	add := func(f, where string) {
		if have[f] != "" {
			where = have[f] + ", " + where
		}
		have[f] = where
	}
	for _, l := range strings.Split(res.Stdout, "\n") {
		switch p := strings.Fields(l); {
		case len(p) == 2 && p[0] == "present":
			add(p[1], "present")
		case len(p) == 3 && p[0] == "kept":
			stamp, _, _ := strings.Cut(strings.TrimPrefix(p[2], "/data/.synha-rescue/"), "/")
			add(p[1], "kept in .synha-rescue/"+stamp)
		}
	}
	return have, nil
}

// inPlace reports whether a fileWatch state has the file in its place.
func inPlace(st string) bool { return st == "present" || strings.HasPrefix(st, "present,") }

func (fw *fileWatch) sample() {
	if len(fw.files) == 0 {
		return
	}
	for _, n := range fw.nodes {
		have, err := fw.look(n)
		at := time.Now()
		fw.mu.Lock()
		for _, f := range fw.files {
			st := "absent"
			switch {
			case err != nil:
				st = "unknown (" + err.Error() + ")"
			case have[f] != "":
				st = have[f]
			}
			key := n.id + " " + f
			prev, ok := fw.last[key]
			if !ok || prev != st {
				fw.lines = append(fw.lines, fmt.Sprintf("%s %s %s: %s", at.Format("15:04:05.000"), n.id, f, st))
				if n == fw.nodes[0] && inPlace(prev) && !inPlace(st) && !strings.HasPrefix(st, "unknown") {
					fw.gone = append(fw.gone, goneFile{file: f, from: fw.seen[key], to: at})
				}
			}
			fw.last[key] = st
			if inPlace(st) {
				fw.seen[key] = at
			}
		}
		fw.mu.Unlock()
	}
}

// now describes each node's last known state of the files.
func (fw *fileWatch) now() string {
	fw.sample()
	fw.mu.Lock()
	defer fw.mu.Unlock()
	if len(fw.files) == 0 {
		return "none"
	}
	var out []string
	for _, n := range fw.nodes {
		var sts []string
		for _, f := range fw.files {
			sts = append(sts, fw.last[n.id+" "+f])
		}
		out = append(out, n.id+": "+strings.Join(sts, ", "))
	}
	return strings.Join(out, "; ")
}

func (fw *fileWatch) stop() watchResult {
	fw.cancel()
	<-fw.done
	fw.mu.Lock()
	defer fw.mu.Unlock()
	return watchResult{lines: append([]string(nil), fw.lines...), goneOnA: append([]goneFile(nil), fw.gone...)}
}

// --- 8. the cron backups ----------------------------------------------------------------

func (r *rehearsal) backups() {
	t := r.t()
	for _, n := range []*node{r.a, r.b} {
		ctx, cancel := ctxFor(5 * time.Minute)
		noteExec(n.container(svcPostgres), "test", []string{"pg_dump"})
		noteExec(n.container(svcAgent), "test", []string{"tar", "-czf"})
		dump, derr := exec.CommandContext(ctx, n.h.cli, "exec", n.container(svcPostgres), "pg_dump", "-U", "synapse", "-d", "synapse").Output()
		archive, terr := exec.CommandContext(ctx, n.h.cli, "exec", n.container(svcAgent), "tar", "-czf", "-", "-C", "/",
			"etc/synha", "var/lib/synha").Output()
		cancel()
		if derr != nil || !bytes.Contains(dump, []byte("PostgreSQL database dump complete")) {
			t.Errorf("%s: pg_dump: %v (%d bytes)", n, derr, len(dump))
		}
		if terr != nil {
			t.Errorf("%s: tar of /etc/synha and /var/lib/synha: %v", n, terr)
		}
		list := exec.Command("tar", "-tzf", "-")
		list.Stdin = bytes.NewReader(archive)
		names, lerr := list.Output()
		if lerr != nil {
			t.Errorf("%s: the tar archive does not read back: %v", n, lerr)
		}
		files := strings.Fields(string(names))
		sort.Strings(files)
		r.reportf("%s backups: pg_dump %d bytes, complete %v; tar %d bytes, %d entries: %s", n, len(dump),
			bytes.Contains(dump, []byte("PostgreSQL database dump complete")), len(archive), len(files), strings.Join(files, " "))
	}
}

// --- conmon: the helper processes Podman keeps per container and exec ------------

// The guarded run stops everything when the conmon processes exceed the count
// at its start by 300 (test/tools/guarded-run.sh). On Podman every exec,
// through the API or the CLI, leaves two of them for five minutes. The
// rehearsal's polls (env.waitFor through beforePoll, and rehearsal.poll) wait
// while the count is conmonGateHigh above the start, until it is below
// conmonGateLow, so the test's own execs cannot take it to the limit.
const (
	conmonGateHigh = 200
	conmonGateLow  = 150
	conmonGateMax  = 6 * time.Minute
	// idleFor is how long the test issues no exec to measure what the
	// agents cause on their own: longer than the five minutes an exec's
	// helpers stay, so that the test's are gone at the end.
	idleFor = 6 * time.Minute
)

// conmonCount counts the conmon processes of every user, as the guarded run
// does (pgrep -xc conmon).
func conmonCount() int { return len(conmonPIDs()) }

func conmonPIDs() []int {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}
	var out []int
	for _, d := range ents {
		pid, err := strconv.Atoi(d.Name())
		if err != nil {
			continue
		}
		comm, err := os.ReadFile(filepath.Join("/proc", d.Name(), "comm"))
		if err == nil && strings.TrimSpace(string(comm)) == "conmon" {
			out = append(out, pid)
		}
	}
	return out
}

// conmonGate waits while the conmon processes are conmonGateHigh or more
// above the start, until they are below conmonGateLow above it (at most
// conmonGateMax).
func (r *rehearsal) conmonGate() {
	n := conmonCount()
	if n-r.conmonBase < conmonGateHigh {
		return
	}
	t0 := time.Now()
	r.reportf("THROTTLE: %d conmon processes (%d above the start): the test's polls wait until fewer than %d above",
		n, n-r.conmonBase, conmonGateLow)
	for time.Since(t0) < conmonGateMax {
		time.Sleep(5 * time.Second)
		if n = conmonCount(); n-r.conmonBase < conmonGateLow {
			break
		}
	}
	r.reportf("THROTTLE: the polls resume after %v at %d conmon processes", time.Since(t0).Round(time.Second), n)
}

// conmonCensus describes every conmon process: per container name, the
// container's own (one per running container), the exec sessions still
// running with the command they run, and the helpers of finished execs.
func conmonCensus() map[string]string {
	pids := conmonPIDs()
	children := map[int][]string{}
	ents, _ := os.ReadDir("/proc")
	for _, d := range ents {
		if _, err := strconv.Atoi(d.Name()); err != nil {
			continue
		}
		stat, err := os.ReadFile(filepath.Join("/proc", d.Name(), "stat"))
		if err != nil {
			continue
		}
		// pid (comm) state ppid ...
		st := string(stat)
		i := strings.LastIndexByte(st, ')')
		if i < 0 {
			continue
		}
		f := strings.Fields(st[i+1:])
		if len(f) < 2 {
			continue
		}
		ppid, _ := strconv.Atoi(f[1])
		comm := strings.TrimSpace(st[strings.IndexByte(st, '(')+1 : i])
		children[ppid] = append(children[ppid], comm)
	}
	type tally struct {
		own, finished int
		running       []string
	}
	by := map[string]*tally{}
	for _, pid := range pids {
		raw, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
		if err != nil {
			continue
		}
		args := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
		var ctr, session, name string
		for i := 0; i+1 < len(args); i++ {
			switch args[i] {
			case "-c", "--cid":
				ctr = args[i+1]
			case "-u", "--cuuid":
				session = args[i+1]
			case "-n", "--name":
				name = args[i+1]
			}
		}
		if name == "" {
			name = "(unnamed)"
		}
		tl := by[name]
		if tl == nil {
			tl = &tally{}
			by[name] = tl
		}
		if session == "" || session == ctr {
			tl.own++
			continue
		}
		var cmds []string
		for _, c := range children[pid] {
			if c != "conmon" {
				cmds = append(cmds, c)
			}
		}
		if len(cmds) == 0 {
			tl.finished++
		} else {
			tl.running = append(tl.running, strings.Join(cmds, "+"))
		}
	}
	out := map[string]string{}
	for name, tl := range by {
		out[name] = fmt.Sprintf("%d own, %d exec sessions running %v, %d helpers of finished execs",
			tl.own, len(tl.running), tl.running, tl.finished)
	}
	return out
}

// execEvents counts the engine's exec events per container between from and
// to.
func (r *rehearsal) execEvents(from, to time.Time) map[string]int {
	event := "exec"
	if strings.Contains(r.a.h.cli, "docker") {
		event = "exec_start"
	}
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	res, err := run(ctx, os.Environ(), r.a.h.cli, "events", "--since", from.Format(time.RFC3339), "--until",
		to.Format(time.RFC3339), "--filter", "event="+event, "--format", "{{.Name}}")
	out := map[string]int{}
	if err != nil || res.code != 0 {
		r.reportf("exec events between %s and %s: %v %s", from.Format("15:04:05"), to.Format("15:04:05"), err, res.output())
		return out
	}
	for _, name := range strings.Fields(res.stdout) {
		out[name]++
	}
	return out
}

// idle issues no exec for d, with the workload and the media uploads
// running (HTTP only), and reports the conmon processes over the window and
// at its end by container, and the execs the engine saw: the agents' own,
// since the test issues none and the monitor's psql sessions stay open.
func (r *rehearsal) idle(label string, d time.Duration) {
	from := time.Now()
	lo, hi := 1<<30, 0
	for time.Since(from) < d {
		time.Sleep(15 * time.Second)
		n := conmonCount()
		lo, hi = min(lo, n), max(hi, n)
	}
	to := time.Now()
	n := conmonCount()
	census := conmonCensus()
	events := r.execEvents(from, to)
	var lines []string
	for name, c := range census {
		lines = append(lines, name+": "+c)
	}
	sort.Strings(lines)
	var ev []string
	for name, c := range events {
		ev = append(ev, fmt.Sprintf("%s %d (%.2f per minute)", name, c, float64(c)/to.Sub(from).Minutes()))
	}
	sort.Strings(ev)
	r.reportf("IDLE %s, %v with no exec from the test: conmon processes %d at the end (%d above the test's start), "+
		"between %d and %d over the window; by container:\n    %s\n  exec events in the window: %s",
		label, to.Sub(from).Round(time.Second), n, n-r.conmonBase, lo, hi, strings.Join(lines, "\n    "),
		orNone(strings.Join(ev, ", ")))
}

func orNone(s string) string {
	if s == "" {
		return "none"
	}
	return s
}
