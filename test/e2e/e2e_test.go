//go:build e2e

package e2e

// End-to-end scenarios (tasks 12.1 to 12.4). One two-node cluster is
// brought up once and driven through every scenario in order; each
// scenario starts from the state the previous one leaves, and the
// invariant monitor runs for the whole time and is checked at the end of
// every scenario. A failed scenario stops the run, because later ones
// depend on its end state. Everything is removed at the end, also after a
// failure. SYNHA_E2E_SCENARIOS, a comma-separated list of scenario names,
// runs only those (after BringUp), in the suite's order.

import (
	"context"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

func TestE2EFailover(t *testing.T) {
	e := newEnv(t)
	c := &cluster{e: e, a: e.a, b: e.b}
	scenarios := []struct {
		name string
		run  func()
	}{
		{"BringUp", c.bringUp},
		{"Switchover", c.switchover},
		{"StreamPositionsAfterSwitchback", c.streamPositionsAfterSwitchback},
		{"FailoverAndReturn", c.failoverAndReturn},
		{"RescueAfterFailover", c.rescueAfterFailover},
		{"PartitionForcedPromoteHeal", c.partition},
		{"Refusals", c.refusals},
	}
	selected := scenarioSelector()
	for _, s := range scenarios {
		if !selected(s.name) {
			e.logf("scenario %s not selected (SYNHA_E2E_SCENARIOS)", s.name)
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
				e.logf("scenario %s passed in %v", s.name, time.Since(start).Round(time.Second))
			}
		})
		if !ok {
			t.Fatalf("scenario %s failed; the later scenarios start from its end state and are not run", s.name)
		}
	}
	e.mon.check(t, "end of run")
}

// use makes t the test that helpers report to, until restore is called.
func (e *env) use(t *testing.T) (restore func()) {
	prev := e.t
	e.t = t
	return func() { e.t = prev }
}

type mediaItem struct {
	name    string
	mxc     string
	content []byte
}

type cluster struct {
	e      *env
	a, b   *node
	epoch  uint64
	leader *node

	mx       *matrixClient
	user     string
	password string
	room     string
	sent     []string
	media    []mediaItem

	rejoinMethods []string
}

func (c *cluster) t() *testing.T { return c.e.t }

// --- 12.1 bring-up ------------------------------------------------------------------

func (c *cluster) bringUp() {
	t, a, b := c.t(), c.a, c.b

	a.createFirstNode()

	// init refuses a Synapse container that something else would start.
	if a.setRestart(svcSynapse, "always") {
		r := a.synha("init", "--yes")
		if r.code == 0 || !strings.Contains(r.output(), "restart policy") {
			t.Fatalf("init with Synapse restart: always must be refused naming the restart policy:\n%s", r)
		}
		if st := a.mustStatus(); st.Node.Role != "uninitialized" {
			t.Fatalf("a refused init changed the role to %s", st.Node.Role)
		}
		a.setRestart(svcSynapse, "no")
	}

	// The same holds for Postgres: a database the engine restarts on its own
	// could come back as a writable primary on an old leader.
	if a.setRestart(svcPostgres, "always") {
		r := a.synha("init", "--yes")
		if r.code == 0 || !strings.Contains(r.output(), "Postgres container") || !strings.Contains(r.output(), "restart policy") {
			t.Fatalf("init with Postgres restart: always must be refused naming the container and policy:\n%s", r)
		}
		if st := a.mustStatus(); st.Node.Role != "uninitialized" {
			t.Fatalf("a refused init changed the role to %s", st.Node.Role)
		}
		a.setRestart(svcPostgres, "no")
	}

	r := a.synhaOK("init", "--yes")
	token := parseToken(r.stdout)
	if token == "" || !strings.Contains(r.stdout, "Initialised node-a: leader at epoch 1") {
		t.Fatalf("unexpected init output:\n%s", r)
	}
	c.epoch, c.leader = 1, a
	a.waitLeader(1)
	if r := a.synha("status"); r.code != 0 {
		t.Fatalf("status on the healthy first node must exit 0:\n%s", r)
	}
	c.assertLeaderEndpoints()

	b.createStandbyNode()
	for _, n := range []*node{a, b} {
		c.e.waitFor(time.Minute, n.id+": sync sidecar host key", func() (bool, string) {
			ctx, cancel := ctxFor(10 * time.Second)
			defer cancel()
			res, err := n.exec(ctx, svcSSHD, "test", "-s", "/etc/synha-sshd/ssh_host_ed25519_key.pub")
			if err != nil {
				return false, err.Error()
			}
			return res.ExitCode == 0, "not yet"
		})
	}
	r = b.synhaOK("join", "--peer", a.advertised(svcAgent), "--token", token)
	if !strings.Contains(r.stdout, "Joined: node-b is a streaming standby of node-a at epoch 1") {
		t.Fatalf("unexpected join output:\n%s", r)
	}
	b.waitStandby(1)
	if b.running(svcSynapse) {
		t.Fatal("Synapse runs on the standby after join")
	}
	c.waitPeers()
	c.assertLeaderEndpoints()

	// A Matrix user and room on the leader.
	hs := a.execMust(svcAgent, "cat", "/data/homeserver.yaml")
	m := regexp.MustCompile(`(?m)^registration_shared_secret:\s*"?([^"\s]+)"?`).FindStringSubmatch(hs)
	if m == nil {
		t.Fatal("homeserver.yaml has no registration_shared_secret")
	}
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	c.user, c.password = "e2e", randomHex(t, 12)
	c.mx = newMatrixClient(a.synapseURL())
	if err := c.mx.register(ctx, m[1], c.user, c.password); err != nil {
		t.Fatal(err)
	}
	if err := c.mx.login(ctx, c.user, c.password); err != nil {
		t.Fatal(err)
	}
	if err := c.mx.unlimit(ctx); err != nil {
		t.Fatal(err)
	}
	room, err := c.mx.createRoom(ctx, "synha e2e")
	if err != nil {
		t.Fatal(err)
	}
	c.room = room
	c.e.logf("Matrix user %s, room %s", c.mx.userID, c.room)
	c.pushIntoLeaderRefused()
	c.freshStandbyKeepsNothing()
}

// pushIntoLeaderRefused checks D40 on the real sidecars: the standby's agent
// lets pushes in (its receive marker is there), and a push from the standby
// into the leader, with the standby's own sync key and pinned host key,
// reaches the leader's forced command and is refused there. The media and
// config checks (waitMediaOn, assertConfigEqual) are the real pushes that
// are let in.
func (c *cluster) pushIntoLeaderRefused() {
	t := c.t()
	leader, standby := c.leader, c.a
	if leader == c.a {
		standby = c.b
	}
	c.e.waitFor(time.Minute, standby.id+": receive marker", func() (bool, string) {
		ctx, cancel := ctxFor(10 * time.Second)
		defer cancel()
		res, err := standby.exec(ctx, svcAgent, "test", "-f", "/etc/synha-sshd/receive")
		if err != nil {
			return false, err.Error()
		}
		return res.ExitCode == 0, "not there"
	})
	target := standby.mustStatus().Node.Sync.Target
	host, port, err := net.SplitHostPort(target)
	if err != nil {
		t.Fatalf("%s: sync target %q: %v", standby, target, err)
	}
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	res, err := standby.exec(ctx, svcAgent, "ssh", "-i", "/etc/synha/sync_ed25519", "-p", port,
		"-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "UserKnownHostsFile=/var/lib/synha/sync_known_hosts",
		"-o", "ConnectTimeout=10", "root@"+host, "rsync", "--server", "-logDtpre.iLsfxCIvu", ".", "./")
	if err != nil {
		t.Fatalf("%s: ssh into %s's sidecar: %v", standby, leader, err)
	}
	out := res.Stdout + res.Stderr
	if res.ExitCode == 0 || !containsAll(out, "refusing to write", "design D40") {
		t.Fatalf("a push from %s into the leader %s was not refused by its forced command (exit %d):\n%s",
			standby, leader, res.ExitCode, out)
	}
	c.e.logf("a push from %s into the leader %s is refused: %s", standby, leader, strings.TrimSpace(out))
}

// waitPeers waits until each node's status shows the other as reachable,
// in the role the cluster expects.
func (c *cluster) waitPeers() {
	for _, n := range []*node{c.a, c.b} {
		want := "standby"
		if n != c.leader {
			want = "leader"
		}
		n.waitStatus(time.Minute, "peer shown as "+want, func(r agent.StatusReport) (bool, string) {
			p := r.Peer
			switch {
			case p == nil:
				return false, "no peer in status"
			case !p.Reachable || p.State == nil:
				return false, "peer unreachable: " + p.Error
			case p.NodeID != n.peer.id || p.State.Role != want || p.State.Epoch != c.epoch:
				return false, fmt.Sprintf("peer %s is %s at epoch %d", p.NodeID, p.State.Role, p.State.Epoch)
			}
			return true, ""
		})
	}
}

// assertLeaderEndpoints checks the unauthenticated /leader endpoint that a
// reverse proxy health-checks, through each node's published port.
func (c *cluster) assertLeaderEndpoints() {
	t := c.t()
	for _, n := range []*node{c.a, c.b} {
		if n.envVars == nil {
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
			t.Fatalf("%s: /leader = %d on a non-leader, want 503", n, code)
		}
	}
}

// --- messages and media -----------------------------------------------------------

func (c *cluster) sendMessages(n int) {
	t := c.t()
	ctx, cancel := ctxFor(2 * time.Minute)
	defer cancel()
	c.mx.base = c.leader.synapseURL()
	for range n {
		body := fmt.Sprintf("e2e message %03d", len(c.sent)+1)
		if _, err := c.mx.send(ctx, c.room, body); err != nil {
			t.Fatalf("send through %s: %v", c.leader, err)
		}
		c.sent = append(c.sent, body)
	}
	c.e.logf("sent %d messages through %s (total %d)", n, c.leader, len(c.sent))
}

func (c *cluster) uploadMedia() mediaItem {
	t := c.t()
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	c.mx.base = c.leader.synapseURL()
	item := mediaItem{name: fmt.Sprintf("file-%d.bin", len(c.media)+1)}
	item.content = []byte(fmt.Sprintf("synha e2e media %d %s\n", len(c.media)+1, randomHex(t, 512)))
	mxc, err := c.mx.upload(ctx, item.name, item.content)
	if err != nil {
		t.Fatalf("upload through %s: %v", c.leader, err)
	}
	item.mxc = mxc
	c.media = append(c.media, item)
	c.e.logf("uploaded %s as %s through %s", item.name, mxc, c.leader)
	return item
}

// mediaPath is where Synapse stores local media.
func mediaPath(mxc string) string {
	id := mxc[strings.LastIndex(mxc, "/")+1:]
	return fmt.Sprintf("/data/media_store/local_content/%s/%s/%s", id[:2], id[2:4], id[4:])
}

// waitMediaOn waits until file sync has copied the media file to n.
func (c *cluster) waitMediaOn(n *node, item mediaItem) {
	c.e.waitFor(2*time.Minute, fmt.Sprintf("%s synced to %s", item.name, n), func() (bool, string) {
		ctx, cancel := ctxFor(10 * time.Second)
		defer cancel()
		res, err := n.exec(ctx, svcAgent, "test", "-f", mediaPath(item.mxc))
		if err != nil {
			return false, err.Error()
		}
		return res.ExitCode == 0, "not there yet"
	})
}

// verifyThrough checks, through the leader's Synapse, that every message
// sent so far is in the room in order and every media file is intact.
func (c *cluster) verifyThrough(n *node) {
	t := c.t()
	ctx, cancel := ctxFor(3 * time.Minute)
	defer cancel()
	c.mx.base = n.synapseURL()
	c.e.waitFor(2*time.Minute, n.id+": Synapse answers on its published port", func() (bool, string) {
		if err := c.mx.health(ctx); err != nil {
			return false, err.Error()
		}
		return true, ""
	})
	got, err := c.mx.history(ctx, c.room)
	if err != nil {
		t.Fatalf("%s: %v", n, err)
	}
	if !slices.Equal(got, c.sent) {
		t.Fatalf("%s: room history has %d messages, want %d:\n got %q\nwant %q", n, len(got), len(c.sent), got, c.sent)
	}
	for _, item := range c.media {
		data, err := c.mx.download(ctx, item.mxc)
		if err != nil {
			t.Fatalf("%s: %v", n, err)
		}
		if string(data) != string(item.content) {
			t.Fatalf("%s: %s differs from what was uploaded (%d bytes, want %d)", n, item.name, len(data), len(item.content))
		}
	}
	c.e.logf("%s serves all %d messages and %d media files", n, len(c.sent), len(c.media))
}

// waitReplicated waits until the newest message is in n's database.
func (c *cluster) waitReplicated(n *node) {
	last := c.sent[len(c.sent)-1]
	q := fmt.Sprintf(`SELECT count(*) FROM event_json WHERE room_id = '%s' AND json LIKE '%%"body":"%s"%%'`, c.room, last)
	c.e.waitFor(2*time.Minute, fmt.Sprintf("%q replicated to %s", last, n), func() (bool, string) {
		out, err := n.sql(q)
		if err != nil {
			return false, err.Error()
		}
		return out == "1", "count " + out
	})
}

// assertConfigEqual checks that the synced configuration set is identical
// on both nodes.
func (c *cluster) assertConfigEqual() {
	t := c.t()
	files := []string{"/data/homeserver.yaml", "/data/" + serverName + ".signing.key", "/data/" + serverName + ".log.config"}
	da, db := c.a.fileDigests(files...), c.b.fileDigests(files...)
	for _, f := range files {
		if da[f] == "" || da[f] != db[f] {
			t.Fatalf("%s differs between the nodes: %s %q, %s %q", f, c.a, da[f], c.b, db[f])
		}
	}
}

// --- 12.2 switchover ------------------------------------------------------------------

func (c *cluster) switchover() {
	c.switchoverWithTraffic()
	c.switchoverWithTraffic()
	c.switchoversKeepNothing()
}

// switchoverWithTraffic writes messages and media on the leader, waits for
// one file sync, writes more, and switches over at once: the new leader
// must have all of it.
func (c *cluster) switchoverWithTraffic() {
	t := c.t()
	old := c.leader
	c.sendMessages(10)
	first := c.uploadMedia()
	c.waitMediaOn(old.peer, first)
	c.sendMessages(5)
	c.uploadMedia()

	c.e.mon.note("switchover %s -> %s", old, old.peer)
	r := old.synhaReachOK("switchover")
	want := fmt.Sprintf("Switched over: %s is leader at epoch %d; %s is a streaming standby", old.peer.id, c.epoch+1, old.id)
	if !strings.Contains(r.stdout, want) {
		t.Fatalf("unexpected switchover output, want %q:\n%s", want, r)
	}
	c.epoch++
	c.leader = old.peer
	c.leader.waitLeader(c.epoch)
	old.waitStandby(c.epoch)
	c.verifyThrough(c.leader)
	c.assertConfigEqual()
	c.waitPeers()
	c.assertLeaderEndpoints()
}

// --- stream positions after a switchover and back ----------------------------------

// streamPositionsAfterSwitchback switches over and back with the to-device
// stream idle on the peer (sequences_e2e_test.go).
func (c *cluster) streamPositionsAfterSwitchback() {
	switchbackCase{e: c.e, user: c.user, password: c.password, switchover: c.quietSwitchover, reportf: c.e.logf}.run(c.leader)
}

// quietSwitchover runs `synha switchover` on from, which must lead, and
// waits until its peer leads and from streams from it.
func (c *cluster) quietSwitchover(from *node) {
	t := c.t()
	if c.leader != from {
		t.Fatalf("switchover from %s, but %s leads", from, c.leader)
	}
	c.e.mon.note("switchover %s -> %s", from, from.peer)
	r := from.synhaReachOK("switchover")
	want := fmt.Sprintf("Switched over: %s is leader at epoch %d", from.peer.id, c.epoch+1)
	if !strings.Contains(r.stdout, want) {
		t.Fatalf("unexpected switchover output, want %q:\n%s", want, r)
	}
	c.epoch++
	c.leader = from.peer
	c.leader.waitLeader(c.epoch)
	from.waitStandby(c.epoch)
	c.waitPeers()
}

// --- 12.3 failover and return ------------------------------------------------------------

func (c *cluster) failoverAndReturn() {
	t := c.t()
	a, b := c.a, c.b
	if c.leader != a {
		t.Fatalf("expected %s to be leader", a)
	}
	c.sendMessages(5)
	c.waitReplicated(b)

	// The leader's host dies.
	c.e.mon.note("kill %s", a)
	killed := time.Now()
	ctx := context.Background()
	a.cliMust(ctx, "kill", a.container(svcSynapse), a.container(svcPostgres), a.container(svcAgent), a.container(svcSSHD))
	c.e.waitFor(time.Minute, a.id+": containers down", func() (bool, string) {
		for _, s := range []string{svcSynapse, svcPostgres, svcAgent, svcSSHD} {
			if a.running(s) {
				return false, s + " still running"
			}
		}
		return true, ""
	})

	// Without the statement that the old leader is down, nothing happens.
	r := b.synha("promote")
	if r.code == 0 || !containsAll(r.output(), "--confirm-old-leader-down", "nothing was changed") {
		t.Fatalf("promote without confirmation against an unreachable leader must fail and change nothing:\n%s", r)
	}
	if st := b.mustStatus(); st.Node.Role != "standby" || st.Node.Epoch != c.epoch {
		t.Fatalf("the refused promote changed %s to %s at epoch %d", b, st.Node.Role, st.Node.Epoch)
	}
	r = b.synhaOK("promote", "--confirm-old-leader-down")
	want := fmt.Sprintf("Promoted: node-b is leader at epoch %d", c.epoch+1)
	if !strings.Contains(r.stdout, want) {
		t.Fatalf("unexpected promote output, want %q:\n%s", want, r)
	}
	c.epoch++
	c.leader = b
	b.waitLeader(c.epoch)
	// Replication was waited for before the kill, so nothing may be lost.
	c.verifyThrough(b)
	for _, s := range []string{svcSynapse, svcPostgres, svcAgent, svcSSHD} {
		if starts := c.e.mon.startsSince(a.container(s), killed); len(starts) > 0 {
			t.Fatalf("%s started again on its own after the kill", a.container(s))
		}
	}

	// The old leader's host reboots: the engine starts what has a restart
	// policy (the agent and the sidecar); Synapse and Postgres have
	// restart "no" and are left to the agent.
	c.e.mon.note("reboot %s", a)
	a.cliMust(ctx, "start", a.container(svcAgent), a.container(svcSSHD))
	st := a.waitStatus(3*time.Minute, fmt.Sprintf("demoting at epoch %d", c.epoch), func(r agent.StatusReport) (bool, string) {
		if r.Node.Role != "demoting" || r.Node.Epoch != c.epoch {
			return false, fmt.Sprintf("%s at epoch %d", r.Node.Role, r.Node.Epoch)
		}
		return true, ""
	})
	if st.Node.Postgres.Writable || st.Node.Synapse.Running {
		t.Fatalf("%s is demoting but Synapse running %v, Postgres writable %v", a, st.Node.Synapse.Running, st.Node.Postgres.Writable)
	}
	r = a.synha("status")
	if r.code != 1 || !strings.Contains(r.stdout, "synha rejoin") {
		t.Fatalf("status on the returned old leader must exit 1 and say to rejoin:\n%s", r)
	}
	for _, s := range []string{svcSynapse, svcPostgres} {
		if starts := c.e.mon.startsSince(a.container(s), killed); len(starts) > 0 {
			t.Fatalf("the returned old leader started %s", a.container(s))
		}
	}

	// rejoin needs its confirmation.
	r = a.synha("rejoin")
	if r.code == 0 || !containsAll(r.output(), "--yes", "nothing was changed") {
		t.Fatalf("rejoin without confirmation must fail and change nothing:\n%s", r)
	}
	c.e.mon.note("rejoin %s", a)
	r = a.synhaReachOK("rejoin", "--yes")
	mm := regexp.MustCompile(`method: ([a-z ]+)\)`).FindStringSubmatch(r.stdout)
	if mm == nil {
		t.Fatalf("unexpected rejoin output:\n%s", r)
	}
	c.rejoinMethods = append(c.rejoinMethods, "after failover: "+mm[1])
	c.e.logf("rejoin after failover used: %s", mm[1])
	a.waitStandby(c.epoch)

	c.sendMessages(5)
	c.waitReplicated(a)

	c.e.mon.note("switchover %s -> %s", b, a)
	r = b.synhaReachOK("switchover")
	if !strings.Contains(r.stdout, fmt.Sprintf("Switched over: node-a is leader at epoch %d", c.epoch+1)) {
		t.Fatalf("unexpected switchover output:\n%s", r)
	}
	c.epoch++
	c.leader = a
	a.waitLeader(c.epoch)
	b.waitStandby(c.epoch)
	c.verifyThrough(a)
	c.waitPeers()
}

// --- partition, forced promote, heal -------------------------------------------------------

func (c *cluster) partition() {
	t := c.t()
	a, b := c.a, c.b
	if c.e.topology != "link" {
		t.Skip("the host topology cannot cut the link without root")
	}
	if c.leader != a {
		t.Fatalf("expected %s to be leader", a)
	}
	c.sendMessages(3)
	c.waitReplicated(b)

	endWindow := c.e.mon.expect("operator-forced promotion while the old leader is partitioned")
	c.e.mon.note("cut the link of %s", a)
	a.detachLink(svcAgent, svcPostgres, svcSSHD)

	r := b.synha("promote")
	if r.code == 0 || !containsAll(r.output(), "--confirm-old-leader-down", "nothing was changed") {
		t.Fatalf("promote without confirmation across a partition must fail:\n%s", r)
	}
	r = b.synhaOK("promote", "--confirm-old-leader-down")
	if !strings.Contains(r.stdout, fmt.Sprintf("Promoted: node-b is leader at epoch %d", c.epoch+1)) {
		t.Fatalf("unexpected promote output:\n%s", r)
	}
	oldEpoch := c.epoch
	c.epoch++
	c.leader = b
	b.waitLeader(c.epoch)

	// The cut-off old leader cannot know and keeps serving (a standby going
	// offline must not take the service down).
	if !c.e.mon.synapseRunning(a) {
		t.Fatalf("%s stopped Synapse although it could not see the promotion", a)
	}
	if st := a.mustStatus(); st.Node.Role != "leader" || st.Node.Epoch != oldEpoch {
		t.Fatalf("%s is %s at epoch %d during the partition", a, st.Node.Role, st.Node.Epoch)
	}

	c.e.mon.note("heal the link of %s", a)
	healed := time.Now()
	a.attachLink(svcAgent, svcPostgres, svcSSHD)
	bound := pollInterval + stopTimeout + 15*time.Second
	var stopped time.Time
	c.e.waitFor(bound+time.Minute, a.id+": Synapse stopped after the heal", func() (bool, string) {
		at, ok := c.e.mon.synapseStoppedAt(a)
		if !ok || at.Before(healed) {
			return false, "still running"
		}
		stopped = at
		return true, ""
	})
	took := stopped.Sub(healed)
	c.e.logf("%s stopped Synapse %v after the heal (bound %v)", a, took.Round(time.Millisecond), bound)
	if took > bound {
		t.Errorf("%s took %v to stop Synapse after the heal; bound is fencing.poll_interval + synapse.stop_timeout + margin = %v", a, took, bound)
	}
	st := a.waitStatus(2*time.Minute, fmt.Sprintf("demoting at epoch %d", c.epoch), func(r agent.StatusReport) (bool, string) {
		if r.Node.Role != "demoting" || r.Node.Epoch != c.epoch || r.Node.Postgres.Writable {
			return false, fmt.Sprintf("%s at epoch %d, postgres writable %v", r.Node.Role, r.Node.Epoch, r.Node.Postgres.Writable)
		}
		return true, ""
	})
	_ = st
	c.e.waitFor(time.Minute, "monitor sees the old leader's Postgres not writable", func() (bool, string) {
		c.e.mon.mu.Lock()
		defer c.e.mon.mu.Unlock()
		return c.e.mon.writable[a.name].cur == nil, "still writable"
	})
	endWindow()
	if exp := c.e.mon.check(t, "partition"); len(exp) == 0 {
		t.Errorf("the forced promotion during the partition produced no dual-writer interval; the monitor did not see it")
	}

	r = a.synhaReachOK("rejoin", "--yes")
	if mm := regexp.MustCompile(`method: ([a-z ]+)\)`).FindStringSubmatch(r.stdout); mm != nil {
		c.rejoinMethods = append(c.rejoinMethods, "after partition: "+mm[1])
	}
	a.waitStandby(c.epoch)
	c.verifyThrough(b)
	c.waitPeers()
}

// --- refusals ---------------------------------------------------------------------------

func (c *cluster) refusals() {
	t := c.t()
	a, b := c.a, c.b
	if c.leader != b {
		// The partition scenario leaves node B leading; where it is skipped
		// (the host topology cannot cut the link) get there by switchover.
		c.switchoverWithTraffic()
	}
	if c.leader != b {
		t.Fatalf("expected %s to be leader", b)
	}
	c.pushIntoLeaderRefused()

	// promote on a streaming standby against a healthy leader: it asks for
	// confirmation, and with it hands over without a file sync.
	r := a.synha("promote")
	if r.code == 0 || !containsAll(r.output(), "--yes", "will be stopped and this node takes over") {
		t.Fatalf("promote on a streaming standby must ask for confirmation:\n%s", r)
	}
	if st := a.mustStatus(); st.Node.Role != "standby" || st.Node.Epoch != c.epoch {
		t.Fatalf("an unconfirmed promote changed %s to %s at epoch %d", a, st.Node.Role, st.Node.Epoch)
	}
	if !c.e.mon.synapseRunning(b) {
		t.Fatalf("an unconfirmed promote stopped Synapse on the leader %s", b)
	}
	c.e.mon.note("confirmed promote on %s against the healthy leader %s", a, b)
	r = a.synhaOK("promote", "--yes")
	if !containsAll(r.stdout, fmt.Sprintf("Promoted: node-a is leader at epoch %d", c.epoch+1), "old leader: demoted") {
		t.Fatalf("unexpected promote output:\n%s", r)
	}
	c.epoch++
	c.leader = a
	a.waitLeader(c.epoch)
	b.waitStatus(2*time.Minute, "demoted by the takeover", func(r agent.StatusReport) (bool, string) {
		if r.Node.Role != "demoting" || r.Node.Epoch != c.epoch || r.Node.Synapse.Running || r.Node.Postgres.Writable {
			return false, fmt.Sprintf("%s at epoch %d", r.Node.Role, r.Node.Epoch)
		}
		return true, ""
	})
	c.verifyThrough(a)

	// promote on a stale node (demoting) against a healthy leader is
	// refused, even with every confirmation, and the leader keeps serving.
	before := time.Now()
	r = b.synha("promote", "--yes", "--confirm-old-leader-down")
	if r.code == 0 || !containsAll(r.output(), "not an up-to-date replica", "switchover", "rejoin", "Nothing was changed") {
		t.Fatalf("promote on a demoting node against a healthy leader must be refused:\n%s", r)
	}
	if st := b.mustStatus(); st.Node.Role != "demoting" || st.Node.Epoch != c.epoch {
		t.Fatalf("the refused promote changed %s to %s at epoch %d", b, st.Node.Role, st.Node.Epoch)
	}
	if !c.e.mon.synapseRunning(a) {
		t.Fatalf("the refused promote stopped Synapse on the leader %s", a)
	}
	if at, ok := c.e.mon.synapseStoppedAt(a); ok && at.After(before) {
		t.Fatalf("the refused promote stopped Synapse on the leader %s", a)
	}
	a.waitLeader(c.epoch)

	r = b.synhaReachOK("rejoin", "--yes")
	if mm := regexp.MustCompile(`method: ([a-z ]+)\)`).FindStringSubmatch(r.stdout); mm != nil {
		c.rejoinMethods = append(c.rejoinMethods, "after takeover: "+mm[1])
	}
	b.waitStandby(c.epoch)

	// switchover while the standby is down fails preflight and Synapse
	// keeps running on the leader.
	c.e.mon.note("stop the standby %s", b)
	ctx := context.Background()
	b.cliMust(ctx, "stop", "-t", "30", b.container(svcAgent), b.container(svcPostgres))
	before = time.Now()
	r = a.synha("switchover")
	if r.code == 0 || !strings.Contains(r.output(), "preflight") {
		t.Fatalf("switchover with the standby down must fail preflight:\n%s", r)
	}
	if !c.e.mon.synapseRunning(a) {
		t.Fatalf("the failed switchover stopped Synapse on %s", a)
	}
	if at, ok := c.e.mon.synapseStoppedAt(a); ok && at.After(before) {
		t.Fatalf("the failed switchover stopped Synapse on %s", a)
	}
	a.waitLeader(c.epoch)
	c.e.mon.note("start the standby %s", b)
	b.cliMust(ctx, "start", b.container(svcAgent))
	b.waitStandby(c.epoch)

	// A Synapse container that something else would start is reported.
	if a.setRestart(svcSynapse, "always") {
		a.waitStatus(time.Minute, "reports the misconfigured Synapse container", func(r agent.StatusReport) (bool, string) {
			if r.Node.Synapse.Misconfigured == "" || !slices.ContainsFunc(r.Warnings, func(w agent.Warning) bool {
				return strings.Contains(w.Message, "restart")
			}) {
				return false, "not reported"
			}
			return true, ""
		})
		if r := a.synha("status"); !strings.Contains(r.stdout, "MISCONFIGURED") {
			t.Fatalf("status does not show the misconfigured Synapse container:\n%s", r)
		}
		if !c.e.mon.synapseRunning(a) {
			t.Fatalf("the misconfigured but legitimate leader's Synapse was stopped")
		}
		a.setRestart(svcSynapse, "no")
		a.waitStatus(time.Minute, "misconfiguration cleared", func(r agent.StatusReport) (bool, string) {
			return r.Node.Synapse.Misconfigured == "", r.Node.Synapse.Misconfigured
		})
	}
	a.waitLeader(c.epoch)
	c.verifyThrough(a)
	c.e.logf("rejoin methods: %s", strings.Join(c.rejoinMethods, "; "))
}
