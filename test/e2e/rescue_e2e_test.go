//go:build e2e

package e2e

// The rescue window (design D42) on the real sidecars. A node that served
// and takes pushes again keeps, for sync.rescue_window, what the other
// node's pushes delete or replace, under .synha-rescue in its sync root:
// media uploaded to the old leader in its last sync interval is deleted
// there by the new leader's first push, and is kept. A fresh standby never
// served and keeps nothing; a planned switchover deletes nothing, so the
// windows it opens keep nothing either.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
)

// rescueDir is the rescue dir of the suite's nodes (sync.root /data).
const rescueDir = "/data/" + filesync.RescueDirName

// rescuePoll is how often the waits of these checks look: every look is an
// exec, which leaves helper processes behind for five minutes on Podman.
const rescuePoll = 2 * time.Second

var stampRE = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z\.[0-9]+$`)

// keptFile is one regular file under a node's rescue dir.
type keptFile struct {
	stamp string // the push's directory, directly under rescueDir
	rel   string // its path under the stamp: the path it had under /data
	mode  string // as stat %a prints it
	owner string // uid:gid
}

func (k keptFile) String() string {
	return fmt.Sprintf("%s/%s (mode %s, owner %s)", k.stamp, k.rel, k.mode, k.owner)
}

// rescueContents lists n's rescue dir through its agent: whether it exists,
// the entries directly in it, and every regular file below them.
func rescueContents(n *node) (exists bool, entries []string, files []keptFile, err error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	script := `d=` + rescueDir + `
[ -d "$d" ] || exit 0
echo dir
for s in "$d"/* "$d"/.[!.]* "$d"/..?*; do
	{ [ -e "$s" ] || [ -L "$s" ]; } || continue
	echo "entry ${s#"$d"/}"
done
find "$d" -mindepth 2 -type f -exec stat -c 'file %a %u:%g %n' {} \;`
	res, err := n.exec(ctx, svcAgent, "sh", "-c", script)
	if err == nil {
		err = res.Err()
	}
	if err != nil {
		return false, nil, nil, fmt.Errorf("list %s: %w", rescueDir, err)
	}
	for _, l := range strings.Split(res.Stdout, "\n") {
		switch {
		case l == "dir":
			exists = true
		case strings.HasPrefix(l, "entry "):
			entries = append(entries, strings.TrimPrefix(l, "entry "))
		case strings.HasPrefix(l, "file "):
			f := strings.SplitN(l, " ", 4)
			if len(f) != 4 {
				return exists, entries, files, fmt.Errorf("unexpected line %q", l)
			}
			stamp, rel, _ := strings.Cut(strings.TrimPrefix(f[3], rescueDir+"/"), "/")
			files = append(files, keptFile{stamp: stamp, rel: rel, mode: f[1], owner: f[2]})
		}
	}
	return exists, entries, files, nil
}

// receiveMarker reads n's D40 receive marker; ok is false when there is none.
func receiveMarker(n *node) (m filesync.Receive, ok bool, err error) {
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcAgent, "sh", "-c", `[ -e /etc/synha-sshd/receive ] || exit 3; cat /etc/synha-sshd/receive`)
	if err != nil {
		return m, false, err
	}
	if res.ExitCode == 3 {
		return m, false, nil
	}
	if err := res.Err(); err != nil {
		return m, false, err
	}
	if err := json.Unmarshal([]byte(res.Stdout), &m); err != nil {
		return m, false, fmt.Errorf("parse the receive marker %q: %w", res.Stdout, err)
	}
	return m, true, nil
}

// rescueRecord is the agent's record of its last window, in its state dir
// (sync_rescue.json).
type rescueRecord struct {
	Served bool      `json:"served"`
	Opened time.Time `json:"opened"`
	Until  time.Time `json:"until"`
	Ended  time.Time `json:"ended"`
}

func readRescueRecord(n *node) (rescueRecord, error) {
	var rec rescueRecord
	ctx, cancel := ctxFor(20 * time.Second)
	defer cancel()
	res, err := n.exec(ctx, svcAgent, "cat", "/var/lib/synha/sync_rescue.json")
	if err == nil {
		err = res.Err()
	}
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal([]byte(res.Stdout), &rec); err != nil {
		return rec, fmt.Errorf("parse %q: %w", res.Stdout, err)
	}
	return rec, nil
}

// slowPolls makes the env's waits look every d until restore is called.
func (c *cluster) slowPolls(d time.Duration) (restore func()) {
	prev := c.e.pollEvery
	c.e.pollEvery = d
	return func() { c.e.pollEvery = prev }
}

// waitPushes waits until the leader has pushed the config and the media set
// twice each since since, so that the second of each started after since.
func (c *cluster) waitPushes(leader *node, since time.Time) {
	defer c.slowPolls(rescuePoll)()
	cfg, media := map[int64]bool{}, map[int64]bool{}
	leader.waitStatus(2*time.Minute, "two config and two media pushes since "+since.Format("15:04:05.000"),
		func(r agent.StatusReport) (bool, string) {
			s := r.Node.Sync
			if s.LastConfigSuccess.After(since) {
				cfg[s.LastConfigSuccess.UnixNano()] = true
			}
			if s.LastMediaSuccess.After(since) {
				media[s.LastMediaSuccess.UnixNano()] = true
			}
			return len(cfg) >= 2 && len(media) >= 2, fmt.Sprintf("%d config and %d media pushes so far", len(cfg), len(media))
		})
}

// rescueWarnings returns n's status warnings about the rescue window.
func rescueWarnings(st agent.StatusReport) []string {
	var ws []string
	for _, w := range st.Warnings {
		if strings.HasPrefix(w.Key, "sync.rescue") {
			ws = append(ws, fmt.Sprintf("[%s] %s", w.Key, w.Message))
		}
	}
	return ws
}

// assertNothingKept checks that each node's rescue dir holds no file, and no
// stamp that outlives its push: each push makes a stamp of its own and
// removes it when it kept nothing, so an entry seen in two looks 3 s apart
// was left behind. Nor does status warn about the rescue window.
func (c *cluster) assertNothingKept(when string, nodes ...*node) {
	t := c.t()
	for _, n := range nodes {
		_, first, files1, err := rescueContents(n)
		if err != nil {
			t.Fatalf("%s: %v", n, err)
		}
		time.Sleep(3 * time.Second)
		exists, second, files2, err := rescueContents(n)
		if err != nil {
			t.Fatalf("%s: %v", n, err)
		}
		if files := append(files1, files2...); len(files) > 0 {
			t.Fatalf("%s: %s, %s keeps files: %v", n, when, rescueDir, files)
		}
		var left []string
		for _, e := range second {
			if slices.Contains(first, e) {
				left = append(left, e)
			}
		}
		if len(left) > 0 {
			t.Fatalf("%s: %s, %s holds entries that outlived their push: %q", n, when, rescueDir, left)
		}
		if ws := rescueWarnings(n.mustStatus()); len(ws) > 0 {
			t.Fatalf("%s: %s, status warns about the rescue window: %q", n, when, ws)
		}
		state := "absent"
		if exists {
			state = "empty"
		}
		c.e.logf("%s: %s: nothing kept (%s %s)", n, when, rescueDir, state)
	}
}

// freshStandbyKeepsNothing: the standby just joined never served, so it
// opens no rescue window, and the pushes that fill it keep nothing.
func (c *cluster) freshStandbyKeepsNothing() {
	t := c.t()
	standby := c.leader.peer
	m, ok, err := receiveMarker(standby)
	if err != nil || !ok {
		t.Fatalf("%s: receive marker: ok %v, %v", standby, ok, err)
	}
	if m.RescueUntil != 0 {
		t.Fatalf("%s: the fresh standby's receive marker opens a rescue window until %s",
			standby, time.Unix(m.RescueUntil, 0).Format(time.RFC3339))
	}
	c.waitPushes(c.leader, time.Now())
	c.assertNothingKept("a fresh standby, after two pushes of each set", standby)
}

// switchoversKeepNothing: after the two planned switchovers each node has
// served and taken pushes again with a window open, and neither keeps
// anything, because a switchover's final sync leaves the new leader with
// every file the old one had.
func (c *cluster) switchoversKeepNothing() {
	t := c.t()
	standby := c.leader.peer
	m, ok, err := receiveMarker(standby)
	if err != nil || !ok || m.RescueUntil <= time.Now().Unix() {
		t.Fatalf("%s: the standby that served must take pushes with a rescue window open: marker %+v, ok %v, %v",
			standby, m, ok, err)
	}
	for _, n := range []*node{c.a, c.b} {
		rec, err := readRescueRecord(n)
		if err != nil || rec.Opened.IsZero() {
			t.Fatalf("%s: no rescue window was opened after the switchover that made it a standby: %+v, %v", n, rec, err)
		}
		c.e.logf("%s: rescue window opened %s, until %s", n, rec.Opened.Format(time.RFC3339), rec.Until.Format(time.RFC3339))
	}
	c.waitPushes(c.leader, time.Now())
	c.assertNothingKept("after two planned switchovers", c.a, c.b)
}

// rescueAfterFailover: the leader dies right after an upload that its agent
// never pushed. The standby is promoted: its database has the upload's row
// (or lost it), its media store not the file. Once the old leader is
// rejoined, the new leader's first push deletes the file there, and the old
// leader keeps it under its rescue dir, with its path, mode and owner, and
// says so in status. Restored into the leader's media store as
// docs/runbooks.md says, it serves the download again. Then the old leader
// leads again (the later scenarios start there), and the kept files are
// removed as docs/failure-modes.md says.
func (c *cluster) rescueAfterFailover() {
	t := c.t()
	a, b := c.a, c.b
	if c.leader != a {
		t.Fatalf("expected %s to be leader", a)
	}
	defer c.slowPolls(rescuePoll)()
	c.sendMessages(3)
	c.waitReplicated(b)

	// The leader's agent dies first, so that nothing pushes the next upload:
	// it stands for an upload in the leader's last sync interval.
	ctx := context.Background()
	c.e.mon.note("kill %s's agent", a)
	killed := time.Now()
	a.cliMust(ctx, "kill", a.container(svcAgent))
	c.e.waitFor(time.Minute, a.id+": agent down", func() (bool, string) {
		return !a.running(svcAgent), "still running"
	})
	item := mediaItem{name: "unpushed.bin"}
	item.content = []byte(fmt.Sprintf("synha e2e unpushed media %s\n", randomHex(t, 512)))
	uctx, cancel := ctxFor(time.Minute)
	c.mx.base = a.synapseURL()
	mxc, err := c.mx.upload(uctx, item.name, item.content)
	cancel()
	if err != nil {
		t.Fatalf("upload through %s: %v", a, err)
	}
	item.mxc = mxc
	file := mediaPath(mxc)
	rel := strings.TrimPrefix(file, "/data/")
	mediaID := mxc[strings.LastIndex(mxc, "/")+1:]
	// Its mode and owner, through the sidecar (the agent is down).
	modeOwner := strings.TrimSpace(a.execMust(svcSSHD, "stat", "-c", "%a %u:%g", file))
	c.e.logf("uploaded %s as %s through %s with its agent down: %s, mode and owner %s", item.name, mxc, a, file, modeOwner)

	c.e.mon.note("kill %s", a)
	a.cliMust(ctx, "kill", a.container(svcSynapse), a.container(svcPostgres), a.container(svcSSHD))
	c.e.waitFor(time.Minute, a.id+": containers down", func() (bool, string) {
		for _, s := range []string{svcSynapse, svcPostgres, svcAgent, svcSSHD} {
			if a.running(s) {
				return false, s + " still running"
			}
		}
		return true, ""
	})
	if out := b.execMust(svcAgent, "sh", "-c", `[ -e "$1" ] && echo there; true`, "sh", file); strings.TrimSpace(out) != "" {
		t.Fatalf("%s reached %s although %s's agent was down", file, b, a)
	}

	r := b.synhaOK("promote", "--confirm-old-leader-down")
	if want := fmt.Sprintf("Promoted: node-b is leader at epoch %d", c.epoch+1); !strings.Contains(r.stdout, want) {
		t.Fatalf("unexpected promote output, want %q:\n%s", want, r)
	}
	c.epoch++
	c.leader = b
	b.waitLeader(c.epoch)
	c.verifyThrough(b)
	for _, s := range []string{svcSynapse, svcPostgres, svcAgent, svcSSHD} {
		if starts := c.e.mon.startsSince(a.container(s), killed); len(starts) > 0 {
			t.Fatalf("%s started again on its own after the kill", a.container(s))
		}
	}
	row, err := b.sql(fmt.Sprintf(`SELECT count(*) FROM local_media_repository WHERE media_id = '%s'`, mediaID))
	if err != nil {
		t.Fatalf("%s: %v", b, err)
	}
	haveRow := row == "1"
	dctx, cancel := ctxFor(30 * time.Second)
	c.mx.base = b.synapseURL()
	_, derr := c.mx.download(dctx, mxc)
	cancel()
	before := "it works"
	if derr != nil {
		before = derr.Error()
	}
	c.e.logf("%s after the promote: the upload's row in the database %v; download before any restore: %s",
		b, haveRow, before)

	// The old leader's host reboots and is rejoined.
	c.e.mon.note("reboot %s", a)
	a.cliMust(ctx, "start", a.container(svcAgent), a.container(svcSSHD))
	a.waitStatus(3*time.Minute, fmt.Sprintf("demoting at epoch %d", c.epoch), func(st agent.StatusReport) (bool, string) {
		if st.Node.Role != "demoting" || st.Node.Epoch != c.epoch {
			return false, fmt.Sprintf("%s at epoch %d", st.Node.Role, st.Node.Epoch)
		}
		return true, ""
	})
	c.e.mon.note("rejoin %s", a)
	rejoined := time.Now()
	r = a.synhaReachOK("rejoin", "--yes")
	mm := regexp.MustCompile(`method: ([a-z ]+)\)`).FindStringSubmatch(r.stdout)
	if mm == nil {
		t.Fatalf("unexpected rejoin output:\n%s", r)
	}
	c.rejoinMethods = append(c.rejoinMethods, "after failover with an unpushed upload: "+mm[1])
	a.waitStandby(c.epoch)
	c.e.waitFor(time.Minute, a.id+": receive marker with a rescue window", func() (bool, string) {
		m, ok, err := receiveMarker(a)
		if err != nil {
			return false, err.Error()
		}
		if !ok || !m.Accept || m.RescueUntil <= time.Now().Unix() {
			return false, fmt.Sprintf("marker %+v (there: %v)", m, ok)
		}
		c.e.logf("%s takes pushes with a rescue window until %s", a, time.Unix(m.RescueUntil, 0).UTC().Format(time.RFC3339))
		return true, ""
	})

	// The new leader's push deletes the file on the old leader, which keeps it.
	var kept keptFile
	c.e.waitFor(3*time.Minute, fmt.Sprintf("%s kept under %s on %s", rel, rescueDir, a), func() (bool, string) {
		_, _, files, err := rescueContents(a)
		if err != nil {
			return false, err.Error()
		}
		for _, f := range files {
			if f.rel == rel {
				kept = f
				return true, ""
			}
		}
		return false, fmt.Sprintf("kept so far: %v", files)
	})
	keptPath := rescueDir + "/" + kept.stamp + "/" + rel
	c.e.logf("%s keeps %s as %s", a, file, kept)
	if !stampRE.MatchString(kept.stamp) {
		t.Errorf("%s: the kept file's push directory %q is not a stamp", a, kept.stamp)
	}
	if got := kept.mode + " " + kept.owner; got != modeOwner {
		t.Errorf("%s: kept with mode and owner %s, the upload had %s", a, got, modeOwner)
	}
	if got := a.execMust(svcAgent, "cat", keptPath); got != string(item.content) {
		t.Errorf("%s: the kept file differs from the upload (%d bytes, want %d)", a, len(got), len(item.content))
	}
	if out := a.execMust(svcAgent, "sh", "-c", `[ -e "$1" ] && echo there; true`, "sh", file); strings.TrimSpace(out) != "" {
		t.Errorf("%s: %s is still in the media store after the push that deleted it", a, file)
	}
	// docs/runbooks.md, step 1 of restoring: the find lists it.
	if out := a.execMust(svcAgent, "find", rescueDir, "-path", "*/media_store/local_content/*", "-type", "f"); !strings.Contains(out, keptPath) {
		t.Errorf("%s: the runbook's find does not list %s:\n%s", a, keptPath, out)
	}
	// The new leader's agent named the file in its deletion log.
	lctx, cancel := ctxFor(30 * time.Second)
	lg, lerr := b.cli(lctx, "logs", "--since", rejoined.Add(-time.Second).Format(time.RFC3339), b.container(svcAgent))
	cancel()
	logged := ""
	for _, l := range strings.Split(lg.output(), "\n") {
		if strings.Contains(l, "this push deletes files on the other node") && strings.Contains(l, rel) {
			logged = l
			break
		}
	}
	if lerr != nil || logged == "" {
		t.Errorf("%s's agent log since the rejoin has no deletion line naming %s (%v)", b, rel, lerr)
	} else {
		c.e.logf("%s's agent logged: %s", b, strings.TrimSpace(logged))
	}
	// Status says what is kept; the agent counts it every minute.
	var warning string
	a.waitStatus(3*time.Minute, "the sync.rescued warning", func(st agent.StatusReport) (bool, string) {
		for _, w := range st.Warnings {
			if w.Key == "sync.rescued" && strings.Contains(w.Message, rescueDir) {
				warning = w.Message
				return true, ""
			}
		}
		return false, fmt.Sprintf("warnings %v", st.Warnings)
	})
	c.e.logf("%s's status warns: %s", a, warning)

	// Restore it into the leader's media store, as docs/runbooks.md says.
	if !haveRow {
		c.e.logf("the upload's row was lost with %s: %s's database has no row for %s, so there is nothing to restore "+
			"(the file stays kept on %s)", a, b, mediaID, a)
	} else {
		c.restoreKept(a, b, kept.stamp, rel)
		dctx, cancel := ctxFor(time.Minute)
		c.mx.base = b.synapseURL()
		data, err := c.mx.download(dctx, mxc)
		cancel()
		if err != nil || string(data) != string(item.content) {
			t.Fatalf("%s: the download after the restore: %v (%d bytes, want %d)", b, err, len(data), len(item.content))
		}
		c.e.logf("%s serves %s again after the restore", b, item.name)
		c.media = append(c.media, item)
		// The next push copies it to the standby (the runbook's Verify).
		c.waitMediaOn(a, item)
	}

	// The old leader leads again.
	c.sendMessages(2)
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

	// Remove the kept files as docs/failure-modes.md says; the warning goes
	// at the next count.
	a.execMust(svcAgent, "sh", "-c", "rm -rf "+rescueDir+"/2*")
	c.e.pollEvery = 5 * time.Second
	a.waitStatus(3*time.Minute, "no sync.rescued warning after the kept files were removed", func(st agent.StatusReport) (bool, string) {
		if ws := rescueWarnings(st); len(ws) > 0 {
			return false, fmt.Sprintf("%q", ws)
		}
		return true, ""
	})
	if _, entries, files, err := rescueContents(a); err != nil || len(entries) > 0 || len(files) > 0 {
		t.Fatalf("%s: after the removal %s holds %q, %v (%v)", a, rescueDir, entries, files, err)
	}
	c.e.logf("%s: the kept files are removed and status no longer warns", a)
}

// restoreKept copies a kept media file, with its thumbnails if any, from
// from's rescue dir into to's media store, as docs/runbooks.md says
// (Restore media that a push deleted): tar on the node that kept it, tar -x
// in the leader's sync root.
func (c *cluster) restoreKept(from, to *node, stamp, rel string) {
	t := c.t()
	paths := []string{rel}
	thumbs := strings.Replace(rel, "media_store/local_content/", "media_store/local_thumbnails/", 1)
	if out := from.execMust(svcAgent, "sh", "-c", `[ -e "$1" ] && echo there; true`, "sh",
		rescueDir+"/"+stamp+"/"+thumbs); strings.TrimSpace(out) != "" {
		paths = append(paths, thumbs)
	}
	ctx, cancel := ctxFor(time.Minute)
	defer cancel()
	noteExec(from.container(svcAgent), "test", []string{"tar", "-c"})
	noteExec(to.container(svcAgent), "test", []string{"tar", "-x"})
	pack := exec.CommandContext(ctx, from.h.cli, append([]string{"exec", from.container(svcAgent),
		"tar", "-C", rescueDir + "/" + stamp, "-cf", "-"}, paths...)...)
	var perr bytes.Buffer
	pack.Stderr = &perr
	tarball, err := pack.Output()
	if err != nil {
		t.Fatalf("%s: pack %v: %v\n%s", from, paths, err, perr.String())
	}
	unpack := exec.CommandContext(ctx, to.h.cli, "exec", "-i", to.container(svcAgent), "tar", "-C", "/data", "-xf", "-")
	unpack.Stdin = bytes.NewReader(tarball)
	if out, err := unpack.CombinedOutput(); err != nil {
		t.Fatalf("%s: unpack %v: %v\n%s", to, paths, err, out)
	}
	file := "/data/" + rel
	parents := []string{path.Dir(file), path.Dir(path.Dir(file))}
	before := strings.TrimSpace(to.execMust(svcAgent, "stat", "-c", "%n %a %u:%g", parents[0], parents[1]))
	// The runbook's step 6: tar made the missing directories root's; the
	// restored tree gets the media store's owner.
	var trees []string
	for _, p := range paths {
		trees = append(trees, "/data/"+path.Dir(path.Dir(p)))
	}
	to.execMust(svcAgent, append([]string{"sh", "-c", `chown -R "$(stat -c %u:%g /data/media_store)" "$@"`, "sh"}, trees...)...)
	owner := strings.TrimSpace(to.execMust(svcAgent, "stat", "-c", "%u:%g", "/data/media_store"))
	for _, p := range append([]string{file}, parents...) {
		if got := strings.TrimSpace(to.execMust(svcAgent, "stat", "-c", "%u:%g", p)); got != owner {
			t.Errorf("%s: after the runbook's chown %s has owner %s, the media store %s", to, p, got, owner)
		}
	}
	got := strings.TrimSpace(to.execMust(svcAgent, "stat", "-c", "%a %u:%g", file))
	ls := to.execMust(svcAgent, "ls", "-lnR", parents[1])
	c.e.logf("restored %v from %s's %s into %s's media store: the directories tar made: %s; after the runbook's chown the "+
		"file has mode and owner %s (the media store's owner %s); ls -lnR:\n%s",
		paths, from, stamp, to, strings.ReplaceAll(before, "\n", "; "), got, owner, indent(strings.TrimSpace(ls)))
}
