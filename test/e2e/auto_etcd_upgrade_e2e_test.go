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
	"strings"
	"testing"
	"time"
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
// leadership over).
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
	for _, phase := range []struct{ label, image string }{{"back to", from}, {"up to", to}} {
		for i, n := range order {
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
	// The agent puts etcd's leadership back on the standby's member (D43).
	c.waitPlacement(scenario, sb, 3*time.Minute).check(c)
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
