//go:build integration

package auto

import (
	"context"
	"fmt"
	"github.com/averagenative/matrix-synapse-ha/internal/testenv"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// TestIntegrationAutoEtcdSealAndRepair checks the etcd behaviour that
// SealEtcdState and `synha auto member replace/rejoin` rely on, against real
// etcd 3.5 with the generated environment files:
//
//  1. A sealed member (existing, initial cluster of itself alone) whose
//     container is recreated with its data volume starts and rejoins.
//  2. A sealed member whose data volume is replaced by an empty one does not
//     start and does not join; the other two keep quorum.
//  3. After the member is removed and added back (member replace) and its
//     state is set to existing with the cluster's member list and a fresh data
//     directory (member rejoin), it joins, and the cluster has three healthy
//     members again.
//
// It runs three etcd containers with three volumes and one network, and
// removes them all.
func TestIntegrationAutoEtcdSealAndRepair(t *testing.T) {
	if _, err := engineRun(t, "version"); err != nil {
		testenv.SkipOrFail(t, "podman", "podman not usable")
	}
	suffix := fmt.Sprintf("%d", time.Now().UnixNano()%1e9)
	base := testPrefix + "repair-" + suffix
	netName := base + "-net"
	names := [3]string{base + "-e1", base + "-e2", base + "-e3"}
	vols := [3]string{base + "-v1", base + "-v2", base + "-v3"}

	cfgs := make([]config.Config, 3)
	for i, id := range []string{"home", "vps", "witness"} {
		c := testConfig(t, id)
		for j := range c.Auto.Members {
			c.Auto.Members[j].Address = names[j]
		}
		c.PrivateAddress = names[i]
		c.Postgres.AdvertiseAddress = net.JoinHostPort(names[i], "5432")
		if err := c.Validate(); err != nil {
			t.Fatal(err)
		}
		cfgs[i] = c
	}
	now := time.Now()
	if err := Init(cfgs[0], now); err != nil {
		t.Fatal(err)
	}
	for i := 1; i < 3; i++ {
		b, err := IssueBundle(cfgs[0], cfgs[i].NodeID, now)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Install(cfgs[i]); err != nil {
			t.Fatal(err)
		}
	}

	t.Cleanup(func() {
		if t.Failed() {
			for _, n := range names {
				logs, _ := engineRun(t, "logs", "--tail", "20", n)
				t.Logf("%s logs:\n%s", n, logs)
			}
		}
		for _, n := range names {
			_, _ = engineRun(t, "rm", "-f", "-t", "2", "-v", n)
		}
		for _, v := range vols {
			_, _ = engineRun(t, "volume", "rm", "-f", v)
		}
		_, _ = engineRun(t, "network", "rm", "-f", netName)
	})
	if out, err := engineRun(t, "network", "create", netName); err != nil {
		t.Fatalf("create network: %v\n%s", err, out)
	}
	if _, err := engineRun(t, "image", "exists", etcdImage); err != nil {
		if out, err := enginePull(t, etcdImage); err != nil {
			t.Fatalf("pull %s: %v\n%s", etcdImage, err, out)
		}
	}
	for _, v := range vols {
		if out, err := engineRun(t, "volume", "create", v); err != nil {
			t.Fatalf("create volume %s: %v\n%s", v, err, out)
		}
	}

	// start (re)creates member i's container from its current etcd.env.
	start := func(i int) {
		t.Helper()
		_, _ = engineRun(t, "rm", "-f", "-t", "2", names[i])
		d := cfgs[i].Auto.Dir
		args := []string{"run", "-d", "--pull=never", "--name", names[i], "--network", netName,
			"--memory", "512m", "--pids-limit", "512", "--restart", "no",
			"--env-file", Path(d, FileEtcdEnv),
			"-p", "127.0.0.1::2379",
			"-v", vols[i] + ":" + EtcdDataDir + ":Z",
			"-v", Path(d, DirEtcd) + ":" + EtcdMount + ":ro,z",
			etcdImage}
		if out, err := engineRun(t, args...); err != nil {
			t.Fatalf("start %s: %v\n%s", names[i], err, out)
		}
	}
	endpoint := func(i int) string {
		out, err := engineRun(t, "port", names[i], "2379/tcp")
		if err != nil || out == "" {
			return ""
		}
		return "https://" + strings.Fields(strings.Split(out, "\n")[0])[0]
	}
	rt, err := LoadRuntime(cfgs[0].Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	client := func(only ...int) *etcdgw.Client {
		var eps []string
		for _, i := range only {
			if ep := endpoint(i); ep != "" {
				eps = append(eps, ep)
			}
		}
		return etcdgw.New(eps, rt.TLS, 2*time.Second)
	}
	healthy := func(cl *etcdgw.Client) int {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return etcdgw.Summarise(cl.Status(ctx)).Healthy
	}
	waitHealthy := func(what string, members []int, want int) {
		t.Helper()
		deadline := time.Now().Add(etcdWaitFor)
		got := 0
		for time.Now().Before(deadline) {
			if got = healthy(client(members...)); got == want {
				return
			}
			time.Sleep(time.Second)
		}
		t.Fatalf("%s: %d healthy member(s), want %d", what, got, want)
	}
	seal := func(i int) {
		t.Helper()
		st, err := LoadEtcdState(cfgs[i].Auto.Dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := SaveEtcdState(cfgs[i].Auto.Dir, SealEtcdState(cfgs[i], st)); err != nil {
			t.Fatal(err)
		}
		if _, err := Rerender(cfgs[i]); err != nil {
			t.Fatal(err)
		}
	}

	for i := range names {
		start(i)
	}
	waitHealthy("bootstrap", []int{0, 1, 2}, 3)
	for i := range names {
		seal(i)
	}

	// 1. A sealed member with its data starts again.
	start(1)
	waitHealthy("sealed member recreated with its data", []int{0, 1, 2}, 3)
	t.Log("a sealed member with its data rejoined")

	// 2. A sealed member without its data does not start.
	if out, err := engineRun(t, "rm", "-f", "-t", "2", names[1]); err != nil {
		t.Fatalf("remove %s: %v\n%s", names[1], err, out)
	}
	_, _ = engineRun(t, "volume", "rm", "-f", vols[1])
	if out, err := engineRun(t, "volume", "create", vols[1]); err != nil {
		t.Fatalf("recreate volume: %v\n%s", err, out)
	}
	start(1)
	time.Sleep(20 * time.Second)
	if running, _ := engineRun(t, "inspect", "-f", "{{.State.Running}}", names[1]); running == "true" {
		if n := healthy(client(1)); n > 0 {
			t.Fatalf("a sealed member with an empty data directory joined the cluster")
		}
	}
	waitHealthy("the other two keep quorum", []int{0, 2}, 2)
	logs, _ := engineRun(t, "logs", "--tail", "20", names[1])
	t.Logf("sealed member with empty data refused to start:\n%s", logs)

	// 3. member replace, then member rejoin.
	cl := client(0, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	members, err := cl.Members(ctx)
	if err != nil {
		t.Fatal(err)
	}
	peerURL := EtcdPeerURL(cfgs[1], cfgs[1].Auto.Members[1])
	var oldID string
	for _, m := range members {
		for _, u := range m.PeerURLs {
			if u == peerURL {
				oldID = m.ID
			}
		}
	}
	if oldID == "" {
		t.Fatalf("member list %+v has no member with peer URL %s", members, peerURL)
	}
	if _, err := cl.MemberRemove(ctx, oldID); err != nil {
		t.Fatal(err)
	}
	added, after, err := cl.MemberAdd(ctx, []string{peerURL})
	if err != nil {
		t.Fatal(err)
	}
	var initial []string
	for _, m := range after {
		name := m.Name
		if m.ID == added.ID {
			name = cfgs[1].NodeID
		}
		for _, u := range m.PeerURLs {
			initial = append(initial, name+"="+u)
		}
	}
	st, _ := LoadEtcdState(cfgs[1].Auto.Dir)
	st.ClusterState, st.InitialCluster, st.DataDir, st.Generation = EtcdStateExisting, strings.Join(initial, ","), EtcdDataDir+"/gen-1", 1
	if err := SaveEtcdState(cfgs[1].Auto.Dir, st); err != nil {
		t.Fatal(err)
	}
	if _, err := Rerender(cfgs[1]); err != nil {
		t.Fatal(err)
	}
	start(1)
	waitHealthy("the repaired member joined", []int{0, 1, 2}, 3)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel2()
	final, err := client(0, 1, 2).Members(ctx2)
	if err != nil {
		t.Fatal(err)
	}
	if len(final) != 3 {
		t.Fatalf("member list after the repair: %+v", final)
	}
	for _, m := range final {
		if m.Name == "" {
			t.Fatalf("a member has not started after the repair: %+v", final)
		}
	}
	t.Logf("repaired: %+v", final)
}
