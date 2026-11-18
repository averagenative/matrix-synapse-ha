package auto

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func envMap(t *testing.T, b []byte) map[string]string {
	t.Helper()
	env := map[string]string{}
	for _, l := range strings.Split(string(b), "\n") {
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		k, v, ok := strings.Cut(l, "=")
		if !ok {
			t.Fatalf("bad line %q", l)
		}
		env[k] = v
	}
	return env
}

func TestEtcdStateDefaultsAndRoundTrip(t *testing.T) {
	dir := t.TempDir()
	st, err := LoadEtcdState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if st.ClusterState != EtcdStateNew || st.Token != "" {
		t.Errorf("missing file = %+v, want a member that has not bootstrapped", st)
	}
	want := EtcdState{
		Token: "c-0123456789ab", ClusterState: EtcdStateExisting, InitialCluster: "a=https://x:2380",
		DataDir: "/etcd-data/gen2", ClusterID: "abc", Bootstrapped: testNow, Generation: 2,
	}
	if err := SaveEtcdState(dir, want); err != nil {
		t.Fatal(err)
	}
	got, err := LoadEtcdState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("round trip = %+v, want %+v", got, want)
	}
}

func TestLoadEtcdStateValidation(t *testing.T) {
	dir := t.TempDir()
	write := func(s string) {
		t.Helper()
		if err := os.WriteFile(Path(dir, FileEtcdState), []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("initial_cluster_token: x\n")
	if st, err := LoadEtcdState(dir); err != nil || st.ClusterState != EtcdStateNew {
		t.Errorf("an empty state = %+v, %v; want new", st, err)
	}
	write("initial_cluster_state: sideways\n")
	if _, err := LoadEtcdState(dir); err == nil || !strings.Contains(err.Error(), "new or existing") {
		t.Errorf("a bad state: %v", err)
	}
	write("initial_cluster_token: [")
	if _, err := LoadEtcdState(dir); err == nil {
		t.Error("broken YAML was accepted")
	}
}

func TestNewEtcdToken(t *testing.T) {
	re := regexp.MustCompile(`^testcluster-[0-9a-f]{12}$`)
	a, err := NewEtcdToken("testcluster")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := NewEtcdToken("testcluster")
	if !re.MatchString(a) || a == b {
		t.Errorf("tokens %q, %q: want testcluster-<12 hex> and never equal", a, b)
	}
}

func TestEtcdEnvFromState(t *testing.T) {
	cfg := testConfig(t, "vps")
	if err := SaveEtcdState(cfg.Auto.Dir, EtcdState{
		Token: "testcluster-aabbccddeeff", ClusterState: EtcdStateExisting,
		InitialCluster: "home=https://100.64.0.1:2380,vps=https://100.64.0.2:2380", DataDir: "/etcd-data/gen1",
	}); err != nil {
		t.Fatal(err)
	}
	b, err := EtcdEnv(cfg)
	if err != nil {
		t.Fatal(err)
	}
	env := envMap(t, b)
	for k, want := range map[string]string{
		"ETCD_INITIAL_CLUSTER_TOKEN": "testcluster-aabbccddeeff",
		"ETCD_INITIAL_CLUSTER_STATE": "existing",
		"ETCD_INITIAL_CLUSTER":       "home=https://100.64.0.1:2380,vps=https://100.64.0.2:2380",
		"ETCD_DATA_DIR":              "/etcd-data/gen1",
		"ETCD_NAME":                  "vps",
	} {
		if env[k] != want {
			t.Errorf("%s = %q, want %q", k, env[k], want)
		}
	}
	if strings.Contains(string(b), "PRIVATE KEY") || strings.Contains(strings.ToLower(string(b)), "password") {
		t.Error("etcd.env holds a secret")
	}
}

func TestEtcdEnvRefusesUnlistedNode(t *testing.T) {
	cfg := testConfig(t, "vps")
	cfg.NodeID = "stranger"
	if _, err := EtcdEnv(cfg); err == nil {
		t.Fatal("EtcdEnv rendered for a node that is not a member")
	}
}

func TestInitCreatesEtcdTokenAndBundleCarriesIt(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	st, err := LoadEtcdState(first.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^testcluster-[0-9a-f]{12}$`).MatchString(st.Token) || st.ClusterState != EtcdStateNew {
		t.Fatalf("state after init = %+v", st)
	}
	if env := envMap(t, mustRead(t, Path(first.Auto.Dir, FileEtcdEnv))); env["ETCD_INITIAL_CLUSTER_TOKEN"] != st.Token {
		t.Errorf("etcd.env token = %q, want %q", env["ETCD_INITIAL_CLUSTER_TOKEN"], st.Token)
	}
	for _, node := range []string{"vps", "witness"} {
		b, err := IssueBundle(first, node, testNow)
		if err != nil {
			t.Fatal(err)
		}
		if b.EtcdToken != st.Token || b.Version != BundleVersion || b.Serial == "" {
			t.Errorf("%s bundle: token %q version %d serial %q", node, b.EtcdToken, b.Version, b.Serial)
		}
		other := testConfig(t, node)
		if err := b.Install(other); err != nil {
			t.Fatal(err)
		}
		got, _ := LoadEtcdState(other.Auto.Dir)
		if got.Token != st.Token || got.ClusterState != EtcdStateNew {
			t.Errorf("%s: installed state = %+v", node, got)
		}
		if env := envMap(t, mustRead(t, Path(other.Auto.Dir, FileEtcdEnv))); env["ETCD_INITIAL_CLUSTER_TOKEN"] != st.Token {
			t.Errorf("%s: etcd.env token = %q", node, env["ETCD_INITIAL_CLUSTER_TOKEN"])
		}
	}
}

// Installing again keeps what the agent recorded about the member.
func TestInstallKeepsEtcdStateExceptToken(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	b, _ := IssueBundle(first, "vps", testNow)
	second := testConfig(t, "vps")
	if err := b.Install(second); err != nil {
		t.Fatal(err)
	}
	st, _ := LoadEtcdState(second.Auto.Dir)
	st.ClusterState, st.ClusterID, st.Bootstrapped = EtcdStateExisting, "cid", testNow
	if err := SaveEtcdState(second.Auto.Dir, st); err != nil {
		t.Fatal(err)
	}
	if err := b.Install(second); err != nil {
		t.Fatal(err)
	}
	got, _ := LoadEtcdState(second.Auto.Dir)
	if got.ClusterState != EtcdStateExisting || got.ClusterID != "cid" || !got.Bootstrapped.Equal(testNow) {
		t.Errorf("state after a second install = %+v", got)
	}
}

func mustRead(t *testing.T, p string) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// A bundle from a cluster that was started over (another etcd token) resets
// what the member recorded about the old cluster.
func TestInstallWithNewTokenResetsEtcdState(t *testing.T) {
	first := testConfig(t, "home")
	if err := Init(first, testNow); err != nil {
		t.Fatal(err)
	}
	second := testConfig(t, "vps")
	b, err := IssueBundle(first, "vps", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Install(second); err != nil {
		t.Fatal(err)
	}
	st, err := LoadEtcdState(second.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	st.ClusterState, st.DataDir, st.Generation = EtcdStateExisting, "/etcd-data/gen-3", 3
	if err := SaveEtcdState(second.Auto.Dir, st); err != nil {
		t.Fatal(err)
	}
	// The same cluster again: the state is kept.
	if err := b.Install(second); err != nil {
		t.Fatal(err)
	}
	if got, _ := LoadEtcdState(second.Auto.Dir); got.ClusterState != EtcdStateExisting || got.Generation != 3 {
		t.Fatalf("re-install into the same cluster changed the state: %+v", got)
	}
	// Another cluster: reset to new, with the new token.
	b.EtcdToken = "testcluster-0123456789ab"
	if err := b.Install(second); err != nil {
		t.Fatal(err)
	}
	got, _ := LoadEtcdState(second.Auto.Dir)
	if got.ClusterState != EtcdStateNew || got.DataDir != "" || got.Generation != 0 || got.Token != b.EtcdToken {
		t.Fatalf("install from another cluster kept the old state: %+v", got)
	}
}
