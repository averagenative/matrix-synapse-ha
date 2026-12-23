package agent

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// recGateway is a three-member etcd cluster behind the v3 JSON gateway: one TLS
// server per loopback address, all on one port, so that cfg.EtcdEndpoints()
// leads to them.
type recGateway struct {
	port    string
	members []map[string]any
	// membersStatus, when non-zero, is the status the member list answers with.
	membersStatus int
	leader        string
}

func (f *recGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v3/maintenance/status":
		_ = json.NewEncoder(w).Encode(map[string]any{
			"header":  map[string]any{"cluster_id": "1111", "member_id": f.leader, "raft_term": "2"},
			"version": "3.5.21", "leader": f.leader, "dbSize": "4096",
		})
	case "/v3/cluster/member/list":
		if f.membersStatus != 0 {
			http.Error(w, "boom", f.membersStatus)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"members": f.members})
	default:
		http.NotFound(w, r)
	}
}

func recMembers(names ...string) []map[string]any {
	var out []map[string]any
	for i, n := range names {
		out = append(out, map[string]any{"ID": strconv.Itoa(i + 1), "name": n, "peerURLs": []string{"https://x:2380"}})
	}
	return out
}

// startRecGateway serves the cluster on 127.0.0.1, .2 and .3 for the addresses
// in up, and returns the configuration of node "home" that points at it.
func startRecGateway(t *testing.T, f *recGateway, up ...string) config.Config {
	t.Helper()
	var lns []net.Listener
	var port int
	for attempt := 0; ; attempt++ {
		lns = lns[:0]
		l1, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port = l1.Addr().(*net.TCPAddr).Port
		lns = append(lns, l1)
		ok := true
		for _, a := range []string{"127.0.0.2", "127.0.0.3"} {
			l, err := net.Listen("tcp", net.JoinHostPort(a, strconv.Itoa(port)))
			if err != nil {
				ok = false
				break
			}
			lns = append(lns, l)
		}
		if ok {
			break
		}
		for _, l := range lns {
			_ = l.Close()
		}
		if attempt > 20 {
			t.Skip("no port is free on 127.0.0.1, 127.0.0.2 and 127.0.0.3")
		}
	}
	f.port = strconv.Itoa(port)
	for i, a := range []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"} {
		running := false
		for _, u := range up {
			running = running || u == a
		}
		if !running {
			_ = lns[i].Close()
			continue
		}
		ts := httptest.NewUnstartedServer(f)
		_ = ts.Listener.Close()
		ts.Listener = lns[i]
		ts.StartTLS()
		t.Cleanup(ts.Close)
	}

	cfg := autoNodeConfig(t, "home")
	cfg.Auto.Etcd.ClientPort = port
	cfg.Auto.Members = []config.Member{
		{NodeID: "home", Address: "127.0.0.1", Role: config.RoleData},
		{NodeID: "vps", Address: "127.0.0.2", Role: config.RoleData},
		{NodeID: "witness", Address: "127.0.0.3", Role: config.RoleWitness},
	}
	if err := auto.Init(cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func recClient(cfg config.Config) *etcdgw.Client {
	return etcdgw.New(cfg.EtcdEndpoints(), &tls.Config{InsecureSkipVerify: true}, 2*time.Second) //nolint:gosec // loopback test servers
}

func recEnvState(t *testing.T, cfg config.Config) string {
	t.Helper()
	b, err := os.ReadFile(auto.Path(cfg.Auto.Dir, auto.FileEtcdEnv))
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "ETCD_INITIAL_CLUSTER_STATE="); ok {
			return v
		}
	}
	t.Fatal("etcd.env has no ETCD_INITIAL_CLUSTER_STATE")
	return ""
}

func TestRecordEtcdBootstrapSwitchesToExisting(t *testing.T) {
	f := &recGateway{leader: "1", members: recMembers("home", "vps", "witness")}
	cfg := startRecGateway(t, f, "127.0.0.1", "127.0.0.2", "127.0.0.3")
	if got := recEnvState(t, cfg); got != "new" {
		t.Fatalf("state before = %s", got)
	}
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	if err := RecordEtcdBootstrap(context.Background(), cfg, recClient(cfg), now); err != nil {
		t.Fatal(err)
	}
	st, err := auto.LoadEtcdState(cfg.Auto.Dir)
	if err != nil {
		t.Fatal(err)
	}
	if st.ClusterState != auto.EtcdStateExisting || st.ClusterID != "1111" || !st.Bootstrapped.Equal(now) {
		t.Errorf("state = %+v", st)
	}
	if got := recEnvState(t, cfg); got != "existing" {
		t.Errorf("etcd.env state = %s, want existing", got)
	}
	// Sealed: the initial cluster names this member alone, so that a member
	// that loses its data cannot start by itself.
	env, _ := os.ReadFile(auto.Path(cfg.Auto.Dir, auto.FileEtcdEnv))
	if want := "ETCD_INITIAL_CLUSTER=" + auto.SelfInitialCluster(cfg) + "\n"; !strings.Contains(string(env), want) {
		t.Errorf("etcd.env lacks %q:\n%s", want, env)
	}
	if !auto.EtcdStateSealed(cfg, st) {
		t.Errorf("state not sealed: %+v", st)
	}
	// The token and the rest of the state stay.
	if st.Token == "" {
		t.Error("the etcd token was lost")
	}

	// A second run changes nothing, even with a different clock.
	if err := RecordEtcdBootstrap(context.Background(), cfg, recClient(cfg), now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	again, _ := auto.LoadEtcdState(cfg.Auto.Dir)
	if !again.Bootstrapped.Equal(now) {
		t.Errorf("a second run moved the bootstrap time to %s", again.Bootstrapped)
	}
}

func TestRecordEtcdBootstrapWorksWithTwoOfThreeUp(t *testing.T) {
	f := &recGateway{leader: "1", members: recMembers("home", "vps", "witness")}
	cfg := startRecGateway(t, f, "127.0.0.1", "127.0.0.3")
	if err := RecordEtcdBootstrap(context.Background(), cfg, recClient(cfg), time.Now()); err != nil {
		t.Fatal(err)
	}
	if st, _ := auto.LoadEtcdState(cfg.Auto.Dir); st.ClusterState != auto.EtcdStateExisting {
		t.Errorf("state = %+v", st)
	}
}

func TestRecordEtcdBootstrapLeavesStateAlone(t *testing.T) {
	for _, tt := range []struct {
		name string
		f    *recGateway
		up   []string
	}{
		{"no quorum: one of three answers", &recGateway{leader: "1", members: recMembers("home", "vps", "witness")}, []string{"127.0.0.1"}},
		{"no leader is known", &recGateway{leader: "0", members: recMembers("home", "vps", "witness")}, []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}},
		{"this member's own endpoint is down", &recGateway{leader: "1", members: recMembers("home", "vps", "witness")}, []string{"127.0.0.2", "127.0.0.3"}},
		{"member list without this node", &recGateway{leader: "1", members: recMembers("vps", "witness")}, []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}},
		{"member not started (no name)", &recGateway{leader: "1", members: recMembers("", "vps", "witness")}, []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := startRecGateway(t, tt.f, tt.up...)
			before := recReadFile(t, auto.Path(cfg.Auto.Dir, auto.FileEtcdEnv))
			if err := RecordEtcdBootstrap(context.Background(), cfg, recClient(cfg), time.Now()); err != nil {
				t.Fatalf("err = %v, want none: it tries again on the next run", err)
			}
			st, _ := auto.LoadEtcdState(cfg.Auto.Dir)
			if st.ClusterState != auto.EtcdStateNew || st.ClusterID != "" || !st.Bootstrapped.IsZero() {
				t.Errorf("state = %+v, want it unchanged", st)
			}
			if after := recReadFile(t, auto.Path(cfg.Auto.Dir, auto.FileEtcdEnv)); after != before {
				t.Error("etcd.env was rewritten")
			}
		})
	}
}

func TestRecordEtcdBootstrapMemberListErrorIsNotFatal(t *testing.T) {
	f := &recGateway{leader: "1", members: recMembers("home", "vps", "witness"), membersStatus: http.StatusInternalServerError}
	cfg := startRecGateway(t, f, "127.0.0.1", "127.0.0.2", "127.0.0.3")
	if err := RecordEtcdBootstrap(context.Background(), cfg, recClient(cfg), time.Now()); err != nil {
		t.Fatal(err)
	}
	if st, _ := auto.LoadEtcdState(cfg.Auto.Dir); st.ClusterState != auto.EtcdStateNew {
		t.Errorf("state = %+v", st)
	}
}

func TestRecordEtcdBootstrapAlreadyExistingMakesNoRequests(t *testing.T) {
	cfg := autoNodeConfig(t, "home")
	if err := auto.Init(cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	st, _ := auto.LoadEtcdState(cfg.Auto.Dir)
	st = auto.SealEtcdState(cfg, st)
	if err := auto.SaveEtcdState(cfg.Auto.Dir, st); err != nil {
		t.Fatal(err)
	}
	// Nothing listens at the member addresses, so any request would be slow
	// and fail; the call returns at once.
	cl := etcdgw.New([]string{"https://192.0.2.1:1"}, nil, 50*time.Millisecond)
	if err := RecordEtcdBootstrap(context.Background(), cfg, cl, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func TestSelfEndpoint(t *testing.T) {
	cfg := autoNodeConfig(t, "vps")
	if got, want := selfEndpoint(cfg), cfg.EtcdEndpoints()[0]; got != want {
		t.Errorf("selfEndpoint = %q, want %q (the first endpoint)", got, want)
	}
	cfg.NodeID = "stranger"
	if got := selfEndpoint(cfg); got != "" {
		t.Errorf("selfEndpoint for an unlisted node = %q", got)
	}
}

func TestNodeRecordPrefix(t *testing.T) {
	if got := NodeRecordPrefix("c1"); got != "/synha/c1/nodes/" {
		t.Errorf("NodeRecordPrefix = %q", got)
	}
}

func recReadFile(t *testing.T, p string) string {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A member that `member rejoin` started with the full member list is sealed
// again once it is seen in the cluster.
func TestRecordEtcdBootstrapSealsARejoinedMember(t *testing.T) {
	f := &recGateway{leader: "1", members: recMembers("home", "vps", "witness")}
	cfg := startRecGateway(t, f, "127.0.0.1", "127.0.0.2", "127.0.0.3")
	st, _ := auto.LoadEtcdState(cfg.Auto.Dir)
	st.ClusterState, st.InitialCluster, st.DataDir, st.Generation = auto.EtcdStateExisting, auto.EtcdInitialCluster(cfg), "/etcd-data/gen-1", 1
	if err := auto.SaveEtcdState(cfg.Auto.Dir, st); err != nil {
		t.Fatal(err)
	}
	if err := RecordEtcdBootstrap(context.Background(), cfg, recClient(cfg), time.Now()); err != nil {
		t.Fatal(err)
	}
	got, _ := auto.LoadEtcdState(cfg.Auto.Dir)
	if !auto.EtcdStateSealed(cfg, got) || got.DataDir != "/etcd-data/gen-1" || got.Generation != 1 {
		t.Fatalf("rejoined member not sealed, or its data directory lost: %+v", got)
	}
}

func TestHousekeepingIsFrequentUntilSealed(t *testing.T) {
	f := &recGateway{leader: "1", members: recMembers("home", "vps", "witness")}
	cfg := startRecGateway(t, f, "127.0.0.1", "127.0.0.2", "127.0.0.3")
	now := time.Now()
	if !housekeepingDue(cfg, time.Time{}, now) {
		t.Fatal("the first round is not due")
	}
	if !housekeepingDue(cfg, now.Add(-housekeepingUnsealed), now) {
		t.Fatal("a round is not due at once while the state is not sealed")
	}
	if err := RecordEtcdBootstrap(context.Background(), cfg, recClient(cfg), now); err != nil {
		t.Fatal(err)
	}
	if housekeepingDue(cfg, now.Add(-housekeepingUnsealed), now) {
		t.Fatal("a sealed member runs a round more often than every housekeepingInterval")
	}
	if !housekeepingDue(cfg, now.Add(-housekeepingInterval), now) {
		t.Fatal("the periodic round is not due after housekeepingInterval")
	}
	// `member rejoin` writes the whole member list again, between two
	// periodic rounds: the next look runs a round.
	st, _ := auto.LoadEtcdState(cfg.Auto.Dir)
	st.InitialCluster = auto.EtcdInitialCluster(cfg)
	if err := auto.SaveEtcdState(cfg.Auto.Dir, st); err != nil {
		t.Fatal(err)
	}
	if !housekeepingDue(cfg, now.Add(-housekeepingUnsealed), now) {
		t.Fatal("after a rejoin no round is due until the next periodic one")
	}
}
