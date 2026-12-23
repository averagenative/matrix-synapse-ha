package cli

import (
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/auto"
)

// controlFake serves the agent's control socket: status, and the
// accept-store operation, which it records.
type controlFake struct {
	mu       sync.Mutex
	lost     string
	accepted []agent.AcceptStoreRequest
}

func serveControl(t *testing.T, path string, c *controlFake) {
	t.Helper()
	l, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+agent.RouteStatus, func(w http.ResponseWriter, _ *http.Request) {
		c.mu.Lock()
		defer c.mu.Unlock()
		api.WriteJSON(w, http.StatusOK, agent.StatusReport{Auto: &agent.AutoStatus{EtcdClusterID: "1111", StoreLost: c.lost}})
	})
	mux.HandleFunc("POST "+agent.RouteAcceptStore, func(w http.ResponseWriter, r *http.Request) {
		var req agent.AcceptStoreRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		c.mu.Lock()
		c.accepted = append(c.accepted, req)
		was := c.lost
		c.lost = ""
		c.mu.Unlock()
		api.WriteJSON(w, http.StatusOK, agent.AcceptStoreResult{ClusterID: req.ClusterID, PreviousClusterID: "1111",
			WasLost: was, EpochFloor: req.EpochFloor, PostgresHeldDown: true, Message: "accepted"})
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
}

func TestAcceptStore(t *testing.T) {
	e := newBootEnv(t, nil)
	ctl := &controlFake{lost: "etcd answers as another cluster"}
	serveControl(t, e.n.cfg.Listen.Control, ctl)

	// The other data node cannot be asked: refused without a floor.
	registerPeer(t, e.n, "vps", closedAddr(t))
	if _, err := e.cli(t, "auto", "accept-store", "--yes"); err == nil || !strings.Contains(err.Error(), "--epoch-floor") {
		t.Fatalf("unknown other node: %v", err)
	}
	if len(ctl.accepted) != 0 {
		t.Fatal("accepted although the floor was unknown")
	}

	// The other node answers: its epoch is the floor, and the agent is told
	// the cluster ID etcd reports now.
	servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps", Epoch: 7})
	out, err := e.cli(t, "auto", "accept-store", "--yes")
	if err != nil {
		t.Fatal(err)
	}
	if len(ctl.accepted) != 1 || ctl.accepted[0].ClusterID != e.gw.clusterID || ctl.accepted[0].EpochFloor != 7 {
		t.Fatalf("accept-store requests %+v, want cluster %s floor 7", ctl.accepted, e.gw.clusterID)
	}
	for _, want := range []string{"confirmed etcd cluster " + e.gw.clusterID, "no longer holds the store as lost", "compose start postgres"} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}

	// An explicit floor wins.
	if _, err := e.cli(t, "auto", "accept-store", "--yes", "--epoch-floor", "12"); err != nil {
		t.Fatal(err)
	}
	if got := ctl.accepted[len(ctl.accepted)-1].EpochFloor; got != 12 {
		t.Fatalf("floor %d, want 12", got)
	}
}

func TestAcceptStoreRefusesARegisteredCluster(t *testing.T) {
	for _, key := range []func(string) string{auto.InitializeKey, auto.PatroniLeaderKey} {
		e := newBootEnv(t, nil)
		e.gw.kv[key(e.n.cfg.Auto.Cluster)] = "7000000000000000002"
		ctl := &controlFake{lost: "x"}
		serveControl(t, e.n.cfg.Listen.Control, ctl)
		servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps", Epoch: 3})
		if _, err := e.cli(t, "auto", "accept-store", "--yes"); err == nil || !strings.Contains(err.Error(), "--cluster-registered") {
			t.Fatalf("%s present: %v", key("c"), err)
		}
		if len(ctl.accepted) != 0 {
			t.Fatal("accepted a store that holds a Patroni cluster")
		}
		if _, err := e.cli(t, "auto", "accept-store", "--yes", "--cluster-registered"); err != nil {
			t.Fatalf("with --cluster-registered: %v", err)
		}
	}
}

func TestRestoreRefusesWhileStoreIsHeldLost(t *testing.T) {
	e := newBootEnv(t, nil)
	serveControl(t, e.n.cfg.Listen.Control, &controlFake{lost: "etcd answers as another cluster"})
	servePeer(t, e.n, clusterToken(t, e.n), api.NodeState{NodeID: "vps"})
	_, err := e.cli(t, "auto", "bootstrap", "restore", "--sysid", "7000000000000000002", "--yes")
	if err == nil || !strings.Contains(err.Error(), "accept-store") {
		t.Fatalf("restore while the store is held lost: %v", err)
	}
	if _, found := e.designation(t); found {
		t.Fatal("a designation was written")
	}
}

// cli runs any synha command against e's configuration.
func (e bootEnv) cli(t *testing.T, args ...string) (string, error) {
	t.Helper()
	out, errOut, err := run(t, false, "", append([]string{"--config", e.n.path}, args...)...)
	return out + errOut, err
}
