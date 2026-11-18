package cli

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

func autoReport(healthy bool) agent.StatusReport {
	r := agent.StatusReport{
		Time:    time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC),
		Healthy: healthy,
		Node: agent.NodeStatus{
			NodeID: "a", Role: "leader", Epoch: 4,
			Synapse:  agent.SynapseStatus{Found: true, Running: true, Healthy: true},
			Postgres: agent.PostgresStatus{Running: true, Writable: true, CurrentLSN: "0/3000000", Mode: "async"},
			Traffic:  agent.TrafficStatus{Backend: "proxy", Announced: true},
			Engine:   agent.EngineStatus{Kind: "docker", Version: "27", Socket: "/var/run/docker.sock"},
		},
		Auto: &agent.AutoStatus{
			Mode: "auto", Cluster: "synha",
			Epoch:        &agent.AutoEpochStatus{Confirmed: true, Epoch: 4, Floor: 4},
			LockHolder:   "a",
			LeaderRecord: &agent.LeaderRecordStatus{Node: "a", Epoch: 4},
			Quorum:       &agent.QuorumStatus{Total: 3, Healthy: 2, HasQuorum: true, Tolerates: 0},
			Etcd: []agent.EtcdMemberStatus{
				{Endpoint: "https://10.0.0.1:2379", Member: "a", Reachable: true, Leader: true},
				{Endpoint: "https://10.0.0.2:2379", Member: "b", Reachable: true},
				{Endpoint: "https://10.0.0.3:2379", Member: "w", Error: "connection refused"},
			},
			Patroni: &agent.PatroniStatus{URL: "http://synapse-postgres:8008", Reachable: true, Role: "primary", State: "running",
				Timeline: 2, HoldsLock: true, LockHoldingPrimary: true, Leader: "a",
				Members: []agent.PatroniMemberStatus{
					{Name: "a", Role: "leader", State: "running", Timeline: 2},
					{Name: "b", Role: "replica", State: "streaming", Timeline: 2, LagBytes: 128},
				}},
		},
		Warnings: []agent.Warning{{Key: "auto.quorum", Message: "the coordination store tolerates no further failure",
			Since: time.Date(2026, 11, 17, 11, 0, 0, 0, time.UTC)}},
	}
	if !healthy {
		r.Problems = []string{"this node holds the leader lock but Synapse is not healthy"}
	}
	return r
}

func TestAutoStatusRendering(t *testing.T) {
	f := newFakeAgent(t, statusAgent(autoReport(true)))
	out, _, err := run(t, false, "", "--socket", f.sock, "status")
	if err != nil {
		t.Fatalf("err = %v", err)
	}
	for _, want := range []string{
		"a  leader  epoch 4  healthy", "auto, cluster synha", "4, confirmed in the store",
		"primary, running, timeline 2, holds the leader lock", "member b: replica, streaming, timeline 2, 128 bytes behind",
		"held by a", "a at epoch 4", "quorum, 2 of 3 members healthy, tolerates 0 more failure(s)",
		"w https://10.0.0.3:2379: UNREACHABLE: connection refused", "a https://10.0.0.1:2379: healthy, etcd leader",
		"tolerates no further failure",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "Fence") || strings.Contains(out, "none has joined") {
		t.Errorf("manual-mode lines in auto-mode output:\n%s", out)
	}
}

func TestAutoStatusExitCodes(t *testing.T) {
	f := newFakeAgent(t, statusAgent(autoReport(false)))
	out, _, err := run(t, false, "", "--socket", f.sock, "status")
	var ee *ExitError
	if !errors.As(err, &ee) || ee.Code != exitUnhealthy {
		t.Fatalf("err = %#v", err)
	}
	if !strings.Contains(out, "UNHEALTHY") || !strings.Contains(out, "Synapse is not healthy") {
		t.Fatalf("output:\n%s", out)
	}

	w := agent.StatusReport{Healthy: true, Node: agent.NodeStatus{NodeID: "w", Role: "witness", Epoch: 4},
		Auto: &agent.AutoStatus{Mode: "witness", Cluster: "synha", LockHolder: "a",
			Quorum: &agent.QuorumStatus{Total: 3, Healthy: 3, HasQuorum: true, Tolerates: 1}}}
	f = newFakeAgent(t, statusAgent(w))
	out, _, err = run(t, false, "", "--socket", f.sock, "status")
	if err != nil {
		t.Fatalf("healthy witness: err = %v", err)
	}
	for _, unwanted := range []string{"Synapse", "Postgres", "Engine", "Peer"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("witness output shows %s:\n%s", unwanted, out)
		}
	}
}
