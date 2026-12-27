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

func TestAutoStatusRendersLeaseAndFencing(t *testing.T) {
	r := autoReport(true)
	r.Auto.Lease = &agent.LeaseStatus{Epoch: 4, Valid: true, Length: "20s", ConfirmedAgo: "400ms", StopIn: "12.6s"}
	r.Auto.Fence = &agent.PostgresFenceStatus{Enabled: true, Armed: true, LockDeadlineIn: "24.1s", PatroniWatchdog: "off",
		Kills: 1, LastKill: time.Date(2026, 11, 17, 11, 0, 0, 0, time.UTC), LastKillReason: "the store shows the leader lock held by b"}
	r.Auto.PatroniConfig = &agent.PatroniConfigStatus{CheckedAt: r.Time}
	var b strings.Builder
	if err := renderStatus(&b, r); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, want := range []string{
		"Lease", "epoch 4, confirmed 400ms ago; Synapse is stopped in 12.6s unless confirmed again (lease 20s)",
		"Fencing", "agent watchdog armed, lock ends in 24.1s unless renewed, KILLED Postgres 1 time(s)", "Patroni watchdog off",
		"Patroni cfg", "matches this node's configuration",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	r.Auto.Lease = &agent.LeaseStatus{Epoch: 5, Length: "20s", WaitLeft: "14.2s"}
	r.Auto.LeaderRecord.Released = true
	b.Reset()
	if err := renderStatus(&b, r); err != nil {
		t.Fatal(err)
	}
	if out := b.String(); !strings.Contains(out, "WAITING 14.2s more") || !strings.Contains(out, "released (its Synapse is stopped)") {
		t.Errorf("wait or release not shown:\n%s", out)
	}
}

// A rejoin that has not completed: before Patroni accepts it, while it
// copies, and stalled.
func TestRejoinLine(t *testing.T) {
	began, re := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC), time.Date(2026, 12, 20, 10, 0, 5, 0, time.UTC)
	for _, c := range []struct {
		rj   agent.RejoinStatus
		want string
	}{
		{agent.RejoinStatus{Began: began}, "began 2026-12-20T10:00:00Z; Patroni has not accepted the reinitialization yet"},
		{agent.RejoinStatus{Began: began, Reinitialized: re},
			"began 2026-12-20T10:00:00Z; Patroni copies the leader's database since 2026-12-20T10:00:05Z"},
		{agent.RejoinStatus{Began: began, Reinitialized: re, Stalled: true},
			"began 2026-12-20T10:00:00Z; Patroni copies the leader's database since 2026-12-20T10:00:05Z: STALLED (see problems)"},
	} {
		if got := rejoinLine(&c.rj); got != c.want {
			t.Errorf("got  %q\nwant %q", got, c.want)
		}
	}
	r := autoReport(true)
	r.Auto.Rejoin = &agent.RejoinStatus{Began: began}
	var b strings.Builder
	if err := renderStatus(&b, r); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "Rejoin") {
		t.Errorf("the rejoin is not rendered:\n%s", b.String())
	}
}

// The WAL position standoff (D53): the run, why the agent does not ask, and
// its last request.
func TestStandoffLine(t *testing.T) {
	since := time.Date(2026, 12, 24, 18, 24, 22, 0, time.UTC)
	s := &agent.StandoffStatus{Since: since, Due: since.Add(50 * time.Second), Blocked: "a is not in Patroni's view of the cluster"}
	want := "no member has held the leader lock since 2026-12-24T18:24:22Z; the agent asks Patroni for a failover to this node " +
		"from 2026-12-24T18:25:12Z, NOT NOW: a is not in Patroni's view of the cluster"
	if got := standoffLine(s); got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	s = &agent.StandoffStatus{Asked: &agent.StandoffAsk{At: since.Add(50 * time.Second), LeaderlessSeconds: 50, Timeline: 8, Other: "a",
		OtherTimeline: 6, Result: "Patroni confirmed the failover"}}
	want = "asked Patroni for a failover to this node at 2026-12-24T18:25:12Z, after 50s without a leader (D53): Patroni confirmed the failover"
	if got := standoffLine(s); got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	r := autoReport(true)
	r.Auto.Timeline = &agent.TimelineStatus{Level: "ok", Standoff: s}
	var b strings.Builder
	if err := renderStatus(&b, r); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), "Standoff") {
		t.Errorf("the standoff is not rendered:\n%s", b.String())
	}
}

// The agent's reads of the store in the last minute, against their budget.
func TestStoreReadsLine(t *testing.T) {
	got := storeReadsLine(&agent.StoreReadStatus{Budget: "3.5s", Last: "1.2s", Max: "2.1s", Reads: 40, Failed: 1, Slow: true,
		LongestGap: "5.4s", StopAfter: "13s"})
	want := "40 in the last minute, the longest 2.1s, the last 1.2s, 1 FAILED (a read may take 3.5s); " +
		"the lease went up to 5.4s without a renewal (Synapse stops at 13s); SLOW (see warnings)"
	if got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
}

func TestEtcdLeaderLine(t *testing.T) {
	for _, c := range []struct {
		l    agent.EtcdLeaderStatus
		want string
	}{
		{agent.EtcdLeaderStatus{Member: "b", Term: 7, Choice: "standby", Placement: "placed", Why: "the standby's member (b) is healthy and caught up"},
			"leadership: b's member (term 7); kept on the standby node's member; placed: the standby's member (b) is healthy and caught up"},
		{agent.EtcdLeaderStatus{Member: "a", Term: 7, Choice: "serving", Placement: "waiting", Why: "the last move was 20s ago"},
			"leadership: a's member (term 7); kept on the serving node's member; waiting: the last move was 20s ago"},
		{agent.EtcdLeaderStatus{Member: "b", Term: 7, Placement: "not serving", Why: "this node does not serve"},
			"leadership: b's member (term 7); placed by the serving node"},
		{agent.EtcdLeaderStatus{Member: "a", Term: 3, Placement: "off", Why: "auto.etcd.place_leader is false"},
			"leadership: a's member (term 3); placement off (auto.etcd.place_leader)"},
		{agent.EtcdLeaderStatus{Term: 9}, "leadership: no member that answers leads (term 9)"},
		{agent.EtcdLeaderStatus{Member: "w", Term: 4}, "leadership: w's member (term 4)"},
	} {
		if got := etcdLeaderLine(&c.l); got != c.want {
			t.Errorf("got  %q\nwant %q", got, c.want)
		}
	}
}

// D48: a Synapse that failed its last probe but is still routable says so,
// rather than "healthy" or a bare "not healthy".
func TestSynapseLineFailedProbeStillRoutable(t *testing.T) {
	got := synapseLine(agent.SynapseStatus{Found: true, Running: true, Routable: true, FailedProbes: 1, FailureLimit: 3,
		LastError: "health check: timeout"})
	want := "running, last health probe failed (1 of 3 before a restart), still routable: health check: timeout"
	if got != want {
		t.Errorf("synapseLine = %q, want %q", got, want)
	}
	got = synapseLine(agent.SynapseStatus{Found: true, Running: true, FailedProbes: 3, FailureLimit: 3, ConsecutiveFailures: 3})
	if !strings.HasPrefix(got, "running, not healthy") {
		t.Errorf("synapseLine of a non-routable Synapse = %q", got)
	}
}

// D54: a start that the back-off holds says how many starts failed, why the
// last one did, and when the next comes.
func TestSynapseLineStartBackoff(t *testing.T) {
	next := time.Date(2026, 12, 27, 12, 0, 40, 0, time.UTC)
	got := synapseLine(agent.SynapseStatus{Found: true, StartFailures: 3, NextStart: next,
		StartFailure: "the container stopped (exit code 1) before Synapse passed a health check",
		Reason:       "3 failed starts in a row; the next start waits until 2026-12-27T12:00:40Z"})
	want := "stopped, start BACKING OFF after 3 failed starts in a row (last: the container stopped (exit code 1) before Synapse " +
		"passed a health check); next start at 2026-12-27T12:00:40Z"
	if got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	got = synapseLine(agent.SynapseStatus{Found: true, StartFailures: 1, NextStart: next, StartFailure: "x"})
	if want := "stopped, start BACKING OFF after 1 failed start (last: x); next start at 2026-12-27T12:00:40Z"; got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	// Failed starts without a held start (Synapse runs again): no back-off.
	got = synapseLine(agent.SynapseStatus{Found: true, Running: true, StartFailures: 3})
	if strings.Contains(got, "BACKING OFF") {
		t.Errorf("synapseLine of a running Synapse = %q", got)
	}
}
