package cli

import (
	"context"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/agent"
)

// blackHole accepts TCP connections on ip:port and never answers them, as a
// member on a site that drops packets costs a request its whole timeout.
func blackHole(t *testing.T, ip string, port int) {
	t.Helper()
	l, err := net.Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
	if err != nil {
		t.Skipf("cannot listen on %s: %v", ip, err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
}

// The checks `synha status` adds do not ask again the members the agent has
// just reported unreachable while it shows quorum, and ask StatusDetails and
// ClusterVersions together (D56): a member that never answers costs nothing,
// or one request timeout instead of two, and the findings are the same.
func TestStatusExtraSkipsUnreachableMembers(t *testing.T) {
	old := statusExtraTimeout
	statusExtraTimeout = 2 * time.Second // one second a request
	t.Cleanup(func() { statusExtraTimeout = old })
	n := healthyNode(t, func(n autoNode) *gateway {
		g := newGateway(n)
		g.alarms = []string{"NOSPACE"}
		return g
	}, [3]bool{true, true, false})
	blackHole(t, "127.0.0.3", n.cfg.Auto.Etcd.ClientPort)
	eps := n.cfg.EtcdEndpoints()
	dark := eps[2]
	if !strings.Contains(dark, "127.0.0.3") {
		t.Fatalf("setup: endpoints %v", eps)
	}
	report := func(quorum, darkReachable bool) agent.StatusReport {
		r := agent.StatusReport{Healthy: true, Auto: &agent.AutoStatus{Mode: "auto", Cluster: n.cfg.Auto.Cluster,
			Quorum: &agent.QuorumStatus{Total: 3, Healthy: 2, HasQuorum: quorum}}}
		for _, ep := range eps {
			r.Auto.Etcd = append(r.Auto.Etcd, agent.EtcdMemberStatus{Endpoint: ep, Reachable: ep != dark || darkReachable})
		}
		return r
	}
	findings := func(r agent.StatusReport) []string {
		out := slices.Clone(r.Problems)
		for _, w := range r.Warnings {
			out = append(out, w.Key+": "+w.Message)
		}
		return out
	}
	a := &app{configPath: n.path}
	check := func(r agent.StatusReport) ([]string, time.Duration) {
		start := time.Now()
		a.addAutoHealth(context.Background(), &r)
		return findings(r), time.Since(start)
	}

	skipped, took := check(report(true, false))
	if took > 500*time.Millisecond {
		t.Fatalf("with the member reported unreachable and quorum shown, the checks took %v", took)
	}
	if len(skipped) == 0 || !strings.Contains(strings.Join(skipped, "\n"), "NOSPACE") {
		t.Fatalf("the alarm is not reported: %q", skipped)
	}
	// Reported reachable (an older report, or a member that went dark
	// since): asked, at the cost of one request timeout for both checks.
	asked, took := check(report(true, true))
	if took < 900*time.Millisecond || took > 1800*time.Millisecond {
		t.Fatalf("with the silent member asked, the checks took %v; want one request timeout (1s), not two", took)
	}
	if !slices.Equal(skipped, asked) {
		t.Fatalf("the findings differ:\n%q\n%q", skipped, asked)
	}
	// Without quorum in the report, every member is asked, as before.
	if _, took := check(report(false, false)); took < 900*time.Millisecond {
		t.Fatalf("without quorum in the report, the checks took %v: the member was not asked", took)
	}
}

func TestPeerLineNoAnswer(t *testing.T) {
	p := &agent.PeerStatus{NodeID: "a", Address: "a:7480"}
	if got := peerLine(p); !strings.HasPrefix(got, "a at a:7480: UNREACHABLE (last contact ") {
		t.Errorf("unreachable peer: %q", got)
	}
	p.NoAnswerWithin = "1.12s"
	if got := peerLine(p); !strings.HasPrefix(got, "a at a:7480: UNREACHABLE (no answer within 1.12s; last contact ") {
		t.Errorf("peer status stopped waiting for: %q", got)
	}
}

func TestExtraCheckEndpoints(t *testing.T) {
	eps := []string{"https://10.0.0.1:2379", "https://10.0.0.2:2379", "https://10.0.0.3:2379"}
	members := []agent.EtcdMemberStatus{{Endpoint: eps[0], Reachable: true}, {Endpoint: eps[1] + "/"}, {Endpoint: eps[2], Reachable: true}}
	quorum := &agent.QuorumStatus{Total: 3, Healthy: 2, HasQuorum: true}
	for _, c := range []struct {
		name string
		as   *agent.AutoStatus
		want []string
	}{
		{"quorum: the unreachable member is left out", &agent.AutoStatus{Quorum: quorum, Etcd: members}, []string{eps[0], eps[2]}},
		{"no quorum: every member", &agent.AutoStatus{Quorum: &agent.QuorumStatus{Total: 3, Healthy: 1}, Etcd: members}, eps},
		{"no quorum line: every member", &agent.AutoStatus{Etcd: members}, eps},
		{"no members in the report", &agent.AutoStatus{Quorum: quorum}, eps},
		{"a member the report does not list is kept", &agent.AutoStatus{Quorum: quorum, Etcd: members[:2]}, []string{eps[0], eps[2]}},
	} {
		if got := extraCheckEndpoints(eps, c.as); !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}
