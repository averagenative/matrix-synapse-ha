package agent

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/api"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// Status's probes of the members and the peer (D56).

// probingEtcd is a store client whose members' probes answer one by one, as
// etcdgw's do (memberProber). A member in hang answers no probe until the
// probe's context ends, as one on a site that drops packets; one in
// hangCert answers its status probe but not its certificate probe.
type probingEtcd struct {
	EtcdClient
	mu       sync.Mutex
	hang     map[string]bool
	hangCert map[string]bool
}

func (p *probingEtcd) setHangCert(node string, hang bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hangCert[node] = hang
}

func (p *probingEtcd) setHang(node string, hang bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hang[node] = hang
}

func (p *probingEtcd) hangs(i int) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.hang[autoMembers[i].NodeID]
}

func (p *probingEtcd) Endpoints() []string {
	var out []string
	for _, m := range autoMembers {
		out = append(out, "https://"+m.Address+":2379")
	}
	return out
}

func (p *probingEtcd) StatusEach(ctx context.Context, each func(int, etcdgw.EndpointStatus)) {
	var wg sync.WaitGroup
	for i, st := range p.EtcdClient.Status(ctx) {
		hang := p.hangs(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if hang {
				<-ctx.Done()
				st = etcdgw.EndpointStatus{Endpoint: st.Endpoint, Err: "Post \"" + st.Endpoint + "/v3/maintenance/status\": " + ctx.Err().Error()}
			}
			each(i, st)
		}()
	}
	wg.Wait()
}

func (p *probingEtcd) ServerCertsEach(ctx context.Context, each func(int, etcdgw.ServerCert)) {
	var wg sync.WaitGroup
	for i, sc := range p.EtcdClient.(certProber).ServerCerts(ctx) {
		p.mu.Lock()
		hang := p.hang[autoMembers[i].NodeID] || p.hangCert[autoMembers[i].NodeID]
		p.mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			if hang {
				<-ctx.Done()
				sc = etcdgw.ServerCert{Endpoint: sc.Endpoint, Err: ctx.Err().Error()}
			}
			each(i, sc)
		}()
	}
	wg.Wait()
}

// probeVia gives a's agent a store client whose probes answer member by
// member, the members in hang never.
func probeVia(a *Agent, hang ...string) *probingEtcd {
	a.am.mu.Lock()
	defer a.am.mu.Unlock()
	p := &probingEtcd{EtcdClient: a.am.etcd, hang: map[string]bool{}, hangCert: map[string]bool{}}
	for _, n := range hang {
		p.hang[n] = true
	}
	a.am.etcd = p
	return p
}

// hangPeer is a peer that answers as its scriptPeer does, or, while hang is
// set, not until the call's context ends.
type hangPeer struct {
	*scriptPeer
	hang atomic.Bool
}

func (p *hangPeer) State(ctx context.Context) (api.NodeState, error) {
	if p.hang.Load() {
		<-ctx.Done()
		return api.NodeState{}, ctx.Err()
	}
	return p.scriptPeer.State(ctx)
}

// shortProbes bounds status's probes to timeout and its grace to grace for
// the test.
func shortProbes(t *testing.T, timeout, grace time.Duration) {
	t.Helper()
	oldT, oldG := autoProbeTimeout, statusProbeGrace
	autoProbeTimeout, statusProbeGrace = timeout, grace
	t.Cleanup(func() { autoProbeTimeout, statusProbeGrace = oldT, oldG })
}

func timedStatus(a *Agent) (StatusReport, time.Duration) {
	start := time.Now()
	r := a.Status(ctx)
	return r, time.Since(start)
}

func etcdMember(t *testing.T, r StatusReport, node string) EtcdMemberStatus {
	t.Helper()
	for _, m := range r.Auto.Etcd {
		if m.Member == node {
			return m
		}
	}
	t.Fatalf("no etcd member %s in %+v", node, r.Auto.Etcd)
	return EtcdMemberStatus{}
}

// sameVerdict fails when two reports differ in what status decides from: the
// reads, the quorum, the problems and whether the node is healthy.
func sameVerdict(t *testing.T, what string, r1, r2 StatusReport) {
	t.Helper()
	j := func(v any) string { b, _ := json.Marshal(v); return string(b) }
	a1, a2 := r1.Auto, r2.Auto
	if j(a1.LeaderRecord) != j(a2.LeaderRecord) || a1.LeaderRecordError != a2.LeaderRecordError ||
		a1.LockHolder != a2.LockHolder || a1.LockHolderError != a2.LockHolderError || j(a1.Quorum) != j(a2.Quorum) ||
		j(a1.EtcdLeader) != j(a2.EtcdLeader) || j(r1.Problems) != j(r2.Problems) || r1.Healthy != r2.Healthy {
		t.Fatalf("%s: the reports differ:\n%s\n%s", what, j(r1), j(r2))
	}
}

const (
	testProbeTimeout = time.Second
	testProbeGrace   = 100 * time.Millisecond
	// fastStatus: well under the probe's time, well over the grace.
	fastStatus = 700 * time.Millisecond
)

// A witness with a member on a site that drops packets: the first status
// waits for that member's probe to end, as before; the next ones, once the
// other two have answered, wait only the grace for it and report "no answer
// within", with the same record, lock, quorum and problems. A member that
// answers again is waited for again in full.
func TestAutoStatusDarkMemberWitness(t *testing.T) {
	shortProbes(t, testProbeTimeout, testProbeGrace)
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	w := newTestWitness(t, aw)
	pe := probeVia(w, "a")
	aw.etcd.setMemberDown("a", true)

	r1, took := timedStatus(w)
	if took < testProbeTimeout-50*time.Millisecond {
		t.Fatalf("the first status took %v: it did not wait for the member's probe (%v), which had answered before", took, testProbeTimeout)
	}
	if m := etcdMember(t, r1, "a"); m.Reachable || m.NoAnswerWithin != "" || !strings.Contains(m.Error, "deadline exceeded") {
		t.Fatalf("first status, member a = %+v", m)
	}
	if r1.Auto.LeaderRecord == nil || r1.Auto.LeaderRecord.Node != "a" || !r1.Auto.Quorum.HasQuorum || r1.Auto.Quorum.Healthy != 2 {
		t.Fatalf("first status: record %+v, quorum %+v", r1.Auto.LeaderRecord, r1.Auto.Quorum)
	}

	for i := range 2 {
		r2, took := timedStatus(w)
		if took > fastStatus {
			t.Fatalf("status %d took %v with member a silent again; want well under %v", i+2, took, testProbeTimeout)
		}
		m := etcdMember(t, r2, "a")
		if m.Reachable || m.NoAnswerWithin == "" || !strings.HasPrefix(m.Error, "no answer within "+m.NoAnswerWithin+";") {
			t.Fatalf("status %d, member a = %+v", i+2, m)
		}
		for _, n := range []string{"b", "w"} {
			if m := etcdMember(t, r2, n); !m.Reachable || m.NoAnswerWithin != "" {
				t.Fatalf("status %d, member %s = %+v", i+2, n, m)
			}
		}
		sameVerdict(t, "a silent member", r1, r2)
	}

	// a answers again: it is waited for in full the next time it is silent.
	aw.etcd.setMemberDown("a", false)
	pe.setHang("a", false)
	if m := etcdMember(t, w.Status(ctx), "a"); !m.Reachable {
		t.Fatalf("member a answers again, status shows %+v", m)
	}
	aw.etcd.setMemberDown("a", true)
	pe.setHang("a", true)
	r4, took := timedStatus(w)
	if took < testProbeTimeout-50*time.Millisecond {
		t.Fatalf("status took %v: it did not wait for a member whose previous probe answered", took)
	}
	if m := etcdMember(t, r4, "a"); m.Reachable || m.NoAnswerWithin != "" {
		t.Fatalf("member a = %+v", m)
	}
}

// A member that answers its status probe is waited for until its certificate
// probe answers too, even while another member is cut short: the expired
// certificate of etcd's leader is a problem status must not miss.
func TestAutoStatusWaitsForAnsweringMembersCertificate(t *testing.T) {
	shortProbes(t, testProbeTimeout, testProbeGrace)
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	w := newTestWitness(t, aw)
	pe := probeVia(w, "a")
	aw.etcd.setMemberDown("a", true)
	_ = w.Status(ctx) // a's probe ends without an answer
	if _, took := timedStatus(w); took > fastStatus {
		t.Fatalf("setup: status took %v", took)
	}
	pe.setHangCert("b", true)
	r, took := timedStatus(w)
	if took < testProbeTimeout-50*time.Millisecond {
		t.Fatalf("status took %v: it did not wait for the certificate of b, whose member answered", took)
	}
	if m := etcdMember(t, r, "a"); m.NoAnswerWithin != "" {
		t.Fatalf("member a = %+v: status waited for everything, a's probe included", m)
	}
}

// Without quorum among the members that answer, status waits for every probe
// at every call: the missing answers could change the quorum line.
func TestAutoStatusWaitsWithoutQuorum(t *testing.T) {
	shortProbes(t, testProbeTimeout, testProbeGrace)
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	aw.addData("b", autoOpts{})
	serving(t, aw, a)
	w := newTestWitness(t, aw)
	probeVia(w, "a", "b")
	aw.etcd.setMemberDown("a", true)
	aw.etcd.setMemberDown("b", true)
	for i := range 2 {
		r, took := timedStatus(w)
		if took < testProbeTimeout-50*time.Millisecond {
			t.Fatalf("status %d took %v without quorum among the answers; want the probe's full %v", i+1, took, testProbeTimeout)
		}
		if r.Auto.Quorum.HasQuorum {
			t.Fatalf("status %d: quorum %+v", i+1, r.Auto.Quorum)
		}
		for _, n := range []string{"a", "b"} {
			if m := etcdMember(t, r, n); m.Reachable || m.NoAnswerWithin != "" {
				t.Fatalf("status %d, member %s = %+v", i+1, n, m)
			}
		}
	}
}

// A data node with the other data node's site dark: its etcd member and its
// agent are both silent. The first status waits for them; the next waits only
// the grace, names both as not answering, and decides as before.
func TestAutoStatusDarkPeer(t *testing.T) {
	shortProbes(t, testProbeTimeout, testProbeGrace)
	aw := newAutoWorld(t)
	peer := &hangPeer{scriptPeer: &scriptPeer{state: api.NodeState{NodeID: "a", Role: "leader"}}}
	aw.setPeer("b", peer)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{peer: &PeerInfo{NodeID: "a", APIAddress: "a:7480"}, token: "tok"})
	serving(t, aw, a)
	mustAutoTick(t, b)
	if r := b.agent().Status(ctx); r.Peer == nil || !r.Peer.Reachable {
		t.Fatalf("setup: peer = %+v", r.Peer)
	}
	probeVia(b.agent(), "a")
	aw.etcd.setMemberDown("a", true)
	peer.hang.Store(true)

	r1, took := timedStatus(b.agent())
	if took < testProbeTimeout-50*time.Millisecond {
		t.Fatalf("the first status took %v: it did not wait for the peer and the member, which had answered before", took)
	}
	if r1.Peer == nil || r1.Peer.Reachable || r1.Peer.NoAnswerWithin != "" || !strings.Contains(r1.Peer.Error, "deadline exceeded") {
		t.Fatalf("first status, peer = %+v", r1.Peer)
	}
	r2, took := timedStatus(b.agent())
	if took > fastStatus {
		t.Fatalf("status took %v with the peer and member a silent again; want well under %v", took, testProbeTimeout)
	}
	p := r2.Peer
	if p == nil || p.Reachable || p.NodeID != "a" || p.Address != "a:7480" || p.NoAnswerWithin == "" ||
		!strings.HasPrefix(p.Error, "no answer within "+p.NoAnswerWithin+";") {
		t.Fatalf("peer = %+v", p)
	}
	if m := etcdMember(t, r2, "a"); m.Reachable || m.NoAnswerWithin == "" {
		t.Fatalf("member a = %+v", m)
	}
	sameVerdict(t, "a silent peer", r1, r2)
}

// A silent peer whose etcd member answers is cut short too, once the members
// show quorum; a silent peer is waited for in full while the members do not
// show quorum.
func TestAutoStatusSilentPeerNeedsQuorum(t *testing.T) {
	shortProbes(t, testProbeTimeout, testProbeGrace)
	aw := newAutoWorld(t)
	peer := &hangPeer{scriptPeer: &scriptPeer{state: api.NodeState{NodeID: "a", Role: "leader"}}}
	peer.hang.Store(true)
	aw.setPeer("b", peer)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{peer: &PeerInfo{NodeID: "a", APIAddress: "a:7480"}, token: "tok"})
	serving(t, aw, a)
	mustAutoTick(t, b)
	pe := probeVia(b.agent())
	if _, took := timedStatus(b.agent()); took < testProbeTimeout-50*time.Millisecond {
		t.Fatalf("the first status took %v", took)
	}
	r, took := timedStatus(b.agent())
	if took > fastStatus || r.Peer == nil || r.Peer.NoAnswerWithin == "" {
		t.Fatalf("status took %v, peer %+v", took, r.Peer)
	}
	// Only this node's member answers: the first status waits for the two
	// that answered before, and the next, with all three silent ones silent
	// before too, waits for them all the same.
	pe.setHang("a", true)
	pe.setHang("w", true)
	for i := range 2 {
		r, took := timedStatus(b.agent())
		if took < testProbeTimeout-50*time.Millisecond {
			t.Fatalf("status %d took %v with only this node's member answering", i+1, took)
		}
		if r.Peer.NoAnswerWithin != "" || r.Auto.Quorum.HasQuorum {
			t.Fatalf("status %d: peer %+v, quorum %+v", i+1, r.Peer, r.Auto.Quorum)
		}
	}
}

// With every member and the peer answering, the probes answer member by
// member or all at once: the report is the same, and status does not wait.
func TestAutoStatusAllAnsweringUnchanged(t *testing.T) {
	shortProbes(t, testProbeTimeout, testProbeGrace)
	aw := newAutoWorld(t)
	aw.setPeer("b", &scriptPeer{state: api.NodeState{NodeID: "a", Role: "leader"}})
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{peer: &PeerInfo{NodeID: "a", APIAddress: "a:7480"}, token: "tok"})
	serving(t, aw, a)
	mustAutoTick(t, b)
	w := newTestWitness(t, aw)
	j := func(v any) string { out, _ := json.Marshal(v); return string(out) }
	for _, n := range []*Agent{b.agent(), w} {
		before, took1 := timedStatus(n)
		probeVia(n)
		after, took2 := timedStatus(n)
		if took1 > fastStatus || took2 > fastStatus {
			t.Fatalf("%s: status took %v and %v", n.cfg.NodeID, took1, took2)
		}
		sameVerdict(t, n.cfg.NodeID, before, after)
		for _, r := range []StatusReport{before, after} {
			if r.Peer != nil {
				r.Peer.LastContact = time.Time{} // the fake's own clock
			}
		}
		if j(before.Auto.Etcd) != j(after.Auto.Etcd) || j(before.Peer) != j(after.Peer) || j(before.Warnings) != j(after.Warnings) {
			t.Fatalf("%s: the reports differ:\n%s\n%s", n.cfg.NodeID, j(before), j(after))
		}
		if strings.Contains(j(after), "no_answer_within") {
			t.Fatalf("%s: %s", n.cfg.NodeID, j(after))
		}
	}
}
