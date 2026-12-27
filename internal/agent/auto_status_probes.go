package agent

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// Status's diagnostic probes (design D56): every etcd member's own status and
// server certificate, and the peer agent's state. They tell the operator which
// members and which peer answer; the reads (the leader record, Patroni's lock,
// the timeline keys, Patroni, Postgres, the engine) are what the report's
// safety-relevant lines come from, and status always waits for those.
//
// A member on a site that drops packets answers a probe never, so a status
// that waits for every probe takes the probe's whole time (5 s) at every call
// for as long as the site is dark. Status therefore stops waiting for the
// probes still out once all of these hold: its reads are done; the members
// that answered already show quorum (a majority agrees on one leader), which
// no later answer can take back; the certificate of every member that
// answered is in; and every probe still out is of a member, or of the peer,
// whose previous probe ended without an answer too. It then waits
// statusProbeGrace longer, and reports what is still out as "no answer
// within" the time it waited. A member that answered last time is waited for
// as before: a slow link (a new TLS connection over a few hundred
// milliseconds of latency with some loss takes more than a second, see
// etcdgw's statusProbeTimeout) must not make a live member look down, nor
// cost the cluster a tolerated failure in the report. Without quorum among
// the answers, status waits for everything, as before: the missing answers
// could change the quorum line.
//
// A probe that status stops waiting for is not cut short: it runs to its own
// end on a context that status's return does not end, so that its effect on
// the clients (the store client's endpoint order, the peer client's last
// contact) is what it was before, and its outcome is remembered for the next
// status.

// autoProbeTimeout bounds the probes; the reads have autoStatusTimeout. A
// variable for tests.
var autoProbeTimeout = autoStatusTimeout

// statusProbeGrace is how long status waits, once it may stop waiting, for the
// probes still out. A variable for tests.
var statusProbeGrace = time.Second

// memberProber is the store client's probes one member at a time
// (etcdgw.Client's Endpoints, StatusEach and ServerCertsEach). A client
// without them (the tests' fakes) answers Status and ServerCerts all at once,
// and status then waits for both, as before D56.
type memberProber interface {
	Endpoints() []string
	StatusEach(ctx context.Context, each func(i int, st etcdgw.EndpointStatus))
	ServerCertsEach(ctx context.Context, each func(i int, sc etcdgw.ServerCert))
}

var _ memberProber = (*etcdgw.Client)(nil)

// probeMemory is how the latest probe of each etcd member (by endpoint), and
// of the peer (by address), ended, whichever status started it. Latest is by
// when the probe began: one that status stopped waiting for ends after the
// probes of later calls may have, and its outcome is older than theirs.
type probeMemory struct {
	mu      sync.Mutex
	members map[string]probeOutcome
	peers   map[string]probeOutcome
}

type probeOutcome struct {
	begun time.Time
	// silent: the probe ended without an answer.
	silent bool
}

// record keeps the outcome of a probe that began at begun, unless one that
// began later is already kept.
func (m *probeMemory) record(set *map[string]probeOutcome, key string, begun time.Time, silent bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if *set == nil {
		*set = map[string]probeOutcome{}
	}
	if old, ok := (*set)[key]; ok && old.begun.After(begun) {
		return
	}
	(*set)[key] = probeOutcome{begun: begun, silent: silent}
}

// statusProbes are one status's probes.
type statusProbes struct {
	begun   time.Time
	mem     *probeMemory
	peer    PeerClient
	pi      *PeerInfo
	changed chan struct{}

	// silent and silentPeer: the memory as the probes began.
	silent     map[string]bool
	silentPeer bool

	mu sync.Mutex
	// running counts the probe calls that have not returned.
	running int
	// endpoints are the store client's, in its order; nil until known.
	endpoints  []string
	eps        map[int]etcdgw.EndpointStatus
	certsAsked bool
	certs      map[int]etcdgw.ServerCert
	peerAsked  bool
	peerIn     bool
	peerSt     *PeerStatus
}

// startStatusProbes starts status's probes of ec's members and of peer (nil
// for none).
func (a *Agent) startStatusProbes(ctx context.Context, ec EtcdClient, peer PeerClient, pi *PeerInfo) *statusProbes {
	p := &statusProbes{begun: time.Now(), mem: &a.am.probes, peer: peer, pi: pi, changed: make(chan struct{}, 1),
		eps: map[int]etcdgw.EndpointStatus{}, certs: map[int]etcdgw.ServerCert{}, silent: map[string]bool{}}
	p.mem.mu.Lock()
	for ep, o := range p.mem.members {
		p.silent[ep] = o.silent
	}
	p.silentPeer = pi != nil && p.mem.peers[pi.APIAddress].silent
	p.mem.mu.Unlock()

	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), autoProbeTimeout)
	var wg sync.WaitGroup
	spawn := func(f func()) {
		p.mu.Lock()
		p.running++
		p.mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			f()
			p.mu.Lock()
			p.running--
			p.mu.Unlock()
			p.signal()
		}()
	}
	switch mp, ok := ec.(memberProber); {
	case ok:
		p.endpoints = mp.Endpoints()
		p.certsAsked = true
		spawn(func() { mp.StatusEach(pctx, p.gotStatus) })
		spawn(func() { mp.ServerCertsEach(pctx, p.gotCert) })
	case ec != nil:
		spawn(func() {
			sts := ec.Status(pctx)
			eps := make([]string, len(sts))
			for i, st := range sts {
				eps[i] = st.Endpoint
			}
			p.mu.Lock()
			p.endpoints = eps
			p.mu.Unlock()
			for i, st := range sts {
				p.gotStatus(i, st)
			}
		})
		if cp, ok := ec.(certProber); ok {
			p.certsAsked = true
			spawn(func() {
				for i, sc := range cp.ServerCerts(pctx) {
					p.gotCert(i, sc)
				}
			})
		}
	}
	if peer != nil && pi != nil {
		p.peerAsked = true
		spawn(func() { p.gotPeer(a.autoPeerStatus(pctx, peer, pi)) })
	}
	go func() {
		wg.Wait()
		cancel()
	}()
	return p
}

func (p *statusProbes) signal() {
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

func (p *statusProbes) gotStatus(i int, st etcdgw.EndpointStatus) {
	p.mem.record(&p.mem.members, st.Endpoint, p.begun, !st.Reachable)
	p.mu.Lock()
	p.eps[i] = st
	p.mu.Unlock()
	p.signal()
}

func (p *statusProbes) gotCert(i int, sc etcdgw.ServerCert) {
	p.mu.Lock()
	p.certs[i] = sc
	p.mu.Unlock()
	p.signal()
}

func (p *statusProbes) gotPeer(ps *PeerStatus) {
	p.mem.record(&p.mem.peers, ps.Address, p.begun, !ps.Reachable)
	p.mu.Lock()
	p.peerSt, p.peerIn = ps, true
	p.mu.Unlock()
	p.signal()
}

// wait waits until every probe has ended or, once status may stop waiting
// (mayStopLocked), statusProbeGrace has passed and it still may; or until
// ctx ends. The reads are done when it is called.
func (p *statusProbes) wait(ctx context.Context) {
	var grace <-chan time.Time
	started, over := false, false
	for {
		p.mu.Lock()
		done, mayStop := p.running == 0, p.mayStopLocked()
		p.mu.Unlock()
		if done || (mayStop && over) {
			return
		}
		if mayStop && !started {
			started = true
			t := time.NewTimer(statusProbeGrace)
			defer t.Stop()
			grace = t.C
		}
		select {
		case <-p.changed:
		case <-grace:
			over = true
		case <-ctx.Done():
			return
		}
	}
}

// mayStopLocked says whether status may stop waiting for the probes still
// out: the members' answers show quorum, every probe still out is of a member
// or peer whose previous probe had no answer either, and the certificate of
// every member that answered its status probe is in (etcdLeaderCertProblem
// may need it, and a member that answers status answers that too).
func (p *statusProbes) mayStopLocked() bool {
	if p.endpoints == nil {
		return false
	}
	in := make([]etcdgw.EndpointStatus, len(p.endpoints))
	for i, ep := range p.endpoints {
		st, ok := p.eps[i]
		if !ok {
			if !p.silent[ep] {
				return false
			}
			in[i] = etcdgw.EndpointStatus{Endpoint: ep}
			continue
		}
		if _, ok := p.certs[i]; p.certsAsked && !ok {
			return false
		}
		in[i] = st
	}
	if p.peerAsked && !p.peerIn && !p.silentPeer {
		return false
	}
	return etcdgw.Summarise(in).HasQuorum
}

// probeResults are the probes' answers as status reports them.
type probeResults struct {
	eps   []etcdgw.EndpointStatus
	certs []etcdgw.ServerCert
	peer  *PeerStatus
	// noAnswer maps the index of a member whose probe status stopped waiting
	// for to how long it waited.
	noAnswer map[int]string
}

// results are the answers that are in, and for each probe still out a
// member, certificate or peer that gave no answer within the time status
// waited.
func (p *statusProbes) results() probeResults {
	p.mu.Lock()
	defer p.mu.Unlock()
	waited := time.Since(p.begun).Round(10 * time.Millisecond).String()
	why := func(what string) string {
		return fmt.Sprintf("no answer within %s; %s had no answer at the previous status either, so status did not wait "+
			"for it longer once a majority of the etcd members had answered (D56)", waited, what)
	}
	var out probeResults
	for i, ep := range p.endpoints {
		if st, ok := p.eps[i]; ok {
			out.eps = append(out.eps, st)
		} else {
			out.eps = append(out.eps, etcdgw.EndpointStatus{Endpoint: ep, Err: why("this member")})
			if out.noAnswer == nil {
				out.noAnswer = map[int]string{}
			}
			out.noAnswer[i] = waited
		}
		if !p.certsAsked {
			continue
		}
		if sc, ok := p.certs[i]; ok {
			out.certs = append(out.certs, sc)
		} else {
			out.certs = append(out.certs, etcdgw.ServerCert{Endpoint: ep, Err: "no answer within " + waited})
		}
	}
	switch {
	case !p.peerAsked:
	case p.peerIn:
		out.peer = p.peerSt
	default:
		out.peer = &PeerStatus{NodeID: p.pi.NodeID, Address: p.pi.APIAddress, Error: why("the peer"), NoAnswerWithin: waited}
		if lc := p.peer.LastContact(); !lc.IsZero() {
			out.peer.LastContact = lc.UTC()
		}
	}
	return out
}
