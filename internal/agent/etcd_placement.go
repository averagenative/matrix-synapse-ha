package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/auto"
	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// etcd leadership placement (design D43).
//
// When the member that leads etcd's raft dies, the other two have no leader
// until one of them wins an election: up to about two election timeouts plus
// round trips (10 s with the 5 s election timeout). Patroni's keepalive on
// the serving node may run out of retries in that time and demote, and the
// election gives every lease, Patroni's leader lock included, a full
// time-to-live again, which lengthens a failover. The serving node's agent
// therefore keeps leadership where losing a member costs the least, as
// auto.etcd.place_leader chooses:
//
//   - standby (the default): on the standby's member while that member
//     answers this node, is a voter, reports no alarm, follows the current
//     leader in the current term and has applied the leader's committed
//     index to within placeMaxLag entries. Losing the serving node then
//     costs no election, so its lock expires one ttl after its last renewal
//     (the fast path of an unplanned failover), and losing the witness
//     costs nothing. Else on this node's own member, on the same
//     conditions: with the standby gone there is no failover target, and
//     losing the witness next costs nothing either. Exposed: losing the
//     standby while its member leads;
//   - serving: on this node's own member, else on the standby's, on the
//     same conditions. Losing the standby or the witness costs nothing;
//     losing the serving node costs an election (the slower failover);
//   - either way, never on the witness's member while a data node's member
//     can lead; off: no placement at all.
//
// Only the serving node's agent moves leadership: a standby's and a
// witness's agent only report where it is. It moves at most once every
// placeMinGap, never while an operation (a switchover among them) or a
// handover runs, never in a takeover wait and never while this node may not
// serve. Operations wait for a move in flight (Agent.placeMu), at most
// placeMoveTimeout; a move etcd did not confirm in time is checked by
// reading who leads, after the exclusion is released. It stops moving for placeBackoff when the member it
// keeps leadership on lost it placeLossLimit times in a row without a move
// of its own (see placeState.losses). A file named PlacementHoldFile in the
// state dir holds it for placeHoldMax from the file's modification time, for
// tests and for maintenance that places leadership by hand.
//
// Certificates. A member whose server certificate has expired keeps the
// connections it has (raft's streams among them) but gets no new one: no
// client and no other member can open a connection to it, and it cannot
// open one to them, so lease renewals that followers pass to it fail and a
// member whose link to it breaks stays cut off. Each round therefore also
// opens a new connection to every member and reads the certificate it
// presents (etcdgw.Client.ServerCerts). Leadership is never given to a
// member whose certificate expires within placeCertMargin, and it is moved
// off such a member at once: neither placeMinGap nor the back-off holds
// that move back, only a failed one of its own (placeMinGap until the next
// try). When no data node's member can take it, it stays, unless the
// leader's certificate has expired: then any member with a valid
// certificate that can otherwise lead is better than staying, the data
// nodes' first and the witness's last. A transfer must be sent to the
// leader, whose expired certificate this node's connections refuse; that
// one request goes over a connection of its own that accepts it
// (etcdgw.Client.MoveLeaderPastExpiry), for etcdgw.PastExpiryLimit after the
// expiry. Later, the placer sends none and says what to do instead.

const (
	// placeEvery is how often the serving agent looks at the leadership.
	placeEvery = 10 * time.Second
	// placeMinGap is the least time between two moves.
	placeMinGap = time.Minute
	// placeMaxLag is how many raft entries a member's applied index may be
	// behind the leader's committed index for it to be given leadership.
	// The cluster commits a few entries a second at most (Patroni's and the
	// agents' writes; lease renewals are not raft entries), so a member that
	// follows lags by a handful; one that is catching up after a restart, or
	// whose disk stalls, lags by more.
	placeMaxLag = 100
	// placeLossLimit placements in a row that lost leadership without a move
	// of the agent's own start a back-off of placeBackoff. A placement that
	// held for placeSettled ends the run.
	placeLossLimit = 2
	placeBackoff   = 10 * time.Minute
	placeSettled   = 10 * time.Minute
	// placeWarnAfter is how long leadership may be away from where the agent
	// wants it before status warns.
	placeWarnAfter = 3 * time.Minute
	// placeStatusTimeout bounds one round of status answers, and
	// placeMoveTimeout one move, which operations wait for: etcd's election
	// timeout (5 s, internal/auto) and a heartbeat's poll, since raft gives
	// up a transfer the target has not completed within one election
	// timeout, so a later answer can only be a timeout. Who leads is then
	// read after the operations' exclusion is released.
	placeStatusTimeout = 5 * time.Second
	placeMoveTimeout   = 6 * time.Second
	// placeHoldMax is how long PlacementHoldFile holds the agent after its
	// modification time.
	placeHoldMax = time.Hour
	// placeCertMargin is how long a member's certificate must stay valid for
	// the member to be given leadership. It is the validity below which
	// `synha auto check` fails and asks for a renewal now
	// (auto.MinCertValidity): from that point the placement stops relying on
	// the member, at a quiet time and days before the certificate ends, with
	// room for an agent that is down, a failover in between and clocks that
	// differ. What it costs while the certificate is not renewed is the
	// other placement (leadership on the serving node's member, or on the
	// standby's with place_leader serving).
	placeCertMargin = auto.MinCertValidity
)

// PlacementHoldFile is the file in the state dir that holds the placement
// of etcd's leadership (D43) for an hour from its modification time.
const PlacementHoldFile = "etcd_leader_hold"

// etcdMaintenance is what the placement needs of the store: every member's
// own status and server certificate, and a transfer of leadership sent to
// the leader (over a connection that accepts its expired certificate, when
// it has one).
type etcdMaintenance interface {
	StatusDetails(ctx context.Context) []etcdgw.StatusDetail
	ServerCerts(ctx context.Context) []etcdgw.ServerCert
	MoveLeader(ctx context.Context, endpoint string, targetID uint64) error
	MoveLeaderPastExpiry(ctx context.Context, endpoint string, targetID uint64) error
}

var _ etcdMaintenance = (*etcdgw.Client)(nil)

// Member roles as the placement sees them.
const (
	placeSelf    = "this node's"
	placeStandby = "the standby's"
	placeWitness = "the witness's"
)

// placeMember is one member as one round of status answers shows it.
type placeMember struct {
	node string
	role string // placeSelf, placeStandby or placeWitness
	ep   string
	st   etcdgw.StatusDetail
	// answered: the endpoint answered status in this round.
	answered bool
	// cert is the NotAfter of the server certificate the member presented
	// to this round's probe, its chain and name verified; zero when not
	// known.
	cert time.Time
}

func (m *placeMember) name() string { return fmt.Sprintf("%s member (%s)", m.role, m.node) }

// certExpired reports whether the member's certificate had expired at now.
func (m *placeMember) certExpired(now time.Time) bool { return !m.cert.IsZero() && now.After(m.cert) }

// certShort reports whether the member's certificate has expired, or
// expires within placeCertMargin, at now.
func (m *placeMember) certShort(now time.Time) bool {
	return !m.cert.IsZero() && m.cert.Sub(now) < placeCertMargin
}

// certText says how the member's certificate falls short at now.
func (m *placeMember) certText(now time.Time) string {
	at := m.cert.UTC().Format(time.RFC3339)
	if m.certExpired(now) {
		return "has a certificate that expired at " + at
	}
	return fmt.Sprintf("has a certificate that expires at %s, in %s, less than the %d days leadership needs (renew it: `synha auto renew`)",
		at, timeLeft(m.cert.Sub(now)), int(placeCertMargin.Hours()/24))
}

// timeLeft is d in days, or as a duration below two days.
func timeLeft(d time.Duration) string {
	if d >= 48*time.Hour {
		return fmt.Sprintf("%d days", int(d.Hours()/24))
	}
	return d.Round(time.Minute).String()
}

// placeRound is one round's view: who leads, and where leadership belongs.
type placeRound struct {
	members []*placeMember
	// leaderID is the leader the members at the highest term agree on, ""
	// when none is known; term is that term.
	leaderID string
	term     uint64
	// leader is the leading member, nil when no leader is known or the
	// leader's member cannot be told by elimination.
	leader *placeMember
	// target is where leadership belongs, nil when no data node's member
	// can lead; why says why.
	target *placeMember
	why    string
	// rescue, without a target, is where leadership goes off a leader whose
	// certificate has expired: a member with a valid certificate that can
	// otherwise lead, nil when there is none.
	rescue *placeMember
	// now is the time the round's certificates are judged at.
	now time.Time
}

// memberEndpoint is m's etcd client URL as config.EtcdEndpoints lists it.
func memberEndpoint(cfg config.Config, m config.Member) string {
	return "https://" + net.JoinHostPort(m.Address, strconv.Itoa(cfg.Auto.Etcd.ClientPort))
}

// evalPlacement maps one round of status answers and server certificates
// to the members of cfg and decides where leadership belongs, judging the
// certificates at now.
func evalPlacement(cfg config.Config, details []etcdgw.StatusDetail, certs []etcdgw.ServerCert, now time.Time) placeRound {
	r := placeRound{now: now}
	byEP := map[string]etcdgw.StatusDetail{}
	for _, d := range details {
		byEP[strings.TrimRight(d.Endpoint, "/")] = d
	}
	certOf := map[string]time.Time{}
	for _, c := range certs {
		certOf[strings.TrimRight(c.Endpoint, "/")] = c.NotAfter
	}
	var self, standby, witness *placeMember
	for _, m := range cfg.Auto.Members {
		pm := &placeMember{node: m.NodeID, ep: memberEndpoint(cfg, m)}
		switch {
		case m.NodeID == cfg.NodeID:
			pm.role, self = placeSelf, pm
		case m.Role == config.RoleWitness:
			pm.role, witness = placeWitness, pm
		default:
			pm.role, standby = placeStandby, pm
		}
		if d, ok := byEP[pm.ep]; ok {
			pm.st, pm.answered = d, d.Reachable
		} else {
			pm.st = etcdgw.StatusDetail{EndpointStatus: etcdgw.EndpointStatus{Endpoint: pm.ep, Err: "not asked"}}
		}
		pm.cert = certOf[pm.ep]
		r.members = append(r.members, pm)
	}

	// The leader is the one the members at the highest term name; a member
	// at a lower term (cut off, or just back) has not heard of it yet.
	for _, m := range r.members {
		if m.answered && m.st.RaftTerm > r.term {
			r.term = m.st.RaftTerm
		}
	}
	agree := true
	for _, m := range r.members {
		if !m.answered || m.st.RaftTerm != r.term || m.st.LeaderID == "" || m.st.LeaderID == "0" {
			continue
		}
		if r.leaderID != "" && r.leaderID != m.st.LeaderID {
			agree = false
		}
		r.leaderID = m.st.LeaderID
	}
	if !agree {
		r.leaderID = ""
	}
	if r.leaderID != "" {
		var silent []*placeMember
		for _, m := range r.members {
			switch {
			case m.answered && m.st.MemberID == r.leaderID:
				r.leader = m
			case !m.answered:
				silent = append(silent, m)
			}
		}
		// A leader that does not answer this node is the one member that
		// did not answer.
		if r.leader == nil && len(silent) == 1 {
			r.leader = silent[0]
		}
	}

	if r.leaderID == "" {
		r.why = "no etcd leader is known (an election may be under way)"
		return r
	}
	// The order of choice (auto.etcd.place_leader); the witness's member is
	// never one.
	first, second := standby, self
	firstRole, secondRole := placeStandby, placeSelf
	if cfg.Auto.Etcd.PlaceLeader == config.PlaceServing {
		first, second = self, standby
		firstRole, secondRole = placeSelf, placeStandby
	}
	firstWhy, secondWhy := "is not configured", "is not configured"
	if first != nil {
		firstWhy = r.cannotLead(first)
	}
	if second != nil {
		secondWhy = r.cannotLead(second)
	}
	switch {
	case first != nil && firstWhy == "":
		r.target, r.why = first, first.name()+" is healthy and caught up"
	case second != nil && secondWhy == "":
		r.target, r.why = second, fmt.Sprintf("%s member %s, so %s", firstRole, firstWhy, second.name())
	default:
		r.why = fmt.Sprintf("neither data node's member can lead: %s member %s; %s member %s", firstRole, firstWhy, secondRole, secondWhy)
	}
	if r.target != nil || r.leader == nil || !r.leader.certShort(now) {
		return r
	}
	if !r.leader.certExpired(now) {
		r.why += "; leadership stays where it is while the leader's certificate is valid"
		if r.leader.role != placeWitness {
			r.why += " (the witness's member is not given it)"
		}
		return r
	}
	// No member can open a new connection to a leader whose certificate has
	// expired: any member with a valid certificate that can otherwise lead
	// is better, the witness's last, as long as a data node's member can
	// still connect to it. With both data nodes' certificates expired, no
	// move helps them.
	if self != nil && standby != nil && self.certExpired(now) && standby.certExpired(now) {
		r.why += "; both data nodes' members have certificates that have expired, so no move of leadership helps: renew them"
		return r
	}
	for _, m := range []*placeMember{first, second, witness} {
		if m != nil && m != r.leader && r.unfit(m, false) == "" {
			r.rescue = m
			r.why += fmt.Sprintf("; the leader, %s, %s, so leadership goes to %s, whose certificate is valid", r.leader.name(),
				r.leader.certText(now), m.name())
			return r
		}
	}
	r.why += fmt.Sprintf("; the leader, %s, %s, and no member with a valid certificate can lead", r.leader.name(), r.leader.certText(now))
	return r
}

// cannotLead says why m may not be given leadership, "" when it may.
func (r placeRound) cannotLead(m *placeMember) string { return r.unfit(m, true) }

// unfit says why m may not lead, "" when it may; margin: a certificate that
// expires within placeCertMargin is unfit too, else only an expired one.
func (r placeRound) unfit(m *placeMember, margin bool) string {
	switch {
	case !m.answered && m.certExpired(r.now):
		return "does not answer this node: it " + m.certText(r.now)
	case !m.answered:
		return "does not answer this node (" + orNone(m.st.Err) + ")"
	case margin && m.certShort(r.now), m.certExpired(r.now):
		return m.certText(r.now)
	case m.st.IsLearner:
		return "is a learner"
	case len(m.st.Errors) > 0:
		return "reports " + strings.Join(m.st.Errors, ", ")
	case m.st.RaftTerm != r.term || m.st.LeaderID != r.leaderID:
		return fmt.Sprintf("does not follow the current leader yet (term %d, leader %s)", m.st.RaftTerm, m.st.LeaderID)
	}
	ref := uint64(0)
	if r.leader != nil && r.leader.answered {
		ref = r.leader.st.RaftIndex
	} else {
		for _, o := range r.members {
			if o.answered {
				ref = max(ref, o.st.RaftIndex)
			}
		}
	}
	if ref > m.st.RaftAppliedIndex+placeMaxLag {
		return fmt.Sprintf("has applied raft index %d, %d behind the leader's %d", m.st.RaftAppliedIndex, ref-m.st.RaftAppliedIndex, ref)
	}
	return ""
}

func orNone(s string) string {
	if s == "" {
		return "no answer"
	}
	return s
}

// leaderName names the leader for logs and status.
func (r placeRound) leaderName() string {
	switch {
	case r.leader != nil:
		return r.leader.name()
	case r.leaderID != "":
		return "member " + r.leaderID + " (not told apart from here)"
	}
	return "none"
}

// --- the placer -----------------------------------------------------------------

// placer runs the placement. Its functions are the agent's; tests give
// their own.
type placer struct {
	cfg config.Config
	log *slog.Logger
	now func() time.Time
	// gate says why this node may not move leadership now, "" when it may;
	// serving is false when this node may not serve at all.
	gate func() (why string, serving bool)
	// client is the store's maintenance API, nil when there is none.
	client func() (etcdMaintenance, error)
	// excl is held while a move is sent (Agent.placeMu).
	excl *sync.Mutex
	// warn sets the warning wAutoEtcdLeader, "" clears it.
	warn func(msg string)

	mu sync.Mutex
	st placeState
}

// placeState is the placer's memory, and what status shows.
type placeState struct {
	// The last round.
	at       time.Time
	leader   string // the leading member's node, "" unknown
	term     uint64
	target   string // the node whose member should lead, "" none
	state    string
	why      string
	lastMove time.Time
	lastErr  string

	// placed is the node whose member led where the placer wanted it
	// (moved there, or found there) since placedAt, at term placedTerm.
	placed     string
	placedTerm uint64
	placedAt   time.Time
	// losses counts the placements in a row that ended with another member
	// leading although the placer did not move it (a placement starts when a
	// move of the placer's is confirmed, or when a round finds leadership
	// where the placer wants it): an election after the
	// member died or was cut off, a graceful stop of its etcd (which hands
	// leadership to another member), or a move by someone else. A
	// placement that held placeSettled ends the run (losses 0). At
	// placeLossLimit the placer backs off until backoffUntil, and the count
	// starts again.
	losses       int
	backoffUntil time.Time
	// certRetryAt: a move off a leader whose certificate falls short
	// failed, and the next is not tried before it.
	certRetryAt time.Time
	// awaySince is when leadership was last found away from where the placer
	// wants it after being where it wants it; zero while it is there.
	awaySince time.Time
}

// placement states, as status shows them.
const (
	placeOff       = "off"
	placeNotServ   = "not serving"
	placePlaced    = "placed"
	placeWaiting   = "waiting"
	placeMoved     = "moved"
	placeFailed    = "move failed"
	placeHeld      = "held"
	placePaused    = "paused"
	placeBackingOf = "backing off"
	placeCannot    = "cannot place"
)

// run looks every placeEvery until ctx ends.
func (p *placer) run(ctx context.Context) {
	t := time.NewTicker(placeEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		p.once(ctx)
	}
}

// once is one round.
func (p *placer) once(ctx context.Context) {
	now := p.now()
	why, serving := p.gate()
	if !serving {
		p.mu.Lock()
		p.st = placeState{at: now, state: placeNotServ, why: why, lastMove: p.st.lastMove, backoffUntil: p.st.backoffUntil,
			certRetryAt: p.st.certRetryAt}
		p.mu.Unlock()
		p.warn("")
		return
	}
	m, err := p.client()
	if err != nil || m == nil {
		p.mu.Lock()
		p.st.at, p.st.state = now, placeCannot
		p.st.why = "no store client: " + orNone(errString(err))
		p.mu.Unlock()
		return
	}
	sctx, cancel := context.WithTimeout(ctx, placeStatusTimeout)
	var certs []etcdgw.ServerCert
	probed := make(chan struct{})
	go func() {
		defer close(probed)
		certs = m.ServerCerts(sctx)
	}()
	details := m.StatusDetails(sctx)
	<-probed
	cancel()
	r := evalPlacement(p.cfg, details, certs, now)
	held, holdWhy := p.held(now)

	p.mu.Lock()
	s := &p.st
	s.at, s.term, s.leader, s.target = now, r.term, "", ""
	if r.leader != nil {
		s.leader = r.leader.node
	}
	if r.target != nil {
		s.target = r.target.node
	}
	if held {
		// Leadership is put somewhere on purpose: nothing counts, and
		// nothing warns.
		s.placed, s.awaySince = "", time.Time{}
	} else {
		p.trackLocked(now, r)
	}
	where := r.leader != nil && r.target != nil && r.leader.node == r.target.node
	// A leader whose certificate falls short is moved off at once, to the
	// target or, when its certificate has expired, to the rescue.
	mv := placeMove{to: r.target, why: r.why}
	if r.leader != nil && r.leader.certShort(now) {
		mv.urgent, mv.lax = true, r.leader.certExpired(now)
		mv.why = r.leader.name() + " " + r.leader.certText(now)
		if mv.to == nil && r.rescue != nil {
			mv.to, mv.why = r.rescue, r.why
		}
	}
	move := false
	switch {
	case held:
		s.state, s.why = placeHeld, holdWhy
	case where:
		s.state, s.why = placePlaced, r.why
	case r.leaderID == "":
		s.state, s.why = placeCannot, r.why
	case mv.to == nil:
		s.state, s.why = placeCannot, r.why
	case mv.lax && now.Sub(r.leader.cert) > etcdgw.PastExpiryLimit:
		s.state = placeCannot
		s.why = fmt.Sprintf("the leader, %s %s, more than %d days ago, and no transfer is sent to a member whose certificate "+
			"expired that long ago: stop its etcd (`compose stop etcd` on %s) so that the other two members elect a leader, "+
			"and renew its certificate (wanted: %s)", r.leader.name(), r.leader.certText(now),
			int(etcdgw.PastExpiryLimit.Hours()/24), r.leader.node, mv.to.name())
	case why != "":
		s.state, s.why = placePaused, why
	case mv.urgent && now.Before(s.certRetryAt):
		s.state = placeWaiting
		s.why = fmt.Sprintf("the leader, %s; the last move off it failed, and the next is tried at %s (wanted: %s)",
			mv.why, s.certRetryAt.UTC().Format(time.RFC3339), mv.to.name())
	case !mv.urgent && now.Before(s.backoffUntil):
		s.state = placeBackingOf
		s.why = fmt.Sprintf("leadership left the member it was kept on %d times in a row; moving again after %s",
			placeLossLimit, s.backoffUntil.UTC().Format(time.RFC3339))
	case r.leader == nil || (!r.leader.answered && !mv.lax):
		s.state = placeCannot
		s.why = fmt.Sprintf("the leader, %s, does not answer this node, and only the leader can hand leadership over (wanted: %s, as %s)",
			r.leaderName(), mv.to.name(), mv.why)
	case !mv.urgent && !s.lastMove.IsZero() && now.Sub(s.lastMove) < placeMinGap:
		s.state = placeWaiting
		s.why = fmt.Sprintf("the last move was %s ago; the next may be %s after it (wanted: %s, as %s)",
			now.Sub(s.lastMove).Round(time.Second), placeMinGap, mv.to.name(), mv.why)
	default:
		move = true
	}
	msg := ""
	if !held {
		p.awayLocked(now, r, where)
		msg = p.warningLocked(now, r)
	}
	p.mu.Unlock()
	p.warn(msg)

	if move {
		p.move(ctx, m, r, mv)
	}
}

// placeMove is a move a round decided on.
type placeMove struct {
	to  *placeMember
	why string
	// urgent: off a leader whose certificate falls short, which neither
	// placeMinGap nor the back-off holds back.
	urgent bool
	// lax: the leader's certificate has expired, and the transfer goes over
	// a connection that accepts it (MoveLeaderPastExpiry).
	lax bool
}

// trackLocked counts the placements that lost leadership (see
// placeState.losses).
func (p *placer) trackLocked(now time.Time, r placeRound) {
	s := &p.st
	if r.leader == nil {
		return // no leader yet, or one not told apart from here: wait
	}
	if s.placed != "" {
		switch r.leader.node {
		case s.placed:
			s.placedTerm = max(s.placedTerm, r.term)
			if s.losses > 0 && now.Sub(s.placedAt) >= placeSettled {
				s.losses = 0
			}
		default:
			s.losses++
			p.log.Warn("etcd leadership left the member this node kept it on, without a move of this node's",
				"member", s.placed, "now", r.leaderName(), "term", r.term, "since", s.placedTerm,
				"held", now.Sub(s.placedAt).Round(time.Second), "in_a_row", s.losses)
			s.placed = ""
			if s.losses >= placeLossLimit {
				s.backoffUntil, s.losses = now.Add(placeBackoff), 0
				p.log.Warn("etcd leadership placement backs off: the member it keeps leadership on lost it twice in a row",
					"until", s.backoffUntil.UTC().Format(time.RFC3339))
			}
		}
	}
	if s.placed == "" && r.target != nil && r.leader.node == r.target.node {
		s.placed, s.placedTerm, s.placedAt = r.leader.node, r.term, now
	}
}

// awayLocked keeps awaySince: since when leadership has not been where the
// placer wants it. Without a target, leadership on the witness's member
// counts as away.
func (p *placer) awayLocked(now time.Time, r placeRound, where bool) {
	away := !where && (r.target != nil || r.leaderID == "" || (r.leader != nil && r.leader.role == placeWitness))
	switch {
	case !away:
		p.st.awaySince = time.Time{}
	case p.st.awaySince.IsZero():
		p.st.awaySince = now
	}
}

// warningLocked is the warning to show, "" for none.
func (p *placer) warningLocked(now time.Time, r placeRound) string {
	s := p.st
	if s.awaySince.IsZero() || now.Sub(s.awaySince) < placeWarnAfter {
		return ""
	}
	return fmt.Sprintf("etcd leadership has not been where this node keeps it for %s: the leader is %s, %s (design D43; "+
		"until it moves, losing the leading member costs an etcd election, and the serving node's Patroni may demote while it lasts)",
		now.Sub(s.awaySince).Round(time.Second), r.leaderName(), s.why)
}

// move sends the transfer to the leader's endpoint. Operations wait for it
// (excl) only while the transfer is sent, at most placeMoveTimeout. etcd
// answers once the leader it asked sees the target lead; a transfer that it
// did not confirm in time (or whose answer was lost) is checked afterwards
// by reading who leads, outside the exclusion.
func (p *placer) move(ctx context.Context, m etcdMaintenance, r placeRound, mv placeMove) {
	took, sent, err := p.sendMove(ctx, m, r, mv)
	if !sent {
		return
	}
	// A refusal moved nothing; anything else may have started a transfer.
	refused := errors.Is(err, etcdgw.ErrNotLeader) || errors.Is(err, etcdgw.ErrBadTransferee)
	confirmed, term, after := err == nil, r.term+1, ""
	if err != nil && !refused && ctx.Err() == nil {
		// etcd waits until the leader it asked sees the target lead: a
		// transfer that went on to another member within a heartbeat (a move
		// by someone else, an election) is never seen, and the request runs
		// to its deadline although the transfer happened.
		sctx, cancel := context.WithTimeout(ctx, placeStatusTimeout)
		cur := evalPlacement(p.cfg, m.StatusDetails(sctx), nil, p.now())
		cancel()
		switch {
		case cur.leader != nil && cur.leader.node == mv.to.node:
			confirmed, term = true, cur.term
			after = fmt.Sprintf("etcd did not confirm it (%v), but %s leads at term %d", err, cur.leader.name(), cur.term)
		case cur.leaderID == "":
			after = "afterwards no leader is known"
		default:
			after = fmt.Sprintf("afterwards %s leads at term %d", cur.leaderName(), cur.term)
		}
	}

	now := p.now()
	p.mu.Lock()
	s := &p.st
	if !refused {
		s.lastMove = now
		if mv.urgent && !confirmed {
			// A transfer that may have started holds the leader's writes for
			// up to an election timeout: not again at every round.
			s.certRetryAt = now.Add(placeMinGap)
		}
	}
	if !confirmed {
		s.state, s.lastErr = placeFailed, err.Error()
		s.why = fmt.Sprintf("moving leadership from %s to %s failed after %s: %v%s", r.leader.name(), mv.to.name(),
			took.Round(time.Millisecond), err, prefixedWith("; ", after))
		p.mu.Unlock()
		p.log.Warn("could not move etcd leadership", "from", r.leader.name(), "to", mv.to.name(),
			"took", took.Round(time.Millisecond), "error", err, "after", after, "past_expiry", mv.lax)
		return
	}
	// Leadership is where it belongs, and the placement is the target's from
	// now: a loss before the next round (the member dies right after the
	// move) counts (placeState.losses). A transfer elects the target in the
	// next term.
	s.state, s.lastErr, s.awaySince, s.certRetryAt = placeMoved, "", time.Time{}, time.Time{}
	s.placed, s.placedTerm, s.placedAt = mv.to.node, term, now
	s.why = fmt.Sprintf("moved from %s to %s in %s, as %s%s", r.leader.name(), mv.to.name(), took.Round(time.Millisecond), mv.why,
		prefixedWith("; ", after))
	p.mu.Unlock()
	p.warn("")
	if after != "" {
		p.log.Info("etcd leadership moved", "from", r.leader.name(), "to", mv.to.name(), "took", took.Round(time.Millisecond),
			"past_expiry", mv.lax, "confirmed", after)
		return
	}
	p.log.Info("etcd leadership moved", "from", r.leader.name(), "to", mv.to.name(), "took", took.Round(time.Millisecond),
		"past_expiry", mv.lax)
}

// sendMove sends the transfer under the exclusion that operations wait for,
// after checking the gate and the hold again; sent is false when it did not.
func (p *placer) sendMove(ctx context.Context, m etcdMaintenance, r placeRound, mv placeMove) (took time.Duration, sent bool, err error) {
	p.excl.Lock()
	defer p.excl.Unlock()
	// Again, under the exclusion that operations wait for.
	if why, serving := p.gate(); why != "" || !serving {
		p.mu.Lock()
		p.st.state, p.st.why = placePaused, why
		p.mu.Unlock()
		return 0, false, nil
	}
	if held, why := p.held(p.now()); held {
		p.mu.Lock()
		p.st.state, p.st.why = placeHeld, why
		p.mu.Unlock()
		return 0, false, nil
	}
	id, perr := strconv.ParseUint(mv.to.st.MemberID, 10, 64)
	if perr != nil || id == 0 {
		p.mu.Lock()
		p.st.state, p.st.why = placeCannot, fmt.Sprintf("%s has no usable member ID (%q)", mv.to.name(), mv.to.st.MemberID)
		p.mu.Unlock()
		return 0, false, nil
	}
	p.mu.Lock()
	// A move of the placer's own is not a loss.
	p.st.placed = ""
	p.mu.Unlock()
	p.log.Info("moving etcd leadership", "from", r.leader.name(), "to", mv.to.name(), "term", r.term, "why", mv.why,
		"past_expiry", mv.lax)
	mctx, cancel := context.WithTimeout(ctx, placeMoveTimeout)
	defer cancel()
	start := time.Now()
	if mv.lax {
		err = m.MoveLeaderPastExpiry(mctx, r.leader.ep, id)
	} else {
		err = m.MoveLeader(mctx, r.leader.ep, id)
	}
	return time.Since(start), true, err
}

// prefixedWith is p+s, or "" when s is "".
func prefixedWith(p, s string) string {
	if s == "" {
		return ""
	}
	return p + s
}

// held reports whether PlacementHoldFile holds the placer, and why.
func (p *placer) held(now time.Time) (bool, string) {
	path := filepath.Join(p.cfg.StateDir, PlacementHoldFile)
	fi, err := os.Stat(path)
	if err != nil {
		return false, ""
	}
	until := fi.ModTime().Add(placeHoldMax)
	if !now.Before(until) {
		return false, ""
	}
	return true, fmt.Sprintf("%s holds it until %s", path, until.UTC().Format(time.RFC3339))
}

// snapshot is the placer's state for status.
func (p *placer) snapshot() placeState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.st
}

// --- the agent's side ---------------------------------------------------------

// newPlacer is the placement of a data node in automatic mode, nil
// elsewhere.
func (a *Agent) newPlacer() *placer {
	if a.am == nil || a.am.witness {
		return nil
	}
	return &placer{
		cfg: a.cfg, log: a.log.With("component", "etcd-placement"), now: a.now,
		gate: a.placeGate,
		client: func() (etcdMaintenance, error) {
			_, ec, err := a.autoClients()
			if err != nil {
				return nil, err
			}
			m, ok := ec.(etcdMaintenance)
			if !ok {
				return nil, errors.New("the store client has no maintenance API")
			}
			return m, nil
		},
		excl: &a.placeMu,
		warn: func(msg string) {
			if msg == "" {
				a.warn.clear(wAutoEtcdLeader)
			} else {
				a.warn.set(wAutoEtcdLeader, msg)
			}
		},
	}
}

// placeGate says why this node may not move etcd's leadership now ("" when
// it may), and whether it may serve at all.
func (a *Agent) placeGate() (string, bool) {
	st := a.serveStatus()
	switch {
	case !st.Serving:
		return "this node does not serve (" + orNone(st.Why) + "); the serving node places etcd's leadership", false
	case st.WaitLeft > 0:
		return "this node waits before it serves", false
	}
	a.mu.Lock()
	op := a.op
	a.mu.Unlock()
	switch {
	case op != "":
		return "this node is busy with " + op, true
	case a.am.handingOver.Load():
		return "this node hands leadership over", true
	case a.storeLostWhy() != "":
		return "the coordination store is held as lost", true
	}
	return "", true
}

// waitPlacement waits for a move of etcd's leadership in flight to end (at
// most placeMoveTimeout); operations call it before they change anything.
func (a *Agent) waitPlacement() {
	a.placeMu.Lock()
	defer a.placeMu.Unlock()
}

// etcdLeaderStatus is status's line on etcd's leadership: who leads, as the
// members answer, and what this node's placement makes of it.
func (a *Agent) etcdLeaderStatus(eps []etcdgw.EndpointStatus, members []EtcdMemberStatus) *EtcdLeaderStatus {
	out := &EtcdLeaderStatus{}
	for i, e := range eps {
		if e.Reachable && e.RaftTerm > out.Term {
			out.Term = e.RaftTerm
		}
		if e.Reachable && e.IsLeader && i < len(members) {
			out.Member = members[i].Member
			if out.Member == "" {
				out.Member = e.Endpoint
			}
		}
	}
	switch {
	case a.am == nil || a.am.witness:
		return out
	}
	out.Choice = a.cfg.Auto.Etcd.PlaceLeader
	switch {
	case a.cfg.Auto.Etcd.PlaceLeader == config.PlaceOff:
		out.Placement, out.Why = placeOff, "auto.etcd.place_leader is off"
		return out
	case a.am.place == nil:
		return out
	}
	s := a.am.place.snapshot()
	out.Placement, out.Why, out.Target = s.state, s.why, s.target
	if !s.lastMove.IsZero() {
		out.LastMove = s.lastMove.UTC().Format(time.RFC3339)
	}
	out.LastError = s.lastErr
	if !s.at.IsZero() {
		out.CheckedAgo = a.now().Sub(s.at).Round(time.Second).String()
	}
	return out
}
