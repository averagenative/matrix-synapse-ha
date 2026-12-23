// Package serve decides whether this data node may run Synapse (design D32).
//
// It is a pure state machine: no I/O, no goroutines, no clock, no
// randomness. Step(state, now, event) returns the next state and the actions
// the caller is to carry out; the results of those actions come back as
// events. "May Synapse run now" is one function of the state and the time
// (MayRun); nothing outside consults anything else.
//
// The leader record in the store is {node, epoch, released, nonce} at a
// revision. The rules (D32):
//
//  1. A node serves only under a record it wrote itself in this process: a
//     claim, a compare-and-swap (CAS) on the exact revision it read, with a
//     nonce unique to the process and the claim. A record is never adopted
//     by reading it. The one exception is rule 5.
//  2. Every write is a CAS on the exact revision, release included. A write
//     whose answer was lost is in doubt until a read shows its nonce (it
//     landed) or a revision past the one it expected (it never will). Until
//     then it may still land; the node's next write, a CAS on the same
//     revision, settles which of the two does.
//  3. A claim over a record that is not released waits W = L + slack before
//     Synapse starts, counted from the claim's acknowledgement, or from the
//     read that found its nonce when the answer was lost. That includes this
//     node's record of an earlier process. No wait is owed over a released
//     record, over this process's own record whose wait is over (the rest of
//     a running wait is carried), or, in a store that never held a record
//     this node knows of, over no record at all.
//  4. A release is a CAS over this node's own record, written only when
//     Synapse is confirmed stopped (a stop or an observation that began
//     after the last start's result and after the start token was gone: a
//     stop made while a token exists does not show that no start comes up
//     after it), no start is in flight or in doubt, and the record's wait is
//     over. A record that was given up is never
//     served under again; serving again takes a new claim. The one
//     exception: a record that only an operation gave up (GiveUp, and no
//     explicit no since: Patroni's, the store's lock, a store held as lost)
//     is served under again when the operation resumes (Resume) and no
//     release of it is in flight or in doubt, once a read begun after that
//     shows it. No release of it ever landed, so the store holds it
//     unreleased: another node's claim over it owes the full wait, as over
//     any record this node holds.
//  5. A Synapse found running at process start is kept only if the state
//     file shows this node's record, confirmed recently enough on the boot
//     clock (same boot) and on the wall clock that at least StartMargin of
//     its lease is left, with its wait over, no start in doubt and the store
//     not held as lost. The confirmation on disk is written at most every
//     PersistEvery, so the kept lease can end that much earlier than the one
//     the earlier process had. It is kept on that provisional lease, which no
//     read extends, until a claim over that very record (same revision and
//     nonce: no wait owed, the same epoch) succeeds. In every other case it
//     is stopped.
//  6. MayRun(now) is the only answer to "may Synapse run".
//
// The lease (D20): a record this node holds may be served until
// confirmed + L - stop budget, on the monotonic, the wall and the boot clock,
// whichever ends it first, where confirmed is the start of the last read or
// write that showed it. The monotonic clock stands still while the machine is
// suspended and the wall clock can step either way; the boot clock counts
// suspend and is never stepped, so a suspend followed by a backward wall step
// does not lengthen the lease. Whatever the clocks do, the guard (NeedStop),
// MayRun, MayStart and a grant's start token (AllowStart) judge one lease the
// same way: nothing is started, and no token allows a start, after any clock
// says that lease has ended.
//
// The start token (D33): a granted start comes with a token, which the caller
// writes right before it asks the engine to start Synapse. It allows a start
// until the lease's stop at the grant, on the boot clock (the boot ID and the
// uptime, which counts suspend: BootUntil) and on the wall clock (NotAfter);
// Synapse's container starts Synapse only while a token exists, its boot ID is
// the host's, and neither time has passed. So any start, the engine's late one
// of a request that returned an error or one made by anything else, brings
// Synapse up only while this node's lease allowed a start, whatever the wall
// clock does. A start is in doubt while one is in flight or a token may still
// let one through: until the caller confirms the token deleted, or a step
// finds its boot deadline past (plus TokenMargin) or the boot changed; the
// wall time is not trusted for that, since the wall clock can step back. A
// token past its time is still deleted: the machine forgets a token only once
// its delete is confirmed. It is deleted, with no start in flight, when its
// start failed or was not made, when its time has passed, and whenever
// Synapse may not run; a delete that fails is tried again a second later. No
// start is granted while a delete is asked for, nor without a reading of the
// boot clock. What was learnt of Synapse while a token could let a start
// through does not count once it cannot (startSeq advances, "down" is
// forgotten).
package serve

import (
	"fmt"
	"slices"
	"time"
)

// Version is the version of Persisted.
const Version = 1

// bootGrain covers the boot clock's resolution when a time is kept on it.
const bootGrain = 20 * time.Millisecond

// Params are the machine's durations and this node's name.
type Params struct {
	Node string
	// Lease is L (auto.serve_lease), Slack the time added to it for a wait,
	// StopBudget how long before a lease's end the stop begins.
	Lease, Slack, StopBudget time.Duration
	// StartMargin is how much of the lease must be left at a start; Fresh is
	// how old Patroni's yes and Postgres's "accepts writes" may be at a start
	// or a claim.
	StartMargin, Fresh time.Duration
	// TokenMargin is how long after a start token's time a start that read
	// it may still be coming up (the container reads the token once, at its
	// start, with the same wall clock).
	TokenMargin time.Duration
	// PersistEvery is how often a renewed confirmation is written.
	PersistEvery time.Duration
	// ManualFloor is the epoch of a manual-mode state file (a migrated node).
	ManualFloor uint64
}

// Wait is W, the full wait of rule 3.
func (p Params) Wait() time.Duration { return p.Lease + p.Slack }

// Clock is one reading of the clocks; every Step gets one.
type Clock struct {
	// Mono is the process's monotonic clock; only differences count, and
	// only within one process.
	Mono time.Duration
	// Wall is the wall clock, without a monotonic reading.
	Wall time.Time
	// Boot is the machine's boot clock.
	Boot Boot
}

// Boot is a reading of the machine's boot clock; ID is "" when unknown.
type Boot struct {
	ID string        `json:"id,omitempty"`
	Up time.Duration `json:"up,omitempty"`
}

// Stamp is a time kept across processes, on the wall and the boot clock.
type Stamp struct {
	Wall time.Time `json:"wall,omitzero"`
	Boot Boot      `json:"boot,omitzero"`
}

func (s Stamp) zero() bool { return s.Wall.IsZero() && s.Boot.ID == "" }

func stampAt(c Clock) Stamp { return Stamp{Wall: c.Wall.Round(0), Boot: c.Boot} }

// stampOf is the mono time t, read at now, as a Stamp; rounded up.
func stampOf(t time.Duration, now Clock) Stamp {
	d := t - now.Mono
	st := Stamp{Wall: now.Wall.Round(0).Add(d)}
	if now.Boot.ID != "" {
		st.Boot = Boot{ID: now.Boot.ID, Up: now.Boot.Up + d + bootGrain}
	}
	return st
}

// Record is the leader record's value.
type Record struct {
	Node     string `json:"node"`
	Epoch    uint64 `json:"epoch"`
	Released bool   `json:"released,omitempty"`
	Nonce    string `json:"nonce,omitempty"`
}

// Persisted is what the machine keeps on disk.
type Persisted struct {
	Version int `json:"version"`
	// Epoch, Rev and Nonce are the record this node holds and serves under;
	// Epoch 0 when none (also once given up).
	Epoch uint64 `json:"epoch,omitempty"`
	Rev   int64  `json:"rev,omitempty"`
	Nonce string `json:"nonce,omitempty"`
	// Confirmed is the start of a read or write that showed it (a stale
	// value is safe: it only shortens a lease), WaitUntil the end of its
	// wait (zero: none).
	Confirmed Stamp `json:"confirmed,omitzero"`
	WaitUntil Stamp `json:"wait_until,omitzero"`
	// Highest is the highest epoch this node has seen or tried, the floor
	// for the next one. Known: a record existed that this node knows of.
	Highest uint64 `json:"highest,omitempty"`
	Known   bool   `json:"known,omitempty"`
	// StartInDoubt: a start of Synapse is in flight, or failed and its start
	// token may still exist (D33).
	StartInDoubt bool `json:"start_in_doubt,omitempty"`
	// Lost says why the store is held as lost, since LostAt.
	Lost   string    `json:"lost,omitempty"`
	LostAt time.Time `json:"lost_at,omitzero"`
}

// --- events -------------------------------------------------------------------

// Event is something the machine is told.
type Event interface{ event() }

// Start is the process's start, with the persisted state, a token unique to
// the process (the nonces' prefix), and whether Synapse runs now. Before it,
// the caller deletes any start token an earlier process left: TokenGone when
// that was confirmed (and only then is SynapseRunning observed), else
// TokenBoot is the token's boot deadline when it could be read (ID "": not
// known).
type Start struct {
	Disk           Persisted
	Token          string
	SynapseRunning bool
	TokenGone      bool
	TokenBoot      Boot
}

// Read is a linearizable read of the record and Patroni's lock, begun at At.
type Read struct {
	At Clock
	// OK is false when the store could not be read.
	OK bool
	// Found: a value is at the record's key; Valid: it is a record.
	Found, Valid bool
	Rec          Record
	Rev          int64
	// Lock is the member holding Patroni's leader lock, "" for none.
	Lock string
}

// WriteResult is the outcome of a Claim or Release.
type WriteResult int

// The outcomes of a write.
const (
	// Acked: written; Rev is the record's new revision.
	Acked WriteResult = iota + 1
	// Rejected: a compare did not hold; nothing was written.
	Rejected
	// InDoubt: the answer was lost; it may have been written, or be later.
	InDoubt
	// NotSent: the write was certainly not applied: it was not sent (the
	// persist before it failed), or the store refused it before applying it
	// (etcd's NOSPACE alarm, too many requests: etcdgw.NotApplied).
	NotSent
)

// Wrote is the result of the write Op.
type Wrote struct {
	Op     uint64
	Result WriteResult
	Rev    int64
}

// Answer is a yes, a no, or no answer.
type Answer int

// Answers.
const (
	Unknown Answer = iota
	Yes
	No
)

// Patroni is Patroni's answer to "does this node hold the lock as the running
// primary", asked at At. Holds, with a no, says that Patroni still holds the
// lock (it is stopping or starting Postgres, or not yet primary).
type Patroni struct {
	Answer Answer
	At     Clock
	Why    string
	Holds  bool
}

// Postgres is Postgres's answer to "do you accept writes", asked at At.
type Postgres struct {
	Answer Answer
	At     Clock
}

// Synapse is an observation of the engine, begun when StartSeq was Seq. One
// that began before a start was granted, before its result came in, or before
// the start token was gone says nothing about Synapse after that (Seq no
// longer matches).
type Synapse struct {
	Running bool
	Seq     uint64
}

// Stopped is a stop of Synapse, begun when StartSeq was Seq, that confirmed
// it down.
type Stopped struct{ Seq uint64 }

// StartRequest asks whether Synapse may be started now.
type StartRequest struct{}

// StartResult is the outcome of the start Op. NotSent: the engine was not
// asked.
type StartResult struct {
	Op      uint64
	Started bool
	NotSent bool
}

// GiveUp stops serving now (an operation, a handover), releases when rule 4
// allows, and claims nothing before HoldUntil (mono).
type GiveUp struct {
	Why       string
	HoldUntil time.Duration
}

// Resume ends a GiveUp's hold.
type Resume struct{}

// StoreLost holds the store as lost: nothing is served, claimed or released
// until StoreAccepted.
type StoreLost struct{ Why string }

// StoreAccepted is an operator's acknowledgement of the store etcd holds now;
// Floor is the highest epoch any data node knew.
type StoreAccepted struct{ Floor uint64 }

// TokenDeleted is the outcome of DeleteToken Gen: OK when the token is
// confirmed gone (deleted, or not there) and the deletion is durable.
type TokenDeleted struct {
	Gen uint64
	OK  bool
}

// Tick is time passing.
type Tick struct{}

func (Start) event()         {}
func (Read) event()          {}
func (Wrote) event()         {}
func (Patroni) event()       {}
func (Postgres) event()      {}
func (Synapse) event()       {}
func (Stopped) event()       {}
func (StartRequest) event()  {}
func (StartResult) event()   {}
func (GiveUp) event()        {}
func (Resume) event()        {}
func (StoreLost) event()     {}
func (StoreAccepted) event() {}
func (TokenDeleted) event()  {}
func (Tick) event()          {}

// --- actions ------------------------------------------------------------------

// Action is something the caller is to do, in order.
type Action interface{ action() }

// Persist writes Disk to the state file. A Release or AllowStart that follows
// in the same list is not to be carried out when it fails (report NotSent).
// A Release is carried out only while the state file holds the current Disk:
// the give-up it follows was persisted in an earlier list, and when that
// write failed it is to be written again first (rule 4: a restart must not
// keep a Synapse under a released record).
type Persist struct{ Disk Persisted }

// Claim writes Record if the record's revision is still Rev (0: no record)
// and Patroni's lock names this node, in one transaction.
type Claim struct {
	Op     uint64
	Record Record
	Rev    int64
}

// Release writes Record (released) if the record's revision is still Rev.
type Release struct {
	Op     uint64
	Record Record
	Rev    int64
}

// ReadStore asks for a read of the store.
type ReadStore struct{}

// StopSynapse asks for Synapse to be stopped now.
type StopSynapse struct{ Why string }

// AllowStart grants the start Op, to be cancelled at Until (mono). The caller
// writes the start token (NotAfter on the wall clock, BootUntil on the boot
// clock, Epoch, Nonce) before it asks the engine; when that fails, it does not
// ask and reports StartResult NotSent.
type AllowStart struct {
	Op        uint64
	Until     time.Duration
	NotAfter  time.Time
	BootUntil Boot
	Epoch     uint64
	Nonce     string
}

// RefuseStart refuses a start.
type RefuseStart struct{ Why string }

// CancelStart asks for a start in flight to be cancelled.
type CancelStart struct{}

// DeleteToken asks for the start token to be deleted durably; the outcome
// comes back as TokenDeleted Gen.
type DeleteToken struct{ Gen uint64 }

func (Persist) action()     {}
func (Claim) action()       {}
func (Release) action()     {}
func (ReadStore) action()   {}
func (StopSynapse) action() {}
func (AllowStart) action()  {}
func (RefuseStart) action() {}
func (CancelStart) action() {}
func (DeleteToken) action() {}

// --- state --------------------------------------------------------------------

type status int

const (
	active   status = iota + 1 // may be served under (wait and lease permitting)
	givenUp                    // never served under again; released when allowed
	released                   // the release landed
	gone                       // the store holds another record now
)

func (s status) String() string {
	return map[status]string{active: "active", givenUp: "given up", released: "released", gone: "gone"}[s]
}

// own is the record this process wrote last (or kept under rule 5).
type own struct {
	rec Record
	rev int64
	// confirmed: the start of the last read or write that showed it;
	// seenAt: when this process last learnt that it is in the store (an
	// acknowledgement or a read that showed it came in).
	confirmed Clock
	seenAt    time.Duration
	// wait: Synapse does not run under it before then (mono); 0 for none.
	wait   time.Duration
	kept   bool
	status status
	why    string
	// resumable: only an operation gave it up (rule 4's exception); resume:
	// the operation resumed, and it is served under again once no release
	// of it is in flight or in doubt; reconfirm: since then it is not served
	// under before a read begun at or after resumedAt (mono) shows it.
	resumable, resume, reconfirm bool
	resumedAt                    time.Duration
}

// write is a claim or release in flight or in doubt.
type write struct {
	op      uint64
	release bool
	rec     Record
	rev     int64
	sent    Clock
	// full: the claim owes W from its landing; carry: the end of a carried
	// wait (mono).
	full    bool
	carry   time.Duration
	givenUp string
}

// State is the machine's state. The zero value is a machine before Start.
// It is a value: Step returns a new one and never changes its argument.
type State struct {
	p       Params
	started bool
	token   string
	n       uint64
	disk    Persisted
	mine    *own
	// inflight is the write sent and not answered; doubt the writes whose
	// answer was lost.
	inflight *write
	doubt    []write
	read     Read
	haveRead bool
	// needRead: a write was rejected or lost; nothing is written before a
	// read sent after that (needReadAfter, mono) is in (rule 2).
	needRead      bool
	needReadAfter time.Duration
	// Patroni's last definite answer, and when its last yes was asked.
	lastAnswer Answer
	yesAt      time.Duration
	// Postgres's last "accepts writes" (pgYes, pgYesAt), or an explicit no.
	pgYes   bool
	pgYesAt time.Duration
	pgNo    bool
	// hold: no claim before then (mono).
	hold time.Duration
	// startSeq advances when a start is granted, when its result comes in
	// and when the start token is gone: an observation or a stop counts only
	// when none of these happened after it began. starting is set while a
	// start is in flight (startOp).
	startSeq uint64
	starting bool
	startOp  uint64
	// tok is the start token this node may have on disk (D33).
	tok token
	// down: Synapse was confirmed down by a stop or an observation that
	// began after the last start's result and after the token was gone.
	down bool
	// persistedAt is the mono time of the confirmation last persisted.
	persistedAt time.Duration
}

// token is a start token that may exist: from a grant, or found at process
// start. live: its file may exist, until a delete is confirmed; valid: it may
// still let a start through, until then or until its boot deadline has passed
// (or the boot changed).
type token struct {
	live, valid bool
	gen         uint64
	// boot is its boot deadline; ID "" when not known.
	boot Boot
	// dead: it is to be deleted (its start failed or was not made, or its
	// time has passed).
	dead bool
	// asked: a DeleteToken is out; retryAt: when a failed one is asked again.
	asked   bool
	retryAt time.Duration
}

// expired reports whether the token can no longer let a start through: its
// boot ID is not the host's, or the host's uptime is past its deadline (plus
// margin). Not knowing either clock is not expired.
func (t token) expired(now Clock, margin time.Duration) bool {
	switch {
	case t.boot.ID == "" || now.Boot.ID == "":
		return false
	case t.boot.ID != now.Boot.ID:
		return true
	}
	return now.Boot.Up >= t.boot.Up+margin
}

func (s State) clone() State {
	if s.mine != nil {
		m := *s.mine
		s.mine = &m
	}
	if s.inflight != nil {
		w := *s.inflight
		s.inflight = &w
	}
	s.doubt = slices.Clone(s.doubt)
	return s
}

// New returns a machine with params p, before Start.
func New(p Params) State { return State{p: p} }

// --- queries ------------------------------------------------------------------

// MayRun reports whether Synapse may run at now (rule 6).
func (s State) MayRun(now Clock) bool { return s.WhyNot(now) == "" }

// WhyNot says why Synapse may not run at now, "" when it may.
func (s State) WhyNot(now Clock) string {
	m := s.mine
	switch {
	case !s.started:
		return "the agent has not started"
	case s.disk.Lost != "":
		return "the coordination store is held as lost: " + s.disk.Lost
	case m == nil:
		return "this node holds no leader record of its own"
	case m.status == gone:
		return m.why
	case m.status == givenUp:
		return "this node gave up its leader record: " + m.why
	case m.status != active:
		return "this node released its leader record"
	case m.reconfirm && m.confirmed.Mono < m.resumedAt:
		return "this node serves again under its leader record once a read shows the record still its own"
	case s.pgNo:
		return "Postgres answers that it does not accept writes"
	case now.Mono < m.wait:
		return fmt.Sprintf("waiting %s more for the previous leader's serving lease to end", (m.wait - now.Mono).Round(100*time.Millisecond))
	}
	if over, why := s.leaseOver(m, now); over {
		return "the serving lease has ended: " + why
	}
	return ""
}

// leaseStop is where a lease stops, on each clock: wall zero, or boot ID "", when
// the confirmation was not read on that clock.
type leaseStop struct {
	mono time.Duration
	wall time.Time
	boot Boot
}

func (s State) stopAt(m *own) leaseStop {
	life := s.p.Lease - s.p.StopBudget
	st := leaseStop{mono: m.confirmed.Mono + life}
	if !m.confirmed.Wall.IsZero() {
		st.wall = m.confirmed.Wall.Round(0).Add(life)
	}
	if m.confirmed.Boot.ID != "" {
		st.boot = Boot{ID: m.confirmed.Boot.ID, Up: m.confirmed.Boot.Up + life}
	}
	return st
}

// left is how much of the lease is left at now: the least on any clock it
// was confirmed on and now reads (negative once it has ended). A boot clock
// in another boot than the confirmation's leaves nothing.
func (st leaseStop) left(now Clock) time.Duration {
	left := st.mono - now.Mono
	if !st.wall.IsZero() {
		left = min(left, st.wall.Sub(now.Wall.Round(0)))
	}
	if st.boot.ID != "" && now.Boot.ID != "" {
		if st.boot.ID != now.Boot.ID {
			return min(left, 0)
		}
		left = min(left, st.boot.Up-now.Boot.Up)
	}
	return left
}

// leaseOver: the lease ends on the monotonic, the wall or the boot clock,
// whichever is first (a suspended machine's monotonic clock stands still; a
// wall clock that steps back after that would hide it).
func (s State) leaseOver(m *own, now Clock) (bool, string) {
	st := s.stopAt(m)
	c := m.confirmed
	switch {
	case now.Mono >= st.mono:
		return true, fmt.Sprintf("the leader record was last confirmed %s ago, and the serving lease is %s",
			(now.Mono - c.Mono).Round(100*time.Millisecond), s.p.Lease)
	case !st.wall.IsZero() && !now.Wall.Round(0).Before(st.wall):
		return true, fmt.Sprintf("the wall clock is %s past the last confirmation of the leader record, and the serving lease is %s",
			now.Wall.Round(0).Sub(c.Wall.Round(0)).Round(100*time.Millisecond), s.p.Lease)
	case st.boot.ID != "" && now.Boot.ID != "" && st.boot.ID != now.Boot.ID:
		return true, "the boot clock reads another boot than the last confirmation of the leader record"
	case st.boot.ID != "" && now.Boot.ID != "" && now.Boot.Up >= st.boot.Up:
		return true, fmt.Sprintf("the boot clock (which counts suspend) is %s past the last confirmation of the leader record, and the serving lease is %s",
			(now.Boot.Up - c.Boot.Up).Round(100*time.Millisecond), s.p.Lease)
	}
	return false, ""
}

// MayStart reports whether Synapse may be started at now: whether a
// StartRequest now would be granted (it is what grants a start).
func (s State) MayStart(now Clock) bool { return s.startBlocker(now) == "" }

func (s State) startBlocker(now Clock) string {
	if w := s.WhyNot(now); w != "" {
		return w
	}
	m := s.mine
	switch {
	case m.kept:
		return "Synapse was found running at the agent's start; its record is claimed again first"
	case s.starting:
		return "a start of Synapse is in flight"
	case s.stopAt(m).left(now) < s.p.StartMargin:
		return "the serving lease would end within " + s.p.StartMargin.String()
	case s.lastAnswer != Yes || now.Mono-s.yesAt > s.p.Fresh:
		return "the last yes from Patroni is not fresh"
	case !s.pgYes || now.Mono-s.pgYesAt > s.p.Fresh:
		return "Postgres's last answer that it accepts writes is not fresh"
	case s.tok.asked:
		return "the start token of an earlier start is being deleted"
	case now.Boot.ID == "":
		// The token's boot deadline needs it, and the gate refuses a token
		// without one.
		return "the boot clock cannot be read"
	}
	return ""
}

// NeedStop reports whether Synapse is to be stopped at now: it may not run,
// and it is not confirmed down, or a start is in flight or in doubt.
func (s State) NeedStop(now Clock) bool {
	return s.started && !s.MayRun(now) && (!s.down || s.InDoubt(now))
}

// InDoubt reports whether a start is in flight or may still bring Synapse up:
// while a start token may exist, until it is confirmed deleted or a step
// finds its time past.
func (s State) InDoubt(now Clock) bool { return s.starting || s.tok.valid }

// TokenLive reports whether a start token's file may exist.
func (s State) TokenLive() bool { return s.tok.live }

// Next is how long until MayRun or NeedStop can change with time alone (a
// lease's stop, a wait's end, a doubt's end); an hour when nothing is due.
func (s State) Next(now Clock) time.Duration {
	next := time.Hour
	due := func(t time.Duration) {
		if t > now.Mono {
			next = min(next, t-now.Mono)
		}
	}
	if m := s.mine; m != nil && m.status == active {
		due(now.Mono + s.stopAt(m).left(now))
		due(m.wait)
	}
	if s.tok.valid && s.tok.boot.ID != "" && s.tok.boot.ID == now.Boot.ID {
		due(now.Mono + s.tok.boot.Up + s.p.TokenMargin - now.Boot.Up)
	}
	if s.tok.live && !s.tok.asked {
		due(s.tok.retryAt)
	}
	return next
}

// AnswerAge is how old Patroni's last yes and Postgres's last "accepts
// writes" are at now; an hour when there is none.
func (s State) AnswerAge(now Clock) (patroni, postgres time.Duration) {
	patroni, postgres = time.Hour, time.Hour
	if s.lastAnswer == Yes {
		patroni = now.Mono - s.yesAt
	}
	if s.pgYes {
		postgres = now.Mono - s.pgYesAt
	}
	return patroni, postgres
}

// StartSeq is what observations and stops carry: the value when they began.
// It advances when a start is granted, when its result comes in and when the
// start token is gone, so that nothing begun before counts after.
func (s State) StartSeq() uint64 { return s.startSeq }

// Starting reports whether a start is in flight.
func (s State) Starting() bool { return s.starting }

// Disk is the state to persist.
func (s State) Disk() Persisted { return s.disk }

// Floor is the epoch the next claim is above.
func (s State) Floor() uint64 { return max(s.disk.Highest, s.p.ManualFloor) }

// Lost says why the store is held as lost, "" when it is not.
func (s State) Lost() string { return s.disk.Lost }

// Status is the machine's view for status and the commands.
type Status struct {
	// Epoch is the epoch of this node's record, 0 when it has none.
	Epoch    uint64
	Rec      Record
	Rev      int64
	Standing string // active, given up, released, gone, or ""
	Kept     bool
	Serving  bool
	Why      string
	WaitLeft time.Duration
	// StopIn is how long until the lease's stop begins; ConfirmedAgo how old
	// the last confirmation is.
	StopIn, ConfirmedAgo time.Duration
	WriteInFlight        bool
	WritesInDoubt        int
	Holding              bool // a GiveUp's hold is on
	Floor                uint64
}

// Status describes the state at now.
func (s State) Status(now Clock) Status {
	st := Status{Serving: s.MayRun(now), Why: s.WhyNot(now), WriteInFlight: s.inflight != nil,
		WritesInDoubt: len(s.doubt), Holding: now.Mono < s.hold, Floor: s.Floor()}
	if m := s.mine; m != nil {
		st.Rec, st.Rev, st.Standing, st.Kept = m.rec, m.rev, m.status.String(), m.kept
		if m.status == active || m.status == givenUp {
			st.Epoch = m.rec.Epoch
		}
		if m.wait > now.Mono {
			st.WaitLeft = m.wait - now.Mono
		}
		st.StopIn, st.ConfirmedAgo = max(s.stopAt(m).left(now), 0), now.Mono-m.confirmed.Mono
	}
	return st
}

// --- the step -----------------------------------------------------------------

// Step applies e at now and returns the next state and the actions to carry
// out, in order.
func Step(s State, now Clock, e Event) (State, []Action) {
	s = s.clone()
	var acts []Action
	if _, ok := e.(Start); !ok && !s.started {
		return s, nil
	}
	switch e := e.(type) {
	case Start:
		acts = s.start(now, e)
	case Read:
		acts = s.onRead(now, e)
	case Wrote:
		acts = s.onWrote(now, e)
	case Patroni:
		switch e.Answer {
		case Yes:
			s.lastAnswer, s.yesAt = Yes, e.At.Mono
		case No:
			// An explicit no: Synapse may not run on Patroni's word (D23).
			// Unknown changes nothing: a running Synapse rides its lease. A
			// hold has done its work once the lock is not this node's, not
			// while Patroni still holds it (it stops Postgres for the
			// switchover before it lets the lock go).
			s.lastAnswer = No
			if !e.Holds {
				s.hold = 0
			}
			acts = s.giveUp(now, "Patroni: "+e.Why)
		}
	case Postgres:
		switch e.Answer {
		case Yes:
			s.pgYes, s.pgYesAt, s.pgNo = true, e.At.Mono, false
		case No:
			s.pgNo = true
		}
	case Synapse:
		if e.Running {
			s.down = false
		} else if e.Seq == s.startSeq && !s.starting {
			// Begun after the last granted start: nothing started since.
			s.down = true
		}
	case Stopped:
		if e.Seq == s.startSeq && !s.starting {
			s.down = true
		}
	case StartRequest:
		st, acts := s.onStartRequest(now)
		return st, compact(acts)
	case StartResult:
		acts = s.onStartResult(now, e)
	case GiveUp:
		s.hold = max(s.hold, e.HoldUntil)
		acts = s.giveUpFor(now, e.Why, true)
	case Resume:
		s.hold = 0
		if m := s.mine; m != nil && m.status == givenUp && m.resumable {
			m.resume = true
		}
	case StoreLost:
		if s.disk.Lost == "" {
			s.disk.Lost, s.disk.LostAt = e.Why, now.Wall.Round(0)
			acts = append(acts, Persist{s.disk})
		}
		acts = append(acts, s.giveUp(now, "the coordination store is held as lost: "+e.Why)...)
	case TokenDeleted:
		if t := &s.tok; t.live && t.asked && e.Gen == t.gen {
			t.asked = false
			if e.OK {
				s.tokenInvalid()
				s.tok = token{gen: s.tok.gen}
			} else {
				t.retryAt = now.Mono + time.Second
			}
		}
	case StoreAccepted:
		// What was read before is of another store: nothing is written
		// before a read of this one.
		s.disk.Lost, s.disk.LostAt = "", time.Time{}
		s.disk.Highest, s.disk.Known = max(s.disk.Highest, e.Floor), true
		s.needRead, s.needReadAfter = true, now.Mono
		acts = append(acts, Persist{s.disk}, ReadStore{})
	case Tick:
	}
	return s, compact(append(acts, s.decide(now)...))
}

// compact keeps one Persist, the last state, where the first one was: the
// disk only ever needs the latest, and nothing before it depends on less.
func compact(acts []Action) []Action {
	last := -1
	for i, a := range acts {
		if _, ok := a.(Persist); ok {
			last = i
		}
	}
	if last < 0 {
		return acts
	}
	out := make([]Action, 0, len(acts))
	placed := false
	for _, a := range acts {
		if _, ok := a.(Persist); ok {
			if !placed {
				out = append(out, acts[last])
				placed = true
			}
			continue
		}
		out = append(out, a)
	}
	return out
}

// start is process start (rule 5).
func (s *State) start(now Clock, e Start) []Action {
	*s = State{p: s.p, started: true, token: e.Token, disk: e.Disk}
	if s.disk.Version != Version {
		// Another layout: only the floor and the lost flag are carried.
		s.disk = Persisted{Version: Version, Highest: e.Disk.Highest, Known: e.Disk.Known || e.Disk.Highest > 0,
			Lost: e.Disk.Lost, LostAt: e.Disk.LostAt}
	}
	var acts []Action
	if !e.TokenGone {
		// An earlier process's start token may still exist: a start may
		// bring Synapse up until it is deleted or its time has passed, and
		// what the engine reports now does not count after that.
		s.tok = token{live: true, valid: true, boot: e.TokenBoot, dead: true}
		if s.tok.expired(now, s.p.TokenMargin) {
			s.tok.valid = false
		}
	}
	s.down = !e.SynapseRunning
	if age, ok := s.keepable(now); e.SynapseRunning && ok {
		c := now
		c.Mono, c.Wall, c.Boot = now.Mono-age, s.disk.Confirmed.Wall, s.disk.Confirmed.Boot
		s.mine = &own{rec: Record{Node: s.p.Node, Epoch: s.disk.Epoch, Nonce: s.disk.Nonce}, rev: s.disk.Rev,
			confirmed: c, kept: true, status: active}
		return nil
	}
	if s.disk.Epoch != 0 {
		// Rule 1: a record of an earlier process is not served under.
		s.clearHeld()
		acts = append(acts, Persist{s.disk})
	}
	if e.SynapseRunning {
		acts = append(acts, StopSynapse{"Synapse runs, but the agent's state does not show a recent lease under which it may"})
	}
	return acts
}

// keepable is rule 5's test; age is how old the persisted confirmation is,
// on whichever clock says it is older.
func (s State) keepable(now Clock) (time.Duration, bool) {
	d := s.disk
	c := d.Confirmed
	if d.Epoch == 0 || d.Nonce == "" || d.StartInDoubt || d.Lost != "" || c.Wall.IsZero() ||
		c.Boot.ID == "" || c.Boot.ID != now.Boot.ID {
		return 0, false
	}
	age := max(now.Boot.Up-c.Boot.Up, now.Wall.Round(0).Sub(c.Wall.Round(0)))
	if now.Boot.Up < c.Boot.Up || now.Wall.Round(0).Before(c.Wall.Round(0)) || age >= s.p.Lease-s.p.StopBudget-s.p.StartMargin {
		return 0, false
	}
	if w := d.WaitUntil; !w.zero() && (w.Boot.ID != now.Boot.ID || now.Boot.Up < w.Boot.Up || now.Wall.Round(0).Before(w.Wall)) {
		return 0, false
	}
	return age, true
}

func (s *State) clearHeld() {
	s.disk.Epoch, s.disk.Rev, s.disk.Nonce, s.disk.Confirmed, s.disk.WaitUntil = 0, 0, "", Stamp{}, Stamp{}
}

// hold persists the record this node now holds and serves under.
func (s *State) holdDisk(now Clock) Action {
	m := s.mine
	s.disk.Epoch, s.disk.Rev, s.disk.Nonce = m.rec.Epoch, m.rev, m.rec.Nonce
	s.disk.Confirmed, s.disk.WaitUntil = stampAt(m.confirmed), Stamp{}
	if m.wait > now.Mono {
		s.disk.WaitUntil = stampOf(m.wait, now)
	}
	s.disk.Known = true
	s.persistedAt = m.confirmed.Mono
	return Persist{s.disk}
}

func (s *State) onRead(now Clock, r Read) []Action {
	if !r.OK {
		// No answer from the store: nothing is known; a lease rides on.
		return nil
	}
	// Reads may come in out of order: what the last read stands for (the
	// record a claim compares, the lock) is taken only from a read sent no
	// earlier than the one before; any read settles doubts and renews.
	newest := !s.haveRead || r.At.Mono >= s.read.At.Mono
	if newest {
		s.read, s.haveRead = r, true
	}
	if s.needRead && r.At.Mono >= s.needReadAfter {
		s.needRead = false
	}
	var acts []Action
	// Rule 2: settle the writes in doubt.
	kept := s.doubt[:0]
	for _, w := range s.doubt {
		mineNow := r.Found && r.Valid && r.Rec.Nonce == w.rec.Nonce
		switch {
		case mineNow && !w.release:
			// The claim landed. Its wait counts from now, after the read
			// that found it; its lease from that read's start.
			m := &own{rec: w.rec, rev: r.Rev, confirmed: r.At, seenAt: now.Mono, status: active, wait: w.carry}
			if w.full {
				m.wait = now.Mono + s.p.Wait()
			}
			if w.givenUp != "" {
				m.status, m.why = givenUp, w.givenUp
			}
			s.mine = m
			if m.status == active {
				acts = append(acts, s.holdDisk(now))
			}
		case mineNow && r.Rec.Released:
			// The release landed.
			if s.mine != nil && s.mine.rec.Nonce == w.rec.Nonce {
				s.mine.status, s.mine.rev = released, max(s.mine.rev, r.Rev)
			}
		case r.Rev > w.rev:
			// The revision it compared has moved past: it can never land. (A
			// read from before it may show a lower one.)
		default:
			kept = append(kept, w)
		}
	}
	s.doubt = kept
	// The record against this node's own.
	if m := s.mine; m != nil && m.status != gone {
		switch {
		case r.Found && r.Valid && r.Rec.Nonce == m.rec.Nonce:
			known := m.rev
			m.rev, m.seenAt = max(m.rev, r.Rev), now.Mono
			resuming := m.reconfirm && m.confirmed.Mono < m.resumedAt
			switch {
			case r.Rec.Released:
				m.status = released
			case m.status != active || m.kept || r.At.Mono <= m.confirmed.Mono:
				// Not a renewal. A kept record is not renewed (rule 5).
			case resuming && r.At.Mono < m.resumedAt:
				// Begun before the resume: it does not serve again under it.
			case resuming && r.Rev != known:
				// Rule 4's exception takes the record exactly as this node
				// knew it: at another revision it was written again.
				acts = append(acts, s.giveUp(now, fmt.Sprintf("the leader record is at revision %d, not %d as this node knew it", r.Rev, known))...)
			case resuming && r.Lock != s.p.Node:
				// Nor without Patroni's lock here (the lock check below gives
				// it up when the read is the newest).
			default:
				// A renewal (D20): the read began before any CAS that could
				// replace the record. After a resume, the first one began at
				// or after it, and the lease counts from its start.
				m.confirmed = r.At
				if m.confirmed.Mono-s.persistedAt >= s.p.PersistEvery || s.disk.Nonce != m.rec.Nonce {
					acts = append(acts, s.holdDisk(now))
				}
			}
		case s.mayLand(m.rec.Nonce):
			// Its own write may still land.
		case r.At.Mono <= m.seenAt && (!r.Found || r.Rev <= m.rev):
			// A read from before this process knew its record there.
		default:
			// Another record replaced it: it is not served under any more.
			m.status, m.why = gone, "the leader record changed to "+describe(r)
			if s.disk.Epoch != 0 {
				s.clearHeld()
				acts = append(acts, Persist{s.disk})
			}
		}
	}
	if r.Found && r.Valid {
		if !s.disk.Known || r.Rec.Epoch > s.disk.Highest {
			s.disk.Known, s.disk.Highest = true, max(s.disk.Highest, r.Rec.Epoch)
			acts = append(acts, Persist{s.disk})
		}
	}
	if !newest {
		return acts
	}
	// The store's lock is the word on who leads (D24): another holder, or
	// none, is an explicit no.
	switch {
	case r.Lock == "":
		s.hold = 0
		acts = append(acts, s.giveUp(now, "the store shows no member holding Patroni's leader lock")...)
	case r.Lock != s.p.Node:
		s.hold = 0
		acts = append(acts, s.giveUp(now, "the store shows Patroni's leader lock held by "+r.Lock)...)
	}
	return acts
}

func describe(r Read) string {
	switch {
	case !r.Found:
		return "no record"
	case !r.Valid:
		return "a value that is not a record"
	case r.Rec.Released:
		return fmt.Sprintf("%s at epoch %d, released", r.Rec.Node, r.Rec.Epoch)
	}
	return fmt.Sprintf("%s at epoch %d", r.Rec.Node, r.Rec.Epoch)
}

// mayLand reports whether a write of nonce is in flight or in doubt.
func (s State) mayLand(nonce string) bool {
	if s.inflight != nil && s.inflight.rec.Nonce == nonce {
		return true
	}
	for _, w := range s.doubt {
		if w.rec.Nonce == nonce {
			return true
		}
	}
	return false
}

// releasing reports whether a release of m is in flight or in doubt.
func (s State) releasing(m *own) bool {
	if w := s.inflight; w != nil && w.release && w.rec.Nonce == m.rec.Nonce {
		return true
	}
	for _, w := range s.doubt {
		if w.release && w.rec.Nonce == m.rec.Nonce {
			return true
		}
	}
	return false
}

func (s *State) onWrote(now Clock, e Wrote) []Action {
	w := s.inflight
	if w == nil || w.op != e.Op {
		return nil
	}
	s.inflight = nil
	switch e.Result {
	case InDoubt:
		s.doubt = append(s.doubt, *w)
		s.needRead, s.needReadAfter = true, now.Mono
		return []Action{ReadStore{}}
	case Rejected:
		if w.release && s.mine != nil && s.mine.rec.Nonce == w.rec.Nonce {
			s.mine.status, s.mine.why = gone, "the leader record changed before it could be released"
		}
		s.needRead, s.needReadAfter = true, now.Mono
		return []Action{ReadStore{}}
	case NotSent:
		// Tried again after the next read, not at once.
		s.needRead, s.needReadAfter = true, now.Mono
		return nil
	}
	// Acked.
	if w.release {
		if m := s.mine; m != nil && m.rec.Nonce == w.rec.Nonce {
			m.status, m.rev, m.seenAt = released, e.Rev, now.Mono
		}
		s.read.Found, s.read.Valid, s.read.Rec, s.read.Rev = true, true, w.rec, e.Rev
		s.read.Rec.Released = true
		return nil
	}
	// A claim: its lease counts from its send, its full wait from now.
	m := &own{rec: w.rec, rev: e.Rev, confirmed: w.sent, seenAt: now.Mono, status: active, wait: w.carry}
	if w.full {
		m.wait = now.Mono + s.p.Wait()
	}
	if w.givenUp != "" {
		m.status, m.why = givenUp, w.givenUp
	}
	s.mine = m
	s.read.Found, s.read.Valid, s.read.Rec, s.read.Rev = true, true, w.rec, e.Rev
	if m.status != active {
		return nil
	}
	return []Action{s.holdDisk(now)}
}

// giveUp ends serving under this node's record: it, and any claim of it in
// flight or in doubt, is never served under again (rule 4), unless only an
// operation gave it up and it resumes (giveUpFor).
func (s *State) giveUp(now Clock, why string) []Action { return s.giveUpFor(now, why, false) }

// giveUpFor is giveUp; op says that an operation gives it up (GiveUp), which
// its Resume may undo. Any other give-up is final, also after an
// operation's.
func (s *State) giveUpFor(now Clock, why string, op bool) []Action {
	var acts []Action
	if m := s.mine; m != nil {
		switch m.status {
		case active:
			m.status, m.why = givenUp, why
			m.resumable, m.resume = op && !m.kept, false
			if s.disk.Epoch != 0 {
				// On disk first: a restart must not keep a Synapse under it.
				s.clearHeld()
				acts = append(acts, Persist{s.disk})
			}
		case givenUp:
			if !op {
				m.resumable, m.resume = false, false
			}
		}
	}
	if w := s.inflight; w != nil && !w.release && w.givenUp == "" {
		w.givenUp = why
	}
	for i := range s.doubt {
		if !s.doubt[i].release && s.doubt[i].givenUp == "" {
			s.doubt[i].givenUp = why
		}
	}
	if s.starting {
		acts = append(acts, CancelStart{})
	}
	if t := &s.tok; t.live && !s.starting && !t.asked && now.Mono >= t.retryAt && !s.MayRun(now) {
		// The token before the stop (D33): once it is gone, no start brings
		// Synapse up again after the stop.
		t.asked = true
		acts = append(acts, DeleteToken{Gen: t.gen})
	}
	if s.NeedStop(now) {
		acts = append(acts, StopSynapse{why})
	}
	return acts
}

func (s *State) onStartRequest(now Clock) (State, []Action) {
	if why := s.startBlocker(now); why != "" {
		return *s, []Action{RefuseStart{why}}
	}
	// Rule 4's "no start in doubt" needs the start on disk before it is
	// made, so that a restart knows.
	s.n++
	s.startOp, s.starting, s.down = s.n, true, false
	s.startSeq++
	s.disk.StartInDoubt = true
	// The token allows a start until the lease's stop, whichever clock ends
	// it first, as a wall time and as a boot-clock deadline (the container
	// checks both).
	until := now.Mono + s.stopAt(s.mine).left(now)
	notAfter := now.Wall.Round(0).Add(until - now.Mono)
	bootUntil := Boot{ID: now.Boot.ID, Up: now.Boot.Up + (until - now.Mono)}
	s.tok = token{live: true, valid: true, gen: s.tok.gen + 1, boot: bootUntil}
	m := s.mine
	return *s, []Action{Persist{s.disk}, AllowStart{Op: s.startOp, Until: until, NotAfter: notAfter, BootUntil: bootUntil,
		Epoch: m.rec.Epoch, Nonce: m.rec.Nonce}}
}

func (s *State) onStartResult(now Clock, e StartResult) []Action {
	if !s.starting || e.Op != s.startOp {
		return nil
	}
	s.starting = false
	// An observation begun while the start was in flight says nothing of it.
	s.startSeq++
	switch {
	case e.NotSent:
		// The engine was not asked: as if never granted. The token may
		// have been written, and is deleted.
		s.down, s.tok.dead = true, true
	case !e.Started:
		// A start that returned an error may still be carried out by the
		// engine: the token is deleted, after which it cannot bring Synapse
		// up, and until then a stop does not show that Synapse stays down.
		s.tok.dead = true
	}
	return nil
}

// tokenInvalid records that the start token can no longer let a start
// through. What was learnt of Synapse while it could does not count (found by
// the model check: a start can come up after the last stop made then).
func (s *State) tokenInvalid() {
	if s.tok.valid {
		s.tok.valid = false
		s.down = false
		s.startSeq++
	}
}

// decide makes the writes the state calls for: a release (rule 4) or a claim
// (rules 1 to 3), never both, and nothing while a write is in flight.
func (s *State) decide(now Clock) []Action {
	var acts []Action
	if t := &s.tok; t.valid && !s.starting && t.expired(now, s.p.TokenMargin) {
		// Its time has passed on the boot clock: no start can bring Synapse
		// up with it now. Its file is still deleted (found by the model
		// check: a token forgotten but left on disk came back to life when
		// the wall clock stepped back).
		s.tokenInvalid()
		t.dead = true
	}
	if t := &s.tok; t.live && !s.starting && !t.asked && now.Mono >= t.retryAt && (t.dead || !s.MayRun(now)) {
		// Never while a start is in flight: its token may not be written
		// yet, and a delete before the write would prove nothing. A start in
		// flight is cancelled instead, and its failure leads here.
		t.asked = true
		acts = append(acts, DeleteToken{Gen: t.gen})
	}
	if m := s.mine; m != nil && m.status == givenUp && m.resume && m.resumable && !s.releasing(m) && s.disk.Lost == "" {
		// Rule 4's exception: no release of it was ever made that may land.
		m.status, m.why, m.resume, m.resumable = active, "", false, false
		m.reconfirm, m.resumedAt = true, now.Mono
		acts = append(acts, ReadStore{})
	}
	if s.disk.StartInDoubt && !s.starting && (!s.tok.valid || !s.tok.dead) {
		// The start's outcome is known: it succeeded, or its token is gone.
		// (A token that lives on after a start that succeeded leaves the
		// start in doubt for releases and claims, not for rule 5.)
		s.disk.StartInDoubt = false
		acts = append(acts, Persist{s.disk})
	}
	if s.inflight != nil || s.needRead || s.disk.Lost != "" {
		return acts
	}
	if a := s.claim(now); a != nil {
		return append(acts, a...)
	}
	if m := s.mine; m != nil && m.status == givenUp && s.down && !s.InDoubt(now) &&
		now.Mono >= m.wait && m.rev != 0 && !m.kept {
		// Rule 4: confirmed down, no start in doubt, its wait over.
		s.n++
		w := &write{op: s.n, release: true, rec: m.rec, rev: m.rev, sent: now}
		s.inflight = w
		rec := m.rec
		rec.Released = true
		acts = append(acts, Release{Op: w.op, Record: rec, Rev: w.rev})
	}
	return acts
}

// claim returns the actions of a claim when one is due: Patroni's fresh yes
// and a fresh read's lock name this node, it holds no record it may serve
// under, no hold is on, and Synapse is confirmed down unless it runs under
// the record kept at start (rule 5): a new record starts with nothing
// carried over (finding 11).
func (s *State) claim(now Clock) []Action {
	m := s.mine
	r := s.read
	if now.Mono < s.hold || s.lastAnswer != Yes || now.Mono-s.yesAt > s.p.Fresh || !s.haveRead || r.Lock != s.p.Node ||
		now.Mono-r.At.Mono > s.p.Fresh || m != nil && m.status == active && !m.kept || s.NeedStop(now) {
		return nil
	}
	full, carry := s.owed(now)
	epoch := s.Floor()
	if r.Found && r.Valid {
		epoch = max(epoch, r.Rec.Epoch)
	}
	epoch++
	if m != nil && m.kept && r.Found && r.Valid && r.Rec.Nonce == m.rec.Nonce {
		// Rule 5: the same term goes on under a new nonce.
		epoch = m.rec.Epoch
	}
	s.n++
	rec := Record{Node: s.p.Node, Epoch: epoch, Nonce: fmt.Sprintf("%s.%d", s.token, s.n)}
	rev := int64(0)
	if r.Found {
		rev = r.Rev
	}
	s.inflight = &write{op: s.n, rec: rec, rev: rev, sent: now, full: full, carry: carry}
	s.disk.Highest = epoch
	return []Action{Persist{s.disk}, Claim{Op: s.n, Record: rec, Rev: rev}}
}

// owed is the wait a claim over the record last read owes (rule 3).
func (s State) owed(now Clock) (full bool, carry time.Duration) {
	r, m := s.read, s.mine
	switch {
	case !r.Found:
		// No record: owed unless no record ever existed that this node
		// knows of (a new or a migrated cluster).
		return s.disk.Known, 0
	case !r.Valid:
		return true, 0
	case m != nil && r.Rec.Nonce != "" && r.Rec.Nonce == m.rec.Nonce && (!m.kept || r.Rev == m.rev):
		// This process's own record (or the kept one, unchanged): released
		// or not, nothing is owed but the rest of its own wait.
		if m.wait > now.Mono {
			return false, m.wait
		}
		return false, 0
	case r.Rec.Released:
		return false, 0
	}
	return true, 0
}
