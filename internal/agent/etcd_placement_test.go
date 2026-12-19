package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/config"
	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// fakeMaint is the store's maintenance API: three members, one leader, and
// transfers that behave as etcd's do (only the leader takes one).
type fakeMaint struct {
	mu      sync.Mutex
	eps     map[string]string // node -> endpoint
	ids     map[string]uint64 // node -> member ID
	leader  string            // node whose member leads, "" none
	term    uint64
	index   uint64
	down    map[string]bool // the member does not answer this node
	learner map[string]bool // the member is a learner
	alarms  map[string][]string
	lag     map[string]uint64 // how far the member's applied index trails
	// moveErr, when set, is every move's answer (and nothing moves).
	moveErr error
	// moveHook, when set, takes a move the leader accepted (f.mu is held):
	// it moves what it likes and returns the answer.
	moveHook func(ctx context.Context, f *fakeMaint, target string) error
	// statusHook, when set, runs at the start of each status round.
	statusHook func()
	moves      []string // "from->to"
	statuses   int
}

func newFakeMaint(cfg config.Config, leader string) *fakeMaint {
	f := &fakeMaint{eps: map[string]string{}, ids: map[string]uint64{}, leader: leader, term: 5, index: 1000,
		down: map[string]bool{}, learner: map[string]bool{}, alarms: map[string][]string{}, lag: map[string]uint64{}}
	for i, m := range cfg.Auto.Members {
		f.eps[m.NodeID] = memberEndpoint(cfg, m)
		f.ids[m.NodeID] = uint64(0x1000 + i)
	}
	return f
}

func (f *fakeMaint) set(fn func(*fakeMaint)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeMaint) leaderNow() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.leader
}

func (f *fakeMaint) movesNow() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.moves...)
}

func (f *fakeMaint) StatusDetails(context.Context) []etcdgw.StatusDetail {
	f.mu.Lock()
	hook := f.statusHook
	f.mu.Unlock()
	if hook != nil {
		hook()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses++
	var out []etcdgw.StatusDetail
	for node, ep := range f.eps {
		d := etcdgw.StatusDetail{EndpointStatus: etcdgw.EndpointStatus{Endpoint: ep}}
		if f.down[node] {
			d.Err = "dial tcp: connection refused"
			out = append(out, d)
			continue
		}
		lead := "0"
		if f.leader != "" {
			lead = strconv.FormatUint(f.ids[f.leader], 10)
		}
		d.Reachable, d.MemberID, d.LeaderID, d.RaftTerm = true, strconv.FormatUint(f.ids[node], 10), lead, f.term
		d.IsLeader = node == f.leader
		d.RaftIndex, d.RaftAppliedIndex = f.index-f.lag[node], f.index-f.lag[node]
		d.IsLearner, d.Errors = f.learner[node], f.alarms[node]
		out = append(out, d)
	}
	return out
}

func (f *fakeMaint) MoveLeader(ctx context.Context, endpoint string, targetID uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.moveErr != nil {
		return f.moveErr
	}
	if f.leader == "" || f.eps[f.leader] != endpoint {
		return fmt.Errorf("etcd %s: %w", endpoint, etcdgw.ErrNotLeader)
	}
	for node, id := range f.ids {
		if id == targetID && f.moveHook != nil {
			return f.moveHook(ctx, f, node)
		}
		if id == targetID {
			f.moves = append(f.moves, f.leader+"->"+node)
			f.leader = node
			f.term++
			return nil
		}
	}
	return fmt.Errorf("etcd %s: %w", endpoint, etcdgw.ErrBadTransferee)
}

// placeTest is a placer on a fake clock, for node a of the test cluster.
type placeTest struct {
	t     *testing.T
	p     *placer
	f     *fakeMaint
	now   time.Time
	gate  func() (string, bool)
	gates int
	warn  string
	logs  *syncBuffer
}

func newPlaceTest(t *testing.T, leader string) *placeTest {
	t.Helper()
	return newPlaceTestChoice(t, config.PlaceStandby, leader)
}

// placeChoices are the two placements, with the member each keeps leadership
// on (target) and the other data node's (other), for node a.
var placeChoices = []struct{ choice, target, other string }{
	{config.PlaceStandby, "b", "a"},
	{config.PlaceServing, "a", "b"},
}

func newPlaceTestChoice(t *testing.T, choice, leader string) *placeTest {
	t.Helper()
	cfg := config.Default()
	cfg.NodeID = "a"
	cfg.StateDir = t.TempDir()
	autoConfig(&cfg, config.ModeAuto)
	cfg.Auto.Etcd.PlaceLeader = choice
	pt := &placeTest{t: t, f: newFakeMaint(cfg, leader), now: time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC), logs: &syncBuffer{}}
	pt.gate = func() (string, bool) { return "", true }
	pt.p = &placer{
		cfg: cfg, log: slog.New(slog.NewTextHandler(pt.logs, nil)), now: func() time.Time { return pt.now },
		gate:   func() (string, bool) { pt.gates++; return pt.gate() },
		client: func() (etcdMaintenance, error) { return pt.f, nil },
		excl:   &sync.Mutex{},
		warn:   func(msg string) { pt.warn = msg },
	}
	return pt
}

// round advances the clock by d and runs one round.
func (pt *placeTest) round(d time.Duration) placeState {
	pt.now = pt.now.Add(d)
	pt.p.once(context.Background())
	return pt.p.snapshot()
}

func (pt *placeTest) wantLeader(node string) {
	pt.t.Helper()
	if got := pt.f.leaderNow(); got != node {
		pt.t.Fatalf("etcd leader is %q, want %q (moves %v, state %+v)", got, node, pt.f.movesNow(), pt.p.snapshot())
	}
}

func TestPlacementMovesLeadershipToTheStandby(t *testing.T) {
	for _, from := range []string{"w", "a"} {
		t.Run("from "+from, func(t *testing.T) {
			pt := newPlaceTest(t, from)
			st := pt.round(placeEvery)
			pt.wantLeader("b")
			if st.state != placeMoved || !strings.Contains(st.why, "the standby's member (b) is healthy and caught up") {
				t.Fatalf("state %q: %s", st.state, st.why)
			}
			if got := pt.f.movesNow(); len(got) != 1 || got[0] != from+"->b" {
				t.Fatalf("moves %v", got)
			}
			st = pt.round(placeEvery)
			if st.state != placePlaced || st.placed != "b" || len(pt.f.movesNow()) != 1 {
				t.Fatalf("after the move: state %q placed %q moves %v", st.state, st.placed, pt.f.movesNow())
			}
		})
	}
}

func TestPlacementNoMoveWhenLeadershipIsInPlace(t *testing.T) {
	pt := newPlaceTest(t, "b")
	for range 5 {
		if st := pt.round(placeEvery); st.state != placePlaced {
			t.Fatalf("state %q: %s", st.state, st.why)
		}
	}
	if m := pt.f.movesNow(); len(m) != 0 {
		t.Fatalf("moves %v", m)
	}
}

// When the standby's member cannot lead, this node's own member leads; never
// the witness's.
func TestPlacementFallsBackToThisNodesMember(t *testing.T) {
	cases := map[string]func(*fakeMaint){
		"standby down":    func(f *fakeMaint) { f.down["b"] = true },
		"standby learner": func(f *fakeMaint) { f.learner["b"] = true },
		"standby alarm":   func(f *fakeMaint) { f.alarms["b"] = []string{"NOSPACE"} },
		"standby behind":  func(f *fakeMaint) { f.lag["b"] = placeMaxLag + 1 },
	}
	for name, fault := range cases {
		t.Run(name, func(t *testing.T) {
			pt := newPlaceTest(t, "w")
			pt.f.set(fault)
			st := pt.round(placeEvery)
			pt.wantLeader("a")
			if !strings.Contains(st.why, "so this node's member (a)") {
				t.Fatalf("why: %s", st.why)
			}
		})
	}
	// Within the lag allowed, the standby's member still leads.
	pt := newPlaceTest(t, "w")
	pt.f.set(func(f *fakeMaint) { f.lag["b"] = placeMaxLag })
	pt.round(placeEvery)
	pt.wantLeader("b")
}

func TestPlacementNeverMovesToTheWitness(t *testing.T) {
	for _, c := range placeChoices {
		// Neither data node's member can lead, and the witness's leads:
		// it stays there, and nothing moves.
		pt := newPlaceTestChoice(t, c.choice, "w")
		pt.f.set(func(f *fakeMaint) { f.alarms["a"], f.learner["b"] = []string{"NOSPACE"}, true })
		for range 3 {
			st := pt.round(placeMinGap)
			if st.state != placeCannot || !strings.Contains(st.why, "neither data node's member can lead") || st.target != "" {
				t.Fatalf("%s: state %q target %q: %s", c.choice, st.state, st.target, st.why)
			}
		}
		pt.wantLeader("w")
		if m := pt.f.movesNow(); len(m) != 0 {
			t.Fatalf("%s: moves %v", c.choice, m)
		}
	}
	pt := newPlaceTest(t, "a")
	pt.f.set(func(f *fakeMaint) { f.down["b"], f.learner["a"] = true, true })
	for range 3 {
		st := pt.round(placeMinGap)
		if st.state != placeCannot || !strings.Contains(st.why, "neither data node's member can lead") {
			t.Fatalf("state %q: %s", st.state, st.why)
		}
	}
	pt.wantLeader("a")
	if m := pt.f.movesNow(); len(m) != 0 {
		t.Fatalf("moves %v", m)
	}
}

func TestPlacementOnlyWhileServingAndIdle(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, "w")
			pt.gate = func() (string, bool) { return "this node does not serve", false }
			st := pt.round(placeEvery)
			if st.state != placeNotServ || pt.f.statuses != 0 {
				t.Fatalf("not serving: state %q, %d status rounds", st.state, pt.f.statuses)
			}
			for _, why := range []string{"this node is busy with switchover", "this node hands leadership over", "the coordination store is held as lost"} {
				pt.gate = func() (string, bool) { return why, true }
				st = pt.round(placeMinGap)
				if st.state != placePaused || st.why != why {
					t.Fatalf("%s: state %q: %s", why, st.state, st.why)
				}
			}
			pt.wantLeader("w")

			// An operation that starts after the round's look but before the move:
			// the move looks again under the exclusion.
			n := 0
			pt.gate = func() (string, bool) {
				n++
				if n > 1 {
					return "this node is busy with switchover", true
				}
				return "", true
			}
			st = pt.round(placeMinGap)
			pt.wantLeader("w")
			if st.state != placePaused || n != 2 {
				t.Fatalf("state %q after %d looks at the gate", st.state, n)
			}
			pt.gate = func() (string, bool) { return "", true }
			pt.round(placeMinGap)
			pt.wantLeader(c.target)
		})
	}
}

// At most one move per placeMinGap; a refused move moved nothing and does
// not count.
func TestPlacementRateLimit(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, "w")
			pt.round(placeEvery)
			pt.wantLeader(c.target)
			// Someone moves it to the witness.
			pt.f.set(func(f *fakeMaint) { f.leader, f.term = "w", f.term+1 })
			for i := 0; i < 4; i++ {
				st := pt.round(placeEvery)
				if st.state != placeWaiting {
					t.Fatalf("round %d: state %q: %s", i, st.state, st.why)
				}
			}
			pt.wantLeader("w")
			pt.round(2 * placeEvery)
			pt.wantLeader(c.target)
			if m := pt.f.movesNow(); len(m) != 2 {
				t.Fatalf("moves %v", m)
			}

			// A refusal (the member asked no longer leads) does not start the gap.
			pt = newPlaceTestChoice(t, c.choice, "w")
			pt.f.set(func(f *fakeMaint) { f.moveErr = fmt.Errorf("etcd x: %w", etcdgw.ErrNotLeader) })
			if st := pt.round(placeEvery); st.state != placeFailed || !st.lastMove.IsZero() {
				t.Fatalf("refused: state %q last move %v", st.state, st.lastMove)
			}
			pt.f.set(func(f *fakeMaint) { f.moveErr = nil })
			pt.round(placeEvery)
			pt.wantLeader(c.target)

			// A timeout may have started a transfer: it does.
			pt = newPlaceTestChoice(t, c.choice, "w")
			pt.f.set(func(f *fakeMaint) { f.moveErr = context.DeadlineExceeded })
			pt.round(placeEvery)
			pt.f.set(func(f *fakeMaint) { f.moveErr = nil })
			if st := pt.round(placeEvery); st.state != placeWaiting {
				t.Fatalf("after a timeout: state %q: %s", st.state, st.why)
			}
		})
	}
}

// Two placements in a row that lost leadership without a move of the
// placer's start a back-off; a placement that held placeSettled ends the
// run.
func TestPlacementBacksOffAfterTwoLosses(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, c.target)
			pt.round(placeEvery) // found in place
			lose := func(to string) {
				pt.f.set(func(f *fakeMaint) { f.leader, f.term = to, f.term+1 })
			}
			lose("w")
			pt.round(placeEvery) // loss 1, and moved back at once: no move was made before
			pt.wantLeader(c.target)
			if st := pt.p.snapshot(); st.losses != 1 {
				t.Fatalf("losses %d", st.losses)
			}
			pt.round(placeEvery) // placed again
			lose(c.other)
			st := pt.round(placeEvery) // loss 2: back-off
			if st.state != placeBackingOf || st.losses != 0 || !st.backoffUntil.Equal(pt.now.Add(placeBackoff)) {
				t.Fatalf("state %q losses %d until %v: %s", st.state, st.losses, st.backoffUntil, st.why)
			}
			for pt.now.Add(placeEvery).Before(st.backoffUntil) {
				if s := pt.round(placeEvery); s.state != placeBackingOf {
					t.Fatalf("state %q during the back-off", s.state)
				}
			}
			pt.wantLeader(c.other)
			pt.round(placeEvery)
			pt.wantLeader(c.target)
			if !strings.Contains(pt.logs.String(), "backs off") {
				t.Fatalf("no log line:\n%s", pt.logs)
			}

			// A placement that held placeSettled ends the run.
			pt = newPlaceTestChoice(t, c.choice, c.target)
			pt.round(placeEvery)
			pt.f.set(func(f *fakeMaint) { f.leader, f.term = "w", f.term+1 })
			pt.round(placeEvery) // loss 1, moved back
			pt.round(placeEvery) // placed again
			if st := pt.p.snapshot(); st.losses != 1 || st.placed != c.target {
				t.Fatalf("after the move back: losses %d placed %q", st.losses, st.placed)
			}
			pt.round(placeSettled)
			if st := pt.p.snapshot(); st.losses != 0 || st.placed != c.target {
				t.Fatalf("after a settled placement: losses %d placed %q", st.losses, st.placed)
			}
			pt.f.set(func(f *fakeMaint) { f.leader, f.term = "w", f.term+1 })
			if st := pt.round(placeEvery); st.state == placeBackingOf || st.losses != 1 {
				t.Fatalf("state %q losses %d", st.state, st.losses)
			}
		})
	}
}

// The witness's member leads and does not answer this node: only the leader
// takes a transfer, so nothing moves, and status warns after placeWarnAfter.
func TestPlacementLeaderThatDoesNotAnswer(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, "w")
			pt.f.set(func(f *fakeMaint) { f.down["w"] = true })
			var st placeState
			for pt.now.Sub(time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)) < placeWarnAfter+placeEvery {
				st = pt.round(placeEvery)
			}
			pt.wantLeader("w")
			if st.state != placeCannot || !strings.Contains(st.why, "does not answer this node, and only the leader can hand leadership over") {
				t.Fatalf("state %q: %s", st.state, st.why)
			}
			if !strings.Contains(pt.warn, "etcd leadership has not been where this node keeps it") || !strings.Contains(pt.warn, "the witness's member (w)") {
				t.Fatalf("warning %q", pt.warn)
			}
			// It answers again: moved, and the warning goes.
			pt.f.set(func(f *fakeMaint) { f.down["w"] = false })
			pt.round(placeEvery)
			pt.wantLeader(c.target)
			if pt.warn != "" {
				t.Fatalf("warning %q", pt.warn)
			}
		})
	}
}

func TestPlacementNoLeaderKnown(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, "")
			if st := pt.round(placeEvery); st.state != placeCannot || !strings.Contains(st.why, "no etcd leader is known") {
				t.Fatalf("state %q: %s", st.state, st.why)
			}
			if m := pt.f.movesNow(); len(m) != 0 {
				t.Fatalf("moves %v", m)
			}
		})
	}
}

func TestPlacementWarnsOnlyAfterAWhile(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, "w")
			pt.f.set(func(f *fakeMaint) { f.moveErr = errors.New("connection reset") })
			start := pt.now
			for pt.now.Sub(start) < placeWarnAfter-placeEvery {
				pt.round(placeEvery)
				if pt.warn != "" {
					t.Fatalf("warned after %v: %s", pt.now.Sub(start), pt.warn)
				}
			}
			pt.round(2 * placeEvery)
			if !strings.Contains(pt.warn, "connection reset") && !strings.Contains(pt.warn, "the last move was") {
				t.Fatalf("warning %q", pt.warn)
			}
			// This node stops serving: no warning.
			pt.gate = func() (string, bool) { return "this node does not serve", false }
			pt.round(placeEvery)
			if pt.warn != "" {
				t.Fatalf("warning %q while not serving", pt.warn)
			}
		})
	}
}

func TestPlacementHoldFile(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, "w")
			path := filepath.Join(pt.p.cfg.StateDir, PlacementHoldFile)
			if err := os.WriteFile(path, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Chtimes(path, pt.now, pt.now); err != nil {
				t.Fatal(err)
			}
			for start := pt.now; pt.now.Sub(start) < placeWarnAfter+time.Minute; {
				st := pt.round(placeEvery)
				if st.state != placeHeld || !strings.Contains(st.why, PlacementHoldFile) {
					t.Fatalf("state %q: %s", st.state, st.why)
				}
				if pt.warn != "" {
					t.Fatalf("warning while held: %s", pt.warn)
				}
			}
			pt.wantLeader("w")
			// An hour after its modification time it holds no more.
			pt.round(placeHoldMax)
			pt.wantLeader(c.target)
		})
	}
}

// The agent's gate: only the serving node, and not while an operation or a
// handover runs.
func TestPlaceGateOnlyTheServingNode(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	b := aw.addData("b", autoOpts{})
	serving(t, aw, a)
	aw.ticks(t, b, 2, time.Second)
	ag, bg := a.agentP.Load(), b.agentP.Load()
	if why, ok := ag.placeGate(); why != "" || !ok {
		t.Fatalf("the serving node may not place: %q %v", why, ok)
	}
	if why, ok := bg.placeGate(); ok || !strings.Contains(why, "does not serve") {
		t.Fatalf("the standby may place: %q %v", why, ok)
	}
	ag.mu.Lock()
	ag.op = "switchover"
	ag.mu.Unlock()
	if why, ok := ag.placeGate(); !ok || why != "this node is busy with switchover" {
		t.Fatalf("during an operation: %q %v", why, ok)
	}
	ag.mu.Lock()
	ag.op = ""
	ag.mu.Unlock()
	ag.am.handingOver.Store(true)
	if why, ok := ag.placeGate(); !ok || why != "this node hands leadership over" {
		t.Fatalf("during a handover: %q %v", why, ok)
	}
	ag.am.handingOver.Store(false)
	// The world's store client has no maintenance API: the placer says so
	// and moves nothing.
	if _, err := ag.newPlacer().client(); err == nil {
		t.Fatal("a maintenance API from a client without one")
	}
}

// An operation waits for a move in flight; a tick does not.
func TestOperationWaitsForAPlacementMove(t *testing.T) {
	a := &Agent{sem: make(chan struct{}, 1)}
	a.placeMu.Lock()
	if err := a.acquire(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	a.release()
	done := make(chan error, 1)
	go func() { done <- a.acquire(context.Background(), "switchover") }()
	select {
	case err := <-done:
		t.Fatalf("the operation went ahead during a move: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	a.mu.Lock()
	op := a.op
	a.mu.Unlock()
	if op != "switchover" {
		t.Fatalf("op %q: a move that looks now would not see the operation", op)
	}
	a.placeMu.Unlock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the operation still waits after the move")
	}
	a.release()
}

func TestEvalPlacementLeaderByElimination(t *testing.T) {
	cfg := config.Default()
	cfg.NodeID = "a"
	autoConfig(&cfg, config.ModeAuto)
	f := newFakeMaint(cfg, "w")
	f.down["w"] = true
	r := evalPlacement(cfg, f.StatusDetails(context.Background()))
	if r.leader == nil || r.leader.node != "w" || r.leader.answered || r.target == nil || r.target.node != "b" {
		t.Fatalf("round %+v", r)
	}
	// Two members silent: the leader cannot be told apart.
	f.down["b"] = true
	r = evalPlacement(cfg, f.StatusDetails(context.Background()))
	if r.leader != nil || r.leaderID == "" {
		t.Fatalf("round %+v", r)
	}
	// A member at an older term does not decide who leads.
	f = newFakeMaint(cfg, "b")
	d := f.StatusDetails(context.Background())
	for i := range d {
		if d[i].Endpoint == f.eps["w"] {
			d[i].RaftTerm, d[i].LeaderID = 3, strconv.FormatUint(f.ids["w"], 10)
		}
	}
	r = evalPlacement(cfg, d)
	if r.leader == nil || r.leader.node != "b" || r.term != 5 {
		t.Fatalf("round %+v", r)
	}
}

// Status shows who leads etcd, and on a data node what its placement makes
// of it.
func TestStatusShowsEtcdLeadership(t *testing.T) {
	aw := newAutoWorld(t)
	a := aw.addData("a", autoOpts{leader: true})
	serving(t, aw, a)
	ag := a.agent()
	r := ag.Status(context.Background())
	if r.Auto == nil || r.Auto.EtcdLeader == nil || r.Auto.EtcdLeader.Member != "a" || r.Auto.EtcdLeader.Placement != "" {
		t.Fatalf("etcd leader in status: %+v", r.Auto.EtcdLeader)
	}
	// With a placer: its state and why.
	ag.am.place = ag.newPlacer()
	ag.am.place.st = placeState{at: aw.clock.now(), state: placeCannot, why: "the leader does not answer", target: "b"}
	r = ag.Status(context.Background())
	if l := r.Auto.EtcdLeader; l.Placement != placeCannot || l.Why != "the leader does not answer" || l.Target != "b" || l.CheckedAgo == "" {
		t.Fatalf("etcd leader in status: %+v", l)
	}
	if l := r.Auto.EtcdLeader; l.Choice != config.PlaceStandby {
		t.Fatalf("choice in status: %+v", l)
	}
	ag.cfg.Auto.Etcd.PlaceLeader = config.PlaceOff
	if l := ag.Status(context.Background()).Auto.EtcdLeader; l.Placement != placeOff {
		t.Fatalf("etcd leader in status with the placement off: %+v", l)
	}
}

// serving: leadership on this node's own member, else on the standby's.
func TestPlacementServingKeepsItOnThisNodesMember(t *testing.T) {
	for _, from := range []string{"w", "b"} {
		t.Run("from "+from, func(t *testing.T) {
			pt := newPlaceTestChoice(t, config.PlaceServing, from)
			st := pt.round(placeEvery)
			pt.wantLeader("a")
			if st.state != placeMoved || !strings.Contains(st.why, "this node's member (a) is healthy and caught up") {
				t.Fatalf("state %q: %s", st.state, st.why)
			}
			if got := pt.f.movesNow(); len(got) != 1 || got[0] != from+"->a" {
				t.Fatalf("moves %v", got)
			}
			for range 3 {
				if st = pt.round(placeMinGap); st.state != placePlaced || st.placed != "a" {
					t.Fatalf("after the move: state %q placed %q", st.state, st.placed)
				}
			}
			if len(pt.f.movesNow()) != 1 {
				t.Fatalf("moves %v", pt.f.movesNow())
			}
		})
	}
}

func TestPlacementServingFallsBackToTheStandby(t *testing.T) {
	cases := map[string]func(*fakeMaint){
		"own member down":    func(f *fakeMaint) { f.down["a"] = true },
		"own member learner": func(f *fakeMaint) { f.learner["a"] = true },
		"own member alarm":   func(f *fakeMaint) { f.alarms["a"] = []string{"NOSPACE"} },
		"own member behind":  func(f *fakeMaint) { f.lag["a"] = placeMaxLag + 1 },
	}
	for name, fault := range cases {
		t.Run(name, func(t *testing.T) {
			pt := newPlaceTestChoice(t, config.PlaceServing, "w")
			pt.f.set(fault)
			st := pt.round(placeEvery)
			pt.wantLeader("b")
			if !strings.Contains(st.why, "this node's member") || !strings.Contains(st.why, "so the standby's member (b)") {
				t.Fatalf("why: %s", st.why)
			}
		})
	}
	// Within the lag allowed, this node's member still leads; and once it
	// is healthy again, leadership comes back to it (after the gap).
	pt := newPlaceTestChoice(t, config.PlaceServing, "w")
	pt.f.set(func(f *fakeMaint) { f.lag["a"] = placeMaxLag })
	pt.round(placeEvery)
	pt.wantLeader("a")
	pt = newPlaceTestChoice(t, config.PlaceServing, "w")
	pt.f.set(func(f *fakeMaint) { f.down["a"] = true })
	pt.round(placeEvery)
	pt.wantLeader("b")
	pt.f.set(func(f *fakeMaint) { f.down["a"] = false })
	if st := pt.round(placeEvery); st.state != placeWaiting {
		t.Fatalf("state %q: %s", st.state, st.why)
	}
	pt.round(placeMinGap)
	pt.wantLeader("a")
}

// A confirmed move is a placement at once: the target's member dying before
// the next round is a loss, and two in a row start the back-off.
func TestPlacementLossRightAfterAMoveCounts(t *testing.T) {
	for _, c := range placeChoices {
		t.Run(c.choice, func(t *testing.T) {
			pt := newPlaceTestChoice(t, c.choice, "w")
			for i := 1; i <= placeLossLimit; i++ {
				st := pt.round(placeMinGap)
				pt.wantLeader(c.target)
				if st.state != placeMoved || st.placed != c.target {
					t.Fatalf("move %d: state %q placed %q: %s", i, st.state, st.placed, st.why)
				}
				// The member dies before the next round: an election.
				pt.f.set(func(f *fakeMaint) { f.leader, f.term = c.other, f.term+2 })
				st = pt.round(placeEvery)
				if i < placeLossLimit && (st.losses != i || st.state != placeWaiting) {
					t.Fatalf("after loss %d: losses %d state %q: %s", i, st.losses, st.state, st.why)
				}
				if i == placeLossLimit && st.state != placeBackingOf {
					t.Fatalf("after loss %d: state %q, want %q: %s", i, st.state, placeBackingOf, st.why)
				}
			}
			if !strings.Contains(pt.logs.String(), "etcd leadership left the member this node kept it on") {
				t.Fatalf("no loss logged:\n%s", pt.logs)
			}
		})
	}
}

// A move etcd did not confirm in time: who leads is read after the
// operations' exclusion is released, and decides between moved and failed.
func TestPlacementUnconfirmedMove(t *testing.T) {
	timedOut := fmt.Errorf("etcd x: %w (leader transfer took too long)", etcdgw.ErrTransferTimedOut)
	cases := []struct {
		name string
		// then moves leadership (or not) and answers; lead is who leads after.
		then          func(f *fakeMaint, target string)
		answer        error
		state, placed string
		why           string
	}{
		{"transferred, answer lost", func(f *fakeMaint, target string) { f.leader, f.term = target, f.term+1 }, timedOut,
			placeMoved, "TARGET", "etcd did not confirm it"},
		{"transferred, then moved on within a heartbeat", func(f *fakeMaint, target string) { f.leader, f.term = "w", f.term+2 },
			context.DeadlineExceeded, placeFailed, "", "afterwards the witness's member (w) leads at term 7"},
		{"not transferred", func(*fakeMaint, string) {}, context.DeadlineExceeded, placeFailed, "",
			"afterwards the witness's member (w) leads at term 5"},
		{"no leader after it", func(f *fakeMaint, _ string) { f.leader = "" }, timedOut, placeFailed, "",
			"afterwards no leader is known"},
	}
	for _, c := range placeChoices {
		for _, tc := range cases {
			t.Run(c.choice+"/"+tc.name, func(t *testing.T) {
				pt := newPlaceTestChoice(t, c.choice, "w")
				moving, readUnlocked, reads := false, true, 0
				var bound time.Duration
				pt.f.set(func(f *fakeMaint) {
					f.moveHook = func(ctx context.Context, f *fakeMaint, target string) error {
						if dl, ok := ctx.Deadline(); ok {
							bound = time.Until(dl)
						}
						tc.then(f, target)
						moving = true
						return tc.answer
					}
					f.statusHook = func() {
						if !moving {
							return
						}
						reads++
						if !pt.p.excl.TryLock() {
							readUnlocked = false
							return
						}
						pt.p.excl.Unlock()
					}
				})
				st := pt.round(placeEvery)
				want := tc.placed
				if want == "TARGET" {
					want = c.target
				}
				if st.state != tc.state || st.placed != want || !strings.Contains(st.why, tc.why) {
					t.Fatalf("state %q placed %q (want %q, %q): %s", st.state, st.placed, tc.state, want, st.why)
				}
				if reads != 1 || !readUnlocked {
					t.Fatalf("who leads was read %d times after the move, outside the exclusion: %v", reads, readUnlocked)
				}
				if bound <= 0 || bound > placeMoveTimeout {
					t.Fatalf("the move's deadline was %v away (bound %v)", bound, placeMoveTimeout)
				}
				if st.lastMove.IsZero() {
					t.Fatal("an unconfirmed move does not start the gap")
				}
				if tc.state == placeMoved && (st.lastErr != "" || !strings.Contains(pt.logs.String(), "etcd leadership moved")) {
					t.Fatalf("moved: last error %q, logs:\n%s", st.lastErr, pt.logs)
				}
				if tc.state == placeFailed && !strings.Contains(pt.logs.String(), "could not move etcd leadership") {
					t.Fatalf("no failure logged:\n%s", pt.logs)
				}
				// Nothing the move did counts as a loss.
				pt.f.set(func(f *fakeMaint) { f.moveHook, f.statusHook = nil, nil })
				if st := pt.round(placeEvery); st.losses != 0 {
					t.Fatalf("losses %d after the move", st.losses)
				}
			})
		}
	}
	// A refusal moved nothing: nothing is read after it.
	pt := newPlaceTest(t, "w")
	pt.f.set(func(f *fakeMaint) {
		f.moveHook = func(context.Context, *fakeMaint, string) error { return fmt.Errorf("etcd x: %w", etcdgw.ErrNotLeader) }
	})
	pt.round(placeEvery)
	if n := pt.f.statuses; n != 1 {
		t.Fatalf("%d status rounds for one round with a refused move", n)
	}
}
