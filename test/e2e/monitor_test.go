//go:build e2e

package e2e

// The single-writer invariant monitor (task 12.4).
//
// For the whole run it follows the engine's container events, which give
// the exact start and die times of each node's Synapse container, and it
// polls each node's Postgres with pg_is_in_recovery() through the engine
// every 200 ms. From these it builds, per node, the intervals during which
// Synapse was running and during which Postgres was a writable primary. Two
// nodes' Synapse intervals, or two nodes' writable intervals, must never
// overlap, except inside a window the test declared expected (an
// operator-forced promotion during a partition).
//
// Writable intervals are widened to be safe: one starts when the first poll
// that saw a writable primary began, and ends when the first later poll
// that did not see one finished. Polling cannot see a writable period
// shorter than the poll interval, so the monitor complements, and does not
// replace, the ordering the agents' own tests check.
//
// The Synapse container runs synha's start gate (design D33,
// deploy/compose/synapse-start.sh), which exits with status 77 before Synapse
// runs when synha did not authorise the start. Such a container never ran
// Synapse: an interval from its start to a die with that status, shorter
// than gateRefusalMax, is recorded as a refused start, not as Synapse
// running. So is a short one that ended otherwise (the agent stopped or
// killed the container while the gate was still deciding) when the
// container's log for it lacks the gate's "start authorised" line, which
// the gate writes before it hands over to Synapse. Anything else counts as
// Synapse running.
//
// In automatic mode the same monitor follows the two data nodes; the
// witness's containers only appear on the timeline. The automatic suite
// declares no expected windows, so any overlap above pgResolution fails.
// There Postgres can be down inside a running container (Patroni waiting,
// cloning or rewinding). psql cannot connect then, and the session retries
// with a backoff of up to 5 s, so a Postgres that comes up writable after
// such a period is seen up to that late. A replica that Patroni promotes
// keeps its session and is seen within a sample. Each retry is one API exec,
// which on Podman leaves two helper processes for five minutes: about 0.4
// per second for every node whose Postgres is down that way, which the
// watchdog's limit leaves room for.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
	"github.com/averagenative/matrix-synapse-ha/internal/postgres"
)

// pgPollEvery is how often each Postgres is sampled. A sample costs one
// query on an open psql session, so it can be frequent.
const pgPollEvery = 50 * time.Millisecond

// pgResolution is what sampling can tell apart. A node's writable interval
// is stamped from before the first sample that saw it writable to after the
// first that did not, so two nodes handing over within a sample of each
// other can appear to overlap. Overlaps shorter than this are reported, not
// failed; the order of a handover is proven by the agent's simulation tests
// and, where Postgres is stopped, by the engine's own event times.
const pgResolution = 2 * pgPollEvery

const (
	// gateRefused is the start gate's exit status when it refuses a start,
	// and gateRefusalMax the longest a refused container can have run.
	gateRefused    = 77
	gateRefusalMax = 10 * time.Second
)

type interval struct {
	from, to time.Time
	open     bool
}

type track struct {
	cur  *interval
	done []interval
}

func (tr *track) begin(at time.Time) {
	if tr.cur == nil {
		tr.cur = &interval{from: at, open: true}
	}
}

func (tr *track) end(at time.Time) {
	if tr.cur != nil {
		iv := *tr.cur
		iv.to, iv.open = at, false
		tr.done = append(tr.done, iv)
		tr.cur = nil
	}
}

// endExact ends the interval at a time known exactly (an engine event),
// moving an end already recorded from a later sample back to it.
func (tr *track) endExact(at time.Time) {
	if tr.cur != nil {
		tr.end(at)
		return
	}
	if n := len(tr.done); n > 0 && at.After(tr.done[n-1].from) && at.Before(tr.done[n-1].to) {
		tr.done[n-1].to = at
	}
}

// all returns the intervals, an open one ending at now.
func (tr *track) all(now time.Time) []interval {
	out := slices.Clone(tr.done)
	if tr.cur != nil {
		iv := *tr.cur
		iv.to = now
		out = append(out, iv)
	}
	return out
}

type mEntry struct {
	at   time.Time
	what string
}

type window struct {
	from, to time.Time
	open     bool
	why      string
}

type monitor struct {
	e     *env
	start time.Time

	mu       sync.Mutex
	timeline []mEntry
	synapse  map[string]*track // by node name
	writable map[string]*track
	// notBefore holds, for every writable interval of a node in order, the
	// start of the last sample before it that saw that node's Postgres not
	// writable for certain (a query that answered, or a container the
	// engine reported stopped): the database became writable after that.
	notBefore map[string][]time.Time
	pgRunning map[string]bool
	// answering holds the intervals in which a node's Postgres answered
	// the monitor's query (primary or replica), and pgStopped those in
	// which its container was stopped (from a die event to a start):
	// reportExecs tells an agent's execs while Postgres is up from those
	// while it is down.
	answering map[string]*track
	pgStopped map[string]*track
	starts    map[string][]time.Time // container name -> start events
	dies      map[string][]time.Time // container name -> die events
	refused   map[string][]time.Time // container name -> starts the gate refused
	expected  []*window
	reported  map[string]bool
	blind     []string

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func newMonitor(e *env) *monitor {
	m := &monitor{
		e: e, start: time.Now(),
		synapse: map[string]*track{}, writable: map[string]*track{}, notBefore: map[string][]time.Time{},
		pgRunning: map[string]bool{}, starts: map[string][]time.Time{}, dies: map[string][]time.Time{}, reported: map[string]bool{},
		refused: map[string][]time.Time{}, answering: map[string]*track{}, pgStopped: map[string]*track{},
	}
	for _, n := range e.dataNodes() {
		m.synapse[n.name] = &track{}
		m.writable[n.name] = &track{}
		m.answering[n.name] = &track{}
		m.pgStopped[n.name] = &track{}
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	seen := map[*engineHandle]bool{}
	for _, n := range e.nodes() {
		if !seen[n.h] {
			seen[n.h] = true
			events, errs := n.h.eng.Events(ctx)
			m.wg.Add(1)
			go m.follow(ctx, events, errs)
		}
	}
	for _, n := range e.dataNodes() {
		m.wg.Add(1)
		go m.poll(ctx, n)
	}
	return m
}

func (m *monitor) stop() {
	m.cancel()
	m.wg.Wait()
}

func (m *monitor) addLocked(at time.Time, format string, args ...any) {
	m.timeline = append(m.timeline, mEntry{at: at, what: fmt.Sprintf(format, args...)})
}

// note puts a test step on the timeline.
func (m *monitor) note(format string, args ...any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.addLocked(time.Now(), "--- "+format, args...)
}

func (m *monitor) nodeOf(container string) (*node, string) {
	for _, n := range m.e.nodes() {
		for svc := range containerSuffix {
			if n.container(svc) == container {
				return n, svc
			}
		}
	}
	return nil, ""
}

func (m *monitor) follow(ctx context.Context, events <-chan engine.Event, errs <-chan error) {
	defer m.wg.Done()
	for ev := range events {
		n, svc := m.nodeOf(ev.Name)
		if n == nil || (ev.Action != "start" && ev.Action != "die") {
			continue
		}
		m.mu.Lock()
		short := false
		var from time.Time
		if tr := m.synapse[n.name]; n.data && svc == svcSynapse && ev.Action == "die" && tr.cur != nil &&
			ev.Time.Sub(tr.cur.from) < gateRefusalMax {
			short, from = true, tr.cur.from
		}
		refused := short && ev.ExitCode == gateRefused
		if short && !refused {
			// Stopped while the gate decided? Only the log can tell.
			m.mu.Unlock()
			refused = !m.gateAuthorised(n, from, ev.Time)
			m.mu.Lock()
		}
		if tr := m.synapse[n.name]; refused && tr.cur != nil && tr.cur.from.Equal(from) {
			// synha's start gate refused the start: Synapse never ran.
			tr.cur = nil
			if st := m.starts[ev.Name]; len(st) > 0 && st[len(st)-1].Equal(from) {
				m.starts[ev.Name] = st[:len(st)-1]
			}
			m.refused[ev.Name] = append(m.refused[ev.Name], from)
			m.addLocked(ev.Time, "%s %s start refused by synha's start gate (exit %d, %v after the start)", n.id, svc,
				ev.ExitCode, ev.Time.Sub(from).Round(time.Millisecond))
			m.mu.Unlock()
			continue
		}
		m.addLocked(ev.Time, "%s %s %s", n.id, svc, ev.Action)
		switch {
		case !n.data:
		case svc == svcSynapse && ev.Action == "start":
			m.synapse[n.name].begin(ev.Time)
		case svc == svcSynapse:
			m.synapse[n.name].end(ev.Time)
		case svc == svcPostgres:
			m.pgRunning[n.name] = ev.Action == "start"
			if ev.Action == "die" {
				// A stopped Postgres is not writable, as of the event.
				m.writable[n.name].endExact(ev.Time)
				m.answering[n.name].endExact(ev.Time)
				m.pgStopped[n.name].begin(ev.Time)
			} else {
				m.pgStopped[n.name].end(ev.Time)
			}
		}
		if ev.Action == "start" {
			m.starts[ev.Name] = append(m.starts[ev.Name], ev.Time)
		} else {
			m.dies[ev.Name] = append(m.dies[ev.Name], ev.Time)
		}
		m.mu.Unlock()
	}
	if ctx.Err() == nil {
		err := <-errs
		m.mu.Lock()
		m.blind = append(m.blind, fmt.Sprintf("engine event stream ended at %s: %v", time.Now().Format(time.RFC3339Nano), err))
		m.mu.Unlock()
	}
}

// poll samples a node's Postgres.
func (m *monitor) poll(ctx context.Context, n *node) {
	defer m.wg.Done()
	t := time.NewTicker(pgPollEvery)
	defer t.Stop()
	var id string
	// One persistent psql per Postgres container start, not one exec per
	// sample: each API exec leaves helper processes behind on Podman.
	var sess *postgres.Session
	defer func() {
		if sess != nil {
			sess.Close()
		}
	}()
	writable, answering := false, false
	var lastNot time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		m.mu.Lock()
		running, known := m.pgRunning[n.name]
		m.mu.Unlock()
		began := time.Now()
		w, answered := false, false
		certain := known && !running
		if !known || running {
			if id == "" {
				fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
				ct, err := n.h.eng.Find(fctx, engine.Ref{Name: n.container(svcPostgres)})
				cancel()
				if err == nil {
					id = ct.ID
				}
			}
			if id != "" {
				if sess == nil {
					st, ok := any(n.h.eng).(engine.Streamer)
					if !ok {
						panic("e2e monitor: the engine cannot stream exec")
					}
					sess = postgres.NewSession(countingStreamer{st, n.container(svcPostgres)}, "synapse", "postgres")
					// The monitor keeps the short ceiling it was designed
					// with (the agent's default is 30 s): a Postgres that
					// comes up writable is seen at most 5 s late.
					sess.SetBackoffMax(5 * time.Second)
				}
				ectx, cancel := context.WithTimeout(ctx, 5*time.Second)
				out, err := sess.Query(ectx, id, "SELECT pg_is_in_recovery(), current_setting('default_transaction_read_only')")
				cancel()
				if ctx.Err() != nil {
					return
				}
				if err == nil {
					// Writable as the agent defines it: a primary that is
					// not held read-only.
					f := strings.FieldsFunc(strings.TrimSpace(out), func(r rune) bool { return r == '\x1f' || r == '|' })
					w = len(f) == 2 && f[0] == "f" && f[1] == "off"
					certain, answered = true, true
				} else {
					// The container may have been recreated; look it up again.
					id = ""
				}
			}
		}
		ended := time.Now()
		if answered != answering {
			answering = answered
			m.mu.Lock()
			if answered {
				m.answering[n.name].begin(began)
			} else {
				m.answering[n.name].end(ended)
			}
			m.mu.Unlock()
		}
		if !w && certain {
			lastNot = began
		}
		if w == writable {
			continue
		}
		writable = w
		m.mu.Lock()
		if w {
			m.writable[n.name].begin(began)
			m.notBefore[n.name] = append(m.notBefore[n.name], lastNot)
			m.addLocked(began, "%s postgres writable", n.id)
		} else {
			m.writable[n.name].end(ended)
			m.addLocked(ended, "%s postgres not writable", n.id)
		}
		m.mu.Unlock()
	}
}

// expect declares that overlaps beginning from now are expected until the
// returned function is called.
func (m *monitor) expect(why string) func() {
	m.mu.Lock()
	w := &window{from: time.Now(), open: true, why: why}
	m.expected = append(m.expected, w)
	m.addLocked(w.from, "=== expected dual-writer window begins: %s", why)
	m.mu.Unlock()
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		w.to, w.open = time.Now(), false
		m.addLocked(w.to, "=== expected dual-writer window ends: %s", why)
	}
}

type overlap struct {
	kind     string
	from, to time.Time
}

func overlaps(kind string, a, b []interval) []overlap {
	var out []overlap
	for _, x := range a {
		for _, y := range b {
			from := x.from
			if y.from.After(from) {
				from = y.from
			}
			to := x.to
			if y.to.Before(to) {
				to = y.to
			}
			if from.Before(to) {
				out = append(out, overlap{kind: kind, from: from, to: to})
			}
		}
	}
	return out
}

// check fails the test if the invariant was broken outside an expected
// window, and logs expected overlaps. It returns the expected overlaps.
func (m *monitor) check(t *testing.T, label string) []overlap {
	t.Helper()
	now := time.Now()
	m.mu.Lock()
	a, b := m.e.a.name, m.e.b.name
	all := overlaps("Synapse running on both nodes", m.synapse[a].all(now), m.synapse[b].all(now))
	all = append(all, overlaps("Postgres writable on both nodes", m.writable[a].all(now), m.writable[b].all(now))...)
	blind := slices.Clone(m.blind)
	var expected, bad, fine []overlap
	for _, o := range all {
		if strings.HasPrefix(o.kind, "Postgres") && o.to.Sub(o.from) < pgResolution {
			fine = append(fine, o)
			continue
		}
		ok := false
		for _, w := range m.expected {
			if !o.from.Before(w.from) && (w.open || !o.to.After(w.to)) {
				ok = true
			}
		}
		if ok {
			expected = append(expected, o)
		} else {
			bad = append(bad, o)
		}
	}
	m.mu.Unlock()

	for _, o := range expected {
		key := o.kind + o.from.String()
		m.mu.Lock()
		first := !m.reported[key]
		m.reported[key] = true
		m.mu.Unlock()
		if first {
			t.Logf("invariant (%s): expected, operator-forced overlap: %s from %s for %v",
				label, o.kind, m.rel(o.from), o.to.Sub(o.from).Round(time.Millisecond))
		}
	}
	for _, o := range fine {
		key := o.kind + o.from.String()
		m.mu.Lock()
		first := !m.reported[key]
		m.reported[key] = true
		m.mu.Unlock()
		if first {
			t.Logf("invariant (%s): %s for %v at %s is below the probe's resolution of %v; not counted",
				label, o.kind, o.to.Sub(o.from).Round(time.Millisecond), m.rel(o.from), pgResolution)
		}
	}
	for _, s := range blind {
		t.Errorf("invariant monitor (%s): %s", label, s)
	}
	for _, o := range bad {
		t.Errorf("INVARIANT BROKEN (%s): %s from %s to %s (%v)", label, o.kind, m.rel(o.from), m.rel(o.to),
			o.to.Sub(o.from).Round(time.Millisecond))
	}
	if len(bad) > 0 || len(blind) > 0 {
		t.Logf("invariant timeline:\n%s", m.render())
	}
	return expected
}

// startsSince returns the start events of a container since t.
func (m *monitor) startsSince(container string, since time.Time) []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []time.Time
	for _, at := range m.starts[container] {
		if !at.Before(since) {
			out = append(out, at)
		}
	}
	return out
}

// gateAuthorised reports whether n's Synapse container's log shows the start
// gate authorising a start between from and to (with a second of slack each
// way, which can only make a refused start count as Synapse running). When
// the log cannot be read, it counts as authorised.
func (m *monitor) gateAuthorised(n *node, from, to time.Time) bool {
	ctx, cancel := ctxFor(10 * time.Second)
	defer cancel()
	r, err := n.cli(ctx, "logs", "--since", from.Add(-time.Second).Format(time.RFC3339Nano), "--until",
		to.Add(time.Second).Format(time.RFC3339Nano), n.container(svcSynapse))
	if err != nil || r.code != 0 {
		return true
	}
	return strings.Contains(r.stdout+r.stderr, "synha-start: start authorised")
}

// refusedSince returns the starts of n's Synapse container since t that the
// start gate refused.
func (m *monitor) refusedSince(n *node, since time.Time) []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []time.Time
	for _, at := range m.refused[n.container(svcSynapse)] {
		if !at.Before(since) {
			out = append(out, at)
		}
	}
	return out
}

// diesSince returns the die events of a container since t.
func (m *monitor) diesSince(container string, since time.Time) []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []time.Time
	for _, at := range m.dies[container] {
		if !at.Before(since) {
			out = append(out, at)
		}
	}
	return out
}

// lastSynapseEnd returns when the node's Synapse last stopped, if it is
// not running now.
func (m *monitor) synapseStoppedAt(n *node) (time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.synapse[n.name]
	if tr.cur != nil || len(tr.done) == 0 {
		return time.Time{}, false
	}
	return tr.done[len(tr.done)-1].to, true
}

// synapseRunning reports whether the monitor saw the node's Synapse start
// and not die.
func (m *monitor) synapseRunning(n *node) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.synapse[n.name].cur != nil
}

// synapseStartsSince returns when the node's Synapse started since t, from
// the engine's events.
func (m *monitor) synapseStartsSince(n *node, since time.Time) []time.Time {
	return m.startsSince(n.container(svcSynapse), since)
}

// synapseStopsSince returns when the node's Synapse stopped since t.
func (m *monitor) synapseStopsSince(n *node, since time.Time) []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []time.Time
	for _, iv := range m.synapse[n.name].done {
		if !iv.to.Before(since) {
			out = append(out, iv.to)
		}
	}
	return out
}

// writableSince returns when the node's Postgres was seen to become
// writable, and to stop being writable, since t. The times are the widened
// interval bounds described at the top of this file.
func (m *monitor) writableSince(n *node, since time.Time) (began, ended []time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.writable[n.name]
	ivs := slices.Clone(tr.done)
	if tr.cur != nil {
		ivs = append(ivs, interval{from: tr.cur.from, open: true})
	}
	for _, iv := range ivs {
		if !iv.from.Before(since) {
			began = append(began, iv.from)
		}
		if !iv.open && !iv.to.Before(since) {
			ended = append(ended, iv.to)
		}
	}
	return began, ended
}

// writableBegan is the start of a writable interval, as writableSince has
// it, and the start of the last sample before it that saw the database not
// writable for certain: it became writable after notBefore.
type writableBegan struct {
	from, notBefore time.Time
}

// writableBeganSince returns the writable intervals that began since t.
func (m *monitor) writableBeganSince(n *node, since time.Time) []writableBegan {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.writable[n.name]
	ivs := slices.Clone(tr.done)
	if tr.cur != nil {
		ivs = append(ivs, *tr.cur)
	}
	var out []writableBegan
	nb := m.notBefore[n.name]
	for i, iv := range ivs {
		if iv.from.Before(since) || i >= len(nb) {
			continue
		}
		out = append(out, writableBegan{from: iv.from, notBefore: nb[i]})
	}
	return out
}

// pgStates returns, for the node's Postgres between from and to, the
// intervals in which it answered the monitor and those in which its
// container was stopped, clipped to the window.
func (m *monitor) pgStates(n *node, from, to time.Time) (answering, stopped []interval) {
	m.mu.Lock()
	defer m.mu.Unlock()
	clip := func(tr *track) []interval {
		if tr == nil {
			return nil
		}
		var out []interval
		for _, iv := range tr.all(to) {
			if iv.from.Before(from) {
				iv.from = from
			}
			if iv.to.After(to) {
				iv.to = to
			}
			if iv.from.Before(iv.to) {
				out = append(out, iv)
			}
		}
		return out
	}
	return clip(m.answering[n.name]), clip(m.pgStopped[n.name])
}

// writableEndedAt returns when the node's Postgres last stopped being
// writable, if it is not writable now.
func (m *monitor) writableEndedAt(n *node) (time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tr := m.writable[n.name]
	if tr.cur != nil || len(tr.done) == 0 {
		return time.Time{}, false
	}
	return tr.done[len(tr.done)-1].to, true
}

func (m *monitor) rel(t time.Time) string {
	return fmt.Sprintf("+%.3fs", t.Sub(m.start).Seconds())
}

func (m *monitor) render() string {
	m.mu.Lock()
	tl := slices.Clone(m.timeline)
	m.mu.Unlock()
	slices.SortStableFunc(tl, func(x, y mEntry) int { return x.at.Compare(y.at) })
	var b strings.Builder
	fmt.Fprintf(&b, "monitor started %s\n", m.start.Format(time.RFC3339Nano))
	for _, en := range tl {
		fmt.Fprintf(&b, "%10s  %s\n", m.rel(en.at), en.what)
	}
	return b.String()
}
