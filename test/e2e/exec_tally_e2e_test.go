//go:build e2e

package e2e

// The execs into the suite's containers, by who made them. On Podman every
// exec leaves a helper process behind for about five minutes, so how often
// the agents exec into Postgres matters on a real host. The engine's exec
// events count every exec but do not say who made it; the test notes its own
// and the invariant monitor's here, and what is left is the agents'.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

type execRec struct {
	at        time.Time
	container string
	who       string // "test" or "monitor"
	what      string // the command's first word
	// open, for a session the monitor opened, is true until the session
	// ends (its output ends or it is closed); nil for a one-shot exec.
	open *atomic.Bool
}

// conmonLinger is how long Podman keeps the two conmon helpers of an exec
// made through its API after the exec ends (the exit command's delay).
const conmonLinger = 5 * time.Minute

var harnessExecs struct {
	mu    sync.Mutex
	recs  []execRec
	synha []synhaCall
}

// synhaCall is a `synha` command the test ran through the shipped wrapper
// (an exec into the agent container), from its start to its end. Execs into
// the node's Postgres while one runs are counted as the command's, though
// the daemon may make one at the same time.
type synhaCall struct {
	agent    string // the agent container
	from, to time.Time
}

// noteSynha records a `synha` command the test ran in agentContainer.
func noteSynha(agentContainer string, from, to time.Time) {
	harnessExecs.mu.Lock()
	harnessExecs.synha = append(harnessExecs.synha, synhaCall{agentContainer, from, to})
	harnessExecs.mu.Unlock()
}

// synhaRunning reports whether a `synha` command ran in agentContainer at.
func synhaRunning(agentContainer string, at time.Time) bool {
	harnessExecs.mu.Lock()
	defer harnessExecs.mu.Unlock()
	return slices.ContainsFunc(harnessExecs.synha, func(c synhaCall) bool {
		return c.agent == agentContainer && !at.Before(c.from) && !at.After(c.to)
	})
}

// noteExec records an exec the test or the monitor is about to make.
func noteExec(container, who string, cmd []string) {
	noteExecAt(time.Now(), container, who, cmd)
}

// noteExecAt records an exec made at (asked for at; the engine's event
// follows).
func noteExecAt(at time.Time, container, who string, cmd []string) {
	what := "?"
	if len(cmd) > 0 {
		what = filepath.Base(cmd[0])
	}
	harnessExecs.mu.Lock()
	harnessExecs.recs = append(harnessExecs.recs, execRec{at, container, who, what, nil})
	harnessExecs.mu.Unlock()
}

func harnessExecsBetween(from, to time.Time) []execRec {
	harnessExecs.mu.Lock()
	defer harnessExecs.mu.Unlock()
	var out []execRec
	for _, r := range harnessExecs.recs {
		if !r.at.Before(from) && !r.at.After(to) {
			out = append(out, r)
		}
	}
	return out
}

// execTarget is the container (or compose service) and the command of the
// arguments after "exec" in `podman exec` or `compose exec`: the options
// come first, and the ones listed take a value.
func execTarget(args []string) (string, []string) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if !strings.HasPrefix(a, "-") {
			return a, args[i+1:]
		}
		switch a {
		case "-u", "--user", "-e", "--env", "-w", "--workdir", "--env-file", "--detach-keys", "--index":
			i++
		}
	}
	return "", nil
}

// countingStreamer notes every exec session the monitor's psql opens that
// the engine started. One it refused has no exec event: into a paused
// container (FrozenWholeNode, FrozenStaleLock) the monitor's attempts failed
// at the create, and counting them made the agents' share negative (-18 and
// -20 in d43-deg7). The note keeps the time the session was asked for, which
// is before the engine's event, as the test's own notes are.
type countingStreamer struct {
	engine.Streamer
	container string
}

func (s countingStreamer) ExecStream(ctx context.Context, id string, opts engine.ExecOptions) (engine.StreamSession, error) {
	at := time.Now()
	sess, err := s.Streamer.ExecStream(ctx, id, opts)
	if err != nil {
		return sess, err
	}
	open := &atomic.Bool{}
	open.Store(true)
	what := "?"
	if len(opts.Cmd) > 0 {
		what = filepath.Base(opts.Cmd[0])
	}
	harnessExecs.mu.Lock()
	harnessExecs.recs = append(harnessExecs.recs, execRec{at, s.container, "monitor", what, open})
	harnessExecs.mu.Unlock()
	return countedSession{sess, open}, nil
}

// countedSession marks its record ended when its output ends or it is
// closed: from then on its exec has two conmon helpers instead of one.
type countedSession struct {
	engine.StreamSession
	open *atomic.Bool
}

func (s countedSession) Stdout() io.Reader { return endReader{s.StreamSession.Stdout(), s.open} }

func (s countedSession) Close() error {
	s.open.Store(false)
	return s.StreamSession.Close()
}

type endReader struct {
	r    io.Reader
	open *atomic.Bool
}

func (e endReader) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err != nil {
		e.open.Store(false)
	}
	return n, err
}

// monitorHelpers is how many of the conmon exec helpers alive at now and at
// most maxAge whole seconds old the invariant monitor's psql sessions made:
// two for each that ended (for conmonLinger after it), one for each still
// open. Only the monitor's are known by session; the test's own execs go
// through the CLI and the agents' are what the watch is for. A session is
// noted just before the engine creates it, so at the edge of the window a
// helper can count while its note does not, by less than a second.
func monitorHelpers(now time.Time, maxAge int) int {
	harnessExecs.mu.Lock()
	defer harnessExecs.mu.Unlock()
	n := 0
	for _, r := range harnessExecs.recs {
		if r.who != "monitor" {
			continue
		}
		age := now.Sub(r.at)
		if age < 0 || int(age/time.Second) > maxAge {
			continue
		}
		switch {
		case r.open != nil && r.open.Load():
			n++
		case age < conmonLinger:
			n += 2
		}
	}
	return n
}

type execEvent struct {
	at        time.Time
	container string
}

// engineExecs reads the exec events of every engine of the suite between
// from and to (Podman's "exec", Docker's "exec_start").
func engineExecs(e *env, from, to time.Time) ([]execEvent, error) {
	var out []execEvent
	seen := map[string]bool{}
	for _, h := range e.engines {
		if seen[h.cli] {
			continue
		}
		seen[h.cli] = true
		event, format := "exec", "json"
		if strings.Contains(h.cli, "docker") {
			event, format = "exec_start", "{{json .}}"
		}
		ctx, cancel := ctxFor(time.Minute)
		res, err := run(ctx, os.Environ(), h.cli, "events", "--since", from.Add(-time.Second).Format(time.RFC3339),
			"--until", to.Add(time.Second).Format(time.RFC3339), "--filter", "event="+event, "--format", format)
		cancel()
		if err != nil {
			return out, fmt.Errorf("%s events: %w", h.cli, err)
		}
		if res.code != 0 {
			return out, fmt.Errorf("%s events: exit %d: %s", h.cli, res.code, strings.TrimSpace(res.stderr))
		}
		for _, l := range strings.Split(res.stdout, "\n") {
			var raw struct {
				Name     string `json:"Name"`
				TimeNano int64  `json:"timeNano"`
				Actor    struct {
					Attributes map[string]string `json:"Attributes"`
				} `json:"Actor"`
			}
			if strings.TrimSpace(l) == "" || json.Unmarshal([]byte(l), &raw) != nil {
				continue
			}
			name := raw.Name
			if name == "" {
				name = raw.Actor.Attributes["name"]
			}
			at := time.Unix(0, raw.TimeNano)
			if at.Before(from) || at.After(to) {
				continue
			}
			out = append(out, execEvent{at, name})
		}
	}
	return out, nil
}

// Postgres's state at an exec, as the monitor saw it.
const (
	pgUp      = iota // it answered the monitor's query
	pgDown           // its container ran, but it did not answer
	pgStopped        // its container was stopped
)

func pgStateAt(at time.Time, answering, stopped []interval) int {
	in := func(ivs []interval) bool {
		return slices.ContainsFunc(ivs, func(iv interval) bool { return !at.Before(iv.from) && !at.After(iv.to) })
	}
	switch {
	case in(answering):
		return pgUp
	case in(stopped):
		return pgStopped
	}
	return pgDown
}

func spanOf(ivs []interval) time.Duration {
	var d time.Duration
	for _, iv := range ivs {
		d += iv.to.Sub(iv.from)
	}
	return d
}

// oneEvery is a rate: n execs in d.
func oneEvery(n int, d time.Duration) string {
	if n <= 0 || d <= 0 {
		return "none"
	}
	return "one every " + (d / time.Duration(n)).Round(100*time.Millisecond).String()
}

// topCounts is the most frequent keys, at most k, as "key x n".
func topCounts(m map[string]int, k int) string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b string) int {
		if m[a] != m[b] {
			return m[b] - m[a]
		}
		return strings.Compare(a, b)
	})
	var parts []string
	for i, key := range keys {
		if i == k {
			parts = append(parts, fmt.Sprintf("%d more", len(keys)-k))
			break
		}
		parts = append(parts, fmt.Sprintf("%s x %d", key, m[key]))
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ", ")
}

// reportExecs reports the execs into each data node's Postgres container
// between from and to, split by Postgres's state: the engine's count, the
// test's and the monitor's, and the rest, the agents'. Those are split again
// into the daemon's and those made while a `synha` command of the test ran
// on that node (`auto check` opens its own psql and disk sessions; `status`
// asks the daemon, which answers from its state). One line for the other
// containers, where the test's count includes its `synha` commands.
func (c *autoCluster) reportExecs(scenario string, from, to time.Time) {
	evs, err := engineExecs(c.e, from, to)
	if err != nil {
		c.reportf("%s: execs: no engine events: %v", scenario, err)
		return
	}
	recs := harnessExecsBetween(from, to)
	pgNames := map[string]bool{}
	for _, n := range []*node{c.a, c.b} {
		ct, agent := n.container(svcPostgres), n.container(svcAgent)
		pgNames[ct] = true
		ans, stopped := c.e.mon.pgStates(n, from, to)
		// By Postgres's state, and by whether a `synha` command ran (1).
		var eng, test, mon [3][2]int
		in := func(at time.Time) int {
			if synhaRunning(agent, at) {
				return 1
			}
			return 0
		}
		testCmds := map[string]int{}
		for _, ev := range evs {
			if ev.container == ct {
				eng[pgStateAt(ev.at, ans, stopped)][in(ev.at)]++
			}
		}
		for _, r := range recs {
			if r.container != ct {
				continue
			}
			st, i := pgStateAt(r.at, ans, stopped), in(r.at)
			if r.who == "monitor" {
				mon[st][i]++
			} else {
				test[st][i]++
				testCmds[r.what]++
			}
		}
		up, st := spanOf(ans), spanOf(stopped)
		down := max(to.Sub(from)-up-st, 0)
		sum := func(a [2]int) int { return a[0] + a[1] }
		agents := func(s int, d time.Duration) string {
			daemon := eng[s][0] - test[s][0] - mon[s][0]
			cli := eng[s][1] - test[s][1] - mon[s][1]
			if daemon < 0 || cli < 0 {
				// The engine's events hold fewer execs than the harness made
				// (Podman 4.9 on the CI runners records none of them: "test 3,
				// agents -3"): the agents' share cannot be told, and a
				// negative count is not one.
				return "agents not known: the engine's events hold fewer execs than the harness made"
			}
			return fmt.Sprintf("agents %d: the daemon %d (%s), during the test's synha commands %d", daemon+cli, daemon, oneEvery(daemon, d), cli)
		}
		c.reportf("%s: execs into %s: Postgres up %v: %d (test %d, monitor %d, %s); down in a running container %v: %d (test %d, monitor %d, %s); container stopped %v: %d; the test's: %s",
			scenario, ct,
			up.Round(time.Second), sum(eng[pgUp]), sum(test[pgUp]), sum(mon[pgUp]), agents(pgUp, up),
			down.Round(time.Second), sum(eng[pgDown]), sum(test[pgDown]), sum(mon[pgDown]), agents(pgDown, down),
			st.Round(time.Second), sum(eng[pgStopped]), topCounts(testCmds, 5))
	}
	// The other containers: the engine's count and the test's.
	engOther, testOther := map[string]int{}, map[string]int{}
	for _, ev := range evs {
		if !pgNames[ev.container] {
			engOther[ev.container]++
		}
	}
	for _, r := range recs {
		if !pgNames[r.container] && r.who == "test" {
			testOther[r.container]++
		}
	}
	names := make([]string, 0, len(engOther))
	for name := range engOther {
		names = append(names, name)
	}
	slices.Sort(names)
	var parts []string
	for _, name := range names {
		parts = append(parts, fmt.Sprintf("%s %d (test %d)", name, engOther[name], testOther[name]))
	}
	if len(parts) == 0 {
		parts = []string{"none"}
	}
	c.reportf("%s: execs into the other containers in %v: %s", scenario, to.Sub(from).Round(time.Second), strings.Join(parts, "; "))
}
