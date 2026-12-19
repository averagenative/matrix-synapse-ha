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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

type execRec struct {
	at        time.Time
	container string
	who       string // "test" or "monitor"
	what      string // the command's first word
}

var harnessExecs struct {
	mu   sync.Mutex
	recs []execRec
}

// noteExec records an exec the test or the monitor is about to make.
func noteExec(container, who string, cmd []string) {
	what := "?"
	if len(cmd) > 0 {
		what = filepath.Base(cmd[0])
	}
	harnessExecs.mu.Lock()
	harnessExecs.recs = append(harnessExecs.recs, execRec{time.Now(), container, who, what})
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

// countingStreamer notes every exec session the monitor's psql opens.
type countingStreamer struct {
	engine.Streamer
	container string
}

func (s countingStreamer) ExecStream(ctx context.Context, id string, opts engine.ExecOptions) (engine.StreamSession, error) {
	noteExec(s.container, "monitor", opts.Cmd)
	return s.Streamer.ExecStream(ctx, id, opts)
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
// test's and the monitor's, and the rest, which are the agents' (a `synha`
// command the test runs in an agent container asks the agent, which answers
// from its own state). One line for the other containers.
func (c *autoCluster) reportExecs(scenario string, from, to time.Time) {
	evs, err := engineExecs(c.e, from, to)
	if err != nil {
		c.reportf("%s: execs: no engine events: %v", scenario, err)
		return
	}
	recs := harnessExecsBetween(from, to)
	pgNames := map[string]bool{}
	for _, n := range []*node{c.a, c.b} {
		ct := n.container(svcPostgres)
		pgNames[ct] = true
		ans, stopped := c.e.mon.pgStates(n, from, to)
		var eng, test, mon [3]int
		testCmds := map[string]int{}
		for _, ev := range evs {
			if ev.container == ct {
				eng[pgStateAt(ev.at, ans, stopped)]++
			}
		}
		for _, r := range recs {
			if r.container != ct {
				continue
			}
			st := pgStateAt(r.at, ans, stopped)
			if r.who == "monitor" {
				mon[st]++
			} else {
				test[st]++
				testCmds[r.what]++
			}
		}
		up, st := spanOf(ans), spanOf(stopped)
		down := max(to.Sub(from)-up-st, 0)
		others := func(i int) int { return eng[i] - test[i] - mon[i] }
		c.reportf("%s: execs into %s: Postgres up %v: %d (test %d, monitor %d, agents %d: %s); down in a running container %v: %d (test %d, monitor %d, agents %d: %s); container stopped %v: %d; the test's: %s",
			scenario, ct,
			up.Round(time.Second), eng[pgUp], test[pgUp], mon[pgUp], others(pgUp), oneEvery(others(pgUp), up),
			down.Round(time.Second), eng[pgDown], test[pgDown], mon[pgDown], others(pgDown), oneEvery(others(pgDown), down),
			st.Round(time.Second), eng[pgStopped], topCounts(testCmds, 5))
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
