//go:build integration

package postgres

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// conmonCount counts conmon processes on the host. Podman leaves two alive
// for 300 seconds after every API exec, which is what the persistent psql
// session exists to avoid. It returns -1 when pgrep is unavailable.
func conmonCount() int {
	out, _ := exec.Command("pgrep", "-xc", "conmon").Output() // exit 1 means zero matches
	n, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		return -1
	}
	return n
}

// TestIntegrationSessionManyQueries runs hundreds of queries through the
// persistent psql session and checks results, error handling, timeouts,
// recovery from a Postgres restart, and (on Podman) that the number of
// conmon processes does not grow with the query count.
func TestIntegrationSessionManyQueries(t *testing.T) {
	p := newPair(t)
	n := p.a
	if _, ok := any(p.h.eng).(engine.Streamer); !ok {
		t.Fatal("engine client does not implement engine.Streamer")
	}
	podman := p.h.eng.Info().Kind == engine.KindPodman
	ctx := p.ctx

	q := func(sql string) (string, error) {
		qctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		return n.mgr.queryDB(qctx, "postgres", sql)
	}
	mustQ := func(sql string) string {
		t.Helper()
		out, err := q(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return out
	}

	before := conmonCount()
	t.Logf("conmon before: %d", before)

	// 1. Many queries, each with a checkable result.
	const total = 300
	for i := range total {
		want := fmt.Sprintf("%d%s%s", i, fieldSep, "x")
		if got := mustQ(fmt.Sprintf("SELECT %d, 'x'", i)); got != want {
			t.Fatalf("query %d: got %q, want %q", i, got, want)
		}
		// Stop early rather than exhaust the host if the leak is back.
		if c := conmonCount(); before >= 0 && c-before > 150 {
			t.Fatalf("conmon grew from %d to %d after %d queries", before, c, i+1)
		}
	}
	afterMany := conmonCount()
	t.Logf("conmon after %d queries: %d", total, afterMany)
	if podman && before >= 0 && afterMany-before > 10 {
		t.Errorf("conmon grew from %d to %d over %d queries; it must stay roughly constant", before, afterMany, total)
	}

	// Shapes of output: no rows, several rows, multi-line value.
	if got := mustQ("SELECT 1 WHERE false"); got != "" {
		t.Errorf("empty result: got %q", got)
	}
	if got := mustQ("SELECT generate_series(1,3)"); got != "1\n2\n3" {
		t.Errorf("rows: got %q", got)
	}
	if got := mustQ("SELECT E'a\\nb'"); got != "a\nb" {
		t.Errorf("multi-line value: got %q", got)
	}
	if got := mustQ("SELECT 'no semicolon' -- trailing comment"); got != "no semicolon" {
		t.Errorf("trailing comment: got %q", got)
	}

	// 2. A failing query reports the error and leaves the session usable.
	_, err := q("SELECT * FROM synha_no_such_table")
	if err == nil || !strings.Contains(err.Error(), "synha_no_such_table") {
		t.Fatalf("failing query: err = %v, want one naming the table", err)
	}
	if got := mustQ("SELECT 'still alive'"); got != "still alive" {
		t.Errorf("after error: got %q", got)
	}

	// 3. A context timeout returns promptly and the next query works.
	tctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	start := time.Now()
	_, err = n.mgr.queryDB(tctx, "postgres", "SELECT pg_sleep(30)")
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("timeout: err = %v, want context deadline exceeded", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("timeout took %v to return", d)
	}
	if got := mustQ("SELECT 'after timeout'"); got != "after timeout" {
		t.Errorf("after timeout: got %q", got)
	}

	// 4. A Postgres restart is survived: queries may fail while it is down
	// but work again afterwards, on a new session.
	// Through the engine API, as the agent does: the CLI cannot restart a
	// container of a rootless Podman 4 service ("kill network process:
	// permission denied").
	if err := n.mgr.Stop(ctx); err != nil {
		t.Fatalf("stop postgres: %v", err)
	}
	if err := n.mgr.Start(ctx); err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	deadline := time.Now().Add(90 * time.Second)
	for {
		out, err := q("SELECT 'back'")
		if err == nil {
			if out != "back" {
				t.Fatalf("after restart: got %q", out)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queries still failing 90s after restart: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	for i := range 20 {
		if got := mustQ(fmt.Sprintf("SELECT %d", i)); got != strconv.Itoa(i) {
			t.Fatalf("post-restart query %d: got %q", i, got)
		}
	}

	// 5. Closing the manager ends the session; the manager still works.
	n.mgr.Close()
	if got := mustQ("SELECT 'reopened'"); got != "reopened" {
		t.Errorf("after Close: got %q", got)
	}
	n.mgr.Close()

	end := conmonCount()
	t.Logf("conmon at end: %d", end)
	if podman && before >= 0 && end-before > 20 {
		t.Errorf("conmon grew from %d to %d across the whole test", before, end)
	}
}
