package postgres

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// deadStreamer starts a psql that cannot connect: it exits at once, as psql
// does while Postgres is down inside a running container.
type deadStreamer struct {
	mu    sync.Mutex
	execs int
}

type deadSession struct{}

func (deadSession) Stdin() io.Writer  { return io.Discard }
func (deadSession) Stdout() io.Reader { return strings.NewReader("") }
func (deadSession) Stderr() io.Reader {
	return strings.NewReader("psql: error: connection to server on socket \"/var/run/postgresql/.s.PGSQL.5432\" failed: No such file or directory\n")
}
func (deadSession) Close() error { return nil }

func (d *deadStreamer) ExecStream(context.Context, string, engine.ExecOptions) (engine.StreamSession, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.execs++
	return deadSession{}, nil
}

func (d *deadStreamer) count() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.execs
}

// A session that cannot connect backs off exponentially to 30s, so a
// Postgres that is down does not cost an exec (and, on Podman, helper
// processes) every few seconds; ResetBackoff ends the wait.
func TestSessionBackoff(t *testing.T) {
	st := &deadStreamer{}
	s := NewSession(st, "synapse", "postgres")
	now := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	ctx := context.Background()
	query := func() {
		qctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if _, err := s.Query(qctx, "ct", "SELECT 1"); err == nil {
			t.Fatal("a query on a dead session succeeded")
		}
	}
	// Each attempt waits for the one before's backoff: 1, 2, 4, 8, 16, 30, 30 s.
	var gaps []time.Duration
	last := now
	for st.count() < 8 {
		before := st.count()
		query()
		if st.count() > before && st.count() > 1 {
			gaps = append(gaps, now.Sub(last))
		}
		if st.count() > before {
			last = now
		}
		now = now.Add(500 * time.Millisecond)
		if now.Sub(last) > 2*time.Minute {
			t.Fatal("no new attempt within two minutes")
		}
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, w := range want {
		if i >= len(gaps) || gaps[i] != w {
			t.Fatalf("gaps between attempts %v, want %v", gaps, want)
		}
	}
	// Within the backoff, a query does not exec.
	before := st.count()
	for i := 0; i < 20; i++ {
		query()
		now = now.Add(time.Second)
	}
	if got := st.count() - before; got > 1 {
		t.Fatalf("%d attempts in 20 s at the ceiling", got)
	}
	// The caller knows the server is back: the next query tries at once.
	s.ResetBackoff()
	before = st.count()
	query()
	if st.count() != before+1 {
		t.Fatal("ResetBackoff did not make the next query try at once")
	}
}

func TestSetBackoffMax(t *testing.T) {
	st := &deadStreamer{}
	s := NewSession(st, "synapse", "postgres")
	s.SetBackoffMax(5 * time.Second)
	now := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	for i := 0; i < 200; i++ {
		qctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, _ = s.Query(qctx, "ct", "SELECT 1")
		cancel()
		now = now.Add(500 * time.Millisecond)
	}
	// 100 s at a 5 s ceiling: about 20 attempts.
	if n := st.count(); n < 18 || n > 25 {
		t.Fatalf("%d attempts in 100 s with a 5 s ceiling", n)
	}
}

// Hold stops every query before it reaches the engine.
func TestManagerHold(t *testing.T) {
	f, m := newFake(t, true)
	execs := 0
	f.ExecFunc = func(string, engine.ExecOptions) (engine.Result, error) {
		execs++
		return engine.Result{Stdout: "t\n"}, nil
	}
	m.Hold("Patroni reports Postgres stopped")
	_, err := m.InRecovery(context.Background())
	var he *HeldError
	if !errors.As(err, &he) || errors.Is(err, ErrNotRunning) {
		t.Fatalf("err = %v", err)
	}
	if w, err := m.Writable(context.Background()); w || !errors.As(err, &he) {
		t.Fatalf("Writable = %v %v, want a held error (no answer), not a stopped container", w, err)
	}
	if execs != 0 {
		t.Fatalf("%d execs while held", execs)
	}
	m.Resume()
	if in, err := m.InRecovery(context.Background()); err != nil || !in || execs == 0 {
		t.Fatalf("after Resume: %v %v, %d execs", in, err, execs)
	}
}

// The sessions of one Manager (one per database) share the backoff: while one
// cannot connect, the other does not try either, so a Postgres that is down
// costs one exec per backoff step, not one per session.
func TestSharedBackoff(t *testing.T) {
	st := &deadStreamer{}
	shared := &sharedBackoff{}
	now := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	a, b := NewSession(st, "synapse", "postgres"), NewSession(st, "synapse", "synapse")
	for _, s := range []*Session{a, b} {
		s.shared, s.now = shared, func() time.Time { return now }
	}
	q := func(s *Session, id string) {
		qctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := s.Query(qctx, id, "SELECT 1"); err == nil {
			t.Fatal("a query on a dead server succeeded")
		}
	}
	for i := 0; i < 60; i++ { // 30 s
		q(a, "ct")
		q(b, "ct")
		now = now.Add(500 * time.Millisecond)
	}
	// One session alone: 1, 2, 4, 8, 16 s: about 6 attempts in 30 s; two
	// that share the backoff, about the same, not twice.
	if n := st.count(); n > 8 {
		t.Fatalf("%d attempts in 30 s by two sessions to one dead server", n)
	}
	// Another container (recreated) is tried at once.
	before := st.count()
	q(b, "ct2")
	if st.count() != before+1 {
		t.Fatal("the backoff of one container held a query to another")
	}
}
