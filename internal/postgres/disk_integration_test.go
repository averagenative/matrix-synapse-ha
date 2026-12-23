//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// TestIntegrationDiskProbeManyLooks looks at the data volume many times
// through the probe session and checks that, on Podman, the number of conmon
// processes stays flat (one exec for all of them); that the session comes
// back after the container restarts; and what a paused container costs:
// looks fail within their timeout, and a failed exec leaves no helpers.
func TestIntegrationDiskProbeManyLooks(t *testing.T) {
	p := newPair(t)
	n := p.a
	podman := p.h.eng.Info().Kind == engine.KindPodman
	ctx := p.ctx
	look := func(d time.Duration) (Disk, error) {
		lctx, cancel := context.WithTimeout(ctx, d)
		defer cancel()
		return n.mgr.Disk(lctx)
	}
	if d, err := look(20 * time.Second); err != nil || !d.Probed || d.WriteErr != "" || d.SizeBytes <= 0 {
		t.Fatalf("first look: %+v %v", d, err)
	}

	before := conmonCount()
	const total = 100
	for i := range total {
		d, err := look(20 * time.Second)
		if err != nil || !d.Probed || d.WriteErr != "" {
			t.Fatalf("look %d: %+v %v", i, d, err)
		}
		if c := conmonCount(); before >= 0 && c-before > 50 {
			t.Fatalf("conmon grew from %d to %d after %d looks", before, c, i+1)
		}
	}
	after := conmonCount()
	t.Logf("conmon: %d before, %d after %d looks", before, after, total)
	if podman && before >= 0 && after-before > 2 {
		t.Errorf("conmon grew from %d to %d over %d looks; one session must carry them", before, after, total)
	}

	// The container restarts: the session ends with it, and a look within
	// half a minute works through a new one.
	p.h.run(t, "restart", "-t", "5", n.name)
	var err error
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		if _, err = look(20 * time.Second); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("no look worked after the restart: %v", err)
	}

	// Paused: a look fails within its timeout, and further looks within the
	// backoff make no exec.
	ct, ferr := p.h.eng.Find(ctx, engine.Ref{Name: n.name})
	if ferr != nil {
		t.Fatal(ferr)
	}
	p.h.run(t, "pause", n.name)
	t.Cleanup(func() { _ = p.h.cmd("unpause", n.name).Run() })
	start := time.Now()
	if _, err := look(3 * time.Second); err == nil {
		t.Fatal("a look at a paused container succeeded")
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("a look at a paused container took %v", d)
	}
	c0 := conmonCount()
	for range 10 {
		_, _ = look(3 * time.Second)
	}
	// What one failed exec leaves behind: an exec into the paused container
	// through the API, outside the session.
	ectx, cancel := context.WithTimeout(ctx, 10*time.Second)
	_, eerr := p.h.eng.Exec(ectx, ct.ID, engine.ExecOptions{Cmd: []string{"true"}})
	cancel()
	time.Sleep(2 * time.Second)
	c1 := conmonCount()
	t.Logf("paused: conmon %d before 10 looks and one direct exec (%v), %d after", c0, eerr, c1)
	if podman && c0 >= 0 && c1-c0 > 2 {
		t.Errorf("looks at a paused container and a failed exec added %d conmon processes", c1-c0)
	}
	p.h.run(t, "unpause", n.name)
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(2 * time.Second) {
		if _, err = look(20 * time.Second); err == nil {
			break
		}
	}
	if err != nil {
		t.Fatalf("no look worked after the unpause: %v", err)
	}
	n.mgr.Close()
	t.Logf("conmon at the end: %d", conmonCount())
}
