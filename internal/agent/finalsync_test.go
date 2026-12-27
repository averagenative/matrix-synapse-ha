package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/filesync"
	"github.com/averagenative/matrix-synapse-ha/internal/leadership"
)

// nameTempErr is the final sync's failure when ssh could not resolve the
// peer's name for a temporary reason, as filesync reports it (CI, PR 19).
type nameTempErr struct{}

func (nameTempErr) Error() string {
	return "config sync: rsync exited with code 255: ssh: Could not resolve hostname site-b.e2e: Try again"
}
func (nameTempErr) Is(target error) bool { return target == filesync.ErrNameTemporary }

// scriptedSyncer returns errs, one per cycle, then succeeds.
type scriptedSyncer struct {
	errs  []error
	calls []time.Time
}

func (s *scriptedSyncer) Cycle(context.Context) error {
	s.calls = append(s.calls, time.Now())
	if len(s.errs) == 0 {
		return nil
	}
	err := s.errs[0]
	s.errs = s.errs[1:]
	return err
}

func (s *scriptedSyncer) Status() filesync.Status { return filesync.Status{} }

// setFinalSyncRetry sets the final sync's retry bound for one test.
func setFinalSyncRetry(t *testing.T, tries int, pause, window time.Duration) {
	t.Helper()
	oldT, oldP, oldW := finalSyncTries, finalSyncRetryPause, finalSyncRetryWindow
	finalSyncTries, finalSyncRetryPause, finalSyncRetryWindow = tries, pause, window
	t.Cleanup(func() { finalSyncTries, finalSyncRetryPause, finalSyncRetryWindow = oldT, oldP, oldW })
}

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// Only a temporary name resolution failure is tried again: every other
// failure of the final sync returns at once and unchanged, so the
// switchover aborts as before.
func TestFinalSyncRetriesOnlyATemporaryNameFailure(t *testing.T) {
	setFinalSyncRetry(t, 3, time.Millisecond, time.Second)
	for _, err := range []error{
		errors.New("config sync: rsync exited with code 255: root@site-b.e2e: Permission denied (publickey)."),
		errors.New("config sync: rsync exited with code 255: Host key verification failed."),
		errors.New("config sync: rsync exited with code 1: rrsync error: option --delete-after has been disabled on this server"),
		errors.New("config sync: rsync exited with code 255: ssh: connect to host site-b.e2e port 2222: Connection refused"),
		// filesync decides the class: a name that does not exist is not marked.
		errors.New("config sync: rsync exited with code 255: ssh: Could not resolve hostname site-b.e2e: Name does not resolve"),
		fmt.Errorf("media sync: more than 50 files would be deleted on the standby; nothing was deleted: %w", filesync.ErrMaxDelete),
		fmt.Errorf("config sync: %w", filesync.ErrNoSentinel),
		filesync.ErrAlreadyRunning,
		fmt.Errorf("config sync: rsync stopped: %w", context.Canceled),
	} {
		s := &scriptedSyncer{errs: []error{err, nil}}
		got := finalSync(context.Background(), s, discardLog())
		if got == nil || got.Error() != err.Error() || !errors.Is(got, err) {
			t.Errorf("%v: finalSync returned %v, want the error unchanged", err, got)
		}
		if len(s.calls) != 1 {
			t.Errorf("%v: %d tries, want one", err, len(s.calls))
		}
	}
}

// A temporary name resolution failure is tried again after the pause, and
// the warning says so; the retry that works ends it.
func TestFinalSyncRetriesATemporaryNameFailure(t *testing.T) {
	setFinalSyncRetry(t, 3, 50*time.Millisecond, 5*time.Second)
	var logs bytes.Buffer
	s := &scriptedSyncer{errs: []error{nameTempErr{}}}
	if err := finalSync(context.Background(), s, slog.New(slog.NewTextHandler(&logs, nil))); err != nil {
		t.Fatalf("finalSync: %v", err)
	}
	if len(s.calls) != 2 {
		t.Fatalf("%d tries, want two", len(s.calls))
	}
	if gap := s.calls[1].Sub(s.calls[0]); gap < 50*time.Millisecond {
		t.Errorf("the second try came %s after the first, before the pause", gap)
	}
	for _, want := range []string{"the peer's name did not resolve, a temporary DNS failure; trying again", "try=1", "of=3",
		"final file sync succeeded on another try", "tries=2"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("log lacks %q:\n%s", want, logs.String())
		}
	}

	// A temporary failure, then another kind: that one ends it, unchanged.
	other := errors.New("config sync: rsync exited with code 255: root@site-b.e2e: Permission denied (publickey).")
	s = &scriptedSyncer{errs: []error{nameTempErr{}, other, nil}}
	if err := finalSync(context.Background(), s, discardLog()); !errors.Is(err, other) || len(s.calls) != 2 {
		t.Errorf("finalSync = %v after %d tries, want the second failure after two", err, len(s.calls))
	}
}

// The bound: at most finalSyncTries tries, and none starts once the window
// since the first try is up. The error names the tries and keeps the class.
func TestFinalSyncRetryBound(t *testing.T) {
	t.Run("tries", func(t *testing.T) {
		setFinalSyncRetry(t, 3, time.Millisecond, 5*time.Second)
		s := &scriptedSyncer{errs: []error{nameTempErr{}, nameTempErr{}, nameTempErr{}, nameTempErr{}}}
		err := finalSync(context.Background(), s, discardLog())
		if len(s.calls) != 3 {
			t.Fatalf("%d tries, want three", len(s.calls))
		}
		if !errors.Is(err, filesync.ErrNameTemporary) || !strings.Contains(err.Error(), "Could not resolve hostname site-b.e2e: Try again") ||
			!strings.Contains(err.Error(), "(3 tries in ") || !strings.Contains(err.Error(), "a temporary DNS failure, each time)") {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("window", func(t *testing.T) {
		// The second try starts at about 100 ms, inside the 150 ms window; a
		// third would start at about 200 ms, outside it.
		setFinalSyncRetry(t, 5, 100*time.Millisecond, 150*time.Millisecond)
		s := &scriptedSyncer{errs: []error{nameTempErr{}, nameTempErr{}, nameTempErr{}, nameTempErr{}}}
		start := time.Now()
		err := finalSync(context.Background(), s, discardLog())
		if len(s.calls) != 2 || !errors.Is(err, filesync.ErrNameTemporary) || !strings.Contains(err.Error(), "(2 tries in ") {
			t.Fatalf("%d tries, err = %v; want two", len(s.calls), err)
		}
		if took := time.Since(start); took > 2*time.Second {
			t.Errorf("took %s", took)
		}
	})
	t.Run("one try allowed", func(t *testing.T) {
		setFinalSyncRetry(t, 1, time.Millisecond, 5*time.Second)
		s := &scriptedSyncer{errs: []error{nameTempErr{}}}
		if err := finalSync(context.Background(), s, discardLog()); err == nil || err.Error() != (nameTempErr{}).Error() || len(s.calls) != 1 {
			t.Fatalf("%d tries, err = %v", len(s.calls), err)
		}
	})
	t.Run("the caller goes away during the pause", func(t *testing.T) {
		setFinalSyncRetry(t, 3, time.Minute, 5*time.Minute)
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(20*time.Millisecond, cancel)
		s := &scriptedSyncer{errs: []error{nameTempErr{}}}
		err := finalSync(ctx, s, discardLog())
		if len(s.calls) != 1 || !errors.Is(err, context.Canceled) || !errors.Is(err, filesync.ErrNameTemporary) {
			t.Fatalf("%d tries, err = %v", len(s.calls), err)
		}
	})
}

// In automatic mode the retry stays inside step 2: Synapse is stopped and
// released before the first try, and Patroni is asked only after the try
// that worked.
func TestAutoSwitchoverRetriesTheFinalSyncOnATemporaryNameFailure(t *testing.T) {
	fastOps(t)
	setFinalSyncRetry(t, 3, 5*time.Millisecond, 5*time.Second)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	aw.pat("a").set(func(p *fakePatroni) {
		p.onSwitchover = func(_, _ string) {
			aw.makeReplica("a")
			aw.makeLeader("b")
		}
	})
	aw.world.mu.Lock()
	a.sync.failWith = []error{nameTempErr{}, nameTempErr{}}
	aw.world.mu.Unlock()
	mark := aw.mark()
	stop := background(t, aw, b, 10*time.Millisecond)
	res, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	stop()
	if err != nil {
		t.Fatalf("switchover: %v\n%s", err, strings.Join(aw.eventsSince(mark), "\n"))
	}
	if res.NewLeader != "b" {
		t.Fatalf("result %+v", res)
	}
	ev := aw.eventsSince(mark)
	assertOrder(t, ev, "a:synapse.stop", "a:sync.failed", "a:sync.failed", "a:sync", "a:patroni.switchover:a->b", "b:synapse.start")
	aw.assertNoViolations(t)
}

// Any other failure of the final sync aborts the automatic switchover at
// once, after one try, before Patroni is asked, and this node serves again.
func TestAutoSwitchoverAbortsAtOnceOnAnotherSyncFailure(t *testing.T) {
	fastOps(t)
	setFinalSyncRetry(t, 3, 5*time.Millisecond, 5*time.Second)
	aw := newAutoWorld(t)
	a, b := peered(aw)
	serving(t, aw, a)
	mustAutoTick(t, b)
	denied := errors.New("config sync: rsync exited with code 255: root@b: Permission denied (publickey).")
	aw.world.mu.Lock()
	a.sync.failWith = []error{denied}
	aw.world.mu.Unlock()
	mark := aw.mark()
	_, err := a.agent().Switchover(ctx, SwitchoverRequest{})
	if err == nil || !strings.Contains(err.Error(), "switchover aborted at final sync") || !strings.Contains(err.Error(), "Permission denied") {
		t.Fatalf("err = %v", err)
	}
	ev := aw.eventsSince(mark)
	n := 0
	for _, e := range ev {
		if e == "a:sync.failed" || e == "a:sync" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("%d sync tries, want one:\n%s", n, strings.Join(ev, "\n"))
	}
	assertNoEvent(t, ev, "a:patroni.switchover:a->b")
	servingWithin(t, aw, a, 3)
	aw.assertNoViolations(t)
}

// In manual mode the retry stays before the point of no return: the
// standby is asked nothing until the try that worked.
func TestSwitchoverRetriesTheFinalSyncOnATemporaryNameFailure(t *testing.T) {
	setFinalSyncRetry(t, 3, 5*time.Millisecond, 5*time.Second)
	c := newCluster(t)
	c.settle(t)
	c.w.mu.Lock()
	c.a.sync.failWith = []error{nameTempErr{}}
	c.w.mu.Unlock()
	mark := c.w.mark()
	res, err := c.a.agent().Switchover(ctx, SwitchoverRequest{})
	if err != nil || res.NewLeader != "b" {
		t.Fatalf("switchover: %+v %v", res, err)
	}
	assertOrder(t, c.w.eventsSince(mark), "a:synapse.stop", "a:sync.failed", "a:sync", "a:state.demoting@1", "b:pg.promote")
	c.w.assertNoViolations(t)

	// Three temporary failures in a row: the switchover aborts before the
	// point of no return and Synapse runs on the leader again.
	c.settle(t)
	c.settle(t)
	expectStreaming(t, c.a, c.b)
	c.w.mu.Lock()
	c.b.sync.failWith = []error{nameTempErr{}, nameTempErr{}, nameTempErr{}}
	c.w.mu.Unlock()
	mark = c.w.mark()
	_, err = c.b.agent().Switchover(ctx, SwitchoverRequest{})
	if err == nil || !strings.Contains(err.Error(), "switchover aborted at final sync") || !strings.Contains(err.Error(), "(3 tries in ") {
		t.Fatalf("err = %v", err)
	}
	assertNoEvent(t, c.w.eventsSince(mark), "b:state.demoting@2")
	if !c.b.synapseRunning() {
		t.Fatal("an aborted switchover must restart Synapse on the leader")
	}
	expectRole(t, c.b, leadership.RoleLeader, 2)
	c.w.assertNoViolations(t)
}
