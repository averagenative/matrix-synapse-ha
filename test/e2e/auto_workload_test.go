//go:build e2e

package e2e

// The background workload of the automatic-mode suite: one Matrix client
// that sends a numbered message every workloadEvery to whichever data node's
// /leader endpoint answers 200, as a reverse proxy that health-checks the
// nodes would. Every attempt is recorded with its outcome, so a scenario can
// ask whether anything failed in a window, and which acknowledged messages a
// node does not have.

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	workloadEvery = 200 * time.Millisecond
	// workloadSendTimeout bounds one send; a node that stops answering
	// counts as a failure after it.
	workloadSendTimeout = 10 * time.Second
)

type wlSend struct {
	seq        int
	body       string
	via        string // node ID, or "" when no node announced itself
	start, end time.Time
	acked      bool
	err        string
}

type workload struct {
	e    *env
	mx   *matrixClient
	room string

	mu    sync.Mutex
	sends []wlSend
	notes []string

	cancel context.CancelFunc
	done   chan struct{}
}

// startWorkload starts sending through a copy of the logged-in client.
func startWorkload(e *env, mx *matrixClient, room string) *workload {
	w := &workload{
		e:    e,
		mx:   &matrixClient{token: mx.token, userID: mx.userID, hc: &http.Client{Timeout: workloadSendTimeout}},
		room: room,
		done: make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel
	go w.run(ctx)
	return w
}

func (w *workload) stop() {
	if w == nil {
		return
	}
	w.cancel()
	<-w.done
}

func workloadBody(seq int) string { return fmt.Sprintf("wl %06d", seq) }

func workloadSeq(body string) (int, bool) {
	rest, ok := strings.CutPrefix(body, "wl ")
	if !ok {
		return 0, false
	}
	n, err := strconv.Atoi(rest)
	return n, err == nil
}

func (w *workload) run(ctx context.Context) {
	defer close(w.done)
	t := time.NewTicker(workloadEvery)
	defer t.Stop()
	for seq := 1; ; seq++ {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s := wlSend{seq: seq, body: workloadBody(seq), start: time.Now()}
		target := w.route(ctx)
		if target == nil {
			s.err = "no data node announces itself as leader"
		} else {
			s.via = target.id
			w.mx.base = target.synapseURL()
			sctx, cancel := context.WithTimeout(ctx, workloadSendTimeout)
			_, err := w.mx.send(sctx, w.room, s.body)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				s.err = err.Error()
			} else {
				s.acked = true
			}
		}
		s.end = time.Now()
		w.mu.Lock()
		w.sends = append(w.sends, s)
		w.mu.Unlock()
	}
}

// route asks every data node's /leader endpoint at once and returns the one
// that answers 200. Two at once is noted (the probes are not atomic, so it is
// a note, not a failure; the monitor judges the invariant).
func (w *workload) route(ctx context.Context) *node {
	type answer struct {
		n     *node
		epoch uint64
	}
	nodes := w.e.dataNodes()
	answers := make(chan answer, len(nodes))
	var wg sync.WaitGroup
	for _, n := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, n.leaderURL(), nil)
			if err != nil {
				return
			}
			c := &http.Client{Timeout: 2 * time.Second}
			resp, err := c.Do(req)
			if err != nil {
				return
			}
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ep, _ := strconv.ParseUint(resp.Header.Get("X-Synha-Epoch"), 10, 64)
				answers <- answer{n, ep}
			}
		}()
	}
	wg.Wait()
	close(answers)
	var best *answer
	var all []string
	for a := range answers {
		all = append(all, fmt.Sprintf("%s at epoch %d", a.n.id, a.epoch))
		if best == nil || a.epoch > best.epoch {
			best = &a
		}
	}
	if len(all) > 1 {
		w.mu.Lock()
		w.notes = append(w.notes, fmt.Sprintf("%s: /leader answered 200 on %s", time.Now().Format("15:04:05.000"), strings.Join(all, " and ")))
		w.mu.Unlock()
	}
	if best == nil {
		return nil
	}
	return best.n
}

// snapshot returns a copy of every attempt so far.
func (w *workload) snapshot() []wlSend {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]wlSend(nil), w.sends...)
}

// window summarises the attempts that started at or after from (and before
// to, when to is not zero): how many succeeded, and the failures.
func (w *workload) window(from, to time.Time) (ok int, failed []wlSend) {
	for _, s := range w.snapshot() {
		if s.start.Before(from) || (!to.IsZero() && !s.start.Before(to)) {
			continue
		}
		if s.acked {
			ok++
		} else {
			failed = append(failed, s)
		}
	}
	return ok, failed
}

// waitAcked waits until n more messages were acknowledged after since.
func (w *workload) waitAcked(timeout time.Duration, since time.Time, n int, what string) {
	w.e.t.Helper()
	w.e.waitFor(timeout, what, func() (bool, string) {
		ok, failed := w.window(since, time.Time{})
		return ok >= n, fmt.Sprintf("%d acknowledged, %d failed since %s", ok, len(failed), since.Format("15:04:05.000"))
	})
}

func describeSends(ss []wlSend, max int) string {
	var b strings.Builder
	for i, s := range ss {
		if i == max {
			fmt.Fprintf(&b, "  ... and %d more\n", len(ss)-max)
			break
		}
		fmt.Fprintf(&b, "  %s via %q at %s (%v): %s\n", s.body, s.via, s.start.Format("15:04:05.000"),
			s.end.Sub(s.start).Round(time.Millisecond), s.err)
	}
	return b.String()
}
