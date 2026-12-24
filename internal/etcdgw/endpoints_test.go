package etcdgw

// How the client chooses endpoints when one member refuses connections, one
// hangs and one answers slowly (the degraded suite's EtcdMemberLosesData: a
// member without its data refuses, or accepts connections and never answers
// while it looks for its peers).

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// hungMember is a member that accepts connections and never answers: not
// over plain HTTP (the request is written and no answer comes), and not over
// TLS (the handshake never completes).
type hungMember struct {
	ln       net.Listener
	accepted atomic.Int64
	mu       sync.Mutex
	conns    []net.Conn
}

func newHungMember(t *testing.T) *hungMember {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := &hungMember{ln: ln}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			h.accepted.Add(1)
			h.mu.Lock()
			h.conns = append(h.conns, c)
			h.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		h.mu.Lock()
		for _, c := range h.conns {
			_ = c.Close()
		}
		h.mu.Unlock()
	})
	return h
}

func (h *hungMember) url(scheme string) string { return scheme + "://" + h.ln.Addr().String() }

// emptyRead is a gateway answer to a read of two keys that do not exist.
const emptyRead = `{"header":{"cluster_id":"1","revision":"3"},"succeeded":true,"responses":[{"response_range":{"kvs":[]}},{"response_range":{"kvs":[]}}]}`

// slowMember answers every request after delay.
func slowMember(t *testing.T, delay time.Duration, body string) *fake {
	return newFake(t, func(w http.ResponseWriter, _ string, b []byte) {
		if strings.Contains(string(b), "serializable") {
			t.Errorf("a read asked for a serializable answer: %s", b)
		}
		time.Sleep(delay)
		_, _ = io.WriteString(w, body)
	})
}

// A write may go to another member when the request was never written: a
// member whose TLS handshake hangs never saw it. Before, every transport
// error but a refused dial counted as "may have been applied", and a claim
// failed in doubt on one hung member.
func TestWriteGoesPastAMemberWhoseHandshakeHangs(t *testing.T) {
	hung := newHungMember(t)
	var hits atomic.Int64
	good := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = io.WriteString(w, `{"header":{"revision":"5"},"succeeded":true}`)
	}))
	good.StartTLS()
	t.Cleanup(good.Close)
	tlsCfg := good.Client().Transport.(*http.Transport).TLSClientConfig.Clone()

	c := New([]string{hung.url("https"), good.URL}, tlsCfg, 300*time.Millisecond)
	ok, err := c.PutIfRevision(context.Background(), "k", []byte("v"), 0)
	if err != nil || !ok || hits.Load() != 1 {
		t.Fatalf("write past a member whose handshake hangs: ok=%v err=%v, healthy member hits %d", ok, err, hits.Load())
	}

	// Over plain HTTP the request is written to the hung member: it may have
	// arrived, so the outcome stays unknown and nothing is sent elsewhere.
	plainGood := newFake(t, fixed(200, `{"succeeded":true}`))
	c = New([]string{newHungMember(t).url("http"), plainGood.URL}, nil, 300*time.Millisecond)
	if _, err := c.PutIfRevision(context.Background(), "k", []byte("v"), 0); err == nil || !strings.Contains(err.Error(), "outcome unknown") {
		t.Fatalf("a write that may have arrived: err = %v, want outcome unknown", err)
	}
	if plainGood.count() != 0 {
		t.Fatal("a write that may have arrived was sent to another member")
	}
}

// The first attempt takes at most half of the caller's budget, so a request
// whose budget equals the client's request timeout still reaches a second
// member past one that hangs.
func TestFirstAttemptLeavesHalfTheBudget(t *testing.T) {
	good := slowMember(t, 0, emptyRead)
	c := New([]string{newHungMember(t).url("http"), good.URL}, nil, time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	if _, err := c.GetKeys(ctx, "a", "b"); err != nil {
		t.Fatalf("a 1 s read with one hung member failed after %s: %v", time.Since(start).Round(10*time.Millisecond), err)
	}
}

// A member that failed is tried last for a while: when the member the client
// uses fails, the next request goes to a healthy one, not again to the member
// that hung a moment ago.
func TestFailedMemberIsTriedLast(t *testing.T) {
	var failA, failB atomic.Bool
	flaky := func(fail *atomic.Bool) func(http.ResponseWriter, string, []byte) {
		return func(w http.ResponseWriter, _ string, _ []byte) {
			if fail.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"message":"etcdserver: leader changed"}`)
				return
			}
			_, _ = io.WriteString(w, emptyRead)
		}
	}
	a, b := newFake(t, flaky(&failA)), newFake(t, flaky(&failB))
	hung := newHungMember(t)
	c := New([]string{a.URL, hung.url("http"), b.URL}, nil, 200*time.Millisecond)
	for i := range 6 {
		failA.Store(i%2 == 0)
		failB.Store(i%2 == 1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := c.GetKeys(ctx, "a", "b")
		cancel()
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
	}
	if n := hung.accepted.Load(); n > 1 {
		t.Fatalf("the hung member was tried %d times within its cooldown; want at most once", n)
	}
}

// The degraded suite's case: one member refuses, one hangs and one answers
// slowly, in every order. Every read with the agent's budget (2 s, 1 s per
// attempt) succeeds, only the first one waits for the hung member, and the
// database watchdog's short read (1 s, 450 ms per attempt) succeeds too, on
// a fresh client as well as on one that has learnt which member answers.
func TestReadsPastARefusedAndAHungMember(t *testing.T) {
	const slow = 150 * time.Millisecond
	orders := [][3]string{
		{"refused", "hung", "slow"}, {"refused", "slow", "hung"},
		{"hung", "refused", "slow"}, {"hung", "slow", "refused"},
		{"slow", "refused", "hung"}, {"slow", "hung", "refused"},
	}
	for _, order := range orders {
		t.Run(strings.Join(order[:], "-"), func(t *testing.T) {
			t.Parallel()
			var hung *hungMember
			var good *fake
			endpoints := func() []string {
				hung, good = newHungMember(t), slowMember(t, slow, emptyRead)
				var eps []string
				for _, kind := range order {
					switch kind {
					case "refused":
						eps = append(eps, deadURL(t))
					case "hung":
						eps = append(eps, hung.url("http"))
					case "slow":
						eps = append(eps, good.URL)
					}
				}
				return eps
			}
			shortRead := func(c *Client, what string) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()
				start := time.Now()
				if _, err := c.GetKeys(WithAttemptTimeout(ctx, 450*time.Millisecond), "a", "b"); err != nil {
					t.Fatalf("%s: the watchdog's short read failed after %s: %v", what, time.Since(start).Round(10*time.Millisecond), err)
				}
			}

			shortRead(New(endpoints(), nil, time.Second), "fresh client")

			c := New(endpoints(), nil, time.Second)
			for i := range 5 {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				start := time.Now()
				_, err := c.GetKeys(ctx, "a", "b")
				took := time.Since(start)
				cancel()
				if err != nil {
					t.Fatalf("read %d failed after %s: %v", i, took.Round(10*time.Millisecond), err)
				}
				if i > 0 && took > slow+400*time.Millisecond {
					t.Fatalf("read %d took %s: it waited for the hung or refused member again", i, took.Round(10*time.Millisecond))
				}
			}
			if n := hung.accepted.Load(); n > 1 {
				t.Errorf("the hung member was tried %d times; want at most once", n)
			}
			shortRead(c, "client in use")
		})
	}
}

// Status marks an unreachable member, so that the next request tries it last.
func TestStatusMarksAnUnreachableMember(t *testing.T) {
	good := slowMember(t, 0, `{"header":{"cluster_id":"1","member_id":"7"},"leader":"7","version":"3.5.21"}`)
	c := New([]string{deadURL(t), good.URL}, nil, 200*time.Millisecond)
	if got := fmt.Sprint(c.order()); got != "[0 1]" {
		t.Fatalf("order before any failure = %s", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	st := c.Status(ctx)
	cancel()
	if st[0].Reachable || !st[1].Reachable {
		t.Fatalf("status = %+v", st)
	}
	if got := fmt.Sprint(c.order()); got != "[1 0]" {
		t.Fatalf("order after the status probe found member 0 unreachable = %s, want [1 0]", got)
	}
}

// A read overlaps its attempts: a member that does not answer within the
// hedge delay stays asked while the next one is asked too, so a slow answer
// is not cut short and a hung or dead member costs at most the hedge delay.
func TestHedgedReads(t *testing.T) {
	t.Parallel()
	const budget = 3600 * time.Millisecond // the agent's read budget with the defaults
	t.Run("a refused member: the next is asked at once", func(t *testing.T) {
		t.Parallel()
		good := newFake(t, fixed(200, emptyRead))
		c := New([]string{deadURL(t), good.URL}, nil, budget)
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		start := time.Now()
		if _, err := c.GetKeys(ctx, "a", "b"); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d > budget/8 {
			t.Fatalf("a read past a refused member took %v", d)
		}
	})
	t.Run("a hung member costs the hedge delay", func(t *testing.T) {
		t.Parallel()
		good := newFake(t, fixed(200, emptyRead))
		hung := newHungMember(t)
		c := New([]string{hung.url("http"), good.URL}, nil, budget)
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		start := time.Now()
		if _, err := c.GetKeys(ctx, "a", "b"); err != nil {
			t.Fatal(err)
		}
		if d := time.Since(start); d < budget/4-50*time.Millisecond || d > budget/4+300*time.Millisecond {
			t.Fatalf("a read past a hung member took %v, want about the hedge delay %v", d, budget/4)
		}
		// The next read asks the member that answered first.
		start = time.Now()
		if _, err := c.GetKeys(ctx, "a", "b"); err != nil || time.Since(start) > budget/8 {
			t.Fatalf("the second read took %v: %v", time.Since(start), err)
		}
	})
	t.Run("a slow member is not cut short", func(t *testing.T) {
		t.Parallel()
		// The only member that answers takes 1.5 s, longer than the hedge
		// delay; the hung one is asked meanwhile and never answers.
		slow := slowMember(t, 1500*time.Millisecond, emptyRead)
		c := New([]string{slow.URL, newHungMember(t).url("http")}, nil, budget)
		ctx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if _, err := c.GetKeys(ctx, "a", "b"); err != nil {
			t.Fatalf("a 1.5 s answer within a %v budget: %v", budget, err)
		}
	})
	t.Run("a refusal is an answer", func(t *testing.T) {
		t.Parallel()
		bad := newFake(t, fixed(400, `{"message":"etcdserver: key is not provided"}`))
		good := newFake(t, fixed(200, emptyRead))
		c := New([]string{bad.URL, good.URL}, nil, budget)
		if _, err := c.GetKeys(context.Background(), "a", "b"); err == nil || !strings.Contains(err.Error(), "key is not provided") {
			t.Fatalf("err = %v", err)
		}
		if good.count() != 0 {
			t.Fatal("a read refused with 4xx was asked elsewhere")
		}
	})
}

// The SlowLink scenario's link at the gateway: every member answers in 1.2
// to 1.8 s, and one request in five gets no answer at all. Every read with
// the agent's budget succeeds.
//
// Which requests are dropped is decided by the read and the member, not by
// the order in which the requests arrive. With a global counter ("every fifth
// request") the same read could meet three drops in a row, one from each
// member, depending on how the scheduler ordered 12 goroutines (under -race
// it did, in about one run in 15: a read whose requests were #5, #15 and #25).
// No client can answer a read that every member drops, so that was the
// test's luck and not the client's rule. Here a read loses at most two of its
// three members, the hardest case the rule can meet:
//
//	read r%5 == 0: the first and second members drop it (the third answers)
//	read r%5 == 1: the third member drops it
//
// A read is asked at 0, at hedgeDelay (budget/4 = 0.9 s) and then at a
// quarter of what is left (0.9 + 2.7/4 = 1.575 s); the third member answers
// within 1.8 s, so the latest answer is at 1.575 + 1.8 = 3.375 s: 225 ms
// inside the 3.6 s budget, which the -race detector's overhead on 12
// goroutines does not come near.
func TestReadsOverASlowLossyLink(t *testing.T) {
	t.Parallel()
	const budget = 3600 * time.Millisecond
	const reads = 12
	tags := make([]string, reads)
	for r := range tags {
		tags[r] = b64([]byte(fmt.Sprintf("k%d", r)))
	}
	var n atomic.Int64
	member := func(idx int) string {
		hold := make(chan struct{})
		// Registered after the server's Close, so it runs first: Close
		// waits for the held requests.
		defer t.Cleanup(func() { close(hold) })
		return newFake(t, func(w http.ResponseWriter, _ string, body []byte) {
			i := n.Add(1)
			read := -1
			for r, tag := range tags {
				if strings.Contains(string(body), tag) {
					read = r
				}
			}
			if read < 0 {
				t.Errorf("a request of no read: %s", body)
			}
			if (read%5 == 0 && idx < 2) || (read%5 == 1 && idx == 2) {
				// Dropped: no answer until the client gives up.
				select {
				case <-hold:
				case <-time.After(10 * time.Second):
				}
				return
			}
			time.Sleep(1200*time.Millisecond + time.Duration(i*37%600)*time.Millisecond)
			_, _ = io.WriteString(w, emptyRead)
		}).URL
	}
	c := New([]string{member(0), member(1), member(2)}, nil, budget)
	var wg sync.WaitGroup
	errs := make(chan error, reads)
	for r := range reads {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), budget)
			defer cancel()
			start := time.Now()
			if _, err := c.GetKeys(ctx, fmt.Sprintf("k%d", r), "b"); err != nil {
				errs <- fmt.Errorf("read %d after %v: %w", r, time.Since(start).Round(10*time.Millisecond), err)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
