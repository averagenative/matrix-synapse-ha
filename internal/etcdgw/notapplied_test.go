package etcdgw

// Which failed writes are known not to have been applied (NotApplied). The
// serving machine retries such a write after its next read; any other
// failure leaves the write in doubt until a read settles it (D32 rule 2).
// Taking a write that landed for one that did not would let the old leader
// serve again under a record the store holds as released, so only a refusal
// from etcd or an attempt without a connection counts.

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

const noSpace = `{"error":"etcdserver: mvcc: database space exceeded","code":8,"message":"etcdserver: mvcc: database space exceeded"}`

// unhealthyBody is etcd's refusal of a membership change by its strict
// reconfiguration check, as the gateway renders it.
const unhealthyBody = `{"error":"etcdserver: unhealthy cluster","code":14,"message":"etcdserver: unhealthy cluster"}`

// A member add that etcd refuses as "unhealthy cluster" was not applied,
// and the client says so and asks no other member (`member replace`
// chooses the next one itself). A 503 with another message, an answer cut
// off after the request was sent, and a request that timed out once
// connected may have been applied: their outcome stays unknown, and no
// other member is asked either.
func TestMemberAddRefusalAndUnknownOutcome(t *testing.T) {
	t.Parallel()
	drop := func(w http.ResponseWriter, _ string, _ []byte) {
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}
	slow := func(w http.ResponseWriter, _ string, _ []byte) {
		time.Sleep(time.Second)
		w.WriteHeader(http.StatusOK)
	}
	for _, tt := range []struct {
		name       string
		first      func(http.ResponseWriter, string, []byte)
		notApplied bool
		unhealthy  bool
	}{
		{"unhealthy cluster (503)", fixed(503, unhealthyBody), true, true},
		{"leader changed (503)", fixed(503, `{"error":"etcdserver: leader changed","code":14,"message":"etcdserver: leader changed"}`), false, false},
		{"request timed out (503)", fixed(503, `{"error":"etcdserver: request timed out","code":14,"message":"etcdserver: request timed out"}`), false, false},
		{"another 503 that names no refusal", fixed(503, `{"message":"etcdserver: unhealthy cluster, maybe"}`), false, false},
		{"internal error (500)", fixed(500, unhealthyBody), false, false},
		{"dropped after the request", drop, false, false},
		{"timed out after the connection", slow, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			first := newFake(t, tt.first)
			second := newFake(t, fixed(200, `{"member":{"ID":"99"},"members":[]}`))
			c := New([]string{first.URL, second.URL}, nil, 300*time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, _, err := c.MemberAdd(ctx, []string{"http://n3:2380"})
			if err == nil {
				t.Fatal("no error")
			}
			if got := NotApplied(err); got != tt.notApplied {
				t.Errorf("NotApplied = %v, want %v: %v", got, tt.notApplied, err)
			}
			if got := UnhealthyCluster(err); got != tt.unhealthy {
				t.Errorf("UnhealthyCluster = %v, want %v: %v", got, tt.unhealthy, err)
			}
			if unknown := strings.Contains(err.Error(), "outcome unknown"); unknown == tt.notApplied {
				t.Errorf("the error says outcome unknown: %v, want %v: %v", unknown, !tt.notApplied, err)
			}
			if first.count() != 1 || second.count() != 0 {
				t.Errorf("the first member was asked %d times and the second %d, want once and never", first.count(), second.count())
			}
		})
	}
}

func TestNotApplied(t *testing.T) {
	t.Parallel()
	refusedBy := func(status int, body string) func(*testing.T) string {
		return func(t *testing.T) string { return newFake(t, fixed(status, body)).URL }
	}
	dead := func(t *testing.T) string { return deadURL(t) }
	hungTLS := func(t *testing.T) string { return newHungMember(t).url("https") }
	hungPlain := func(t *testing.T) string { return newHungMember(t).url("http") }
	drop := func(t *testing.T) string {
		// Reads the request, then drops the connection without an answer.
		return newFake(t, func(w http.ResponseWriter, _ string, _ []byte) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}).URL
	}
	badBody := refusedBy(200, `{"succeeded":`)

	for _, tt := range []struct {
		name    string
		members []func(*testing.T) string
		want    bool
	}{
		{"the NOSPACE alarm (429)", []func(*testing.T) string{refusedBy(429, noSpace)}, true},
		{"too many requests (429)", []func(*testing.T) string{refusedBy(429, `{"message":"etcdserver: too many requests"}`)}, true},
		{"request too large (400)", []func(*testing.T) string{refusedBy(400, `{"message":"etcdserver: request is too large"}`)}, true},
		{"unhealthy cluster (503)", []func(*testing.T) string{refusedBy(503, unhealthyBody)}, true},
		{"a refused dial, then unhealthy cluster", []func(*testing.T) string{dead, refusedBy(503, unhealthyBody)}, true},
		{"a refused dial, then NOSPACE", []func(*testing.T) string{dead, refusedBy(429, noSpace)}, true},
		{"a hung TLS handshake, then NOSPACE", []func(*testing.T) string{hungTLS, refusedBy(429, noSpace)}, true},
		{"every dial refused", []func(*testing.T) string{dead, dead, dead}, true},
		{"request timed out (503)", []func(*testing.T) string{refusedBy(503, `{"message":"etcdserver: request timed out"}`)}, false},
		{"leader changed (503)", []func(*testing.T) string{refusedBy(503, `{"message":"etcdserver: leader changed"}`)}, false},
		{"canceled (408)", []func(*testing.T) string{refusedBy(408, `{"message":"context canceled"}`)}, false},
		{"canceled (499)", []func(*testing.T) string{refusedBy(499, `{"message":"context canceled"}`)}, false},
		{"conflict (409)", []func(*testing.T) string{refusedBy(409, `{"message":"aborted"}`)}, false},
		{"a hung member over plain HTTP", []func(*testing.T) string{hungPlain, refusedBy(429, noSpace)}, false},
		{"dropped after the request", []func(*testing.T) string{drop}, false},
		{"an answer that does not parse", []func(*testing.T) string{badBody}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var eps []string
			for _, m := range tt.members {
				eps = append(eps, m(t))
			}
			// TLS for the hung handshake: the client offers it to every
			// https member; the plain ones are http.
			c := New(eps, nil, 300*time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			ok, _, err := c.PutIfAt(ctx, "k", []byte("v"), ModIs("k", 3))
			if err == nil || ok {
				t.Fatalf("ok=%v err=%v, want an error", ok, err)
			}
			if got := NotApplied(err); got != tt.want {
				t.Fatalf("NotApplied = %v, want %v: %v", got, tt.want, err)
			}
		})
	}

	// A read's error says the same, and a caller's deadline before any
	// connection is no proof of anything else.
	t.Run("deadline before a connection", func(t *testing.T) {
		t.Parallel()
		c := New([]string{newHungMember(t).url("https")}, nil, time.Second)
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		_, _, err := c.PutIfAt(ctx, "k", []byte("v"), ModIs("k", 3))
		if err == nil || !NotApplied(err) {
			t.Fatalf("a write that never had a connection: NotApplied=false: %v", err)
		}
	})
	t.Run("the message names the refusal", func(t *testing.T) {
		t.Parallel()
		c := New([]string{newFake(t, fixed(429, noSpace)).URL}, nil, time.Second)
		_, _, err := c.PutIfAt(context.Background(), "k", []byte("v"), ModIs("k", 3))
		if err == nil || !strings.Contains(err.Error(), "database space exceeded") {
			t.Fatalf("err = %v", err)
		}
	})
}
