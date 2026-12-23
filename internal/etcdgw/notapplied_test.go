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
