package etcdgw

import (
	"context"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"
)

// StatusEach hands over each member's answer as it comes in: the members that
// answer are in long before the probe of a silent one ends (D56).
func TestStatusEachHandsOverEachAnswer(t *testing.T) {
	a := statusFake(t, "100", "100")
	b := statusFake(t, "200", "100")
	release := make(chan struct{})
	silent := newFake(t, func(http.ResponseWriter, string, []byte) { <-release })
	t.Cleanup(func() { close(release) }) // before the server closes
	c := New([]string{a.URL, silent.URL, b.URL}, nil, time.Second)
	if eps := c.Endpoints(); !slices.Equal(eps, []string{a.URL, silent.URL, b.URL}) {
		t.Fatalf("endpoints = %v", eps)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	type answer struct {
		st EndpointStatus
		at time.Duration
	}
	var mu sync.Mutex
	got := map[int]answer{}
	start := time.Now()
	c.StatusEach(ctx, func(i int, st EndpointStatus) {
		mu.Lock()
		defer mu.Unlock()
		got[i] = answer{st, time.Since(start)}
	})
	if len(got) != 3 {
		t.Fatalf("answers = %+v", got)
	}
	for _, i := range []int{0, 2} {
		if g := got[i]; !g.st.Reachable || g.st.Endpoint != c.endpoints[i] || g.at > 500*time.Millisecond {
			t.Errorf("answer %d = %+v after %v", i, g.st, g.at)
		}
	}
	if g := got[1]; g.st.Reachable || g.st.Err == "" || g.st.Endpoint != silent.URL || g.at < time.Second {
		t.Errorf("the silent member's answer = %+v after %v", g.st, g.at)
	}
	if q := Summarise([]EndpointStatus{got[0].st, got[1].st, got[2].st}); !q.HasQuorum || q.Healthy != 2 {
		t.Errorf("quorum = %+v", q)
	}

	// ServerCertsEach, over endpoints that are not TLS ones, answers each.
	n := 0
	c.ServerCertsEach(context.Background(), func(i int, sc ServerCert) {
		mu.Lock()
		defer mu.Unlock()
		n++
		if sc.Endpoint != c.endpoints[i] || sc.Err == "" {
			t.Errorf("certificate %d = %+v", i, sc)
		}
	})
	if n != 3 {
		t.Fatalf("%d certificate answers", n)
	}
}
