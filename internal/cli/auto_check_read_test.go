package cli

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/etcdgw"
)

// `auto check` times a read through each member against the agent's read
// budget: the fastest member counts.
func TestEtcdReadRow(t *testing.T) {
	t.Parallel()
	n := newAutoNode(t, "home", loopbackAddrs)
	cfg := n.cfg
	cfg.Synapse.StopTimeout = 5 * time.Second
	cfg.Auto.ServeLease = 20 * time.Second
	cfg.Auto.Patroni.PollInterval = time.Second
	budget := cfg.StoreReadBudget()
	if budget != 3500*time.Millisecond {
		t.Fatalf("the read budget with the defaults is %s, want 3.5s", budget)
	}
	member := func(delay time.Duration, fail bool) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.ReadAll(r.Body)
			if fail {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"message":"etcdserver: no leader"}`)
				return
			}
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, `{"header":{"cluster_id":"1","revision":"5"},"succeeded":true,"responses":[{"response_range":{"kvs":[]}}]}`)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	for _, tc := range []struct {
		name   string
		delays [3]time.Duration
		fail   [3]bool
		want   string
	}{
		{"a fast link", [3]time.Duration{5 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond}, [3]bool{}, resOK},
		{"one slow member", [3]time.Duration{1900 * time.Millisecond, 20 * time.Millisecond, 30 * time.Millisecond}, [3]bool{}, resOK},
		{"every member at half the budget", [3]time.Duration{1800 * time.Millisecond, 1900 * time.Millisecond, 2 * time.Second}, [3]bool{}, resWarn},
		{"none answers", [3]time.Duration{}, [3]bool{true, true, true}, resFail},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			urls := map[string]string{}
			for i, ep := range cfg.EtcdEndpoints() {
				urls[ep] = member(tc.delays[i], tc.fail[i])
			}
			row := etcdReadRow(context.Background(), cfg, func(ep string, timeout time.Duration) *etcdgw.Client {
				return etcdgw.New([]string{urls[ep]}, nil, timeout)
			})
			if row.result != tc.want || !strings.Contains(row.detail, "3.5s") {
				t.Fatalf("%s: %s %s", row.name, row.result, row.detail)
			}
		})
	}
}
