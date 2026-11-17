package traffic

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func get(t *testing.T, h http.Handler, method string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, "/leader", nil))
	return rec
}

func TestProxyHandler(t *testing.T) {
	tests := []struct {
		name     string
		announce bool
		healthy  bool
		want     int
		body     string
	}{
		{"standby", false, true, 503, "not leader"},
		{"standby unhealthy", false, false, 503, "not leader"},
		{"leader healthy", true, true, 200, "leader n1 epoch 7"},
		{"leader unhealthy", true, false, 503, "synapse unhealthy"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := NewProxy(func() bool { return tc.healthy })
			if tc.announce {
				if err := p.Announce(context.Background(), Leader{"n1", 7}); err != nil {
					t.Fatal(err)
				}
			}
			rec := get(t, p.Handler(), http.MethodGet)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d", rec.Code, tc.want)
			}
			if !strings.Contains(rec.Body.String(), tc.body) {
				t.Fatalf("body = %q, want it to contain %q", rec.Body.String(), tc.body)
			}
			node, epoch := rec.Header().Get("X-Synha-Node"), rec.Header().Get("X-Synha-Epoch")
			if tc.want == 200 && (node != "n1" || epoch != "7") {
				t.Fatalf("headers = %q, %q", node, epoch)
			}
			if tc.want != 200 && (node != "" || epoch != "") {
				t.Fatalf("failure response carries leader headers: %q, %q", node, epoch)
			}
		})
	}
}

func TestProxyNilHealthyFailsClosed(t *testing.T) {
	p := NewProxy(nil)
	_ = p.Announce(context.Background(), Leader{"n1", 1})
	if rec := get(t, p.Handler(), http.MethodGet); rec.Code != 503 {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
}

func TestProxyMethods(t *testing.T) {
	p := NewProxy(func() bool { return true })
	_ = p.Announce(context.Background(), Leader{"n1", 1})
	for _, m := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		if rec := get(t, p.Handler(), m); rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", m, rec.Code)
		}
	}
}

func TestProxyWithdrawIdempotent(t *testing.T) {
	ctx := context.Background()
	p := NewProxy(func() bool { return true })
	for range 3 {
		if err := p.Withdraw(ctx); err != nil {
			t.Fatal(err)
		}
	}
	_ = p.Announce(ctx, Leader{"n1", 2})
	if rec := get(t, p.Handler(), http.MethodGet); rec.Code != 200 {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	for range 3 {
		if err := p.Withdraw(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if rec := get(t, p.Handler(), http.MethodGet); rec.Code != 503 {
		t.Fatalf("status after withdraw = %d, want 503", rec.Code)
	}
}

func TestProxyConcurrent(t *testing.T) {
	ctx := context.Background()
	p := NewProxy(func() bool { return true })
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 200 {
				switch (i + j) % 3 {
				case 0:
					_ = p.Announce(ctx, Leader{fmt.Sprintf("n%d", i), uint64(j)})
				case 1:
					_ = p.Withdraw(ctx)
				default:
					rec := get(t, p.Handler(), http.MethodGet)
					if rec.Code != 200 && rec.Code != 503 {
						t.Errorf("status = %d", rec.Code)
					}
				}
			}
		}()
	}
	wg.Wait()
}

func TestProxyRecordless(t *testing.T) {
	p := NewProxy(nil)
	if p.Independent() {
		t.Error("proxy backend must not be independent")
	}
	if _, err := p.ReadLeader(context.Background()); !errors.Is(err, ErrNoRecord) {
		t.Errorf("ReadLeader err = %v, want ErrNoRecord", err)
	}
	if p.Name() != "proxy" {
		t.Errorf("Name = %q", p.Name())
	}
}

func TestNew(t *testing.T) {
	b, err := New("proxy", Deps{Healthy: func() bool { return true }})
	if err != nil || b.Name() != "proxy" {
		t.Fatalf("New(proxy) = %v, %v", b, err)
	}
	_, err = New("carrier-pigeon", Deps{})
	if err == nil {
		t.Fatal("want error for unknown backend")
	}
	if want := `unknown traffic backend "carrier-pigeon" (supported: proxy)`; err.Error() != want {
		t.Fatalf("error = %q, want %q", err.Error(), want)
	}
}

func TestRegisterDuplicatePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("want panic")
		}
	}()
	Register("proxy", func(Deps) (Backend, error) { return nil, nil })
}

func TestServe(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	p := NewProxy(func() bool { return true })
	_ = p.Announce(context.Background(), Leader{"n1", 3})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, addr) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get("http://" + addr + "/leader")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode != 200 || resp.Header.Get("X-Synha-Epoch") != "3" {
				t.Fatalf("status %d epoch %q", resp.StatusCode, resp.Header.Get("X-Synha-Epoch"))
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server never came up: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return after cancel")
	}
	if resp, err := http.Get("http://" + addr + "/leader"); err == nil {
		_ = resp.Body.Close()
		t.Fatal("server still answering after shutdown")
	}
}

func TestServeBadAddr(t *testing.T) {
	p := NewProxy(nil)
	if err := p.Serve(context.Background(), "256.0.0.1:bad"); err == nil {
		t.Fatal("want listen error")
	}
}
