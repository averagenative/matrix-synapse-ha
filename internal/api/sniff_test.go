package api

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

// splitter serves "plain" over TCP and "tls" over TLS.
type splitter struct {
	cfg *tls.Config
}

func (s splitter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintf(w, "plain tls=%v", r.TLS != nil)
}

func (s splitter) TLSSplit() (*tls.Config, http.Handler) {
	return s.cfg, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "secure tls=%v", r.TLS != nil)
	})
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// serveBackground runs Serve and returns a stop function that checks Serve
// returns nil.
func serveBackground(t *testing.T, addr string, h http.Handler) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, addr, h) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("Serve did not stop after its context was cancelled")
		}
	})
	waitListening(t, addr)
}

func waitListening(t *testing.T, addr string) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
			_ = c.Close()
			return
		}
	}
	t.Fatalf("nothing listens on %s", addr)
}

func get(t *testing.T, hc *http.Client, url string) string {
	t.Helper()
	resp, err := hc.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

func serverTLS(t *testing.T) (*tls.Config, *x509.CertPool) {
	t.Helper()
	ca, err := pki.NewCA("sniff", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue("node", nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca.CertPEM) {
		t.Fatal("CA certificate not accepted")
	}
	return &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}, pool
}

func TestServeSplitsPlainAndTLS(t *testing.T) {
	cfg, pool := serverTLS(t)
	addr := freeAddr(t)
	serveBackground(t, addr, splitter{cfg: cfg})

	plain := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	if got := get(t, plain, "http://"+addr+"/"); got != "plain tls=false" {
		t.Errorf("plain request answered %q", got)
	}
	secure := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true, TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12},
	}}
	if got := get(t, secure, "https://"+addr+"/"); got != "secure tls=true" {
		t.Errorf("TLS request answered %q", got)
	}
}

func TestSilentClientDoesNotBlockOthers(t *testing.T) {
	cfg, pool := serverTLS(t)
	addr := freeAddr(t)
	serveBackground(t, addr, splitter{cfg: cfg})

	// Several clients connect and send nothing.
	var idle []net.Conn
	for i := 0; i < 3; i++ {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		idle = append(idle, c)
	}
	t.Cleanup(func() {
		for _, c := range idle {
			_ = c.Close()
		}
	})
	plain := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	if got := get(t, plain, "http://"+addr+"/"); got != "plain tls=false" {
		t.Errorf("plain request behind idle clients answered %q", got)
	}
	secure := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{
		DisableKeepAlives: true, TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12},
	}}
	if got := get(t, secure, "https://"+addr+"/"); got != "secure tls=true" {
		t.Errorf("TLS request behind idle clients answered %q", got)
	}
}

// A handler without TLSSplitter serves plain HTTP only, as before.
func TestServeWithoutSplitterIsPlain(t *testing.T) {
	addr := freeAddr(t)
	var tlsSeen atomic.Bool
	serveBackground(t, addr, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tlsSeen.Store(r.TLS != nil)
		_, _ = w.Write([]byte("plain"))
	}))
	plain := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	if got := get(t, plain, "http://"+addr+"/"); got != "plain" || tlsSeen.Load() {
		t.Errorf("answer %q, tls seen %v", got, tlsSeen.Load())
	}
}

// A splitter that offers no TLS also serves plain HTTP only.
func TestServeSplitterWithoutTLSConfig(t *testing.T) {
	addr := freeAddr(t)
	serveBackground(t, addr, splitter{})
	plain := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	if got := get(t, plain, "http://"+addr+"/"); got != "plain tls=false" {
		t.Errorf("answered %q", got)
	}
}

func TestPeerHandlerStillAnswersPlainOnSplitListener(t *testing.T) {
	cfg, _ := serverTLS(t)
	addr := freeAddr(t)
	h := splitPeer{Server: NewPeerHandler("secret", newNode()), cfg: cfg}
	serveBackground(t, addr, h)
	c := NewPeerClient(addr, "secret", 5*time.Second)
	if _, err := c.State(context.Background()); err != nil {
		t.Fatalf("State over the plain peer API: %v", err)
	}
	bad := NewPeerClient(addr, "wrong", 5*time.Second)
	_, err := bad.State(context.Background())
	var he *Error
	if !asError(err, &he) || he.Status != http.StatusUnauthorized {
		t.Fatalf("wrong token: %v, want 401", err)
	}
}

type splitPeer struct {
	*Server
	cfg *tls.Config
}

func (s splitPeer) TLSSplit() (*tls.Config, http.Handler) {
	return s.cfg, http.NotFoundHandler()
}

func asError(err error, target **Error) bool { return errors.As(err, target) }
