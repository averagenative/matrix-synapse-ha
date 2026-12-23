package api

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/pki"
)

// enrolServer starts a TLS server with a chain of leaf and CA, which is what
// the issuing node presents, and returns it with the CA pin.
func enrolServer(t *testing.T, h http.Handler) (addr, pin string) {
	t.Helper()
	ca, err := pki.NewCA("enrol", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := ca.Issue("home", nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(leaf.CertPEM, leaf.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	pair.Certificate = append(pair.Certificate, mustDER(t, ca.CertPEM))
	ts := httptest.NewUnstartedServer(h)
	ts.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	ts.StartTLS()
	t.Cleanup(ts.Close)
	pin, err = pki.CAPin(ca.CertPEM)
	if err != nil {
		t.Fatal(err)
	}
	return ts.Listener.Addr().String(), pin
}

func mustDER(t *testing.T, certPEM []byte) []byte {
	t.Helper()
	blk, _ := pem.Decode(certPEM)
	if blk == nil {
		t.Fatal("no PEM certificate")
	}
	return blk.Bytes
}

func TestEnrolClientHelloSendsToken(t *testing.T) {
	var auth atomic.Value
	var calls atomic.Int32
	addr, pin := enrolServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		auth.Store(r.Header.Get("Authorization"))
		WriteJSON(w, http.StatusOK, Hello{NodeID: "home", Issuer: true})
	}))
	c, err := NewEnrolClient(addr, pin, "join-token", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	h, err := c.Hello(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if h.NodeID != "home" || !h.Issuer {
		t.Errorf("hello = %+v", h)
	}
	if got := auth.Load(); got != "Bearer join-token" {
		t.Errorf("Hello sent Authorization %q, want the join token", got)
	}
}

func TestEnrolClientEnrollSendsTokenAsBearer(t *testing.T) {
	var auth atomic.Value
	addr, pin := enrolServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization"))
		WriteJSON(w, http.StatusOK, EnrollResponse{NodeID: "vps"})
	}))
	c, err := NewEnrolClient(addr, pin, "join-token", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Enroll(context.Background(), EnrollRequest{NodeID: "vps"}); err != nil {
		t.Fatal(err)
	}
	if got := auth.Load(); got != "Bearer join-token" {
		t.Errorf("Authorization = %q", got)
	}
}

func TestEnrolClientWrongPinSendsNothing(t *testing.T) {
	var calls atomic.Int32
	addr, _ := enrolServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		WriteJSON(w, http.StatusOK, Hello{})
	}))
	wrong, _ := pki.CAPin(mustCAPEM(t))
	c, err := NewEnrolClient(addr, wrong, "join-token", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Hello(context.Background()); err == nil {
		t.Fatal("Hello succeeded with the wrong pin")
	}
	if _, err := c.Enroll(context.Background(), EnrollRequest{NodeID: "vps"}); err == nil {
		t.Fatal("Enroll succeeded with the wrong pin")
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("%d request(s) reached the handler, want 0: the token must not leave before the server is verified", n)
	}
}

func mustCAPEM(t *testing.T) []byte {
	t.Helper()
	ca, err := pki.NewCA("other", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return ca.CertPEM
}

func TestNewEnrolClientRefusals(t *testing.T) {
	_, pin := enrolServer(t, http.NotFoundHandler())
	for name, tt := range map[string]struct{ addr, pin, want string }{
		"no port":   {"127.0.0.1", pin, "host:port"},
		"a URL":     {"https://127.0.0.1:1", pin, ""},
		"bad pin":   {"127.0.0.1:1", "nope", "sha256:"},
		"empty pin": {"127.0.0.1:1", "", "sha256:"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := NewEnrolClient(tt.addr, tt.pin, "t", time.Second)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want one containing %q", err, tt.want)
			}
		})
	}
}
