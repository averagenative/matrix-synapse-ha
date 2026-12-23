package etcdgw

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testCA is a CA for the certificate tests, with certificates of any
// validity.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

var testSerial atomic.Int64

func newTestCA(t *testing.T, notBefore, notAfter time.Time) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(testSerial.Add(1)), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: notBefore, NotAfter: notAfter, IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	return &testCA{cert: cert, key: key}
}

func (ca *testCA) pool() *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(ca.cert)
	return p
}

// issue makes a certificate for the IP ip, for server and client use.
func (ca *testCA) issue(t *testing.T, ip string, notBefore, notAfter time.Time) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(testSerial.Add(1)), Subject: pkix.Name{CommonName: "member " + ip},
		NotBefore: notBefore, NotAfter: notAfter, KeyUsage: x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP(ip)}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, _ := x509.ParseCertificate(der)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// certMember is an etcd endpoint over TLS that requires a client
// certificate from clientCA, presents cert, and records what reaches it.
type certMember struct {
	srv       *httptest.Server
	mu        sync.Mutex
	transfers []string // request bodies
	conns     int      // new connections
}

func newCertMember(t *testing.T, cert tls.Certificate, clientCA *testCA) *certMember {
	t.Helper()
	m := &certMember{}
	m.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/version":
			_, _ = io.WriteString(w, `{"etcdserver":"3.5.21","etcdcluster":"3.5.0"}`)
		case "/v3/maintenance/transfer-leadership":
			m.mu.Lock()
			m.transfers = append(m.transfers, string(body))
			m.mu.Unlock()
			_, _ = io.WriteString(w, `{"header":{"cluster_id":"1","member_id":"7","raft_term":"9"}}`)
		case "/v3/maintenance/status":
			_, _ = io.WriteString(w, `{"header":{"cluster_id":"1","member_id":"7","raft_term":"9"},"leader":"7","raftTerm":"9","version":"3.5.21"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	m.srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			m.mu.Lock()
			m.conns++
			m.mu.Unlock()
		}
	}
	m.srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	m.srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs: clientCA.pool(), MinVersion: tls.VersionTLS12}
	m.srv.StartTLS()
	t.Cleanup(m.srv.Close)
	return m
}

func (m *certMember) seen() (transfers []string, conns int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.transfers...), m.conns
}

// certClient is a client of the CA ca, with a valid certificate of its own.
func certClient(t *testing.T, ca *testCA, ep string) *Client {
	t.Helper()
	now := time.Now()
	own := ca.issue(t, "127.0.0.1", now.Add(-time.Hour), now.Add(365*24*time.Hour))
	return New([]string{ep}, &tls.Config{RootCAs: ca.pool(), Certificates: []tls.Certificate{own}, MinVersion: tls.VersionTLS12},
		2*time.Second)
}

func TestServerCertsAndTheTransferPastExpiry(t *testing.T) {
	now := time.Now()
	ca := newTestCA(t, now.Add(-24*time.Hour), now.Add(10*365*24*time.Hour))
	ctx := context.Background()

	t.Run("valid", func(t *testing.T) {
		cert := ca.issue(t, "127.0.0.1", now.Add(-time.Hour), now.Add(20*24*time.Hour))
		m := newCertMember(t, cert, ca)
		cl := certClient(t, ca, m.srv.URL)
		got := cl.ServerCerts(ctx)
		if len(got) != 1 || got[0].Err != "" || !got[0].NotAfter.Equal(cert.Leaf.NotAfter) || got[0].Expired(time.Now()) {
			t.Fatalf("ServerCerts: %+v, want NotAfter %v", got, cert.Leaf.NotAfter)
		}
		if st := cl.Status(ctx); !st[0].Reachable {
			t.Fatalf("status: %+v", st[0])
		}
	})

	t.Run("expired", func(t *testing.T) {
		cert := ca.issue(t, "127.0.0.1", now.Add(-48*time.Hour), now.Add(-time.Hour))
		m := newCertMember(t, cert, ca)
		cl := certClient(t, ca, m.srv.URL)
		got := cl.ServerCerts(ctx)
		if len(got) != 1 || got[0].Err != "" || !got[0].NotAfter.Equal(cert.Leaf.NotAfter) || !got[0].Expired(time.Now()) {
			t.Fatalf("ServerCerts: %+v, want the expired NotAfter %v", got, cert.Leaf.NotAfter)
		}
		// The client's own connections refuse it, as crypto/tls does.
		if st := cl.Status(ctx); st[0].Reachable || !strings.Contains(st[0].Err, "expired") {
			t.Fatalf("status of a member with an expired certificate: %+v", st[0])
		}
		if err := cl.MoveLeader(ctx, m.srv.URL, 42); err == nil || !strings.Contains(err.Error(), "expired") {
			t.Fatalf("MoveLeader to it: %v", err)
		}
		if tr, _ := m.seen(); len(tr) != 0 {
			t.Fatalf("a transfer reached it over a verifying connection: %v", tr)
		}
		_, before := m.seen()
		if err := cl.MoveLeaderPastExpiry(ctx, m.srv.URL+"/", 42); err != nil {
			t.Fatalf("MoveLeaderPastExpiry: %v", err)
		}
		tr, after := m.seen()
		if len(tr) != 1 || !strings.Contains(tr[0], `"targetID":"42"`) {
			t.Fatalf("transfers %v", tr)
		}
		if after != before+1 {
			t.Fatalf("the transfer used %d new connections, want 1", after-before)
		}
		// That connection is not the client's: its own still refuse the member.
		if st := cl.Status(ctx); st[0].Reachable {
			t.Fatalf("status after the transfer: %+v", st[0])
		}
		if err := cl.MoveLeaderPastExpiry(ctx, m.srv.URL, 43); err != nil {
			t.Fatal(err)
		}
		if _, n := m.seen(); n < after+2 {
			t.Fatalf("connections %d after a status and a second transfer, from %d: one was reused", n, after)
		}
	})

	refused := map[string]func(t *testing.T) (tls.Certificate, *testCA){
		"another CA": func(t *testing.T) (tls.Certificate, *testCA) {
			other := newTestCA(t, now.Add(-24*time.Hour), now.Add(365*24*time.Hour))
			return other.issue(t, "127.0.0.1", now.Add(-48*time.Hour), now.Add(-time.Hour)), ca
		},
		"another name": func(t *testing.T) (tls.Certificate, *testCA) {
			return ca.issue(t, "10.9.9.9", now.Add(-48*time.Hour), now.Add(-time.Hour)), ca
		},
		"not valid yet": func(t *testing.T) (tls.Certificate, *testCA) {
			return ca.issue(t, "127.0.0.1", now.Add(time.Hour), now.Add(48*time.Hour)), ca
		},
		"an expired CA": func(t *testing.T) (tls.Certificate, *testCA) {
			old := newTestCA(t, now.Add(-10*24*time.Hour), now.Add(-time.Minute))
			return old.issue(t, "127.0.0.1", now.Add(-48*time.Hour), now.Add(-time.Hour)), old
		},
	}
	for name, mk := range refused {
		t.Run("refused: "+name, func(t *testing.T) {
			cert, trusted := mk(t)
			m := newCertMember(t, cert, ca)
			cl := certClient(t, ca, m.srv.URL)
			if trusted != ca {
				// The client trusts the expired CA, and presents a
				// certificate of the member's CA.
				own := ca.issue(t, "127.0.0.1", now.Add(-time.Hour), now.Add(24*time.Hour))
				cl = New([]string{m.srv.URL}, &tls.Config{RootCAs: trusted.pool(), Certificates: []tls.Certificate{own},
					MinVersion: tls.VersionTLS12}, 2*time.Second)
			}
			got := cl.ServerCerts(ctx)
			if len(got) != 1 || got[0].Err == "" || !got[0].NotAfter.IsZero() {
				t.Fatalf("ServerCerts: %+v", got)
			}
			if err := cl.MoveLeaderPastExpiry(ctx, m.srv.URL, 42); err == nil {
				t.Fatal("MoveLeaderPastExpiry was sent")
			}
			if tr, _ := m.seen(); len(tr) != 0 {
				t.Fatalf("transfers %v", tr)
			}
		})
	}

	// The probe reports a certificate that expired long ago; the transfer is
	// sent within PastExpiryLimit of its NotAfter and refused after it.
	t.Run("expired longer than the limit ago", func(t *testing.T) {
		old := newTestCA(t, now.Add(-30*24*time.Hour), now.Add(365*24*time.Hour))
		for _, k := range []struct {
			past time.Duration
			sent bool
		}{{PastExpiryLimit + time.Hour, false}, {PastExpiryLimit - time.Hour, true}} {
			cert := old.issue(t, "127.0.0.1", now.Add(-20*24*time.Hour), now.Add(-k.past))
			m := newCertMember(t, cert, old)
			cl := certClient(t, old, m.srv.URL)
			got := cl.ServerCerts(ctx)
			if len(got) != 1 || got[0].Err != "" || !got[0].NotAfter.Equal(cert.Leaf.NotAfter) {
				t.Fatalf("expired %v ago: ServerCerts %+v", k.past, got)
			}
			err := cl.MoveLeaderPastExpiry(ctx, m.srv.URL, 42)
			tr, _ := m.seen()
			if k.sent && (err != nil || len(tr) != 1) {
				t.Fatalf("expired %v ago: %v, transfers %v", k.past, err, tr)
			}
			if !k.sent && (err == nil || !strings.Contains(err.Error(), "more than 7 days ago") || len(tr) != 0) {
				t.Fatalf("expired %v ago: %v, transfers %v", k.past, err, tr)
			}
		}
	})

	// A client without a CA pool of its own would verify against the
	// system's: it neither probes nor sends, and opens no connection.
	t.Run("no CA pool of its own", func(t *testing.T) {
		cert := ca.issue(t, "127.0.0.1", now.Add(-48*time.Hour), now.Add(-time.Hour))
		m := newCertMember(t, cert, ca)
		own := ca.issue(t, "127.0.0.1", now.Add(-time.Hour), now.Add(24*time.Hour))
		cl := New([]string{m.srv.URL}, &tls.Config{Certificates: []tls.Certificate{own}, MinVersion: tls.VersionTLS12}, 2*time.Second)
		if got := cl.ServerCerts(ctx); got[0].Err == "" || !strings.Contains(got[0].Err, "no CA pool of its own") || !got[0].NotAfter.IsZero() {
			t.Fatalf("ServerCerts: %+v", got)
		}
		if err := cl.MoveLeaderPastExpiry(ctx, m.srv.URL, 42); err == nil || !strings.Contains(err.Error(), "no CA pool of its own") {
			t.Fatalf("MoveLeaderPastExpiry: %v", err)
		}
		if tr, n := m.seen(); len(tr) != 0 || n != 0 {
			t.Fatalf("transfers %v, %d connections", tr, n)
		}
	})

	t.Run("plain HTTP", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		defer srv.Close()
		cl := New([]string{srv.URL}, nil, time.Second)
		if got := cl.ServerCerts(ctx); got[0].Err == "" || !got[0].NotAfter.IsZero() {
			t.Fatalf("%+v", got)
		}
		if err := cl.MoveLeaderPastExpiry(ctx, srv.URL, 1); err == nil {
			t.Fatal("sent over plain HTTP")
		}
	})
}

// verifyPastExpiry's limit, at its edges, and its refusal of a nil pool.
func TestVerifyPastExpiryLimit(t *testing.T) {
	now := time.Now()
	ca := newTestCA(t, now.Add(-30*24*time.Hour), now.Add(365*24*time.Hour))
	leafAt := func(notAfter time.Time) []*x509.Certificate {
		return []*x509.Certificate{ca.issue(t, "127.0.0.1", now.Add(-20*24*time.Hour), notAfter).Leaf}
	}
	for _, k := range []struct {
		name  string
		after time.Time
		limit time.Duration
		ok    bool
	}{
		{"valid", now.Add(time.Hour), PastExpiryLimit, true},
		{"expired, no limit", now.Add(-10 * 24 * time.Hour), 0, true},
		{"expired within the limit", now.Add(-PastExpiryLimit + time.Minute), PastExpiryLimit, true},
		{"expired past the limit", now.Add(-PastExpiryLimit - time.Minute), PastExpiryLimit, false},
		{"expired past a shorter limit", now.Add(-2 * time.Hour), time.Hour, false},
	} {
		_, err := verifyPastExpiry(leafAt(k.after), ca.pool(), "127.0.0.1", now, k.limit)
		if (err == nil) != k.ok {
			t.Errorf("%s: %v", k.name, err)
		}
	}
	// x509 would verify against the system's pool, which does not hold the
	// test CA either: the error says which refusal it was.
	if _, err := verifyPastExpiry(leafAt(now.Add(time.Hour)), nil, "127.0.0.1", now, 0); err == nil || !strings.Contains(err.Error(), "no CA pool") {
		t.Errorf("with a nil pool: %v", err)
	}
}
