package pki

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestCAPinFormatAndStability(t *testing.T) {
	ca := mustCA(t, "pin")
	pin, err := CAPin(ca.CertPEM)
	if err != nil {
		t.Fatal(err)
	}
	canon, err := ParsePin(pin)
	if err != nil || canon != pin {
		t.Fatalf("ParsePin(%q) = %q, %v; want the same pin", pin, canon, err)
	}
	if again, _ := CAPin(ca.CertPEM); again != pin {
		t.Errorf("the pin changed between calls: %q, %q", pin, again)
	}
	// A reloaded CA has the same certificate and so the same pin.
	loaded, err := LoadCA(ca.CertPEM, ca.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := CAPin(loaded.CertPEM); got != pin {
		t.Errorf("a reloaded CA has pin %q, want %q", got, pin)
	}
	if other, _ := CAPin(mustCA(t, "other").CertPEM); other == pin {
		t.Error("two CAs share a pin")
	}
	// Only the first certificate counts.
	if got, _ := CAPin(append(append([]byte{}, ca.CertPEM...), mustCA(t, "x").CertPEM...)); got != pin {
		t.Errorf("a bundle's pin = %q, want that of the first certificate", got)
	}
	cert, _ := firstCert(ca.CertPEM)
	if PinOf(cert) != pin {
		t.Error("PinOf and CAPin disagree")
	}
	if _, err := CAPin([]byte("not pem")); err == nil {
		t.Error("CAPin accepted garbage")
	}
}

func TestParsePin(t *testing.T) {
	hexPart := strings.Repeat("ab", 32)
	for _, tt := range []struct {
		name, in, want string
		wantErr        bool
	}{
		{"canonical", "sha256:" + hexPart, "sha256:" + hexPart, false},
		{"upper case and spaces", "  SHA256:" + strings.ToUpper(hexPart) + "\n", "sha256:" + hexPart, false},
		{"no prefix", hexPart, "", true},
		{"wrong algorithm", "sha1:" + hexPart, "", true},
		{"too short", "sha256:abcd", "", true},
		{"too long", "sha256:" + hexPart + "00", "", true},
		{"not hex", "sha256:" + strings.Repeat("zz", 32), "", true},
		{"empty", "", "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParsePin(tt.in)
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Errorf("ParsePin(%q) = %q, %v", tt.in, got, err)
			}
		})
	}
}

// pinServer serves a TLS endpoint whose certificate chain is chain (leaf
// first) and returns its address.
func pinServer(t *testing.T, chain [][]byte, leafKey []byte) string {
	t.Helper()
	var certs [][]byte
	for _, c := range chain {
		blk, _ := pem.Decode(c)
		certs = append(certs, blk.Bytes)
	}
	pair, err := tls.X509KeyPair(chain[0], leafKey)
	if err != nil {
		t.Fatal(err)
	}
	pair.Certificate = certs
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }))
	ts.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	ts.StartTLS()
	t.Cleanup(ts.Close)
	return ts.Listener.Addr().String()
}

func pinnedGet(t *testing.T, pin, addr, host string) error {
	t.Helper()
	cfg, err := PinnedClientTLS(pin, host)
	if err != nil {
		t.Fatal(err)
	}
	hc := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: cfg, DisableKeepAlives: true}}
	resp, err := hc.Get("https://" + addr + "/")
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func TestPinnedClientTLS(t *testing.T) {
	ca := mustCA(t, "pinned")
	leaf, err := ca.Issue("home", []string{"100.64.0.1"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	pin, _ := CAPin(ca.CertPEM)
	addr := pinServer(t, [][]byte{leaf.CertPEM, ca.CertPEM}, leaf.KeyPEM)

	t.Run("right pin and host", func(t *testing.T) {
		if err := pinnedGet(t, pin, addr, "127.0.0.1"); err != nil {
			t.Fatalf("pinned request: %v", err)
		}
	})
	t.Run("a name the certificate holds", func(t *testing.T) {
		if err := pinnedGet(t, pin, addr, "localhost"); err != nil {
			t.Fatalf("pinned request for localhost: %v", err)
		}
	})
	t.Run("wrong pin", func(t *testing.T) {
		other, _ := CAPin(mustCA(t, "other").CertPEM)
		err := pinnedGet(t, other, addr, "127.0.0.1")
		if err == nil || !strings.Contains(err.Error(), "pinned cluster CA") {
			t.Fatalf("err = %v, want a pin mismatch", err)
		}
	})
	t.Run("host not in the certificate", func(t *testing.T) {
		err := pinnedGet(t, pin, addr, "192.0.2.77")
		if err == nil || !strings.Contains(err.Error(), "not valid for 192.0.2.77") {
			t.Fatalf("err = %v, want a host mismatch", err)
		}
	})
	t.Run("server sends only the leaf", func(t *testing.T) {
		leafOnly := pinServer(t, [][]byte{leaf.CertPEM}, leaf.KeyPEM)
		if err := pinnedGet(t, pin, leafOnly, "127.0.0.1"); err == nil {
			t.Fatal("a server that sent no CA certificate was accepted")
		}
	})
	t.Run("leaf is not a CA", func(t *testing.T) {
		// The server presents [leaf, leaf]: a chain member with the pinned
		// key is required to be a CA.
		other, _ := ca.Issue("other", nil, time.Now())
		otherPin, _ := CAPin(other.CertPEM)
		addr := pinServer(t, [][]byte{leaf.CertPEM, other.CertPEM}, leaf.KeyPEM)
		if err := pinnedGet(t, otherPin, addr, "127.0.0.1"); err == nil {
			t.Fatal("a non-CA certificate satisfied the pin")
		}
	})
	t.Run("a different CA presenting the right name", func(t *testing.T) {
		evil := mustCA(t, "pinned")
		el, _ := evil.Issue("home", []string{"100.64.0.1"}, time.Now())
		addr := pinServer(t, [][]byte{el.CertPEM, evil.CertPEM}, el.KeyPEM)
		if err := pinnedGet(t, pin, addr, "127.0.0.1"); err == nil {
			t.Fatal("a certificate from another CA was accepted")
		}
	})
	t.Run("bad pin is refused up front", func(t *testing.T) {
		if _, err := PinnedClientTLS("nope", "x"); err == nil {
			t.Fatal("PinnedClientTLS accepted a malformed pin")
		}
	})
}

func TestVerifyPinnedNoCertificate(t *testing.T) {
	if err := verifyPinned([]*x509.Certificate(nil), "sha256:"+strings.Repeat("00", 32), "x"); err == nil {
		t.Fatal("an empty chain was accepted")
	}
}
