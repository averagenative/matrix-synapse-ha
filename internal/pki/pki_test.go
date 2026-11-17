package pki

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"strings"
	"testing"
	"time"
)

var now = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

func mustCA(t *testing.T, name string) *CA {
	t.Helper()
	ca, err := NewCA(name, now)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func mustLeaf(t *testing.T, ca *CA, cn string, hosts ...string) *Leaf {
	t.Helper()
	l, err := ca.Issue(cn, hosts, now)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func parse(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()
	b, _ := pem.Decode(certPEM)
	if b == nil {
		t.Fatal("no PEM block")
	}
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func verify(leaf, ca []byte, usage x509.ExtKeyUsage) error {
	p := x509.NewCertPool()
	p.AppendCertsFromPEM(ca)
	b, _ := pem.Decode(leaf)
	c, err := x509.ParseCertificate(b.Bytes)
	if err != nil {
		return err
	}
	_, err = c.Verify(x509.VerifyOptions{Roots: p, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{usage}})
	return err
}

func TestLeafVerifiesAgainstOwnCAOnly(t *testing.T) {
	ca, other := mustCA(t, "a"), mustCA(t, "b")
	l := mustLeaf(t, ca, "node1", "node1.example")
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		if err := verify(l.CertPEM, ca.CertPEM, usage); err != nil {
			t.Errorf("usage %v: verify against own CA: %v", usage, err)
		}
		if err := verify(l.CertPEM, other.CertPEM, usage); err == nil {
			t.Errorf("usage %v: verified against a different CA", usage)
		}
	}
}

func TestCAProperties(t *testing.T) {
	ca := mustCA(t, "prod")
	c := parse(t, ca.CertPEM)
	if !c.IsCA || !c.BasicConstraintsValid || !c.MaxPathLenZero || c.MaxPathLen != 0 {
		t.Errorf("bad basic constraints: %+v", c)
	}
	if c.KeyUsage != x509.KeyUsageCertSign|x509.KeyUsageCRLSign {
		t.Errorf("key usage = %v", c.KeyUsage)
	}
	if !c.NotBefore.Equal(now.Add(-time.Hour)) || !c.NotAfter.Equal(now.Add(10*365*24*time.Hour)) {
		t.Errorf("validity %v - %v", c.NotBefore, c.NotAfter)
	}
	if !strings.Contains(c.Subject.CommonName, "prod") {
		t.Errorf("CN = %q", c.Subject.CommonName)
	}
	if _, err := NewCA("  ", now); err == nil {
		t.Error("empty cluster name accepted")
	}
}

func TestSANs(t *testing.T) {
	tests := []struct {
		name    string
		hosts   []string
		wantDNS []string
		wantIP  []string
	}{
		{"none", nil, []string{"localhost"}, []string{"127.0.0.1"}},
		{"mixed", []string{"a.example", "10.0.0.1", "::1", "b"},
			[]string{"localhost", "a.example", "b"}, []string{"127.0.0.1", "10.0.0.1", "::1"}},
		{"duplicates", []string{"localhost", "127.0.0.1", "x", "x"},
			[]string{"localhost", "x"}, []string{"127.0.0.1"}},
	}
	ca := mustCA(t, "c")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := parse(t, mustLeaf(t, ca, "n", tt.hosts...).CertPEM)
			if strings.Join(c.DNSNames, ",") != strings.Join(tt.wantDNS, ",") {
				t.Errorf("DNS = %v, want %v", c.DNSNames, tt.wantDNS)
			}
			var ips []string
			for _, ip := range c.IPAddresses {
				ips = append(ips, ip.String())
			}
			if strings.Join(ips, ",") != strings.Join(tt.wantIP, ",") {
				t.Errorf("IP = %v, want %v", ips, tt.wantIP)
			}
			if c.Subject.CommonName != "n" || len(c.Subject.Organization) != 1 || c.Subject.Organization[0] != "matrix-synapse-ha" {
				t.Errorf("subject = %v", c.Subject)
			}
			if c.KeyUsage != x509.KeyUsageDigitalSignature || c.IsCA {
				t.Errorf("usage %v isCA %v", c.KeyUsage, c.IsCA)
			}
		})
	}
}

func TestIssueRejects(t *testing.T) {
	ca := mustCA(t, "c")
	tests := []struct {
		name  string
		cn    string
		hosts []string
		want  string
	}{
		{"empty cn", "", nil, "common name"},
		{"blank cn", " ", nil, "common name"},
		{"empty host", "n", []string{"a", ""}, "hosts[1] is empty"},
		{"space host", "n", []string{"a b"}, "whitespace"},
		{"tab host", "n", []string{"a\tb"}, "whitespace"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ca.Issue(tt.cn, tt.hosts, now)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("err = %v, want containing %q", err, tt.want)
			}
		})
	}
}

func TestValidity(t *testing.T) {
	ca := mustCA(t, "c")
	caCert := parse(t, ca.CertPEM)
	tests := []struct {
		name      string
		at        time.Time
		wantAfter time.Time
	}{
		{"now", now, now.Add(10 * 365 * 24 * time.Hour)},
		{"later is capped at CA expiry", now.Add(2 * 365 * 24 * time.Hour), caCert.NotAfter},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			l, err := ca.Issue("n", nil, tt.at)
			if err != nil {
				t.Fatal(err)
			}
			c := parse(t, l.CertPEM)
			if !c.NotBefore.Equal(tt.at.Add(-time.Hour)) {
				t.Errorf("NotBefore = %v", c.NotBefore)
			}
			if !c.NotAfter.Equal(tt.wantAfter) {
				t.Errorf("NotAfter = %v, want %v", c.NotAfter, tt.wantAfter)
			}
			if c.NotAfter.After(caCert.NotAfter) {
				t.Error("leaf outlives CA")
			}
		})
	}
}

func TestSerialsDiffer(t *testing.T) {
	ca := mustCA(t, "c")
	a, b := parse(t, mustLeaf(t, ca, "n").CertPEM), parse(t, mustLeaf(t, ca, "n").CertPEM)
	if a.SerialNumber.Cmp(b.SerialNumber) == 0 {
		t.Error("serial numbers repeat")
	}
}

func TestLoadCA(t *testing.T) {
	ca, other := mustCA(t, "a"), mustCA(t, "b")
	leaf := mustLeaf(t, ca, "n")

	loaded, err := LoadCA(ca.CertPEM, ca.KeyPEM)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	l, err := loaded.Issue("n", nil, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := verify(l.CertPEM, ca.CertPEM, x509.ExtKeyUsageServerAuth); err != nil {
		t.Errorf("leaf from loaded CA: %v", err)
	}

	tests := []struct {
		name          string
		cert, key     []byte
		wantSubstring string
	}{
		{"mismatched key", ca.CertPEM, other.KeyPEM, "does not match"},
		{"not a CA", leaf.CertPEM, leaf.KeyPEM, "not a CA"},
		{"garbage cert", []byte("garbage"), ca.KeyPEM, "certificate"},
		{"garbage key", ca.CertPEM, []byte("garbage"), "key"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := LoadCA(tt.cert, tt.key)
			if err == nil || !strings.Contains(err.Error(), tt.wantSubstring) {
				t.Errorf("err = %v, want containing %q", err, tt.wantSubstring)
			}
		})
	}
}

func TestExpiry(t *testing.T) {
	ca := mustCA(t, "c")
	got, err := Expiry(ca.CertPEM)
	if err != nil {
		t.Fatal(err)
	}
	if want := now.Add(10 * 365 * 24 * time.Hour); !got.Equal(want) {
		t.Errorf("Expiry = %v, want %v", got, want)
	}
	if _, err := Expiry([]byte("nope")); err == nil {
		t.Error("garbage accepted")
	}
}

func TestConfigErrors(t *testing.T) {
	ca := mustCA(t, "c")
	l := mustLeaf(t, ca, "n")
	for name, f := range map[string]func([]byte, []byte, []byte) (*tls.Config, error){
		"client": TLSConfig, "server": ServerTLSConfig,
	} {
		if _, err := f([]byte("x"), l.CertPEM, l.KeyPEM); err == nil {
			t.Errorf("%s: bad CA accepted", name)
		}
		if _, err := f(ca.CertPEM, l.CertPEM, []byte("x")); err == nil {
			t.Errorf("%s: bad key accepted", name)
		}
	}
}

// handshake runs a TLS handshake between a server using the given CA and leaf and a
// client config, and returns the first error from either side.
func handshake(t *testing.T, srvCfg, cliCfg *tls.Config) error {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	srvErr := make(chan error, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			srvErr <- err
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		if err := c.(*tls.Conn).Handshake(); err != nil {
			srvErr <- err
			return
		}
		buf := make([]byte, 1)
		_, err = c.Read(buf) // surfaces a client-certificate rejection under TLS 1.3
		if err != nil && err.Error() != "EOF" {
			srvErr <- err
			return
		}
		srvErr <- nil
	}()

	cliCfg = cliCfg.Clone()
	cliCfg.ServerName = "localhost"
	d := &net.Dialer{Timeout: 5 * time.Second}
	c, err := tls.DialWithDialer(d, "tcp", ln.Addr().String(), cliCfg)
	if err == nil {
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		_, _ = c.Write([]byte("x"))
		// Under TLS 1.3 the server's verdict arrives on first read.
		_, err = c.Read(make([]byte, 1))
		_ = c.Close()
		if err != nil && err.Error() == "EOF" {
			err = nil
		}
	}
	if sErr := <-srvErr; err == nil {
		err = sErr
	}
	return err
}

func TestHandshake(t *testing.T) {
	ca, other := mustCA(t, "a"), mustCA(t, "b")
	srv := mustLeaf(t, ca, "server", "127.0.0.1")
	good := mustLeaf(t, ca, "client")
	bad := mustLeaf(t, other, "client")

	srvCfg, err := ServerTLSConfig(ca.CertPEM, srv.CertPEM, srv.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	goodCfg, err := TLSConfig(ca.CertPEM, good.CertPEM, good.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	badCfg, err := TLSConfig(ca.CertPEM, bad.CertPEM, bad.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	noCert := goodCfg.Clone()
	noCert.Certificates = nil

	tests := []struct {
		name    string
		cli     *tls.Config
		wantErr bool
	}{
		{"same CA", goodCfg, false},
		{"client from another CA", badCfg, true},
		{"no client certificate", noCert, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := handshake(t, srvCfg, tt.cli)
			if (err != nil) != tt.wantErr {
				t.Errorf("err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}

	// A server presenting a certificate from another CA is rejected by the client.
	otherSrv := mustLeaf(t, other, "server")
	otherSrvCfg, err := ServerTLSConfig(other.CertPEM, otherSrv.CertPEM, otherSrv.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	if err := handshake(t, otherSrvCfg, goodCfg); err == nil {
		t.Error("client trusted a server from another CA")
	}
	if goodCfg.MinVersion != tls.VersionTLS12 || srvCfg.MinVersion != tls.VersionTLS12 {
		t.Error("MinVersion is not TLS 1.2")
	}
}
