// Package pki issues the certificates that secure a cluster's etcd traffic with
// mutual TLS: one cluster CA, and one leaf certificate per node that is used for
// etcd peer and client traffic and by the clients (the agent and Patroni) that
// talk to etcd.
package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strings"
	"time"
	"unicode"
)

const (
	organization = "matrix-synapse-ha"
	backdate     = time.Hour
	lifetime     = 10 * 365 * 24 * time.Hour
)

// CA is a cluster certificate authority.
type CA struct {
	CertPEM []byte // PEM "CERTIFICATE"
	KeyPEM  []byte // PEM "EC PRIVATE KEY" or PKCS#8 "PRIVATE KEY"

	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// Leaf is a node certificate and key.
type Leaf struct {
	CertPEM []byte
	KeyPEM  []byte
}

func serial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("generate serial number: %w", err)
	}
	return n, nil
}

func encodeKey(key *ecdsa.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("marshal private key: %w", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), nil
}

func encodeCert(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// NewCA creates a CA for the named cluster, valid from one hour before now for ten years.
func NewCA(clusterName string, now time.Time) (*CA, error) {
	if strings.TrimSpace(clusterName) == "" {
		return nil, errors.New("pki: cluster name is empty")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("pki: generate CA key: %w", err)
	}
	sn, err := serial()
	if err != nil {
		return nil, fmt.Errorf("pki: %w", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          sn,
		Subject:               pkix.Name{CommonName: clusterName + " etcd CA", Organization: []string{organization}},
		NotBefore:             now.Add(-backdate),
		NotAfter:              now.Add(lifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, fmt.Errorf("pki: create CA certificate: %w", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("pki: parse CA certificate: %w", err)
	}
	keyPEM, err := encodeKey(key)
	if err != nil {
		return nil, fmt.Errorf("pki: %w", err)
	}
	return &CA{CertPEM: encodeCert(der), KeyPEM: keyPEM, cert: cert, key: key}, nil
}

func firstCert(certPEM []byte) (*x509.Certificate, error) {
	rest := certPEM
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			return nil, errors.New("no PEM CERTIFICATE block found")
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse certificate: %w", err)
		}
		return cert, nil
	}
}

func parseKey(keyPEM []byte) (*ecdsa.PrivateKey, error) {
	block, _ := pem.Decode(keyPEM)
	if block == nil {
		return nil, errors.New("no PEM private key block found")
	}
	switch block.Type {
	case "EC PRIVATE KEY":
		k, err := x509.ParseECPrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse EC private key: %w", err)
		}
		return k, nil
	case "PRIVATE KEY":
		k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse PKCS#8 private key: %w", err)
		}
		ec, ok := k.(*ecdsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("private key is %T, want an ECDSA key", k)
		}
		return ec, nil
	default:
		return nil, fmt.Errorf("unsupported private key PEM type %q", block.Type)
	}
}

// LoadCA parses a CA from PEM and checks that the key matches the certificate and that it is a CA.
func LoadCA(certPEM, keyPEM []byte) (*CA, error) {
	cert, err := firstCert(certPEM)
	if err != nil {
		return nil, fmt.Errorf("pki: CA certificate: %w", err)
	}
	key, err := parseKey(keyPEM)
	if err != nil {
		return nil, fmt.Errorf("pki: CA key: %w", err)
	}
	if !cert.IsCA || !cert.BasicConstraintsValid {
		return nil, errors.New("pki: certificate is not a CA (basic constraints CA flag not set)")
	}
	if cert.KeyUsage&x509.KeyUsageCertSign == 0 {
		return nil, errors.New("pki: CA certificate does not allow signing certificates")
	}
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || !pub.Equal(&key.PublicKey) {
		return nil, errors.New("pki: CA key does not match the CA certificate")
	}
	return &CA{CertPEM: certPEM, KeyPEM: keyPEM, cert: cert, key: key}, nil
}

// Issue signs a certificate for a node. hosts are the names and addresses the node is reached at:
// each entry that parses as an IP becomes an IP SAN, anything else a DNS SAN. "localhost" and
// 127.0.0.1 are always added. The certificate is valid for both server and client authentication,
// from one hour before now for ten years (but never past the CA's own expiry).
func (ca *CA) Issue(commonName string, hosts []string, now time.Time) (*Leaf, error) {
	if ca == nil || ca.cert == nil || ca.key == nil {
		return nil, errors.New("pki: CA is not initialised; use NewCA or LoadCA")
	}
	if strings.TrimSpace(commonName) == "" {
		return nil, errors.New("pki: common name is empty")
	}
	dns := []string{"localhost"}
	ips := []net.IP{net.ParseIP("127.0.0.1")}
	seenDNS := map[string]bool{"localhost": true}
	seenIP := map[string]bool{"127.0.0.1": true}
	for i, h := range hosts {
		if h == "" {
			return nil, fmt.Errorf("pki: hosts[%d] is empty", i)
		}
		if strings.IndexFunc(h, unicode.IsSpace) >= 0 {
			return nil, fmt.Errorf("pki: hosts[%d] %q contains whitespace", i, h)
		}
		if ip := net.ParseIP(h); ip != nil {
			if !seenIP[ip.String()] {
				seenIP[ip.String()] = true
				ips = append(ips, ip)
			}
			continue
		}
		if !seenDNS[h] {
			seenDNS[h] = true
			dns = append(dns, h)
		}
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("pki: generate key for %q: %w", commonName, err)
	}
	sn, err := serial()
	if err != nil {
		return nil, fmt.Errorf("pki: %w", err)
	}
	notAfter := now.Add(lifetime)
	if notAfter.After(ca.cert.NotAfter) {
		notAfter = ca.cert.NotAfter
	}
	tmpl := &x509.Certificate{
		SerialNumber:          sn,
		Subject:               pkix.Name{CommonName: commonName, Organization: []string{organization}},
		NotBefore:             now.Add(-backdate),
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              dns,
		IPAddresses:           ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, fmt.Errorf("pki: sign certificate for %q: %w", commonName, err)
	}
	keyPEM, err := encodeKey(key)
	if err != nil {
		return nil, fmt.Errorf("pki: %w", err)
	}
	return &Leaf{CertPEM: encodeCert(der), KeyPEM: keyPEM}, nil
}

func pool(caPEM []byte) (*x509.CertPool, error) {
	p := x509.NewCertPool()
	if !p.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("pki: no CA certificate found in PEM")
	}
	return p, nil
}

// TLSConfig returns a client-side tls.Config that trusts only caPEM and presents the leaf.
// MinVersion TLS 1.2.
func TLSConfig(caPEM, certPEM, keyPEM []byte) (*tls.Config, error) {
	p, err := pool(caPEM)
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("pki: load key pair: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      p,
		Certificates: []tls.Certificate{pair},
	}, nil
}

// ServerTLSConfig returns a server-side tls.Config that presents the leaf and requires and
// verifies a client certificate signed by caPEM.
func ServerTLSConfig(caPEM, certPEM, keyPEM []byte) (*tls.Config, error) {
	p, err := pool(caPEM)
	if err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("pki: load key pair: %w", err)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		ClientCAs:    p,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		Certificates: []tls.Certificate{pair},
	}, nil
}

// Expiry returns NotAfter of the first certificate in certPEM.
func Expiry(certPEM []byte) (time.Time, error) {
	cert, err := firstCert(certPEM)
	if err != nil {
		return time.Time{}, fmt.Errorf("pki: %w", err)
	}
	return cert.NotAfter, nil
}
