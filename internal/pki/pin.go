package pki

import (
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// pinPrefix starts every CA pin. The format follows kubeadm's
// --discovery-token-ca-cert-hash: the SHA-256 of the CA certificate's
// SubjectPublicKeyInfo, so it stays valid when the CA certificate is
// re-signed with the same key.
const pinPrefix = "sha256:"

// CAPin returns the pin of the first certificate in caPEM: "sha256:" and the
// hex SHA-256 of its SubjectPublicKeyInfo.
func CAPin(caPEM []byte) (string, error) {
	cert, err := firstCert(caPEM)
	if err != nil {
		return "", fmt.Errorf("pki: %w", err)
	}
	return PinOf(cert), nil
}

// PinOf returns the pin of cert.
func PinOf(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return pinPrefix + hex.EncodeToString(sum[:])
}

// ParsePin checks the form of a pin and returns it in canonical form.
func ParsePin(pin string) (string, error) {
	p := strings.ToLower(strings.TrimSpace(pin))
	h, ok := strings.CutPrefix(p, pinPrefix)
	if !ok {
		return "", errors.New(`a CA pin starts with "sha256:", as ` + "`synha auto init`" + ` prints it`)
	}
	if b, err := hex.DecodeString(h); err != nil || len(b) != sha256.Size {
		return "", errors.New("a CA pin is sha256: followed by 64 hex digits")
	}
	return p, nil
}

// PinnedClientTLS returns a client TLS configuration for a server whose
// certificate chain must lead to a CA with the given pin. The server sends
// its CA certificate after its own; the client trusts that CA only because
// its key matches the pin, and then verifies the server certificate against
// it for host (a name or an IP address) and for server authentication. No
// client certificate is sent. Use it before the client has cluster material
// of its own.
func PinnedClientTLS(pin, host string) (*tls.Config, error) {
	want, err := ParsePin(pin)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		// The standard verification is replaced, not skipped: the
		// connection is refused unless VerifyConnection accepts it.
		InsecureSkipVerify: true, //nolint:gosec // verified against the pin in VerifyConnection
		VerifyConnection: func(cs tls.ConnectionState) error {
			return verifyPinned(cs.PeerCertificates, want, host)
		},
	}, nil
}

func verifyPinned(chain []*x509.Certificate, pin, host string) error {
	if len(chain) == 0 {
		return errors.New("the server sent no certificate")
	}
	var ca *x509.Certificate
	for _, c := range chain[1:] {
		if c.IsCA && subtle.ConstantTimeCompare([]byte(PinOf(c)), []byte(pin)) == 1 {
			ca = c
		}
	}
	if ca == nil {
		return fmt.Errorf("the server's certificate does not come from the pinned cluster CA (%s): "+
			"either the pin is wrong or something else answers at this address", pin)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	if _, err := chain[0].Verify(x509.VerifyOptions{
		Roots: roots, DNSName: host, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return fmt.Errorf("the server's certificate is not valid for %s under the pinned CA: %w", host, err)
	}
	return nil
}
