package etcdgw

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Server certificates (design D43). etcd reads its certificate file at every
// new TLS handshake, and a connection that is kept open keeps the
// certificate it began with, so what a pooled connection shows can be older
// than what the member presents now. The probe here opens a connection of
// its own for every look, and closes it.
//
// A member whose certificate has expired cannot be reached by any client
// that verifies it, this one included, while the connections it already has
// (raft's streams, among them) keep working. Its certificate's end is still
// worth knowing, and the one request that must reach it, a leader transfer
// away from it, is still worth sending; for these two only, the client
// verifies the chain and the name the member presents at the certificate's
// own NotAfter when that has passed (verifyPastExpiry), over a connection
// made for the one request and never reused. Nothing read over such a
// connection is taken as the store's data.
//
// Both refuse a client whose TLS configuration has no CA pool of its own
// (RootCAs): past its expiry a certificate is verified against the cluster's
// CA only, never against the system's. The transfer also refuses a
// certificate that expired more than PastExpiryLimit ago; the probe, which
// sends nothing but GET /version, reports it.

// PastExpiryLimit is how long after a server certificate's NotAfter
// MoveLeaderPastExpiry still sends a transfer to the member that presents
// it. The serving node's agent moves leadership off an expired leader within
// a round of the expiry (D43), so the limit matters only when it could not
// then: the agent was stopped or being upgraded, the placement was off, or no
// member could take leadership until another one was renewed. A week leaves
// room for those, a weekend with nobody at hand included. A renewal makes a
// new key, so
// the key of a certificate that expired long ago is more likely a copy left
// on an old disk or in a backup than the member's own; beyond the limit, the
// way out is the one status gives (stop the member's etcd, renew it).
const PastExpiryLimit = 7 * 24 * time.Hour

// ServerCert is the server certificate one endpoint presented to a new TLS
// connection.
type ServerCert struct {
	Endpoint string
	// NotAfter is the end of the certificate's validity, zero when it is not
	// known: the endpoint did not complete a handshake, its certificate did
	// not verify (Err says why), or the endpoint is not a TLS one.
	NotAfter time.Time
	Err      string
}

// Expired reports whether the certificate had expired at now; false when
// it is not known.
func (s ServerCert) Expired(now time.Time) bool { return !s.NotAfter.IsZero() && now.After(s.NotAfter) }

// ServerCerts opens a new TLS connection to every endpoint, in parallel, and
// reports the certificate each presents, its chain and name verified as for
// any request but at its own NotAfter when that has passed: an expired
// certificate is reported with its NotAfter rather than as a failed
// handshake. It never returns an error; the result is in endpoint order.
func (c *Client) ServerCerts(ctx context.Context) []ServerCert {
	out := make([]ServerCert, len(c.endpoints))
	var wg sync.WaitGroup
	for i, ep := range c.endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = c.serverCert(ctx, ep)
		}()
	}
	wg.Wait()
	return out
}

func (c *Client) serverCert(ctx context.Context, ep string) ServerCert {
	sc := ServerCert{Endpoint: ep}
	var leaf atomic.Pointer[x509.Certificate]
	hc, err := c.pastExpiryClient(ep, 0, func(l *x509.Certificate) { leaf.Store(l) })
	if err != nil {
		sc.Err = err.Error()
		return sc
	}
	defer hc.CloseIdleConnections()
	rctx, cancel := context.WithTimeout(ctx, max(c.timeout, statusProbeTimeout))
	defer cancel()
	// A request etcd answers without its store: the connection is what
	// counts, and a member that has no leader answers it too.
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, ep+"/version", nil)
	if err != nil {
		sc.Err = err.Error()
		return sc
	}
	res, err := hc.Do(req)
	if err == nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, maxBody))
		_ = res.Body.Close()
	}
	if l := leaf.Load(); l != nil {
		// The handshake verified it; what the request did after does not
		// change which certificate was presented.
		sc.NotAfter = l.NotAfter
		return sc
	}
	if err != nil {
		sc.Err = err.Error()
	} else {
		sc.Err = "no certificate was verified"
	}
	return sc
}

// MoveLeaderPastExpiry is MoveLeader for a leader whose server certificate
// has expired, which the client's own connections refuse. The request goes
// over a connection made for it and closed after it, which presents this
// client's certificate as any request does and verifies the chain and the
// name the leader presents at the certificate's NotAfter (verifyPastExpiry),
// as long as that NotAfter is at most PastExpiryLimit ago. No other request
// uses such a connection, and the answer is only whether etcd took the
// transfer, as MoveLeader reports it.
func (c *Client) MoveLeaderPastExpiry(ctx context.Context, endpoint string, targetID uint64) error {
	endpoint = strings.TrimRight(endpoint, "/")
	hc, err := c.pastExpiryClient(endpoint, PastExpiryLimit, nil)
	if err != nil {
		return fmt.Errorf("etcd %s: %w", endpoint, err)
	}
	defer hc.CloseIdleConnections()
	return c.moveLeaderVia(ctx, hc, endpoint, targetID)
}

// pastExpiryClient is an HTTP client for one request to ep over a new
// connection, verified as verifyPastExpiry says with limit; seen, when not
// nil, gets the verified leaf certificate. A client without a CA pool of its
// own gets none: nil RootCAs would mean the system's.
func (c *Client) pastExpiryClient(ep string, limit time.Duration, seen func(*x509.Certificate)) (*http.Client, error) {
	u, err := url.Parse(ep)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "https" || c.tls == nil {
		return nil, errors.New("not a TLS endpoint")
	}
	roots := c.tls.RootCAs
	if roots == nil {
		return nil, errors.New("the client has no CA pool of its own, and a certificate is verified past its expiry " +
			"against the cluster's CA only, never the system's")
	}
	host := u.Hostname()
	cfg := c.tls.Clone()
	cfg.ServerName = host
	// crypto/tls's own verification refuses an expired certificate before
	// anything else; VerifyConnection does all of it instead.
	cfg.InsecureSkipVerify = true //nolint:gosec // VerifyConnection verifies the chain and the name (verifyPastExpiry)
	cfg.VerifyPeerCertificate = nil
	cfg.VerifyConnection = func(cs tls.ConnectionState) error {
		leaf, err := verifyPastExpiry(cs.PeerCertificates, roots, host, time.Now(), limit)
		if err != nil {
			return err
		}
		if seen != nil {
			seen(leaf)
		}
		return nil
	}
	tr := &http.Transport{
		TLSClientConfig:   cfg,
		DisableKeepAlives: true,
		DialContext:       (&net.Dialer{Timeout: max(c.timeout, statusProbeTimeout)}).DialContext,
	}
	return &http.Client{Transport: tr}, nil
}

// verifyPastExpiry verifies a server's certificates as crypto/tls does for a
// client (the chain to roots, the name host, the server-auth usage), except
// that a leaf whose NotAfter has passed is verified at that NotAfter. Every
// other certificate of the chain must be valid now: an expired CA is
// refused. A leaf that is not valid yet is refused, and with limit > 0 one
// whose NotAfter is more than limit before now. It returns the leaf.
func verifyPastExpiry(certs []*x509.Certificate, roots *x509.CertPool, host string, now time.Time, limit time.Duration) (*x509.Certificate, error) {
	if roots == nil {
		// x509 would take the system's pool.
		return nil, errors.New("no CA pool to verify against")
	}
	if len(certs) == 0 {
		return nil, errors.New("the server presented no certificate")
	}
	leaf := certs[0]
	inter := x509.NewCertPool()
	for _, ic := range certs[1:] {
		inter.AddCert(ic)
	}
	at, expired := now, now.After(leaf.NotAfter)
	if expired {
		at = leaf.NotAfter
	}
	chains, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter, DNSName: host, CurrentTime: at,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	if err != nil {
		return nil, err
	}
	if !expired {
		return leaf, nil
	}
	if limit > 0 && now.Sub(leaf.NotAfter) > limit {
		return nil, fmt.Errorf("the certificate of %s expired at %s, more than %s ago: no transfer is sent to it", host,
			leaf.NotAfter.UTC().Format(time.RFC3339), days(limit))
	}
	for _, chain := range chains {
		valid := true
		for _, ic := range chain[1:] {
			if now.Before(ic.NotBefore) || now.After(ic.NotAfter) {
				valid = false
				break
			}
		}
		if valid {
			return leaf, nil
		}
	}
	return nil, fmt.Errorf("the certificate of %s expired at %s, and no chain for it is valid now", host,
		leaf.NotAfter.UTC().Format(time.RFC3339))
}

// days is d in whole days, as messages say it.
func days(d time.Duration) string {
	if n := int(d / (24 * time.Hour)); n != 1 {
		return fmt.Sprintf("%d days", n)
	}
	return "1 day"
}
