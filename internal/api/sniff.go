package api

import (
	"bufio"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"time"
)

// TLSSplitter is implemented by a handler that also serves TLS on the same
// port. Serve then looks at the first byte of every connection: a TLS
// handshake (0x16) goes to the TLS handler, anything else to the handler
// itself, as before. Enrolment in automatic mode uses this, so that the
// joining node can verify the issuing node's certificate before it sends its
// join token, while a manual-mode agent on the other node keeps reaching the
// plain HTTP peer API on the same address.
type TLSSplitter interface {
	http.Handler
	// TLSSplit returns the TLS configuration and handler, or a nil
	// configuration when this handler serves no TLS.
	TLSSplit() (*tls.Config, http.Handler)
}

// sniffTimeout bounds the wait for a connection's first byte.
const sniffTimeout = 10 * time.Second

// tlsRecordHandshake is the first byte of a TLS ClientHello.
const tlsRecordHandshake = 0x16

// splitHandler routes a request by whether it arrived over TLS.
type splitHandler struct {
	plain, tls http.Handler
}

func (h splitHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.TLS != nil {
		h.tls.ServeHTTP(w, r)
		return
	}
	h.plain.ServeHTTP(w, r)
}

// sniffListener classifies accepted connections in their own goroutines, so
// that a client that sends nothing cannot hold up Accept.
type sniffListener struct {
	net.Listener
	cfg   *tls.Config
	conns chan net.Conn
	errc  chan error
	done  chan struct{}
	once  sync.Once
}

func newSniffListener(ln net.Listener, cfg *tls.Config) *sniffListener {
	s := &sniffListener{Listener: ln, cfg: cfg, conns: make(chan net.Conn), errc: make(chan error, 1), done: make(chan struct{})}
	go s.loop()
	return s
}

func (s *sniffListener) loop() {
	backoff := 5 * time.Millisecond
	for {
		c, err := s.Listener.Accept()
		if err != nil {
			// Hand every error to Accept, where http.Server decides: it
			// retries a temporary one (too many open files) and stops on
			// anything else, closing this listener.
			select {
			case s.errc <- err:
			case <-s.done:
				return
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			time.Sleep(backoff)
			backoff = min(2*backoff, time.Second)
			continue
		}
		backoff = 5 * time.Millisecond
		go s.classify(c)
	}
}

func (s *sniffListener) classify(c net.Conn) {
	_ = c.SetReadDeadline(time.Now().Add(sniffTimeout))
	br := bufio.NewReaderSize(c, 1)
	first, err := br.Peek(1)
	_ = c.SetReadDeadline(time.Time{})
	if err != nil {
		_ = c.Close()
		return
	}
	var out net.Conn = &peekedConn{Conn: c, r: br}
	if first[0] == tlsRecordHandshake {
		out = tls.Server(out, s.cfg)
	}
	select {
	case s.conns <- out:
	case <-s.done:
		_ = out.Close()
	}
}

func (s *sniffListener) Accept() (net.Conn, error) {
	select {
	case c := <-s.conns:
		return c, nil
	case err := <-s.errc:
		return nil, err
	case <-s.done:
		return nil, net.ErrClosed
	}
}

func (s *sniffListener) Close() error {
	s.once.Do(func() { close(s.done) })
	return s.Listener.Close()
}

// peekedConn replays the bytes the sniffer read.
type peekedConn struct {
	net.Conn
	r *bufio.Reader
}

func (c *peekedConn) Read(p []byte) (int, error) { return c.r.Read(p) }
