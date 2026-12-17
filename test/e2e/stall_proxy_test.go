//go:build e2e

package e2e

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// stallProxy stands between an agent and its container engine's socket: it
// passes every byte on until stall(true), after which it accepts connections
// and reads requests but forwards nothing in either direction, as an engine
// API that does not answer (the Podman API stall of seq-final-deg, design
// D39); stall(false) lets everything held through.
type stallProxy struct {
	path, upstream string
	ln             net.Listener

	mu      sync.Mutex
	cond    *sync.Cond
	stalled bool
	closed  bool
	conns   map[net.Conn]struct{}
}

// startStallProxy listens on a short path of its own (a unix socket path is
// at most 107 bytes) and forwards to upstream.
func startStallProxy(t *testing.T, name, upstream string) *stallProxy {
	t.Helper()
	dir, err := os.MkdirTemp("", "synha-e2e-eng")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name+".sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatalf("engine proxy: %v", err)
	}
	// The agent's container runs as root, which is this user in a rootless
	// engine, or root.
	if err := os.Chmod(path, 0o666); err != nil {
		t.Fatal(err)
	}
	p := &stallProxy{path: path, upstream: upstream, ln: ln, conns: map[net.Conn]struct{}{}}
	p.cond = sync.NewCond(&p.mu)
	go p.serve()
	t.Cleanup(func() {
		p.close()
		_ = os.RemoveAll(dir)
	})
	return p
}

func (p *stallProxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.handle(c)
	}
}

func (p *stallProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		_ = c.Close()
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *stallProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

// open blocks while the proxy stalls; false once it is closed.
func (p *stallProxy) open() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.stalled && !p.closed {
		p.cond.Wait()
	}
	return !p.closed
}

func (p *stallProxy) handle(c net.Conn) {
	if !p.track(c) {
		return
	}
	defer p.untrack(c)
	if !p.open() {
		return
	}
	u, err := net.Dial("unix", p.upstream)
	if err != nil {
		return
	}
	if !p.track(u) {
		return
	}
	defer p.untrack(u)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); p.pipe(u, c) }()
	go func() { defer wg.Done(); p.pipe(c, u) }()
	wg.Wait()
}

// pipe copies src to dst, holding each chunk while the proxy stalls.
func (p *stallProxy) pipe(dst, src net.Conn) {
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if !p.open() {
				break
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				break
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if cw, ok := dst.(interface{ CloseWrite() error }); ok {
					_ = cw.CloseWrite()
					return
				}
			}
			break
		}
	}
	_ = dst.Close()
	_ = src.Close()
}

func (p *stallProxy) stall(on bool) {
	p.mu.Lock()
	p.stalled = on
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *stallProxy) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.cond.Broadcast()
	conns := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	_ = p.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
}

// The proxy passes requests on, holds them while it stalls, and lets them
// through afterwards. No containers.
func TestStallProxy(t *testing.T) {
	dir := t.TempDir()
	up := filepath.Join(dir, "up.sock")
	ln, err := net.Listen("unix", up)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "pong") }),
		ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()
	p := startStallProxy(t, "t", up)
	client := func(timeout time.Duration) *http.Client {
		return &http.Client{Timeout: timeout, Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", p.path)
			}}}
	}
	get := func(c *http.Client) (string, error) {
		r, err := c.Get("http://engine/ping")
		if err != nil {
			return "", err
		}
		defer r.Body.Close()
		b, err := io.ReadAll(r.Body)
		return string(b), err
	}
	keep := client(5 * time.Second) // keeps its connection open
	if s, err := get(keep); err != nil || s != "pong" {
		t.Fatalf("%q %v", s, err)
	}
	p.stall(true)
	if _, err := get(client(300 * time.Millisecond)); err == nil {
		t.Fatal("a new connection was answered while the proxy stalls")
	}
	if _, err := get(client(300 * time.Millisecond)); err == nil {
		t.Fatal("answered while the proxy stalls")
	}
	held := make(chan error, 1)
	go func() {
		s, err := get(keep)
		if err == nil && s != "pong" {
			err = errors.New("got " + s)
		}
		held <- err
	}()
	select {
	case err := <-held:
		t.Fatalf("a request on an open connection returned while the proxy stalls: %v", err)
	case <-time.After(500 * time.Millisecond):
	}
	p.stall(false)
	if err := <-held; err != nil {
		t.Fatal(err)
	}
	if s, err := get(client(5 * time.Second)); err != nil || s != "pong" {
		t.Fatalf("%q %v", s, err)
	}
}
