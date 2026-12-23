package traffic

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

func init() {
	Register("proxy", func(d Deps) (Backend, error) { return NewProxy(d.Healthy), nil })
}

// Proxy is the backend for a front-door reverse proxy. Announcing only
// records state; the proxy learns of it by health-checking GET /leader on
// every node and routing to whichever answers 200.
//
// The endpoint is unauthenticated and read-only on purpose: a proxy's
// health check cannot carry the cluster token, and the response reveals
// nothing beyond which node is serving.
type Proxy struct {
	healthy func() bool

	mu        sync.RWMutex
	announced bool
	leader    Leader
	// mayServe, when set, must also say yes for a 200: in automatic mode,
	// whether the serving lease lets Synapse run now (design D39).
	mayServe func() bool
}

// SetMayServe makes GET /leader answer 200 only while f also says yes, asked
// at every request.
func (p *Proxy) SetMayServe(f func() bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mayServe = f
}

// NewProxy returns a proxy backend. healthy reports whether the local
// Synapse is healthy; a nil healthy is treated as always unhealthy so a
// wiring mistake fails closed.
func NewProxy(healthy func() bool) *Proxy {
	if healthy == nil {
		healthy = func() bool { return false }
	}
	return &Proxy{healthy: healthy}
}

// Name implements Backend.
func (p *Proxy) Name() string { return "proxy" }

// Announce implements Backend.
func (p *Proxy) Announce(_ context.Context, l Leader) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.announced = true
	p.leader = l
	return nil
}

// Withdraw implements Backend.
func (p *Proxy) Withdraw(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.announced = false
	p.leader = Leader{}
	return nil
}

// ReadLeader implements Backend. The proxy keeps no record outside this
// node, so it never has an answer.
func (p *Proxy) ReadLeader(context.Context) (Leader, error) { return Leader{}, ErrNoRecord }

// Independent implements Backend.
func (p *Proxy) Independent() bool { return false }

// Handler serves GET /leader.
func (p *Proxy) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/leader", p.serveLeader)
	return mux
}

func (p *Proxy) serveLeader(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	p.mu.RLock()
	announced, l, mayServe := p.announced, p.leader, p.mayServe
	p.mu.RUnlock()

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if !announced {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprintln(w, "not leader")
		return
	}
	if mayServe != nil && !mayServe() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprintln(w, "not serving: the serving lease has ended")
		return
	}
	if !p.healthy() {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = fmt.Fprintln(w, "synapse unhealthy")
		return
	}
	w.Header().Set("X-Synha-Node", l.NodeID)
	w.Header().Set("X-Synha-Epoch", strconv.FormatUint(l.Epoch, 10))
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, "leader %s epoch %d\n", l.NodeID, l.Epoch)
}

// Serve runs the leader endpoint on addr until ctx is cancelled, then shuts
// down gracefully. It returns nil on a clean shutdown.
func (p *Proxy) Serve(ctx context.Context, addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           p.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return err
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
