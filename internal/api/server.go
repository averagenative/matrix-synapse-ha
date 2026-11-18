package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// maxBody bounds request bodies. Every legitimate request is tiny.
const maxBody = 1 << 20

// Server routes authenticated peer API requests. Every route registered
// with Handle is behind the bearer-token check, so a caller adding a route
// cannot forget it.
type Server struct {
	token string

	mu     sync.RWMutex
	routes map[string]map[string]http.Handler // path -> method -> handler
}

// NewPeerHandler returns a Server with GET /v1/state and POST /v1/demote
// registered. Add further authenticated routes with Handle.
func NewPeerHandler(token string, node Node) *Server {
	s := &Server{token: token, routes: map[string]map[string]http.Handler{}}
	s.Handle("GET /v1/state", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st, err := node.State(r.Context())
		if err != nil {
			WriteError(w, statusOf(err), err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, st)
	}))
	s.Handle("POST /v1/demote", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req DemoteRequest
		if !DecodeJSON(w, r, &req) {
			return
		}
		st, err := node.Demote(r.Context(), req)
		if err != nil {
			WriteError(w, statusOf(err), err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, st)
	}))
	return s
}

// Handle registers h for a pattern of the form "METHOD /path". Exact paths
// only. It panics on a malformed or duplicate pattern, which is a
// programming error.
func (s *Server) Handle(pattern string, h http.Handler) {
	method, path, ok := strings.Cut(pattern, " ")
	if !ok || method == "" || !strings.HasPrefix(path, "/") {
		panic("api: pattern must be \"METHOD /path\": " + pattern)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.routes[path] == nil {
		s.routes[path] = map[string]http.Handler{}
	}
	if _, dup := s.routes[path][method]; dup {
		panic("api: route registered twice: " + pattern)
	}
	s.routes[path][method] = h
}

// ServeHTTP implements http.Handler. Authentication comes before routing so
// an unauthenticated caller learns nothing about which routes exist.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	const prefix = "Bearer "
	auth := r.Header.Get("Authorization")
	if s.token == "" || !strings.HasPrefix(auth, prefix) || !tokenEqual(auth[len(prefix):], s.token) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		WriteError(w, http.StatusUnauthorized, "missing or invalid bearer token")
		return
	}
	s.mu.RLock()
	methods, found := s.routes[r.URL.Path]
	s.mu.RUnlock()
	if !found {
		WriteError(w, http.StatusNotFound, "no such endpoint")
		return
	}
	h, ok := methods[r.Method]
	if !ok {
		allowed := make([]string, 0, len(methods))
		for m := range methods {
			allowed = append(allowed, m)
		}
		w.Header().Set("Allow", strings.Join(allowed, ", "))
		WriteError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	h.ServeHTTP(w, r)
}

// WriteJSON writes v as a JSON response.
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// WriteError writes {"error": msg}.
func WriteError(w http.ResponseWriter, status int, msg string) {
	WriteJSON(w, status, errorBody{Error: msg})
}

// WriteErrorCode writes {"error": msg, "code": code}; the client returns
// code in Error.Code.
func WriteErrorCode(w http.ResponseWriter, status int, code, msg string) {
	WriteJSON(w, status, errorBody{Error: msg, Code: code})
}

// DecodeJSON reads a size-limited JSON body into dst, rejecting unknown
// fields and trailing data. On failure it writes the error response and
// returns false.
func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	err := dec.Decode(dst)
	if err == nil {
		if _, terr := dec.Token(); !errors.Is(terr, io.EOF) {
			err = errors.New("unexpected data after JSON body")
			if terr != nil {
				err = terr
			}
		}
	}
	if err == nil {
		return true
	}
	var tooBig *http.MaxBytesError
	if errors.As(err, &tooBig) {
		WriteError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body exceeds %d bytes", maxBody))
		return false
	}
	WriteError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
	return false
}

// Serve runs h on a TCP address until ctx is cancelled, then shuts down
// gracefully. It returns nil on a clean shutdown. When h is a TLSSplitter
// that offers TLS, connections that start with a TLS handshake go to its TLS
// handler and the rest to h.
func Serve(ctx context.Context, addr string, h http.Handler) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	if sp, ok := h.(TLSSplitter); ok {
		if cfg, th := sp.TLSSplit(); cfg != nil && th != nil {
			return serve(ctx, newSniffListener(ln, cfg), splitHandler{plain: h, tls: th})
		}
	}
	return serve(ctx, ln, h)
}

// ServeUnix runs h on a Unix socket with mode 0600 until ctx is cancelled.
// It creates the parent directory (0700) and replaces a stale socket file,
// but refuses if something is still listening on it or if the path is not a
// socket. The socket file is removed on shutdown.
func ServeUnix(ctx context.Context, path string, h http.Handler) error {
	if err := os.MkdirAll(dirOf(path), 0o700); err != nil {
		return fmt.Errorf("create socket directory: %w", err)
	}
	if err := clearStaleSocket(path); err != nil {
		return err
	}
	ln, err := net.Listen("unix", path)
	if err != nil {
		return fmt.Errorf("listen %s: %w", path, err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = ln.Close()
		return fmt.Errorf("chmod socket: %w", err)
	}
	err = serve(ctx, ln, h)
	if rerr := os.Remove(path); rerr != nil && !errors.Is(rerr, os.ErrNotExist) && err == nil {
		err = rerr
	}
	return err
}

func dirOf(path string) string {
	if i := strings.LastIndexByte(path, '/'); i > 0 {
		return path[:i]
	} else if i == 0 {
		return "/"
	}
	return "."
}

func clearStaleSocket(path string) error {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect %s: %w", path, err)
	}
	if fi.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("%s exists and is not a socket; refusing to remove it", path)
	}
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("another process is already listening on %s", path)
	}
	if err := os.Remove(path); err != nil {
		return fmt.Errorf("remove stale socket: %w", err)
	}
	return nil
}

func serve(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
		return err
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
