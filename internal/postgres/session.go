package postgres

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// Session keeps one psql process running inside the Postgres container and
// runs queries through it, so a query costs a write and a read on an open
// stream instead of a container exec. On Podman every exec leaves helper
// processes alive for minutes, which an agent that queries every tick cannot
// afford.
//
// A Session serves one (container, database) pair and one query at a time.
// It is for single statements: psql reports success or failure of the last
// statement of a query, so a failure in an earlier statement of a
// multi-statement query would go unnoticed. It also carries session state
// (SET) from one query to the next, so statements that SET belong on the
// one-shot Exec path (see Manager.queryOnce).
//
// Framing. Each query is written as
//
//	<sql>;
//	\echo SYNHA_END_<nonce> :ERROR :SQLSTATE
//	\warn SYNHA_END_<nonce>
//
// where <nonce> is random per query. psql prints the result rows to stdout,
// then the \echo line (":ERROR" is "true" or "false", ":SQLSTATE" the code of
// the last statement), and writes any error text to stderr followed by the
// \warn line. The query returns when both sentinels have been seen. \warn
// needs psql 13 or newer.
//
// If ctx ends, the session is closed, so a stuck query cannot wedge the
// caller, and the next query opens a new one. If the stream ends because
// psql exited (Postgres stopped, container gone) the query fails and the
// next one reopens, after a backoff of 1s doubling to 30s (SetBackoffMax)
// when the new psql cannot even run a query: every attempt is an exec in the
// container, and on Podman each one leaves helper processes behind for
// minutes. The sessions of one Manager share the backoff (one server for
// all of them). ResetBackoff ends the backoff, for when the caller knows the
// server is back. The container ID is passed on every query, so a recreated
// container is picked up at once.
type Session struct {
	streamer engine.Streamer
	user, db string

	// sem is the session's lock, a channel so that a caller waiting for
	// another's query gives up when its own context ends.
	sem        chan struct{}
	cur        *psqlConn
	curID      string
	backoff    time.Duration
	backoffMax time.Duration
	nextTry    time.Time
	lastErr    error
	now        func() time.Time
	// reset asks the next query to forget the backoff.
	reset atomic.Bool
	// shared, when set, is the backoff of every session to the same
	// Postgres (a Manager's): one that cannot run a query holds the others'
	// attempts too, since the server is down for all of them.
	shared *sharedBackoff
}

// sharedBackoff is the backoff the sessions of one Manager share.
type sharedBackoff struct {
	mu    sync.Mutex
	id    string
	until time.Time
	err   error
}

func (b *sharedBackoff) held(id string, now time.Time) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil && b.id == id && now.Before(b.until) {
		return b.err
	}
	return nil
}

func (b *sharedBackoff) set(id string, until time.Time, err error) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.id != id || until.After(b.until) {
		b.id, b.until, b.err = id, until, err
	}
}

func (b *sharedBackoff) clear() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.until, b.err = time.Time{}, nil
}

// Backoff bounds for reopening a session that cannot run a query.
const (
	sessionBackoffMin = time.Second
	sessionBackoffMax = 30 * time.Second
	maxResult         = 16 << 20
	// sessionQueryMax bounds a query whose caller set no deadline.
	sessionQueryMax = 5 * time.Minute
)

// NewSession returns a Session running psql as user against database db.
func NewSession(s engine.Streamer, user, db string) *Session {
	return &Session{streamer: s, user: user, db: db, now: time.Now, sem: make(chan struct{}, 1), backoffMax: sessionBackoffMax}
}

// SetBackoffMax sets the longest wait between two attempts to open a session
// that cannot run a query (default 30s). Call it before the first query.
func (s *Session) SetBackoffMax(d time.Duration) {
	s.backoffMax = max(d, sessionBackoffMin)
}

// ResetBackoff makes the next query try at once, without waiting for it.
func (s *Session) ResetBackoff() { s.reset.Store(true) }

func (s *Session) lock(ctx context.Context) error {
	select {
	case s.sem <- struct{}{}:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for the session's previous query: %w", ctx.Err())
	}
}

func (s *Session) unlock() { <-s.sem }

type psqlConn struct {
	sess   engine.StreamSession
	out    chan string
	errs   chan string
	dead   chan struct{} // closed when stdout ends
	quit   chan struct{}
	proven bool // has completed at least one query
	once   sync.Once
}

func (c *psqlConn) close() {
	c.once.Do(func() {
		close(c.quit)
		_ = c.sess.Close()
	})
}

func (c *psqlConn) isDead() bool {
	select {
	case <-c.dead:
		return true
	default:
		return false
	}
}

func pump(r io.Reader, ch chan<- string, quit <-chan struct{}, done chan<- struct{}) {
	defer close(ch)
	if done != nil {
		defer close(done)
	}
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadString('\n')
		if line != "" {
			select {
			case ch <- line:
			case <-quit:
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *Session) open(ctx context.Context, containerID string) (*psqlConn, error) {
	sess, err := s.streamer.ExecStream(ctx, containerID, engine.ExecOptions{
		Cmd: []string{"psql", "-X", "-q", "-At", "-F", fieldSep,
			"-v", "ON_ERROR_STOP=0", "-U", s.user, "-d", s.db},
	})
	if err != nil {
		return nil, fmt.Errorf("start psql session: %w", err)
	}
	c := &psqlConn{
		sess: sess,
		out:  make(chan string, 64),
		errs: make(chan string, 64),
		dead: make(chan struct{}),
		quit: make(chan struct{}),
	}
	go pump(sess.Stdout(), c.out, c.quit, c.dead)
	go pump(sess.Stderr(), c.errs, c.quit, nil)
	return c, nil
}

// drop discards the current connection. Caller holds the session's lock.
func (s *Session) drop() {
	if s.cur != nil {
		s.cur.close()
		s.cur = nil
	}
}

// fail records a failed attempt to get a working session and starts or
// extends the backoff. Caller holds the session's lock.
func (s *Session) fail(id string, err error) error {
	switch {
	case s.backoff == 0:
		s.backoff = sessionBackoffMin
	case s.backoff < s.backoffMax:
		s.backoff = min(s.backoff*2, s.backoffMax)
	}
	s.nextTry = s.now().Add(s.backoff)
	s.lastErr = err
	s.shared.set(id, s.nextTry, err)
	return err
}

// Close ends the session. A later Query opens a new one.
func (s *Session) Close() {
	s.sem <- struct{}{}
	defer s.unlock()
	s.drop()
}

// Query runs one SQL statement in the container with the given ID and
// returns psql's output with trailing newlines trimmed, exactly as
// Manager.queryDB does for the exec path.
func (s *Session) Query(ctx context.Context, containerID, sql string) (string, error) {
	if err := s.lock(ctx); err != nil {
		return "", err
	}
	defer s.unlock()

	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.reset.Swap(false) {
		s.backoff, s.nextTry, s.lastErr = 0, time.Time{}, nil
		s.shared.clear()
	}
	// A query whose sentinel never arrives (psql waiting inside an
	// unterminated quote, say) would otherwise hold the session, and the
	// agent, forever when the caller set no deadline.
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, sessionQueryMax)
		defer cancel()
	}
	if s.cur != nil && (s.curID != containerID || s.cur.isDead()) {
		if s.curID != containerID {
			s.backoff, s.nextTry, s.lastErr = 0, time.Time{}, nil
		}
		s.drop()
	}
	if s.cur == nil {
		if s.now().Before(s.nextTry) && s.lastErr != nil {
			return "", s.lastErr
		}
		if err := s.shared.held(containerID, s.now()); err != nil {
			return "", err
		}
		c, err := s.open(ctx, containerID)
		if err != nil {
			return "", s.fail(containerID, err)
		}
		s.cur, s.curID = c, containerID
	}
	c := s.cur

	// A deadline or cancellation closes the connection under the blocked
	// write or read.
	stop := context.AfterFunc(ctx, c.close)
	out, err := s.run(c, sql)
	if !stop() || ctx.Err() != nil {
		s.drop()
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
	}
	var qerr *queryError
	switch {
	case err == nil:
		c.proven = true
		s.backoff, s.nextTry, s.lastErr = 0, time.Time{}, nil
		s.shared.clear()
		return out, nil
	case errors.As(err, &qerr):
		// The statement failed; the session is fine.
		c.proven = true
		s.backoff, s.nextTry, s.lastErr = 0, time.Time{}, nil
		s.shared.clear()
		return "", err
	default:
		// The stream broke.
		s.drop()
		if c.proven {
			return "", err
		}
		return "", s.fail(containerID, err)
	}
}

// lostConnection are psql's messages for a session without a server.
var lostConnection = []string{
	"not connected to a database",
	"connection to the server was lost",
	"server closed the connection unexpectedly",
	"terminating connection",
	"no connection to the server",
}

// queryError is a statement that Postgres rejected.
type queryError struct{ msg string }

func (e *queryError) Error() string { return "psql: " + e.msg }

func (s *Session) run(c *psqlConn, sql string) (string, error) {
	var nb [8]byte
	if _, err := rand.Read(nb[:]); err != nil {
		return "", err
	}
	mark := "SYNHA_END_" + hex.EncodeToString(nb[:])

	sql = strings.TrimSpace(sql)
	if !strings.HasSuffix(sql, ";") {
		sql += "\n;" // on its own line, in case the SQL ends in a comment
	}
	script := sql + "\n\\echo " + mark + " :ERROR :SQLSTATE\n\\warn " + mark + "\n"
	if _, err := io.WriteString(c.sess.Stdin(), script); err != nil {
		return "", s.ended(c, fmt.Errorf("write to psql: %w", err))
	}

	var result strings.Builder
	flags := ""
	for flags == "" {
		line, ok := <-c.out
		if !ok {
			return "", s.ended(c, io.EOF)
		}
		if rest, found := strings.CutPrefix(line, mark+" "); found {
			flags = strings.TrimSpace(rest)
			if flags == "" {
				flags = "?"
			}
			break
		}
		if result.Len()+len(line) > maxResult {
			return "", errors.New("psql output is too large")
		}
		result.WriteString(line)
	}

	var stderr strings.Builder
	for {
		line, ok := <-c.errs
		if !ok {
			return "", s.ended(c, io.EOF)
		}
		if strings.HasPrefix(line, mark) {
			break
		}
		if stderr.Len() < 4096 {
			stderr.WriteString(line)
		}
	}

	if strings.HasPrefix(flags, "true") {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = "statement failed (SQLSTATE " + strings.TrimSpace(strings.TrimPrefix(flags, "true")) + ")"
		}
		// psql outlives its connection: after the server restarts inside
		// a running container it stays up, disconnected, and fails every
		// statement. That is a broken session, not a rejected statement.
		for _, lost := range lostConnection {
			if strings.Contains(msg, lost) {
				return "", fmt.Errorf("psql session lost its connection: %s", msg)
			}
		}
		return "", &queryError{msg: msg}
	}
	return strings.TrimRight(result.String(), "\n"), nil
}

// ended builds the error for a stream that ended mid-query, including
// whatever psql said on stderr before it exited.
func (s *Session) ended(c *psqlConn, cause error) error {
	var msg strings.Builder
	timeout := time.After(2 * time.Second)
loop:
	for {
		select {
		case line, ok := <-c.errs:
			if !ok {
				break loop
			}
			if msg.Len() < 4096 {
				msg.WriteString(line)
			}
		case <-timeout:
			break loop
		}
	}
	if m := strings.TrimSpace(msg.String()); m != "" {
		return fmt.Errorf("psql session ended: %s", m)
	}
	return fmt.Errorf("psql session ended: %w", cause)
}
