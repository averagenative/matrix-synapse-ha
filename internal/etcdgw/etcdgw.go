// Package etcdgw is a small client for etcd's v3 JSON gateway (the gRPC-gateway
// HTTP API under /v3/...), using only the standard library.
//
// On the wire, keys and values are base64 strings and int64/uint64 fields are
// JSON strings. This package hides both details.
//
// Reads are linearizable (the "serializable" flag is never set). Writes are
// single conditional transactions. The client does not use authentication,
// leases or watches.
//
// A write that fails after its request may have reached a member is not sent
// to another one: its outcome is unknown until the key is read again. One
// that certainly was not applied says so (NotApplied): etcd refused it (the
// NOSPACE alarm, for one, or "unhealthy cluster" for a membership change),
// or no attempt ever had a connection to send it on. A refusal is not sent
// to another member either: the caller decides.
//
// Every answer carries the etcd cluster's ID. A client told which cluster it
// belongs to (SetCluster) does not take an answer from another one: a read
// tries the next endpoint, and when only other clusters answer it fails with
// a ClusterMismatchError; a write that another cluster answered fails with
// one at once, since it may have been applied there.
//
// Choosing an endpoint. A request goes first to the endpoint that last
// answered, then to the others in order, and last to those that failed
// within endpointCooldown without an answer (refused the connection, hung,
// cut off) or answered for another cluster, and have not answered since: one
// member that is down, hung or still starting costs at most one attempt per
// cooldown, not one per request. Every endpoint is still tried when the others fail. Each attempt
// is bounded by the client's request timeout (or WithAttemptTimeout's), and
// the first one also by half of what is left of the caller's deadline, so
// that a request always reaches a second member within its budget. Reads stay linearizable whatever happens: the client never
// sets the serializable flag, so a member without a leader answers with an
// error and the next one is asked.
package etcdgw

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// maxBody bounds how much of a response the client reads.
const maxBody = 4 << 20

// endpointCooldown is how long an endpoint that failed is tried after the
// others, unless it answers meanwhile.
const endpointCooldown = 10 * time.Second

// minAttempt is the least time an attempt gets when the caller's deadline is
// split between endpoints.
const minAttempt = 100 * time.Millisecond

// Client talks to an etcd cluster through the v3 JSON gateway.
type Client struct {
	endpoints []string
	timeout   time.Duration
	hc        *http.Client
	// tls is the configuration New was given (nil for plain HTTP); the
	// certificate probe and the transfer to a leader whose certificate has
	// expired build their own from it (certs.go).
	tls *tls.Config
	// cur is the index of the endpoint that last worked.
	cur atomic.Int64
	// failed[i] is when endpoint i last failed, as nanoseconds since base
	// plus one; 0 when it has answered since (or never failed).
	failed []atomic.Int64
	base   time.Time
	// cluster is the ID of the cluster whose answers count; 0 for any.
	cluster atomic.Uint64
}

// Header is the header etcd puts on every answer.
type Header struct {
	ClusterID uint64
	MemberID  uint64
	Revision  int64
}

type wireHeader struct {
	Header struct {
		ClusterID juint `json:"cluster_id"`
		MemberID  juint `json:"member_id"`
		Revision  jint  `json:"revision"`
	} `json:"header"`
}

func parseHeader(data []byte) Header {
	var w wireHeader
	if json.Unmarshal(data, &w) != nil {
		return Header{}
	}
	return Header{ClusterID: uint64(w.Header.ClusterID), MemberID: uint64(w.Header.MemberID), Revision: int64(w.Header.Revision)}
}

// SetCluster makes the client take answers from the etcd cluster with this
// ID only; 0 takes any.
func (c *Client) SetCluster(id uint64) { c.cluster.Store(id) }

// ClusterMismatchError is an answer from another etcd cluster than the one
// the client was told about: that cluster's data is not this one's.
type ClusterMismatchError struct {
	Endpoint  string
	Want, Got uint64
}

func (e *ClusterMismatchError) Error() string {
	return fmt.Sprintf("%s answers for etcd cluster %d, not %d", e.Endpoint, e.Got, e.Want)
}

// New returns a client for the given endpoints (for example "https://100.64.0.1:2379").
// tlsConfig may be nil for plain HTTP (tests). timeout bounds each request to one endpoint.
func New(endpoints []string, tlsConfig *tls.Config, timeout time.Duration) *Client {
	eps := make([]string, 0, len(endpoints))
	for _, e := range endpoints {
		eps = append(eps, strings.TrimRight(e, "/"))
	}
	tr := &http.Transport{
		TLSClientConfig:     tlsConfig,
		MaxIdleConnsPerHost: 2,
		IdleConnTimeout:     30 * time.Second,
		// Every request's context bounds its dial too; this cap only lets
		// a status probe (statusProbeTimeout) dial for as long as it may.
		DialContext: (&net.Dialer{Timeout: max(timeout, statusProbeTimeout)}).DialContext,
	}
	return &Client{
		endpoints: eps,
		timeout:   timeout,
		hc:        &http.Client{Transport: tr},
		tls:       tlsConfig,
		failed:    make([]atomic.Int64, len(eps)),
		base:      time.Now(),
	}
}

func (c *Client) clock() int64 { return int64(time.Since(c.base)) + 1 }

// order is the order in which a request tries the endpoints: the one that
// last answered, then the others, then those that failed within
// endpointCooldown and have not answered since.
func (c *Client) order() []int {
	n := len(c.endpoints)
	start := int(c.cur.Load())
	now := c.clock()
	out := make([]int, 0, n)
	var cooling []int
	for i := range n {
		idx := (start + i) % n
		if f := c.failed[idx].Load(); f != 0 && now-f < int64(endpointCooldown) {
			cooling = append(cooling, idx)
			continue
		}
		out = append(out, idx)
	}
	return append(out, cooling...)
}

// jint is an int64 that the gateway renders as a JSON string but that also
// accepts a bare number.
type jint int64

func (j *jint) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	if s == "" || s == "null" {
		*j = 0
		return nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("bad int64 %q: %w", s, err)
	}
	*j = jint(n)
	return nil
}

// juint is the unsigned counterpart of jint.
type juint uint64

func (j *juint) UnmarshalJSON(b []byte) error {
	s := strings.Trim(strings.TrimSpace(string(b)), `"`)
	if s == "" || s == "null" {
		*j = 0
		return nil
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return fmt.Errorf("bad uint64 %q: %w", s, err)
	}
	*j = juint(n)
	return nil
}

// apiError is an error reported by etcd (or the gateway) in a response body.
type apiError struct {
	status int
	msg    string
}

func (e *apiError) Error() string { return fmt.Sprintf("etcd returned HTTP %d: %s", e.status, e.msg) }

// errorBody is the gateway's error JSON.
type errorBody struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	Code    int    `json:"code"`
}

func describeBody(b []byte) string {
	var eb errorBody
	if json.Unmarshal(b, &eb) == nil {
		if eb.Message != "" {
			return eb.Message
		}
		if eb.Error != "" {
			return eb.Error
		}
	}
	s := strings.TrimSpace(string(b))
	if len(s) > 200 {
		s = s[:200] + "..."
	}
	if s == "" {
		return "(empty body)"
	}
	return s
}

// attemptKind classifies a failed attempt on one endpoint.
type attemptKind int

const (
	// notSent: the request certainly never reached a server (no connection
	// was had for it).
	notSent attemptKind = iota
	// maybeSent: the request may have reached the server and been applied.
	maybeSent
	// refused: etcd answered that it did not carry the request out (HTTP
	// 4xx: no space, too many requests, a request too large or malformed;
	// and the 503 "unhealthy cluster" of a membership change, which etcd
	// gives before it proposes anything).
	refused
)

// notAppliedError marks an error that proves a write was not applied.
type notAppliedError struct{ err error }

func (e notAppliedError) Error() string { return e.err.Error() }
func (e notAppliedError) Unwrap() error { return e.err }

// NotApplied reports whether err, from a write, proves that the write was
// not applied: etcd answered that it refused it (the NOSPACE alarm, too many
// requests, a request too large or malformed, a membership change refused as
// "unhealthy cluster"), or no attempt ever had a connection to send it on.
// Any other failure may have been applied.
func NotApplied(err error) bool {
	var na notAppliedError
	return errors.As(err, &na)
}

// MarkNotApplied marks err as the failure of a write known not to have been
// applied, as NotApplied reports it; for stand-ins of this client.
func MarkNotApplied(err error) error { return notAppliedError{err} }

// refusal reports whether an HTTP status from the gateway says that etcd
// did not carry the request out. The gateway answers a gRPC error with a
// 4xx when the request was rejected before it was applied (InvalidArgument,
// FailedPrecondition, OutOfRange: 400 or 412; Unauthenticated 401;
// PermissionDenied 403; NotFound 404; ResourceExhausted, which is NOSPACE and
// too-many-requests, 429). Canceled (408 or 499) and Aborted or AlreadyExists
// (409) are not taken as proof.
func refusal(status int) bool {
	return status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusConflict && status != 499
}

type attemptKey struct{}

// WithAttemptTimeout bounds each endpoint attempt of the requests made with
// the returned context to d, when that is shorter than the client's own
// request timeout: a caller with a short budget can then try more than one
// endpoint within it, so that one hung member is not taken for an
// unreadable store.
func WithAttemptTimeout(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, attemptKey{}, d)
}

// post sends one POST to one endpoint and returns the body of a 2xx reply.
// retry reports whether the caller may try another endpoint. split is set
// for the first attempt of a request that has other endpoints to try: it
// must have its connection within half of what is left of the deadline
// (attemptTimeout), or it is given up as never sent; once connected it has
// the whole attempt timeout, so that a member that answers slowly is not cut
// short (a write cut short would be in doubt).
func (c *Client) post(ctx context.Context, endpoint, path string, body []byte, split bool) (resp []byte, retry bool, kind attemptKind, err error) {
	var connectBy time.Duration
	if split {
		connectBy = c.attemptTimeout(ctx, true)
	}
	return c.postWithin(ctx, c.attemptTimeout(ctx, false), connectBy, endpoint, path, body)
}

// attemptTimeout bounds one attempt: the client's request timeout, or
// WithAttemptTimeout's when shorter, and, with split, half of what is left
// of ctx's deadline (at least minAttempt): the time by which the first
// attempt of a write must have its connection (post), so that one endpoint
// that cannot be reached never takes the whole budget. Later attempts keep
// the whole timeout (ctx still bounds them): one member that answers slowly
// is not cut short because another refused at once.
func (c *Client) attemptTimeout(ctx context.Context, split bool) time.Duration {
	timeout := c.timeout
	if d, ok := ctx.Value(attemptKey{}).(time.Duration); ok && d > 0 && d < timeout {
		timeout = d
	}
	if dl, ok := ctx.Deadline(); ok && split {
		if half := max(time.Until(dl)/2, minAttempt); half < timeout {
			timeout = half
		}
	}
	return timeout
}

// postWithin is post with its own request timeout, and, when connectBy is
// not zero, a time by which it must have its connection.
func (c *Client) postWithin(ctx context.Context, timeout, connectBy time.Duration, endpoint, path string, body []byte) (resp []byte, retry bool, kind attemptKind, err error) {
	return postVia(ctx, c.hc, timeout, connectBy, endpoint, path, body)
}

// postVia is postWithin over the HTTP client hc.
func postVia(ctx context.Context, hc *http.Client, timeout, connectBy time.Duration, endpoint, path string, body []byte) (resp []byte, retry bool, kind attemptKind, err error) {
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// A request that never had a connection (the dial was refused or timed
	// out, the TLS handshake hung, the name did not resolve) certainly did
	// not reach a server, so even a write may go to another endpoint. The
	// transport reports the connection (GotConn) before it writes a byte of
	// the request; once it has one, the request may have arrived. (Whether
	// it was written is no proof: the transport reports that before its
	// final flush, and writes a large body straight through.)
	var connected atomic.Bool
	rctx = httptrace.WithClientTrace(rctx, &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { connected.Store(true) },
	})
	if connectBy > 0 && connectBy < timeout {
		t := time.AfterFunc(connectBy, func() {
			if !connected.Load() {
				cancel()
			}
		})
		defer t.Stop()
	}
	req, err := http.NewRequestWithContext(rctx, http.MethodPost, endpoint+path, bytes.NewReader(body))
	if err != nil {
		return nil, false, notSent, err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := hc.Do(req)
	if err != nil {
		if !connected.Load() {
			return nil, true, notSent, err
		}
		return nil, true, maybeSent, err
	}
	defer func() { _ = res.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(res.Body, maxBody))
	if err != nil {
		return nil, true, maybeSent, fmt.Errorf("reading response: %w", err)
	}
	switch {
	case res.StatusCode >= 200 && res.StatusCode < 300:
		return data, false, notSent, nil
	case res.StatusCode == http.StatusServiceUnavailable && describeBody(data) == unhealthyCluster:
		// etcd gives "unhealthy cluster" only before it proposes anything
		// (UnhealthyCluster): a refusal, not a 5xx whose write may have
		// landed. Whether to ask another member is the caller's choice
		// (`synha auto member replace` does), so the request ends here.
		return nil, false, refused, &apiError{res.StatusCode, describeBody(data)}
	case res.StatusCode >= 500:
		return nil, true, maybeSent, &apiError{res.StatusCode, describeBody(data)}
	case refusal(res.StatusCode):
		return nil, false, refused, &apiError{res.StatusCode, describeBody(data)}
	default:
		return nil, false, maybeSent, &apiError{res.StatusCode, describeBody(data)}
	}
}

// do posts to the endpoints in order (see order), starting from the one that
// last worked. A read (idempotent) overlaps its attempts (doHedged). A write
// tries one endpoint at a time, and any failure after the request may have
// been sent ends it with an unknown-outcome error instead of trying
// elsewhere. A failure is marked not applied (NotApplied) when no attempt
// may have been carried out: each one had no connection, or etcd refused it.
func (c *Client) do(ctx context.Context, path string, body []byte, idempotent bool) ([]byte, error) {
	if idempotent && len(c.endpoints) > 1 {
		return c.doHedged(ctx, path, body)
	}
	n := len(c.endpoints)
	if n == 0 {
		return nil, notAppliedError{errors.New("etcd: no endpoints configured")}
	}
	var tried []string
	var first *ClusterMismatchError
	// certain: no attempt so far may have been carried out.
	certain := true
	fail := func(err error) error {
		if certain {
			return notAppliedError{err}
		}
		return err
	}
	for i, idx := range c.order() {
		if err := ctx.Err(); err != nil {
			return nil, fail(fmt.Errorf("etcd %s: %w (tried: %s)", path, err, strings.Join(tried, "; ")))
		}
		ep := c.endpoints[idx]
		resp, retry, kind, err := c.post(ctx, ep, path, body, i == 0 && n > 1)
		if err == nil {
			want := c.cluster.Load()
			got := parseHeader(resp).ClusterID
			if want == 0 || got == want {
				c.cur.Store(int64(idx))
				c.failed[idx].Store(0)
				return resp, nil
			}
			c.failed[idx].Store(c.clock())
			certain = false
			mismatch := &ClusterMismatchError{Endpoint: ep, Want: want, Got: got}
			if !idempotent {
				return nil, fmt.Errorf("etcd %s: %w; the write may have been applied in that cluster", path, mismatch)
			}
			if first == nil {
				first = mismatch
			}
			tried = append(tried, mismatch.Error())
			continue
		}
		if kind == maybeSent {
			certain = false
		}
		if !retry {
			return nil, fail(fmt.Errorf("etcd %s via %s: %w", path, ep, err))
		}
		var ae *apiError
		if ctx.Err() == nil && !errors.As(err, &ae) {
			// No answer at all (refused, hung, cut off), and not for the
			// caller's deadline: the next requests try it last. A member
			// that answers 5xx (no leader yet, say) costs only a round trip.
			c.failed[idx].Store(c.clock())
		}
		if !idempotent && kind == maybeSent {
			return nil, fmt.Errorf("etcd %s via %s: outcome unknown, the write may or may not have been applied (re-read the key): %w", path, ep, err)
		}
		tried = append(tried, fmt.Sprintf("%s: %v", ep, err))
	}
	if first != nil {
		return nil, fmt.Errorf("etcd %s: no endpoint answered for etcd cluster %d (%s): %w", path, first.Want, strings.Join(tried, "; "), first)
	}
	return nil, fail(fmt.Errorf("etcd %s: all %d endpoints failed: %s", path, n, strings.Join(tried, "; ")))
}

// hedgeDelay is how long a read waits for an answer from one member before it
// asks the next one too: a quarter of the attempt timeout, or of what is left
// of the caller's deadline when that is shorter, and at least minAttempt.
// With three members all are asked within half the budget, and the one asked
// last still has the other half to answer.
func (c *Client) hedgeDelay(ctx context.Context) time.Duration {
	d := c.attemptTimeout(ctx, false)
	if dl, ok := ctx.Deadline(); ok {
		d = min(d, time.Until(dl))
	}
	return max(d/4, minAttempt)
}

// attemptResult is one attempt of a hedged read.
type attemptResult struct {
	idx   int
	resp  []byte
	retry bool
	err   error
}

// doHedged is do for a read. It asks the members in order (see order), and
// asks the next one as well when the ones asked so far have not answered
// within hedgeDelay, or at once when one fails; it never abandons an attempt
// that is still waiting, so a member that answers slowly is not cut short
// because another is asked, and one that is dead or hangs costs at most
// hedgeDelay. The first answer wins; the others are cancelled, and a member
// asked earlier than the winner that had not answered yet counts as failed
// (it is asked after the others for endpointCooldown). A refusal (HTTP 4xx)
// is an answer too. Reads are linearizable whichever member answers: the
// client never sets the serializable flag.
func (c *Client) doHedged(ctx context.Context, path string, body []byte) ([]byte, error) {
	order := c.order()
	actx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan attemptResult, len(order))
	timeout := c.attemptTimeout(ctx, false)
	next := 0
	// waiting: the members asked whose answer has not come in, in the order
	// they were asked.
	var waiting []int
	start := func() {
		idx := order[next]
		next++
		waiting = append(waiting, idx)
		go func() {
			resp, retry, _, err := c.postWithin(actx, timeout, 0, c.endpoints[idx], path, body)
			results <- attemptResult{idx: idx, resp: resp, retry: retry, err: err}
		}()
	}
	start()
	pending := 1
	hedge := time.NewTimer(c.hedgeDelay(ctx))
	defer hedge.Stop()
	var tried []string
	var first *ClusterMismatchError
	for pending > 0 {
		select {
		case <-hedge.C:
			if next < len(order) {
				start()
				pending++
				hedge.Reset(c.hedgeDelay(ctx))
			}
			continue
		case r := <-results:
			pending--
			ep := c.endpoints[r.idx]
			pos := slices.Index(waiting, r.idx)
			earlier := slices.Clone(waiting[:pos])
			waiting = slices.Delete(waiting, pos, pos+1)
			switch {
			case r.err == nil:
				want, got := c.cluster.Load(), parseHeader(r.resp).ClusterID
				if want == 0 || got == want {
					c.cur.Store(int64(r.idx))
					c.failed[r.idx].Store(0)
					for _, idx := range earlier {
						// Asked before the winner, and still silent.
						c.failed[idx].Store(c.clock())
					}
					return r.resp, nil
				}
				c.failed[r.idx].Store(c.clock())
				mismatch := &ClusterMismatchError{Endpoint: ep, Want: want, Got: got}
				if first == nil {
					first = mismatch
				}
				tried = append(tried, mismatch.Error())
			case !r.retry:
				return nil, fmt.Errorf("etcd %s via %s: %w", path, ep, r.err)
			default:
				var ae *apiError
				if ctx.Err() == nil && !errors.As(r.err, &ae) {
					// No answer at all (refused, hung, cut off), and not for
					// the caller's deadline: the next requests ask it last.
					c.failed[r.idx].Store(c.clock())
				}
				tried = append(tried, fmt.Sprintf("%s: %v", ep, r.err))
			}
			// That attempt is over without an answer that counts: the next
			// member is asked at once.
			if next < len(order) && ctx.Err() == nil {
				start()
				pending++
				hedge.Reset(c.hedgeDelay(ctx))
			}
		}
	}
	if first != nil {
		return nil, fmt.Errorf("etcd %s: no endpoint answered for etcd cluster %d (%s): %w", path, first.Want, strings.Join(tried, "; "), first)
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("etcd %s: %w (tried: %s)", path, err, strings.Join(tried, "; "))
	}
	return nil, fmt.Errorf("etcd %s: all %d endpoints failed: %s", path, len(order), strings.Join(tried, "; "))
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

// Get reads one key. found is false when the key does not exist. modRevision identifies this
// version of the key for PutIfRevision.
func (c *Client) Get(ctx context.Context, key string) (value []byte, modRevision int64, found bool, err error) {
	reqBody, err := json.Marshal(map[string]any{"key": b64([]byte(key)), "limit": "1"})
	if err != nil {
		return nil, 0, false, err
	}
	data, err := c.do(ctx, "/v3/kv/range", reqBody, true)
	if err != nil {
		return nil, 0, false, err
	}
	var r struct {
		KVs []struct {
			Key         string `json:"key"`
			Value       string `json:"value"`
			ModRevision jint   `json:"mod_revision"`
		} `json:"kvs"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, 0, false, fmt.Errorf("etcd range: bad response: %w", err)
	}
	if len(r.KVs) == 0 {
		return nil, 0, false, nil
	}
	kv := r.KVs[0]
	v, err := base64.StdEncoding.DecodeString(kv.Value)
	if err != nil {
		return nil, 0, false, fmt.Errorf("etcd range: bad value encoding: %w", err)
	}
	return v, int64(kv.ModRevision), true, nil
}

// PutIfRevision writes key=value only if the key's mod revision is still modRevision
// (0 means: only if the key does not exist). ok is false when the condition did not hold.
// It is one etcd transaction.
//
// If the request fails after it may have reached etcd, the error says the outcome is
// unknown and nothing is retried on another endpoint; the caller should re-read the key.
func (c *Client) PutIfRevision(ctx context.Context, key string, value []byte, modRevision int64) (ok bool, err error) {
	return c.PutIf(ctx, key, value, ModIs(key, modRevision))
}

// Compare is one condition of a transaction.
type Compare struct {
	Key string
	// Exactly one of these is the target: the key's mod revision (0 for a
	// key that does not exist), or its value. A value compare on a key that
	// does not exist always fails.
	ModRevision *int64
	Value       []byte
}

// ModIs holds when key's mod revision is rev; rev 0 means the key does not exist.
func ModIs(key string, rev int64) Compare { return Compare{Key: key, ModRevision: &rev} }

// ValueIs holds when key exists and its value is exactly value.
func ValueIs(key string, value []byte) Compare {
	return Compare{Key: key, Value: append([]byte{}, value...)}
}

func (cmp Compare) wire() (map[string]any, error) {
	m := map[string]any{"key": b64([]byte(cmp.Key)), "result": "EQUAL"}
	switch {
	case cmp.ModRevision != nil && cmp.Value == nil:
		m["target"], m["mod_revision"] = "MOD", strconv.FormatInt(*cmp.ModRevision, 10)
	case cmp.ModRevision == nil && cmp.Value != nil:
		m["target"], m["value"] = "VALUE", b64(cmp.Value)
	default:
		return nil, fmt.Errorf("etcd compare on %q: set exactly one of ModRevision and Value", cmp.Key)
	}
	return m, nil
}

// PutIf writes key=value in one transaction, only if every compare holds. ok is false
// when one did not. With no compares the write is unconditional.
//
// If the request fails after it may have reached etcd, the error says the outcome is
// unknown and nothing is retried on another endpoint; the caller should re-read the key.
func (c *Client) PutIf(ctx context.Context, key string, value []byte, compares ...Compare) (ok bool, err error) {
	ok, _, err = c.PutIfAt(ctx, key, value, compares...)
	return ok, err
}

// PutIfAt is PutIf that also returns the answer's header.
func (c *Client) PutIfAt(ctx context.Context, key string, value []byte, compares ...Compare) (ok bool, h Header, err error) {
	cmps := make([]any, 0, len(compares))
	for _, cmp := range compares {
		w, err := cmp.wire()
		if err != nil {
			return false, Header{}, err
		}
		cmps = append(cmps, w)
	}
	txn := map[string]any{
		"compare": cmps,
		"success": []any{map[string]any{
			"request_put": map[string]any{"key": b64([]byte(key)), "value": b64(value)},
		}},
	}
	reqBody, err := json.Marshal(txn)
	if err != nil {
		return false, Header{}, err
	}
	data, err := c.do(ctx, "/v3/kv/txn", reqBody, false)
	if err != nil {
		return false, Header{}, err
	}
	var r struct {
		Succeeded bool `json:"succeeded"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return false, Header{}, fmt.Errorf("etcd txn: bad response, outcome unknown (re-read the key): %w", err)
	}
	return r.Succeeded, parseHeader(data), nil
}

// DeleteIf deletes key in one transaction if every compare holds. It
// reports whether the compares held (and so the key was deleted).
func (c *Client) DeleteIf(ctx context.Context, key string, compares ...Compare) (ok bool, err error) {
	cmps := make([]any, 0, len(compares))
	for _, cmp := range compares {
		w, err := cmp.wire()
		if err != nil {
			return false, err
		}
		cmps = append(cmps, w)
	}
	txn := map[string]any{
		"compare": cmps,
		"success": []any{map[string]any{
			"request_delete_range": map[string]any{"key": b64([]byte(key))},
		}},
	}
	reqBody, err := json.Marshal(txn)
	if err != nil {
		return false, err
	}
	data, err := c.do(ctx, "/v3/kv/txn", reqBody, false)
	if err != nil {
		return false, err
	}
	var r struct {
		Succeeded bool `json:"succeeded"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return false, fmt.Errorf("etcd txn: bad response, outcome unknown (re-read the key): %w", err)
	}
	return r.Succeeded, nil
}

// KV is one key as a read returns it.
type KV struct {
	Value       []byte
	ModRevision int64
	// Lease is the ID of the lease the key is attached to, 0 for none.
	Lease int64
}

type wireKV struct {
	Key         string `json:"key"`
	Value       string `json:"value"`
	ModRevision jint   `json:"mod_revision"`
	Lease       jint   `json:"lease"`
}

func (w wireKV) decode() (string, KV, error) {
	k, err := base64.StdEncoding.DecodeString(w.Key)
	if err != nil {
		return "", KV{}, fmt.Errorf("bad key encoding: %w", err)
	}
	v, err := base64.StdEncoding.DecodeString(w.Value)
	if err != nil {
		return "", KV{}, fmt.Errorf("bad value encoding: %w", err)
	}
	return string(k), KV{Value: v, ModRevision: int64(w.ModRevision), Lease: int64(w.Lease)}, nil
}

// GetKeys reads several keys in one linearizable transaction, so that the values belong to
// the same revision of the store. Keys that do not exist are absent from the result.
func (c *Client) GetKeys(ctx context.Context, keys ...string) (map[string]KV, error) {
	kvs, _, err := c.GetKeysAt(ctx, keys...)
	return kvs, err
}

// GetKeysAt is GetKeys that also returns the answer's header.
func (c *Client) GetKeysAt(ctx context.Context, keys ...string) (map[string]KV, Header, error) {
	ops := make([]any, 0, len(keys))
	for _, k := range keys {
		ops = append(ops, map[string]any{"request_range": map[string]any{"key": b64([]byte(k)), "limit": "1"}})
	}
	reqBody, err := json.Marshal(map[string]any{"compare": []any{}, "success": ops})
	if err != nil {
		return nil, Header{}, err
	}
	// Read-only, so it may go to another endpoint after a failure.
	data, err := c.do(ctx, "/v3/kv/txn", reqBody, true)
	if err != nil {
		return nil, Header{}, err
	}
	var r struct {
		Succeeded bool `json:"succeeded"`
		Responses []struct {
			ResponseRange *struct {
				KVs []wireKV `json:"kvs"`
			} `json:"response_range"`
		} `json:"responses"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, Header{}, fmt.Errorf("etcd txn read: bad response: %w", err)
	}
	if !r.Succeeded || len(r.Responses) != len(keys) {
		return nil, Header{}, fmt.Errorf("etcd txn read: %d responses for %d keys (succeeded %v)", len(r.Responses), len(keys), r.Succeeded)
	}
	out := make(map[string]KV, len(keys))
	for i, key := range keys {
		resp := r.Responses[i]
		if resp.ResponseRange == nil {
			return nil, Header{}, fmt.Errorf("etcd txn read: response %d is not a range response", i)
		}
		for _, w := range resp.ResponseRange.KVs {
			k, kv, err := w.decode()
			if err != nil {
				return nil, Header{}, fmt.Errorf("etcd txn read: %w", err)
			}
			if k == key {
				out[k] = kv
			}
		}
	}
	return out, parseHeader(data), nil
}

// ClusterID asks etcd, with a linearizable read, for its cluster's ID.
func (c *Client) ClusterID(ctx context.Context) (uint64, error) {
	_, h, err := c.GetKeysAt(ctx, "/synha-cluster-id-probe")
	if err != nil {
		return 0, err
	}
	if h.ClusterID == 0 {
		return 0, errors.New("etcd's answer carries no cluster ID")
	}
	return h.ClusterID, nil
}

// LeaseTimeToLive returns how long the lease has left, as etcd's leader counts it, in whole
// seconds rounded down; -1 when the lease has expired or does not exist.
func (c *Client) LeaseTimeToLive(ctx context.Context, id int64) (int64, error) {
	reqBody, err := json.Marshal(map[string]any{"ID": strconv.FormatInt(id, 10)})
	if err != nil {
		return 0, err
	}
	data, err := c.do(ctx, "/v3/lease/timetolive", reqBody, true)
	var ae *apiError
	if errors.As(err, &ae) && strings.Contains(ae.msg, "lease not found") {
		// etcd's leader answers NotFound for a lease it has revoked.
		return -1, nil
	}
	if err != nil {
		return 0, err
	}
	var r struct {
		ID  jint `json:"ID"`
		TTL jint `json:"TTL"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return 0, fmt.Errorf("etcd lease time-to-live: bad response: %w", err)
	}
	if r.TTL < 0 {
		return -1, nil
	}
	return int64(r.TTL), nil
}

// Member is one cluster member.
type Member struct {
	ID         string // as etcd reports it (decimal string in JSON)
	Name       string
	PeerURLs   []string
	ClientURLs []string
}

// Members lists the cluster's members as any reachable endpoint reports them.
func (c *Client) Members(ctx context.Context) ([]Member, error) {
	data, err := c.do(ctx, "/v3/cluster/member/list", []byte("{}"), true)
	if err != nil {
		return nil, err
	}
	var r struct {
		Members []struct {
			ID          string   `json:"ID"`
			Name        string   `json:"name"`
			PeerURLs    []string `json:"peerURLs"`
			ClientURLs  []string `json:"clientURLs"`
			PeerURLs2   []string `json:"peer_urls"`
			ClientURLs2 []string `json:"client_urls"`
		} `json:"members"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, fmt.Errorf("etcd member list: bad response: %w", err)
	}
	out := make([]Member, 0, len(r.Members))
	for _, m := range r.Members {
		mm := Member{ID: m.ID, Name: m.Name, PeerURLs: m.PeerURLs, ClientURLs: m.ClientURLs}
		if mm.PeerURLs == nil {
			mm.PeerURLs = m.PeerURLs2
		}
		if mm.ClientURLs == nil {
			mm.ClientURLs = m.ClientURLs2
		}
		out = append(out, mm)
	}
	return out, nil
}

// EndpointStatus is one endpoint's own view.
type EndpointStatus struct {
	Endpoint  string
	Reachable bool
	Err       string // why not, when unreachable
	MemberID  string
	// ClusterID is the ID of the etcd cluster the endpoint belongs to.
	ClusterID uint64
	LeaderID  string // "" or "0" means it knows no leader
	RaftTerm  uint64
	Version   string
	IsLeader  bool
}

// Status asks every endpoint (in parallel) for its own status. It never returns an error:
// unreachable endpoints are reported as such. The result is in endpoint order.
func (c *Client) Status(ctx context.Context) []EndpointStatus {
	out := make([]EndpointStatus, len(c.endpoints))
	var wg sync.WaitGroup
	for i, ep := range c.endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = c.status(ctx, ep)
			if !out[i].Reachable && ctx.Err() == nil {
				// Requests try it last for a while (see order).
				c.failed[i].Store(c.clock())
			}
		}()
	}
	wg.Wait()
	return out
}

// statusProbeTimeout is the least time a status probe gets, whatever the
// client's request timeout: a probe that may open a new TLS connection to a
// member on another site needs several round trips, and a link with a few
// hundred milliseconds of latency and some loss takes more than a second for
// them. A member that does not answer within the client's short timeout is
// not down, and reporting it so would show a cluster with quorum as one
// without. The caller's context still bounds the probe.
const statusProbeTimeout = 4 * time.Second

func (c *Client) status(ctx context.Context, ep string) EndpointStatus {
	st := EndpointStatus{Endpoint: ep}
	data, _, _, err := c.postWithin(ctx, max(c.timeout, statusProbeTimeout), 0, ep, "/v3/maintenance/status", []byte("{}"))
	if err != nil {
		st.Err = err.Error()
		return st
	}
	var r struct {
		Header struct {
			ClusterID juint `json:"cluster_id"`
			MemberID  juint `json:"member_id"`
			RaftTerm  juint `json:"raft_term"`
			RaftTerm2 juint `json:"raftTerm"`
		} `json:"header"`
		Version   string `json:"version"`
		Leader    juint  `json:"leader"`
		RaftTerm  juint  `json:"raftTerm"`
		RaftTerm2 juint  `json:"raft_term"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		st.Err = fmt.Sprintf("bad status response: %v", err)
		return st
	}
	term := max(r.RaftTerm, r.RaftTerm2, r.Header.RaftTerm, r.Header.RaftTerm2)
	st.Reachable = true
	st.MemberID = strconv.FormatUint(uint64(r.Header.MemberID), 10)
	st.ClusterID = uint64(r.Header.ClusterID)
	st.LeaderID = strconv.FormatUint(uint64(r.Leader), 10)
	st.RaftTerm = uint64(term)
	st.Version = r.Version
	st.IsLeader = r.Leader != 0 && r.Leader == r.Header.MemberID
	return st
}

// Quorum summarises Status: how many endpoints answered and agree on a leader, out of how many,
// whether that is a majority of total, and whether losing one more would lose the majority.
type Quorum struct {
	Total, Healthy int
	HasQuorum      bool
	Tolerates      int // further failures survivable while keeping a majority
}

// Summarise reduces per-endpoint statuses to a Quorum. Healthy is the largest group of
// reachable endpoints that name the same non-zero leader; endpoints that know no leader
// or disagree with that group do not count.
func Summarise(st []EndpointStatus) Quorum {
	q := Quorum{Total: len(st)}
	votes := map[string]int{}
	for _, s := range st {
		if !s.Reachable || s.LeaderID == "" || s.LeaderID == "0" {
			continue
		}
		votes[s.LeaderID]++
		if votes[s.LeaderID] > q.Healthy {
			q.Healthy = votes[s.LeaderID]
		}
	}
	majority := q.Total/2 + 1
	if q.Total > 0 && q.Healthy >= majority {
		q.HasQuorum = true
		q.Tolerates = q.Healthy - majority
	}
	return q
}
