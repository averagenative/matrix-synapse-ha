package etcdgw

import (
	"context"
	"slices"
	"sync"
)

// Probes one endpoint at a time (design D56). Status and ServerCerts return
// once every endpoint's probe has ended, so one member that drops packets
// holds the whole answer for the probe's full time. StatusEach and
// ServerCertsEach make the same probes and hand each endpoint's answer to the
// caller as soon as it is in, so that a caller (the agent's status) can use
// the answers it has while one member is still silent.

// Endpoints returns the client's endpoints in endpoint order, the order of
// Status, StatusEach and their indexes.
func (c *Client) Endpoints() []string { return slices.Clone(c.endpoints) }

// StatusEach is Status, endpoint by endpoint: it probes every endpoint in
// parallel, exactly as Status does, and calls each with the endpoint's index
// (in endpoint order) and answer as soon as that probe ends, from the probe's
// own goroutine. It returns once every probe has ended and every call of
// each has returned. A probe that gets no answer, other than for ctx's end,
// makes requests try that endpoint last for a while, as with Status.
func (c *Client) StatusEach(ctx context.Context, each func(i int, st EndpointStatus)) {
	var wg sync.WaitGroup
	for i, ep := range c.endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st := c.status(ctx, ep)
			if !st.Reachable && ctx.Err() == nil {
				// As Status does (see order).
				c.failed[i].Store(c.clock())
			}
			each(i, st)
		}()
	}
	wg.Wait()
}

// ServerCertsEach is ServerCerts, endpoint by endpoint, as StatusEach is
// Status.
func (c *Client) ServerCertsEach(ctx context.Context, each func(i int, sc ServerCert)) {
	var wg sync.WaitGroup
	for i, ep := range c.endpoints {
		wg.Add(1)
		go func() {
			defer wg.Done()
			each(i, c.serverCert(ctx, ep))
		}()
	}
	wg.Wait()
}
