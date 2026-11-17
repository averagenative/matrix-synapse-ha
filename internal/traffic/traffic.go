// Package traffic directs Matrix client and federation traffic to the
// current leader.
//
// A Backend is the one place that knows how traffic follows leadership.
// The agent announces after Synapse is healthy and withdraws before Synapse
// stops, so a backend never sends traffic to a node that cannot serve it.
package traffic

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// Leader names the node traffic should go to.
type Leader struct {
	NodeID string
	Epoch  uint64
}

// ErrNoRecord means the backend has no leader record that is independent
// of the nodes themselves.
var ErrNoRecord = errors.New("traffic backend has no independent leader record")

// Backend is a way of steering traffic to the leader.
type Backend interface {
	// Name is the name the backend is selected by in configuration.
	Name() string
	// Announce presents this node as leader. Call it only after Synapse is
	// healthy.
	Announce(ctx context.Context, l Leader) error
	// Withdraw stops presenting this node as leader. Call it before
	// stopping Synapse. It is idempotent.
	Withdraw(ctx context.Context) error
	// ReadLeader returns the announced leader from a source outside this
	// node, or ErrNoRecord.
	ReadLeader(ctx context.Context) (Leader, error)
	// Independent reports whether ReadLeader consults something stored
	// outside both nodes. Fencing may rely on it only when true.
	Independent() bool
}

// Deps are the collaborators a backend may need. Backends use only the
// fields they care about.
type Deps struct {
	// Healthy reports whether the local Synapse is passing its health
	// check. The proxy backend consults it on every request.
	Healthy func() bool
}

// Factory builds a backend from its dependencies.
type Factory func(Deps) (Backend, error)

var (
	mu        sync.RWMutex
	factories = map[string]Factory{}
)

// Register makes a backend selectable by name. Adding a backend is a single
// call to Register from that backend's file. It panics on a duplicate name
// because that is a programming error.
func Register(name string, f Factory) {
	mu.Lock()
	defer mu.Unlock()
	if _, dup := factories[name]; dup {
		panic("traffic: backend registered twice: " + name)
	}
	factories[name] = f
}

// Names lists the supported backend names, sorted.
func Names() []string {
	mu.RLock()
	defer mu.RUnlock()
	names := make([]string, 0, len(factories))
	for n := range factories {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// New builds the backend selected by name.
func New(name string, deps Deps) (Backend, error) {
	mu.RLock()
	f, ok := factories[name]
	mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown traffic backend %q (supported: %s)", name, strings.Join(Names(), ", "))
	}
	return f(deps)
}
