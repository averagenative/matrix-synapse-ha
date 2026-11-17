// Package enginetest provides an in-memory Engine for tests.
package enginetest

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/averagenative/matrix-synapse-ha/internal/engine"
)

// Fake is an in-memory engine. Its exported fields configure failure
// behaviour and must be set before use or under Lock.
type Fake struct {
	mu         sync.Mutex
	kind       string
	containers map[string]*engine.Container
	calls      []string
	now        func() time.Time

	// StopIgnored lists container IDs that keep running when stopped, like
	// a process that ignores SIGTERM under an engine that fails to kill it.
	StopIgnored map[string]bool
	// KillIgnored lists container IDs that survive Kill.
	KillIgnored map[string]bool
	// StartErr, when set, is returned by Start.
	StartErr error
	// ExecFunc handles Exec; nil returns an empty success.
	ExecFunc func(id string, opts engine.ExecOptions) (engine.Result, error)
	// RunFunc handles RunOnce; nil returns an empty success.
	RunFunc func(spec engine.RunSpec) (engine.Result, error)
}

var _ engine.Engine = (*Fake)(nil)

// New returns an empty fake of the given kind.
func New(kind string) *Fake {
	return &Fake{
		kind:        kind,
		containers:  map[string]*engine.Container{},
		now:         time.Now,
		StopIgnored: map[string]bool{},
		KillIgnored: map[string]bool{},
	}
}

// Add registers a container. An empty ID defaults to the name, and an empty
// restart policy to "no".
func (f *Fake) Add(c engine.Container) engine.Container {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c.ID == "" {
		c.ID = c.Name
	}
	if c.RestartPolicy == "" {
		c.RestartPolicy = "no"
	}
	if c.Running {
		c.Status = "running"
	} else if c.Status == "" {
		c.Status = "exited"
	}
	cp := c
	f.containers[c.ID] = &cp
	return c
}

// SetRunning changes a container's running state behind the agent's back,
// as an operator or another tool would.
func (f *Fake) SetRunning(id string, running bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setRunning(f.containers[id], running)
}

func (f *Fake) setRunning(c *engine.Container, running bool) {
	if c == nil {
		return
	}
	c.Running = running
	if running {
		c.Status = "running"
		c.StartedAt = f.now()
	} else {
		c.Status = "exited"
	}
}

// Running reports whether the container is running.
func (f *Fake) Running(id string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.containers[id]
	return c != nil && c.Running
}

// Calls returns the lifecycle calls made so far, as "verb:id".
func (f *Fake) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// ResetCalls forgets recorded calls.
func (f *Fake) ResetCalls() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = nil
}

func (f *Fake) record(verb, id string) { f.calls = append(f.calls, verb+":"+id) }

// Info implements engine.Engine.
func (f *Fake) Info() engine.Info {
	return engine.Info{Kind: f.kind, Version: "fake", Socket: "(fake)"}
}

// Find implements engine.Engine.
func (f *Fake) Find(_ context.Context, ref engine.Ref) (engine.Container, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var matches []*engine.Container
	for _, c := range f.containers {
		switch {
		case ref.Name != "" && c.Name == ref.Name:
			matches = append(matches, c)
		case ref.Label != "":
			k, v, _ := strings.Cut(ref.Label, "=")
			if got, ok := c.Labels[k]; ok && got == v {
				matches = append(matches, c)
			}
		}
	}
	switch len(matches) {
	case 1:
		return *matches[0], nil
	case 0:
		names := make([]string, 0, len(f.containers))
		for _, c := range f.containers {
			names = append(names, c.Name)
		}
		sort.Strings(names)
		return engine.Container{}, fmt.Errorf("%w: nothing matches %s; visible containers: %s",
			engine.ErrNotFound, ref, strings.Join(names, ", "))
	default:
		return engine.Container{}, fmt.Errorf("%s matches %d containers; it must match exactly one", ref, len(matches))
	}
}

// Inspect implements engine.Engine.
func (f *Fake) Inspect(_ context.Context, id string) (engine.Container, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.containers[id]
	if c == nil {
		return engine.Container{}, fmt.Errorf("%w: %s", engine.ErrNotFound, id)
	}
	return *c, nil
}

// Start implements engine.Engine.
func (f *Fake) Start(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("start", id)
	if f.StartErr != nil {
		return f.StartErr
	}
	c := f.containers[id]
	if c == nil {
		return fmt.Errorf("%w: %s", engine.ErrNotFound, id)
	}
	if !c.Running {
		f.setRunning(c, true)
	}
	return nil
}

// Stop implements engine.Engine.
func (f *Fake) Stop(_ context.Context, id string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("stop", id)
	c := f.containers[id]
	if c == nil {
		return fmt.Errorf("%w: %s", engine.ErrNotFound, id)
	}
	if !f.StopIgnored[id] {
		f.setRunning(c, false)
	}
	return nil
}

// Kill implements engine.Engine.
func (f *Fake) Kill(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.record("kill", id)
	c := f.containers[id]
	if c == nil {
		return fmt.Errorf("%w: %s", engine.ErrNotFound, id)
	}
	if !f.KillIgnored[id] {
		f.setRunning(c, false)
	}
	return nil
}

// Exec implements engine.Engine.
func (f *Fake) Exec(_ context.Context, id string, opts engine.ExecOptions) (engine.Result, error) {
	f.mu.Lock()
	fn := f.ExecFunc
	f.record("exec", id)
	f.mu.Unlock()
	if fn == nil {
		return engine.Result{}, nil
	}
	return fn(id, opts)
}

// RunOnce implements engine.Engine.
func (f *Fake) RunOnce(_ context.Context, spec engine.RunSpec) (engine.Result, error) {
	f.mu.Lock()
	fn := f.RunFunc
	f.record("run", spec.Image)
	f.mu.Unlock()
	if fn == nil {
		return engine.Result{}, nil
	}
	return fn(spec)
}

// Events implements engine.Engine. The fake emits none.
func (f *Fake) Events(ctx context.Context) (<-chan engine.Event, <-chan error) {
	events := make(chan engine.Event)
	errs := make(chan error, 1)
	go func() {
		<-ctx.Done()
		close(events)
	}()
	return events, errs
}

// AutoStart implements engine.Engine with the same rules as the real client.
func (f *Fake) AutoStart(c engine.Container) (bool, string) {
	if c.RestartPolicy != "" && c.RestartPolicy != "no" {
		return true, fmt.Sprintf("restart policy is %q; it must be \"no\" so that only synha starts this container", c.RestartPolicy)
	}
	project := c.Labels["io.podman.compose.project"]
	if unit := c.Labels["PODMAN_SYSTEMD_UNIT"]; unit != "" && (project == "" || unit != "podman-compose@"+project+".service") {
		return true, fmt.Sprintf("container is managed by systemd unit %s", unit)
	}
	return false, ""
}
