// Package engine is the container runtime layer: one interface over Docker
// and Podman.
//
// Both engines are driven through the Docker-compatible HTTP API, which
// Podman also serves. Everything else in the agent talks to containers
// through the Engine interface and does not know which engine is underneath.
package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Engine kinds.
const (
	KindDocker = "docker"
	KindPodman = "podman"
)

// ErrNotFound is wrapped by errors reporting that no container matched.
var ErrNotFound = errors.New("container not found")

// Ref identifies a container by exact name or by a "key=value" label.
// Exactly one field is set.
type Ref struct {
	Name  string
	Label string
}

func (r Ref) String() string {
	if r.Name != "" {
		return fmt.Sprintf("name %q", r.Name)
	}
	return fmt.Sprintf("label %q", r.Label)
}

// Container is the subset of container state the agent uses.
type Container struct {
	ID   string
	Name string
	// Image is the name the container was created from, for people.
	Image string
	// ImageID identifies the exact image the container runs. Unlike the
	// name, it cannot be removed or moved to another image by a pull.
	ImageID       string
	Running       bool
	Status        string // engine status word: running, exited, created, ...
	ExitCode      int
	StartedAt     time.Time
	RestartPolicy string // "no", "always", "unless-stopped", "on-failure"
	Labels        map[string]string
	Networks      []string
	// Entrypoint and Cmd are what the container runs; Mounts its volumes and
	// bind mounts.
	Entrypoint []string
	Cmd        []string
	Mounts     []Mount
	// Env holds the container's environment variables whose names begin
	// with SYNHA_, as NAME=value; the others (which can hold passwords) are
	// not kept.
	Env []string
}

// Mount is one mount of a container.
type Mount struct {
	Type        string // volume, bind, tmpfs, ...
	Name        string // the volume's name, for a volume
	Source      string
	Destination string
	RW          bool
}

// ExecOptions describes a command run inside an existing container.
type ExecOptions struct {
	Cmd  []string
	User string
	Env  []string
}

// RunSpec describes a one-shot container: created, run to completion,
// and removed.
type RunSpec struct {
	Image string
	Cmd   []string
	Env   []string
	User  string
	// VolumesFrom lists containers whose volumes are mounted at the same
	// paths. It is how maintenance commands reach the data of a stopped
	// container.
	VolumesFrom []string
	// Networks to attach, so the container can reach peers the same way
	// the container it stands in for does.
	Networks []string
	// Entrypoint overrides the image entrypoint when non-empty.
	Entrypoint []string
}

// Result is the outcome of an Exec or RunOnce.
type Result struct {
	ExitCode int
	Stdout   string
	Stderr   string
}

// Err returns an error describing a non-zero exit, or nil.
func (r Result) Err() error {
	if r.ExitCode == 0 {
		return nil
	}
	msg := strings.TrimSpace(r.Stderr)
	if msg == "" {
		msg = strings.TrimSpace(r.Stdout)
	}
	if len(msg) > 2000 {
		msg = msg[:2000] + "..."
	}
	return fmt.Errorf("exit status %d: %s", r.ExitCode, msg)
}

// Event is a container lifecycle event.
type Event struct {
	Time        time.Time
	Action      string // start, die, stop, kill, ...
	ContainerID string
	Name        string
	// ExitCode is a die event's exit status, -1 when the engine gave none.
	ExitCode int
}

// Info describes the engine itself.
type Info struct {
	Kind     string
	Version  string
	Socket   string
	Rootless bool
}

// Engine is a container engine.
type Engine interface {
	Info() Info

	// Find returns the single container matching ref. When none matches,
	// the error wraps ErrNotFound and names the containers that are
	// visible, to help the operator fix the reference.
	Find(ctx context.Context, ref Ref) (Container, error)
	Inspect(ctx context.Context, id string) (Container, error)

	// Start starts a container. Starting a running container is not an error.
	Start(ctx context.Context, id string) error
	// Stop asks the container to exit and has the engine kill it after
	// timeout. Stopping a stopped container is not an error. It does not
	// guarantee the container is gone; callers that need that must check.
	Stop(ctx context.Context, id string, timeout time.Duration) error
	// Kill sends SIGKILL.
	Kill(ctx context.Context, id string) error

	Exec(ctx context.Context, id string, opts ExecOptions) (Result, error)
	RunOnce(ctx context.Context, spec RunSpec) (Result, error)

	// Events streams container events until ctx is cancelled. It returns
	// once the subscription is established. The channel is closed when the
	// stream ends; the error channel then holds the reason if it was not
	// cancellation.
	Events(ctx context.Context) (<-chan Event, <-chan error)

	// AutoStart reports whether something other than the agent would start
	// this container: a restart policy, or a service manager that owns it.
	// reason explains a true result.
	AutoStart(c Container) (auto bool, reason string)
}
