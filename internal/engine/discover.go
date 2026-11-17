package engine

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"time"
)

// Candidate is a socket path to try and the engine it normally belongs to.
type Candidate struct {
	Path string
	Kind string
}

// candidates lists the sockets to probe, most specific first.
//
// want is "docker", "podman" or "auto". override, when set, is the only
// path tried. env is os.Getenv, injectable for tests.
func candidates(want, override string, env func(string) string, uid int) []Candidate {
	if override != "" {
		return []Candidate{{Path: strings.TrimPrefix(override, "unix://"), Kind: want}}
	}

	var out []Candidate
	add := func(kind, path string) {
		if path == "" || (want != "auto" && want != kind) {
			return
		}
		for _, c := range out {
			if c.Path == path {
				return
			}
		}
		out = append(out, Candidate{Path: path, Kind: kind})
	}
	fromEnv := func(name string) string {
		v := env(name)
		if !strings.HasPrefix(v, "unix://") {
			return ""
		}
		return strings.TrimPrefix(v, "unix://")
	}

	add(KindPodman, fromEnv("CONTAINER_HOST"))
	add(KindDocker, fromEnv("DOCKER_HOST"))
	add(KindDocker, "/var/run/docker.sock")
	add(KindDocker, "/run/docker.sock")
	if x := env("XDG_RUNTIME_DIR"); x != "" {
		add(KindPodman, filepath.Join(x, "podman", "podman.sock"))
		add(KindDocker, filepath.Join(x, "docker.sock"))
	}
	if uid > 0 {
		add(KindPodman, fmt.Sprintf("/run/user/%d/podman/podman.sock", uid))
	}
	add(KindPodman, "/run/podman/podman.sock")
	return out
}

// Discover connects to the configured engine.
//
// want is "auto", "docker" or "podman"; socket overrides the path. With
// "auto" the first socket that answers wins. With a named engine, a socket
// that answers but belongs to the other engine is rejected, so a Podman
// socket at Docker's path is not mistaken for Docker.
func Discover(ctx context.Context, want, socket string) (*Client, error) {
	if want == "" {
		want = "auto"
	}
	cands := candidates(want, socket, os.Getenv, os.Getuid())

	var tried []string
	for _, cand := range cands {
		if _, err := os.Stat(cand.Path); err != nil {
			tried = append(tried, fmt.Sprintf("%s (not present)", cand.Path))
			continue
		}
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		c, err := Dial(dialCtx, cand.Path)
		cancel()
		if err != nil {
			tried = append(tried, fmt.Sprintf("%s (%v)", cand.Path, rootCause(err)))
			continue
		}
		if want != "auto" && c.kind != want {
			tried = append(tried, fmt.Sprintf("%s (answers as %s, but %s was requested)", cand.Path, c.kind, want))
			continue
		}
		return c, nil
	}
	return nil, &NoEngineError{Want: want, Tried: tried}
}

// NoEngineError reports that no usable container engine was reachable.
type NoEngineError struct {
	Want  string
	Tried []string
}

func (e *NoEngineError) Error() string {
	var b strings.Builder
	if e.Want == "auto" {
		b.WriteString("no Docker or Podman API socket is reachable")
	} else {
		fmt.Fprintf(&b, "no %s API socket is reachable", e.Want)
	}
	b.WriteString("; tried:")
	for _, t := range e.Tried {
		b.WriteString("\n  - " + t)
	}
	b.WriteString("\nTo enable the API:")
	if e.Want != KindDocker {
		b.WriteString("\n  Podman (rootless): systemctl --user enable --now podman.socket")
		b.WriteString("\n  Podman (rootful):  sudo systemctl enable --now podman.socket")
	}
	if e.Want != KindPodman {
		b.WriteString("\n  Docker:            sudo systemctl enable --now docker.socket")
	}
	b.WriteString("\nWhen synha runs in a container, mount the socket into it, or set runtime.socket in the configuration.")
	return b.String()
}

func rootCause(err error) error {
	for {
		next := errors.Unwrap(err)
		if next == nil {
			return err
		}
		err = next
	}
}

// Linger describes whether a rootless user's services survive logout.
type Linger int

const (
	// LingerUnknown means it could not be determined, typically because
	// the agent runs in a container and cannot see the host.
	LingerUnknown Linger = iota
	LingerEnabled
	LingerDisabled
)

// CheckLinger reports whether lingering is enabled for the current user.
// It matters only for rootless Podman: without it the user's containers and
// API socket stop when the user logs out, and do not start at boot.
func CheckLinger() (Linger, string) {
	u, err := user.Current()
	if err != nil {
		return LingerUnknown, ""
	}
	return checkLinger("/var/lib/systemd/linger", u.Username)
}

func checkLinger(dir, username string) (Linger, string) {
	if _, err := os.Stat(dir); err != nil {
		return LingerUnknown, username
	}
	if _, err := os.Stat(filepath.Join(dir, username)); err == nil {
		return LingerEnabled, username
	}
	return LingerDisabled, username
}

// LingerWarning returns the message to show for a rootless engine, or ""
// when nothing needs saying.
func LingerWarning(info Info) string {
	if info.Kind != KindPodman || !info.Rootless {
		return ""
	}
	state, username := CheckLinger()
	switch state {
	case LingerEnabled:
		return ""
	case LingerDisabled:
		return fmt.Sprintf("rootless Podman without lingering: containers and the API socket stop when %s logs out "+
			"and do not start at boot; run: sudo loginctl enable-linger %s", username, username)
	default:
		return "rootless Podman: could not check lingering from here; make sure it is enabled on the host " +
			"(sudo loginctl enable-linger <user>) so containers survive logout and start at boot"
	}
}
