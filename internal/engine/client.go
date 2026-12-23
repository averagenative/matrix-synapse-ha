package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Client drives Docker or Podman over the Docker-compatible API on a Unix
// socket. The two engines differ only in the places marked with c.kind.
type Client struct {
	kind      string
	version   string
	socket    string
	apiPrefix string
	rootless  bool
	http      *http.Client
}

var _ Engine = (*Client)(nil)

// APIError is a non-success response from the engine.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("engine API: %s (HTTP %d)", e.Message, e.Status)
}

// Dial connects to the engine listening on socket and identifies it.
func Dial(ctx context.Context, socket string) (*Client, error) {
	c := &Client{
		socket: socket,
		http: &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					var d net.Dialer
					return d.DialContext(ctx, "unix", socket)
				},
				MaxIdleConns:    4,
				IdleConnTimeout: 30 * time.Second,
			},
		},
	}

	var v struct {
		Version    string `json:"Version"`
		APIVersion string `json:"ApiVersion"`
	}
	if err := c.getJSON(ctx, "/version", nil, &v); err != nil {
		return nil, fmt.Errorf("query engine at %s: %w", socket, err)
	}
	c.version = v.Version
	// Use the server's own API version so the request is never rejected
	// as too new or too old.
	if v.APIVersion != "" {
		c.apiPrefix = "/v" + v.APIVersion
	}

	// Only Podman answers on the libpod tree, whatever the socket is called.
	c.kind = KindDocker
	if resp, err := c.do(ctx, http.MethodGet, "/libpod/_ping", nil, nil, false); err == nil {
		_ = resp.Body.Close()
		c.kind = KindPodman
		// Podman's info can take several seconds on a cold start, longer
		// than a caller's dial timeout; it gets its own.
		ictx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		c.rootless = c.podmanRootless(ictx)
		cancel()
	}
	return c, nil
}

// podmanRootless asks Podman whether it runs without root. Podman's native
// API requires a version in the path; its own version is tried first, then
// the oldest version current releases accept. If the native info cannot be
// read (some builds answer it with an error), the Docker-compatible info is
// used, which lists "rootless" among the security options.
func (c *Client) podmanRootless(ctx context.Context) bool {
	for _, v := range []string{c.version, "4.0.0"} {
		if v == "" {
			continue
		}
		var info struct {
			Host *struct {
				Security struct {
					Rootless bool `json:"rootless"`
				} `json:"security"`
			} `json:"host"`
		}
		// The path carries its own version, so it is sent as is. An error
		// answer must not be read as "not rootless".
		resp, err := c.do(ctx, http.MethodGet, "/v"+v+"/libpod/info", nil, nil, false)
		if err != nil {
			continue
		}
		ok := resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(&info) == nil
		_ = resp.Body.Close()
		if ok && info.Host != nil {
			return info.Host.Security.Rootless
		}
	}
	var compat struct {
		SecurityOptions []string `json:"SecurityOptions"`
	}
	if err := c.getJSON(ctx, "/info", nil, &compat); err == nil {
		for _, o := range compat.SecurityOptions {
			if o == "rootless" || strings.HasPrefix(o, "name=rootless") {
				return true
			}
		}
	}
	return false
}

// Info implements Engine.
func (c *Client) Info() Info {
	return Info{Kind: c.kind, Version: c.version, Socket: c.socket, Rootless: c.rootless}
}

// do performs one request. Paths are prefixed with the API version when
// versioned is set. A non-2xx/3xx response is returned as *APIError.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body any, versioned bool) (*http.Response, error) {
	var rd io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode request: %w", err)
		}
		rd = bytes.NewReader(buf)
	}
	u := "http://engine"
	if versioned {
		u += c.apiPrefix
	}
	u += path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		var m struct {
			Message string `json:"message"`
			Cause   string `json:"cause"`
		}
		msg := strings.TrimSpace(string(data))
		if json.Unmarshal(data, &m) == nil && m.Message != "" {
			msg = m.Message
		}
		return nil, &APIError{Status: resp.StatusCode, Message: msg}
	}
	return resp, nil
}

func (c *Client) getJSON(ctx context.Context, path string, query url.Values, out any) error {
	return c.call(ctx, http.MethodGet, path, query, nil, out)
}

// call performs a request and decodes a JSON response into out when out is
// non-nil; otherwise the body is discarded.
func (c *Client) call(ctx context.Context, method, path string, query url.Values, body, out any) error {
	resp, err := c.do(ctx, method, path, query, body, true)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if out == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func isStatus(err error, status int) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Status == status
}

// --- lookup ----------------------------------------------------------------

type listEntry struct {
	ID     string            `json:"Id"`
	Names  []string          `json:"Names"`
	Labels map[string]string `json:"Labels"`
}

func (c *Client) list(ctx context.Context, filters map[string][]string) ([]listEntry, error) {
	q := url.Values{"all": {"true"}}
	if len(filters) > 0 {
		f, err := json.Marshal(filters)
		if err != nil {
			return nil, err
		}
		q.Set("filters", string(f))
	}
	var entries []listEntry
	if err := c.call(ctx, http.MethodGet, "/containers/json", q, nil, &entries); err != nil {
		return nil, fmt.Errorf("list containers: %w", err)
	}
	return entries, nil
}

func cleanName(n string) string { return strings.TrimPrefix(n, "/") }

// stringList decodes an entrypoint or command: a list of strings, one string
// (some Podman versions), or null.
func stringList(raw json.RawMessage) []string {
	var list []string
	if err := json.Unmarshal(raw, &list); err == nil {
		return list
	}
	var one string
	if err := json.Unmarshal(raw, &one); err == nil && one != "" {
		return []string{one}
	}
	return nil
}

// Find implements Engine.
func (c *Client) Find(ctx context.Context, ref Ref) (Container, error) {
	var filters map[string][]string
	switch {
	case ref.Name != "" && ref.Label == "":
		filters = map[string][]string{"name": {ref.Name}}
	case ref.Label != "" && ref.Name == "":
		filters = map[string][]string{"label": {ref.Label}}
	default:
		return Container{}, fmt.Errorf("container reference must set exactly one of name or label")
	}

	entries, err := c.list(ctx, filters)
	if err != nil {
		return Container{}, err
	}

	// The engines' name filter matches substrings, so require equality.
	var matches []listEntry
	for _, e := range entries {
		if ref.Name == "" {
			matches = append(matches, e)
			continue
		}
		for _, n := range e.Names {
			if cleanName(n) == ref.Name {
				matches = append(matches, e)
				break
			}
		}
	}

	switch len(matches) {
	case 1:
		return c.Inspect(ctx, matches[0].ID)
	case 0:
		return Container{}, fmt.Errorf("%w: nothing matches %s on %s; visible containers: %s",
			ErrNotFound, ref, c.kind, c.visibleNames(ctx))
	default:
		names := make([]string, 0, len(matches))
		for _, m := range matches {
			if len(m.Names) > 0 {
				names = append(names, cleanName(m.Names[0]))
			}
		}
		sort.Strings(names)
		return Container{}, fmt.Errorf("%s matches %d containers (%s); it must match exactly one",
			ref, len(matches), strings.Join(names, ", "))
	}
}

func (c *Client) visibleNames(ctx context.Context) string {
	all, err := c.list(ctx, nil)
	if err != nil || len(all) == 0 {
		return "(none)"
	}
	names := make([]string, 0, len(all))
	for _, e := range all {
		if len(e.Names) > 0 {
			names = append(names, cleanName(e.Names[0]))
		}
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// Inspect implements Engine.
func (c *Client) Inspect(ctx context.Context, id string) (Container, error) {
	var raw struct {
		ID    string `json:"Id"`
		Image string `json:"Image"`
		Name  string `json:"Name"`
		State struct {
			Status    string `json:"Status"`
			Running   bool   `json:"Running"`
			ExitCode  int    `json:"ExitCode"`
			StartedAt string `json:"StartedAt"`
		} `json:"State"`
		Config struct {
			Image      string            `json:"Image"`
			Labels     map[string]string `json:"Labels"`
			Entrypoint json.RawMessage   `json:"Entrypoint"`
			Cmd        json.RawMessage   `json:"Cmd"`
			Env        []string          `json:"Env"`
		} `json:"Config"`
		Mounts []struct {
			Type        string `json:"Type"`
			Name        string `json:"Name"`
			Source      string `json:"Source"`
			Destination string `json:"Destination"`
			RW          bool   `json:"RW"`
		} `json:"Mounts"`
		HostConfig struct {
			RestartPolicy struct {
				Name string `json:"Name"`
			} `json:"RestartPolicy"`
		} `json:"HostConfig"`
		NetworkSettings struct {
			Networks map[string]json.RawMessage `json:"Networks"`
		} `json:"NetworkSettings"`
	}
	if err := c.call(ctx, http.MethodGet, "/containers/"+url.PathEscape(id)+"/json", nil, nil, &raw); err != nil {
		if isStatus(err, http.StatusNotFound) {
			return Container{}, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		return Container{}, fmt.Errorf("inspect container %s: %w", id, err)
	}

	ct := Container{
		ID:            raw.ID,
		Name:          cleanName(raw.Name),
		Image:         raw.Config.Image,
		ImageID:       raw.Image,
		Running:       raw.State.Running,
		Status:        raw.State.Status,
		ExitCode:      raw.State.ExitCode,
		RestartPolicy: raw.HostConfig.RestartPolicy.Name,
		Labels:        raw.Config.Labels,
	}
	if ct.RestartPolicy == "" {
		ct.RestartPolicy = "no"
	}
	if t, err := time.Parse(time.RFC3339Nano, raw.State.StartedAt); err == nil {
		ct.StartedAt = t
	}
	for n := range raw.NetworkSettings.Networks {
		ct.Networks = append(ct.Networks, n)
	}
	sort.Strings(ct.Networks)
	ct.Entrypoint, ct.Cmd = stringList(raw.Config.Entrypoint), stringList(raw.Config.Cmd)
	for _, m := range raw.Mounts {
		ct.Mounts = append(ct.Mounts, Mount{Type: m.Type, Name: m.Name, Source: m.Source, Destination: m.Destination, RW: m.RW})
	}
	for _, e := range raw.Config.Env {
		if strings.HasPrefix(e, "SYNHA_") {
			ct.Env = append(ct.Env, e)
		}
	}
	return ct, nil
}

// --- lifecycle -------------------------------------------------------------

// Start implements Engine.
func (c *Client) Start(ctx context.Context, id string) error {
	err := c.call(ctx, http.MethodPost, "/containers/"+url.PathEscape(id)+"/start", nil, nil, nil)
	if err != nil && !isStatus(err, http.StatusNotModified) {
		return fmt.Errorf("start container %s: %w", id, err)
	}
	return nil
}

// Stop implements Engine.
func (c *Client) Stop(ctx context.Context, id string, timeout time.Duration) error {
	secs := int(timeout.Round(time.Second) / time.Second)
	if secs < 1 {
		secs = 1
	}
	q := url.Values{"t": {strconv.Itoa(secs)}}
	err := c.call(ctx, http.MethodPost, "/containers/"+url.PathEscape(id)+"/stop", q, nil, nil)
	if err != nil && !isStatus(err, http.StatusNotModified) {
		// Podman 4.x can stop the container and then fail the post-stop
		// network cleanup (rootless netns "kill network process: permission
		// denied"), answering 500 for a stop that worked. What matters is
		// the container state, so check it before reporting failure.
		var apiErr *APIError
		if errors.As(err, &apiErr) && apiErr.Status >= 500 && c.stoppedWithin(ctx, id, 5*time.Second) {
			return nil
		}
		return fmt.Errorf("stop container %s: %w", id, err)
	}
	return nil
}

// stoppedWithin reports whether the container is not running, polling for up
// to d to cover a state that is still settling.
func (c *Client) stoppedWithin(ctx context.Context, id string, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for {
		if ct, err := c.Inspect(ctx, id); err == nil && !ct.Running {
			return true
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return false
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// Kill implements Engine.
func (c *Client) Kill(ctx context.Context, id string) error {
	q := url.Values{"signal": {"SIGKILL"}}
	err := c.call(ctx, http.MethodPost, "/containers/"+url.PathEscape(id)+"/kill", q, nil, nil)
	// 409 means the container is not running, which is the goal.
	if err != nil && !isStatus(err, http.StatusConflict) {
		return fmt.Errorf("kill container %s: %w", id, err)
	}
	return nil
}

// --- exec and one-shot containers -------------------------------------------

// Exec implements Engine.
func (c *Client) Exec(ctx context.Context, id string, opts ExecOptions) (Result, error) {
	create := map[string]any{
		"AttachStdout": true,
		"AttachStderr": true,
		"Tty":          false,
		"Cmd":          opts.Cmd,
	}
	if opts.User != "" {
		create["User"] = opts.User
	}
	if len(opts.Env) > 0 {
		create["Env"] = opts.Env
	}
	var created struct {
		ID string `json:"Id"`
	}
	if err := c.call(ctx, http.MethodPost, "/containers/"+url.PathEscape(id)+"/exec", nil, create, &created); err != nil {
		return Result{}, fmt.Errorf("create exec in %s: %w", id, err)
	}

	resp, err := c.do(ctx, http.MethodPost, "/exec/"+created.ID+"/start", nil,
		map[string]any{"Detach": false, "Tty": false}, true)
	if err != nil {
		return Result{}, fmt.Errorf("start exec in %s: %w", id, err)
	}
	stdout, stderr, err := demux(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return Result{}, fmt.Errorf("read exec output from %s: %w", id, err)
	}

	var st struct {
		ExitCode int  `json:"ExitCode"`
		Running  bool `json:"Running"`
	}
	if err := c.call(ctx, http.MethodGet, "/exec/"+created.ID+"/json", nil, nil, &st); err != nil {
		return Result{}, fmt.Errorf("inspect exec in %s: %w", id, err)
	}
	c.removeExec(ctx, created.ID)
	return Result{ExitCode: st.ExitCode, Stdout: stdout, Stderr: stderr}, nil
}

// removeExec drops a finished exec session on Podman, which otherwise keeps
// the session record until the container goes away. Best effort: errors are
// ignored. Docker removes its exec records on its own.
func (c *Client) removeExec(ctx context.Context, execID string) {
	if c.kind != KindPodman {
		return
	}
	// Podman's native API needs a version in the path; 4.0.0 is accepted by
	// every current release (see podmanRootless).
	resp, err := c.do(ctx, http.MethodPost, "/v4.0.0/libpod/exec/"+url.PathEscape(execID)+"/remove",
		nil, map[string]any{}, false)
	if err == nil {
		_ = resp.Body.Close()
	}
}

// RunOnce implements Engine.
func (c *Client) RunOnce(ctx context.Context, spec RunSpec) (Result, error) {
	host := map[string]any{}
	if len(spec.VolumesFrom) > 0 {
		host["VolumesFrom"] = spec.VolumesFrom
	}
	if len(spec.Networks) > 0 {
		host["NetworkMode"] = spec.Networks[0]
	}
	body := map[string]any{
		"Image":      spec.Image,
		"Cmd":        spec.Cmd,
		"Env":        spec.Env,
		"HostConfig": host,
		"Labels":     map[string]string{"synha.oneshot": "true"},
	}
	if spec.User != "" {
		body["User"] = spec.User
	}
	if len(spec.Entrypoint) > 0 {
		body["Entrypoint"] = spec.Entrypoint
	}

	var created struct {
		ID string `json:"Id"`
	}
	if err := c.call(ctx, http.MethodPost, "/containers/create", nil, body, &created); err != nil {
		return Result{}, fmt.Errorf("create one-shot container from %s: %w", spec.Image, err)
	}
	id := created.ID
	defer func() {
		// Remove with a fresh context so cleanup happens even when the
		// caller's context has been cancelled. Volumes are never removed.
		rmCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_ = c.call(rmCtx, http.MethodDelete, "/containers/"+id, url.Values{"force": {"true"}}, nil, nil)
	}()

	for _, n := range spec.Networks[min(1, len(spec.Networks)):] {
		connect := map[string]any{"Container": id}
		if err := c.call(ctx, http.MethodPost, "/networks/"+url.PathEscape(n)+"/connect", nil, connect, nil); err != nil {
			return Result{}, fmt.Errorf("attach one-shot container to network %s: %w", n, err)
		}
	}

	if err := c.Start(ctx, id); err != nil {
		return Result{}, err
	}
	var waited struct {
		StatusCode int `json:"StatusCode"`
	}
	if err := c.call(ctx, http.MethodPost, "/containers/"+id+"/wait", nil, nil, &waited); err != nil {
		return Result{}, fmt.Errorf("wait for one-shot container: %w", err)
	}

	resp, err := c.do(ctx, http.MethodGet, "/containers/"+id+"/logs",
		url.Values{"stdout": {"true"}, "stderr": {"true"}}, nil, true)
	if err != nil {
		return Result{}, fmt.Errorf("read one-shot container output: %w", err)
	}
	stdout, stderr, err := demux(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return Result{}, fmt.Errorf("read one-shot container output: %w", err)
	}
	return Result{ExitCode: waited.StatusCode, Stdout: stdout, Stderr: stderr}, nil
}

// demux splits the engine's multiplexed output stream into stdout and
// stderr. Each frame has an 8-byte header: stream id, three zero bytes and
// a big-endian length. If the stream does not start with such a header it
// is treated as plain stdout.
func demux(r io.Reader) (stdout, stderr string, err error) {
	const maxOutput = 16 << 20
	var out, errb bytes.Buffer
	data, err := io.ReadAll(io.LimitReader(r, maxOutput))
	if err != nil {
		return "", "", err
	}

	framed := len(data) == 0 || (len(data) >= 8 && data[0] <= 2 && data[1] == 0 && data[2] == 0 && data[3] == 0)
	if !framed {
		return string(data), "", nil
	}
	for len(data) >= 8 {
		stream := data[0]
		size := int(binary.BigEndian.Uint32(data[4:8]))
		data = data[8:]
		if size > len(data) {
			size = len(data)
		}
		if stream == 2 {
			errb.Write(data[:size])
		} else {
			out.Write(data[:size])
		}
		data = data[size:]
	}
	return out.String(), errb.String(), nil
}

// --- events ----------------------------------------------------------------

// Events implements Engine. It returns once the engine has accepted the
// subscription, so events caused by anything the caller does afterwards are
// delivered.
func (c *Client) Events(ctx context.Context) (<-chan Event, <-chan error) {
	events := make(chan Event, 64)
	errs := make(chan error, 1)

	q := url.Values{"filters": {`{"type":["container"]}`}}
	resp, err := c.do(ctx, http.MethodGet, "/events", q, nil, true)
	if err != nil {
		errs <- fmt.Errorf("subscribe to engine events: %w", err)
		close(events)
		return events, errs
	}

	go func() {
		defer close(events)
		defer resp.Body.Close()

		dec := json.NewDecoder(resp.Body)
		for {
			var raw struct {
				Action   string `json:"Action"`
				Status   string `json:"status"`
				ID       string `json:"id"`
				Time     int64  `json:"time"`
				TimeNano int64  `json:"timeNano"`
				Actor    struct {
					ID         string            `json:"ID"`
					Attributes map[string]string `json:"Attributes"`
				} `json:"Actor"`
			}
			if err := dec.Decode(&raw); err != nil {
				if ctx.Err() == nil && !errors.Is(err, io.EOF) {
					errs <- fmt.Errorf("read engine events: %w", err)
				}
				return
			}
			ev := Event{
				Action:      raw.Action,
				ContainerID: raw.Actor.ID,
				Name:        raw.Actor.Attributes["name"],
				ExitCode:    -1,
			}
			if c, err := strconv.Atoi(raw.Actor.Attributes["exitCode"]); err == nil {
				ev.ExitCode = c
			}
			if ev.Action == "" {
				ev.Action = raw.Status
			}
			if ev.ContainerID == "" {
				ev.ContainerID = raw.ID
			}
			switch {
			case raw.TimeNano != 0:
				ev.Time = time.Unix(0, raw.TimeNano)
			case raw.Time != 0:
				ev.Time = time.Unix(raw.Time, 0)
			default:
				ev.Time = time.Now()
			}
			select {
			case events <- ev:
			case <-ctx.Done():
				return
			}
		}
	}()
	return events, errs
}

// --- auto-start check --------------------------------------------------------

// labelPodmanSystemdUnit marks a container as owned by a systemd unit,
// which would start it without the agent.
const labelPodmanSystemdUnit = "PODMAN_SYSTEMD_UNIT"

// labelPodmanComposeProject is the project label podman-compose sets.
const labelPodmanComposeProject = "io.podman.compose.project"

// podmanComposeUnit is the PODMAN_SYSTEMD_UNIT value podman-compose puts on
// every container of a project, whether or not that unit exists: it names
// the template unit of podman-compose's optional systemd integration, which
// exists only after `podman-compose systemd -a register` and runs only once
// the operator enables it. The label alone is no evidence that anything
// starts the container. (Quadlet and `podman generate systemd` name their
// own unit, and those are still refused.)
func podmanComposeUnit(ct Container) bool {
	project := ct.Labels[labelPodmanComposeProject]
	return project != "" && ct.Labels[labelPodmanSystemdUnit] == "podman-compose@"+project+".service"
}

// AutoStart implements Engine.
func (c *Client) AutoStart(ct Container) (bool, string) {
	return autoStart(c.kind, ct)
}

func autoStart(kind string, ct Container) (bool, string) {
	if ct.RestartPolicy != "" && ct.RestartPolicy != "no" {
		why := fmt.Sprintf("restart policy is %q; it must be \"no\" so that only synha starts this container", ct.RestartPolicy)
		if kind == KindPodman {
			why += " (Podman's restart service would also start it at boot)"
		}
		return true, why
	}
	if unit := ct.Labels[labelPodmanSystemdUnit]; unit != "" && !podmanComposeUnit(ct) {
		return true, fmt.Sprintf("container is managed by systemd unit %s, which starts it without synha; "+
			"systemd-managed (Quadlet) containers are not supported yet", unit)
	}
	return false, ""
}
