package engine

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// StreamSession is a long-lived command running inside a container with its
// standard streams attached.
//
// A session exists because one exec per query is expensive on Podman: every
// API exec leaves helper processes alive for minutes. A session costs one
// exec however many commands it carries.
type StreamSession interface {
	// Stdin is the process's standard input.
	Stdin() io.Writer
	// Stdout and Stderr deliver the process's output. Both must be read
	// until they return an error, or the other can stall. They return
	// io.EOF when the process has ended or the session was closed.
	Stdout() io.Reader
	Stderr() io.Reader
	// Close tears the connection down and unblocks every reader. It is
	// safe to call more than once. It does not wait for the process; the
	// process sees its stdin close.
	Close() error
}

// Streamer is implemented by engines that can run an attached, long-lived
// exec. It is separate from Engine so that simple engines (and test fakes)
// need not provide it.
type Streamer interface {
	ExecStream(ctx context.Context, containerID string, opts ExecOptions) (StreamSession, error)
}

var _ Streamer = (*Client)(nil)

// ExecStream implements Streamer. ctx bounds only the setup; the session
// lives until Close or until the process ends.
func (c *Client) ExecStream(ctx context.Context, id string, opts ExecOptions) (StreamSession, error) {
	create := map[string]any{
		"AttachStdin":  true,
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
		return nil, fmt.Errorf("create exec in %s: %w", id, err)
	}

	conn, br, err := c.hijack(ctx, http.MethodPost, c.apiPrefix+"/exec/"+created.ID+"/start",
		map[string]any{"Detach": false, "Tty": false})
	if err != nil {
		c.removeExec(context.WithoutCancel(ctx), created.ID)
		return nil, fmt.Errorf("start exec in %s: %w", id, err)
	}

	s := &execSession{c: c, conn: conn, execID: created.ID}
	outR, outW := io.Pipe()
	errR, errW := io.Pipe()
	s.stdout, s.stderr = outR, errR
	go func() {
		err := demuxStream(br, outW, errW)
		if err == nil {
			err = io.EOF
		}
		_ = outW.CloseWithError(err)
		_ = errW.CloseWithError(err)
		s.finish()
	}()
	return s, nil
}

// hijack sends one HTTP request on a fresh connection to the engine socket,
// asks for the connection to be upgraded, and returns the connection with
// the reader holding any bytes already received after the headers.
func (c *Client) hijack(ctx context.Context, method, path string, body any) (net.Conn, *bufio.Reader, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, nil, err
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", c.socket)
	if err != nil {
		return nil, nil, err
	}
	// Setup honours ctx: a deadline bounds it, and cancellation closes the
	// connection under the blocked read or write.
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stop:
		}
	}()
	fail := func(err error) (net.Conn, *bufio.Reader, error) {
		close(stop)
		<-done
		_ = conn.Close()
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return nil, nil, err
	}

	req, err := http.NewRequest(method, "http://engine"+path, strings.NewReader(string(payload)))
	if err != nil {
		return fail(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "tcp")
	if err := req.Write(conn); err != nil {
		return fail(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, req)
	if err != nil {
		return fail(err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols && resp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		var m struct {
			Message string `json:"message"`
		}
		msg := strings.TrimSpace(string(data))
		if json.Unmarshal(data, &m) == nil && m.Message != "" {
			msg = m.Message
		}
		return fail(&APIError{Status: resp.StatusCode, Message: msg})
	}
	// After the headers the connection carries the raw stream, so the
	// response body is deliberately left unread.
	close(stop)
	<-done
	if ctx.Err() != nil {
		_ = conn.Close()
		return nil, nil, ctx.Err()
	}
	return conn, br, nil
}

// demuxStream copies the engine's framed output to stdout and stderr until
// the stream ends. Each frame has an 8-byte header: stream id, three zero
// bytes and a big-endian length.
func demuxStream(r *bufio.Reader, stdout, stderr io.Writer) error {
	var hdr [8]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return io.EOF
			}
			return err
		}
		size := int64(binary.BigEndian.Uint32(hdr[4:8]))
		w := stdout
		if hdr[0] == 2 {
			w = stderr
		}
		if _, err := io.CopyN(w, r, size); err != nil {
			return err
		}
	}
}

type execSession struct {
	c      *Client
	conn   net.Conn
	execID string
	stdout *io.PipeReader
	stderr *io.PipeReader

	once sync.Once
}

func (s *execSession) Stdin() io.Writer  { return s.conn }
func (s *execSession) Stdout() io.Reader { return s.stdout }
func (s *execSession) Stderr() io.Reader { return s.stderr }

// finish releases the connection and, on Podman, the exec record. It runs
// when the stream ends or on Close, whichever is first.
func (s *execSession) finish() {
	s.once.Do(func() {
		_ = s.conn.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		s.c.removeExec(ctx, s.execID)
	})
}

func (s *execSession) Close() error {
	_ = s.conn.Close() // unblocks the demux goroutine, which closes the pipes
	_ = s.stdout.CloseWithError(io.EOF)
	_ = s.stderr.CloseWithError(io.EOF)
	go s.finish()
	return nil
}
