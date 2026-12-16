//go:build e2e

package e2e

// A minimal Matrix client: shared-secret registration, login, rooms,
// messages, media, to-device messages and sync tokens. net/http only.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha1" //nolint:gosec // the shared-secret registration API is defined with HMAC-SHA1
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type matrixClient struct {
	base     string
	token    string
	userID   string
	deviceID string
	hc       *http.Client
}

type matrixError struct {
	Status  int
	ErrCode string `json:"errcode"`
	Message string `json:"error"`
	Retry   int    `json:"retry_after_ms"`
}

func (e *matrixError) Error() string {
	return fmt.Sprintf("HTTP %d %s: %s", e.Status, e.ErrCode, e.Message)
}

func newMatrixClient(base string) *matrixClient {
	return &matrixClient{base: base, hc: &http.Client{Timeout: 30 * time.Second}}
}

// do sends a request and decodes a JSON answer into out. Rate-limited
// requests are retried after the delay the server asks for.
func (c *matrixClient) do(ctx context.Context, method, path string, body io.Reader, contentType string, out any) error {
	var raw []byte
	if body != nil {
		var err error
		if raw, err = io.ReadAll(body); err != nil {
			return err
		}
	}
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(raw))
		if err != nil {
			return err
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			return err
		}
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
		if resp.StatusCode/100 != 2 {
			me := &matrixError{Status: resp.StatusCode}
			_ = json.Unmarshal(data, me)
			if me.Message == "" {
				me.Message = strings.TrimSpace(string(data))
			}
			if resp.StatusCode == http.StatusTooManyRequests && attempt < 20 {
				wait := time.Duration(max(me.Retry, 200)) * time.Millisecond
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(wait):
				}
				continue
			}
			return me
		}
		if out == nil {
			return nil
		}
		if b, ok := out.(*[]byte); ok {
			*b = data
			return nil
		}
		return json.Unmarshal(data, out)
	}
}

func (c *matrixClient) jsonCall(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	return c.do(ctx, method, path, body, "application/json", out)
}

// register creates an admin user through the shared-secret registration
// API and logs the client in as that user.
func (c *matrixClient) register(ctx context.Context, secret, user, password string) error {
	var nonce struct {
		Nonce string `json:"nonce"`
	}
	if err := c.jsonCall(ctx, http.MethodGet, "/_synapse/admin/v1/register", nil, &nonce); err != nil {
		return fmt.Errorf("get registration nonce: %w", err)
	}
	mac := hmac.New(sha1.New, []byte(secret))
	mac.Write([]byte(nonce.Nonce + "\x00" + user + "\x00" + password + "\x00admin"))
	var res struct {
		AccessToken string `json:"access_token"`
		UserID      string `json:"user_id"`
	}
	err := c.jsonCall(ctx, http.MethodPost, "/_synapse/admin/v1/register", map[string]any{
		"nonce": nonce.Nonce, "username": user, "password": password, "admin": true,
		"mac": hex.EncodeToString(mac.Sum(nil)),
	}, &res)
	if err != nil {
		return fmt.Errorf("register %s: %w", user, err)
	}
	c.userID = res.UserID
	return nil
}

func (c *matrixClient) login(ctx context.Context, user, password string) error {
	var res struct {
		AccessToken string `json:"access_token"`
		UserID      string `json:"user_id"`
		DeviceID    string `json:"device_id"`
	}
	err := c.jsonCall(ctx, http.MethodPost, "/_matrix/client/v3/login", map[string]any{
		"type":       "m.login.password",
		"identifier": map[string]string{"type": "m.id.user", "user": user},
		"password":   password,
	}, &res)
	if err != nil {
		return fmt.Errorf("log in as %s: %w", user, err)
	}
	c.token, c.userID, c.deviceID = res.AccessToken, res.UserID, res.DeviceID
	return nil
}

// unlimit turns off rate limiting for the logged-in admin.
func (c *matrixClient) unlimit(ctx context.Context) error {
	return c.jsonCall(ctx, http.MethodPost,
		"/_synapse/admin/v1/users/"+url.PathEscape(c.userID)+"/override_ratelimit",
		map[string]int{"messages_per_second": 0, "burst_count": 0}, nil)
}

func (c *matrixClient) createRoom(ctx context.Context, name string) (string, error) {
	var res struct {
		RoomID string `json:"room_id"`
	}
	if err := c.jsonCall(ctx, http.MethodPost, "/_matrix/client/v3/createRoom",
		map[string]any{"name": name, "preset": "private_chat"}, &res); err != nil {
		return "", fmt.Errorf("create room: %w", err)
	}
	return res.RoomID, nil
}

func (c *matrixClient) send(ctx context.Context, room, body string) (string, error) {
	var res struct {
		EventID string `json:"event_id"`
	}
	txn := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	err := c.jsonCall(ctx, http.MethodPut,
		"/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/send/m.room.message/"+txn,
		map[string]string{"msgtype": "m.text", "body": body}, &res)
	if err != nil {
		return "", fmt.Errorf("send %q: %w", body, err)
	}
	return res.EventID, nil
}

// upload stores content and returns its mxc:// URI.
func (c *matrixClient) upload(ctx context.Context, name string, content []byte) (string, error) {
	var res struct {
		ContentURI string `json:"content_uri"`
	}
	err := c.do(ctx, http.MethodPost, "/_matrix/media/v3/upload?filename="+url.QueryEscape(name),
		bytes.NewReader(content), "application/octet-stream", &res)
	if err != nil {
		return "", fmt.Errorf("upload %s: %w", name, err)
	}
	if !strings.HasPrefix(res.ContentURI, "mxc://") {
		return "", fmt.Errorf("upload %s: unexpected content URI %q", name, res.ContentURI)
	}
	return res.ContentURI, nil
}

// download fetches media through the authenticated media API.
func (c *matrixClient) download(ctx context.Context, mxc string) ([]byte, error) {
	rest, ok := strings.CutPrefix(mxc, "mxc://")
	server, id, ok2 := strings.Cut(rest, "/")
	if !ok || !ok2 {
		return nil, fmt.Errorf("bad mxc URI %q", mxc)
	}
	var data []byte
	err := c.do(ctx, http.MethodGet,
		"/_matrix/client/v1/media/download/"+url.PathEscape(server)+"/"+url.PathEscape(id), nil, "", &data)
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", mxc, err)
	}
	return data, nil
}

// history returns the bodies of every m.room.message in the room, oldest
// first.
func (c *matrixClient) history(ctx context.Context, room string) ([]string, error) {
	var bodies []string
	from := ""
	for range 100 {
		q := url.Values{"dir": {"b"}, "limit": {"200"}}
		if from != "" {
			q.Set("from", from)
		}
		var page struct {
			Chunk []struct {
				Type    string `json:"type"`
				Content struct {
					Body string `json:"body"`
				} `json:"content"`
			} `json:"chunk"`
			End string `json:"end"`
		}
		if err := c.jsonCall(ctx, http.MethodGet,
			"/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/messages?"+q.Encode(), nil, &page); err != nil {
			return nil, fmt.Errorf("read room history: %w", err)
		}
		for _, ev := range page.Chunk {
			if ev.Type == "m.room.message" {
				bodies = append(bodies, ev.Content.Body)
			}
		}
		if page.End == "" || len(page.Chunk) == 0 {
			for i, j := 0, len(bodies)-1; i < j; i, j = i+1, j-1 {
				bodies[i], bodies[j] = bodies[j], bodies[i]
			}
			return bodies, nil
		}
		from = page.End
	}
	return nil, errors.New("room history did not end")
}

// health reports whether Synapse answers /health.
func (c *matrixClient) health(ctx context.Context) error {
	var b []byte
	return c.do(ctx, http.MethodGet, "/health", nil, "", &b)
}

// sendToDevice sends one to-device message of type evType to a device of a
// user.
func (c *matrixClient) sendToDevice(ctx context.Context, evType, user, device string, content map[string]any) error {
	txn := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	err := c.jsonCall(ctx, http.MethodPut,
		"/_matrix/client/v3/sendToDevice/"+url.PathEscape(evType)+"/"+txn,
		map[string]any{"messages": map[string]any{user: map[string]any{device: content}}}, nil)
	if err != nil {
		return fmt.Errorf("send a to-device message to %s %s: %w", user, device, err)
	}
	return nil
}

// toDeviceEvent is a to-device message as a sync returns it.
type toDeviceEvent struct {
	Type    string         `json:"type"`
	Sender  string         `json:"sender"`
	Content map[string]any `json:"content"`
}

// toDeviceSync makes a sliding sync request (MSC4186, the one Element X
// makes) with only the to-device extension, from since ("" for none), and
// returns the extension's next_batch and messages.
func (c *matrixClient) toDeviceSync(ctx context.Context, since string) (string, []toDeviceEvent, error) {
	ext := map[string]any{"enabled": true}
	if since != "" {
		ext["since"] = since
	}
	var res struct {
		Extensions struct {
			ToDevice *struct {
				NextBatch string          `json:"next_batch"`
				Events    []toDeviceEvent `json:"events"`
			} `json:"to_device"`
		} `json:"extensions"`
	}
	err := c.jsonCall(ctx, http.MethodPost, "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=0",
		map[string]any{"lists": map[string]any{}, "extensions": map[string]any{"to_device": ext}}, &res)
	if err != nil {
		return "", nil, fmt.Errorf("sliding sync (to-device since %q): %w", since, err)
	}
	td := res.Extensions.ToDevice
	if td == nil || td.NextBatch == "" {
		return "", nil, fmt.Errorf("sliding sync (to-device since %q): no to-device extension in the answer", since)
	}
	return td.NextBatch, td.Events, nil
}

// syncToken makes a /sync request from since ("" for an initial sync), with
// a filter that leaves out every room, and returns next_batch.
func (c *matrixClient) syncToken(ctx context.Context, since string) (string, error) {
	q := url.Values{"timeout": {"0"}, "filter": {`{"room":{"rooms":[]},"presence":{"types":[]}}`}}
	if since != "" {
		q.Set("since", since)
	}
	var res struct {
		NextBatch string `json:"next_batch"`
	}
	if err := c.jsonCall(ctx, http.MethodGet, "/_matrix/client/v3/sync?"+q.Encode(), nil, &res); err != nil {
		return "", fmt.Errorf("sync since %q: %w", since, err)
	}
	if res.NextBatch == "" {
		return "", fmt.Errorf("sync since %q: no next_batch", since)
	}
	return res.NextBatch, nil
}
