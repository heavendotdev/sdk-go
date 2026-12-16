// Package heaven runs code in isolated Linux sandboxes for coding agents.
// Use Client.WithSandbox for temporary work or Client.CreateSandbox to
// keep a sandbox across connections. The Computer API is for legacy pools.
package heaven

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config selects the Heaven origin and the key sent there. Empty values use
// HEAVEN_DOMAIN (default heaven.dev) and HEAVEN_API_KEY. Without a key or
// an explicit BaseURL, sandbox requests use the project saved by hvn auth login.
type Config struct {
	BaseURL   string
	APIKey    string
	Transport http.RoundTripper
}

// Leave the credential out of diagnostic output, including %#v.
func (cfg Config) String() string   { return "heaven.Config" }
func (cfg Config) GoString() string { return cfg.String() }

// Client is safe for concurrent use.
type Client struct {
	login *projectLogin
	base  url.URL
	key   string
	http  *http.Client
}

func (c Client) String() string   { return "heaven.Client(" + c.base.Host + ")" }
func (c Client) GoString() string { return c.String() }

// New creates a client configured for one Heaven origin.
func New(cfg Config) (*Client, error) {
	var login *projectLogin
	if cfg.APIKey == "" {
		key, set := os.LookupEnv("HEAVEN_API_KEY")
		if !set && cfg.BaseURL == "" {
			var err error
			login, err = readProjectLogin()
			if err != nil {
				return nil, err
			}
			cfg.BaseURL = "https://" + login.host
		} else if key == "" {
			return nil, errors.New("heaven: set HEAVEN_API_KEY or Config.APIKey")
		}
		cfg.APIKey = key
	}
	if cfg.BaseURL == "" {
		domain := os.Getenv("HEAVEN_DOMAIN")
		if domain == "" {
			domain = "heaven.dev"
		}
		cfg.BaseURL = "https://" + domain
	}
	u, err := url.Parse(cfg.BaseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.EscapedPath() != "" && u.EscapedPath() != "/") {
		return nil, errors.New("heaven: BaseURL must be an HTTPS origin")
	}
	loopback := u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Scheme != "https" && !(u.Scheme == "http" && loopback) {
		return nil, errors.New("heaven: HTTP requires a loopback address")
	}
	httpClient := &http.Client{
		Transport:     cfg.Transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Client{login: login, base: *u, key: cfg.APIKey, http: httpClient}, nil
}

// NewRequestID makes a key that the caller can save before sending a change.
func NewRequestID() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

// APIError is a refusal from Heaven or an unreadable response. Kind "unknown"
// means the change may have happened. RequestID identifies the change when
// it accepts an idempotency key. ReferenceID is the response header for support.
type APIError struct {
	Kind        string `json:"kind"`
	Message     string `json:"message"`
	RequestID   string `json:"request_id,omitempty"`
	OperationID string `json:"operation_id,omitempty"`
	URL         string `json:"url,omitempty"`
	RetryAfter  int    `json:"retry_after,omitempty"` // seconds
	Action      *struct {
		Command string `json:"command"`
		Line    string `json:"line"`
	} `json:"action,omitempty"`
	Status      int    `json:"-"`
	ReferenceID string `json:"-"`
	cause       error
}

func (e *APIError) Error() string { return fmt.Sprintf("heaven: %s: %s", e.Kind, e.Message) }
func (e *APIError) Unwrap() error { return e.cause }

// Reply retains the full JSON data of a catalog command. ExitStatus can be
// nonzero on HTTP 200 when some targets were refused.
type Reply struct {
	Data       json.RawMessage
	RequestID  string
	ExitStatus int
}

type call struct {
	method, path, key string
	query             url.Values
	body              any
	// The server may hold an operation read for longer than the usual timeout.
	wait time.Duration
	// A sandbox file transfer carries raw bytes and has its own budget.
	files bool
}

func (c *Client) send(ctx context.Context, s call) (Reply, error) {
	raw, binary := s.body.([]byte)
	if s.body != nil && !binary {
		var err error
		raw, err = json.Marshal(s.body)
		if err != nil {
			return Reply{}, err
		}
	}
	budget := max(time.Minute, s.wait+10*time.Second)
	if s.files {
		budget = 90 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	target := c.base
	target.Path = s.path
	target.RawQuery = s.query.Encode()
	key := c.key
	if c.login != nil {
		if !sandboxRoute(s.path) && s.path != projectPath {
			return Reply{}, errors.New("heaven: use an API key outside the signed-in project")
		}
		q := target.Query()
		if q.Has("project") && q.Get("project") != c.login.project {
			return Reply{}, errors.New("heaven: choose the project with hvn project use")
		}
		q.Set("project", c.login.project)
		target.RawQuery = q.Encode()
		key = c.login.token
	}
	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, s.method, target.String(), bytes.NewReader(raw))
		if err != nil {
			return Reply{}, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", userAgent)
		if binary {
			req.Header.Set("Content-Type", "application/octet-stream")
		} else if s.body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if s.key != "" {
			req.Header.Set("Idempotency-Key", s.key)
		}
		resp, err := c.http.Do(req)
		if err == nil {
			var reply Reply
			reply, err = readReply(resp, s)
			if err == nil {
				return reply, nil
			}
			var api *APIError
			if errors.As(err, &api) {
				return Reply{}, api
			}
		}
		// Only repeat a read or a change identified before its first send.
		if attempt != 0 || ctx.Err() != nil || (s.key == "" && s.method != http.MethodGet) {
			return Reply{}, unreadable(s, resp, err)
		}
	}
}

func unreadable(s call, resp *http.Response, cause error) *APIError {
	e := &APIError{Kind: "unknown", Message: "no usable reply; the change may have happened", RequestID: s.key, cause: cause}
	if s.method == http.MethodGet {
		e.Kind, e.Message = "unavailable", "no usable reply to the read"
	}
	if resp != nil {
		e.Status = resp.StatusCode
		e.ReferenceID = resp.Header.Get("Heaven-Request-Id")
	}
	return e
}

func readReply(resp *http.Response, s call) (Reply, error) {
	defer resp.Body.Close()
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return Reply{}, unreadable(s, resp, errors.New("redirect refused"))
	}
	var body struct {
		Version int
		Data    json.RawMessage
		Error   *APIError
	}
	dec := json.NewDecoder(resp.Body)
	if sandboxRoute(s.path) || (s.path == projectPath && resp.StatusCode == 200) {
		if s.method == "GET" && s.files && resp.StatusCode == 200 {
			raw, err := io.ReadAll(resp.Body)
			return Reply{Data: raw}, err
		}
		body.Version = 1
		if resp.StatusCode >= 400 {
			var problem struct{ Code, Error string }
			if err := dec.Decode(&problem); err != nil {
				return Reply{}, err
			}
			body.Error = &APIError{Kind: problem.Code, Message: problem.Error}
		} else if err := dec.Decode(&body.Data); err != nil {
			return Reply{}, err
		}
	} else if err := dec.Decode(&body); err != nil {
		return Reply{}, err
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return Reply{}, errors.New("invalid data after the response")
	}
	ref := resp.Header.Get("Heaven-Request-Id")
	if e := body.Error; body.Version == 1 && e != nil && e.Kind != "" && e.Message != "" {
		e.Status, e.ReferenceID = resp.StatusCode, ref
		if e.RequestID == "" {
			e.RequestID = s.key
		}
		if e.RetryAfter == 0 {
			if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && secs > 0 {
				e.RetryAfter = secs
			}
		}
		return Reply{}, e
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || body.Version != 1 || len(body.Data) == 0 || bytes.Equal(body.Data, []byte("null")) {
		// A response without a Heaven envelope cannot confirm whether a change ran.
		return Reply{}, unreadable(s, resp, fmt.Errorf("unexpected HTTP %d response", resp.StatusCode))
	}
	exit, _ := strconv.Atoi(resp.Header.Get("Heaven-Exit-Status"))
	if ref == "" {
		ref = s.key
	}
	return Reply{Data: body.Data, RequestID: ref, ExitStatus: exit}, nil
}

func typed[T any](ctx context.Context, c *Client, s call) (T, error) {
	var result T
	reply, err := c.send(ctx, s)
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal(reply.Data, &result); err != nil {
		e := unreadable(s, nil, err)
		e.ReferenceID = reply.RequestID
		return result, e
	}
	return result, nil
}

func change(path string, body any, key string) (call, error) {
	if key == "" {
		var err error
		key, err = NewRequestID()
		if err != nil {
			return call{}, err
		}
	}
	if len(key) > 128 || strings.ContainsAny(key, "\r\n") || strings.TrimSpace(key) != key {
		return call{}, errors.New("heaven: invalid request ID")
	}
	return call{method: http.MethodPost, path: path, body: body, key: key}, nil
}
