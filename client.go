// Package heaven runs code in isolated Linux sandboxes for coding agents.
// Use Client.WithSandbox for temporary work or Client.CreateSandbox to
// keep a sandbox across connections.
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
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"
)

// Config selects the Heaven origin and the key sent there. Empty values use
// HEAVEN_DOMAIN (default heaven.dev) and HEAVEN_API_KEY. Without a key or
// an explicit BaseURL, sandbox requests use the project saved by hvn auth login.
type Config struct {
	BaseURL   string
	APIKey    string
	Transport http.RoundTripper
	// MaxRetries is how many more times a request is sent when Heaven is
	// busy or restarting, or when the connection is lost. Zero means 3, and
	// a negative number means never. A change always carries the same
	// idempotency key, so it is never done twice.
	MaxRetries int
}

// Leave the credential out of diagnostic output, including %#v.
func (cfg Config) String() string   { return "heaven.Config" }
func (cfg Config) GoString() string { return cfg.String() }

// Client is safe for concurrent use.
type Client struct {
	login   *projectLogin
	base    url.URL
	key     string
	http    *http.Client
	retries int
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
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 3
	}
	httpClient := &http.Client{
		Transport:     cfg.Transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Client{login: login, base: *u, key: cfg.APIKey, http: httpClient, retries: cfg.MaxRetries}, nil
}

// NewIdempotencyKey makes a key for a change. Make it before you send the
// change, and save it if you may need to send it again.
func NewIdempotencyKey() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

// APIError is a request that Heaven refused, or one that got no usable
// answer. Branch on Code and show Message, whose wording can change. Heaven
// can add codes, so keep a default case.
//
// Three codes come from the SDK itself. "no_answer" means that no usable
// answer arrived. "sandbox_failed" and "job_failed" mean that a wait ended
// without the result it was for.
type APIError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	Field      string `json:"field"`      // The option that is wrong.
	Permission string `json:"permission"` // The permission that the key lacks.
	State      string `json:"state"`      // The state that ruled the request out.
	Run        string `json:"run"`        // The run to look at.
	Job        string `json:"-"`          // The command to look at.
	Limit      int64  `json:"limit"`      // The limit that was hit.
	// MissingMicros is how much credit is missing, in millionths of a US dollar.
	MissingMicros int64 `json:"missing_micros"`
	// RetryAfterSeconds is above zero when nothing is wrong with the
	// request. The SDK sent it again after this wait, and it was still refused.
	RetryAfterSeconds int `json:"retry_after_seconds"`
	// IdempotencyKey is what the change was sent with. Send the same change
	// with it again and it is never done twice.
	IdempotencyKey string `json:"-"`
	Status         int    `json:"-"` // The HTTP status, or zero when no answer arrived.
	cause          error
	again          bool
}

func (e *APIError) Error() string { return "heaven: " + e.Message }
func (e *APIError) Unwrap() error { return e.cause }

type call struct {
	method, path, key string
	query             url.Values
	body              any
	hold              int  // Seconds that Heaven may hold the answer.
	files             bool // The body or the answer is a file's bytes.
}

// The longest wait between two tries.
const maxRetryAfter = 60

func (c *Client) send(ctx context.Context, s call) ([]byte, error) {
	raw, binary := s.body.([]byte)
	if s.body != nil && !binary {
		var err error
		raw, err = json.Marshal(s.body)
		if err != nil {
			return nil, err
		}
	}
	target, key := c.base, c.key
	target.Path = s.path
	query := url.Values{}
	for name, values := range s.query {
		query[name] = values
	}
	if s.hold > 0 && s.method != http.MethodPost {
		query.Set("wait_seconds", fmt.Sprint(s.hold))
	}
	if c.login != nil {
		query.Set("project", c.login.project)
		key = c.login.token
	}
	target.RawQuery = query.Encode()
	budget := time.Minute + time.Duration(s.hold)*time.Second
	if s.files {
		budget = 90 * time.Second
	}
	try := func() ([]byte, *APIError) {
		ctx, cancel := context.WithTimeout(ctx, budget)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, s.method, target.String(), bytes.NewReader(raw))
		if err != nil {
			return nil, &APIError{Code: "invalid_request", Message: err.Error()}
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
		var data []byte
		if err == nil {
			data, err = io.ReadAll(resp.Body)
			resp.Body.Close()
		}
		if err != nil {
			why := "The connection to Heaven failed."
			if ctx.Err() == context.DeadlineExceeded {
				why = "Heaven did not answer in time."
			}
			return nil, noAnswer(why, s.key, 0, err)
		}
		return readAnswer(resp.StatusCode, data, s)
	}
	for attempt := 0; ; attempt++ {
		data, err := try()
		if err == nil {
			return data, nil
		}
		if !err.again || attempt >= c.retries || err.RetryAfterSeconds > maxRetryAfter || ctx.Err() != nil {
			return nil, err
		}
		// Callers that were refused together must not come back together.
		step := min(500*time.Millisecond<<attempt, 5*time.Second)
		delay := time.Duration(err.RetryAfterSeconds)*time.Second + step/2 + mathrand.N(step)
		if ctxErr := sleep(ctx, delay); ctxErr != nil {
			err.cause = errors.Join(ctxErr, err.cause)
			return nil, err
		}
	}
}

func readAnswer(status int, data []byte, s call) ([]byte, *APIError) {
	ok := status >= 200 && status < 300
	if ok && s.files && s.method == http.MethodGet {
		return data, nil
	}
	var body struct{ Error *APIError }
	if json.Unmarshal(data, &body) == nil && len(data) > 0 && data[0] == '{' {
		if ok {
			return data, nil
		}
		if e := body.Error; e != nil && e.Code != "" && e.Message != "" {
			// This field alone says that the same request can be sent again.
			e.Status, e.IdempotencyKey, e.again = status, s.key, e.RetryAfterSeconds > 0
			return nil, e
		}
	}
	// A proxy's page, or an answer that was cut short.
	e := noAnswer(fmt.Sprintf("HTTP %d came back without an answer from Heaven.", status), s.key, status, nil)
	e.again = ok || status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
	return nil, e
}

// noAnswer says what an answer that never came means. A read changed
// nothing. A change may have been made before its answer was lost.
func noAnswer(why, key string, status int, cause error) *APIError {
	next := "Try again in a moment."
	if key != "" {
		next = "The change may or may not have been made. Send it again with idempotency key " + key + " to find out. It is never made twice."
	}
	return &APIError{Code: "no_answer", Message: why + " " + next, IdempotencyKey: key, Status: status, cause: cause, again: true}
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		// The timer and the caller's deadline can fire together.
		if end, ok := ctx.Deadline(); ok && !time.Now().Before(end) {
			return context.DeadlineExceeded
		}
		return ctx.Err()
	}
}

func typed[T any](ctx context.Context, c *Client, s call) (T, error) {
	var result T
	data, err := c.send(ctx, s)
	if err != nil {
		return result, err
	}
	if err := json.Unmarshal(data, &result); err != nil {
		return result, noAnswer("Heaven's answer could not be read.", s.key, 0, err)
	}
	return result, nil
}

func change(path string, body any, key string) (call, error) {
	if key == "" {
		var err error
		key, err = NewIdempotencyKey()
		if err != nil {
			return call{}, err
		}
	}
	if err := segment("idempotency key", key); err != nil {
		return call{}, err
	}
	return call{method: http.MethodPost, path: path, body: body, key: key}, nil
}
