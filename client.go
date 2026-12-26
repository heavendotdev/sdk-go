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
	"maps"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// Config selects the Heaven origin and the key sent there. Empty values use
// HEAVEN_DOMAIN (default heaven.dev) and HEAVEN_API_KEY. Without a key or
// an explicit BaseURL, sandbox requests use the project saved by hvn auth login.
type Config struct {
	BaseURL   string
	APIKey    string
	Transport http.RoundTripper
	// MaxRetries is how many more times a request is sent when Heaven is
	// busy or restarting, or when the connection is lost. Zero means 5, and
	// a negative number means never. A change always carries the same
	// idempotency key, so it is never done twice. Waits, streams and copies
	// that have begun go on reading for up to 5 minutes after Heaven
	// stopped answering, and never past their context, unless MaxRetries is
	// negative.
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
		}
		cfg.APIKey = key
	}
	// A key read from a file often ends in a newline. An error about any
	// other character must not repeat the key.
	cfg.APIKey = strings.TrimSpace(cfg.APIKey)
	if login == nil && cfg.APIKey == "" {
		return nil, errors.New("heaven: set HEAVEN_API_KEY or Config.APIKey")
	}
	if strings.ContainsFunc(cfg.APIKey, func(r rune) bool { return r < '!' || r > '~' }) {
		return nil, errors.New("heaven: the project key has a space or another character that keys do not have. Copy the key again")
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
		// Together at least 6 seconds, which outlasts a restart of the API.
		cfg.MaxRetries = 5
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
// Some codes come from the SDK itself. "no_answer" means that no usable
// answer arrived. "sandbox_failed" and "job_failed" mean that a wait ended
// without the result it was for, "cleanup_failed" that a new sandbox is left
// that did not start, "file_refused" that a copy could not be made,
// "stdin_closed" that a command takes no more input, "stdin_offset" that you
// must say where its input goes on, and "stdin_conflict" that these bytes do
// not fit what was sent before or what someone else wrote.
type APIError struct {
	Code       string `json:"code"`
	Message    string `json:"message"`
	Field      string `json:"field"`      // The option that is wrong.
	Permission string `json:"permission"` // The permission that the key lacks.
	State      string `json:"state"`      // The state that ruled the request out.
	Run        string `json:"run"`        // The run to look at.
	Job        string `json:"-"`          // The command to look at. After an Exec with OutcomeUnknown, it may not exist.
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
	unsure         bool
	raw            string
}

func (e *APIError) Error() string { return "heaven: " + e.Message }
func (e *APIError) Unwrap() error { return e.cause }

// OutcomeUnknown says that the change may have been made although it failed.
// The answer to one of its tries was lost or could not be read, or Heaven
// answered that it was unavailable, or that it sent on an earlier request with
// this key. Code and Status are those of the last try, which can be a refusal
// that is only about that one. It is false for a read, for what was never
// sent, and if Heaven refused every try.
//
// What to do depends on Code. If it is "outcome_unknown", the sandbox itself
// could not tell. The same key only gets that answer again, so look at the
// files and then decide. In every other case, make the same call again with
// the same options and this IdempotencyKey. It is never made twice, and you
// get its result. A new key can make it twice. For Exec, Job is also the ID
// that the command has if it was started. Read it with GetJob if the same call
// is refused again, for example because the sandbox is paused by now.
func (e *APIError) OutcomeUnknown() bool { return e.unsure || e.Code == "outcome_unknown" }

// Raw is the refusal as Heaven sent it, a JSON object. It also has the
// fields that this version of the SDK does not know. It is empty for an error
// that comes from the SDK itself.
func (e *APIError) Raw() json.RawMessage { return json.RawMessage(e.raw) }

// call is a request of the contract and how the SDK sends it.
type call struct {
	contract.Request
	err error // Why there is no request. Nothing is sent then.
	key string
	// changes means that it is no read, so a lost answer leaves its outcome
	// unknown. unsure means that an earlier request with this key did.
	changes, unsure bool

	hold  int  // Seconds that Heaven may hold the answer, as the request says.
	files bool // The body or the answer is a file's bytes.
	// going is part of a wait, a stream or a copy that has begun, so it
	// outlasts a lost connection or a release of Heaven.
	going bool
}

// request is what a function of the contract returned, as a read.
func request(r contract.Request, err error) call { return call{Request: r, err: err} }

// change makes it a change with an idempotency key.
func (s call) change(key string) call {
	if s.err != nil {
		return s
	}
	if key == "" {
		key, s.err = NewIdempotencyKey()
	} else {
		s.err = segment("idempotency key", key)
	}
	s.key, s.changes = key, true
	return s
}

// changeKey is the key to send a change again with. A read has none.
func (s call) changeKey() string {
	if !s.changes {
		return ""
	}
	return s.key
}

// noAnswer says what an answer that never came means. A read changed
// nothing. A change may have been made before its answer was lost.
func (s call) noAnswer(why string, status int, cause error) *APIError {
	key, next := s.changeKey(), "Try again in a moment."
	if key != "" {
		next = "The change may or may not have been made. Send it again with idempotency key " + key + " to find out. It is never made twice."
	}
	return &APIError{Code: "no_answer", Message: why + " " + next, IdempotencyKey: key, Status: status, cause: cause, again: true, unsure: s.changes}
}

// errNameless is the cause of a no_answer about an answer that did arrive.
var errNameless = errors.New("the answer lacks an ID or a state")

// identified refuses an answer that does not say which sandbox or command it is
// about, or what state that is in. It could run and cost money with nobody able
// to find it. Anything else can be missing or new, as in an answer from an older
// or a newer Heaven.
func (s call) identified(what, id, state string) error {
	if segment(what, id) != nil {
		return s.noAnswer("Heaven's answer does not say which "+what+" it is about.", 0, errNameless)
	}
	if state == "" {
		err := s.noAnswer("Heaven's answer does not say what "+what+" "+id+" is doing.", 0, errNameless)
		if what == "command" {
			err.Job = id
		}
		return err
	}
	return nil
}

// The longest wait between two tries.
const maxRetryAfter = 60

// reconnect is how long a request that is going on is sent again after the
// first failed try.
const reconnect = 5 * time.Minute

func (c *Client) send(ctx context.Context, s call) ([]byte, error) {
	if s.err != nil {
		return nil, s.err
	}
	raw := s.Content
	if s.Body != nil {
		var err error
		raw, err = json.Marshal(s.Body)
		if err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, &APIError{Code: "no_answer", Message: "The context had already ended, so nothing was sent.", IdempotencyKey: s.changeKey(), cause: err, unsure: s.unsure}
	}
	target, key := c.base, c.key
	target.Path = s.Path
	query := url.Values{}
	maps.Copy(query, s.Query)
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
		req, err := http.NewRequestWithContext(ctx, s.Method, target.String(), bytes.NewReader(raw))
		if err != nil {
			return nil, &APIError{Code: "invalid_request", Message: err.Error()}
		}
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Accept", "application/json")
		agent, untracked := about(os.Getenv)
		req.Header.Set("User-Agent", agent)
		if untracked {
			req.Header.Set("DNT", "1")
		}
		if s.Body != nil {
			req.Header.Set("Content-Type", "application/json")
		} else if s.Content != nil {
			req.Header.Set("Content-Type", "application/octet-stream")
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
			return nil, s.noAnswer(why, 0, err)
		}
		return readAnswer(resp.StatusCode, data, s)
	}
	unsure := s.unsure
	var lost time.Time
	for attempt := 0; ; attempt++ {
		data, err := try()
		if err == nil {
			return data, nil
		}
		// A refusal is about this try. One before it may have made the change.
		unsure = unsure || err.unsure
		err.unsure = unsure
		if lost.IsZero() {
			lost = time.Now()
		}
		more := attempt < c.retries || s.going && c.retries > 0 && time.Since(lost) < reconnect
		if !err.again || !more || err.RetryAfterSeconds > maxRetryAfter || ctx.Err() != nil {
			return nil, err
		}
		// Callers that were refused together must not come back together.
		step := min(500*time.Millisecond<<min(attempt, 4), 5*time.Second)
		delay := time.Duration(err.RetryAfterSeconds)*time.Second + step/2 + mathrand.N(step)
		if ctxErr := sleep(ctx, delay); ctxErr != nil {
			err.cause = errors.Join(ctxErr, err.cause)
			return nil, err
		}
	}
}

func readAnswer(status int, data []byte, s call) ([]byte, *APIError) {
	ok := status >= 200 && status < 300
	if ok && s.Raw {
		return data, nil
	}
	var body struct{ Error json.RawMessage }
	if json.Unmarshal(data, &body) == nil && len(data) > 0 && data[0] == '{' {
		if ok {
			return data, nil
		}
		if p := contract.ReadProblem(data); p != nil {
			return nil, refusalOf(p, string(body.Error), status, s)
		}
	}
	// A proxy's page, or an answer that was cut short.
	e := s.noAnswer(fmt.Sprintf("HTTP %d came back without an answer from Heaven.", status), status, nil)
	e.again = ok || proxyFailure(status)
	return nil, e
}

// proxyFailure is a status that a proxy answers with its own page when it
// could not reach Heaven or Heaven failed for a moment, such as Cloudflare's
// 520 to 530. Heaven's own refusals say what they are in JSON.
func proxyFailure(status int) bool {
	switch status {
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return status >= 520 && status <= 530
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

// typed reads an answer as it is. A Heaven from before a field leaves it out,
// and it is the zero value then.
func typed[T any](ctx context.Context, c *Client, s call) (T, error) {
	return decoded(ctx, c, s, func(data []byte) (v T, err error) {
		err = json.Unmarshal(data, &v)
		return v, err
	})
}

// whole is typed for answers that had all of their fields from the start, so
// one without them says nothing: it is no 0, no "false" and no empty list.
func whole[T contract.Answer](ctx context.Context, c *Client, s call) (T, error) {
	return decoded(ctx, c, s, contract.Read[T])
}

func decoded[T any](ctx context.Context, c *Client, s call, read func([]byte) (T, error)) (T, error) {
	data, err := c.send(ctx, s)
	if err != nil {
		var none T
		return none, err
	}
	v, err := read(data)
	if err != nil {
		return v, s.noAnswer("Heaven's answer could not be read.", 0, err)
	}
	return v, nil
}
