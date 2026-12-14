package heaven

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

const sandboxPath = "/v1/sandbox/"

// Sandbox is a status snapshot. Keep ID and Ticket for reconnecting.
// Numeric timestamps are Unix nanoseconds. A wait returns a new snapshot.
type Sandbox struct {
	ID                                               string `json:"sandbox"`
	Name, Ticket, Phase, Reason, Outcome, Checkpoint string
	CreatedAt                                        string `json:"created_at,omitempty"` // RFC 3339 when listed
	Pending                                          bool
	Enqueued, Expires, Deadline                      int64
	Usage                                            struct{ Rate, Held, Charged, Elapsed int64 }
	client                                           *Client
	expected                                         string
}

// SandboxOptions sets optional creation fields. Detached returns after
// acceptance. Reuse RequestID only for an exact retry.
type SandboxOptions struct {
	Name      string `json:"name,omitempty"`
	Size      string `json:"size,omitempty"`
	Seconds   int    `json:"seconds,omitempty"`
	Detached  bool   `json:"-"`
	RequestID string `json:"-"`
}

// SandboxChange selects a caller-supplied request ID and whether to detach.
type SandboxChange struct {
	RequestID string
	Detached  bool
}

// SandboxJob is the combined output and optional exit code of a command.
type SandboxJob struct {
	Sandbox, Job, Phase string
	Pending             bool
	Output              []byte
	ExitCode            *int `json:"exit_code"`
	client              *Client
}

// SandboxLogs is one chunk of output. Continue at Next while Pending.
type SandboxLogs struct {
	Output   []byte
	Next     int64
	Pending  bool
	ExitCode *int `json:"exit_code"`
}

// SandboxPreview describes a published port and revision.
type SandboxPreview struct {
	URL, Name, Visibility string
	Port                  int
	Revision              int64
}

// PreviewOptions defaults to private. ExpiresIn is in seconds for links.
type PreviewOptions struct {
	Visibility string
	ExpiresIn  int
	RequestID  string
}

// SandboxWallet reports project balances in microdollars.
type SandboxWallet struct{ Cap, Funded, Held, Spent, Available int64 }

func sandboxRead(route string, q url.Values) call {
	return call{method: "GET", path: sandboxPath + route, query: q}
}

func (c *Client) sandbox(ctx context.Context, s call) (Sandbox, error) {
	box, err := typed[Sandbox](ctx, c, s)
	if err != nil {
		return Sandbox{}, err
	}
	if box.ID == "" || box.Phase == "" || (box.Pending && box.Ticket == "") {
		return Sandbox{}, unreadable(s, nil, errors.New("incomplete sandbox status"))
	}
	box.client = c
	return box, nil
}

func (c *Client) transition(ctx context.Context, route, expected string, body any, opts SandboxChange) (Sandbox, error) {
	req, err := change(sandboxPath+route, body, opts.RequestID)
	if err != nil {
		return Sandbox{}, err
	}
	box, err := c.sandbox(ctx, req)
	if err != nil {
		return Sandbox{}, err
	}
	box.expected = expected
	if opts.Detached {
		return box, nil
	}
	return box.Wait(ctx)
}

// CreateSandbox waits for running unless Detached. If the wait times out,
// it returns the accepted handle together with the context error.
func (c *Client) CreateSandbox(ctx context.Context, opts SandboxOptions) (Sandbox, error) {
	return c.transition(ctx, "create", "running", opts, SandboxChange{opts.RequestID, opts.Detached})
}

// WithSandbox runs fn and destroys the temporary sandbox even on callback
// failure or context cancellation. Cleanup has its own one-minute deadline.
func (c *Client) WithSandbox(ctx context.Context, opts SandboxOptions, fn func(Sandbox) error) (err error) {
	opts.Detached = false
	box, err := c.CreateSandbox(ctx, opts)
	if err != nil {
		if box.Pending && box.Ticket != "" {
			return fmt.Errorf("waiting for sandbox ticket %s: %w", box.Ticket, err)
		}
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		_, closeErr := box.Destroy(cleanup, SandboxChange{})
		err = errors.Join(err, closeErr)
	}()
	return fn(box)
}

// GetSandbox reconnects by stable ID or name.
func (c *Client) GetSandbox(ctx context.Context, id string) (Sandbox, error) {
	return c.sandbox(ctx, sandboxRead("", url.Values{"sandbox": {id}}))
}

// A failed read does not mean the accepted operation failed. Keep its ID
// on the original API error, including when a callback only returns error.
func pollError(err error, id string) error {
	var api *APIError
	if errors.As(err, &api) && api.OperationID == "" {
		api.OperationID = id
	}
	return err
}

// SandboxTicket reconnects to a lifecycle operation by ticket.
func (c *Client) SandboxTicket(ctx context.Context, ticket string) (Sandbox, error) {
	box, err := c.sandbox(ctx, sandboxRead("", url.Values{"ticket": {ticket}}))
	return box, pollError(err, ticket)
}

// ListSandboxes returns the sandboxes in the project selected by the API key.
func (c *Client) ListSandboxes(ctx context.Context) ([]Sandbox, error) {
	list, err := typed[struct{ Sandboxes []Sandbox }](ctx, c, sandboxRead("", nil))
	if err != nil {
		return nil, err
	}
	for i := range list.Sandboxes {
		list.Sandboxes[i].client = c
	}
	return list.Sandboxes, nil
}

// SandboxWallet reads project balances.
func (c *Client) SandboxWallet(ctx context.Context) (SandboxWallet, error) {
	return typed[SandboxWallet](ctx, c, sandboxRead("wallet", nil))
}

func sandboxPoll(ctx context.Context) error {
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Wait polls the ticket. Cancelling ctx stops the local wait, preserving
// the current snapshot and leaving the accepted operation alone.
func (s Sandbox) Wait(ctx context.Context) (Sandbox, error) {
	for s.Pending {
		if err := sandboxPoll(ctx); err != nil {
			return s, err
		}
		next, err := s.client.SandboxTicket(ctx, s.Ticket)
		if err != nil {
			return s, err
		}
		next.expected = s.expected
		s = next
	}
	if s.expected != "" && !(s.expected == "running" && s.Phase == "running") && !(s.expected != "running" && s.Phase == "closed" && s.Outcome == s.expected) {
		return s, &APIError{Kind: "sandbox_failed", OperationID: s.Ticket, Message: fmt.Sprintf("expected %s, got %s %s %s", s.expected, s.Phase, s.Outcome, s.Reason)}
	}
	return s, nil
}

// Cancel explicitly requests cancellation of the accepted ticket.
func (s Sandbox) Cancel(ctx context.Context, requestID string) (Sandbox, error) {
	return s.client.transition(ctx, "modify", "", map[string]string{"action": "cancel", "ticket": s.Ticket}, SandboxChange{requestID, true})
}

// Suspend keeps a checkpoint for later resumption.
func (s Sandbox) Suspend(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.client.transition(ctx, "modify", "suspended", map[string]string{"action": "suspend", "sandbox": s.ID}, opts)
}

// Resume restarts this sandbox. Name is ignored.
func (s Sandbox) Resume(ctx context.Context, opts SandboxOptions) (Sandbox, error) {
	body := map[string]any{"action": "resume", "sandbox": s.ID}
	if opts.Size != "" {
		body["size"] = opts.Size
	}
	if opts.Seconds != 0 {
		body["seconds"] = opts.Seconds
	}
	return s.client.transition(ctx, "modify", "running", body, SandboxChange{opts.RequestID, opts.Detached})
}

// Destroy permanently deletes the sandbox.
func (s Sandbox) Destroy(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.client.transition(ctx, "delete", "destroyed", map[string]string{"sandbox": s.ID}, opts)
}

func (c *Client) job(ctx context.Context, req call) (SandboxJob, error) {
	job, err := typed[SandboxJob](ctx, c, req)
	if err != nil {
		return SandboxJob{}, err
	}
	if job.Sandbox == "" || job.Job == "" {
		return SandboxJob{}, unreadable(req, nil, errors.New("incomplete job status"))
	}
	job.client = c
	return job, nil
}

// Exec runs one command. Set Detached to receive the job ID immediately.
func (s Sandbox) Exec(ctx context.Context, command string, opts SandboxChange) (SandboxJob, error) {
	body := map[string]string{"sandbox": s.ID, "command": command}
	req, err := change(sandboxPath+"exec", body, opts.RequestID)
	if err != nil {
		return SandboxJob{}, err
	}
	body["job"] = req.key
	job, err := s.client.job(ctx, req)
	if err != nil || opts.Detached {
		return job, err
	}
	return job.Wait(ctx)
}

// Result reads a previous command without running it again.
func (s Sandbox) Result(ctx context.Context, job string) (SandboxJob, error) {
	result, err := s.client.job(ctx, sandboxRead("result", url.Values{"sandbox": {s.ID}, "job": {job}}))
	return result, pollError(err, job)
}

// Wait polls for a terminal exit code. A nonzero exit is a command result.
func (j SandboxJob) Wait(ctx context.Context) (SandboxJob, error) {
	for j.Pending {
		if err := sandboxPoll(ctx); err != nil {
			return j, err
		}
		box := Sandbox{ID: j.Sandbox, client: j.client}
		next, err := box.Result(ctx, j.Job)
		if err != nil {
			return j, err
		}
		j = next
	}
	if j.ExitCode == nil {
		return j, &APIError{Kind: "sandbox_failed", OperationID: j.Job, Message: "job ended without an exit code"}
	}
	return j, nil
}

// Text returns the combined output as a string.
func (j SandboxJob) Text() string { return string(j.Output) }

// Logs reads output starting at a byte offset.
func (s Sandbox) Logs(ctx context.Context, job string, offset int64) (SandboxLogs, error) {
	return typed[SandboxLogs](ctx, s.client, sandboxRead("logs", url.Values{"sandbox": {s.ID}, "job": {job}, "offset": {strconv.FormatInt(offset, 10)}}))
}

// ReadFile downloads a guest file as bytes.
func (s Sandbox) ReadFile(ctx context.Context, path string) ([]byte, error) {
	reply, err := s.client.send(ctx, sandboxRead("file", url.Values{"sandbox": {s.ID}, "path": {path}}))
	return reply.Data, err
}

// WriteFile uploads bytes to the sandbox and returns the byte count.
func (s Sandbox) WriteFile(ctx context.Context, path string, data []byte, requestID string) (int64, error) {
	req, err := change(sandboxPath+"file", data, requestID)
	if err != nil {
		return 0, err
	}
	req.query = url.Values{"sandbox": {s.ID}, "path": {path}}
	reply, err := typed[struct{ Bytes int64 }](ctx, s.client, req)
	return reply.Bytes, err
}

// Preview publishes one port privately unless link or public is explicit.
func (s Sandbox) Preview(ctx context.Context, port int, opts PreviewOptions) (SandboxPreview, error) {
	if opts.Visibility == "" {
		opts.Visibility = "private"
	}
	body := map[string]any{"sandbox": s.ID, "port": port, "visibility": opts.Visibility}
	if opts.ExpiresIn != 0 {
		body["expires_in"] = opts.ExpiresIn
	}
	req, err := change(sandboxPath+"preview", body, opts.RequestID)
	if err != nil {
		return SandboxPreview{}, err
	}
	return typed[SandboxPreview](ctx, s.client, req)
}

// Previews lists active previews.
func (s Sandbox) Previews(ctx context.Context) ([]SandboxPreview, error) {
	reply, err := typed[struct{ Previews []SandboxPreview }](ctx, s.client, sandboxRead("preview", url.Values{"sandbox": {s.ID}}))
	return reply.Previews, err
}

// Withdraw removes a preview if the revision matches.
func (s Sandbox) Withdraw(ctx context.Context, name string, revision int64, requestID string) (bool, error) {
	req, err := change(sandboxPath+"withdraw", map[string]any{"sandbox": s.ID, "name": name, "revision": revision}, requestID)
	if err != nil {
		return false, err
	}
	reply, err := typed[struct{ Withdrawn bool }](ctx, s.client, req)
	return reply.Withdrawn, err
}

// SandboxProject describes the project and actions selected by the key.
type SandboxProject struct {
	Selected string
	Project  struct {
		ID, Name, Role string
		Cap            int64
	}
	Actions []string
}

// Project reads the project selected by the API key.
func (c *Client) Project(ctx context.Context) (SandboxProject, error) {
	return typed[SandboxProject](ctx, c, call{method: "GET", path: "/v1/project/"})
}

// SandboxStorage describes the saved sandbox and its retention charges.
type SandboxStorage struct {
	Sandbox, Name, Phase string
	Pending              bool
	Storage              struct {
		Save, Revision, Quote                    string
		Bytes, Maximum, Held, Estimated, Charged int64
		SavedAt                                  int64 `json:"saved_at"`
		FreeUntil                                int64 `json:"free_until"`
		ExpiresAt                                int64 `json:"expires_at"`
		DeletedAt                                int64 `json:"deleted_at"`
		MicrosPerGiBSecond                       int64 `json:"micros_per_gib_second"`
		MicrosPerGiB30Days                       int64 `json:"micros_per_gib_30_days,omitempty"`
		QuotedUntil                              int64 `json:"quoted_until"`
		DueForDeletion                           bool  `json:"due_for_deletion"`
		Settled                                  bool
	}
}

// Storage inspects charges and expiry for a saved sandbox. An empty save selects the current one.
func (s Sandbox) Storage(ctx context.Context, save string) (SandboxStorage, error) {
	query := url.Values{"sandbox": {s.ID}}
	if save != "" {
		query.Set("save", save)
	}
	return typed[SandboxStorage](ctx, s.client, sandboxRead("storage", query))
}

// Quote prices a storage extension without applying it.
func (s Sandbox) Quote(ctx context.Context, seconds int) (SandboxStorage, error) {
	req, err := change(sandboxPath+"quote", map[string]any{"sandbox": s.ID, "seconds": seconds}, "")
	if err != nil {
		return SandboxStorage{}, err
	}
	return typed[SandboxStorage](ctx, s.client, req)
}

// Extend applies a reviewed storage quote by ID.
func (s Sandbox) Extend(ctx context.Context, quote, requestID string) (SandboxStorage, error) {
	req, err := change(sandboxPath+"extend", map[string]string{"sandbox": s.ID, "quote": quote}, requestID)
	if err != nil {
		return SandboxStorage{}, err
	}
	return typed[SandboxStorage](ctx, s.client, req)
}
