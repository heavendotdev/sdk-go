package heaven

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	sandboxesPath = "/v1/sandboxes"
	snapshotsPath = "/v1/snapshots"
	ticketsPath   = "/v1/sandbox-tickets/"
	projectPath   = "/v1/project/"
	walletPath    = projectPath + "wallet"
)

// sandboxRoute reports whether a path answers with bare JSON and problem errors.
func sandboxRoute(path string) bool {
	return path == snapshotsPath || strings.HasPrefix(path, snapshotsPath+"/") || path == sandboxesPath || strings.HasPrefix(path, sandboxesPath+"/") || strings.HasPrefix(path, ticketsPath) || path == walletPath
}

// IDs, names, tickets and jobs are the only values placed in a path.
var segmentPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func segment(what, value string) error {
	if !segmentPattern.MatchString(value) {
		return fmt.Errorf("heaven: invalid sandbox %s %q: use 1 to 64 letters, digits, dashes or underscores", what, value)
	}
	return nil
}

// Sandbox is a status snapshot. Keep ID and Ticket for reconnecting.
// Numeric timestamps are Unix nanoseconds. A wait returns a new snapshot.
// Persistence is "files" or "memory" when the sandbox is saved.
type Sandbox struct {
	ID                                                            string `json:"sandbox"`
	Name, Ticket, Phase, Reason, Outcome, Checkpoint, Persistence string
	CreatedAt                                                     string `json:"created_at,omitempty"` // RFC 3339 when listed
	Pending                                                       bool
	Enqueued, Expires, Deadline                                   int64
	Usage                                                         struct{ Rate, Held, Charged, Elapsed int64 }
	client                                                        *Client
	expected                                                      string
}

// SandboxOptions sets optional creation fields. Start and Resume use only
// Size and Seconds. Detached returns after acceptance. Reuse RequestID only
// for an exact retry.
type SandboxOptions struct {
	IdleSeconds    int    `json:"idle_seconds,omitempty"`
	OnIdle         string `json:"on_idle,omitempty"`
	Outbound       string `json:"outbound,omitempty"`
	BudgetMicros   *int64 `json:"budget_micros,omitempty"`
	Name           string `json:"name,omitempty"`
	Size           string `json:"size,omitempty"`
	Nested         bool   `json:"nested,omitempty"`
	Snapshot       string `json:"snapshot,omitempty"`
	Template       string `json:"template,omitempty"`
	TemplateDigest string `json:"template_digest,omitempty"`
	Seconds        int    `json:"seconds,omitempty"`
	Detached       bool   `json:"-"`
	RequestID      string `json:"-"`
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

func sandboxRead(path string, q url.Values) call {
	return call{method: http.MethodGet, path: path, query: q}
}

// route is the path of this sandbox followed by fixed or validated parts.
func (s Sandbox) route(parts ...string) (string, error) {
	if err := segment("ID", s.ID); err != nil {
		return "", err
	}
	return strings.Join(append([]string{sandboxesPath, s.ID}, parts...), "/"), nil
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

// transition sends one lifecycle change and then only reads its ticket.
func (c *Client) transition(ctx context.Context, method, path string, body any, expected string, opts SandboxChange) (Sandbox, error) {
	req, err := change(path, body, opts.RequestID)
	if err != nil {
		return Sandbox{}, err
	}
	req.method = method
	box, err := c.sandbox(ctx, req)
	if err != nil {
		return Sandbox{}, err
	}
	box.expected = expected
	if opts.Detached && box.Pending {
		return box, nil
	}
	return box.Wait(ctx)
}

func (s Sandbox) lifecycle(ctx context.Context, action string, body any, expected string, opts SandboxChange) (Sandbox, error) {
	path, err := s.route(action)
	if err != nil {
		return Sandbox{}, err
	}
	return s.client.transition(ctx, http.MethodPost, path, body, expected, opts)
}

// SandboxSnapshot is a named disk save. Times are Unix nanoseconds.
// An expiration of zero means there is no deadline.
type SandboxSnapshot struct {
	Snapshot     string `json:"snapshot"`
	Sandbox      string `json:"sandbox"`
	SourceTicket string `json:"source_ticket"`
	Size         string `json:"size"`
	Nested       bool   `json:"nested"`
	Phase        string `json:"phase"`
	Bytes        int64  `json:"bytes"`
	CreatedAt    int64  `json:"created_at"`
	ExpiresAt    int64  `json:"expires_at"`
}

type snapshotResponse struct {
	Snapshots []SandboxSnapshot `json:"snapshots"`
}

func (c *Client) snapshotChange(ctx context.Context, method, path, requestID string, body any) (SandboxSnapshot, error) {
	req, err := change(path, body, requestID)
	if err != nil {
		return SandboxSnapshot{}, err
	}
	req.method = method
	result, err := typed[snapshotResponse](ctx, c, req)
	if err != nil {
		return SandboxSnapshot{}, err
	}
	if len(result.Snapshots) != 1 {
		return SandboxSnapshot{}, unreadable(req, nil, errors.New("missing snapshot receipt"))
	}
	return result.Snapshots[0], nil
}

// Snapshot names this verified disk save, including any saved credentials.
func (s Sandbox) Snapshot(ctx context.Context, name, requestID string) (SandboxSnapshot, error) {
	path, err := s.route("snapshots")
	if err != nil {
		return SandboxSnapshot{}, err
	}
	body := map[string]string{"snapshot": name}
	if s.Ticket != "" {
		body["source_ticket"] = s.Ticket
	}
	return s.client.snapshotChange(ctx, http.MethodPost, path, requestID, body)
}

// ListSandboxSnapshots lists this project's available disk saves.
func (c *Client) ListSandboxSnapshots(ctx context.Context) ([]SandboxSnapshot, error) {
	result, err := typed[snapshotResponse](ctx, c, sandboxRead(snapshotsPath, nil))
	return result.Snapshots, err
}

// DeleteSandboxSnapshot prevents new copies. The name stays reserved.
func (c *Client) DeleteSandboxSnapshot(ctx context.Context, name, requestID string) (SandboxSnapshot, error) {
	if err := segment("snapshot", name); err != nil {
		return SandboxSnapshot{}, err
	}
	return c.snapshotChange(ctx, http.MethodDelete, snapshotsPath+"/"+name, requestID, nil)
}

// CreateSandbox waits for running unless Detached. If the wait times out,
// it returns the accepted handle together with the context error.
func (c *Client) CreateSandbox(ctx context.Context, opts SandboxOptions) (Sandbox, error) {
	return c.transition(ctx, http.MethodPost, sandboxesPath, opts, "running", SandboxChange{opts.RequestID, opts.Detached})
}

// WithSandbox runs fn and deletes the temporary sandbox even on callback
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
		_, closeErr := box.Delete(cleanup, SandboxChange{})
		err = errors.Join(err, closeErr)
	}()
	return fn(box)
}

// GetSandbox reconnects by stable ID or name.
func (c *Client) GetSandbox(ctx context.Context, id string) (Sandbox, error) {
	path, err := Sandbox{ID: id}.route()
	if err != nil {
		return Sandbox{}, err
	}
	return c.sandbox(ctx, sandboxRead(path, nil))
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
	if err := segment("ticket", ticket); err != nil {
		return Sandbox{}, err
	}
	box, err := c.sandbox(ctx, sandboxRead(ticketsPath+ticket, nil))
	return box, pollError(err, ticket)
}

// ListSandboxes returns the sandboxes in the project selected by the API key.
func (c *Client) ListSandboxes(ctx context.Context) ([]Sandbox, error) {
	list, err := typed[struct{ Sandboxes []Sandbox }](ctx, c, sandboxRead(sandboxesPath, nil))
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
	return typed[SandboxWallet](ctx, c, sandboxRead(walletPath, nil))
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

// Wait polls the ticket and sends no change. Cancelling ctx stops the local
// wait, returning the current snapshot, which can wait again later. The
// accepted operation continues.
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
	return s, s.settled()
}

// settled refuses a finished operation that did not reach what was asked.
// expected is "running", "destroyed", or the persistence a stop ("files") or
// suspend ("memory") must report. Neither save falls back to the other.
func (s Sandbox) settled() error {
	var done bool
	want := s.expected
	switch want {
	case "":
		return nil
	case "running":
		done = s.Phase == "running"
	case "destroyed":
		done = s.Phase == "closed" && s.Outcome == "destroyed"
	default:
		done = s.Phase == "closed" && s.Outcome == "suspended" && s.Persistence == want
		want = "suspended with " + want + " saved"
	}
	if done {
		return nil
	}
	return &APIError{Kind: "sandbox_failed", OperationID: s.Ticket, Message: fmt.Sprintf(
		"sandbox %s ticket %s expected %s, got phase %q outcome %q persistence %q reason %q",
		s.ID, s.Ticket, want, s.Phase, s.Outcome, s.Persistence, s.Reason)}
}

// Cancel requests cancellation of the queued ticket and does not wait.
func (s Sandbox) Cancel(ctx context.Context, requestID string) (Sandbox, error) {
	if err := segment("ticket", s.Ticket); err != nil {
		return Sandbox{}, err
	}
	return s.client.transition(ctx, http.MethodPost, ticketsPath+s.Ticket+"/cancel", struct{}{}, "", SandboxChange{requestID, true})
}

// Stop saves the sandbox's files and ends its processes. Any size can stop.
// The wait fails unless the sandbox reports files saved.
func (s Sandbox) Stop(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.lifecycle(ctx, "stop", struct{}{}, "files", opts)
}

// Suspend saves memory as well as files. Nested VMs can only save files.
// The wait fails unless the sandbox reports memory saved.
func (s Sandbox) Suspend(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.lifecycle(ctx, "suspend", struct{}{}, "memory", opts)
}

type startBody struct {
	Size    string `json:"size,omitempty"`
	Seconds int    `json:"seconds,omitempty"`
}

// SandboxForkOptions selects the child name and runtime. The source ticket,
// size and virtualization mode are inherited from the stopped sandbox.
type SandboxForkOptions struct {
	Name      string
	Seconds   int
	RequestID string
	Detached  bool
}

// Fork starts an independent copy of the stopped disk, including any saved
// credentials. The original stays stopped.
func (s Sandbox) Fork(ctx context.Context, opts SandboxForkOptions) (Sandbox, error) {
	body := struct {
		Name         string `json:"name,omitempty"`
		Seconds      int    `json:"seconds,omitempty"`
		SourceTicket string `json:"source_ticket,omitempty"`
	}{opts.Name, opts.Seconds, s.Ticket}
	return s.lifecycle(ctx, "fork", body, "running", SandboxChange{opts.RequestID, opts.Detached})
}

// Start boots a stopped sandbox from its files. Name is ignored.
func (s Sandbox) Start(ctx context.Context, opts SandboxOptions) (Sandbox, error) {
	return s.lifecycle(ctx, "start", startBody{opts.Size, opts.Seconds}, "running", SandboxChange{opts.RequestID, opts.Detached})
}

// Resume continues a suspended sandbox from its memory. Name is ignored.
func (s Sandbox) Resume(ctx context.Context, opts SandboxOptions) (Sandbox, error) {
	return s.lifecycle(ctx, "resume", startBody{opts.Size, opts.Seconds}, "running", SandboxChange{opts.RequestID, opts.Detached})
}

// Delete permanently deletes the sandbox.
func (s Sandbox) Delete(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	path, err := s.route()
	if err != nil {
		return Sandbox{}, err
	}
	return s.client.transition(ctx, http.MethodDelete, path, nil, "destroyed", opts)
}

// Destroy is Delete.
func (s Sandbox) Destroy(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.Delete(ctx, opts)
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
// The request ID becomes the job ID, so it follows the same rule as an ID.
func (s Sandbox) Exec(ctx context.Context, command string, opts SandboxChange) (SandboxJob, error) {
	path, err := s.route("exec")
	if err != nil {
		return SandboxJob{}, err
	}
	body := map[string]string{"command": command}
	req, err := change(path, body, opts.RequestID)
	if err != nil {
		return SandboxJob{}, err
	}
	if err := segment("job", req.key); err != nil {
		return SandboxJob{}, err
	}
	body["job"] = req.key
	job, err := s.client.job(ctx, req)
	if err != nil || opts.Detached {
		return job, err
	}
	return job.Wait(ctx)
}

func (s Sandbox) jobRoute(job string, parts ...string) (string, error) {
	if err := segment("job", job); err != nil {
		return "", err
	}
	return s.route(append([]string{"jobs", job}, parts...)...)
}

// Result reads a previous command without running it again.
func (s Sandbox) Result(ctx context.Context, job string) (SandboxJob, error) {
	path, err := s.jobRoute(job)
	if err != nil {
		return SandboxJob{}, err
	}
	result, err := s.client.job(ctx, sandboxRead(path, nil))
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
	path, err := s.jobRoute(job, "logs")
	if err != nil {
		return SandboxLogs{}, err
	}
	return typed[SandboxLogs](ctx, s.client, sandboxRead(path, url.Values{"offset": {strconv.FormatInt(offset, 10)}}))
}

// ReadFile downloads a guest file as bytes.
func (s Sandbox) ReadFile(ctx context.Context, path string) ([]byte, error) {
	route, err := s.route("files")
	if err != nil {
		return nil, err
	}
	req := sandboxRead(route, url.Values{"path": {path}})
	req.files = true
	reply, err := s.client.send(ctx, req)
	return reply.Data, err
}

// WriteFile uploads bytes to the sandbox and returns the byte count.
func (s Sandbox) WriteFile(ctx context.Context, path string, data []byte, requestID string) (int64, error) {
	route, err := s.route("files")
	if err != nil {
		return 0, err
	}
	req, err := change(route, data, requestID)
	if err != nil {
		return 0, err
	}
	req.query = url.Values{"path": {path}}
	req.files = true
	reply, err := typed[struct{ Bytes int64 }](ctx, s.client, req)
	return reply.Bytes, err
}

// SandboxTransfer describes a single resumable file operation under /work.
type SandboxTransfer struct {
	ID         string `json:"id"`
	Path       string `json:"path"`
	Direction  string `json:"direction"`
	Step       string `json:"step"`
	Size       int64  `json:"size,omitempty"`
	Offset     int64  `json:"offset,omitempty"`
	Digest     string `json:"digest,omitempty"`
	Executable bool   `json:"executable,omitempty"`
}

// SandboxTransferResult contains the run ticket, next offset and optional download bytes.
type SandboxTransferResult struct {
	Ticket     string   `json:"ticket"`
	Size       int64    `json:"size"`
	Offset     int64    `json:"offset"`
	Digest     string   `json:"digest"`
	Executable bool     `json:"executable"`
	Directory  bool     `json:"directory"`
	Entries    []string `json:"entries"`
	Committed  bool     `json:"committed"`
	Data       []byte   `json:"data"`
}

// Transfer sends one step. Keep the ticket returned by start. Send at most
// 512 KiB per chunk and the completed file's SHA-256 digest at commit.
func (s Sandbox) Transfer(ctx context.Context, step SandboxTransfer, ticket string, data []byte) (SandboxTransferResult, error) {
	route, err := s.route("transfer")
	if err != nil {
		return SandboxTransferResult{}, err
	}
	if len(data) > 512<<10 {
		return SandboxTransferResult{}, errors.New("heaven: transfer chunk exceeds 512 KiB")
	}
	body := map[string]any{"transfer": step}
	if ticket != "" {
		body["ticket"] = ticket
	}
	if len(data) > 0 {
		body["data"] = data
	}
	req, err := change(route, body, "")
	if err != nil {
		return SandboxTransferResult{}, err
	}
	return typed[SandboxTransferResult](ctx, s.client, req)
}

// Preview publishes one port privately unless link or public is explicit.
func (s Sandbox) Preview(ctx context.Context, port int, opts PreviewOptions) (SandboxPreview, error) {
	path, err := s.route("previews")
	if err != nil {
		return SandboxPreview{}, err
	}
	if opts.Visibility == "" {
		opts.Visibility = "private"
	}
	body := map[string]any{"port": port, "visibility": opts.Visibility}
	if opts.ExpiresIn != 0 {
		body["expires_in"] = opts.ExpiresIn
	}
	req, err := change(path, body, opts.RequestID)
	if err != nil {
		return SandboxPreview{}, err
	}
	return typed[SandboxPreview](ctx, s.client, req)
}

// Previews lists active previews.
func (s Sandbox) Previews(ctx context.Context) ([]SandboxPreview, error) {
	path, err := s.route("previews")
	if err != nil {
		return nil, err
	}
	reply, err := typed[struct{ Previews []SandboxPreview }](ctx, s.client, sandboxRead(path, nil))
	return reply.Previews, err
}

// Withdraw removes a preview if the revision matches.
func (s Sandbox) Withdraw(ctx context.Context, name string, revision int64, requestID string) (bool, error) {
	path, err := s.route("previews", "withdraw")
	if err != nil {
		return false, err
	}
	req, err := change(path, map[string]any{"name": name, "revision": revision}, requestID)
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
	return typed[SandboxProject](ctx, c, sandboxRead(projectPath, nil))
}

// SandboxStorage describes a save or an earlier receipt. A current save with
// zero FreeUntil and ExpiresAt has free storage and no deadline.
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
	path, err := s.route("storage")
	if err != nil {
		return SandboxStorage{}, err
	}
	var query url.Values
	if save != "" {
		query = url.Values{"save": {save}}
	}
	return typed[SandboxStorage](ctx, s.client, sandboxRead(path, query))
}

// Quote prices a storage extension without applying it.
func (s Sandbox) Quote(ctx context.Context, seconds int) (SandboxStorage, error) {
	path, err := s.route("storage", "quote")
	if err != nil {
		return SandboxStorage{}, err
	}
	req, err := change(path, map[string]any{"seconds": seconds}, "")
	if err != nil {
		return SandboxStorage{}, err
	}
	return typed[SandboxStorage](ctx, s.client, req)
}

// Extend applies a reviewed storage quote by ID.
func (s Sandbox) Extend(ctx context.Context, quote, requestID string) (SandboxStorage, error) {
	path, err := s.route("storage", "extend")
	if err != nil {
		return SandboxStorage{}, err
	}
	req, err := change(path, map[string]string{"quote": quote}, requestID)
	if err != nil {
		return SandboxStorage{}, err
	}
	return typed[SandboxStorage](ctx, s.client, req)
}
