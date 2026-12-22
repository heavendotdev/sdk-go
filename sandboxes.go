package heaven

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	sandboxesPath = "/v2/sandboxes"
	runsPath      = "/v2/runs/"
	snapshotsPath = "/v2/snapshots"
)

// IDs, names, runs and jobs are the only values placed in a path.
var segmentPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func segment(what, value string) error {
	if !segmentPattern.MatchString(value) {
		return fmt.Errorf("heaven: the %s %q is not 1 to 64 letters, digits, dashes or underscores. Nothing was sent", what, value)
	}
	return nil
}

// SandboxReason says why something is in a state that you did not ask for.
// Branch on Code and show Message.
type SandboxReason struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// SandboxCost is what a run costs, in millionths of a US dollar.
type SandboxCost struct {
	PerHourMicros int64 `json:"per_hour_micros"`
	SoFarMicros   int64 `json:"so_far_micros"`
	Settled       bool  `json:"settled"` // The amount is final.
}

// Sandbox is a sandbox as it was when it was read. Every change returns a
// new one. A time or value that is not known yet is nil.
type Sandbox struct {
	// ID never changes. The name of a deleted sandbox can be used again.
	ID   string `json:"sandbox"`
	Name string `json:"name"`
	// State is "queued", "starting", "running", "pausing", "stopping",
	// "deleting", "paused", "stopped", "deleted" or "failed".
	State string `json:"state"`
	// Reason says why it is in this state, if you did not ask for that.
	Reason *SandboxReason `json:"reason"`
	// Run is the current or last run. Each create, start, resume or fork
	// begins a new one.
	Run            string            `json:"run"`
	Size           string            `json:"size"`
	Nested         bool              `json:"nested"`
	Template       string            `json:"template"`
	TemplateDigest string            `json:"template_digest"`
	Labels         map[string]string `json:"labels"`
	// Protected means that a second copy of the save exists.
	Protected          bool         `json:"protected"`
	CreatedAt          time.Time    `json:"created_at"`
	QueuedAt           *time.Time   `json:"queued_at"`
	QueueExpiresAt     *time.Time   `json:"queue_expires_at"`
	StartedAt          *time.Time   `json:"started_at"`
	StoppedAt          *time.Time   `json:"stopped_at"`
	StopAt             *time.Time   `json:"stop_at"`
	IdleTimeoutSeconds *int64       `json:"idle_timeout_seconds"`
	IdlePauseAt        *time.Time   `json:"idle_pause_at"`
	Cost               *SandboxCost `json:"cost"`

	client *Client
	goal   string
}

// SandboxOptions sets optional creation fields.
type SandboxOptions struct {
	Name string `json:"name,omitempty"`
	Size string `json:"size,omitempty"` // "small", "medium" or "large".
	// Nested lets the sandbox run virtual machines. Its memory cannot be saved.
	Nested bool `json:"nested,omitempty"`
	// StopAfterSeconds stops the sandbox this long after it starts to run,
	// and keeps its files. Zero means that it has no end time.
	StopAfterSeconds int `json:"stop_after_seconds,omitempty"`
	// IdleTimeoutSeconds pauses the sandbox after this long without use. A
	// pointer to 0 means never. Nil means what the project is set to, which
	// is never unless someone changed it.
	IdleTimeoutSeconds *int `json:"idle_timeout_seconds,omitempty"`
	// Labels are names and values to find the sandbox by.
	Labels map[string]string `json:"labels,omitempty"`
	// BudgetMicros is the most that all runs of this sandbox may cost
	// together, in millionths of a US dollar. Zero means no limit.
	BudgetMicros int64 `json:"budget_micros,omitempty"`
	// Outbound is "off", "integrations" or the only hosts that the sandbox
	// may reach, such as "domains:github.com,*.example.org".
	Outbound string `json:"outbound,omitempty"`
	// Snapshot is what to start from. It keeps its own size, mode and
	// outbound limits.
	Snapshot       string `json:"snapshot,omitempty"`
	Template       string `json:"template,omitempty"`
	TemplateDigest string `json:"template_digest,omitempty"`
	// Detached returns as soon as Heaven has accepted the sandbox.
	Detached       bool   `json:"-"`
	IdempotencyKey string `json:"-"`
}

// SandboxChange holds the options of a change. Detached returns as soon as
// Heaven has accepted it. Use an IdempotencyKey again only to repeat
// exactly the same change.
type SandboxChange struct {
	IdempotencyKey string
	Detached       bool
}

// SandboxStartOptions holds the options of Start and Resume.
type SandboxStartOptions struct {
	StopAfterSeconds int `json:"stop_after_seconds,omitempty"`
	// DiscardMemory lets Start start a paused sandbox from its files. Its
	// saved programs are lost. Resume does not take it.
	DiscardMemory  bool   `json:"discard_memory,omitempty"`
	IdempotencyKey string `json:"-"`
	Detached       bool   `json:"-"`
}

// SandboxTimers is when a sandbox pauses or stops by itself. A nil field
// stays as it is.
type SandboxTimers struct {
	// IdleTimeoutSeconds pauses it after this long without use. A pointer to
	// 0 means never. It stays with the sandbox.
	IdleTimeoutSeconds *int `json:"idle_timeout_seconds,omitempty"`
	// StopAfterSeconds stops it this long after it started to run and keeps
	// its files. A pointer to 0 removes the end time. It holds for one run.
	StopAfterSeconds *int   `json:"stop_after_seconds,omitempty"`
	IdempotencyKey   string `json:"-"`
}

// SandboxForkOptions holds the options of Fork.
type SandboxForkOptions struct {
	Name             string
	StopAfterSeconds int
	IdempotencyKey   string
	Detached         bool
}

// SandboxListOptions chooses sandboxes in one of the States that have all
// of the Labels. Deleted ones are only listed when you ask for that state.
type SandboxListOptions struct {
	States []string
	Labels map[string]string
}

// SandboxJob is a command as it was when it was read.
type SandboxJob struct {
	ID      string `json:"job"`
	Sandbox string `json:"sandbox"`
	// State is "running", "finished", "cancelled" or "unknown", which means
	// that Heaven lost the result. It never runs the command again.
	State    string         `json:"state"`
	Reason   *SandboxReason `json:"reason"`
	ExitCode *int           `json:"exit_code"` // Set once the command has finished.
	// Stdout and Stderr are what the command printed, byte for byte.
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	Encoding  string `json:"encoding"`  // How the API sent the output. It is already decoded.
	Truncated bool   `json:"truncated"` // The output was too long to keep, and its middle is missing.
	Next      string `json:"next"`      // Pass it to Logs to read only what comes after this.
	client    *Client
}

// SandboxPreview is a web address for a port of a sandbox. URL is for a
// browser. For a private preview it is the page that signs people in first.
// Origin is the app's own address, for a program that sends a project key in
// the header Heaven-Api-Key.
type SandboxPreview struct {
	Name       string     `json:"name"`
	URL        string     `json:"url"`
	Origin     string     `json:"origin"`
	Port       int        `json:"port"`
	Visibility string     `json:"visibility"`
	Revision   int64      `json:"revision"`
	Active     bool       `json:"active"`
	Pending    bool       `json:"pending"`
	ExpiresAt  *time.Time `json:"expires_at"`
}

// PreviewOptions chooses who can open a preview: "private" (the default),
// "link" or "public". ExpiresInSeconds is for a link.
type PreviewOptions struct {
	Visibility       string
	ExpiresInSeconds int
	IdempotencyKey   string
}

// SandboxWallet is the project's credit, in millionths of a US dollar.
type SandboxWallet struct {
	CapMicros       *int64 `json:"cap_micros"` // Nil when the project has no spending cap.
	FundedMicros    int64  `json:"funded_micros"`
	HeldMicros      int64  `json:"held_micros"`
	SpentMicros     int64  `json:"spent_micros"`
	AvailableMicros int64  `json:"available_micros"`
	Shared          bool   `json:"shared"` // Every project of the workspace spends the same credit.
}

// SandboxSnapshot is a named copy of a sandbox's disk.
type SandboxSnapshot struct {
	Snapshot  string    `json:"snapshot"`
	Sandbox   string    `json:"sandbox"`
	SourceRun string    `json:"source_run"`
	Size      string    `json:"size"`
	Nested    bool      `json:"nested"`
	State     string    `json:"state"` // "ready" or "deleted".
	Bytes     int64     `json:"bytes"`
	CreatedAt time.Time `json:"created_at"`
}

// SandboxProject is the project that the key belongs to. Actions lists what
// the key may do in it.
type SandboxProject struct {
	Selected string `json:"selected"`
	Project  struct {
		ID        string `json:"id"`
		Name      string `json:"name"`
		Role      string `json:"role"`
		CapMicros *int64 `json:"cap_micros"` // Nil when the project has no spending cap.
		// IdleTimeoutSeconds is what a new sandbox gets without one of its
		// own. 0 means that it never pauses by itself.
		IdleTimeoutSeconds int `json:"idle_timeout_seconds"`
	} `json:"project"`
	Actions []string `json:"actions"`
}

// SandboxStorage is the save of a stopped or paused sandbox.
type SandboxStorage struct {
	Sandbox       string    `json:"sandbox"`
	Name          string    `json:"name"`
	Save          string    `json:"save"`
	Bytes         int64     `json:"bytes"`
	SavedAt       time.Time `json:"saved_at"`
	ChargedMicros int64     `json:"charged_micros"`
}

func read(path string, q url.Values) call {
	return call{method: http.MethodGet, path: path, query: q}
}

// route is the path of this sandbox followed by fixed or validated parts.
func (s Sandbox) route(parts ...string) (string, error) {
	if err := segment("sandbox ID", s.ID); err != nil {
		return "", err
	}
	return strings.Join(append([]string{sandboxesPath, s.ID}, parts...), "/"), nil
}

// waiting reports a state that Heaven itself is about to change.
func (s Sandbox) waiting() bool {
	return slices.Contains([]string{"queued", "starting", "pausing", "stopping", "deleting"}, s.State)
}

func (c *Client) sandbox(ctx context.Context, s call, goal string) (Sandbox, error) {
	box, err := typed[Sandbox](ctx, c, s)
	box.client, box.goal = c, goal
	return box, err
}

// transition sends one change and then only reads its run.
func (c *Client) transition(ctx context.Context, path string, body any, goal string, opts SandboxChange) (Sandbox, error) {
	req, err := change(path, body, opts.IdempotencyKey)
	if err != nil {
		return Sandbox{}, err
	}
	box, err := c.sandbox(ctx, req, goal)
	if err != nil || opts.Detached {
		return box, err
	}
	return box.Wait(ctx)
}

func (s Sandbox) lifecycle(ctx context.Context, action string, body any, goal string, opts SandboxChange) (Sandbox, error) {
	path, err := s.route(action)
	if err != nil {
		return Sandbox{}, err
	}
	return s.client.transition(ctx, path, body, goal, opts)
}

// begin makes a new sandbox and waits for it to run. If it does not, begin
// deletes it. Otherwise it could go on or start later, and cost money
// unnoticed.
func (c *Client) begin(ctx context.Context, path string, body any, opts SandboxChange) (Sandbox, error) {
	if err := ctx.Err(); err != nil {
		return Sandbox{}, err
	}
	// Ending ctx must not lose the ID of a sandbox that is being made, so
	// the answer gets 10 more seconds.
	kept, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	defer context.AfterFunc(ctx, func() {
		if sleep(kept, 10*time.Second) == nil {
			cancel()
		}
	})()
	box, err := c.transition(kept, path, body, "running", SandboxChange{opts.IdempotencyKey, true})
	if err != nil {
		if ctx.Err() != nil {
			err = errors.Join(ctx.Err(), err)
		}
		return box, err
	}
	if opts.Detached {
		return box, nil
	}
	// A request that repeats an earlier key can answer a sandbox with work in it.
	unused := opts.IdempotencyKey == "" || box.waiting()
	if err = ctx.Err(); err == nil {
		box, err = box.Wait(ctx)
	}
	if err == nil || !unused || box.State == "deleted" || box.State == "failed" {
		return box, err
	}
	late, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer stop()
	if _, deleteErr := box.Delete(late, SandboxChange{Detached: true}); deleteErr != nil {
		return box, &APIError{Code: "cleanup_failed", Run: box.Run, cause: errors.Join(err, deleteErr), Message: "Sandbox " + box.ID +
			" did not start, and deleting it failed. It can still start and cost money, so delete it by that ID."}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("heaven: the sandbox did not start in time, so it was deleted. Use a context with a later deadline, or Detached to keep it in the queue: %w", err)
	}
	return box, err
}

// CreateSandbox creates a sandbox and waits until it runs, for as long as
// ctx allows. If it does not start by then, it is deleted. Set Detached to
// get the sandbox as soon as Heaven has accepted it, and to delete it
// yourself.
func (c *Client) CreateSandbox(ctx context.Context, opts SandboxOptions) (Sandbox, error) {
	return c.begin(ctx, sandboxesPath, opts, SandboxChange{opts.IdempotencyKey, opts.Detached})
}

// WithSandbox creates a sandbox, runs fn with it and deletes it, whatever
// happens, also when ctx ends. Deleting has a minute of its own.
func (c *Client) WithSandbox(ctx context.Context, opts SandboxOptions, fn func(Sandbox) error) (err error) {
	opts.Detached = false
	box, err := c.CreateSandbox(ctx, opts)
	if err != nil {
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

// GetSandbox reads a sandbox by its ID or name.
func (c *Client) GetSandbox(ctx context.Context, id string) (Sandbox, error) {
	path, err := Sandbox{ID: id}.route()
	if err != nil {
		return Sandbox{}, err
	}
	return c.sandbox(ctx, read(path, nil), "")
}

// GetRun reads one run of a sandbox, such as one that you started before
// your program restarted.
func (c *Client) GetRun(ctx context.Context, run string) (Sandbox, error) {
	return c.run(ctx, run, "", 0)
}

func (c *Client) run(ctx context.Context, run, goal string, hold int) (Sandbox, error) {
	if err := segment("run", run); err != nil {
		return Sandbox{}, err
	}
	req := read(runsPath+run, nil)
	req.hold = hold
	box, err := c.sandbox(ctx, req, goal)
	var api *APIError
	if errors.As(err, &api) {
		api.Run = run
	}
	return box, err
}

// ListSandboxes reads the project's sandboxes, newest first.
func (c *Client) ListSandboxes(ctx context.Context, opts SandboxListOptions) ([]Sandbox, error) {
	query := url.Values{"limit": {"200"}}
	if len(opts.States) > 0 {
		query.Set("state", strings.Join(opts.States, ","))
	}
	var labels []string
	for name, value := range opts.Labels {
		labels = append(labels, name+":"+value)
	}
	if len(labels) > 0 {
		slices.Sort(labels)
		query.Set("label", strings.Join(labels, ","))
	}
	var boxes []Sandbox
	for {
		page, err := typed[struct {
			Sandboxes []Sandbox `json:"sandboxes"`
			Next      string    `json:"next_cursor"`
		}](ctx, c, read(sandboxesPath, query))
		if err != nil {
			return nil, err
		}
		for _, box := range page.Sandboxes {
			box.client = c
			boxes = append(boxes, box)
		}
		if page.Next == "" {
			return boxes, nil
		}
		query.Set("cursor", page.Next)
	}
}

// SandboxWallet reads the project's credit.
func (c *Client) SandboxWallet(ctx context.Context) (SandboxWallet, error) {
	return typed[SandboxWallet](ctx, c, read("/v2/project/wallet", nil))
}

// Project reads the project and what this key may do in it.
func (c *Client) Project(ctx context.Context) (SandboxProject, error) {
	return typed[SandboxProject](ctx, c, read("/v2/project", nil))
}

// ListSandboxSnapshots lists the project's snapshots.
func (c *Client) ListSandboxSnapshots(ctx context.Context) ([]SandboxSnapshot, error) {
	result, err := typed[struct {
		Snapshots []SandboxSnapshot `json:"snapshots"`
	}](ctx, c, read(snapshotsPath, nil))
	return result.Snapshots, err
}

// DeleteSandboxSnapshot deletes a snapshot. Sandboxes that started from it
// keep their disks. Its name cannot be used again.
func (c *Client) DeleteSandboxSnapshot(ctx context.Context, name, idempotencyKey string) (SandboxSnapshot, error) {
	if err := segment("snapshot", name); err != nil {
		return SandboxSnapshot{}, err
	}
	req, err := change(snapshotsPath+"/"+name, nil, idempotencyKey)
	if err != nil {
		return SandboxSnapshot{}, err
	}
	req.method = http.MethodDelete
	return typed[SandboxSnapshot](ctx, c, req)
}

// Snapshot gives the disk of this stopped or paused sandbox a name, to
// start new sandboxes from. It includes any credentials on the disk. It
// waits up to five minutes for the save to be copied.
func (s Sandbox) Snapshot(ctx context.Context, name, idempotencyKey string) (SandboxSnapshot, error) {
	path, err := s.route("snapshots")
	if err != nil {
		return SandboxSnapshot{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	source, err := s.Wait(ctx)
	if err != nil {
		return SandboxSnapshot{}, err
	}
	req, err := change(path, map[string]string{"snapshot": name, "source_run": source.Run}, idempotencyKey)
	if err != nil {
		return SandboxSnapshot{}, err
	}
	for {
		snapshot, err := typed[SandboxSnapshot](ctx, s.client, req)
		var api *APIError
		if !errors.As(err, &api) || api.Code != "snapshot_uploading" {
			return snapshot, waitError(ctx, err)
		}
		if err := sleep(ctx, time.Duration(max(1, api.RetryAfterSeconds))*time.Second); err != nil {
			return SandboxSnapshot{}, err
		}
	}
}

// pollEvery spaces the reads of a wait that Heaven does not hold.
const pollEvery = 250 * time.Millisecond

// hold is how many whole seconds Heaven may hold an answer that must arrive
// a second before ctx ends. Zero means poll instead.
func hold(ctx context.Context) int {
	limit := 20 * time.Second
	if end, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(end)-time.Second)
	}
	return max(0, int(limit/time.Second))
}

// beforeRead spaces reads. One that Heaven holds goes at once, but no
// sooner than a poll after the read before it, which began at last.
func beforeRead(ctx context.Context, last time.Time) error {
	d := pollEvery
	if hold(ctx) > 0 {
		d -= time.Since(last)
	}
	if d <= 0 {
		return ctx.Err()
	}
	return sleep(ctx, d)
}

// waitError reports the end of the caller's own time as itself, not as a
// connection that failed.
func waitError(ctx context.Context, err error) error {
	if err != nil && ctx.Err() == context.DeadlineExceeded && errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return err
}

// Wait waits until the change that returned this sandbox is done. It
// returns the sandbox as it was last seen, with an error if it ended in
// another state than you asked for or if ctx ended first. Ending ctx leaves
// the work running.
func (s Sandbox) Wait(ctx context.Context) (Sandbox, error) {
	return s.wait(ctx, time.Time{})
}

func (s Sandbox) wait(ctx context.Context, last time.Time) (Sandbox, error) {
	for s.waiting() {
		if err := beforeRead(ctx, last); err != nil {
			return s, err
		}
		last = time.Now()
		next, err := s.client.run(ctx, s.Run, s.goal, hold(ctx))
		if err != nil {
			return s, waitError(ctx, err)
		}
		s = next
	}
	// A sandbox that never started left nothing to delete.
	if s.goal == "" || s.State == s.goal || s.goal == "deleted" && s.State == "failed" {
		return s, nil
	}
	message := fmt.Sprintf("Sandbox %s is %s, not %s.", s.ID, s.State, s.goal)
	if s.Reason != nil {
		message += " " + s.Reason.Message
	}
	return s, &APIError{Code: "sandbox_failed", Message: message, State: s.State, Run: s.Run}
}

// Cancel cancels this start while it is queued. A sandbox with a save keeps it.
func (s Sandbox) Cancel(ctx context.Context, idempotencyKey string) (Sandbox, error) {
	if err := segment("run", s.Run); err != nil {
		return Sandbox{}, err
	}
	return s.client.transition(ctx, runsPath+s.Run+"/cancel", struct{}{}, "", SandboxChange{idempotencyKey, true})
}

// Stop stops the sandbox and keeps its files. Its programs end, and so does
// the charge.
func (s Sandbox) Stop(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.lifecycle(ctx, "stop", struct{}{}, "stopped", opts)
}

// Pause keeps the sandbox's memory, programs and files, and ends the
// charge. A nested sandbox can only stop.
func (s Sandbox) Pause(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.lifecycle(ctx, "pause", struct{}{}, "paused", opts)
}

// Start starts a stopped sandbox from its files. A paused one is refused with
// memory_saved unless you set DiscardMemory.
func (s Sandbox) Start(ctx context.Context, opts SandboxStartOptions) (Sandbox, error) {
	return s.lifecycle(ctx, "start", opts, "running", SandboxChange{opts.IdempotencyKey, opts.Detached})
}

// Resume continues a paused sandbox where it left off.
func (s Sandbox) Resume(ctx context.Context, opts SandboxStartOptions) (Sandbox, error) {
	return s.lifecycle(ctx, "resume", opts, "running", SandboxChange{opts.IdempotencyKey, opts.Detached})
}

// Update changes when this sandbox pauses or stops by itself, at any time.
func (s Sandbox) Update(ctx context.Context, timers SandboxTimers) (Sandbox, error) {
	path, err := s.route()
	if err != nil {
		return Sandbox{}, err
	}
	req, err := change(path, timers, timers.IdempotencyKey)
	if err != nil {
		return Sandbox{}, err
	}
	req.method = http.MethodPatch
	return s.client.sandbox(ctx, req, "")
}

// Fork starts a new sandbox from the files of this stopped one, including
// any credentials on its disk. Like CreateSandbox, it leaves nothing behind
// when it fails.
func (s Sandbox) Fork(ctx context.Context, opts SandboxForkOptions) (Sandbox, error) {
	path, err := s.route("fork")
	if err != nil {
		return Sandbox{}, err
	}
	body := struct {
		Name             string `json:"name,omitempty"`
		StopAfterSeconds int    `json:"stop_after_seconds,omitempty"`
		SourceRun        string `json:"source_run,omitempty"`
	}{opts.Name, opts.StopAfterSeconds, s.Run}
	return s.client.begin(ctx, path, body, SandboxChange{opts.IdempotencyKey, opts.Detached})
}

// Delete deletes the sandbox with its files, memory and command output.
// This cannot be undone.
func (s Sandbox) Delete(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	path, err := s.route()
	if err != nil {
		return Sandbox{}, err
	}
	req, err := change(path, nil, opts.IdempotencyKey)
	if err != nil {
		return Sandbox{}, err
	}
	req.method = http.MethodDelete
	if !opts.Detached {
		req.hold = hold(ctx)
	}
	sent := time.Now()
	box, err := s.client.sandbox(ctx, req, "deleted")
	if err != nil || opts.Detached {
		return box, err
	}
	return box.wait(ctx, sent)
}

func (c *Client) job(ctx context.Context, req call) (SandboxJob, error) {
	job, err := typed[SandboxJob](ctx, c, req)
	if err != nil {
		return SandboxJob{}, err
	}
	if job.Encoding == "base64" {
		for _, stream := range []*string{&job.Stdout, &job.Stderr} {
			raw, err := base64.StdEncoding.DecodeString(*stream)
			if err != nil {
				return SandboxJob{}, noAnswer("Heaven's answer could not be read.", req.key, 0, err)
			}
			*stream = string(raw)
		}
	}
	job.client = c
	return job, nil
}

// Exec runs a shell command as root and waits until it ends. Its exit code
// is in the result, whatever it is. Ending ctx ends only the wait. The
// idempotency key becomes the job's ID.
func (s Sandbox) Exec(ctx context.Context, command string, opts SandboxChange) (SandboxJob, error) {
	path, err := s.route("exec")
	if err != nil {
		return SandboxJob{}, err
	}
	body := map[string]any{"command": command}
	req, err := change(path, body, opts.IdempotencyKey)
	if err != nil {
		return SandboxJob{}, err
	}
	if seconds := hold(ctx); seconds > 0 && !opts.Detached {
		body["wait_seconds"], req.hold = seconds, seconds
	}
	sent := time.Now()
	job, err := s.client.job(ctx, req)
	if err != nil || opts.Detached {
		return job, err
	}
	return job.wait(ctx, sent)
}

func (s Sandbox) readJob(ctx context.Context, job string, query url.Values, hold int, parts ...string) (SandboxJob, error) {
	if err := segment("job", job); err != nil {
		return SandboxJob{}, err
	}
	path, err := s.route(append([]string{"jobs", job}, parts...)...)
	if err != nil {
		return SandboxJob{}, err
	}
	req := read(path, query)
	req.hold = hold
	result, err := s.client.job(ctx, req)
	var api *APIError
	if errors.As(err, &api) {
		api.Job = job
	}
	return result, err
}

// Result reads a command by its job ID. It never runs it again.
func (s Sandbox) Result(ctx context.Context, job string) (SandboxJob, error) {
	return s.readJob(ctx, job, nil, 0)
}

// Logs reads only what a command printed after the Next of an earlier read.
// An empty after reads from the start. One read can have less than everything,
// also after the command has ended. To get it all, read on until State is no
// longer "running" and the read has no output.
func (s Sandbox) Logs(ctx context.Context, job, after string) (SandboxJob, error) {
	query := url.Values{}
	if after != "" {
		query.Set("after", after)
	}
	return s.readJob(ctx, job, query, 0, "logs")
}

// Wait waits until the command ends, for as long as ctx allows. A command
// that exits with an error is a normal result. Ending ctx leaves the
// command running.
func (j SandboxJob) Wait(ctx context.Context) (SandboxJob, error) {
	return j.wait(ctx, time.Time{})
}

// wait follows a request that began at last.
func (j SandboxJob) wait(ctx context.Context, last time.Time) (SandboxJob, error) {
	for j.State == "running" {
		if err := beforeRead(ctx, last); err != nil {
			return j, err
		}
		last = time.Now()
		next, err := Sandbox{ID: j.Sandbox, client: j.client}.readJob(ctx, j.ID, nil, hold(ctx))
		if err != nil {
			return j, waitError(ctx, err)
		}
		j = next
	}
	if j.ExitCode == nil {
		why := "Its state is " + j.State + "."
		if j.Reason != nil {
			why = j.Reason.Message
		}
		return j, &APIError{Code: "job_failed", Message: "Command " + j.ID + " has no exit code. " + why, State: j.State, Job: j.ID}
	}
	return j, nil
}

// ReadFile reads a file of up to 1 MiB.
func (s Sandbox) ReadFile(ctx context.Context, path string) ([]byte, error) {
	route, err := s.route("files")
	if err != nil {
		return nil, err
	}
	req := read(route, url.Values{"path": {path}})
	req.files = true
	return s.client.send(ctx, req)
}

// WriteFile writes a file of up to 1 MiB and returns its size in bytes.
func (s Sandbox) WriteFile(ctx context.Context, path string, data []byte, idempotencyKey string) (int64, error) {
	route, err := s.route("files")
	if err != nil {
		return 0, err
	}
	req, err := change(route, append([]byte{}, data...), idempotencyKey)
	if err != nil {
		return 0, err
	}
	req.query, req.files = url.Values{"path": {path}}, true
	reply, err := typed[struct {
		Bytes int64 `json:"bytes"`
	}](ctx, s.client, req)
	return reply.Bytes, err
}

// SandboxTransfer is one step of a transfer under /work.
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

// SandboxTransferResult is the answer to one step of a transfer.
type SandboxTransferResult struct {
	Run        string   `json:"run"`
	Size       int64    `json:"size"`
	Offset     int64    `json:"offset"`
	Digest     string   `json:"digest"`
	Executable bool     `json:"executable"`
	Directory  bool     `json:"directory"`
	Entries    []string `json:"entries"`
	Committed  bool     `json:"committed"`
	Data       []byte   `json:"data"`
}

// Transfer sends one step. Pass the Run that the start step returned to
// every later step. A chunk has up to 512 KiB. Commit with the SHA-256
// digest of the whole file.
func (s Sandbox) Transfer(ctx context.Context, step SandboxTransfer, run string, data []byte) (SandboxTransferResult, error) {
	route, err := s.route("transfer")
	if err != nil {
		return SandboxTransferResult{}, err
	}
	if len(data) > 512<<10 {
		return SandboxTransferResult{}, errors.New("heaven: a chunk has up to 512 KiB")
	}
	body := map[string]any{"transfer": step}
	if run != "" {
		body["run"] = run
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

// Preview gets a web address for a port. Only people in the project can
// open it unless you choose "link" or "public".
func (s Sandbox) Preview(ctx context.Context, port int, opts PreviewOptions) (SandboxPreview, error) {
	path, err := s.route("previews")
	if err != nil {
		return SandboxPreview{}, err
	}
	body := map[string]any{"port": port, "visibility": "private"}
	if opts.Visibility != "" {
		body["visibility"] = opts.Visibility
	}
	if opts.ExpiresInSeconds != 0 {
		body["expires_in_seconds"] = opts.ExpiresInSeconds
	}
	req, err := change(path, body, opts.IdempotencyKey)
	if err != nil {
		return SandboxPreview{}, err
	}
	preview, err := typed[SandboxPreview](ctx, s.client, req)
	return preview.withOrigin(), err
}

// withOrigin cuts the app's own address out of URL if the answer lacks it.
func (p SandboxPreview) withOrigin() SandboxPreview {
	u, err := url.Parse(p.URL)
	if p.Origin != "" || err != nil {
		return p
	}
	host := u.Host
	if p.Visibility == "private" {
		host = u.Query().Get("host")
	}
	if host != "" {
		p.Origin = "https://" + host
	}
	return p
}

// Previews lists the sandbox's web previews.
func (s Sandbox) Previews(ctx context.Context) ([]SandboxPreview, error) {
	path, err := s.route("previews")
	if err != nil {
		return nil, err
	}
	reply, err := typed[struct {
		Previews []SandboxPreview `json:"previews"`
	}](ctx, s.client, read(path, nil))
	for i, preview := range reply.Previews {
		reply.Previews[i] = preview.withOrigin()
	}
	return reply.Previews, err
}

// Withdraw closes a web preview, if revision is still its current one.
func (s Sandbox) Withdraw(ctx context.Context, name string, revision int64, idempotencyKey string) (bool, error) {
	path, err := s.route("previews", "withdraw")
	if err != nil {
		return false, err
	}
	req, err := change(path, map[string]any{"name": name, "revision": revision}, idempotencyKey)
	if err != nil {
		return false, err
	}
	reply, err := typed[struct {
		Withdrawn bool `json:"withdrawn"`
	}](ctx, s.client, req)
	return reply.Withdrawn, err
}

// Storage reads the size and time of the sandbox's save.
func (s Sandbox) Storage(ctx context.Context) (SandboxStorage, error) {
	path, err := s.route("storage")
	if err != nil {
		return SandboxStorage{}, err
	}
	return typed[SandboxStorage](ctx, s.client, read(path, nil))
}
