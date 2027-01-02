package heaven

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// The contract checks the IDs and names in a path like this too. segment is for
// idempotency keys, and for an ID that must be right before the request.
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
	Run                string            `json:"run"`
	Size               string            `json:"size"`
	Nested             bool              `json:"nested"`
	Template           string            `json:"template"`
	TemplateDigest     string            `json:"template_digest"`
	Labels             map[string]string `json:"labels"`
	CreatedAt          time.Time         `json:"created_at"`
	QueuedAt           *time.Time        `json:"queued_at"`
	QueueExpiresAt     *time.Time        `json:"queue_expires_at"`
	StartedAt          *time.Time        `json:"started_at"`
	StoppedAt          *time.Time        `json:"stopped_at"`
	StopAt             *time.Time        `json:"stop_at"`
	IdleTimeoutSeconds *int64            `json:"idle_timeout_seconds"`
	IdlePauseAt        *time.Time        `json:"idle_pause_at"`
	Cost               *SandboxCost      `json:"cost"`
	// RestartedAt is when the sandbox last restarted from the inside during
	// this run, for example with reboot. Its programs ended then and its
	// files are kept. The run and its charge go on. Nil if it has not, and
	// when Heaven does not say.
	RestartedAt *time.Time `json:"restarted_at"`

	client *Client
	goal   string
	unused bool // It is new, and was only seen before its first run began.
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
	// QueueTimeoutSeconds ends the start if it still waits for room after
	// this long, from 1 to 86400. It then fails with the reason
	// queue_expired, and nothing is charged. Zero leaves Heaven's own limit.
	QueueTimeoutSeconds int `json:"queue_timeout_seconds,omitempty"`
	// Detached returns as soon as Heaven has accepted the sandbox.
	Detached bool `json:"-"`
	// IdempotencyKey belongs to this one create. Use it again only to repeat
	// the create after its answer was lost, with the same options and once the
	// earlier call has ended: you get the same sandbox, in whatever state it is
	// by then. Never let two callers use one key at the same time. If the wait
	// of one ends before the first start, it deletes the sandbox that the other
	// waits for. To share a sandbox, use GetOrCreateSandbox.
	IdempotencyKey string `json:"-"`
}

// SandboxChange holds the options of a change. Detached returns as soon as
// Heaven has accepted it. Use an IdempotencyKey again only to repeat
// exactly the same change.
//
// Exec takes the same type as SandboxExecOptions, with the fields that
// only a command has. Other changes refuse those before sending anything.
type SandboxChange struct {
	IdempotencyKey string
	Detached       bool

	// Cwd is the folder that the command runs in, /work unless you set it.
	Cwd string
	// Env adds environment variables to the command.
	Env map[string]string
	// Stdin is all that the command reads from its standard input, up to
	// 1 MiB. Nil gives it none. For more, or to answer the command while it
	// runs, use StdinOpen instead.
	Stdin []byte
	// Stdout and Stderr get the output as the command writes it. The result
	// has all of it as well. If a write fails, Exec returns its error and
	// the command keeps running. They need the wait, so not Detached.
	Stdout, Stderr io.Writer
	// StdinOpen keeps the command's standard input open, for WriteStdin and
	// CloseStdin on the job. Send the first part with WriteStdin too: Exec
	// refuses StdinOpen together with Stdin. It needs Detached, because the
	// command can wait for input that you send only once Exec has returned. A
	// sandbox from before this feature refuses it with sandbox_outdated, and an
	// older Heaven with invalid_request and the Field stdin_open. Nothing runs
	// then, and the SDK never tries it in another way.
	StdinOpen bool
	// StdinTimeoutSeconds cancels the command if its open input gets no
	// request for this long before CloseStdin, from 1 to 86400. Its State is
	// then "cancelled", whatever its exit code, which can be 0: check both.
	// Zero leaves the input open. It does not limit how long the command runs.
	StdinTimeoutSeconds int
	// ExecutionTimeoutSeconds cancels the command if it still runs this long
	// after it started, from 1 to 86400, also while nobody waits for it. Its
	// State is then "cancelled" and its Reason has the Code
	// "execution_timeout", whatever its exit code, which can be 0: check both.
	// Zero means no limit. The end of ctx only ends the wait.
	ExecutionTimeoutSeconds int
}

// SandboxExecOptions holds the options of Exec. It is SandboxChange, so
// code that passes a SandboxChange to Exec keeps working.
type SandboxExecOptions = SandboxChange

// forChange refuses the fields that only a command has.
func (o SandboxChange) forChange() error {
	if o.Cwd != "" || o.Env != nil || o.Stdin != nil || o.Stdout != nil || o.Stderr != nil {
		return errors.New("heaven: Cwd, Env, Stdin, Stdout and Stderr are options of Exec. Nothing was sent")
	}
	if o.StdinOpen || o.StdinTimeoutSeconds != 0 || o.ExecutionTimeoutSeconds != 0 {
		return errors.New("heaven: StdinOpen, StdinTimeoutSeconds and ExecutionTimeoutSeconds are options of Exec. Nothing was sent")
	}
	return nil
}

// SandboxStartOptions holds the options of Start and Resume.
type SandboxStartOptions struct {
	StopAfterSeconds int `json:"stop_after_seconds,omitempty"`
	// DiscardMemory lets Start start a paused sandbox from its files. Its
	// saved programs are lost. Resume does not take it.
	DiscardMemory bool `json:"discard_memory,omitempty"`
	// IdleTimeoutSeconds pauses the sandbox after this long without use. A
	// pointer to 0 means never. Nil keeps what the sandbox has.
	IdleTimeoutSeconds *int `json:"idle_timeout_seconds,omitempty"`
	// QueueTimeoutSeconds ends the start if it still waits for room after
	// this long, from 1 to 86400. It then fails with the reason
	// queue_expired, the save is kept and nothing is charged. Zero leaves
	// Heaven's own limit.
	QueueTimeoutSeconds int    `json:"queue_timeout_seconds,omitempty"`
	IdempotencyKey      string `json:"-"`
	Detached            bool   `json:"-"`
}

// SandboxTimers is what Update changes: when a sandbox pauses or stops by
// itself, and its labels. A nil field stays as it is.
type SandboxTimers struct {
	// IdleTimeoutSeconds pauses it after this long without use. A pointer to
	// 0 means never. It stays with the sandbox.
	IdleTimeoutSeconds *int `json:"idle_timeout_seconds,omitempty"`
	// StopAfterSeconds stops it this long after it started to run and keeps
	// its files. A pointer to 0 removes the end time. It holds for one run.
	StopAfterSeconds *int `json:"stop_after_seconds,omitempty"`
	// Labels are the labels to change. A value sets that label and "" removes
	// it. The other labels stay.
	Labels         map[string]string `json:"labels,omitempty"`
	IdempotencyKey string            `json:"-"`
}

// SandboxForkOptions holds the options of Fork.
type SandboxForkOptions struct {
	Name             string
	StopAfterSeconds int
	// IdleTimeoutSeconds pauses the copy after this long without use. A
	// pointer to 0 means never. Nil keeps the original's.
	IdleTimeoutSeconds *int
	// QueueTimeoutSeconds ends the start if it still waits for room after
	// this long, from 1 to 86400. Zero leaves Heaven's own limit.
	QueueTimeoutSeconds int
	// Labels are all the labels of the copy. Without them, or with an empty
	// map, it has none: a fork never copies the original's by itself.
	Labels map[string]string
	// CopyLabels gives the copy the labels that the original has when Heaven
	// accepts the fork, and Labels changes those: a value sets a label and an
	// empty one leaves it out. Heaven copies them, so a repeat with the same
	// IdempotencyKey gets the same copy with the same labels. It needs the
	// status permission.
	CopyLabels bool
	// IdempotencyKey belongs to this one fork, as that of SandboxOptions does
	// to its create.
	IdempotencyKey string
	Detached       bool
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
	ExitCode *int           `json:"exit_code"` // Set once the command has ended. A cancelled one can have 0 too.
	// Stdout and Stderr are what the command printed, byte for byte.
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	Encoding  string `json:"encoding"`  // How the API sent the output. It is already decoded.
	Truncated bool   `json:"truncated"` // The output was too long to keep, and its middle is missing.
	// StdoutBytes and StderrBytes count all that the command has printed so
	// far, also what is missing or not repeated in this answer.
	StdoutBytes int64  `json:"stdout_bytes"`
	StderrBytes int64  `json:"stderr_bytes"`
	Next        string `json:"next"` // Pass it to Logs or Stream to read only what comes after this.
	client      *Client
	stdin       *jobInput
	after       string // where Stream begins when it is not told
}

// SandboxJobReference names a command, to find it again from another process
// or another SDK. As JSON it is {"sandbox":"…","job":"…","after":"…"}. It
// holds no key and no address, so it gives access to nothing by itself.
type SandboxJobReference struct {
	Sandbox string `json:"sandbox"`
	Job     string `json:"job"`
	// After is the Next of the last output that you have dealt with. Empty,
	// null or left out in JSON, it is the start. Pass it to Stream.
	After string `json:"after,omitempty"`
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
	State     string    `json:"state"` // "ready", "deleted" or "lost".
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

// waiting reports a state that Heaven itself is about to change.
func (s Sandbox) waiting() bool { return contract.SandboxWaiting(s.State) }

// beginning reports a run that has not begun yet. In a new sandbox's first
// run, nobody can have used it then.
func (s Sandbox) beginning() bool { return s.State == "queued" || s.State == "starting" }

func (c *Client) sandbox(ctx context.Context, s call, goal string) (Sandbox, error) {
	v, err := typed[sandboxAnswer](ctx, c, s)
	box := c.sandboxOf(v)
	box.goal = goal
	if err == nil {
		err = s.identified("sandbox", box.ID, box.State)
	}
	return box, err
}

// transition sends one change and then only reads its run.
func (c *Client) transition(ctx context.Context, req call, goal string, opts SandboxChange) (Sandbox, error) {
	box, err := c.sandbox(ctx, req.change(opts.IdempotencyKey), goal)
	if err != nil || opts.Detached {
		return box, err
	}
	return box.Wait(ctx)
}

func (s Sandbox) lifecycle(ctx context.Context, req call, goal string, opts SandboxChange) (Sandbox, error) {
	if err := opts.forChange(); err != nil {
		return Sandbox{}, err
	}
	return s.client.transition(ctx, req, goal, opts)
}

// begin makes a new sandbox and waits for it to run. If it does not, begin
// deletes it. Otherwise it could go on or start later, and cost money
// unnoticed. With a key of the caller's own, it only deletes a sandbox that it
// never saw in another state than those before its first run. needsRun is for a
// caller that waits, here or by itself.
func (c *Client) begin(ctx context.Context, req call, opts SandboxChange, needsRun bool) (Sandbox, error) {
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
	req = req.change(opts.IdempotencyKey)
	box, err := c.sandbox(kept, req, "running")
	if err == nil && needsRun && box.waiting() && segment("run", box.Run) != nil {
		err = req.noAnswer("Heaven's answer does not say which run of sandbox "+box.ID+" to wait for.", 0, errNameless)
	}
	if err != nil { // Nothing is deleted then: it is not known what was made.
		if ctx.Err() != nil {
			err = errors.Join(ctx.Err(), err)
		}
		return box, err
	}
	if opts.Detached {
		return box, nil
	}
	// The answer is about the first run. With the caller's key, that can be long
	// ago, and the sandbox can hold work.
	box.unused = box.beginning()
	if err = ctx.Err(); err == nil {
		box, err = box.Wait(ctx)
	}
	if err == nil || opts.IdempotencyKey != "" && !box.unused || box.State == "deleted" || box.State == "failed" {
		return box, err
	}
	late, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer stop()
	// Heaven can be away for a moment here too.
	if _, deleteErr := box.remove(late, SandboxChange{Detached: true}, true); deleteErr != nil {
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
// yourself. If you repeat an IdempotencyKey, the sandbox can have been used
// since. Then it is never deleted, whatever fails, and is returned with the
// error.
func (c *Client) CreateSandbox(ctx context.Context, opts SandboxOptions) (Sandbox, error) {
	return c.create(ctx, opts, !opts.Detached)
}

func (c *Client) create(ctx context.Context, opts SandboxOptions, needsRun bool) (Sandbox, error) {
	fields := contract.CreateFields{Name: opts.Name, Size: opts.Size, Nested: chosen(opts.Nested), StopAfterSeconds: chosen(opts.StopAfterSeconds),
		IdleTimeoutSeconds: opts.IdleTimeoutSeconds, BudgetMicros: chosen(opts.BudgetMicros), Outbound: opts.Outbound, Snapshot: opts.Snapshot,
		Template: opts.Template, TemplateDigest: opts.TemplateDigest, QueueTimeoutSeconds: chosen(opts.QueueTimeoutSeconds)}
	if len(opts.Labels) > 0 {
		fields.Labels = opts.Labels
	}
	return c.begin(ctx, request(contract.CreateRequest(fields)), SandboxChange{IdempotencyKey: opts.IdempotencyKey, Detached: opts.Detached}, needsRun)
}

// GetOrCreateSandbox finds the sandbox with this name, or creates it with
// opts if there is none. created says which. One that exists is returned as
// it is: it can be paused or stopped, its options can differ from opts, and it
// is never changed, started or deleted here. If someone else takes the name at
// the same moment, you get theirs. opts.Name can stay empty. The ID of a
// sandbox is refused, because it is not a name.
//
// For a new one, it waits until the sandbox runs, unless opts.Detached is set.
// Others can find the sandbox by its name at once, so it is never deleted
// here, unlike with CreateSandbox. If the wait fails or ctx ends, you get the
// sandbox, created and the error. It can still start and cost money then: call
// Wait on it, or delete it if nobody else uses it.
func (c *Client) GetOrCreateSandbox(ctx context.Context, name string, opts SandboxOptions) (box Sandbox, created bool, err error) {
	if opts.Name != "" && opts.Name != name {
		return Sandbox{}, false, fmt.Errorf("heaven: the name is %q but opts.Name is %q. Nothing was sent", name, opts.Name)
	}
	opts.Name = name
	if box, err = c.named(ctx, name); err == nil || !refusedWith(err, "not_found") {
		return box, false, err
	}
	wait := !opts.Detached
	opts.Detached = true
	box, taken := c.create(ctx, opts, wait)
	if taken == nil {
		if err = nil; wait {
			box, err = box.Wait(ctx)
		}
		if err != nil && box.State != "failed" && box.State != "deleted" {
			err = fmt.Errorf("heaven: sandbox %s was created and is kept, so it can still start and cost money. Wait for it again, or delete it by that ID if nobody else uses it: %w", box.ID, err)
		}
		return box, true, err
	}
	if !refusedWith(taken, "name_taken") {
		if outcomeUnknown(taken) {
			taken = fmt.Errorf("heaven: it is not known whether sandbox %q was created. If it was, it can start and cost money. Call GetOrCreateSandbox again to find it: %w", name, taken)
		}
		return box, false, taken
	}
	if box, err = c.named(ctx, name); refusedWith(err, "not_found") {
		return Sandbox{}, false, taken // It is gone again already.
	}
	return box, false, err
}

// named reads a sandbox by its name only. Heaven takes an ID there as well,
// also of a sandbox that is deleted.
func (c *Client) named(ctx context.Context, name string) (Sandbox, error) {
	box, err := c.GetSandbox(ctx, name)
	if err == nil && box.Name != name {
		return Sandbox{}, &APIError{Code: "invalid_request", Field: "name",
			Message: fmt.Sprintf("%q is the ID of sandbox %q, not a name. Read it with GetSandbox. Nothing was created.", name, box.Name)}
	}
	return box, err
}

// refusedWith reports whether Heaven refused a request with this code.
func refusedWith(err error, code string) bool {
	var api *APIError
	return errors.As(err, &api) && api.Code == code
}

func outcomeUnknown(err error) bool {
	var api *APIError
	return errors.As(err, &api) && api.OutcomeUnknown()
}

// WithSandbox creates a sandbox, runs fn with it and deletes it, whatever
// happens, also when ctx ends. Deleting has a minute of its own. Give it no
// IdempotencyKey of a sandbox that you want to keep.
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
	return c.sandbox(ctx, request(contract.StatusRequest(id, contract.StatusFields{})), "")
}

// GetRun reads one run of a sandbox, such as one that you started before
// your program restarted.
func (c *Client) GetRun(ctx context.Context, run string) (Sandbox, error) {
	return c.run(ctx, run, "", 0, false)
}

// GetJob reads a command again, such as one that another process started. It
// never runs it again. Follow the output that you have not seen with
// job.Stream(ctx, ref.After). Jobs().Get remembers that place for you.
func (c *Client) GetJob(ctx context.Context, ref SandboxJobReference) (SandboxJob, error) {
	return Sandbox{ID: ref.Sandbox, client: c}.Result(ctx, ref.Job)
}

func (c *Client) run(ctx context.Context, run, goal string, hold int, going bool) (Sandbox, error) {
	req := request(contract.RunRequest(run, contract.RunFields{WaitSeconds: chosen(hold)}))
	req.hold, req.going = hold, going
	box, err := c.sandbox(ctx, req, goal)
	var api *APIError
	if errors.As(err, &api) {
		api.Run = run
	}
	return box, err
}

// ListSandboxes reads the project's sandboxes, newest first.
func (c *Client) ListSandboxes(ctx context.Context, opts SandboxListOptions) ([]Sandbox, error) {
	limit := contract.MaxPage
	fields := contract.ListFields{State: strings.Join(opts.States, ","), Limit: &limit}
	var labels []string
	for name, value := range opts.Labels {
		labels = append(labels, name+":"+value)
	}
	slices.Sort(labels)
	fields.Label = strings.Join(labels, ",")
	var boxes []Sandbox
	for box, err := range paged(func(cursor string) ([]sandboxAnswer, string, error) {
		fields.Cursor = cursor
		page, err := typed[sandboxPage](ctx, c, request(contract.ListRequest(fields)))
		return page.Sandboxes, value(page.NextCursor), err
	}) {
		if err != nil {
			return nil, err
		}
		boxes = append(boxes, c.sandboxOf(box))
	}
	return boxes, nil
}

// SandboxWallet reads the project's credit.
func (c *Client) SandboxWallet(ctx context.Context) (SandboxWallet, error) {
	v, err := typed[contract.Wallet](ctx, c, request(contract.WalletRequest()))
	return walletOf(v), err
}

// Project reads the project and what this key may do in it.
func (c *Client) Project(ctx context.Context) (SandboxProject, error) {
	v, err := typed[contract.ProjectInfo](ctx, c, request(contract.ProjectInfoRequest()))
	return projectOf(v), err
}

// ListSandboxSnapshots lists the project's snapshots.
func (c *Client) ListSandboxSnapshots(ctx context.Context) ([]SandboxSnapshot, error) {
	var snapshots []SandboxSnapshot
	for v, err := range paged(func(cursor string) ([]contract.Snapshot, string, error) {
		list, err := typed[contract.SnapshotList](ctx, c, request(contract.SnapshotsRequest(contract.SnapshotsFields{Cursor: cursor})))
		if err == nil && list.Snapshots != nil && snapshots == nil {
			snapshots = make([]SandboxSnapshot, 0, len(list.Snapshots))
		}
		return list.Snapshots, value(list.NextCursor), err
	}) {
		if err != nil {
			return nil, err
		}
		snapshots = append(snapshots, snapshotOf(v))
	}
	return snapshots, nil
}

// DeleteSandboxSnapshot deletes a snapshot. Sandboxes that started from it
// keep their disks. Its name cannot be used again.
func (c *Client) DeleteSandboxSnapshot(ctx context.Context, name, idempotencyKey string) (SandboxSnapshot, error) {
	v, err := typed[contract.Snapshot](ctx, c, request(contract.DeleteSnapshotRequest(name)).change(idempotencyKey))
	return snapshotOf(v), err
}

// Snapshot gives the disk of this stopped or paused sandbox a name, to
// start new sandboxes from. It includes any credentials on the disk. It
// waits up to five minutes for the save to be copied.
func (s Sandbox) Snapshot(ctx context.Context, name, idempotencyKey string) (SandboxSnapshot, error) {
	if err := segment("sandbox", s.ID); err != nil {
		return SandboxSnapshot{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	source, err := s.Wait(ctx)
	if err != nil {
		return SandboxSnapshot{}, err
	}
	// Without its run, Heaven would take whatever save is there by then.
	if err := segment("run", source.Run); err != nil {
		return SandboxSnapshot{}, err
	}
	req := request(contract.SnapshotRequest(s.ID, contract.SnapshotFields{Snapshot: name, SourceRun: source.Run})).change(idempotencyKey)
	for {
		v, err := typed[contract.Snapshot](ctx, s.client, req)
		var api *APIError
		if !errors.As(err, &api) || api.Code != "snapshot_uploading" {
			return snapshotOf(v), changeError(ctx, err)
		}
		req.unsure = api.unsure
		if end := sleep(ctx, time.Duration(max(1, api.RetryAfterSeconds))*time.Second); end != nil {
			if !api.unsure {
				return SandboxSnapshot{}, end
			}
			api.cause = errors.Join(end, api.cause)
			return SandboxSnapshot{}, api
		}
	}
}

// pollEvery spaces the reads of a wait that Heaven does not hold.
const pollEvery = 250 * time.Millisecond

// hold is how many whole seconds Heaven may hold an answer that must arrive
// a second before ctx ends. Zero means poll instead.
func hold(ctx context.Context) int {
	limit := contract.MaxWaitSeconds * time.Second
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

// changeError is waitError for a change, which keeps the error that says how
// to find out what became of it.
func changeError(ctx context.Context, err error) error {
	if outcomeUnknown(err) {
		return err
	}
	return waitError(ctx, err)
}

// Wait waits until the change that returned this sandbox is done. It
// returns the sandbox as it was last seen, with an error if it ended in
// another state than you asked for or if ctx ended first. Ending ctx leaves
// the work running.
func (s Sandbox) Wait(ctx context.Context) (Sandbox, error) {
	return s.wait(ctx, time.Time{})
}

// follow reads the run that a wait is for. A start that has not reached a
// machine yet has none, so until then it reads the sandbox, by its ID.
func (s Sandbox) follow(ctx context.Context, run string) (Sandbox, error) {
	seconds := hold(ctx)
	if run != "" {
		return s.client.run(ctx, run, s.goal, seconds, true)
	}
	req := request(contract.StatusRequest(s.ID, contract.StatusFields{WaitSeconds: chosen(seconds)}))
	req.hold, req.going = seconds, true
	next, err := s.client.sandbox(ctx, req, s.goal)
	if err == nil && next.ID != s.ID {
		err = req.noAnswer("Heaven's answer is about sandbox "+next.ID+", not "+s.ID+".", 0, errNameless)
	}
	return next, err
}

func (s Sandbox) wait(ctx context.Context, last time.Time) (Sandbox, error) {
	run := s.Run // Once known, it stays: the sandbox can be in a later one by then.
	for s.waiting() {
		if err := beforeRead(ctx, last); err != nil {
			return s, err
		}
		last = time.Now()
		next, err := s.follow(ctx, run)
		if err != nil {
			s.unused = s.unused && !errors.Is(err, errNameless)
			return s, waitError(ctx, err)
		}
		next.unused = s.unused && next.beginning() && next.ID == s.ID && next.Run == s.Run
		run = cmp.Or(run, next.Run)
		next.Run = cmp.Or(next.Run, run)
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
	return s.client.transition(ctx, request(contract.CancelRequest(s.Run)), "", SandboxChange{IdempotencyKey: idempotencyKey, Detached: true})
}

// Stop stops the sandbox and keeps its files. Its programs end, and so does
// the charge.
func (s Sandbox) Stop(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.lifecycle(ctx, request(contract.StopRequest(s.ID, contract.StopFields{})), "stopped", opts)
}

// Pause keeps the sandbox's memory, programs and files, and ends the
// charge. A nested sandbox can only stop.
func (s Sandbox) Pause(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	return s.lifecycle(ctx, request(contract.PauseRequest(s.ID, contract.PauseFields{})), "paused", opts)
}

// Start starts a stopped sandbox from its files. A paused one is refused with
// memory_saved unless you set DiscardMemory.
func (s Sandbox) Start(ctx context.Context, opts SandboxStartOptions) (Sandbox, error) {
	req := request(contract.StartRequest(s.ID, contract.StartFields{StopAfterSeconds: chosen(opts.StopAfterSeconds), DiscardMemory: chosen(opts.DiscardMemory),
		IdleTimeoutSeconds: opts.IdleTimeoutSeconds, QueueTimeoutSeconds: chosen(opts.QueueTimeoutSeconds)}))
	return s.lifecycle(ctx, req, "running", SandboxChange{IdempotencyKey: opts.IdempotencyKey, Detached: opts.Detached})
}

// Resume continues a paused sandbox where it left off.
func (s Sandbox) Resume(ctx context.Context, opts SandboxStartOptions) (Sandbox, error) {
	if opts.DiscardMemory {
		return Sandbox{}, &APIError{Code: "invalid_request", Field: "discard_memory", IdempotencyKey: opts.IdempotencyKey,
			Message: "Resume keeps the memory, so it does not take DiscardMemory. Use Start to start from the files. Nothing was sent."}
	}
	req := request(contract.ResumeRequest(s.ID, contract.ResumeFields{StopAfterSeconds: chosen(opts.StopAfterSeconds),
		IdleTimeoutSeconds: opts.IdleTimeoutSeconds, QueueTimeoutSeconds: chosen(opts.QueueTimeoutSeconds)}))
	return s.lifecycle(ctx, req, "running", SandboxChange{IdempotencyKey: opts.IdempotencyKey, Detached: opts.Detached})
}

// Update changes this sandbox's labels, or when it pauses or stops by itself,
// at any time.
func (s Sandbox) Update(ctx context.Context, timers SandboxTimers) (Sandbox, error) {
	req := request(contract.UpdateRequest(s.ID, contract.UpdateFields{IdleTimeoutSeconds: timers.IdleTimeoutSeconds, StopAfterSeconds: timers.StopAfterSeconds, Labels: timers.Labels}))
	return s.client.sandbox(ctx, req.change(timers.IdempotencyKey), "")
}

// Fork starts a new sandbox from the files of this stopped one, including
// any credentials on its disk. Like CreateSandbox, it deletes a copy that does
// not start, and never one that can have been used since.
func (s Sandbox) Fork(ctx context.Context, opts SandboxForkOptions) (Sandbox, error) {
	req := request(contract.ForkRequest(s.ID, contract.ForkFields{Name: opts.Name, StopAfterSeconds: chosen(opts.StopAfterSeconds), SourceRun: s.Run,
		IdleTimeoutSeconds: opts.IdleTimeoutSeconds, QueueTimeoutSeconds: chosen(opts.QueueTimeoutSeconds),
		Labels:     opts.Labels, // An empty map is sent as {}.
		CopyLabels: chosen(opts.CopyLabels)}))
	return s.client.begin(ctx, req, SandboxChange{IdempotencyKey: opts.IdempotencyKey, Detached: opts.Detached}, !opts.Detached)
}

// Delete deletes the sandbox with its files, memory and command output.
// This cannot be undone.
func (s Sandbox) Delete(ctx context.Context, opts SandboxChange) (Sandbox, error) {
	if err := opts.forChange(); err != nil {
		return Sandbox{}, err
	}
	return s.remove(ctx, opts, false)
}

func (s Sandbox) remove(ctx context.Context, opts SandboxChange, going bool) (Sandbox, error) {
	seconds := 0
	if !opts.Detached {
		seconds = hold(ctx)
	}
	req := request(contract.DeleteRequest(s.ID, contract.DeleteFields{WaitSeconds: chosen(seconds)})).change(opts.IdempotencyKey)
	req.hold, req.going = seconds, going
	sent := time.Now()
	box, err := s.client.sandbox(ctx, req, "deleted")
	if err != nil || opts.Detached {
		return box, err
	}
	return box.wait(ctx, sent)
}

// job sends a request about a command in this sandbox.
func (c *Client) job(ctx context.Context, req call, sandbox string) (SandboxJob, error) {
	v, err := typed[contract.Job](ctx, c, req)
	if err == nil {
		err = req.identified("command", v.Job, v.State)
	}
	if err != nil {
		return SandboxJob{}, err
	}
	if v.Sandbox == "" {
		v.Sandbox = sandbox
	}
	job, err := c.jobOf(v)
	if err != nil {
		return SandboxJob{}, req.noAnswer("Heaven's answer could not be read.", 0, err)
	}
	return job, nil
}

// Exec runs a bash command as root and waits until it ends. Its exit code
// is in the result, whatever it is, with all of its output that Heaven kept,
// up to 8 MiB:
//
//	job, err := box.Exec(ctx, "go test ./...", heaven.SandboxExecOptions{Cwd: "/work/app", Env: map[string]string{"CI": "1"}, Stdout: os.Stdout})
//
// The command has no time limit unless you set ExecutionTimeoutSeconds. Ending
// ctx ends only the wait, and Cancel on the job ends the command. A lost
// connection does not stop it or run it twice. The idempotency key becomes the
// job's ID. If an error has OutcomeUnknown, the command may run: send the same
// Exec again with the IdempotencyKey of the error, or read it with GetJob and
// the Job of the error.
func (s Sandbox) Exec(ctx context.Context, command string, opts SandboxExecOptions) (SandboxJob, error) {
	live := opts.Stdout != nil || opts.Stderr != nil
	if live && opts.Detached {
		return SandboxJob{}, errors.New("heaven: Stdout and Stderr need the wait. With Detached, read the output with job.Stream. Nothing was sent")
	}
	if opts.StdinOpen && !opts.Detached {
		return SandboxJob{}, errors.New("heaven: StdinOpen needs Detached. Write the input with job.WriteStdin, then call job.Wait. Nothing was sent")
	}
	if opts.StdinOpen && opts.Stdin != nil {
		return SandboxJob{}, errors.New("heaven: set either Stdin, which is all of the input, or StdinOpen. With StdinOpen, send the first part with job.WriteStdin. Nothing was sent")
	}
	if opts.StdinTimeoutSeconds != 0 && !opts.StdinOpen {
		return SandboxJob{}, errors.New("heaven: StdinTimeoutSeconds needs StdinOpen. Nothing was sent")
	}
	if n := opts.ExecutionTimeoutSeconds; n < 0 || n > maxExecutionTimeout {
		return SandboxJob{}, fmt.Errorf("heaven: ExecutionTimeoutSeconds is %d, and it goes from 1 to %d. Nothing was sent", n, maxExecutionTimeout)
	}
	fields := contract.ExecFields{Command: command, Cwd: opts.Cwd, StdinOpen: chosen(opts.StdinOpen), StdinTimeoutSeconds: chosen(opts.StdinTimeoutSeconds),
		ExecutionTimeoutSeconds: chosen(opts.ExecutionTimeoutSeconds)}
	if len(opts.Env) > 0 {
		fields.Env = opts.Env
	}
	if opts.Stdin != nil { // Empty input is sent as such.
		stdin := string(opts.Stdin)
		if !utf8.Valid(opts.Stdin) {
			stdin, fields.Encoding = contract.Encoded(opts.Stdin)
		}
		fields.Stdin = &stdin
	}
	// Live output is read from the logs at once.
	seconds := 0
	if !opts.Detached && !live {
		seconds = hold(ctx)
	}
	fields.WaitSeconds = chosen(seconds)
	req := request(contract.ExecRequest(s.ID, fields)).change(opts.IdempotencyKey)
	req.hold = seconds
	sent := time.Now()
	job, err := s.client.job(ctx, req, s.ID)
	var api *APIError
	if errors.As(err, &api) && api.OutcomeUnknown() && api.Job == "" {
		api.Job = req.key
	}
	// With the caller's own key, this can be a command that has input already.
	if err == nil && opts.StdinOpen && opts.IdempotencyKey == "" {
		job.stdin = openJobInput()
	}
	if err != nil || opts.Detached {
		return job, err
	}
	if live {
		all, err := job.collect(ctx, opts.Stdout, opts.Stderr)
		if forbidden(err) && all.Stdout == "" && all.Stderr == "" {
			// A key without the logs permission gets the output from the
			// result once the command has ended.
			return job.written(ctx, sent, opts.Stdout, opts.Stderr)
		}
		if err != nil {
			return all, err
		}
		return all.finished()
	}
	return job.wait(ctx, sent)
}

// forbidden is a refusal of what this key or person may not do.
func forbidden(err error) bool {
	var api *APIError
	return errors.As(err, &api) && api.Status == http.StatusForbidden
}

// written waits for the command and then writes the output of its result.
func (j SandboxJob) written(ctx context.Context, last time.Time, stdout, stderr io.Writer) (SandboxJob, error) {
	j, err := j.poll(ctx, last)
	if err != nil {
		return j, err
	}
	for _, w := range []struct {
		to   io.Writer
		text string
	}{{stdout, j.Stdout}, {stderr, j.Stderr}} {
		if w.to != nil && w.text != "" {
			if _, err := io.WriteString(w.to, w.text); err != nil {
				return j, err
			}
		}
	}
	return j.finished()
}

// readJob sends a read of a command, which its error names.
func (s Sandbox) readJob(ctx context.Context, job string, req call) (SandboxJob, error) {
	result, err := s.client.job(ctx, req, s.ID)
	var api *APIError
	if errors.As(err, &api) {
		api.Job = job
	}
	return result, err
}

func (s Sandbox) result(ctx context.Context, job string, hold int, going bool) (SandboxJob, error) {
	req := request(contract.ResultRequest(s.ID, job, contract.ResultFields{WaitSeconds: chosen(hold)}))
	req.hold, req.going = hold, going
	return s.readJob(ctx, job, req)
}

func (s Sandbox) logs(ctx context.Context, job, after string, hold int, going bool) (SandboxJob, error) {
	req := request(contract.LogsRequest(s.ID, job, contract.LogsFields{After: after, WaitSeconds: chosen(hold)}))
	req.hold, req.going = hold, going
	return s.readJob(ctx, job, req)
}

// Result reads a command by its job ID. It never runs it again.
func (s Sandbox) Result(ctx context.Context, job string) (SandboxJob, error) {
	return s.result(ctx, job, 0, false)
}

// Logs reads only what a command printed after the Next of an earlier read.
// An empty after reads from the start. One read can have less than everything,
// also after the command has ended. Stream on the job reads it all.
func (s Sandbox) Logs(ctx context.Context, job, after string) (SandboxJob, error) {
	return s.logs(ctx, job, after, 0, false)
}

// Wait waits until the command ends, for as long as ctx allows, and returns
// it with all of its output that Heaven kept. A command that exits with an
// error is a normal result, and so is one that was cancelled, which can have
// the exit code 0: it did all of its work only if State is "finished". That
// holds for one that reached its ExecutionTimeoutSeconds too. Ending ctx leaves
// the command running.
func (j SandboxJob) Wait(ctx context.Context) (SandboxJob, error) {
	return j.wait(ctx, time.Time{})
}

// wait follows a request that began at last.
func (j SandboxJob) wait(ctx context.Context, last time.Time) (SandboxJob, error) {
	j, err := j.poll(ctx, last)
	if err != nil {
		return j, err
	}
	if j.Truncated {
		j = j.whole(ctx)
	}
	return j.finished()
}

// poll reads the command until it has ended.
func (j SandboxJob) poll(ctx context.Context, last time.Time) (SandboxJob, error) {
	for contract.JobWaiting(j.State) {
		if err := beforeRead(ctx, last); err != nil {
			return j, err
		}
		last = time.Now()
		next, err := j.box().result(ctx, j.ID, hold(ctx), true)
		if err != nil {
			return j, waitError(ctx, err)
		}
		next.stdin, next.after = j.stdin, j.after // It writes to the same open input.
		j = next
	}
	return j, nil
}

// Reference names this command, for GetJob in another process. after is the
// Next of the last output that you have dealt with, or empty to read it all
// again. It is up to you, because only you know what you have stored.
func (j SandboxJob) Reference(after string) SandboxJobReference {
	return SandboxJobReference{Sandbox: j.Sandbox, Job: j.ID, After: after}
}

func (j SandboxJob) box() Sandbox { return Sandbox{ID: j.Sandbox, client: j.client} }

// The most that ExecutionTimeoutSeconds can be, which is a day.
const maxExecutionTimeout = 86400

// finished is the result of a command that has ended, if it has one.
func (j SandboxJob) finished() (SandboxJob, error) {
	if j.ExitCode == nil {
		why := "Its state is " + j.State + "."
		if j.Reason != nil {
			why = j.Reason.Message
		}
		return j, &APIError{Code: "job_failed", Message: "Command " + j.ID + " has no exit code. " + why, State: j.State, Job: j.ID}
	}
	return j, nil
}

// ReadFile reads a file of up to 1 MiB. FS().Read takes one of any size.
func (s Sandbox) ReadFile(ctx context.Context, path string) ([]byte, error) {
	req := request(contract.DownloadRequest(s.ID, contract.DownloadFields{Path: path}))
	req.files = true
	return s.client.send(ctx, req)
}

// WriteFile writes a file of up to 1 MiB and returns its size in bytes.
// FS().Write takes any size.
func (s Sandbox) WriteFile(ctx context.Context, path string, data []byte, idempotencyKey string) (int64, error) {
	// The copy is never nil, so an empty file is sent as one.
	req := request(contract.UploadRequest(s.ID, contract.UploadFields{Path: path}, append([]byte{}, data...))).change(idempotencyKey)
	req.files = true
	v, err := typed[contract.UploadResult](ctx, s.client, req)
	return v.Bytes, err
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
	// A folder copy (direction "pack" or "unpack") also has these. Growing
	// means that more follows, or that a commit has not finished: ask again.
	// Files counts what a commit wrote or packed. Skipped names what no copy
	// can carry, and Changed the files that were written to meanwhile.
	Growing bool     `json:"growing"`
	Files   int64    `json:"files"`
	Skipped []string `json:"skipped"`
	Changed []string `json:"changed"`
}

// Transfer sends one step. Pass the Run that the start step returned to
// every later step. A chunk has up to 512 KiB. Commit with the SHA-256
// digest of the whole file.
func (s Sandbox) Transfer(ctx context.Context, step SandboxTransfer, run string, data []byte) (SandboxTransferResult, error) {
	if len(data) > 512<<10 {
		return SandboxTransferResult{}, errors.New("heaven: a chunk has up to 512 KiB")
	}
	v, err := typed[contract.TransferResult](ctx, s.client, transferCall(s.ID, step, run, data))
	return transferOf(v), err
}

func transferCall(sandbox string, step SandboxTransfer, run string, data []byte) call {
	fields := contract.TransferFields{Run: run, Transfer: contract.TransferStep{ID: step.ID, Path: step.Path, Direction: step.Direction, Step: step.Step,
		Size: chosen(step.Size), Offset: chosen(step.Offset), Digest: step.Digest, Executable: chosen(step.Executable)}}
	if len(data) > 0 {
		fields.Data = data
	}
	req := request(contract.TransferRequest(sandbox, fields)).change("")
	req.changes = step.Direction != "download" && step.Direction != "pack"
	return req
}

// Preview gets a web address for a port. Only people in the project can
// open it unless you choose "link" or "public".
func (s Sandbox) Preview(ctx context.Context, port int, opts PreviewOptions) (SandboxPreview, error) {
	fields := contract.PreviewFields{Port: port, Visibility: opts.Visibility, ExpiresInSeconds: chosen(opts.ExpiresInSeconds)}
	if fields.Visibility == "" {
		fields.Visibility = "private"
	}
	v, err := typed[contract.Preview](ctx, s.client, request(contract.PreviewRequest(s.ID, fields)).change(opts.IdempotencyKey))
	return previewOf(v), err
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
	list, err := typed[contract.PreviewList](ctx, s.client, request(contract.PreviewsRequest(s.ID)))
	if err != nil || list.Previews == nil {
		return nil, err
	}
	previews := make([]SandboxPreview, len(list.Previews))
	for i, v := range list.Previews {
		previews[i] = previewOf(v)
	}
	return previews, nil
}

// Withdraw closes a web preview, if revision is still its current one.
func (s Sandbox) Withdraw(ctx context.Context, name string, revision int64, idempotencyKey string) (bool, error) {
	req := request(contract.WithdrawRequest(s.ID, contract.WithdrawFields{Name: name, Revision: revision}))
	v, err := typed[contract.WithdrawResult](ctx, s.client, req.change(idempotencyKey))
	return v.Withdrawn, err
}

// Storage reads the size and time of the sandbox's save.
func (s Sandbox) Storage(ctx context.Context) (SandboxStorage, error) {
	v, err := typed[contract.Storage](ctx, s.client, request(contract.StorageRequest(s.ID)))
	return storageOf(v), err
}
