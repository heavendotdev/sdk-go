package heaven

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// The contract describes what Heaven sends. This file makes the SDK's own
// types of it. A field that is null or missing is the zero value there.

// sandboxAnswer adds what the generated answer does not have yet.
type sandboxAnswer struct {
	contract.Sandbox
	RestartedAt *time.Time `json:"restarted_at"`
}

// sandboxPage is contract.SandboxPage with those sandboxes.
type sandboxPage struct {
	contract.SandboxPage
	Sandboxes []sandboxAnswer `json:"sandboxes"`
}

// value is what p points to, or the zero value.
func value[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

// chosen is v as a field that is only sent if it is not the zero value.
func chosen[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

func (c *Client) sandboxOf(v sandboxAnswer) Sandbox {
	box := Sandbox{ID: v.Sandbox.Sandbox, Name: v.Name, State: v.State, Reason: (*SandboxReason)(v.Reason), Run: value(v.Run), Size: v.Size, Nested: v.Nested,
		Template: value(v.Template), TemplateDigest: value(v.TemplateDigest), Labels: v.Labels, CreatedAt: v.CreatedAt, QueuedAt: v.QueuedAt,
		QueueExpiresAt: v.QueueExpiresAt, StartedAt: v.StartedAt, StoppedAt: v.StoppedAt, StopAt: v.StopAt, IdleTimeoutSeconds: v.IdleTimeoutSeconds,
		IdlePauseAt: v.IdlePauseAt, RestartedAt: v.RestartedAt, client: c}
	if v.Cost != nil {
		box.Cost = &SandboxCost{PerHourMicros: v.Cost.PerHourMicros, SoFarMicros: v.Cost.SoFarMicros, Settled: v.Cost.Settled}
	}
	return box
}

func (c *Client) jobOf(v contract.Job) (SandboxJob, error) {
	stdout, err := contract.Decoded(v.Stdout, v.Encoding)
	if err != nil {
		return SandboxJob{}, err
	}
	stderr, err := contract.Decoded(v.Stderr, v.Encoding)
	if err != nil {
		return SandboxJob{}, err
	}
	return SandboxJob{ID: v.Job, Sandbox: v.Sandbox, State: v.State, Reason: (*SandboxReason)(v.Reason), ExitCode: v.ExitCode,
		Stdout: string(stdout), Stderr: string(stderr), Encoding: v.Encoding, Truncated: v.Truncated, StdoutBytes: v.StdoutBytes, StderrBytes: v.StderrBytes,
		Next: v.Next, client: c, stdin: newJobInput()}, nil
}

func snapshotOf(v contract.Snapshot) SandboxSnapshot {
	return SandboxSnapshot{Snapshot: v.Snapshot, Sandbox: v.Sandbox, SourceRun: v.SourceRun, Size: v.Size, Nested: v.Nested, State: v.State, Bytes: v.Bytes, CreatedAt: v.CreatedAt}
}

func previewOf(v contract.Preview) SandboxPreview {
	return SandboxPreview{Name: v.Name, URL: v.URL, Origin: v.Origin, Port: v.Port, Visibility: v.Visibility, Revision: v.Revision,
		Active: v.Active, Pending: v.Pending, ExpiresAt: v.ExpiresAt}.withOrigin()
}

func walletOf(v contract.Wallet) SandboxWallet {
	return SandboxWallet{CapMicros: v.CapMicros, FundedMicros: v.FundedMicros, HeldMicros: v.HeldMicros, SpentMicros: v.SpentMicros,
		AvailableMicros: v.AvailableMicros, Shared: v.Shared}
}

func projectOf(v contract.ProjectInfo) SandboxProject {
	p := SandboxProject{Selected: v.Selected, Actions: v.Actions}
	p.Project.ID, p.Project.Name, p.Project.Role, p.Project.CapMicros = v.Project.ID, v.Project.Name, v.Project.Role, v.Project.CapMicros
	p.Project.IdleTimeoutSeconds = int(v.Project.IdleTimeoutSeconds)
	return p
}

func storageOf(v contract.Storage) SandboxStorage {
	return SandboxStorage{Sandbox: v.Sandbox, Name: v.Name, Save: v.Save, Bytes: v.Bytes, SavedAt: v.SavedAt, ChargedMicros: v.ChargedMicros}
}

func transferOf(v contract.TransferResult) SandboxTransferResult {
	return SandboxTransferResult{Run: v.Run, Size: v.Size, Offset: v.Offset, Digest: v.Digest, Executable: value(v.Executable), Directory: value(v.Directory),
		Entries: v.Entries, Committed: value(v.Committed), Data: v.Data, Growing: value(v.Growing), Files: value(v.Files), Skipped: v.Skipped, Changed: v.Changed}
}

// refusalOf is a refusal of s as the caller sees it. raw is the same as it came.
func refusalOf(p *contract.Problem, raw string, status int, s call) *APIError {
	e := &APIError{Code: p.Code, Message: p.Message, Field: p.Field, Permission: p.Permission, State: p.State, Run: p.Run, Limit: value(p.Limit),
		MissingMicros: value(p.MissingMicros), RetryAfterSeconds: int(value(p.RetryAfterSeconds)), IdempotencyKey: s.changeKey(), Status: status, raw: raw}
	// This field alone says that the same request can be sent again.
	e.again = e.RetryAfterSeconds > 0
	// Heaven can fail after it accepted a change.
	e.unsure = s.changes && (status >= http.StatusInternalServerError || sentBefore(raw))
	return e
}

// sentBefore reports a refusal that says that Heaven sent on an earlier
// request with the same key. Only true does. The contract's type for the field
// cannot tell what else came.
func sentBefore(raw string) bool {
	var fields map[string]json.RawMessage
	return json.Unmarshal([]byte(raw), &fields) == nil && string(fields["outcome_unknown"]) == "true"
}
