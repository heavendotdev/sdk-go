# Heaven Go SDK

Fast, reliable, and cheap sandboxes for coding agents.

Run tests in a Linux VM from Go. Disconnect while a job runs,
retrieve its output by ID and [save the sandbox](https://heaven.dev/docs/saves) for later.

[Quickstart](https://heaven.dev/docs/getting-started) | [Go guide](https://heaven.dev/docs/sdks#go) | [Prices](https://heaven.dev/docs/spending#prices)

## Installation

In a Go 1.22 or newer module, run `go get github.com/heavendotdev/sdk-go`.
The SDK uses only the standard library.

## Project sandboxes

For local development, [install the CLI](https://heaven.dev/docs/cli#install)
and run `hvn auth login` once. The SDK uses your selected project.
After `hvn project use`, restart your program.

For apps and CI, set `HEAVEN_API_KEY` to a [project key](https://heaven.dev/docs/keys#permissions)
with `create`, `status`, `exec`, `result` and `destroy`. A key takes precedence
over your CLI sign-in. For another deployment, also set `HEAVEN_DOMAIN` to
its API hostname.

This [example](https://github.com/heavendotdev/sdk-go/blob/main/example/main.go)
creates a sandbox with a 60-second running limit. It starts `uname -s`,
looks up the result by job ID, prints `Linux` and requests deletion on exit.

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

func main() {
	client, err := heaven.New(heaven.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err = client.WithSandbox(ctx, heaven.SandboxOptions{Seconds: 60}, func(box heaven.Sandbox) error {
		job, err := box.Exec(ctx, "uname -s", heaven.SandboxChange{Detached: true})
		if err != nil {
			return err
		}
		result, err := box.Result(ctx, job.Job)
		if err != nil {
			return err
		}
		result, err = result.Wait(ctx)
		if err != nil {
			return err
		}
		if *result.ExitCode != 0 {
			return fmt.Errorf("uname exited with %d", *result.ExitCode)
		}
		fmt.Print(result.Text())
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

Share one client across goroutines. Use `CreateSandbox` with `Detached: true`, save the ticket and reconnect with `client.SandboxTicket(ctx, ticket)`. A cancelled wait returns the latest snapshot alongside the context error. Reconnect to a sandbox with `client.GetSandbox(ctx, idOrName)`.

### Fork a stopped sandbox

Use `child, err := stopped.Fork(ctx, heaven.SandboxForkOptions{})` on the handle returned by stop. The new sandbox
has its own disk, identity and bill. The parent stays stopped. The disk
copy includes saved credentials. Grant `fork` and `create`, plus `status`
to wait for the child.

### Stop, suspend and delete

`box.Stop` saves the sandbox's files and ends its processes. Every size can
stop, and `box.Start` boots it again from those files. `box.Suspend` asks
to save memory as well as files, and `box.Resume` continues from that
memory. Suspend works on every non-nested size.

```go
box, err := client.CreateSandbox(ctx, heaven.SandboxOptions{Size: "small", Seconds: 600})
if err != nil { return err }
saved, err := box.Suspend(ctx, heaven.SandboxChange{})
if err != nil { return err } // memory was not saved, and nothing falls back to files
box, err = saved.Resume(ctx, heaven.SandboxOptions{Size: "small", Seconds: 600})
```

Start and resume keep the original size, nesting mode and template version.
For a prepared template, take `size`, `nested`, the template ID and its digest
from the same project offer in `hvn sandbox templates --json`.

```go
client.CreateSandbox(ctx, heaven.SandboxOptions{Size: size, Nested: nested, Template: id, TemplateDigest: digest})
```

A finished stop or suspend has `Phase` `closed`, `Outcome` `suspended`
and `Persistence` `files` or `memory`. Stop's wait fails unless the
sandbox saved its files, and Suspend's unless it saved its memory. That
`*APIError` has Kind `sandbox_failed`, the ticket in `OperationID`, and
comes with the finished snapshot. `Start` and `Resume` take `Size` and
`Seconds` and wait for `running`. `box.Delete` removes the sandbox for
good and waits for `closed` with `Outcome` `destroyed`. `box.Destroy`
does the same. Each takes `Detached` to return once accepted, and a
`RequestID` for an exact retry. A wait only reads the ticket, so
cancelling its context sends nothing and leaves the change running.
`box.Cancel(ctx, requestID)` cancels a ticket that is still queued.

A status read by ID or name can show `Phase` `suspended` with its
`Persistence`. A ticket read with `client.SandboxTicket` returns the
operation's own result, so check `Phase`, `Outcome` and `Persistence`
there yourself.

Sandbox IDs, names, tickets and job IDs are 1 to 64 letters, digits,
dashes or underscores. The SDK refuses any other value before sending
it. A `RequestID` given to `Exec` becomes the job ID, so it follows the
same rule.

Check the current project and allowed actions with `client.Project(ctx)`. For a suspended sandbox, `box.Storage(ctx, "")` returns the storage record. Storage is free for paused sandboxes, stopped sandboxes and named snapshots. None of them expire. We’ll email you at least 30 days before introducing storage charges or retention limits.

`Storage.FreeUntil` and `Storage.ExpiresAt` are both zero for a current save. Older receipts keep their original dates and show the settled charge in US microdollars in `Storage.Charged`.

### Resume an interrupted wait

When a status read fails after acceptance, `APIError.OperationID` holds the
lifecycle ticket or command job ID. Reconnect with `client.SandboxTicket(ctx, ticket)`
for a lifecycle change or `box.Result(ctx, job)` for a job. Call `Wait(ctx)` on the returned snapshot with a fresh context.
After reconnecting to a start ticket, check that `box.Phase` is
`running`. A cancelled start also ends the wait.

If you lost the first response before getting a ticket or job ID, retry
only with the original request ID and identical fields. A new ID can
start new work.

A timeout only stops the local wait. If creation times out before the
cleanup block starts, reconnect by ticket. You can cancel queued work
with the `cancel` scope or delete the sandbox if it started. Once
entered, the block deletes its sandbox on exit even if a command times
out. To keep work across disconnects, create the sandbox outside that
block and save its stable ID and ticket.

List entries expose the RFC 3339 creation time in `box.CreatedAt`, or
`""` when absent. The single-call file methods support up to 1 MiB. Read logs from
the next byte offset while pending. Web previews are private by default.
Only share an expiring link or make a preview public when intended.

Use `box.Transfer` for [resumable transfers](https://heaven.dev/docs/files#resumable) under `/work`.
Keep the ticket returned by `start`. Send up to 512 KiB of bytes per chunk
and verify the whole file with a SHA-256 digest at `commit`.

### Limit outbound access

Use `SandboxOptions{Outbound: "off"}` at creation to disable outbound access.
The setting survives a restart or resume. See [outbound access](https://heaven.dev/docs/sandboxes#outbound).

### Limit spending

To [pause after five quiet minutes](https://heaven.dev/docs/sandboxes#idle), pass `IdleSeconds: 300, OnIdle: "memory"` at creation. Use the files mode with nested VMs.

Use `SandboxOptions.BudgetMicros` at creation to [cap lifetime sandbox compute](https://heaven.dev/docs/spending#sandbox-cap) in US microdollars. Each run must fit the remaining amount.

## Legacy Computers

[Export your work](https://pools.heaven.dev/docs/snapshots#export) before
Computers and pools close at the end of December 23, 2026 UTC.
See [Moving from Heaven Computers](https://heaven.dev/docs/pools).

For legacy requests only, set `HEAVEN_DOMAIN=pools.heaven.dev` and provide
your existing Computer API key through `HEAVEN_API_KEY` in the same process.
Keep these settings separate from sandbox clients. Never send a project
key to the legacy service.

To run a command on a Computer you already have:

```go
import heaven "github.com/heavendotdev/sdk-go"

// In a function receiving a context.Context:
client, err := heaven.New(heaven.Config{})
if err != nil { return err }
run, err := client.Exec(ctx, "worker", "uname -sr", nil)
if err != nil { return err }
fmt.Printf("exit %d: %s", run.ExitCode, run.Output)
```

For a command that runs longer than 30 seconds, or whose output you want as it is written, `ExecStream` writes its standard output and standard error to your writers as they arrive and returns its exit status:

```go
exit, err := client.ExecStream(ctx, "worker", "make test", nil, os.Stdout, os.Stderr)
var cut *heaven.StreamError
switch {
case errors.As(err, &cut):
	// It began, but no exit status came: cut.Lobby is the lobby's own error line.
	// Whether it finished is unknown; check the Computer before running it again.
case err != nil:
	return err // an *heaven.APIError: refused before it started
default:
	fmt.Println("exit", exit) // nonzero is a result, not an error
}
```

It runs for up to the lobby's hour (`heaven.StreamTimeout`, 61 minutes, bounds it apart from the one-minute budget of other calls; a context deadline ends it sooner), with no limit on its output, and streams `stdin` from any `io.Reader`. Output arrives as the bytes were written, not whole lines. Canceling the context, or a writer returning an error, ends the request and with it the command. It is never sent again and no output is repeated.

To move files in and out of a Computer, as `scp` does:

```go
_, err = client.UploadFile(ctx, "worker", "site.tar", "/srv/site.tar", heaven.UploadOptions{Mode: 0o644})
_, err = client.Upload(ctx, "worker", "/etc/app.conf", strings.NewReader("port = 8080\n"), heaven.UploadOptions{})
_, err = client.DownloadFile(ctx, "worker", "/var/log/app.log", "app.log")
_, err = client.Download(ctx, "worker", "/var/log/app.log", os.Stdout)
```

Files move as the user a command runs as, and need what `Exec` needs: the `exec` command and a running Computer. They stream, so a file of any size takes the same memory, and a transfer takes as long as it keeps moving: one that makes no progress for a minute ends.

- `Upload` reads its `io.Reader` to the end. A refusal (a missing Computer, a path it may not write) comes back as an `*APIError` before the reader is read. Heaven writes beside the old file and renames over it once the bytes are whole, so a refused or broken upload leaves the old file as it was. `Mode` sets the permissions; zero keeps those of a file already there.
- Sending an upload again is harmless, so one whose connection failed is sent once more when its reader can be read again: an `io.Seeker` (a `*bytes.Reader`, `*strings.Reader` or `*os.File`, from where it stands), or one never read. A pipe already read is never sent again. Its answer lost after it was read to the end is Kind `unknown`: read the file to see whether it changed. Broken before then, it is Kind `unavailable`, and the file is unchanged. An error from the reader itself is returned as it is.
- `Download` writes to an `io.Writer` as the bytes arrive and returns how many it wrote. A missing or unreadable file is refused before any byte. A download cut short returns the bytes written and an `*APIError` of Kind `unavailable` that wraps `io.ErrUnexpectedEOF`, so a caller that keeps what it wrote discards it then. It is sent once more only when no byte has arrived.
- `DownloadFile` writes beside the local file and renames over it once whole, keeping a replaced file's permissions, so a refusal or a download cut short leaves a file already there as it was. One cut short starts over once.

`ListComputers` returns a page. Pass its `Next` to `ListOptions.After` for the next page. `GetComputer` also accepts the Computer's ID. `GetOperation` reads the current state. `WaitOperation` holds one read for up to ten minutes. A state of `accepted` means work continues. A canceled Go context stops the caller's wait.

`Command` handles other JSON commands using the live catalog. For instance, `client.Command(ctx, "pool view", map[string]any{"pool": "web"}, "")` returns the full JSON data. GET fields support strings, string slices, integers and booleans. Each response includes the request reference and command exit status. A multi-Computer deletion may return a refusal on an individual result.

### Lost answers and refusals

The SDK generates an idempotency key before sending each create or delete. To retry the change across a program restart, save an ID from `heaven.NewRequestID()` before the first call and supply the same ID on every attempt. The SDK can resend a read or a keyed change once after an interrupted reply. It never resends an exec. Bounded exec accepts up to 1 MiB of input, returns up to 1 MiB of combined output, and runs for at most 30 seconds.

Use `errors.As(err, &apiErr)` with `var apiErr *heaven.APIError` for Heaven refusals. `Kind`, `Message`, `OperationID`, `Action`, `URL` and `RetryAfter` (seconds) carry the server's explanation. After a lost answer a change has kind `unknown`. Check its operation or the Computer before trying again. An unavailable read has kind `unavailable`. The key stays at the configured origin and the client refuses redirects.

## Tests

In the module's directory, run `go test -race ./...` for the loopback tests and package build.
