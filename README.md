# Heaven Go SDK

[Heaven](https://heaven.dev) gives every agent a computer: a persistent Linux
Computer with root access, in pools that share CPU, memory and storage. Start
with [getting started](https://heaven.dev/docs/getting-started) and the
[SDK guide](https://heaven.dev/docs/sdks#go); [pricing](https://heaven.dev/pricing)
has the prices.

Use a Heaven API key to manage persistent Computers over HTTPS from Go 1.22 or newer. The module uses the standard library.

Add the module with `go get github.com/heavendotdev/sdk-go`.

## Project sandboxes

Set a spending cap and fund your project in the dashboard. Create a project
key with `create`, `status`, `exec`, `result` and `destroy` for this example.
Set `HEAVEN_DOMAIN` to the **API host** in your project's **Settings**
(hostname only) and `HEAVEN_API_KEY` to the project key. The example creates
a temporary sandbox, runs a command and destroys the sandbox when the block exits.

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
    if err != nil { log.Fatal(err) }
    ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
    defer cancel()
    err = client.WithSandbox(ctx, heaven.SandboxOptions{Seconds: 60}, func(box heaven.Sandbox) error {
        job, err := box.Exec(ctx, "printf hello", heaven.SandboxChange{Detached: true})
        if err != nil { return err }
        result, err := job.Wait(ctx)
        if err == nil { fmt.Println(result.Text()) }
        return err
    })
    if err != nil { log.Fatal(err) }
}
```

Share one client across goroutines. Use `CreateSandbox` with `Detached: true`, save the ticket and reconnect with `client.SandboxTicket(ctx, ticket)`. A cancelled wait returns the latest snapshot alongside the context error.

Check the current project and allowed actions with `client.Project(ctx)`. For a suspended sandbox, `box.Storage(ctx, "")` shows expiration and charges. Review the maximum charge from `box.Quote(ctx, 3600)` before applying its quote ID with `box.Extend(ctx, quoteID, requestID)`.

`Storage.Maximum` is the maximum charge in US microdollars. The first 24 hours are free. For paid storage, the quote gives the rate per GiB for 30 days in `Storage.MicrosPerGiB30Days` or per GiB for one second in `Storage.MicrosPerGiBSecond`. Only one rate is positive.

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
with the `cancel` scope or destroy the sandbox if it started. Once
entered, the block destroys its sandbox on exit even if a command times
out. To keep work across disconnects, create the sandbox outside that
block and save its stable ID and ticket.

List entries expose the RFC 3339 creation time in `box.CreatedAt`, or
`""` when absent. File transfers support up to 1 MiB. Read logs from
the next byte offset while pending. Web previews are private by default.
Only share an expiring link or make a preview public when intended.

## Computers

Set `HEAVEN_API_KEY` in your environment. The example creates one Computer in the pool you name, waits for it, runs `uname`, and requests deletion by the new Computer's ID. Its key needs the `create`, `operation view`, `exec` and `delete` commands.

```sh
go run ./example my-pool
```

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

## Lost answers and refusals

The SDK generates an idempotency key before sending each create or delete. To retry the change across a program restart, save an ID from `heaven.NewRequestID()` before the first call and supply the same ID on every attempt. The SDK can resend a read or a keyed change once after an interrupted reply. It never resends an exec. Bounded exec accepts up to 1 MiB of input, returns up to 1 MiB of combined output, and runs for at most 30 seconds.

Use `errors.As(err, &apiErr)` with `var apiErr *heaven.APIError` for Heaven refusals. `Kind`, `Message`, `OperationID`, `Action`, `URL` and `RetryAfter` (seconds) carry the server's explanation. After a lost answer a change has kind `unknown`. Check its operation or the Computer before trying again. An unavailable read has kind `unavailable`. The key stays at the configured origin and the client refuses redirects.

In the module's directory, run `go test -race ./...` for the loopback tests and package build.
