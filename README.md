# Heaven Go SDK

Fast, reliable, and cheap sandboxes for coding agents.

Run code in a Linux VM from Go. Commands keep running when you
disconnect, and you can [save the sandbox](https://heaven.dev/docs/saves) for later.

[Quickstart](https://heaven.dev/docs/getting-started) | [Go guide](https://heaven.dev/docs/sdks#go) | [Prices](https://heaven.dev/docs/spending#prices)

## Installation

```sh
go get github.com/heavendotdev/sdk-go@latest
```

Use Go 1.22 or newer. The SDK uses only the standard library.

Version 0.11 uses a new API with new names. [Upgrade from 0.7](#upgrade-from-07)
lists them. Earlier versions keep working.

This release supports project sandboxes only. For legacy Computers and
pools, keep [version 0.7.0](https://github.com/heavendotdev/sdk-go/tree/v0.7.0)
and use `HEAVEN_DOMAIN=pools.heaven.dev` with a Computer key.
See [Moving from Heaven Computers](https://heaven.dev/docs/pools).

## Run a command

On your own computer, [install the CLI](https://heaven.dev/docs/cli#install)
and run `hvn auth login` once. The SDK uses the project you selected.
After `hvn project use`, restart your program.

For apps and CI, set `HEAVEN_API_KEY` to a [project key](https://heaven.dev/docs/keys#permissions)
with `create`, `status`, `exec`, `result` and `delete`. A key takes precedence
over your CLI sign-in. For another deployment, also set `HEAVEN_DOMAIN`.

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
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	err = client.WithSandbox(ctx, heaven.SandboxOptions{}, func(box heaven.Sandbox) error {
		job, err := box.Exec(ctx, "uname -s", heaven.SandboxChange{})
		if err != nil {
			return err
		}
		if *job.ExitCode != 0 {
			return fmt.Errorf("uname exited with %d: %s", *job.ExitCode, job.Stderr)
		}
		fmt.Print(job.Stdout)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
```

`WithSandbox` always deletes its sandbox, also when the sandbox does not
start in time, your function fails or `ctx` ends.

`Exec` waits until the command ends, for as long as `ctx` allows. A command
that exits with an error is a normal result, so check `ExitCode`. Ending
`ctx` ends only the wait. The command keeps running.

Share one client across goroutines.

## Keep a sandbox

`CreateSandbox` waits until the sandbox runs, for as long as `ctx` allows.
If it does not start by then, `CreateSandbox` deletes it, so nothing can
start later and cost money unnoticed.

```go
box, err := client.CreateSandbox(ctx, heaven.SandboxOptions{Name: "web", Labels: map[string]string{"team": "web"}})
if err != nil { return err }
box, err = box.Pause(ctx, heaven.SandboxChange{}) // Keeps memory, programs and files.
if err != nil { return err }
box, err = box.Resume(ctx, heaven.SandboxStartOptions{})
if err != nil { return err }
box, err = box.Stop(ctx, heaven.SandboxChange{}) // Keeps the files.
if err != nil { return err }
copied, err := box.Fork(ctx, heaven.SandboxForkOptions{Name: "web-copy"})
```

`box.State` is `queued`, `starting`, `running`, `pausing`, `stopping`,
`deleting`, `paused`, `stopped`, `deleted` or `failed`. When it is not what
you asked for, `box.Reason` has a `Code` and a `Message`. `box.Cost` has the
price and the cost so far. Storage is free.

A nested sandbox can only stop, because its memory cannot be saved.

A sandbox runs until you stop or pause it. You can have it pause when nothing
uses it, or set an end time. Both can change at any time:

```go
hour := 3600
box, err = box.Update(ctx, heaven.SandboxTimers{IdleTimeoutSeconds: &hour}) // Pause it after an hour without use. 0 is never.
```

`StopAfterSeconds` counts from when it started to run. 0 removes the end time.

A paused sandbox can also start from its files alone. Its programs are lost:
`box.Start(ctx, heaven.SandboxStartOptions{DiscardMemory: true})`.

## Go on after a restart

Set `Detached` to get the sandbox or command as soon as Heaven has accepted
it. Save its ID, and read it again later:

```go
box, err := client.CreateSandbox(ctx, heaven.SandboxOptions{Detached: true})
// Later, with box.Run:
box, err = client.GetRun(ctx, run)
box, err = box.Wait(ctx)

job, err := box.Exec(ctx, "go test ./...", heaven.SandboxChange{Detached: true})
// Later, with job.ID:
job, err = box.Result(ctx, id)
job, err = job.Wait(ctx)
```

With `Detached` it is up to you to delete the sandbox.

Find sandboxes with `client.GetSandbox(ctx, "web")` or
`client.ListSandboxes(ctx, heaven.SandboxListOptions{States: []string{"running"}})`.

## Errors and retries

When Heaven is busy or restarting, or when the connection is lost, the SDK
sends the request again up to three times. It waits a little longer each
time, and at least as long as Heaven asks for. Every change carries an
idempotency key, so it is never done twice. Set `Config.MaxRetries` to
change the number.

An `*APIError` has a `Code` to branch on and a `Message` to show.

| Code | What it means |
| --- | --- |
| `insufficient_credit` | The workspace needs more credit. `MissingMicros` says how much, in millionths of a US dollar. |
| `permission_missing` | The key lacks `Permission`. |
| `wrong_state` | The sandbox is in `State`, which rules this out. |
| `no_answer` | No usable answer came back. A change may have been made. Send it again with the same `IdempotencyKey` to find out. |
| `sandbox_failed` | The sandbox ended in another state than you asked for. It is returned with the error. |
| `job_failed` | The command has no exit code, for example because the sandbox stopped. |
| `cleanup_failed` | A new sandbox did not start and could not be deleted. Delete it yourself. |

See [all codes](https://heaven.dev/docs/reference/retries). When `ctx` ends a
wait, you get the context error and the sandbox or command as it was last
seen. Call `Wait` on it with a new context to go on waiting.

## More

- `box.ReadFile` and `box.WriteFile` carry up to 1 MiB. `box.Transfer` sends
  [larger files](https://heaven.dev/docs/files#resumable) in steps.
- `box.Snapshot(ctx, "base", "")` names the disk of a stopped or paused
  sandbox, including any credentials on it. `SandboxOptions{Snapshot: "base"}`
  starts from it.
- `box.Logs(ctx, job.ID, job.Next)` reads only what a command printed since
  `job`. To follow a command, call it with each new `Next` until `State` is no
  longer `running` and there is no more output.
- `box.Preview(ctx, 3000, heaven.PreviewOptions{})` gets a private web address for a port.
  `URL` is for a browser. A program opens `Origin` with a project key that has the
  `preview` permission in the header `Heaven-Api-Key`.
- `StopAfterSeconds` sets an end time, and `IdleTimeoutSeconds` changes
  [when an unused sandbox pauses](https://heaven.dev/docs/sandboxes#idle).
- `Outbound: "off"` or `Outbound: "domains:github.com"` limits
  [what the sandbox can reach](https://heaven.dev/docs/sandboxes#outbound).
- `BudgetMicros` caps [what one sandbox may cost](https://heaven.dev/docs/spending#sandbox-cap).

## Upgrade from 0.7

| 0.7 | 0.11 |
| --- | --- |
| `Seconds` | `StopAfterSeconds` |
| `IdleSeconds`, `OnIdle` | `IdleTimeoutSeconds` |
| `RequestID`, `NewRequestID` | `IdempotencyKey`, `NewIdempotencyKey` |
| `SandboxTicket` | `GetRun` |
| `ListSandboxes(ctx)` | `ListSandboxes(ctx, heaven.SandboxListOptions{})` |
| `Suspend`, `Destroy` | `Pause`, `Delete` |
| `Start` and `Resume` with `SandboxOptions` | `SandboxStartOptions` |
| `box.Phase`, `Outcome`, `Persistence`, `Pending` | `box.State` |
| `box.Reason` as a string | `box.Reason.Message` and `box.Reason.Code` |
| `box.Ticket`, `box.Deadline`, `box.Usage` | `box.Run`, `box.StopAt`, `box.Cost` |
| `box.Checkpoint` | `box.Protected` |
| `job.Job`, `job.Output`, `job.Text()` | `job.ID`, `job.Stdout` and `job.Stderr` |
| `job.Pending` | `job.State == "running"` |
| `Logs(ctx, job, offset)` and `SandboxLogs` | `Logs(ctx, job, after)` and `SandboxJob`, with the `Next` of an earlier read |
| `APIError.Kind`, `RetryAfter`, `OperationID` | `Code`, `RetryAfterSeconds`, `Run` or `Job` |
| `PreviewOptions.ExpiresIn` | `ExpiresInSeconds` |
| `wallet.Available` and other amounts | `wallet.AvailableMicros` |
| `Storage(ctx, save)` | `Storage(ctx)` |
| `Quote`, `Extend` | Removed. Storage is free and never expires. |

Times are `time.Time`. `CreateSandbox` deletes a sandbox that does not start
in time.
