# Heaven Go SDK

Fast, reliable, and cheap sandboxes for coding agents.

Run code in a Linux VM from Go. Commands keep running when you
disconnect, and you can [save the sandbox](https://heaven.dev/docs/saves) for later.

[Quickstart](https://heaven.dev/docs/getting-started) | [Go guide](https://heaven.dev/docs/sdks#go) | [Prices](https://heaven.dev/docs/spending#prices)

## Installation

```sh
go get github.com/heavendotdev/sdk-go@latest
```

Use Go 1.26 or newer. Besides the standard library, the SDK uses only
`golang.org/x/text`, to copy folders between computers that compare names
differently. Copies write only inside the folder you name with `os.Root`,
which has what they need from Go 1.25. They compare names with
`golang.org/x/text` 0.42 or newer, the first release that normalizes every
name correctly, and it needs Go 1.26.

Version 0.11 uses a new API with new names. [Upgrade from 0.7](#upgrade-from-07)
lists them. Earlier versions keep working.

This release supports project sandboxes only. For legacy Computers and
pools, keep [version 0.7.0](https://github.com/heavendotdev/sdk-go/tree/v0.7.0)
and use `HEAVEN_DOMAIN=pools.heaven.dev` with a Computer key.
See [Moving from Heaven Computers](https://heaven.dev/docs/pools).

## Sign in

| Where your program runs | What to do |
| --- | --- |
| Your own computer | [Install the CLI](https://heaven.dev/docs/cli#install) and run `hvn auth login` once. The SDK uses the project you selected. After `hvn project use`, restart your program. |
| A server or CI | Set `HEAVEN_API_KEY` to a [project key](https://heaven.dev/docs/keys#permissions) with `create`, `status`, `exec`, `result` and `delete`, and `files` to copy files. |

A key takes precedence over your CLI sign-in. For another deployment, also
set `HEAVEN_DOMAIN`. `client.Project(ctx)` shows which project you use and
what you may do in it, and starts nothing.

## Run a command

Save this as `main.go` and run `go run .`:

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
	options := heaven.SandboxOptions{StopAfterSeconds: 300}
	err = client.WithSandbox(ctx, options, func(box heaven.Sandbox) error {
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

`WithSandbox` deletes its sandbox at the end, also when the sandbox does not
start in time, your function fails or `ctx` ends. If the delete fails, you get
an error and the sandbox can still be there. A program that is killed, or calls
`log.Fatal` in the function, deletes nothing. `StopAfterSeconds` limits what
that costs: Heaven stops the sandbox 5 minutes after it started, which ends the
charge. Its files stay, for free, until you delete it.

`Exec` waits until the command ends, for as long as `ctx` allows. A command
that exits with an error is a normal result, so check `ExitCode`. It is nil
while the command runs, and `Exec` returns an error if the command ends without
one. Ending `ctx` ends only the wait. The command keeps running.

```go
job, err := box.Exec(ctx, "go test ./...", heaven.SandboxExecOptions{
	Cwd:    "/work/app",
	Env:    map[string]string{"CI": "1"},
	Stdin:  []byte("input"),
	Stdout: os.Stdout, // As the command writes it.
	Stderr: os.Stderr,
})
```

`Cwd` is `/work` unless you set it. `Stdin` carries up to 1 MiB, and
[open input](#send-input-while-a-command-runs) as much as you like. `Stdout`
and `Stderr` get the output as it comes. If a write fails, `Exec` returns
its error and the command keeps running. The result has all the output
that Heaven kept, up to 8 MiB. `Truncated` says that some is missing.

`Exec` takes a line of bash. For values that you do not control, such as a
file name, use `ExecArgv`. The program gets every argument exactly as it is,
and none is read as bash:

```go
job, err := box.ExecArgv(ctx, []string{"grep", "-rn", "--", pattern, "/work/app"}, heaven.SandboxExecOptions{})
```

`job.Cancel(ctx, heaven.SandboxCancelOptions{})` ends the command and
everything it started, and waits until it has ended. What is left after
10 seconds is killed, or at once with `Force`.

A key needs `result` as well as `exec` to run a command. With it, `Exec`,
`Wait` and `Stream` also read the output that is longer than one answer.

`SandboxExecOptions` is another name for `SandboxChange`, so code that
passes a `SandboxChange` to `Exec` keeps working.

Share one client across goroutines.

### Limit how long a command runs

`ExecutionTimeoutSeconds`, from 1 to 86400, cancels the command if it still
runs that long after it started, also while nobody waits for it. The end of
`ctx` only ends your wait. You get the command back with its output and its exit
code, as after any other end. The exit code can be 0, so check `State` too:

```go
job, err := box.Exec(ctx, "make test", heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 600})
if err != nil {
	return err
}
if job.State != "finished" { // "cancelled", with Reason.Code "execution_timeout".
	return fmt.Errorf("make test did not finish: %s", job.State)
}
if *job.ExitCode != 0 {
	return fmt.Errorf("make test exited with %d: %s", *job.ExitCode, job.Stderr)
}
```

## Send input while a command runs

`Stdin` gives a command all of its input at once, up to 1 MiB. To send more, or
to answer a program while it runs, set `StdinOpen` with `Detached` instead. The
command starts at once, and you send its input as you have it, of any size.
`Exec` refuses `Stdin` and `StdinOpen` together, so write the first part with
`job.WriteStdin` too:

```go
job, err := box.Exec(ctx, "sha256sum", heaven.SandboxExecOptions{Detached: true, StdinOpen: true, StdinTimeoutSeconds: 120})
if err != nil {
	return err
}
in := job.StdinWriter(ctx) // An io.WriteCloser.
if _, err := io.Copy(in, file); err != nil {
	_, stopped := job.Cancel(context.WithoutCancel(ctx), heaven.SandboxCancelOptions{})
	return errors.Join(err, stopped)
}
if err := in.Close(); err != nil { // The command reads the end of its input.
	return err
}
job, err = job.Wait(ctx)
if err != nil {
	return err
}
if job.State != "finished" || *job.ExitCode != 0 {
	return fmt.Errorf("sha256sum is %s with exit code %d: %s", job.State, *job.ExitCode, job.Stderr)
}
```

For single messages, use `job.WriteStdin(ctx, data)` and
`job.CloseStdin(ctx)`. A write waits until the command has taken all of it,
so a slow command slows you down. The command gets no byte twice, also after
a lost connection.

If `WriteStdin` fails after `n` bytes, go on with `data[n:]`. Until then the SDK
refuses other bytes with `stdin_conflict`, and refuses to close the input,
because it would look complete when it is not. If you cannot go on, cancel the
command.

An error that is an `io.ErrClosedPipe` means that the command takes no more
input, as `head -n 1` does after a line. Heaven does not say then whether the
last bytes arrived.

`StdinTimeoutSeconds` cancels the command if your program is gone. Check
`State` as well as `ExitCode`: a cancelled command can still exit with 0.
While you have nothing to send, call `job.StdinStatus(ctx)` within that time.

If your program restarts, the command can already have some of its input.
`WriteStdin` and `CloseStdin` then fail with `stdin_offset` until you say
where you go on. That holds for a job from `GetJob` or `Result`, and for an
`Exec` with an `IdempotencyKey` of your own. Go on after what has arrived:

```go
at, err := job.StdinStatus(ctx)
if err != nil {
	return err
}
if _, err := file.Seek(at.Offset, io.SeekStart); err != nil {
	return err
}
if _, err := job.WriteStdinAt(ctx, nil, at.Offset); err != nil { // Only sets the place.
	return err
}
_, err = io.Copy(job.StdinWriter(ctx), file)
```

Or set the place to 0 and send exactly the same input again. What has arrived
is skipped, but not compared. Write from one process at a time.

If `StdinOpen` is not possible, nothing runs. A sandbox that has been running
since before this feature refuses it with `sandbox_outdated`: stop and start
it, or use `Stdin`. A pause does not help. An older Heaven answers `invalid_request` with the `Field`
`stdin_open`: use `Stdin`. That is another request, so if you set an
`IdempotencyKey`, choose a new one.

## What ends what

| | What it ends |
| --- | --- |
| The end of `ctx` | Only your wait. The command runs on. `CreateSandbox` and `Fork` also delete the new sandbox if it does not run yet, and `GetOrCreateSandbox` keeps it. |
| `ExecutionTimeoutSeconds` | The command and everything it started, that long after it started. |
| `StdinTimeoutSeconds` | The command, if its open input gets nothing for that long before its end. |
| `job.Cancel` | The command and everything it started. |
| `QueueTimeoutSeconds` | A start that still waits for room. |
| `StopAfterSeconds`, `IdleTimeoutSeconds` | The sandbox's run. Its files are kept. |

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

To use one sandbox again and again, find it by its name or make it:

```go
box, created, err := client.GetOrCreateSandbox(ctx, "web", heaven.SandboxOptions{Size: "small"})
```

One that exists comes back as it is, also when it is queued, paused or stopped
or has other options. Bring it up without losing anything:

```go
box, err = box.Wait(ctx) // If it is still starting.
if err != nil {
	return err
}
switch box.State {
case "paused":
	box, err = box.Resume(ctx, heaven.SandboxStartOptions{}) // With its memory.
case "stopped":
	box, err = box.Start(ctx, heaven.SandboxStartOptions{})
}
```

It takes only a name. The ID of a sandbox is refused, so that you never get
another one by mistake.

`GetOrCreateSandbox` never deletes a sandbox, because others can find it by its
name at once. If `ctx` ends before a new one runs, you get it with the error.
It can still start and cost money, so wait for it again or delete it.
`CreateSandbox` deletes it in that case, and fails with `name_taken` if a
sandbox or snapshot has the name.

An `IdempotencyKey` belongs to one create or fork. Use it again only to repeat
that call after its answer was lost, with the same options and once the first
call has ended. You get the same sandbox, in whatever state it is by then. Once
its first run has begun, no failure of `CreateSandbox` or `Fork` deletes it.
Never use one key in two callers at the same time: if the wait of one ends
before the sandbox starts, it deletes the sandbox that the other waits for.

`Start`, `Resume` and `Fork` take `IdleTimeoutSeconds` as well. A copy keeps
the original's unless you set it. A copy has no labels unless you give it
some: `Labels` on `Fork` are all of them. With `CopyLabels`, it gets the
original's, and `Labels` changes those. An empty value leaves one out:

```go
copied, err = box.Fork(ctx, heaven.SandboxForkOptions{CopyLabels: true, Labels: map[string]string{"role": "copy", "owner": ""}})
```

Heaven copies them as it accepts the fork, so a repeat with the same
`IdempotencyKey` finds the same copy with the same labels. `CopyLabels`
needs the `status` permission.

A start can wait in the queue when there is no room. Set
`QueueTimeoutSeconds`, from 1 to 86400, on `CreateSandbox`, `Start`,
`Resume` or `Fork` to end it if it still waits after that long. It then
fails with `Reason.Code` `queue_expired` and costs nothing, and a saved
sandbox keeps its save. Ending `ctx` is different: it only ends your wait,
except that `CreateSandbox` and `Fork` delete the new sandbox.

`box.State` is `queued`, `starting`, `running`, `pausing`, `stopping`,
`deleting`, `paused`, `stopped`, `deleted` or `failed`. When it is not what
you asked for, `box.Reason` has a `Code` and a `Message`. `box.Cost` has the
price and the cost so far. Storage is free.

A running sandbox can also have a reason. `restarted_inside` means that it
restarted from the inside during this run, for example with `reboot`, at
`box.RestartedAt`. Its programs ended and its files are kept. The run and
its charge go on, and the next start or resume begins without it.
`not_responding` means that the sandbox does not respond, and
`node_not_responding` that the node it runs on does not answer. Heaven then
waits for the node to confirm how long it ran and charges that time. None of them
changes the state, or what the SDK waits for.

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
it. For a sandbox, save `box.Run`:

```go
box, err := client.CreateSandbox(ctx, heaven.SandboxOptions{Detached: true})
// Later:
box, err = client.GetRun(ctx, run)
box, err = box.Wait(ctx)
```

For a command, save a reference. It is JSON that every Heaven SDK reads,
`{"sandbox":"…","job":"…","after":"…"}`, and holds no key. `after` is how far
you have read, so save it once you have dealt with a chunk. Write a new file
and rename it, so that it is whole even if your program is killed meanwhile:

```go
job, err := box.Exec(ctx, "go test ./...", heaven.SandboxExecOptions{Detached: true})
if err != nil {
	return err
}
for chunk, err := range job.Stream(ctx, "") { // Each chunk has only what is new.
	if err != nil {
		return err
	}
	if chunk.Truncated {
		fmt.Println("[some output is missing here]")
	}
	fmt.Print(chunk.Stdout, chunk.Stderr)
	ref, _ := json.Marshal(job.Reference(chunk.Next))
	if err := os.WriteFile("job.json.new", ref, 0o600); err != nil {
		return err
	}
	if err := os.Rename("job.json.new", "job.json"); err != nil {
		return err
	}
}
```

`Truncated` says that Heaven no longer has some of the output, or has less
than you have read. Such a chunk can be empty. Write chunks on as bytes: a
character can be split between two of them, also between two processes.

Ending the loop leaves the command running. Go on from any other process:

```go
var ref heaven.SandboxJobReference
if err := json.Unmarshal(saved, &ref); err != nil {
	return err
}
job, err := client.GetJob(ctx, ref) // Never runs it again.
if err != nil {
	return err
}
for chunk, err := range job.Stream(ctx, ref.After) {
	// As above.
}
job, err = job.Wait(ctx) // For its exit code.
```

If you know the sandbox, `box.Jobs()` does the same. `Get` remembers how far you
have read, so an empty place in `Stream` goes on from there. `Wait` still has all
of the output:

```go
job, err := box.Jobs().Get(ctx, ref.Job, heaven.SandboxJobGetOptions{After: ref.After})
if err != nil {
	return err
}
for chunk, err := range job.Stream(ctx, "") {
	// As above.
}
```

If you lost the ID, list the commands of the sandbox, newest first. It works for
a stopped or paused sandbox too, and a key needs the `logs` permission:

```go
for job, err := range box.Jobs().List(ctx) {
	if err != nil {
		return err
	}
	fmt.Println(job.ID, job.SubmittedAt, job.Expired)
}
```

A submission can appear in the list even if the sandbox was too busy to run it.
The list does not say what was run. `Expired` means that Heaven no longer keeps
the result, so `Get` fails with `not_found`.

[example/reconnect](example/reconnect/main.go) is a whole program that you can
stop and start again at any point. It saves an idempotency key before it sends
anything, so it never makes a second sandbox or command for one run. For a command with open input, see
[how to go on with it](#send-input-while-a-command-runs).

With `Detached` it is up to you to delete the sandbox:

```go
box, err := client.GetSandbox(ctx, ref.Sandbox)
if err != nil {
	return err
}
_, err = box.Delete(ctx, heaven.SandboxChange{})
```

Find sandboxes with `client.GetSandbox(ctx, "web")` or
`client.ListSandboxes(ctx, heaven.SandboxListOptions{States: []string{"running"}})`.

## Errors and retries

When Heaven is busy or restarting, when a proxy answers with its own error
page, or when the connection is lost, the SDK sends the request again up to
three times. It waits a little longer each time, and at least as long as
Heaven asks for. No repeat is done twice: changes carry an idempotency key, and
a cancel, a copy and command input go by their own IDs and offsets instead. Set
`Config.MaxRetries` to change the number, or to a negative
number to never send a request again.

Once Heaven has accepted a change, a wait for it, a stream and a copy go
on for up to 5 minutes while Heaven does not answer, and never past `ctx`.
A new sandbox is kept through such a gap. If its wait fails anyway, the
SDK deletes it and returns it with the error, or says by its ID that it
could not.

An `*APIError` has a `Code` to branch on and a `Message` to show:

```go
var refused *heaven.APIError
if errors.As(err, &refused) && refused.Code == "insufficient_credit" {
	fmt.Println(refused.Message, refused.MissingMicros)
}
```

`RetryAfterSeconds` is above zero when the same request can work later, and
`IdempotencyKey` is the key that the change was sent with. Heaven can add
codes and fields: `Raw()` has the whole refusal as it came.

`OutcomeUnknown()` is true if the change may have been made although it failed:
the answer to one of its tries was lost, Heaven was unavailable, or it says that
it sent on an earlier request with this key. `Code` can then be a refusal of a
later try, such as `too_many_requests` or `wrong_state`. Make the same call
again with the same options and the `IdempotencyKey` of the error, now or after
a restart. It is never made twice, and you get its result:

```go
opts := heaven.SandboxExecOptions{Detached: true}
job, err := box.Exec(ctx, "make deploy", opts)
var failed *heaven.APIError
if errors.As(err, &failed) && failed.OutcomeUnknown() {
	opts.IdempotencyKey = failed.IdempotencyKey // failed.Job is the command's ID, if it runs.
	job, err = box.Exec(ctx, "make deploy", opts)
}
```

The code `outcome_unknown` is the exception. There the sandbox did not confirm a
change of `box.FS()`, and the same key only gets this answer again. A write of
more than 1 MiB has no key at all. Look at the path, and make the change again
only if it is not there.

| Code | What it means |
| --- | --- |
| `insufficient_credit` | The workspace needs more credit. `MissingMicros` says how much, in millionths of a US dollar. |
| `permission_missing` | The key lacks `Permission`. |
| `wrong_state` | The sandbox is in `State`, which rules this out. |
| `not_found` | The project has nothing with that name or ID. |
| `name_taken` | Another sandbox or snapshot has this name. `GetOrCreateSandbox` returns the sandbox instead. |
| `sandbox_outdated` | The sandbox has been running since before this feature. Stop and start it. Nothing was done. |
| `stdin_closed` | The command takes no more input, and the last bytes may be missing. It is also an `io.ErrClosedPipe`. |
| `stdin_offset` | The command has input that you did not write with this job. Say where yours goes on with `WriteStdinAt`. |
| `stdin_conflict` | A write failed and may have arrived in part, so write the same bytes first. Or someone else writes to the command as well. |
| `no_answer` | No usable answer came back. If `OutcomeUnknown()` is true, a change may have been made. Send it again with the same `IdempotencyKey` to find out. |
| `sandbox_failed` | The sandbox ended in another state than you asked for. It is returned with the error. |
| `job_failed` | The command has no exit code, for example because the sandbox stopped. |
| `cleanup_failed` | A new sandbox did not start and could not be deleted. Delete it yourself. |
| `file_refused` | A copy or a change to a file could not be made as it was asked. `Message` says why. |
| `path_not_found` | `box.FS()` found nothing at this path, or the folder for a new one is missing. |
| `outcome_unknown` | The sandbox did not confirm a change of `box.FS()`, so it may have been made. Look at the path first. The same key only gets this answer again, and a new one can make the change twice. |

See [all codes](https://heaven.dev/docs/reference/retries). When `ctx` ends a
wait, you get the context error and the sandbox or command as it was last
seen. Call `Wait` on it with a new context to go on waiting.

## Copy files and folders

`Upload` and `Download` copy a file or a whole folder of any size, with its
links, permissions and times:

```go
sent, err := box.Upload(ctx, "./project", "/work/project")
got, err := box.Download(ctx, "/work/project/test-results", "./test-results")
```

A relative path in the sandbox starts in `/work`. Files of the same name are
replaced and others stay. Nothing changes until all of it has arrived and
has been checked, so a copy that `ctx` ends or that is refused changes
nothing. A link is copied as a link and never followed. Whatever the sandbox sends, `Download` writes
nothing outside the path you name. The result lists what no copy can carry
(`Skipped`) and files that a program wrote to meanwhile (`Changed`).

`box.FS().CopyFromLocal` and `box.FS().CopyToLocal` are the same calls next to
those for single files.

## Work with files

`box.FS()` works with files and folders by their path. A project key needs the
`files` permission. `Read` and `Write` carry the bytes of a file of any size:

```go
files := box.FS()
err := files.Write(ctx, "/work/app/config.yml", []byte("debug: true\n"))
data, err := files.Read(ctx, "/work/app/config.yml")
sent, err := files.CopyFromLocal(ctx, "./model.bin", "/work/app/model.bin")
got, err := files.CopyToLocal(ctx, "/work/app/report.pdf", "./report.pdf")

err = files.Mkdir(ctx, "/work/app/logs", heaven.SandboxMkdirOptions{Parents: true})
err = files.Rename(ctx, "/work/app/old.txt", "/work/app/new.txt", "")
sum, err := files.Edit(ctx, "/work/app/config.yml", heaven.SandboxEdit{OldText: "debug: true", NewText: "debug: false"})
err = files.Remove(ctx, "/work/app/new.txt", "")

for entry, err := range files.Search(ctx, "/work/app", "config") {
	if err != nil {
		return err
	}
	fmt.Println(entry.Path, entry.Kind, entry.Size)
}
```

- A relative path starts in `/work`, also the new path of `Rename`. The entries
  you get have absolute paths.
- `Read` has the whole file in memory. For a very large one, use `CopyToLocal`.
  A file that a program writes to meanwhile can be partly old and partly new.
- `Write` replaces a file that is there, and never a folder. The folder that it
  goes in must be there. The new file has the mode 0600, also if the old one had
  another. `CopyFromLocal` makes missing folders and keeps the mode.
- With more than 1 MiB, `Write` copies the file in several requests. It then
  takes no `IdempotencyKey`, and refuses a path with a link, because it would
  change the file that the link leads to. A smaller write replaces the link.
- `Mkdir` and `Rename` replace nothing. They fail with `path_exists` if
  something is already there. With `Parents`, a folder that is there is fine.
- `List` reads one folder. `Search` finds everything below a folder whose path
  from there contains your text, so a folder that matches brings all that is
  in it. The text is no pattern, and upper and lower case count. Both read page
  by page as your loop goes on.
- `Stat` reads one entry, and fails with `path_not_found` if there is none.
  `Exists` only says whether there is one. The code `not_found` is about the
  sandbox, or comes from a Heaven without these calls.
- `Edit` needs `OldText` to be in the file exactly once, or it changes
  nothing. With `ExpectedSHA256` it also refuses a file that has changed. It
  returns the digest of the new content for the next edit.
- An edit takes up to 1 MiB of old and new text together, in a file of up to
  1 MiB before and after. A new file takes the old one's place, so another
  hard link to it keeps the old content.
- `Remove` takes a file, a link or an empty folder.

The last argument of `Rename` and `Remove` is an idempotency key, or `""` to
have the SDK make one. `Write` takes one in `heaven.SandboxWriteOptions`.

A sandbox that was started before Heaven had this feature answers
`sandbox_outdated`. Stop and start it. A pause does not help.

## More

- `box.ReadFile` and `box.WriteFile` carry up to 1 MiB in one request.
  `box.Transfer` sends one step of a copy yourself.
- `box.Snapshot(ctx, "base", "")` names the disk of a stopped or paused
  sandbox, including any credentials on it. `SandboxOptions{Snapshot: "base"}`
  starts from it.
- `box.Logs(ctx, job.ID, job.Next)` reads only what a command printed since
  `job`, in one request.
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
| `box.Checkpoint` | Not needed. The save is ready once the stop or pause returns |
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
