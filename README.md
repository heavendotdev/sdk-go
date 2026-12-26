# Heaven Go SDK

Create Linux sandboxes and run commands in them from Go.

## Install

```sh
go get github.com/heavendotdev/sdk-go@latest
```

Use Go 1.26 or newer, in a module.

## Sign in

On your computer, the SDK uses the CLI's sign-in and the project you chose
with `hvn project use`. [Install the CLI](https://heaven.dev/docs/cli#install)
and sign in once:

```sh
hvn auth login
```

In an app, a CI job or on a server, set `HEAVEN_API_KEY` to a
[project key](https://heaven.dev/docs/keys#create). The first program needs the
permissions `create`, `status`, `exec`, `result` and `delete`.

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

It creates a sandbox, runs `uname -s` in it, prints `Linux` and deletes the
sandbox when the function returns, also when it fails. It costs less than a
cent. The context limits how long the program waits.

If the delete fails, you get an error and the sandbox can still be there. A
program that is killed deletes nothing. The end time limits what that costs:
Heaven stops the sandbox 5 minutes after it started. Its files stay, for free,
until you delete it.

## Read the result

```go
job, err := box.Exec(ctx, "npm test", heaven.SandboxExecOptions{
	Cwd:    "/work/app",
	Env:    map[string]string{"CI": "1"},
	Stdout: os.Stdout,
})
if err != nil {
	return err
}
if job.State != "finished" || *job.ExitCode != 0 {
	return fmt.Errorf("npm test: %s", job.Stderr)
}
```

`Exec` runs a line of bash as root and waits until it ends. A command that
fails still returns a result. It succeeded when its `State` is `finished` and
its exit code is 0.

To pass text that you didn't write, such as a file name, give each argument to
`ExecArgv`. Bash runs none of it:

```go
job, err := box.ExecArgv(ctx, []string{"grep", "-rnF", "--", text, "/work/app"}, heaven.SandboxExecOptions{})
```

## Come back to a command

```go
box, err := client.CreateSandbox(ctx, heaven.SandboxOptions{StopAfterSeconds: 3600})
if err != nil {
	return err
}
job, err := box.Exec(ctx, "npm test", heaven.SandboxExecOptions{Detached: true})
if err != nil {
	return err
}
fmt.Println(box.ID, job.ID)
```

With `Detached`, `Exec` returns once the command has started. The command and
its sandbox go on when your program ends. Another program finds them by their
IDs:

```go
box, err := client.GetSandbox(ctx, sandboxID)
if err != nil {
	return err
}
job, err := box.Jobs().Get(ctx, jobID)
if err == nil {
	job, err = job.Wait(ctx)
}
if err != nil {
	return err
}
fmt.Print(job.Stdout)
_, err = box.Delete(ctx, heaven.SandboxChange{})
```

`job.Cancel(ctx, heaven.SandboxCancelOptions{})` ends a command and everything
it started.

## Read and write files

```go
files := box.FS() // Check err after each call.
err := files.Write(ctx, "/work/app/config.json", config)
data, err := files.Read(ctx, "/work/app/config.json")
_, err = files.CopyFromLocal(ctx, "./app", "/work/app")
_, err = files.CopyToLocal(ctx, "/work/app/dist", "./dist")
```

A key needs the `files` permission. `Write` replaces the whole file, and its
folder must exist. The copies take a file or a whole folder of any size.

## Pause, stop and resume

```go
box, err = box.Pause(ctx, heaven.SandboxChange{}) // Keeps memory, programs and files. Check err after each call.
box, err = box.Resume(ctx, heaven.SandboxStartOptions{})
box, err = box.Stop(ctx, heaven.SandboxChange{}) // Keeps the files.
box, err = box.Start(ctx, heaven.SandboxStartOptions{})
_, err = box.Delete(ctx, heaven.SandboxChange{}) // Removes the files too.
```

Each call returns the sandbox in its new state. A paused or stopped sandbox
costs nothing. To pause it after an hour without use, call
`box.Update(ctx, heaven.SandboxTimers{IdleTimeoutSeconds: &hour})` with
`hour := 3600`.

## Open a preview

```go
web, err := box.Preview(ctx, 3000, heaven.PreviewOptions{})
```

`web.URL` opens the app on port 3000 in a browser, for people in the project. A
program opens `web.Origin` with a project key that has the `preview`
permission, in the header `Heaven-Api-Key`.

## Errors

```go
_, err := client.CreateSandbox(ctx, heaven.SandboxOptions{Name: "worker"})
var failed *heaven.APIError
if errors.As(err, &failed) && failed.Code == "insufficient_credit" {
	fmt.Println(failed.Message)
}
```

An error from Heaven is an `*APIError` with a `Code` to branch on and a
`Message` to show. The SDK sends a request again up to five times when Heaven
is busy or the connection is lost. A call that failed can still have made its
change. Then `failed.OutcomeUnknown()` is true, and the same call with
`failed.IdempotencyKey` in its options gets what became of the first one. See
[retries](https://heaven.dev/docs/reference/retries#retry).

The [SDK guide](https://heaven.dev/docs/sdks) has the rest.
