// Start a command, stop this program with Ctrl-C, and run it again: it goes
// on where it was. Each run has a sandbox of its own, which stops by itself
// after ten minutes and is deleted at the end. Run hvn auth login once or set
// HEAVEN_API_KEY.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"os/signal"
	"path/filepath"

	heaven "github.com/heavendotdev/sdk-go"
)

const command = "for i in $(seq 60); do echo $i; sleep 1; done"

// saved is a file in the current folder that says how far the run is. It is
// there from before the first request until all is done. An error leaves it, so
// that the next start of this program goes on with the same run.
const saved = "heaven-job.json"

type progress struct {
	// Key is new for each run. Heaven knows the sandbox and the command by it:
	// a request that is sent again finds them, and makes nothing twice.
	Key string `json:"key"`
	heaven.SandboxJobReference
	Ended bool `json:"ended"` // Only the sandbox is left to delete.
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	client, err := heaven.New(heaven.Config{})
	if err != nil {
		log.Fatal(err)
	}
	err = run(ctx, client)
	if ctx.Err() != nil {
		log.Fatal("What was started goes on for up to ten minutes. Run this program again to follow it.")
	}
	if err != nil {
		log.Fatal(err, "\nRun this program again to go on. To give up, delete the sandbox named in ", saved, " and then that file.")
	}
}

func run(ctx context.Context, client *heaven.Client) error {
	p, err := load()
	if err != nil {
		return err
	}
	if !p.Ended {
		if err := follow(ctx, client, &p); err != nil {
			return err
		}
		p.Ended = true
		if err := p.save(); err != nil {
			return err
		}
	}
	// This run made the sandbox, so nobody else uses it.
	box, err := client.GetSandbox(ctx, p.Sandbox)
	if err != nil {
		return err
	}
	if _, err := box.Delete(ctx, heaven.SandboxChange{}); err != nil {
		return err
	}
	return os.Remove(saved)
}

// follow prints what the command writes, until it has ended.
func follow(ctx context.Context, client *heaven.Client, p *progress) error {
	job, err := start(ctx, client, p)
	if err != nil {
		return err
	}
	for chunk, err := range job.Stream(ctx, p.After) {
		if err != nil {
			return err
		}
		if chunk.Truncated {
			fmt.Println("[some output is missing here]")
		}
		fmt.Print(chunk.Stdout, chunk.Stderr)
		// If the program is killed before this is saved, the next start prints
		// the chunk again. It never leaves one out.
		p.After = chunk.Next
		if err := p.save(); err != nil {
			return err
		}
	}
	done, err := job.Wait(ctx)
	var failed *heaven.APIError
	if err != nil && !(errors.As(err, &failed) && failed.Code == "job_failed") {
		return err
	}
	if done.ExitCode == nil { // For example because the sandbox stopped.
		fmt.Println("The command is", done.State, "and has no exit code.")
		return nil
	}
	fmt.Println("The command is", done.State, "with exit code", *done.ExitCode)
	return nil
}

// start finds the sandbox and the command of this run, or makes them.
func start(ctx context.Context, client *heaven.Client, p *progress) (heaven.SandboxJob, error) {
	if p.Sandbox == "" {
		box, err := client.CreateSandbox(ctx, heaven.SandboxOptions{Size: "small", StopAfterSeconds: 600, IdempotencyKey: p.Key + "-sandbox", Detached: true})
		if err != nil {
			return heaven.SandboxJob{}, err
		}
		p.Sandbox = box.ID
		if err := p.save(); err != nil {
			return heaven.SandboxJob{}, err
		}
	}
	box, err := client.GetSandbox(ctx, p.Sandbox)
	if err == nil {
		box, err = box.Wait(ctx)
	}
	if err == nil && box.State == "paused" { // The command goes on once it is resumed.
		box, err = box.Resume(ctx, heaven.SandboxStartOptions{StopAfterSeconds: 600})
	}
	if err != nil {
		return heaven.SandboxJob{}, err
	}
	if p.Job != "" {
		return client.GetJob(ctx, p.SandboxJobReference)
	}
	job, err := box.Exec(ctx, command, heaven.SandboxExecOptions{IdempotencyKey: p.Key + "-command", Detached: true})
	if err != nil {
		return job, err
	}
	p.Job = job.ID
	return job, p.save()
}

// load reads the run that is under way, or begins a new one. Its key is saved
// before anything is sent with it.
func load() (p progress, err error) {
	data, err := os.ReadFile(saved)
	if errors.Is(err, fs.ErrNotExist) {
		if p.Key, err = heaven.NewIdempotencyKey(); err != nil {
			return p, err
		}
		return p, p.save()
	}
	if err != nil {
		return p, err
	}
	if err := json.Unmarshal(data, &p); err != nil || p.Key == "" {
		return p, errors.Join(errors.New(saved+" is not a run of this program"), err)
	}
	return p, nil
}

// save replaces the file as a whole, so that it is never cut short.
func (p progress) save() error {
	data, err := json.Marshal(p)
	if err != nil {
		return err
	}
	next, err := os.CreateTemp(filepath.Dir(saved), saved+".*")
	if err != nil {
		return err
	}
	defer os.Remove(next.Name()) // After an error. Otherwise it has the other name by then.
	_, err = next.Write(data)
	if err := errors.Join(err, next.Sync(), next.Close()); err != nil {
		return err
	}
	return os.Rename(next.Name(), saved)
}
