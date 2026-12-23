package heaven_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// Run a command in a new sandbox and delete it. If the program is killed, the
// sandbox stops after 5 minutes and keeps its files.
func Example() {
	client, err := heaven.New(heaven.Config{}) // Uses hvn auth login or HEAVEN_API_KEY.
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
		fmt.Print(job.Stdout)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}

// Send a file of any size to a command while it runs.
func ExampleSandboxJob_StdinWriter() {
	send := func(ctx context.Context, box heaven.Sandbox, file io.Reader) (heaven.SandboxJob, error) {
		job, err := box.Exec(ctx, "sha256sum", heaven.SandboxExecOptions{Detached: true, StdinOpen: true, StdinTimeoutSeconds: 120})
		if err != nil {
			return job, err
		}
		in := job.StdinWriter(ctx)
		if _, err := io.Copy(in, file); err != nil {
			// Part of the input must not look like all of it.
			_, stopped := job.Cancel(context.WithoutCancel(ctx), heaven.SandboxCancelOptions{})
			return job, errors.Join(err, stopped)
		}
		if err := in.Close(); err != nil {
			return job, err
		}
		job, err = job.Wait(ctx)
		if err == nil && job.State != "finished" { // Cancelled, and its exit code can still be 0.
			err = fmt.Errorf("the command was %s: %s", job.State, job.Stderr)
		}
		return job, err
	}
	_ = send
}

// Go on with the input of a command after this program restarted.
func ExampleSandboxJob_WriteStdinAt() {
	goOn := func(ctx context.Context, job heaven.SandboxJob, file io.ReadSeeker) error {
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
		in := job.StdinWriter(ctx)
		if _, err := io.Copy(in, file); err != nil {
			return err
		}
		return in.Close()
	}
	_ = goOn
}

// Follow a command from another process, from the output that it stored last.
func ExampleClient_GetJob() {
	follow := func(ctx context.Context, client *heaven.Client, saved string) error {
		data, err := os.ReadFile(saved)
		if err != nil {
			return err
		}
		var ref heaven.SandboxJobReference
		if err := json.Unmarshal(data, &ref); err != nil {
			return err
		}
		job, err := client.GetJob(ctx, ref)
		if err != nil {
			return err
		}
		for chunk, err := range job.Stream(ctx, ref.After) {
			if err != nil {
				return err
			}
			if chunk.Truncated {
				fmt.Println("[some output is missing here]")
			}
			fmt.Print(chunk.Stdout, chunk.Stderr)
			data, _ := json.Marshal(job.Reference(chunk.Next))
			if err := os.WriteFile(saved, data, 0o600); err != nil {
				return err
			}
		}
		return nil
	}
	_ = follow
}

// Change one line of a file, but only if nobody changed the file meanwhile.
func ExampleSandboxFS_Edit() {
	edit := func(ctx context.Context, box heaven.Sandbox, digest string) (string, error) {
		return box.FS().Edit(ctx, "/work/app/config.yml", heaven.SandboxEdit{
			OldText: "debug: true\n", NewText: "debug: false\n", ExpectedSHA256: digest,
		})
	}
	_ = edit
}
