// Run only against an ephemeral project with test credit.
package main

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"slices"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

func main() {
	origin := os.Getenv("HEAVEN_TEST_ORIGIN")
	if origin == "" {
		log.Fatal("set HEAVEN_TEST_ORIGIN")
	}
	client, err := heaven.New(heaven.Config{BaseURL: origin})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err = smoke(ctx, client); err != nil {
		log.Fatal(err)
	}
}

func smoke(ctx context.Context, c *heaven.Client) (err error) {
	project, err := c.Project(ctx)
	if err != nil {
		return err
	}
	if project.Selected == "" || project.Selected != project.Project.ID {
		return errors.New("wrong project selected")
	}
	id, err := heaven.NewIdempotencyKey()
	if err != nil {
		return err
	}
	memory := os.Getenv("HEAVEN_TEST_MEMORY_SIZE")
	labels := map[string]string{"test": "smoke"}
	opts := heaven.SandboxOptions{Size: memory, IdempotencyKey: "smoke-" + id, StopAfterSeconds: 60, Labels: labels}
	accepted, err := c.CreateSandbox(ctx, opts)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, endErr := accepted.Delete(cleanup, heaven.SandboxChange{})
		err = errors.Join(err, endErr)
	}()
	opts.Detached = true
	retry, err := c.CreateSandbox(ctx, opts)
	if err != nil {
		return err
	}
	if retry.ID != accepted.ID || retry.Run != accepted.Run {
		return errors.New("create retry changed target")
	}
	if _, err = retry.Wait(ctx); err != nil {
		return err
	}
	box, err := c.GetRun(ctx, accepted.Run)
	if err != nil {
		return err
	}
	if box.ID != accepted.ID || box.State != "running" {
		return errors.New("the run did not reach running")
	}
	found, err := c.GetSandbox(ctx, box.Name)
	if err != nil {
		return err
	}
	if found.ID != box.ID {
		return errors.New("the name led to another sandbox")
	}
	list, err := c.ListSandboxes(ctx, heaven.SandboxListOptions{States: []string{"running"}, Labels: labels})
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(list, func(s heaven.Sandbox) bool { return s.ID == box.ID }) {
		return errors.New("missing sandbox")
	}
	// /var/tmp, unlike /tmp, survives a stop.
	const path = "/var/tmp/heaven-sdk-smoke"
	payload := []byte{0, 255, 65}
	n, err := box.WriteFile(ctx, path, payload, "")
	if err != nil {
		return err
	}
	if n != int64(len(payload)) {
		return errors.New("short upload")
	}
	read, err := box.ReadFile(ctx, path)
	if err != nil {
		return err
	}
	if !bytes.Equal(read, payload) {
		return errors.New("file differed after download")
	}
	job, err := box.Exec(ctx, "printf smoke", heaven.SandboxChange{Detached: true})
	if err != nil {
		return err
	}
	job, err = box.Result(ctx, job.ID)
	if err != nil {
		return err
	}
	result, err := job.Wait(ctx)
	if err != nil {
		return err
	}
	if *result.ExitCode != 0 || result.Stdout != "smoke" {
		return errors.New("command failed")
	}
	logs, err := box.Logs(ctx, job.ID, result.Next)
	if err != nil {
		return err
	}
	if logs.Stdout != "" {
		return errors.New("logs repeated what was read")
	}
	// Every size keeps its files. A second stop changes nothing.
	for range 2 {
		if _, err = box.Stop(ctx, heaven.SandboxChange{}); err != nil {
			return err
		}
	}
	started, err := box.Start(ctx, heaven.SandboxStartOptions{StopAfterSeconds: 60})
	if err != nil {
		return err
	}
	kept, err := started.ReadFile(ctx, path)
	if err != nil {
		return err
	}
	if !bytes.Equal(kept, payload) {
		return errors.New("file differed after stop and start")
	}
	if memory != "" {
		idle, end, none := 600, 3600, 0
		timed, err := started.Update(ctx, heaven.SandboxTimers{IdleTimeoutSeconds: &idle, StopAfterSeconds: &end})
		if err != nil {
			return err
		}
		if timed.IdleTimeoutSeconds == nil || *timed.IdleTimeoutSeconds != 600 || timed.StopAt == nil {
			return errors.New("update did not set the times")
		}
		if timed, err = started.Update(ctx, heaven.SandboxTimers{StopAfterSeconds: &none}); err != nil {
			return err
		}
		if timed.IdleTimeoutSeconds == nil || *timed.IdleTimeoutSeconds != 600 || timed.StopAt != nil {
			return errors.New("update changed the wrong time")
		}
		saved, err := started.Pause(ctx, heaven.SandboxChange{})
		if err != nil {
			return err
		}
		if _, err = saved.Resume(ctx, heaven.SandboxStartOptions{StopAfterSeconds: 60}); err != nil {
			return err
		}
	}
	_, err = c.SandboxWallet(ctx)
	return err
}
