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
	id, err := heaven.NewRequestID()
	if err != nil {
		return err
	}
	size := os.Getenv("HEAVEN_TEST_MEMORY_SIZE")
	opts := heaven.SandboxOptions{Size: size, RequestID: "smoke-" + id, Seconds: 60, Detached: true}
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
	retry, err := c.CreateSandbox(ctx, opts)
	if err != nil {
		return err
	}
	if retry.ID != accepted.ID || retry.Ticket != accepted.Ticket {
		return errors.New("create retry changed target")
	}
	ticket, err := c.SandboxTicket(ctx, accepted.Ticket)
	if err != nil {
		return err
	}
	box, err := ticket.Wait(ctx)
	if err != nil {
		return err
	}
	if box.ID != accepted.ID || box.Phase != "running" {
		return errors.New("ticket did not reach running")
	}
	found, err := c.GetSandbox(ctx, box.ID)
	if err != nil {
		return err
	}
	if found.ID != box.ID {
		return errors.New("reconnect changed sandbox")
	}
	list, err := c.ListSandboxes(ctx)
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
	snapshot, err := box.Result(ctx, job.Job)
	if err != nil {
		return err
	}
	result, err := snapshot.Wait(ctx)
	if err != nil {
		return err
	}
	if *result.ExitCode != 0 || result.Text() != "smoke" {
		return errors.New("command failed")
	}
	logs, err := box.Logs(ctx, job.Job, 0)
	if err != nil {
		return err
	}
	if !bytes.Equal(result.Output, logs.Output) || logs.Next != 5 {
		return errors.New("logs differed from result")
	}
	// Stop keeps files on the default size. The wait fails unless files were saved.
	stopped, err := box.Stop(ctx, heaven.SandboxChange{})
	if err != nil {
		return err
	}
	started, err := stopped.Start(ctx, heaven.SandboxOptions{Size: size, Seconds: 60})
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
	if size != "" {
		saved, err := started.Suspend(ctx, heaven.SandboxChange{})
		if err != nil {
			return err
		}
		if _, err = saved.Resume(ctx, heaven.SandboxOptions{Size: size, Seconds: 60}); err != nil {
			return err
		}
	}
	_, err = c.SandboxWallet(ctx)
	return err
}
