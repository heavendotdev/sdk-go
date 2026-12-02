// Run with HEAVEN_API_KEY set and the name of a pool you can use.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

func run(ctx context.Context, c *heaven.Client, pool string) (err error) {
	created, err := c.CreateComputer(ctx, heaven.CreateOptions{Pool: pool})
	if err != nil {
		return err
	}
	// Use the ID of the Computer this call created, including for cleanup.
	id := created.Operation.ComputerID
	if id == "" {
		return errors.New("create did not return a Computer ID")
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		deletion, cleanupErr := c.DeleteComputers(cleanup, []string{id}, "")
		if cleanupErr == nil {
			switch {
			case len(deletion.Results) != 1:
				cleanupErr = errors.New("delete returned no result for the Computer")
			case deletion.Results[0].Error != nil:
				cleanupErr = deletion.Results[0].Error
			}
		}
		err = errors.Join(err, cleanupErr)
	}()
	op, err := c.WaitOperation(ctx, created.Operation.ID, 2*time.Minute)
	if err != nil {
		return err
	}
	if op.State != "complete" {
		return fmt.Errorf("create operation %s is %s: %s", op.ID, op.State, op.Message)
	}
	run, err := c.Exec(ctx, id, "uname -sr", nil)
	if err != nil {
		return err
	}
	fmt.Printf("%s", run.Output)
	if run.ExitCode != 0 {
		return fmt.Errorf("uname exited %d", run.ExitCode)
	}
	return nil
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: go run ./example POOL")
	}
	c, err := heaven.New(heaven.Config{})
	if err == nil {
		err = run(context.Background(), c, os.Args[1])
	}
	if err != nil {
		log.Fatal(err)
	}
}
