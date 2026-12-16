// Run hvn auth login once or set HEAVEN_API_KEY.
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
