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
