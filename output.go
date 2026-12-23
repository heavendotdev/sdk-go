package heaven

import (
	"cmp"
	"context"
	"errors"
	"io"
	"iter"
	"strconv"
	"strings"
	"time"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// The least time between two reads of output that is still being written.
const outputEvery = 100 * time.Millisecond

// behind reports whether an answer with size bytes does not lead past after:
// reading on from its next would repeat output or never end.
func behind(after, next string, size int64) bool {
	at, err1 := strconv.ParseInt("0"+after, 10, 64)
	to, err2 := strconv.ParseInt("0"+next, 10, 64)
	if err1 != nil || err2 != nil {
		return next == after && size > 0
	}
	return to < at || to == at && size > 0
}

// follow reads a command's output after one point until it has ended and
// nothing is left, and passes each answer to each. A lost answer is asked
// for again from the same place. Where output is missing, one chunk says so
// with Truncated, also if it is empty.
func (j SandboxJob) follow(ctx context.Context, after string, each func(SandboxJob) error) error {
	told, toldAt := false, "" // The last loss was told, and where it was.
	// What is left to read is only known for a read from the start.
	var seen int64
	known := after == ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		began := time.Now()
		chunk, err := j.box().logs(ctx, j.ID, after, hold(ctx), true)
		if err != nil {
			return waitError(ctx, err)
		}
		chunk.stdin, chunk.after = j.stdin, j.after
		size := int64(len(chunk.Stdout) + len(chunk.Stderr))
		if behind(after, chunk.Next, size) {
			// Heaven has less than the caller has read, or sends it again. Stay
			// where the caller is, and say that something is wrong.
			chunk.Stdout, chunk.Stderr, chunk.Next, chunk.Truncated = "", "", after, true
			size = 0
		}
		if chunk.Truncated {
			if size == 0 && told && toldAt == chunk.Next {
				chunk.Truncated = false
			}
			told, toldAt = true, chunk.Next
		}
		if err := each(chunk); err != nil {
			return err
		}
		seen += size
		ended := !contract.JobWaiting(chunk.State)
		// After a loss there can be more.
		skipped := chunk.Truncated && chunk.Next != after
		if ended && (size == 0 && !skipped || known && seen == chunk.StdoutBytes+chunk.StderrBytes) {
			return nil
		}
		after = chunk.Next
		// Output often comes in many small pieces. An answer without any was
		// not held.
		gap := pollEvery
		switch {
		case ended || size > 64<<10:
			gap = 0
		case size > 0:
			gap = outputEvery
		}
		if d := gap - time.Since(began); d > 0 {
			if err := sleep(ctx, d); err != nil {
				return err
			}
		}
	}
}

// collect reads all output to the end of the command, and writes it to
// stdout and stderr as it comes.
func (j SandboxJob) collect(ctx context.Context, stdout, stderr io.Writer) (SandboxJob, error) {
	var out, errs strings.Builder
	last, truncated := j, false
	err := j.follow(ctx, "", func(chunk SandboxJob) error {
		last, truncated = chunk, truncated || chunk.Truncated
		out.WriteString(chunk.Stdout)
		errs.WriteString(chunk.Stderr)
		for _, w := range []struct {
			to   io.Writer
			text string
		}{{stdout, chunk.Stdout}, {stderr, chunk.Stderr}} {
			if w.to != nil && w.text != "" {
				if _, err := io.WriteString(w.to, w.text); err != nil {
					return err
				}
			}
		}
		return nil
	})
	last.Stdout, last.Stderr, last.Truncated = out.String(), errs.String(), truncated
	return last, err
}

// whole reads all output of an ended command. One answer has up to 1 MiB of
// it. While its sandbox runs, the logs have up to 8 MiB.
func (j SandboxJob) whole(ctx context.Context) SandboxJob {
	all, err := j.collect(ctx, nil, nil)
	if err != nil || len(all.Stdout)+len(all.Stderr) <= len(j.Stdout)+len(j.Stderr) {
		return j // The result is known, and says that some output is missing.
	}
	// The logs only add output. How the command ended is what the result says.
	all.State, all.Reason, all.ExitCode = j.State, j.Reason, j.ExitCode
	return all
}

// Stream follows the output as the command writes it, until it ends. Each
// chunk holds only what is new. after is where to begin: the Next of an earlier
// read, or empty for the start, or for the After that Jobs().Get was given:
//
//	job, err := box.Exec(ctx, "make", heaven.SandboxExecOptions{Detached: true})
//	for chunk, err := range job.Stream(ctx, "") {
//		if err != nil {
//			return err
//		}
//		if chunk.Truncated {
//			fmt.Println("[some output is missing here]")
//		}
//		fmt.Print(chunk.Stdout, chunk.Stderr)
//	}
//
// A chunk with Truncated says that output before or in it is missing, or that
// after is past all that Heaven has. It can be empty otherwise. Chunks hold
// bytes as the command wrote them, and a character can be split between two:
// write them on as they are, or join them before you read them as text.
//
// After a lost connection it goes on where it was, and it never repeats what
// came before after. An error ends the stream, with the Next of the last
// read. Ending the loop or ctx leaves the command running.
func (j SandboxJob) Stream(ctx context.Context, after string) iter.Seq2[SandboxJob, error] {
	after = cmp.Or(after, j.after)
	return func(yield func(SandboxJob, error) bool) {
		stopped := errors.New("stopped")
		last := SandboxJob{ID: j.ID, Sandbox: j.Sandbox, State: j.State, Next: after, client: j.client, stdin: j.stdin, after: j.after}
		err := j.follow(ctx, after, func(chunk SandboxJob) error {
			last.State, last.Next = chunk.State, chunk.Next
			if len(chunk.Stdout)+len(chunk.Stderr) == 0 && !chunk.Truncated || yield(chunk, nil) {
				return nil
			}
			return stopped
		})
		if err != nil && err != stopped {
			yield(last, err)
		}
	}
}

// SandboxCancelOptions holds the options of a job's Cancel. Force kills the
// command at once instead of after 10 seconds. Detached returns as soon as
// Heaven has asked the command to end.
type SandboxCancelOptions struct {
	Force    bool
	Detached bool
}

// Cancel ends the command and everything it started, and waits until it has
// ended. What is left after 10 seconds is killed. A command that had already
// ended keeps its result. Sending it again is safe.
func (j SandboxJob) Cancel(ctx context.Context, opts SandboxCancelOptions) (SandboxJob, error) {
	seconds := 0
	if !opts.Detached {
		seconds = hold(ctx)
	}
	req := request(contract.CancelJobRequest(j.Sandbox, j.ID, contract.CancelJobFields{Force: chosen(opts.Force), WaitSeconds: chosen(seconds)})).change("")
	req.hold = seconds
	sent := time.Now()
	job, err := j.client.job(ctx, req, j.Sandbox)
	var api *APIError
	if errors.As(err, &api) {
		api.Job = j.ID
	}
	job.stdin, job.after = j.stdin, j.after
	if err != nil || opts.Detached {
		return job, err
	}
	return job.poll(ctx, sent)
}
