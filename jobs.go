package heaven

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// SandboxJobs finds the commands of a sandbox again. Exec starts one.
type SandboxJobs struct{ box Sandbox }

// Jobs is the sandbox's commands.
func (s Sandbox) Jobs() SandboxJobs { return SandboxJobs{s} }

// SandboxJobSummary is a command in a list. The list does not say what was
// run, nor how it went: read that with Get.
type SandboxJobSummary struct {
	ID          string    `json:"job"`
	SubmittedAt time.Time `json:"submitted_at"` // When Heaven received the command.
	// Expired means that Heaven no longer keeps the result, so Get fails with
	// "not_found".
	Expired bool `json:"expired"`
}

// SandboxJobListOptions holds the options of List.
type SandboxJobListOptions struct {
	// PageSize is how many commands one request asks for, from 1 to 200. Zero
	// leaves it to Heaven. List reads all of them in any case.
	PageSize int
}

// SandboxJobGetOptions holds the options of Get.
type SandboxJobGetOptions struct {
	// After is the Next of the last output that you have dealt with. Stream
	// goes on there when it is not told another place.
	After string
}

// List reads the commands of this sandbox, newest first, also when it is
// stopped or paused. A project key needs the logs permission.
//
//	for job, err := range box.Jobs().List(ctx) {
//		if err != nil {
//			return err
//		}
//		fmt.Println(job.ID, job.SubmittedAt)
//	}
//
// It asks for the next page when the loop gets there. An error ends it.
func (j SandboxJobs) List(ctx context.Context, opts ...SandboxJobListOptions) iter.Seq2[SandboxJobSummary, error] {
	opt, err := only(opts)
	if err == nil && (opt.PageSize < 0 || opt.PageSize > contract.MaxPage) {
		err = fmt.Errorf("heaven: PageSize is %d, and a page has 1 to %d commands. Nothing was sent", opt.PageSize, contract.MaxPage)
	}
	return paged(func(cursor string) ([]SandboxJobSummary, string, error) {
		if err != nil {
			return nil, "", err
		}
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		page, err := whole[contract.JobPage](ctx, j.box.client, request(contract.JobsRequest(j.box.ID, contract.JobsFields{Cursor: cursor, Limit: chosen(opt.PageSize)})))
		jobs := make([]SandboxJobSummary, len(page.Jobs))
		for i, v := range page.Jobs {
			jobs[i] = SandboxJobSummary{ID: v.Job, SubmittedAt: v.SubmittedAt, Expired: v.Expired}
		}
		return jobs, value(page.NextCursor), waitError(ctx, err)
	})
}

// Get finds a command by its ID, to stream it, wait for it or cancel it. It
// never runs it again. With After, Stream(ctx, "") goes on from there:
//
//	job, err := box.Jobs().Get(ctx, id, heaven.SandboxJobGetOptions{After: saved})
//	for chunk, err := range job.Stream(ctx, "") {
//		…
//	}
//
// Wait has all of the output whatever After says.
func (j SandboxJobs) Get(ctx context.Context, job string, opts ...SandboxJobGetOptions) (SandboxJob, error) {
	opt, err := only(opts)
	if err != nil {
		return SandboxJob{}, err
	}
	found, err := j.box.client.GetJob(ctx, SandboxJobReference{Sandbox: j.box.ID, Job: job, After: opt.After})
	found.after = opt.After
	return found, err
}

// paged reads page after page until one has no cursor for the next. A page
// with few entries or none can have more after it.
func paged[T any](read func(cursor string) (items []T, next string, err error)) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		asked := map[string]bool{}
		for cursor := ""; ; {
			items, next, err := read(cursor)
			if asked[cursor] = true; err == nil && next != "" && asked[next] {
				err = call{}.noAnswer("Heaven's list leads back to a page that was already read.", 0, nil)
			}
			if err != nil {
				var none T
				yield(none, err)
				return
			}
			for _, item := range items {
				if !yield(item, nil) {
					return
				}
			}
			if next == "" {
				return
			}
			cursor = next
		}
	}
}

// only is the value of an optional last argument, or its zero value.
func only[T any](opts []T) (opt T, err error) {
	if len(opts) > 1 {
		return opt, errors.New("heaven: set all options in one value. Nothing was sent")
	}
	if len(opts) == 1 {
		opt = opts[0]
	}
	return opt, nil
}
