package heaven_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// found are the ways to come by a sandbox that somebody else started.
var found = map[string]func(context.Context, *fake) (heaven.Sandbox, error){
	"list": func(ctx context.Context, f *fake) (heaven.Sandbox, error) {
		boxes, err := f.ListSandboxes(ctx, heaven.SandboxListOptions{})
		if err != nil || len(boxes) != 1 {
			return heaven.Sandbox{}, errors.Join(err, errors.New("not one sandbox"))
		}
		return boxes[0], nil
	},
	"status":       func(ctx context.Context, f *fake) (heaven.Sandbox, error) { return f.GetSandbox(ctx, "s") },
	"status, name": func(ctx context.Context, f *fake) (heaven.Sandbox, error) { return f.GetSandbox(ctx, "web") },
	"get or create": func(ctx context.Context, f *fake) (heaven.Sandbox, error) {
		box, created, err := f.GetOrCreateSandbox(ctx, "web", heaven.SandboxOptions{})
		if created {
			err = errors.Join(err, errors.New("created"))
		}
		return box, err
	},
}

// queued has no run: its start has not reached a machine yet.
func queued() reply { return sandbox("queued", fields{"run": nil}) }

// waited finds a queued sandbox without a run and waits for it. The replies are
// to the reads of the wait, the last one again and again.
func waited(t *testing.T, how string, limit time.Duration, replies ...reply) (*fake, heaven.Sandbox, error) {
	t.Helper()
	looking := true
	f := serve(t, func(r seen) reply {
		if looking {
			if how == "list" {
				return reply{200, `{"sandboxes":[` + queued().body + `],"next_cursor":null}`}
			}
			return queued()
		}
		next := replies[0]
		if len(replies) > 1 {
			replies = replies[1:]
		}
		return next
	})
	box, err := found[how](context.Background(), f)
	if err != nil || box.ID != "s" || box.Run != "" {
		t.Fatal(how, box, err)
	}
	looking, f.seen = false, nil
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	box, err = box.Wait(ctx)
	return f, box, err
}

func TestWaitWithoutARunYet(t *testing.T) {
	const status, run = "GET /v2/sandboxes/s?wait_seconds=20", "GET /v2/runs/r?wait_seconds=20"
	for how := range found {
		for name, c := range map[string]struct {
			replies []reply
			state   string
			sent    []string
		}{
			"gets a run":           {[]reply{queued(), sandbox("starting", nil), sandbox("running", nil)}, "running", []string{status, status, run}},
			"has run by then":      {[]reply{sandbox("running", nil)}, "running", []string{status}},
			"never got one":        {[]reply{queued(), sandbox("failed", fields{"run": nil})}, "failed", []string{status, status}},
			"a state from later":   {[]reply{sandbox("hibernating", fields{"run": nil})}, "hibernating", []string{status}},
			"the run is not named": {[]reply{sandbox("starting", nil), sandbox("starting", fields{"run": nil}), sandbox("running", fields{"run": nil})}, "running", []string{status, run, run}},
			"another run is named": {[]reply{sandbox("starting", nil), sandbox("starting", fields{"run": "r2"}), sandbox("running", nil)}, "running", []string{status, run, run}},
		} {
			withClock(t, func(t *testing.T) {
				f, box, err := waited(t, how, time.Hour, c.replies...)
				if err != nil || box.ID != "s" || box.State != c.state || (box.Run == "r") != (c.state == "running") {
					t.Error(how, name, box, err)
				}
				same(t, lines(f.seen), c.sent)
			})
		}
	}
}

// The wait only reads, at the pace of any other, and ends with its context.
func TestWaitWithoutARunEnds(t *testing.T) {
	for how := range found {
		withClock(t, func(t *testing.T) {
			began := time.Now()
			f, box, err := waited(t, how, 10*time.Second, queued())
			if !errors.Is(err, context.DeadlineExceeded) || box.ID != "s" || box.State != "queued" || time.Since(began) != 10*time.Second {
				t.Error(how, box, err, time.Since(began))
			}
			if n := len(f.seen); n < 10 || n > 41 { // One each 250 ms.
				t.Error(how, n, "reads")
			}
			for _, line := range lines(f.seen) {
				if line != "GET /v2/sandboxes/s" && !strings.HasPrefix(line, "GET /v2/sandboxes/s?wait_seconds=") {
					t.Error(how, line)
				}
			}
		})
		for code, answer := range map[string]reply{
			"not_found":          refusal(404, "not_found", nil),
			"permission_missing": refusal(403, "permission_missing", fields{"permission": "status"}),
			"no_answer":          sandbox("running", fields{"sandbox": "s2"}), // It is no longer the same one.
		} {
			withClock(t, func(t *testing.T) {
				f, box, err := waited(t, how, time.Minute, queued(), answer)
				if e := apiError(t, err); e.Code != code || e.OutcomeUnknown() || e.Run != "" || box.ID != "s" || len(f.seen) != 2 || len(changes(f.seen)) != 0 {
					t.Error(how, code, box, err, lines(f.seen))
				}
			})
		}
	}
}
