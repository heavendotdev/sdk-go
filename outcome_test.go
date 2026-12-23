package heaven_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// changesOf are changes with a key of the caller's own.
var changesOf = map[string]func(context.Context, heaven.Sandbox, *heaven.Client) error{
	"create": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
		_, err := c.CreateSandbox(ctx, heaven.SandboxOptions{IdempotencyKey: "k"})
		return err
	},
	"fork": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Fork(ctx, heaven.SandboxForkOptions{IdempotencyKey: "k"})
		return err
	},
	"stop": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Stop(ctx, heaven.SandboxChange{IdempotencyKey: "k"})
		return err
	},
	"delete": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Delete(ctx, heaven.SandboxChange{IdempotencyKey: "k"})
		return err
	},
	"exec": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Exec(ctx, "make", heaven.SandboxExecOptions{IdempotencyKey: "k"})
		return err
	},
	"snapshot": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Snapshot(ctx, "name", "k")
		return err
	},
	"write": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.WriteFile(ctx, "/work/a", []byte("a"), "k")
		return err
	},
	"fs write": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		return box.FS().Write(ctx, "/work/a", []byte("a"), heaven.SandboxWriteOptions{IdempotencyKey: "k"})
	},
	"remove": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		return box.FS().Remove(ctx, "a", "k")
	},
	"edit": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.FS().Edit(ctx, "a", heaven.SandboxEdit{OldText: "x", IdempotencyKey: "k"})
		return err
	},
}

// readsOf change nothing, also those that are sent with POST or a key.
var readsOf = map[string]func(context.Context, heaven.Sandbox, *heaven.Client) error{
	"status": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
		_, err := c.GetSandbox(ctx, "s")
		return err
	},
	"list": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
		_, err := c.ListSandboxes(ctx, heaven.SandboxListOptions{})
		return err
	},
	"result": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Result(ctx, "j")
		return err
	},
	"logs": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Logs(ctx, "j", "")
		return err
	},
	"read": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.ReadFile(ctx, "a")
		return err
	},
	"fs read": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.FS().Read(ctx, "a")
		return err
	},
	"jobs": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := all(box.Jobs().List(ctx))
		return err
	},
	"stat": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.FS().Stat(ctx, "a")
		return err
	},
	"exists": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.FS().Exists(ctx, "a")
		return err
	},
	"download": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Transfer(ctx, heaven.SandboxTransfer{ID: "t", Path: "a", Direction: "download", Step: "start"}, "", nil)
		return err
	},
	"pack": func(ctx context.Context, box heaven.Sandbox, _ *heaven.Client) error {
		_, err := box.Transfer(ctx, heaven.SandboxTransfer{ID: "t", Path: "a", Direction: "pack", Step: "start"}, "", nil)
		return err
	},
}

// refuse answers a call with replies, and with the last of them from then on.
func refuse(t *testing.T, call func(context.Context, heaven.Sandbox, *heaven.Client) error, replies ...reply) (*fake, *heaven.APIError) {
	t.Helper()
	known := false
	f := serve(t, func(seen) reply {
		if !known {
			return sandbox("stopped", nil)
		}
		next := replies[0]
		if len(replies) > 1 {
			replies = replies[1:]
		}
		return next
	})
	box := running(t, f)
	known, f.seen = true, nil
	e := apiError(t, call(context.Background(), box, f.Client))
	return f, &e
}

func unknown(t *testing.T, err error) bool {
	t.Helper()
	e := apiError(t, err)
	return e.OutcomeUnknown()
}

var (
	unavailable = refusal(503, "unavailable", fields{"retry_after_seconds": 2, "new": "kept"})
	tooMany     = refusal(429, "too_many_requests", fields{"retry_after_seconds": 1})
	noCredit    = refusal(402, "insufficient_credit", fields{"missing_micros": 5})
	lost        = reply{}
)

func TestOutcomeUnknown(t *testing.T) {
	for what, c := range map[string]struct {
		replies []reply
		code    string
		status  int
		tries   int
		unknown bool
	}{
		"unavailable to the end":        {[]reply{unavailable}, "unavailable", 503, 4, true},
		"unavailable without a wait":    {[]reply{refusal(503, "unavailable", nil)}, "unavailable", 503, 1, true},
		"lost to the end":               {[]reply{lost}, "no_answer", 0, 4, true},
		"lost, then too many requests":  {[]reply{lost, tooMany}, "too_many_requests", 429, 4, true},
		"lost, then refused":            {[]reply{lost, noCredit}, "insufficient_credit", 402, 2, true},
		"cut short, then refused":       {[]reply{{200, `{"sand`}, noCredit}, "insufficient_credit", 402, 2, true},
		"a proxy's page, then refused":  {[]reply{{502, "<html>"}, noCredit}, "insufficient_credit", 402, 2, true},
		"unavailable, then refused":     {[]reply{unavailable, tooMany, noCredit}, "insufficient_credit", 402, 3, true},
		"a code from a newer Heaven":    {[]reply{lost, refusal(418, "new", nil)}, "new", 418, 2, true},
		"refused":                       {[]reply{noCredit}, "insufficient_credit", 402, 1, false},
		"too many requests to the end":  {[]reply{tooMany}, "too_many_requests", 429, 4, false},
		"too many requests, then other": {[]reply{tooMany, noCredit}, "insufficient_credit", 402, 2, false},
	} {
		for name, call := range changesOf {
			t.Run(what+"/"+name, func(t *testing.T) {
				withClock(t, func(t *testing.T) {
					f, e := refuse(t, call, c.replies...)
					same(t, []any{e.Code, e.Status, e.OutcomeUnknown(), e.IdempotencyKey, len(f.seen)}, []any{c.code, c.status, c.unknown, "k", c.tries})
					job := ""
					if name == "exec" && c.unknown {
						job = "k"
					}
					same(t, e.Job, job)
					for _, r := range f.seen { // Every try is the same request.
						same(t, []string{r.line(), r.Key, r.Body}, []string{f.seen[0].line(), "k", f.seen[0].Body})
					}
					if raw := string(e.Raw()); (raw == "") != (c.code == "no_answer") || c.code == "unavailable" && c.tries > 1 && !strings.Contains(raw, `"new":"kept"`) {
						t.Error(raw)
					}
				})
			})
		}
		for name, call := range readsOf {
			t.Run(what+"/"+name, func(t *testing.T) {
				withClock(t, func(t *testing.T) {
					if (name == "read" || name == "fs read") && c.replies[0].status == 200 {
						t.Skip("any bytes are a file")
					}
					f, e := refuse(t, call, c.replies...)
					same(t, []any{e.Code, e.Status, e.OutcomeUnknown(), e.IdempotencyKey, len(f.seen)}, []any{c.code, c.status, false, "", c.tries})
				})
			})
		}
	}
}

// An answer that arrived but cannot be read is as good as lost.
func TestOutcomeUnknownAfterAnUnreadableAnswer(t *testing.T) {
	for name, answers := range map[string]string{"create": `{"sandbox":5}`, "exec": `{"job":"k","encoding":"base64","stdout":"%"}`, "remove": `{}`, "edit": `{"sandbox":"s"}`} {
		if _, e := refuse(t, changesOf[name], reply{200, answers}); e.Code != "no_answer" || !e.OutcomeUnknown() || e.IdempotencyKey != "k" || name == "exec" && e.Job != "k" {
			t.Error(name, e)
		}
	}
}

// What was never sent changed nothing, and success after a lost answer is one.
func TestOutcomeKnown(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	f := script(t, sandbox("stopped", nil))
	box := running(t, f)
	for _, name := range []string{"stop", "exec", "write"} {
		e := apiError(t, changesOf[name](ended, box, f.Client))
		if e.OutcomeUnknown() || e.IdempotencyKey != "k" || !errors.Is(&e, context.Canceled) || !strings.Contains(e.Message, "nothing was sent") {
			t.Error(name, e)
		}
	}
	_, err := box.Resume(context.Background(), heaven.SandboxStartOptions{DiscardMemory: true})
	same(t, unknown(t, err), false)
	same(t, len(f.seen), 1)

	withClock(t, func(t *testing.T) {
		f := script(t, sandbox("running", nil), lost, unavailable, job("finished", nil))
		if done, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{}); err != nil || done.ID != "j" {
			t.Fatal(done, err)
		}
	})
}

// The error is enough to go on: the same call with its key finds the command
// that the lost answer was about.
func TestOutcomeUnknownLeadsBackToTheCommand(t *testing.T) {
	withClock(t, func(t *testing.T) {
		jobs, down := map[string]int{}, true
		f := serve(t, func(r seen) reply {
			switch {
			case strings.HasSuffix(r.Path, "/exec"):
				if jobs[r.Key]++; down {
					return []reply{lost, tooMany}[min(jobs[r.Key]-1, 1)]
				}
				return job("running", fields{"job": r.Key})
			case strings.Contains(r.Path, "/jobs/"):
				return job("finished", fields{"job": r.Path[strings.LastIndex(r.Path, "/")+1:]})
			}
			return sandbox("running", nil)
		})
		box, opts := running(t, f), heaven.SandboxExecOptions{Detached: true}
		_, err := box.Exec(context.Background(), "make deploy", opts)
		failed := apiError(t, err)
		if failed.Code != "too_many_requests" || !failed.OutcomeUnknown() || failed.Job == "" || failed.Job != failed.IdempotencyKey {
			t.Fatal(failed)
		}
		down = false
		if found, err := f.GetJob(context.Background(), heaven.SandboxJobReference{Sandbox: box.ID, Job: failed.Job}); err != nil || found.ID != failed.Job {
			t.Fatal(found, err)
		}
		opts.IdempotencyKey = failed.IdempotencyKey
		again, err := box.Exec(context.Background(), "make deploy", opts)
		if err != nil || again.ID != failed.Job || len(jobs) != 1 {
			t.Fatal(again, err, jobs)
		}
	})
}

// The end of the caller's time hides neither the key nor the doubt. Without
// doubt it is still only the end of the time.
func TestOutcomeUnknownWhenTheTimeEnds(t *testing.T) {
	for _, name := range []string{"remove", "edit", "snapshot", "exec"} {
		withClock(t, func(t *testing.T) {
			for _, c := range []struct {
				replies []reply
				unknown bool
			}{
				{[]reply{hang}, true},
				{[]reply{lost, refusal(429, "too_many_requests", fields{"retry_after_seconds": 30})}, true},
				{[]reply{refusal(429, "too_many_requests", fields{"retry_after_seconds": 30})}, false},
			} {
				_, e := refuse(t, func(ctx context.Context, box heaven.Sandbox, client *heaven.Client) error {
					ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					err := changesOf[name](ctx, box, client)
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Error(name, err)
					}
					if name != "exec" && (err == context.DeadlineExceeded) == c.unknown {
						t.Error(name, c.unknown, err)
					}
					if err == context.DeadlineExceeded {
						return &heaven.APIError{IdempotencyKey: "k"}
					}
					return err
				}, c.replies...)
				same(t, []any{e.OutcomeUnknown(), e.IdempotencyKey}, []any{c.unknown, "k"})
			}
		})
	}
}

// The sandbox can fail to tell, and a repeat gets the same answer.
func TestOutcomeUnknownInTheSandbox(t *testing.T) {
	f, e := refuse(t, changesOf["remove"], refusal(409, "outcome_unknown", nil))
	if !e.OutcomeUnknown() || e.Code != "outcome_unknown" || e.Status != 409 || e.IdempotencyKey != "k" || len(f.seen) != 1 {
		t.Fatal(e, lines(f.seen))
	}
}

// Heaven can know that an earlier request with the same key was sent on, and
// says so with a refusal that is about this one.
func TestHeavenSaysThatTheOutcomeIsUnknown(t *testing.T) {
	refused := func(flag any) reply {
		return refusal(409, "wrong_state", fields{"state": "paused", "outcome_unknown": flag})
	}
	for name, call := range changesOf {
		f, e := refuse(t, call, refused(true))
		job := ""
		if name == "exec" {
			job = "k"
		}
		same(t, []any{name, e.Code, e.Status, e.State, e.IdempotencyKey, e.Job, e.OutcomeUnknown(), len(f.seen)}, []any{name, "wrong_state", 409, "paused", "k", job, true, 1})
		if !strings.Contains(string(e.Raw()), `"outcome_unknown":true`) {
			t.Error(name, string(e.Raw()))
		}
		// Anything else than true says nothing.
		for _, flag := range []any{false, nil, "true", 1, []any{true}, fields{"true": true}} {
			if _, e := refuse(t, call, refused(flag)); e.OutcomeUnknown() || e.Code != "wrong_state" || e.State != "paused" || e.Job != "" {
				t.Error(name, flag, e)
			}
		}
		for _, plain := range []reply{refusal(409, "wrong_state", nil), answer(409, fields{"error": fields{"code": "wrong_state", "message": "m"}, "outcome_unknown": true}, nil)} {
			if _, e := refuse(t, call, plain); e.OutcomeUnknown() || e.Code != "wrong_state" || e.Job != "" {
				t.Error(name, plain, e)
			}
		}
	}
	for name, call := range readsOf {
		if _, e := refuse(t, call, refused(true)); e.OutcomeUnknown() || e.Code != "wrong_state" {
			t.Error(name, e)
		}
	}
	// It holds for the tries after it, as a lost answer does.
	withClock(t, func(t *testing.T) {
		busy := refusal(429, "too_many_requests", fields{"retry_after_seconds": 1, "outcome_unknown": true})
		_, e := refuse(t, changesOf["exec"], busy, noCredit)
		same(t, []any{e.Code, e.OutcomeUnknown(), e.Job}, []any{"insufficient_credit", true, "k"})
	})
}

// Snapshot asks again while the save is copied. That is one change.
func TestOutcomeUnknownWhileASaveIsCopied(t *testing.T) {
	uploading := refusal(409, "snapshot_uploading", fields{"retry_after_seconds": 3})
	for _, first := range []reply{lost, tooMany} {
		withClock(t, func(t *testing.T) {
			// More than the tries of one request.
			f, e := refuse(t, changesOf["snapshot"], first, uploading, uploading, uploading, uploading, uploading, noCredit)
			same(t, []any{e.Code, e.OutcomeUnknown(), e.IdempotencyKey, len(f.seen)}, []any{"insufficient_credit", first == lost, "k", 7})
		})
	}
}

func TestOutcomeUnknownOfInput(t *testing.T) {
	withClock(t, func(t *testing.T) {
		down := false
		c := &reader{fault: func(int) (reply, bool) { return refusal(503, "unavailable", nil), down }}
		_, job := c.start(t, heaven.SandboxExecOptions{})
		down = true
		_, write := job.WriteStdin(context.Background(), []byte("abc"))
		_, status := job.StdinStatus(context.Background())
		closed := job.CloseStdin(context.Background()) // Refused here, as the write is in doubt.
		same(t, []bool{unknown(t, write), unknown(t, status), unknown(t, closed)}, []bool{true, false, false})
	})
}

// GetOrCreateSandbox says so in every case, and finds the sandbox next time.
func TestGetOrCreateWithAnUnknownOutcome(t *testing.T) {
	missing := refusal(404, "not_found", nil)
	for name, c := range map[string]struct {
		answers []reply
		unknown bool
	}{
		"unavailable":        {[]reply{missing, refusal(503, "unavailable", nil)}, true},
		"lost, then refused": {[]reply{missing, lost, noCredit}, true},
		"refused":            {[]reply{missing, noCredit}, false},
	} {
		withClock(t, func(t *testing.T) {
			f := script(t, append(c.answers, sandbox("running", nil))...)
			_, created, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{IdempotencyKey: "k"})
			if e := apiError(t, err); created || e.OutcomeUnknown() != c.unknown || strings.Contains(err.Error(), "not known whether") != c.unknown || e.IdempotencyKey != "k" {
				t.Error(name, err)
			}
			if box, created, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{}); err != nil || created || box.ID != "s" {
				t.Error(name, box, err)
			}
		})
	}
}
