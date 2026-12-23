package heaven_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

type sandboxCall = func(context.Context, heaven.Sandbox, *heaven.Client) error

// answering are the changes that answer with a sandbox. key is the caller's
// own, or empty.
func answering(key string) map[string]sandboxCall {
	change := heaven.SandboxChange{IdempotencyKey: key}
	later := heaven.SandboxChange{IdempotencyKey: key, Detached: true}
	return map[string]sandboxCall{
		"create": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
			_, err := c.CreateSandbox(ctx, heaven.SandboxOptions{IdempotencyKey: key})
			return err
		},
		"create detached": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
			_, err := c.CreateSandbox(ctx, heaven.SandboxOptions{IdempotencyKey: key, Detached: true})
			return err
		},
		"with": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
			return c.WithSandbox(ctx, heaven.SandboxOptions{IdempotencyKey: key}, func(heaven.Sandbox) error { return errors.New("called without a sandbox") })
		},
		"fork": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Fork(ctx, heaven.SandboxForkOptions{IdempotencyKey: key})
			return err
		},
		"fork detached": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Fork(ctx, heaven.SandboxForkOptions{IdempotencyKey: key, Detached: true})
			return err
		},
		"start": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Start(ctx, heaven.SandboxStartOptions{IdempotencyKey: key})
			return err
		},
		"stop": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Stop(ctx, change)
			return err
		},
		"pause detached": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Pause(ctx, later)
			return err
		},
		"delete": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Delete(ctx, change)
			return err
		},
		"cancel": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Cancel(ctx, key)
			return err
		},
		"update": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Update(ctx, heaven.SandboxTimers{IdempotencyKey: key})
			return err
		},
	}
}

// executing are the ways to start a command.
func executing(key string) map[string]sandboxCall {
	exec := func(opts heaven.SandboxExecOptions) sandboxCall {
		opts.IdempotencyKey = key
		return func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
			_, err := s.Exec(ctx, "make", opts)
			return err
		}
	}
	return map[string]sandboxCall{"exec": exec(heaven.SandboxExecOptions{}), "exec detached": exec(heaven.SandboxExecOptions{Detached: true}),
		"exec live": exec(heaven.SandboxExecOptions{Stdout: io.Discard}), "exec open": exec(heaven.SandboxExecOptions{Detached: true, StdinOpen: true})}
}

// nameless are answers that do not say what they are about, or what it does.
func nameless(kind string) []string {
	out := []string{`{}`}
	for _, id := range []string{`null`, `""`, `"a/b"`, `"` + strings.Repeat("a", 65) + `"`} {
		out = append(out, fmt.Sprintf(`{"%s":%s,"state":"running","run":"r"}`, kind, id))
	}
	return append(out, `{"state":"queued","run":"r"}`, fmt.Sprintf(`{"%s":"x"}`, kind), fmt.Sprintf(`{"%s":"x","state":null,"run":"r"}`, kind), fmt.Sprintf(`{"%s":"x","state":"","run":"r"}`, kind))
}

// A change was made by then, so its key must not be lost, and nothing else may
// be sent about a sandbox that nobody can name.
func TestChangeWithoutAnIdentity(t *testing.T) {
	for _, key := range []string{"k", ""} {
		for kind, calls := range map[string]map[string]sandboxCall{"sandbox": answering(key), "job": executing(key)} {
			for name, call := range calls {
				for _, body := range nameless(kind) {
					t.Run(name+"/"+key+"/"+body, func(t *testing.T) {
						withClock(t, func(t *testing.T) {
							f, e := refuse(t, func(ctx context.Context, s heaven.Sandbox, c *heaven.Client) error {
								ctx, cancel := context.WithTimeout(ctx, time.Minute)
								defer cancel()
								return call(ctx, s, c)
							}, reply{200, body})
							same(t, len(f.seen), 1)
							sent := f.seen[0].Key
							if sent == "" || key != "" && sent != key {
								t.Fatal("sent with key", sent)
							}
							job := ""
							if kind == "job" {
								job = sent
							}
							if strings.Contains(body, `"job":"x"`) {
								job = "x" // Heaven said it.
							}
							same(t, []any{e.Code, e.OutcomeUnknown(), e.IdempotencyKey, e.Job}, []any{"no_answer", true, sent, job})
						})
					})
				}
			}
		}
	}
}

// A command that was running when it was asked about.
func TestCommandLosesItsIdentity(t *testing.T) {
	ctx := context.Background()
	for _, body := range nameless("job") {
		for name, c := range map[string]struct {
			call    func(heaven.SandboxJob) (heaven.SandboxJob, error)
			changes bool
		}{
			"cancel": {func(j heaven.SandboxJob) (heaven.SandboxJob, error) {
				return j.Cancel(ctx, heaven.SandboxCancelOptions{})
			}, true},
			"cancel detached": {func(j heaven.SandboxJob) (heaven.SandboxJob, error) {
				return j.Cancel(ctx, heaven.SandboxCancelOptions{Detached: true})
			}, true},
			"wait": {func(j heaven.SandboxJob) (heaven.SandboxJob, error) { return j.Wait(ctx) }, false},
		} {
			f := script(t, sandbox("running", nil), job("running", nil), reply{200, body})
			started, err := running(t, f).Exec(ctx, "make", heaven.SandboxExecOptions{Detached: true})
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.call(started)
			if e := apiError(t, err); e.Code != "no_answer" || e.OutcomeUnknown() != c.changes || e.IdempotencyKey != f.seen[2].Key || e.Job != "j" || len(f.seen) != 3 {
				t.Error(name, body, err, lines(f.seen))
			}
		}
	}
}

func TestReadWithoutAnIdentity(t *testing.T) {
	for kind, calls := range map[string]map[string]sandboxCall{
		"sandbox": {
			"get": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
				_, err := c.GetSandbox(ctx, "s")
				return err
			},
			"run": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
				_, err := c.GetRun(ctx, "r")
				return err
			},
			"get or create": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
				_, created, err := c.GetOrCreateSandbox(ctx, "web", heaven.SandboxOptions{})
				same(t, created, false)
				return err
			},
		},
		"job": {
			"result": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
				_, err := s.Result(ctx, "j")
				return err
			},
			"logs": func(ctx context.Context, s heaven.Sandbox, _ *heaven.Client) error {
				_, err := s.Logs(ctx, "j", "")
				return err
			},
			"job": func(ctx context.Context, _ heaven.Sandbox, c *heaven.Client) error {
				_, err := c.GetJob(ctx, heaven.SandboxJobReference{Sandbox: "s", Job: "j"})
				return err
			},
		},
	} {
		for name, call := range calls {
			for _, body := range nameless(kind) {
				f, e := refuse(t, call, reply{200, body})
				if e.Code != "no_answer" || e.OutcomeUnknown() || e.IdempotencyKey != "" || kind == "job" && e.Job != "j" || name == "run" && e.Run != "r" || len(f.seen) != 1 {
					t.Error(name, body, e, lines(f.seen))
				}
			}
		}
	}
}

// Without the run there is nothing to wait for. The sandbox can start all the
// same, and it comes back with the error.
func TestNewSandboxWithoutARun(t *testing.T) {
	for how, call := range makes {
		for _, key := range []string{"k", ""} {
			for _, state := range []string{"queued", "starting", "stopping"} {
				for _, run := range []any{nil, "", "a/b"} {
					m := newMaking(t, sandbox(state, fields{"run": run}), sandbox("running", nil))
					box, err := call(context.Background(), m, key)
					e := apiError(t, err)
					if e.Code != "no_answer" || !e.OutcomeUnknown() || e.IdempotencyKey != m.seen[0].Key || !strings.Contains(e.Message, "sandbox s ") || box.ID != "s" || len(m.seen) != 1 {
						t.Error(how, state, run, box, err, lines(m.seen))
					}
				}
			}
		}
	}
}

// GetOrCreateSandbox waits for what it creates as well.
func TestGetOrCreateWithoutARun(t *testing.T) {
	for _, key := range []string{"k", ""} {
		for _, run := range []any{nil, "", "a/b"} {
			f := script(t, refusal(404, "not_found", nil), sandbox("queued", fields{"run": run}), sandbox("running", nil))
			box, _, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{IdempotencyKey: key})
			e := apiError(t, err)
			if e.Code != "no_answer" || !e.OutcomeUnknown() || e.IdempotencyKey != f.seen[1].Key || box.ID != "s" || len(f.seen) != 2 {
				t.Error(key, run, box, err, lines(f.seen))
			}
		}
	}
	// Nothing is waited for here.
	f := script(t, refusal(404, "not_found", nil), sandbox("queued", fields{"run": nil}))
	if box, created, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{Detached: true}); err != nil || !created || box.ID != "s" {
		t.Error(box, created, err)
	}
}

// A read that says nothing during the wait is no use seen, but no proof that
// there was none either. Only a sandbox that is surely new is deleted, by the
// ID that it was made with.
func TestWaitWithoutAnIdentity(t *testing.T) {
	for how, call := range makes {
		for key, sent := range map[string]int{"k": 1, "": 2} {
			for _, body := range nameless("sandbox") {
				withClock(t, func(t *testing.T) {
					m := newMaking(t, sandbox("queued", nil), sandbox("starting", nil), reply{200, body})
					ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
					defer cancel()
					box, err := call(ctx, m, key)
					if e := apiError(t, err); e.Code != "no_answer" || e.OutcomeUnknown() || e.Run != "r" || box.ID != "s" {
						t.Error(how, body, box, err)
					}
					if got := changes(m.seen); len(got) != sent || sent == 2 && got[1] != "DELETE /v2/sandboxes/s" {
						t.Error(how, key, body, got)
					}
				})
			}
		}
	}
}

// What else is missing, null or new does not matter.
func TestSmallAndNewAnswersAreTaken(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		body, state string
		detached    bool
	}{
		{`{"sandbox":"s","state":"running"}`, "running", false},
		{`{"sandbox":"s","state":"running","run":null,"labels":null,"created_at":"2026-01-01T00:00:00Z"}`, "running", false},
		{`{"sandbox":"s","state":"queued"}`, "queued", true},
		{`{"sandbox":"s","state":"hibernating","new":{"a":1}}`, "hibernating", true},
	} {
		f := script(t, reply{200, c.body}, reply{200, c.body}, reply{200, c.body})
		box, err := f.CreateSandbox(ctx, heaven.SandboxOptions{Detached: c.detached})
		if err != nil || box.ID != "s" || box.State != c.state || box.QueueExpiresAt != nil {
			t.Fatal(c.body, box, err)
		}
		if box, err = f.GetSandbox(ctx, "s"); err != nil || box.State != c.state {
			t.Fatal(c.body, box, err)
		}
		if box, err = box.Fork(ctx, heaven.SandboxForkOptions{Detached: c.detached}); err != nil || box.State != c.state {
			t.Fatal(c.body, box, err)
		}
	}
	for _, c := range []struct{ body, state string }{
		{`{"job":"j","state":"finished","exit_code":3,"stdout":"x"}`, "finished"},
		{`{"sandbox":null,"job":"j","state":"dreaming","new":1}`, "dreaming"},
		{`{"sandbox":"s","job":"j","state":"running"}`, "running"},
	} {
		f := script(t, sandbox("running", nil), reply{200, c.body}, job("finished", fields{"exit_code": 3}))
		got, err := running(t, f).Exec(ctx, "make", heaven.SandboxExecOptions{Detached: true})
		// The command can always be found again.
		if want := (heaven.SandboxJobReference{Sandbox: "s", Job: "j"}); err != nil || got.State != c.state || got.Reference("") != want {
			t.Fatal(c.body, got, err)
		}
		if done, err := got.Wait(ctx); c.state != "dreaming" && (err != nil || *done.ExitCode != 3) {
			t.Fatal(c.body, done, err)
		}
	}
}
