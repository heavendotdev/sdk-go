package heaven_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

func TestJobsListReadsEveryPage(t *testing.T) {
	ctx := context.Background()
	page := func(next any, ids ...string) reply {
		jobs := []any{}
		for _, id := range ids {
			jobs = append(jobs, fields{"job": id, "submitted_at": "2026-12-22T10:00:00.5Z", "expired": id == "old"})
		}
		return answer(200, fields{"sandbox": "s", "jobs": jobs, "next_cursor": next}, nil)
	}
	f := script(t, sandbox("stopped", nil), page("c1", "a"), page("c2"), page("c3"), page(nil, "b", "old"))
	got, err := all(running(t, f).Jobs().List(ctx))
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 22, 10, 0, 0, 5e8, time.UTC)
	same(t, got, []heaven.SandboxJobSummary{{ID: "a", SubmittedAt: at}, {ID: "b", SubmittedAt: at}, {ID: "old", SubmittedAt: at, Expired: true}})
	const list = "GET /v2/sandboxes/s/jobs"
	same(t, lines(f.seen[1:]), []string{list, list + "?cursor=c1", list + "?cursor=c2", list + "?cursor=c3"})

	// Leaving the loop asks for no more.
	f = script(t, sandbox("running", nil), page("c1", "a", "b"))
	for range running(t, f).Jobs().List(ctx, heaven.SandboxJobListOptions{PageSize: 2}) {
		break
	}
	same(t, lines(f.seen[1:]), []string{list + "?limit=2"})

	// What cannot be read ends the list, and never looks like its end.
	for name, c := range map[string]struct {
		replies []reply
		code    string
		read    int
	}{
		"refused":           {[]reply{page("c1", "a"), refusal(403, "permission_missing", fields{"permission": "logs"})}, "permission_missing", 1},
		"leads to itself":   {[]reply{page("c1", "a"), page("c1", "a")}, "no_answer", 1},
		"leads in a circle": {[]reply{page("c1"), page("c2"), page("c1", "a")}, "no_answer", 0},
		"no cursor":         {[]reply{{200, `{"sandbox":"s","jobs":[]}`}}, "no_answer", 0},
		"no jobs":           {[]reply{{200, `{"sandbox":"s","jobs":null,"next_cursor":null}`}}, "no_answer", 0},
		"no time":           {[]reply{{200, `{"sandbox":"s","jobs":[{"job":"a","expired":false}],"next_cursor":null}`}}, "no_answer", 0},
	} {
		f := script(t, append([]reply{sandbox("running", nil)}, c.replies...)...)
		got, err := all(running(t, f).Jobs().List(ctx))
		if e := apiError(t, err); e.Code != c.code || len(got) != c.read || len(f.seen) != len(c.replies)+1 {
			t.Error(name, got, err, lines(f.seen))
		}
	}
	f = script(t, sandbox("running", nil))
	box := running(t, f)
	for _, n := range []int{-1, 201} {
		if _, err := all(box.Jobs().List(ctx, heaven.SandboxJobListOptions{PageSize: n})); err == nil {
			t.Error("asked for", n)
		}
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := all(box.Jobs().List(ended)); err != context.Canceled {
		t.Error(err)
	}
	same(t, len(f.seen), 1)
}

// The newer cursor counts where there is one, and a page without entries is
// not the end.
func TestFSFollowsBothCursors(t *testing.T) {
	entry := `{"path":"/work/a","kind":"file","size":0}`
	page := func(more string) reply { return reply{200, `{"sandbox":"s","entries":[` + entry + `]` + more + `}`} }
	empty := func(more string) reply { return reply{200, `{"sandbox":"s","entries":[]` + more + `}`} }
	for name, c := range map[string]struct {
		replies []reply
		read    int
	}{
		"both":      {[]reply{page(`,"next":"c1","next_cursor":"c1"`), empty(`,"next":"c2","next_cursor":"c2"`), page(`,"next_cursor":null`)}, 2},
		"new only":  {[]reply{empty(`,"next_cursor":"c1"`), empty(`,"next_cursor":"c2"`), page(`,"next_cursor":null`)}, 1},
		"old only":  {[]reply{page(`,"next":"c1"`), empty(`,"next":"c2"`), page("")}, 2},
		"null, old": {[]reply{page(`,"next":"c1","next_cursor":null`), empty(`,"next":"c2","next_cursor":null`), page(`,"next_cursor":null`)}, 2},
	} {
		f := script(t, append([]reply{sandbox("running", nil)}, c.replies...)...)
		got, err := all(running(t, f).FS().List(context.Background(), "/work"))
		if err != nil || len(got) != c.read || len(f.seen) != 4 {
			t.Error(name, got, err, len(f.seen))
			continue
		}
		sameJSON(t, f.seen[2].Body, `{"op":"list","path":"/work","limit":200,"cursor":"c1"}`)
		sameJSON(t, f.seen[3].Body, `{"op":"list","path":"/work","limit":200,"cursor":"c2"}`)
	}
	// A list of sandboxes that leads to itself ends too.
	f := script(t, reply{200, `{"sandboxes":[],"next_cursor":"c"}`}, reply{200, `{"sandboxes":[],"next_cursor":"c"}`})
	_, err := f.ListSandboxes(context.Background(), heaven.SandboxListOptions{})
	same(t, []any{apiError(t, err).Code, len(f.seen)}, []any{"no_answer", 2})
}

func TestJobsGetGoesOnWhereYouWere(t *testing.T) {
	withClock(t, func(t *testing.T) {
		ctx := context.Background()
		f := logs(t, fields{"stdout": "a", "stderr": ""}, fields{"stdout": "b", "stderr": ""}, fields{"stdout": "c", "stderr": ""},
			fields{"stdout": "", "stderr": "", "exit_code": 0})
		prior, reads := f.answer, 0
		f.answer = func(r seen) reply {
			if r.Path == "/v2/sandboxes/s/jobs/j" {
				if reads++; reads%2 == 1 {
					return job("running", nil)
				}
				return job("finished", fields{"stdout": "a", "truncated": true, "stdout_bytes": 3})
			}
			return prior(r)
		}
		jobs := running(t, f).Jobs()
		read := func(j heaven.SandboxJob, after string) (out string) {
			t.Helper()
			for chunk, err := range j.Stream(ctx, after) {
				if err != nil {
					t.Fatal(err)
				}
				out += chunk.Stdout
			}
			return out
		}
		found, err := jobs.Get(ctx, "j", heaven.SandboxJobGetOptions{After: "1"})
		if err != nil || found.ID != "j" || found.Sandbox != "s" || found.State != "running" {
			t.Fatal(found, err)
		}
		same(t, []string{read(found, ""), read(found, "2")}, []string{"bc", "c"})
		// Wait has all of the output, and the job is the same one after it.
		done, err := found.Wait(ctx)
		if err != nil || done.Stdout != "abc" || *done.ExitCode != 0 {
			t.Fatal(done, err)
		}
		same(t, read(done, ""), "bc")

		found, err = jobs.Get(ctx, "j")
		if err != nil {
			t.Fatal(err)
		}
		same(t, read(found, ""), "abc")
		same(t, len(changes(f.seen)), 0) // Nothing ran again.

		sent := len(f.seen)
		if _, err := jobs.Get(ctx, "a/b"); err == nil || len(f.seen) != sent {
			t.Error("sent a job that is none", err)
		}
	})
	f := script(t, sandbox("running", nil), refusal(404, "not_found", nil))
	_, err := running(t, f).Jobs().Get(context.Background(), "old")
	same(t, []string{apiError(t, err).Code, apiError(t, err).Job}, []string{"not_found", "old"})
}

// A command that was cut off says so whatever its exit code, and keeps that
// code. As before, only a command without one is an error.
func TestExecutionTimeoutShowsInTheState(t *testing.T) {
	ctx := context.Background()
	reason := fields{"code": "execution_timeout", "message": "It reached its time limit."}
	for name, exit := range map[string]any{"zero": 0, "terminated": 143, "none": nil} {
		cut := fields{"reason": reason, "exit_code": exit, "stdout": "ok 1\n", "stdout_bytes": 5, "next": "5"}
		for how, c := range map[string]struct {
			answers []reply
			run     func(heaven.Sandbox) (heaven.SandboxJob, error)
		}{
			"exec": {[]reply{job("cancelled", cut)}, func(s heaven.Sandbox) (heaven.SandboxJob, error) {
				return s.Exec(ctx, "make", heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 5})
			}},
			"argv, later": {[]reply{job("running", nil), job("cancelled", cut)}, func(s heaven.Sandbox) (heaven.SandboxJob, error) {
				return s.ExecArgv(ctx, []string{"make"}, heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 5})
			}},
			"live": {[]reply{job("running", nil), job("cancelled", cut)}, func(s heaven.Sandbox) (heaven.SandboxJob, error) {
				return s.Exec(ctx, "make", heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 5, Stdout: io.Discard})
			}},
			"live without the logs": {[]reply{job("running", nil), refusal(403, "permission_missing", nil), job("cancelled", cut)}, func(s heaven.Sandbox) (heaven.SandboxJob, error) {
				return s.Exec(ctx, "make", heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 5, Stdout: io.Discard})
			}},
			"found again": {[]reply{job("cancelled", cut)}, func(s heaven.Sandbox) (heaven.SandboxJob, error) {
				found, err := s.Jobs().Get(ctx, "j")
				if err != nil || found.State != "cancelled" || found.Reason.Code != "execution_timeout" {
					t.Error("a read says what it finds", found, err)
				}
				return found.Wait(ctx)
			}},
			// The logs have the rest of the output, here without the reason.
			"long output": {[]reply{job("cancelled", fields{"reason": reason, "exit_code": exit, "stdout": "ok", "truncated": true, "stdout_bytes": 5}),
				job("cancelled", fields{"exit_code": 0, "stdout": "ok 1\n", "stdout_bytes": 5, "next": "5"})}, func(s heaven.Sandbox) (heaven.SandboxJob, error) {
				return s.Exec(ctx, "make", heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 5})
			}},
		} {
			f := script(t, append([]reply{sandbox("running", nil)}, c.answers...)...)
			got, err := c.run(running(t, f))
			if exit == nil {
				if e := apiError(t, err); e.Code != "job_failed" || e.State != "cancelled" || e.Job != "j" || !strings.Contains(e.Message, "time limit") {
					t.Error(name, how, e)
				}
			} else if err != nil {
				t.Error(name, how, err)
			}
			if got.State != "cancelled" || got.Reason == nil || got.Reason.Code != "execution_timeout" || got.Stdout != "ok 1\n" || (got.ExitCode == nil) != (exit == nil) || exit != nil && *got.ExitCode != exit {
				t.Error(name, how, got)
			}
			if r := f.seen[1]; r.Method == "POST" && !strings.Contains(r.Body, `"execution_timeout_seconds":5`) {
				t.Error(name, how, r.Body)
			}
		}
	}

	// To cancel a command that was cut off already is no failure.
	f := script(t, sandbox("running", nil), job("running", nil), job("cancelled", fields{"reason": reason, "exit_code": 0}))
	started, err := running(t, f).Exec(ctx, "make", heaven.SandboxExecOptions{Detached: true, ExecutionTimeoutSeconds: 1})
	if err == nil {
		started, err = started.Cancel(ctx, heaven.SandboxCancelOptions{})
	}
	if err != nil || started.Reason.Code != "execution_timeout" {
		t.Error(started, err)
	}

	// An older Heaven refuses the limit, and nothing runs without it.
	f = script(t, sandbox("running", nil), refusal(400, "invalid_request", fields{"field": "execution_timeout_seconds"}))
	box := running(t, f)
	_, err = box.Exec(ctx, "make", heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 1})
	same(t, []any{apiError(t, err).Field, len(f.seen)}, []any{"execution_timeout_seconds", 2})
	for _, n := range []int{-1, 86401} {
		if _, err := box.Exec(ctx, "make", heaven.SandboxExecOptions{ExecutionTimeoutSeconds: n}); err == nil {
			t.Error("sent", n)
		}
	}
	_, stop := box.Stop(ctx, heaven.SandboxChange{ExecutionTimeoutSeconds: 1})
	if stop == nil || len(f.seen) != 2 {
		t.Error("a limit for something else", stop)
	}
}
