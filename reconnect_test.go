package heaven_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

func TestJobReferenceFindsTheCommandAgain(t *testing.T) {
	f := logs(t, fields{"stdout": "a", "stderr": ""}, fields{"stdout": "b", "stderr": "c"}, fields{"stdout": "", "stderr": "", "exit_code": 0})
	started, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Detached: true})
	if err != nil {
		t.Fatal(err)
	}
	var saved []byte
	for chunk, err := range started.Stream(context.Background(), "") {
		if err != nil {
			t.Fatal(err)
		}
		saved, _ = json.Marshal(started.Reference(chunk.Next))
		break // The process ends here.
	}
	same(t, string(saved), `{"sandbox":"s","job":"j","after":"1"}`)
	none, _ := json.Marshal(started.Reference(""))
	same(t, string(none), `{"sandbox":"s","job":"j"}`)

	// Another client, with its own key and address.
	prior := f.answer
	other := serve(t, func(r seen) reply {
		if r.Path == "/v2/sandboxes/s/jobs/j" {
			return job("running", nil)
		}
		return prior(r)
	})
	var ref heaven.SandboxJobReference
	if err := json.Unmarshal(saved, &ref); err != nil {
		t.Fatal(err)
	}
	found, err := other.GetJob(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	var out string
	for chunk, err := range found.Stream(context.Background(), ref.After) {
		if err != nil {
			t.Fatal(err)
		}
		out += chunk.Stdout + chunk.Stderr
	}
	same(t, out, "bc")
	same(t, lines(other.seen)[:2], []string{"GET /v2/sandboxes/s/jobs/j", "GET /v2/sandboxes/s/jobs/j/logs?after=1&wait_seconds=20"})
	same(t, len(changes(other.seen)), 0)

	// Another SDK can write the start in any of these ways.
	for _, start := range []string{`{"sandbox":"s","job":"j"}`, `{"sandbox":"s","job":"j","after":null}`, `{"sandbox":"s","job":"j","after":""}`} {
		var ref heaven.SandboxJobReference
		if err := json.Unmarshal([]byte(start), &ref); err != nil || ref != started.Reference("") {
			t.Fatal(start, ref, err)
		}
	}
	for _, bad := range []heaven.SandboxJobReference{{}, {Sandbox: "s"}, {Sandbox: "../x", Job: "j"}, {Sandbox: "s", Job: "a/b"}} {
		if _, err := other.GetJob(context.Background(), bad); err == nil {
			t.Error("sent", bad)
		}
	}
}

func TestGetOrCreateSandbox(t *testing.T) {
	missing, taken := refusal(404, "not_found", nil), refusal(409, "name_taken", nil)
	const look, create = "GET /v2/sandboxes/web", "POST /v2/sandboxes"
	for name, c := range map[string]struct {
		replies []reply
		created bool
		code    string // of the error
		sent    []string
	}{
		"exists":            {[]reply{sandbox("paused", nil)}, false, "", []string{look}},
		"new":               {[]reply{missing, sandbox("running", nil)}, true, "", []string{look, create}},
		"taken meanwhile":   {[]reply{missing, taken, sandbox("starting", nil)}, false, "", []string{look, create, look}},
		"taken and gone":    {[]reply{missing, taken, missing}, false, "name_taken", []string{look, create, look}},
		"taken, unreadable": {[]reply{missing, taken, refusal(403, "permission_missing", nil)}, false, "permission_missing", []string{look, create, look}},
		"no permission":     {[]reply{refusal(403, "permission_missing", nil)}, false, "permission_missing", []string{look}},
		"no page":           {[]reply{{404, "<html>Not found</html>"}}, false, "no_answer", []string{look}},
		"no credit":         {[]reply{missing, refusal(402, "insufficient_credit", nil)}, false, "insufficient_credit", []string{look, create}},
		"never started":     {[]reply{missing, sandbox("queued", nil), sandbox("failed", nil)}, true, "sandbox_failed", []string{look, create, "GET /v2/runs/r?wait_seconds=20"}},
	} {
		t.Run(name, func(t *testing.T) {
			f := script(t, c.replies...)
			box, created, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{Size: "small", IdempotencyKey: "k"})
			same(t, lines(f.seen), c.sent)
			same(t, created, c.created)
			if c.code != "" {
				same(t, apiError(t, err).Code, c.code)
				return
			}
			if err != nil || box.ID != "s" {
				t.Fatal(box, err)
			}
			if len(f.seen) > 1 {
				same(t, []string{f.seen[1].Key, f.seen[1].Body}, []string{"k", `{"name":"web","size":"small"}`})
			}
		})
	}
	f := script(t)
	if _, _, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{Name: "other"}); err == nil || len(f.seen) != 0 {
		t.Fatal(err)
	}
	// A plain create still fails when the name is taken.
	f = script(t, taken)
	if _, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{Name: "web"}); apiError(t, err).Code != "name_taken" || len(f.seen) != 1 {
		t.Fatal(err)
	}
}

// Heaven finds a sandbox by its ID too, also one that is deleted. That is
// never the sandbox with this name.
func TestGetOrCreateTakesOnlyAName(t *testing.T) {
	missing, taken := refusal(404, "not_found", nil), refusal(409, "name_taken", nil)
	for id, replies := range map[string][]reply{
		"sb_0123456789abcdef0123456789abcdef": {sandbox("running", nil)},
		"sb_deleted":                          {sandbox("deleted", nil)},
		"sb_taken":                            {missing, taken, sandbox("running", nil)},
	} {
		f := script(t, replies...)
		box, created, err := f.GetOrCreateSandbox(context.Background(), id, heaven.SandboxOptions{})
		if e := apiError(t, err); e.Code != "invalid_request" || e.Field != "name" || !strings.Contains(e.Message, `"web"`) || created || box.ID != "" || len(f.seen) != len(replies) {
			t.Error(id, box, created, err, lines(f.seen))
		}
	}
	// Names that look like an ID or a run are still names.
	for _, name := range []string{"sb", "sb-1", "a", "r0", "deadbeef", strings.Repeat("a", 63)} {
		f := script(t, sandbox("deleting", fields{"name": name}))
		if box, created, err := f.GetOrCreateSandbox(context.Background(), name, heaven.SandboxOptions{}); err != nil || created || box.Name != name {
			t.Error(name, box, err)
		}
		f = script(t, missing, taken, sandbox("running", fields{"name": name}))
		if box, created, err := f.GetOrCreateSandbox(context.Background(), name, heaven.SandboxOptions{}); err != nil || created || box.Name != name {
			t.Error(name, box, err)
		}
	}
}

// A sandbox with a name can be someone else's work a moment after it was
// made, so whoever made it never deletes it.
func TestGetOrCreateNeverDeletes(t *testing.T) {
	for name, c := range map[string]struct {
		read  reply // What the creator's wait gets.
		limit time.Duration
		ok    func(error) bool
	}{
		"deadline": {sandbox("queued", nil), 3 * time.Second, func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }},
		"error":    {refusal(403, "permission_missing", nil), time.Hour, func(err error) bool { return apiError(t, err).Code == "permission_missing" }},
		"stopped":  {sandbox("stopped", nil), time.Hour, func(err error) bool { return apiError(t, err).State == "stopped" }},
	} {
		t.Run(name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				made, runs := false, false
				answer := func(r seen) reply {
					switch {
					case r.Method == "POST":
						made = true
						return sandbox("queued", nil)
					case !made:
						return refusal(404, "not_found", nil)
					case r.Path == "/v2/sandboxes/web":
						return sandbox("queued", nil)
					case runs:
						return sandbox("running", nil)
					}
					return c.read
				}
				creator, other := serve(t, answer), serve(t, answer)
				ctx, cancel := context.WithTimeout(context.Background(), c.limit)
				defer cancel()
				box, created, err := creator.GetOrCreateSandbox(ctx, "web", heaven.SandboxOptions{})
				if !c.ok(err) || !created || box.ID != "s" || !strings.Contains(err.Error(), "sandbox s was created and is kept, so it can still start and cost money") {
					t.Fatal(box, created, err)
				}
				theirs, created, err := other.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{})
				if err != nil || created || theirs.ID != box.ID {
					t.Fatal(theirs, created, err)
				}
				runs = true
				for _, waiting := range []heaven.Sandbox{theirs, box} {
					if name == "stopped" && waiting.State == "stopped" {
						continue
					}
					if up, err := waiting.Wait(context.Background()); err != nil || up.State != "running" {
						t.Fatal(up, err)
					}
				}
				same(t, changes(append(creator.seen, other.seen...)), []string{"POST /v2/sandboxes"})
			})
		})
	}

	t.Run("cancelled during the request", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		f := serve(t, func(r seen) reply {
			if r.Method == "GET" {
				return refusal(404, "not_found", nil)
			}
			cancel()
			return sandbox("queued", nil)
		})
		box, created, err := f.GetOrCreateSandbox(ctx, "web", heaven.SandboxOptions{})
		if box.ID != "s" || !created || !errors.Is(err, context.Canceled) {
			t.Fatal(box, created, err)
		}
		same(t, changes(f.seen), []string{"POST /v2/sandboxes"})
	})

	t.Run("no answer", func(t *testing.T) {
		withClock(t, func(t *testing.T) {
			f := serve(t, func(r seen) reply {
				if r.Method == "GET" {
					return refusal(404, "not_found", nil)
				}
				return reply{}
			})
			_, created, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{IdempotencyKey: "k"})
			if e := apiError(t, err); created || e.IdempotencyKey != "k" || !strings.Contains(err.Error(), "can start and cost money") {
				t.Fatal(created, err)
			}
		})
	})

	// Detached does not wait at all.
	f := script(t, refusal(404, "not_found", nil), sandbox("queued", nil))
	if box, created, err := f.GetOrCreateSandbox(context.Background(), "web", heaven.SandboxOptions{Detached: true}); err != nil || !created || box.State != "queued" || len(f.seen) != 2 {
		t.Fatal(box, created, err)
	}
}

// Fields and codes that this version does not know are kept.
func TestErrorsKeepWhatTheyDoNotKnow(t *testing.T) {
	f := script(t, refusal(409, "from_the_future", fields{"retry_after_seconds": 61, "until": "tomorrow"}))
	_, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{IdempotencyKey: "k"})
	e := apiError(t, err)
	var raw map[string]any
	if err := json.Unmarshal(e.Raw(), &raw); err != nil || raw["until"] != "tomorrow" {
		t.Fatal(raw, err)
	}
	if e.Code != "from_the_future" || e.RetryAfterSeconds != 61 || e.IdempotencyKey != "k" || !strings.Contains(e.Error(), "from_the_future") {
		t.Fatal(e)
	}
}
