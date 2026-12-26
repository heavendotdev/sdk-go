package heaven_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// seen is one request as Heaven saw it.
type seen struct {
	Method, Path, Query, Key, Type, Body string
	At                                   time.Time
}

func (r seen) line() string {
	if r.Query != "" {
		return r.Method + " " + r.Path + "?" + r.Query
	}
	return r.Method + " " + r.Path
}

// reply is an answer. Its zero value is a connection that fails.
type reply struct {
	status int
	body   string
}

// hang is an answer that never comes.
var hang = reply{status: -1}

type fake struct {
	*heaven.Client
	mu     sync.Mutex // A copy sends several requests at once.
	seen   []seen
	answer func(seen) reply
}

// RoundTrip answers on the caller's clock. A real connection would leave
// the synctest bubble.
func (f *fake) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
	}
	h := seen{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Idempotency-Key"), r.Header.Get("Content-Type"), string(body), time.Now()}
	if r.URL.Host != "localhost" || r.Header.Get("Authorization") != "Bearer test-only" {
		panic("the key went to " + r.URL.String())
	}
	f.mu.Lock()
	f.seen = append(f.seen, h)
	a := f.answer(h)
	f.mu.Unlock()
	switch a {
	case reply{}:
		return nil, errors.New("connection reset")
	case hang:
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	w := httptest.NewRecorder()
	w.WriteHeader(a.status)
	w.WriteString(a.body)
	return w.Result(), nil
}

func serve(t *testing.T, answer func(seen) reply) *fake {
	t.Helper()
	f := &fake{answer: answer}
	c, err := heaven.New(heaven.Config{APIKey: "test-only", BaseURL: "http://localhost", Transport: f})
	if err != nil {
		t.Fatal(err)
	}
	f.Client = c
	return f
}

// script answers in order.
func script(t *testing.T, replies ...reply) *fake {
	return serve(t, func(seen) reply {
		if len(replies) == 0 {
			return refusal(500, "not_scripted", nil)
		}
		next := replies[0]
		replies = replies[1:]
		return next
	})
}

type fields map[string]any

func answer(status int, body, more fields) reply {
	for k, v := range more {
		body[k] = v
	}
	b, _ := json.Marshal(body)
	return reply{status, string(b)}
}

func refusal(status int, code string, more fields) reply {
	e := fields{"code": code, "message": "Refused with " + code + "."}
	for k, v := range more {
		e[k] = v
	}
	return answer(status, fields{"error": e}, nil)
}

func sandbox(state string, more fields) reply {
	return answer(200, fields{"sandbox": "s", "name": "web", "state": state, "reason": nil, "run": "r", "labels": fields{}, "created_at": "2026-12-21T17:20:04Z", "stop_at": nil, "cost": nil}, more)
}

func job(state string, more fields) reply {
	body := fields{"sandbox": "s", "job": "j", "state": state, "reason": nil, "exit_code": nil, "stdout": "", "stderr": "", "encoding": "utf-8", "next": "0.0"}
	if state == "finished" {
		body["exit_code"] = 0
	}
	return answer(200, body, more)
}

func lines(requests []seen) (out []string) {
	for _, r := range requests {
		out = append(out, r.line())
	}
	return out
}

func same(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

// sameJSON compares requests by what they say, not by the order of fields.
func sameJSON(t *testing.T, got, want string) {
	t.Helper()
	var a, b any
	if json.Unmarshal([]byte(got), &a) != nil || json.Unmarshal([]byte(want), &b) != nil || !reflect.DeepEqual(a, b) {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func apiError(t *testing.T, err error) heaven.APIError {
	t.Helper()
	var e *heaven.APIError
	if !errors.As(err, &e) {
		t.Fatalf("not an APIError: %v", err)
	}
	return *e
}

func TestRetries(t *testing.T) {
	for name, c := range map[string]struct {
		reply reply
		asked time.Duration
	}{
		"busy sandbox":    {refusal(409, "sandbox_busy", fields{"retry_after_seconds": 1}), time.Second},
		"restart":         {refusal(503, "unavailable", fields{"retry_after_seconds": 2}), 2 * time.Second},
		"too many starts": {refusal(429, "too_many_starts", fields{"retry_after_seconds": 60, "limit": 60}), time.Minute},
		"proxy":           {reply{502, "<html>Bad gateway</html>"}, 0},
		"lost connection": {reply{}, 0},
		"cut short":       {reply{200, `{"sandbox":"s"`}, 0},
		"timeout":         {hang, time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				failures := 5
				var f *fake
				f = serve(t, func(seen) reply {
					if len(f.seen) <= failures {
						return c.reply
					}
					return sandbox("running", nil)
				})
				if box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{Name: "web"}); err != nil || box.State != "running" {
					t.Fatal(box, err)
				}
				same(t, len(f.seen), 6)
				for i, step := range []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second} {
					before, r := f.seen[i], f.seen[i+1]
					if waited := r.At.Sub(before.At) - c.asked; waited < step/2 || waited > step*3/2 {
						t.Errorf("wait %d was %v", i+1, waited)
					}
					if r.Key == "" || r.Key != before.Key || r.Body != before.Body || r.Body != `{"name":"web"}` {
						t.Error("sent another request", r)
					}
				}
				failures, f.seen = 100, nil
				_, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{IdempotencyKey: "mine"})
				same(t, apiError(t, err).IdempotencyKey, "mine")
				same(t, len(f.seen), 6)
			})
		})
	}
}

func TestRefusalsKeepTheirDetails(t *testing.T) {
	for _, c := range []struct {
		reply reply
		ok    func(heaven.APIError) bool
	}{
		{refusal(402, "insufficient_credit", fields{"missing_micros": 10_000}), func(e heaven.APIError) bool { return e.Status == 402 && e.MissingMicros == 10_000 }},
		{refusal(403, "permission_missing", fields{"permission": "create"}), func(e heaven.APIError) bool { return e.Code == "permission_missing" && e.Permission == "create" }},
		{refusal(409, "wrong_state", fields{"state": "paused", "run": "r"}), func(e heaven.APIError) bool { return e.State == "paused" && e.Run == "r" }},
		{refusal(503, "unavailable", fields{"retry_after_seconds": 61}), func(e heaven.APIError) bool { return e.RetryAfterSeconds == 61 }},
		{reply{403, "<html>Blocked</html>"}, func(e heaven.APIError) bool { return e.Code == "no_answer" && e.Status == 403 }},
	} {
		f := script(t, c.reply)
		_, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{})
		if e := apiError(t, err); !c.ok(e) || len(f.seen) != 1 {
			t.Errorf("%+v after %d requests", e, len(f.seen))
		}
	}
	once, err := heaven.New(heaven.Config{APIKey: "test-only", BaseURL: "http://localhost", MaxRetries: -1, Transport: script(t, reply{})})
	if err != nil {
		t.Fatal(err)
	}
	_, err = once.ListSandboxes(context.Background(), heaven.SandboxListOptions{})
	same(t, err.Error(), "heaven: The connection to Heaven failed. Try again in a moment.")
}

func TestCreateWaitsForItsOwnRun(t *testing.T) {
	withClock(t, func(t *testing.T) {
		f := script(t, sandbox("queued", fields{"run": "r1"}), sandbox("starting", fields{"run": "r1"}), sandbox("running", fields{"run": "r1"}))
		never := 0
		box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{Name: "web", Size: "small", StopAfterSeconds: 60, IdleTimeoutSeconds: &never,
			Labels: map[string]string{"team": "web"}, BudgetMicros: 5, Outbound: "off", IdempotencyKey: "k"})
		if err != nil || box.State != "running" || !box.CreatedAt.Equal(time.Date(2026, 12, 21, 17, 20, 4, 0, time.UTC)) || box.StopAt != nil {
			t.Fatal(box, err)
		}
		sameJSON(t, f.seen[0].Body, `{"name":"web","size":"small","stop_after_seconds":60,"idle_timeout_seconds":0,"labels":{"team":"web"},"budget_micros":5,"outbound":"off"}`)
		same(t, f.seen[0].Key, "k")
		same(t, lines(f.seen), []string{"POST /v2/sandboxes", "GET /v2/runs/r1?wait_seconds=20", "GET /v2/runs/r1?wait_seconds=20"})
	})
}

func TestUpdateSendsOnlyWhatChanges(t *testing.T) {
	never := 0
	f := script(t, sandbox("running", nil), sandbox("running", fields{"idle_timeout_seconds": 0}))
	box, err := f.GetSandbox(context.Background(), "s")
	if err == nil {
		box, err = box.Update(context.Background(), heaven.SandboxTimers{IdleTimeoutSeconds: &never, IdempotencyKey: "k"})
	}
	if err != nil || *box.IdleTimeoutSeconds != 0 {
		t.Fatal(box, err)
	}
	same(t, f.seen[1].line()+" "+f.seen[1].Key+" "+f.seen[1].Body, `PATCH /v2/sandboxes/s k {"idle_timeout_seconds":0}`)
}

// A sandbox that does not start must not start later with nobody to use it.
func TestCreateLeavesNothingBehind(t *testing.T) {
	never := func(heaven.Sandbox) error { t.Error("it never ran"); return nil }
	for name, c := range map[string]struct {
		read reply
		ok   func(error) bool
	}{
		"time": {sandbox("queued", nil), func(err error) bool {
			return errors.Is(err, context.DeadlineExceeded) && strings.Contains(err.Error(), "so it was deleted")
		}},
		"refused read": {refusal(403, "permission_missing", nil), func(err error) bool { return apiError(t, err).Run == "r" }},
	} {
		withClock(t, func(t *testing.T) {
			f := serve(t, func(r seen) reply {
				switch r.Method {
				case "GET":
					return c.read
				case "DELETE":
					return sandbox("deleted", nil)
				}
				return sandbox("queued", nil)
			})
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			if err := f.WithSandbox(ctx, heaven.SandboxOptions{}, never); !c.ok(err) {
				t.Error(name, err)
			}
			same(t, f.seen[len(f.seen)-1].line(), "DELETE /v2/sandboxes/s")
		})
	}

	t.Run("cancelled during the request", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		f := serve(t, func(r seen) reply {
			cancel()
			if r.Method == "DELETE" {
				return sandbox("deleted", nil)
			}
			return sandbox("running", nil)
		})
		if _, err := f.CreateSandbox(ctx, heaven.SandboxOptions{}); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		same(t, lines(f.seen), []string{"POST /v2/sandboxes", "DELETE /v2/sandboxes/s"})
	})

	t.Run("cannot delete", func(t *testing.T) {
		f := script(t, sandbox("queued", nil), refusal(403, "permission_missing", nil), refusal(403, "permission_missing", nil))
		_, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{})
		if e := apiError(t, err); e.Code != "cleanup_failed" || e.Run != "r" || !strings.HasPrefix(e.Message, "Sandbox s did not start, and deleting it failed.") {
			t.Fatal(err)
		}
	})

	t.Run("nothing to delete", func(t *testing.T) {
		// A repeated request answers what became of the first one.
		f := script(t, sandbox("stopped", fields{"reason": fields{"code": "idle", "message": "Nothing used it."}}))
		_, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{IdempotencyKey: "k"})
		same(t, apiError(t, err).Message, "Sandbox s is stopped, not running. Nothing used it.")
		same(t, len(f.seen), 1)
		f = script(t, sandbox("queued", nil), sandbox("failed", nil))
		_, err = f.CreateSandbox(context.Background(), heaven.SandboxOptions{})
		same(t, apiError(t, err).State, "failed")
		same(t, len(f.seen), 2)
		f = script(t, sandbox("queued", nil))
		if box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{Detached: true}); err != nil || box.State != "queued" || len(f.seen) != 1 {
			t.Fatal(box, err)
		}
	})
}

func TestWithSandboxDeletesAfterAFailure(t *testing.T) {
	f := script(t, sandbox("running", nil), sandbox("deleted", nil))
	failed := errors.New("callback")
	ctx, cancel := context.WithCancel(context.Background())
	if err := f.WithSandbox(ctx, heaven.SandboxOptions{}, func(heaven.Sandbox) error { cancel(); return failed }); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	same(t, lines(f.seen), []string{"POST /v2/sandboxes", "DELETE /v2/sandboxes/s?wait_seconds=20"})
}

func TestEachChangeEndsInItsOwnState(t *testing.T) {
	for _, c := range []struct {
		action, goal, body string
		change             func(heaven.Sandbox) (heaven.Sandbox, error)
	}{
		{"start", "running", `{"stop_after_seconds":60,"discard_memory":true}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Start(context.Background(), heaven.SandboxStartOptions{StopAfterSeconds: 60, DiscardMemory: true})
		}},
		{"stop", "stopped", `{}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Stop(context.Background(), heaven.SandboxChange{})
		}},
		{"pause", "paused", `{}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Pause(context.Background(), heaven.SandboxChange{})
		}},
		{"resume", "running", `{}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Resume(context.Background(), heaven.SandboxStartOptions{})
		}},
		{"fork", "running", `{"name":"copy","source_run":"r"}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Fork(context.Background(), heaven.SandboxForkOptions{Name: "copy"})
		}},
	} {
		f := script(t, sandbox("stopped", nil), sandbox(c.goal, nil),
			sandbox("failed", fields{"reason": fields{"code": "start_failed", "message": "Heaven could not start it."}}))
		box, err := f.GetSandbox(context.Background(), "s")
		if err != nil {
			t.Fatal(err)
		}
		if done, err := c.change(box); err != nil || done.State != c.goal {
			t.Fatal(c.action, done, err)
		}
		same(t, f.seen[1].line(), "POST /v2/sandboxes/s/"+c.action)
		sameJSON(t, f.seen[1].Body, c.body)
		last, err := c.change(box)
		same(t, apiError(t, err).Message, "Sandbox s is failed, not "+c.goal+". Heaven could not start it.")
		same(t, last.Reason.Code, "start_failed")
	}
	f := script(t, sandbox("failed", nil), sandbox("failed", nil))
	box, _ := f.GetSandbox(context.Background(), "s")
	if _, err := box.Delete(context.Background(), heaven.SandboxChange{}); err != nil {
		t.Fatal(err)
	}
}

func TestExecWaitsForAsLongAsTheCommandRuns(t *testing.T) {
	withClock(t, func(t *testing.T) {
		began := time.Now()
		var f *fake
		f = serve(t, func(r seen) reply {
			switch {
			case r.Path == "/v2/sandboxes/s":
				return sandbox("running", nil)
			case len(f.seen) == 2:
				return reply{} // The command runs, but the answer is lost.
			}
			time.Sleep(20 * time.Second) // Held for as long as it was asked to.
			if len(f.seen) < 40 {
				return job("running", nil)
			}
			return job("finished", fields{"exit_code": 7, "encoding": "base64", "stdout": "/w==", "stderr": "ZXJyCg=="})
		})
		box, err := f.GetSandbox(context.Background(), "s")
		if err != nil {
			t.Fatal(err)
		}
		result, err := box.Exec(context.Background(), "make", heaven.SandboxChange{IdempotencyKey: "j"})
		if err != nil || result.ID != "j" || *result.ExitCode != 7 || result.Stdout != "\xff" || result.Stderr != "err\n" {
			t.Fatal(result, err)
		}
		if time.Since(began) < 10*time.Minute {
			t.Fatal("it gave up early")
		}
		for _, r := range f.seen[1:3] {
			same(t, []string{r.line(), r.Body, r.Key}, []string{"POST /v2/sandboxes/s/exec", `{"command":"make","wait_seconds":20}`, "j"})
		}
		for _, r := range f.seen[3:] {
			same(t, r.line(), "GET /v2/sandboxes/s/jobs/j?wait_seconds=20")
		}
	})
}

func TestDeadlineEndsOnlyTheWait(t *testing.T) {
	withClock(t, func(t *testing.T) {
		f := serve(t, func(r seen) reply {
			if r.Path == "/v2/sandboxes/s" {
				return sandbox("running", nil)
			}
			return job("running", nil)
		})
		box, err := f.GetSandbox(context.Background(), "s")
		if err != nil {
			t.Fatal(err)
		}
		const limit = 3500 * time.Millisecond
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		end, _ := ctx.Deadline()
		last, err := box.Exec(ctx, "sleep 9", heaven.SandboxChange{})
		if err != context.DeadlineExceeded || last.State != "running" || time.Since(end) > 0 {
			t.Fatal(last, err, time.Since(end))
		}
		if !strings.Contains(f.seen[1].Body, `"wait_seconds":2`) {
			t.Error(f.seen[1].Body)
		}
		for i, r := range f.seen[2:] {
			if r.At.Sub(f.seen[i+1].At) < 250*time.Millisecond {
				t.Error("polled too fast")
			}
			var hold int
			fmt.Sscanf(r.Query, "wait_seconds=%d", &hold)
			if hold > 0 && r.At.Add(time.Duration(hold+1)*time.Second).After(end) || r.Method != "GET" {
				t.Error("a read could not end in time", r)
			}
		}
	})
}

func TestCommandWithoutResult(t *testing.T) {
	f := script(t, sandbox("running", nil), job("unknown", fields{"reason": fields{"code": "result_lost", "message": "Heaven lost the result of this command."}}),
		job("running", nil), refusal(403, "permission_missing", nil))
	box, _ := f.GetSandbox(context.Background(), "s")
	_, err := box.Exec(context.Background(), "make", heaven.SandboxChange{})
	e := apiError(t, err)
	same(t, []string{e.Code, e.Job, e.State, e.Message}, []string{"job_failed", "j", "unknown", "Command j has no exit code. Heaven lost the result of this command."})
	_, err = box.Exec(context.Background(), "make", heaven.SandboxChange{})
	same(t, apiError(t, err).Job, "j")
}

func TestListReadsEveryPage(t *testing.T) {
	page := func(id string, next any) reply {
		return reply{200, fmt.Sprintf(`{"sandboxes":[%s],"next_cursor":%s}`, sandbox("running", fields{"sandbox": id}).body, map[bool]string{true: `"more"`, false: "null"}[next != nil])}
	}
	f := script(t, page("a", "more"), page("b", nil), sandbox("stopped", fields{"sandbox": "b"}))
	boxes, err := f.ListSandboxes(context.Background(), heaven.SandboxListOptions{States: []string{"running", "paused"}, Labels: map[string]string{"team": "web", "env": "test"}})
	if err != nil || len(boxes) != 2 || boxes[0].ID != "a" || boxes[1].ID != "b" {
		t.Fatal(boxes, err)
	}
	const filters = "label=env%3Atest%2Cteam%3Aweb&limit=200&state=running%2Cpaused"
	same(t, lines(f.seen), []string{"GET /v2/sandboxes?" + filters, "GET /v2/sandboxes?cursor=more&" + filters})
	if _, err := boxes[1].Stop(context.Background(), heaven.SandboxChange{}); err != nil {
		t.Fatal("a listed sandbox cannot be used", err)
	}
}

func TestSnapshotWaitsForTheSave(t *testing.T) {
	withClock(t, func(t *testing.T) {
		uploads := 9
		f := serve(t, func(r seen) reply {
			switch {
			case r.Path == "/v2/runs/r":
				return sandbox("stopped", nil)
			case r.Method == "GET":
				return sandbox("running", nil)
			case !strings.HasSuffix(r.Path, "/snapshots"):
				return sandbox("stopping", nil)
			case uploads == 0:
				return reply{200, `{"snapshot":"base","state":"ready","created_at":"2026-12-21T17:20:04Z"}`}
			}
			uploads--
			return refusal(409, "snapshot_uploading", fields{"retry_after_seconds": 1})
		})
		box, _ := f.GetSandbox(context.Background(), "s")
		stopping, err := box.Stop(context.Background(), heaven.SandboxChange{Detached: true})
		if err != nil {
			t.Fatal(err)
		}
		if saved, err := stopping.Snapshot(context.Background(), "base", "pin"); err != nil || saved.State != "ready" {
			t.Fatal(saved, err)
		}
		for _, r := range f.seen[3:] {
			same(t, []string{r.Body, r.Key}, []string{`{"snapshot":"base","source_run":"r"}`, "pin"})
		}
		uploads = 1000
		if _, err := stopping.Snapshot(context.Background(), "slow", ""); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
	})
}

func TestFilesTransfersAndPreviews(t *testing.T) {
	f := script(t, sandbox("running", nil), reply{200, `{"bytes":1}`}, reply{200, "\x00hi"}, reply{200, `{"run":"r","size":2,"offset":2,"data":"/wA="}`},
		reply{200, `{"name":"p","revision":1,"expires_at":"2026-12-21T17:20:04Z"}`}, reply{200, `{"withdrawn":true}`})
	box, _ := f.GetSandbox(context.Background(), "s")
	const path = "/a b&path=/etc?x#y"
	if n, err := box.WriteFile(context.Background(), path, []byte{255}, ""); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	same(t, []string{f.seen[1].Body, f.seen[1].Query, f.seen[1].Type}, []string{"\xff", "path=%2Fa+b%26path%3D%2Fetc%3Fx%23y", "application/octet-stream"})
	if data, err := box.ReadFile(context.Background(), path); !bytes.Equal(data, []byte("\x00hi")) || err != nil {
		t.Fatal(data, err)
	}
	step := heaven.SandboxTransfer{ID: "t", Path: "/work/a", Direction: "download", Step: "chunk"}
	if out, err := box.Transfer(context.Background(), step, "r", []byte{1}); err != nil || !bytes.Equal(out.Data, []byte{255, 0}) {
		t.Fatal(out, err)
	}
	sameJSON(t, f.seen[3].Body, `{"data":"AQ==","run":"r","transfer":{"id":"t","path":"/work/a","direction":"download","step":"chunk"}}`)
	preview, err := box.Preview(context.Background(), 3000, heaven.PreviewOptions{Visibility: "link", ExpiresInSeconds: 60})
	if err != nil || preview.ExpiresAt == nil {
		t.Fatal(preview, err)
	}
	sameJSON(t, f.seen[4].Body, `{"expires_in_seconds":60,"port":3000,"visibility":"link"}`)
	if ok, err := box.Withdraw(context.Background(), preview.Name, preview.Revision, ""); !ok || err != nil {
		t.Fatal(ok, err)
	}
	same(t, f.seen[5].line(), "POST /v2/sandboxes/s/previews/withdraw")
}

func TestPathSegments(t *testing.T) {
	f := serve(t, func(seen) reply { return sandbox("running", nil) })
	box, _ := f.GetSandbox(context.Background(), "s")
	for _, bad := range []string{"", "../x", "a/b", "..", "https://evil.example", "a?b", "a#b", "a%2fb", "é", strings.Repeat("x", 65), "a\n"} {
		_, err := f.GetSandbox(context.Background(), bad)
		_, run := f.GetRun(context.Background(), bad)
		_, snapshot := f.DeleteSandboxSnapshot(context.Background(), bad, "")
		_, result := box.Result(context.Background(), bad)
		_, logs := box.Logs(context.Background(), bad, "")
		errs := []error{err, run, snapshot, result, logs}
		if bad != "" {
			_, exec := box.Exec(context.Background(), "true", heaven.SandboxChange{IdempotencyKey: bad})
			errs = append(errs, exec)
		}
		if slices.Contains(errs, nil) {
			t.Errorf("sent %q", bad)
		}
	}
	same(t, len(f.seen), 1)
}
