package heaven_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

func running(t *testing.T, f *fake) heaven.Sandbox {
	t.Helper()
	box, err := f.GetSandbox(context.Background(), "s")
	if err != nil {
		t.Fatal(err)
	}
	return box
}

func TestExecSendsItsOptions(t *testing.T) {
	for _, c := range []struct {
		opts heaven.SandboxExecOptions
		body string
	}{
		{heaven.SandboxExecOptions{}, `{"command":"cat","wait_seconds":20}`},
		{heaven.SandboxExecOptions{Cwd: "/work/app", Env: map[string]string{"CI": "1"}, Stdin: []byte("hi\n")},
			`{"command":"cat","cwd":"/work/app","env":{"CI":"1"},"stdin":"hi\n","wait_seconds":20}`},
		{heaven.SandboxExecOptions{Stdin: []byte{0xff, 0}}, `{"command":"cat","encoding":"base64","stdin":"/wA=","wait_seconds":20}`},
		{heaven.SandboxExecOptions{Stdin: []byte{}, Detached: true}, `{"command":"cat","stdin":""}`},
		// The type that Exec always took.
		{heaven.SandboxChange{IdempotencyKey: "k", Detached: true}, `{"command":"cat"}`},
	} {
		f := script(t, sandbox("running", nil), job("finished", nil))
		if _, err := running(t, f).Exec(context.Background(), "cat", c.opts); err != nil {
			t.Fatal(err)
		}
		sameJSON(t, f.seen[1].Body, c.body)
	}
}

// logs answers a command's output in pieces, as Heaven does.
func logs(t *testing.T, pieces ...fields) *fake {
	var out, errs int
	for _, p := range pieces {
		out += len(p["stdout"].(string))
		errs += len(p["stderr"].(string))
	}
	return serve(t, func(r seen) reply {
		switch {
		case r.Method == "GET" && r.Path == "/v2/sandboxes/s":
			return sandbox("running", nil)
		case r.Method == "POST":
			return job("running", nil)
		case !strings.HasSuffix(r.Path, "/logs"):
			return refusal(500, "not_scripted", nil)
		}
		i := 0
		for _, part := range strings.Split(r.Query, "&") {
			if after, ok := strings.CutPrefix(part, "after="); ok {
				i = int(after[0] - '0')
			}
		}
		state := "running"
		if i == len(pieces)-1 {
			state = "finished"
		}
		return job(state, fields{"stdout_bytes": out, "stderr_bytes": errs, "next": string(rune('0' + i + 1))}.with(pieces[i]))
	})
}

func (f fields) with(more fields) fields {
	for k, v := range more {
		f[k] = v
	}
	return f
}

func TestExecWritesOutputAsItComes(t *testing.T) {
	withClock(t, func(t *testing.T) {
		f := logs(t, fields{"stdout": "a", "stderr": ""}, fields{"stdout": "", "stderr": ""}, fields{"stdout": "é", "stderr": "b"},
			fields{"stdout": "", "stderr": "", "exit_code": 3})
		var stdout, stderr strings.Builder
		result, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Stdout: &stdout, Stderr: &stderr})
		if err != nil || *result.ExitCode != 3 || result.Stdout != "aé" || result.Stderr != "b" || stdout.String() != "aé" || stderr.String() != "b" {
			t.Fatal(result, err, stdout.String(), stderr.String())
		}
		same(t, f.seen[1].Body, `{"command":"make"}`)
		same(t, lines(f.seen[2:]), []string{"GET /v2/sandboxes/s/jobs/j/logs?wait_seconds=20", "GET /v2/sandboxes/s/jobs/j/logs?after=1&wait_seconds=20",
			"GET /v2/sandboxes/s/jobs/j/logs?after=2&wait_seconds=20", "GET /v2/sandboxes/s/jobs/j/logs?after=3&wait_seconds=20"})
	})

	// A writer that fails ends the wait. The command goes on.
	f := logs(t, fields{"stdout": "a", "stderr": ""}, fields{"stdout": "b", "stderr": ""})
	full := errors.New("disk full")
	result, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Stdout: failing{full}})
	if !errors.Is(err, full) || result.State != "running" || result.ID != "j" {
		t.Fatal(result, err)
	}
	same(t, len(f.seen), 3)

	if _, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Stderr: &strings.Builder{}, Detached: true}); err == nil {
		t.Fatal("Detached with a writer")
	}
	same(t, len(f.seen), 4)
}

type failing struct{ err error }

func (w failing) Write([]byte) (int, error) { return 0, w.err }

// One answer has up to 1 MiB of output. The rest is read from the logs.
func TestExecReadsTheWholeOutput(t *testing.T) {
	f := script(t, sandbox("running", nil),
		job("finished", fields{"stdout": "ab", "truncated": true, "stdout_bytes": 4}),
		job("finished", fields{"stdout": "abcd", "stdout_bytes": 4}))
	result, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{})
	if err != nil || result.Stdout != "abcd" || result.Truncated {
		t.Fatal(result, err)
	}
	same(t, f.seen[2].line(), "GET /v2/sandboxes/s/jobs/j/logs?wait_seconds=20")

	// Without the logs, the result is still known, and says what is missing.
	f = script(t, sandbox("running", nil), job("finished", fields{"stdout": "ab", "truncated": true}), refusal(403, "permission_missing", nil))
	result, err = running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{})
	if err != nil || result.Stdout != "ab" || !result.Truncated {
		t.Fatal(result, err)
	}
}

func TestStreamFollowsTheOutput(t *testing.T) {
	withClock(t, func(t *testing.T) {
		f := logs(t, fields{"stdout": "a", "stderr": ""}, fields{"stdout": "", "stderr": ""}, fields{"stdout": "b", "stderr": "c"},
			fields{"stdout": "", "stderr": "", "exit_code": 0})
		job, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Detached: true})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for chunk, err := range job.Stream(context.Background(), "") {
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, chunk.Stdout+"|"+chunk.Stderr+"|"+chunk.Next)
		}
		same(t, got, []string{"a||1", "b|c|3"})

		// It goes on from where it was, and ending the loop ends the reads.
		f.seen = nil
		for chunk := range job.Stream(context.Background(), "2") {
			same(t, chunk.Stdout, "b")
			break
		}
		same(t, lines(f.seen), []string{"GET /v2/sandboxes/s/jobs/j/logs?after=2&wait_seconds=20"})
	})

	f := script(t, sandbox("running", nil), job("running", nil), job("running", fields{"stdout": "a", "next": "5"}), refusal(403, "permission_missing", nil))
	job, _ := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Detached: true})
	var errs []error
	for chunk, err := range job.Stream(context.Background(), "") {
		if err != nil {
			same(t, []string{chunk.ID, chunk.Next, chunk.Stdout}, []string{"j", "5", ""})
		}
		errs = append(errs, err)
	}
	if len(errs) != 2 || errs[0] != nil || apiError(t, errs[1]).Job != "j" {
		t.Fatal(errs)
	}
}

// A stream outlasts an outage, from the same place.
func TestStreamOutlastsAnOutage(t *testing.T) {
	withClock(t, func(t *testing.T) {
		var began time.Time
		n := 0
		f := serve(t, func(r seen) reply {
			switch {
			case r.Path == "/v2/sandboxes/s":
				return sandbox("running", nil)
			case r.Path == "/v2/sandboxes/s/jobs/j":
				return job("running", nil)
			case r.Query == "wait_seconds=20":
				return job("running", fields{"stdout": "a", "stdout_bytes": 2, "next": "1"})
			case began.IsZero():
				began = r.At
			}
			if r.At.Sub(began) < 8*time.Second {
				n++
				return faults[n%len(faults)]
			}
			return job("finished", fields{"stdout": "b", "stdout_bytes": 2, "next": "2"})
		})
		job, err := running(t, f).Result(context.Background(), "j")
		if err != nil {
			t.Fatal(err)
		}
		var out string
		for chunk, err := range job.Stream(context.Background(), "") {
			if err != nil {
				t.Fatal(err)
			}
			out += chunk.Stdout
		}
		same(t, out, "ab")
		for _, r := range f.seen[3:] {
			same(t, r.Query, "after=1&wait_seconds=20")
		}
	})
}

func TestCancelEndsTheCommand(t *testing.T) {
	f := script(t, sandbox("running", nil), job("running", nil), job("running", nil), job("cancelled", fields{"exit_code": 143}))
	started, _ := running(t, f).Exec(context.Background(), "sleep 100", heaven.SandboxExecOptions{Detached: true})
	ended, err := started.Cancel(context.Background(), heaven.SandboxCancelOptions{Force: true})
	if err != nil || ended.State != "cancelled" {
		t.Fatal(ended, err)
	}
	same(t, []string{f.seen[2].line(), f.seen[2].Body}, []string{"POST /v2/sandboxes/s/jobs/j/cancel", `{"force":true,"wait_seconds":20}`})
	same(t, f.seen[3].line(), "GET /v2/sandboxes/s/jobs/j?wait_seconds=20")

	f = script(t, sandbox("running", nil), job("running", nil), job("running", nil))
	if started, err = running(t, f).Result(context.Background(), "j"); err == nil {
		ended, err = started.Cancel(context.Background(), heaven.SandboxCancelOptions{Detached: true})
	}
	if err != nil || ended.State != "running" {
		t.Fatal(ended, err)
	}
	same(t, f.seen[2].Body, `{}`)
}
