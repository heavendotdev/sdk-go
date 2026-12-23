package heaven_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// faults are what a caller sees while Heaven is away: a proxy's own page,
// a refusal that asks for a wait and a lost connection.
var faults = []reply{{503, "<html>Service Unavailable</html>"}, refusal(503, "unavailable", fields{"retry_after_seconds": 1}), {},
	{500, "<html>Internal Server Error</html>"}, {520, "error code: 520"}, {522, "<!DOCTYPE html><title>Connection timed out</title>"},
	{524, "error code: 524"}, {530, "error code: 530"}, {502, ""}}

// outage answers reads after the first change with faults for a while,
// then with ok. Changes always get their answer. A read before any change
// finds a stopped sandbox.
func outage(t *testing.T, length time.Duration, change, ok func(seen) reply) *fake {
	var began time.Time
	changed := false
	n := 0
	return serve(t, func(r seen) reply {
		if r.Method != "GET" {
			changed = true
			return change(r)
		}
		if !changed {
			return sandbox("stopped", nil)
		}
		if began.IsZero() {
			began = r.At
		}
		if r.At.Sub(began) < length {
			n++
			return faults[n%len(faults)]
		}
		return ok(r)
	})
}

func changes(requests []seen) (out []string) {
	for _, r := range requests {
		if r.Method != "GET" {
			out = append(out, r.line())
		}
	}
	return out
}

// A change that Heaven accepted is followed through an outage of a few
// seconds. Nothing is sent twice and nothing is deleted.
func TestWaitOutlastsAnOutage(t *testing.T) {
	stopped := func(f *fake) heaven.Sandbox {
		box, err := f.GetSandbox(context.Background(), "s")
		if err != nil {
			t.Fatal(err)
		}
		return box
	}
	for _, c := range []struct {
		name, sent string
		accepted   reply
		done       reply
		run        func(context.Context, *fake) error
	}{
		{"create", "POST /v2/sandboxes", sandbox("queued", nil), sandbox("running", nil), func(ctx context.Context, f *fake) error {
			_, err := f.CreateSandbox(ctx, heaven.SandboxOptions{})
			return err
		}},
		{"start", "POST /v2/sandboxes/s/start", sandbox("starting", nil), sandbox("running", nil), func(ctx context.Context, f *fake) error {
			_, err := stopped(f).Start(ctx, heaven.SandboxStartOptions{})
			return err
		}},
		{"resume", "POST /v2/sandboxes/s/resume", sandbox("starting", nil), sandbox("running", nil), func(ctx context.Context, f *fake) error {
			_, err := stopped(f).Resume(ctx, heaven.SandboxStartOptions{})
			return err
		}},
		{"fork", "POST /v2/sandboxes/s/fork", sandbox("queued", fields{"sandbox": "copy"}), sandbox("running", fields{"sandbox": "copy"}), func(ctx context.Context, f *fake) error {
			_, err := stopped(f).Fork(ctx, heaven.SandboxForkOptions{})
			return err
		}},
		{"stop", "POST /v2/sandboxes/s/stop", sandbox("stopping", nil), sandbox("stopped", nil), func(ctx context.Context, f *fake) error {
			_, err := stopped(f).Stop(ctx, heaven.SandboxChange{})
			return err
		}},
		{"delete", "DELETE /v2/sandboxes/s?wait_seconds=20", sandbox("deleting", nil), sandbox("deleted", nil), func(ctx context.Context, f *fake) error {
			_, err := stopped(f).Delete(ctx, heaven.SandboxChange{})
			return err
		}},
		{"exec", "POST /v2/sandboxes/s/exec", job("running", nil), job("finished", nil), func(ctx context.Context, f *fake) error {
			_, err := stopped(f).Exec(ctx, "make", heaven.SandboxExecOptions{})
			return err
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				f := outage(t, 8*time.Second, func(seen) reply { return c.accepted }, func(seen) reply { return c.done })
				began := time.Now()
				if err := c.run(context.Background(), f); err != nil {
					t.Fatal(err)
				}
				if time.Since(began) < 8*time.Second {
					t.Error("it did not wait out the outage")
				}
				same(t, changes(f.seen), []string{c.sent})
			})
		})
	}
}

// Heaven that stays away past five minutes ends the wait. A new sandbox is
// deleted, and the error names it.
func TestLongOutageNamesTheSandbox(t *testing.T) {
	withClock(t, func(t *testing.T) {
		f := outage(t, 6*time.Minute, func(r seen) reply {
			if r.Method == "DELETE" {
				return sandbox("deleting", nil)
			}
			return sandbox("queued", nil)
		}, func(seen) reply { return sandbox("running", nil) })
		began := time.Now()
		box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{})
		// The last fault is what Heaven said, or that it said nothing.
		if e := apiError(t, err); e.Code != "no_answer" && e.Code != "unavailable" || e.Run != "r" || box.ID != "s" {
			t.Fatal(box, err)
		}
		if waited := time.Since(began); waited < 5*time.Minute || waited > 5*time.Minute+10*time.Second {
			t.Error("waited", waited)
		}
		same(t, changes(f.seen), []string{"POST /v2/sandboxes", "DELETE /v2/sandboxes/s"})
	})

	withClock(t, func(t *testing.T) {
		// It cannot delete either, so it says which sandbox is left.
		f := outage(t, time.Hour, func(r seen) reply {
			if r.Method == "DELETE" {
				return reply{}
			}
			return sandbox("queued", nil)
		}, nil)
		box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{})
		e := apiError(t, err)
		if e.Code != "cleanup_failed" || e.Run != "r" || box.ID != "s" || !strings.Contains(e.Message, "delete it by that ID") || !strings.Contains(e.Message, "Sandbox s ") {
			t.Fatal(box, err)
		}
		deletes := 0
		for _, r := range f.seen {
			if r.Method == "DELETE" {
				deletes++
				same(t, r.Key, f.seen[len(f.seen)-1].Key)
			}
		}
		if deletes < 5 {
			t.Error("the cleanup gave up after", deletes)
		}
	})
}

// Ending ctx is the caller's choice, also during an outage. A new sandbox
// is deleted. A start stays where it is, and the caller gets what was last
// seen.
func TestCallerEndsTheWaitDuringAnOutage(t *testing.T) {
	for _, end := range []string{"cancel", "deadline"} {
		withClock(t, func(t *testing.T) {
			f := outage(t, time.Hour, func(r seen) reply {
				if r.Method == "DELETE" {
					return sandbox("deleting", nil)
				}
				return sandbox("queued", nil)
			}, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if end == "cancel" {
				time.AfterFunc(3*time.Second, cancel)
			}
			box, err := f.CreateSandbox(ctx, heaven.SandboxOptions{})
			if box.ID != "s" || !errors.Is(err, ctx.Err()) || end == "deadline" && !strings.Contains(err.Error(), "so it was deleted") {
				t.Fatal(end, box, err)
			}
			same(t, changes(f.seen), []string{"POST /v2/sandboxes", "DELETE /v2/sandboxes/s"})

			ctx, cancel = context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if end == "cancel" {
				time.AfterFunc(3*time.Second, cancel)
			}
			f = outage(t, time.Hour, func(seen) reply { return sandbox("queued", nil) }, nil)
			box, err = f.GetSandbox(ctx, "s")
			if err == nil {
				box, err = box.Start(ctx, heaven.SandboxStartOptions{})
			}
			if box.ID != "s" || box.State != "queued" || !errors.Is(err, ctx.Err()) {
				t.Fatal(end, box, err)
			}
			same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/start"})
		})
	}
}

// A queue deadline that passes is Heaven's answer, not the caller's: the
// start failed, and there is nothing to delete.
func TestQueueDeadline(t *testing.T) {
	expired := fields{"reason": fields{"code": "queue_expired", "message": "No room came free in time."}}
	f := script(t, sandbox("queued", nil), sandbox("failed", expired))
	box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{QueueTimeoutSeconds: 60})
	if e := apiError(t, err); e.Code != "sandbox_failed" || e.State != "failed" || box.Reason.Code != "queue_expired" {
		t.Fatal(box, err)
	}
	same(t, f.seen[0].Body, `{"queue_timeout_seconds":60}`)
	same(t, changes(f.seen), []string{"POST /v2/sandboxes"})

	f = script(t, sandbox("stopped", nil), sandbox("queued", nil), sandbox("stopped", expired))
	box, _ = f.GetSandbox(context.Background(), "s")
	box, err = box.Start(context.Background(), heaven.SandboxStartOptions{QueueTimeoutSeconds: 86400})
	if e := apiError(t, err); e.State != "stopped" || box.Reason.Code != "queue_expired" {
		t.Fatal(box, err)
	}
	same(t, f.seen[1].Body, `{"queue_timeout_seconds":86400}`)

	// A fork past its deadline through a lost answer: the repeat is the
	// same request, and the copy that never ran is not deleted.
	withClock(t, func(t *testing.T) {
		f := script(t, sandbox("stopped", nil), reply{502, "<html>error code: 502</html>"}, sandbox("queued", nil), sandbox("failed", expired))
		box, _ := f.GetSandbox(context.Background(), "s")
		box, err := box.Fork(context.Background(), heaven.SandboxForkOptions{QueueTimeoutSeconds: 30})
		if e := apiError(t, err); e.Code != "sandbox_failed" || e.State != "failed" || box.Reason.Code != "queue_expired" {
			t.Fatal(box, err)
		}
		same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/fork", "POST /v2/sandboxes/s/fork"})
		sameJSON(t, f.seen[1].Body, `{"source_run":"r","queue_timeout_seconds":30}`)
		same(t, f.seen[2].Key, f.seen[1].Key)
		same(t, f.seen[2].Body, f.seen[1].Body)
	})
}

// A proxy's own page is an outage, whatever its status. Heaven's refusal is
// an answer, and ends the wait.
func TestProxyPagesAreNotRefusals(t *testing.T) {
	for status := 500; status <= 531; status++ {
		page := reply{status, "<html>error code: " + fmt.Sprint(status) + "</html>"}
		retried := status == 500 || status >= 502 && status <= 504 || status >= 520 && status <= 530
		withClock(t, func(t *testing.T) {
			// Even the change itself is sent again, with the same key.
			f := script(t, page, sandbox("queued", nil), page, page, sandbox("running", nil))
			box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{Name: "web"})
			if !retried {
				if e := apiError(t, err); e.Code != "no_answer" || e.Status != status || len(f.seen) != 1 {
					t.Fatal(status, e, len(f.seen))
				}
				return
			}
			if err != nil || box.State != "running" {
				t.Fatal(status, box, err)
			}
			same(t, changes(f.seen), []string{"POST /v2/sandboxes", "POST /v2/sandboxes"})
			same(t, f.seen[1].Key, f.seen[0].Key)
			same(t, f.seen[1].Body, f.seen[0].Body)
		})
	}

	for _, c := range []struct {
		name   string
		answer reply
		code   string
	}{
		{"refusal", refusal(500, "internal", nil), "internal"},
		{"permission", refusal(403, "permission_missing", nil), "permission_missing"},
	} {
		withClock(t, func(t *testing.T) {
			f := serve(t, func(r seen) reply {
				switch r.Method {
				case "POST":
					return sandbox("queued", nil)
				case "DELETE":
					return sandbox("deleting", nil)
				}
				if r.Path == "/v2/sandboxes/s" {
					return sandbox("stopped", nil)
				}
				return c.answer
			})
			// A new sandbox that nobody can follow is deleted.
			box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{})
			if e := apiError(t, err); e.Code != c.code || e.Run != "r" || box.ID != "s" {
				t.Fatal(c.name, err)
			}
			same(t, changes(f.seen), []string{"POST /v2/sandboxes", "DELETE /v2/sandboxes/s"})
			same(t, len(f.seen), 3)
			// A start is left as it is.
			f.seen = nil
			box, _ = f.GetSandbox(context.Background(), "s")
			if _, err = box.Start(context.Background(), heaven.SandboxStartOptions{}); apiError(t, err).Code != c.code {
				t.Fatal(c.name, err)
			}
			same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/start"})
		})
	}

	// Detached reads nothing, so an outage cannot touch it.
	f := outage(t, time.Hour, func(seen) reply { return sandbox("queued", nil) }, nil)
	box, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{Detached: true})
	if err != nil || box.State != "queued" {
		t.Fatal(box, err)
	}
	same(t, lines(f.seen), []string{"POST /v2/sandboxes"})
}
