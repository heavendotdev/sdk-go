package heaven_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// A restart inside a sandbox is a note on a running one, not a change of
// state. The SDK reads it and goes on as before.
func TestRestartsAreReadAndChangeNothing(t *testing.T) {
	at := "2026-12-22T18:00:00.123Z"
	restarted := fields{"restarted_at": at, "reason": fields{"code": "restarted_inside", "message": "It restarted from the inside."}}
	when, _ := time.Parse(time.RFC3339Nano, at)

	// A Heaven from before the field, one that has no restart, and one that has.
	for _, c := range []struct {
		answer reply
		code   string
		want   *time.Time
	}{
		{sandbox("running", nil), "", nil},
		{sandbox("running", fields{"restarted_at": nil}), "", nil},
		{sandbox("running", restarted), "restarted_inside", &when},
	} {
		f := script(t, c.answer, answer(200, fields{"sandboxes": []any{c.answer.fields(t)}, "next_cursor": nil}, nil), c.answer)
		box, err := f.GetSandbox(context.Background(), "s")
		if err != nil || box.State != "running" || !sameTime(box.RestartedAt, c.want) || c.code != "" && box.Reason.Code != c.code {
			t.Fatal(box, err)
		}
		list, err := f.ListSandboxes(context.Background(), heaven.SandboxListOptions{})
		if err != nil || len(list) != 1 || !sameTime(list[0].RestartedAt, c.want) {
			t.Fatal(list, err)
		}
		run, err := f.GetRun(context.Background(), "r")
		if err != nil || !sameTime(run.RestartedAt, c.want) {
			t.Fatal(run, err)
		}
	}

	// A start waits for running and takes a restart as running. A stop
	// waits while a silent node keeps it stopping. Nothing is sent again.
	withClock(t, func(t *testing.T) { restartsKeepWaits(t, restarted, at, when) })
}

func restartsKeepWaits(t *testing.T, restarted fields, at string, when time.Time) {
	silent := fields{"reason": fields{"code": "node_not_responding", "message": "The node it runs on does not answer."}}
	f := script(t, sandbox("stopped", nil), sandbox("starting", nil), sandbox("running", restarted),
		sandbox("stopping", silent), sandbox("stopping", silent), sandbox("stopped", fields{"restarted_at": at}),
		sandbox("starting", nil), sandbox("running", fields{"restarted_at": nil}))
	box, _ := f.GetSandbox(context.Background(), "s")
	running, err := box.Start(context.Background(), heaven.SandboxStartOptions{})
	if err != nil || running.State != "running" || !sameTime(running.RestartedAt, &when) {
		t.Fatal(running, err)
	}
	stopped, err := running.Stop(context.Background(), heaven.SandboxChange{})
	if err != nil || stopped.State != "stopped" {
		t.Fatal(stopped, err)
	}
	// The next run begins without one.
	again, err := stopped.Start(context.Background(), heaven.SandboxStartOptions{})
	if err != nil || again.RestartedAt != nil || again.Reason != nil {
		t.Fatal(again, err)
	}
	same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/start", "POST /v2/sandboxes/s/stop", "POST /v2/sandboxes/s/start"})

	// A guest that does not respond keeps its own code.
	f = script(t, sandbox("running", fields{"reason": fields{"code": "not_responding", "message": "It does not respond."}}))
	if box, err := f.GetSandbox(context.Background(), "s"); err != nil || box.Reason.Code != "not_responding" || box.RestartedAt != nil {
		t.Fatal(box, err)
	}
}

// fields is the JSON object of an answer.
func (r reply) fields(t *testing.T) fields {
	t.Helper()
	var v fields
	if err := json.Unmarshal([]byte(r.body), &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func sameTime(a, b *time.Time) bool {
	return a == nil && b == nil || a != nil && b != nil && a.Equal(*b)
}
