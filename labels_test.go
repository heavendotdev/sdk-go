package heaven_test

import (
	"context"
	"testing"

	heaven "github.com/heavendotdev/sdk-go"
)

// Heaven copies an original's labels when CopyLabels asks for it. The SDK
// never reads them first, so a repeat sends the same request and finds the
// same copy.
func TestForkCopiesLabelsInHeaven(t *testing.T) {
	for _, c := range []struct {
		opts heaven.SandboxForkOptions
		body string
	}{
		{heaven.SandboxForkOptions{}, `{"source_run":"r"}`},
		{heaven.SandboxForkOptions{Labels: map[string]string{}}, `{"source_run":"r","labels":{}}`},
		{heaven.SandboxForkOptions{CopyLabels: true}, `{"source_run":"r","copy_labels":true}`},
		{heaven.SandboxForkOptions{CopyLabels: true, Labels: map[string]string{"run": "8", "team": ""}},
			`{"source_run":"r","labels":{"run":"8","team":""},"copy_labels":true}`},
	} {
		f := script(t, sandbox("stopped", nil), sandbox("running", fields{"sandbox": "copy"}))
		box, _ := f.GetSandbox(context.Background(), "s")
		if _, err := box.Fork(context.Background(), c.opts); err != nil {
			t.Fatal(err)
		}
		sameJSON(t, f.seen[1].Body, c.body)
		same(t, lines(f.seen), []string{"GET /v2/sandboxes/s", "POST /v2/sandboxes/s/fork"})
	}

	// A lost answer: the same request goes again with the same key, and so
	// does a repeat by the caller. The copy has the labels that Heaven chose.
	withClock(t, func(t *testing.T) {
		copied := sandbox("running", fields{"sandbox": "copy", "labels": fields{"team": "web", "run": "8"}})
		f := script(t, sandbox("stopped", fields{"labels": fields{"team": "web", "run": "7", "old": "x"}}), reply{}, copied, copied)
		box, _ := f.GetSandbox(context.Background(), "s")
		opts := heaven.SandboxForkOptions{CopyLabels: true, Labels: map[string]string{"run": "8", "old": ""}, IdempotencyKey: "fork-1"}
		first, err := box.Fork(context.Background(), opts)
		if err != nil || first.ID != "copy" || !equal(first.Labels, map[string]string{"team": "web", "run": "8"}) {
			t.Fatal(first, err)
		}
		again, err := box.Fork(context.Background(), opts)
		if err != nil || again.ID != first.ID {
			t.Fatal(again, err)
		}
		forks := f.seen[1:]
		same(t, lines(forks), []string{"POST /v2/sandboxes/s/fork", "POST /v2/sandboxes/s/fork", "POST /v2/sandboxes/s/fork"})
		for _, r := range forks {
			same(t, r.Key, "fork-1")
			sameJSON(t, r.Body, `{"source_run":"r","labels":{"old":"","run":"8"},"copy_labels":true}`)
		}
	})
}
