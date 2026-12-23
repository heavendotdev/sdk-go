package heaven_test

import (
	"context"
	"testing"

	heaven "github.com/heavendotdev/sdk-go"
)

// An option that is left out is not sent, so a request is the same as
// before the option existed and an older Heaven accepts it.
func TestOptionalFieldsAreSentOnlyWhenSet(t *testing.T) {
	hour, never := 3600, 0
	for _, c := range []struct {
		body string
		run  func(heaven.Sandbox) (heaven.Sandbox, error)
	}{
		{`{}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Start(context.Background(), heaven.SandboxStartOptions{})
		}},
		{`{"stop_after_seconds":60,"idle_timeout_seconds":3600,"queue_timeout_seconds":30}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Start(context.Background(), heaven.SandboxStartOptions{StopAfterSeconds: 60, IdleTimeoutSeconds: &hour, QueueTimeoutSeconds: 30})
		}},
		{`{"idle_timeout_seconds":0,"queue_timeout_seconds":1}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Resume(context.Background(), heaven.SandboxStartOptions{IdleTimeoutSeconds: &never, QueueTimeoutSeconds: 1})
		}},
		{`{"source_run":"r"}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Fork(context.Background(), heaven.SandboxForkOptions{})
		}},
		// Labels of a copy are all that it gets: none, or exactly these.
		{`{"source_run":"r","labels":{}}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Fork(context.Background(), heaven.SandboxForkOptions{Labels: map[string]string{}})
		}},
		{`{"name":"copy","stop_after_seconds":60,"source_run":"r","idle_timeout_seconds":0,"queue_timeout_seconds":600,"labels":{"run":"7","team":"web"}}`, func(s heaven.Sandbox) (heaven.Sandbox, error) {
			return s.Fork(context.Background(), heaven.SandboxForkOptions{Name: "copy", StopAfterSeconds: 60, IdleTimeoutSeconds: &never, QueueTimeoutSeconds: 600,
				Labels: map[string]string{"team": "web", "run": "7"}})
		}},
	} {
		f := script(t, sandbox("stopped", nil), sandbox("running", nil))
		box, _ := f.GetSandbox(context.Background(), "s")
		if done, err := c.run(box); err != nil || done.State != "running" {
			t.Fatal(done, err)
		}
		sameJSON(t, f.seen[1].Body, c.body)
	}
	f := script(t, sandbox("running", nil))
	if _, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{Name: "web"}); err != nil {
		t.Fatal(err)
	}
	same(t, f.seen[0].Body, `{"name":"web"}`)
}

// Options that only a command has are refused by the other changes, before
// anything is sent.
func TestCommandOptionsBelongToExec(t *testing.T) {
	f := script(t, sandbox("running", nil))
	box, _ := f.GetSandbox(context.Background(), "s")
	for _, opts := range []heaven.SandboxChange{{Cwd: "/tmp"}, {Env: map[string]string{}}, {Stdin: []byte{}}, {Stdout: &discard{}}} {
		_, stop := box.Stop(context.Background(), opts)
		_, pause := box.Pause(context.Background(), opts)
		_, del := box.Delete(context.Background(), opts)
		for _, err := range []error{stop, pause, del} {
			if err == nil || err.Error() != "heaven: Cwd, Env, Stdin, Stdout and Stderr are options of Exec. Nothing was sent" {
				t.Fatal(err)
			}
		}
	}
	same(t, len(f.seen), 1)
}

type discard struct{}

func (*discard) Write(p []byte) (int, error) { return len(p), nil }
