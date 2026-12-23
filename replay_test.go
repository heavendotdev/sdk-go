package heaven_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// making is a create or a fork of sandbox s in run r. answer is what Heaven
// says to it, and reads what it says to each read of the run after that, the
// last one again and again.
type making struct {
	*fake
	answer reply
	reads  []reply
	end    context.CancelFunc // Called while Heaven answers the change, if set.
	source heaven.Sandbox
}

func newMaking(t *testing.T, answer reply, reads ...reply) *making {
	m := &making{answer: answer, reads: reads}
	m.fake = serve(t, func(r seen) reply {
		switch {
		case r.Path == "/v2/sandboxes/source":
			return sandbox("stopped", fields{"sandbox": "source", "run": "before"})
		case r.Method == "POST":
			if m.end != nil {
				m.end()
			}
			return m.answer
		case r.Method == "DELETE":
			return sandbox("deleting", nil)
		case r.line() != "GET /v2/runs/r" && !strings.HasPrefix(r.line(), "GET /v2/runs/r?wait_seconds="):
			return refusal(500, "not_scripted", nil)
		}
		next := m.reads[0]
		if len(m.reads) > 1 {
			m.reads = m.reads[1:]
		}
		return next
	})
	var err error
	if m.source, err = m.GetSandbox(context.Background(), "source"); err != nil {
		t.Fatal(err)
	}
	m.seen = nil
	return m
}

var makes = map[string]func(context.Context, *making, string) (heaven.Sandbox, error){
	"create": func(ctx context.Context, m *making, key string) (heaven.Sandbox, error) {
		return m.CreateSandbox(ctx, heaven.SandboxOptions{IdempotencyKey: key})
	},
	"fork": func(ctx context.Context, m *making, key string) (heaven.Sandbox, error) {
		return m.source.Fork(ctx, heaven.SandboxForkOptions{IdempotencyKey: key})
	},
}

// failures are the ways in which a wait can fail while Heaven says state.
var failures = map[string]func(context.Context, *making, reply) (context.Context, context.CancelFunc){
	"cancelled during the request": func(ctx context.Context, m *making, state reply) (context.Context, context.CancelFunc) {
		ctx, m.end = context.WithCancel(ctx)
		m.reads = append(m.reads, state)
		return ctx, m.end
	},
	"cancelled during the wait": func(ctx context.Context, m *making, state reply) (context.Context, context.CancelFunc) {
		ctx, cancel := context.WithCancel(ctx)
		time.AfterFunc(3*time.Second, cancel)
		m.reads = append(m.reads, state)
		return ctx, cancel
	},
	"deadline": func(ctx context.Context, m *making, state reply) (context.Context, context.CancelFunc) {
		m.reads = append(m.reads, state)
		return context.WithTimeout(ctx, 3*time.Second)
	},
	"reads refused": func(ctx context.Context, m *making, _ reply) (context.Context, context.CancelFunc) {
		m.reads = append(m.reads, refusal(403, "permission_missing", fields{"permission": "status"}))
		return context.WithCancel(ctx)
	},
	"reads lost": func(ctx context.Context, m *making, _ reply) (context.Context, context.CancelFunc) {
		m.reads = append(m.reads, lost)
		return context.WithCancel(ctx)
	},
}

// The answer to a key that was used before is about the sandbox of that time.
// It can hold work, so no failure deletes it.
func TestRepeatedKeyKeepsTheSandbox(t *testing.T) {
	for _, state := range []string{"running", "pausing", "paused", "stopping", "stopped", "deleting", "deleted", "failed", "hibernating", ""} {
		for failure, fail := range failures {
			if state == "running" && failure != "cancelled during the request" {
				continue // There is nothing to wait for.
			}
			for how, call := range makes {
				t.Run(how+"/"+state+"/"+failure, func(t *testing.T) {
					withClock(t, func(t *testing.T) {
						m := newMaking(t, sandbox(state, nil))
						ctx, cancel := fail(context.Background(), m, sandbox(state, nil))
						defer cancel()
						if box, err := call(ctx, m, "k"); err == nil || box.ID != "s" {
							t.Error(box, err)
						}
						same(t, len(changes(m.seen)), 1)
					})
				})
			}
		}
	}
}

// A first start that others with this key have used meanwhile is no longer
// unused, whatever is read after that.
func TestSandboxSeenInUseIsKept(t *testing.T) {
	starting := sandbox("starting", nil)
	for name, reads := range map[string][]reply{
		"pausing":               {starting, sandbox("pausing", nil)},
		"stopping":              {sandbox("stopping", nil)},
		"deleting":              {sandbox("deleting", nil)},
		"paused":                {starting, sandbox("paused", nil)},
		"stopped":               {sandbox("stopped", nil)},
		"unknown":               {sandbox("hibernating", nil)},
		"stopping, then starts": {sandbox("stopping", nil), starting},
		"another run":           {sandbox("starting", fields{"run": "r2"})},
		"another sandbox":       {sandbox("starting", fields{"sandbox": "s2"})},
		"nothing":               {{200, `{}`}},
	} {
		for failure, fail := range failures {
			if failure == "cancelled during the request" {
				continue // Nothing is read then.
			}
			for how, call := range makes {
				t.Run(how+"/"+name+"/"+failure, func(t *testing.T) {
					withClock(t, func(t *testing.T) {
						m := newMaking(t, sandbox("queued", nil), reads...)
						ctx, cancel := fail(context.Background(), m, reads[len(reads)-1])
						defer cancel()
						if _, err := call(ctx, m, "k"); err == nil {
							t.Error("no error")
						}
						same(t, len(changes(m.seen)), 1)
					})
				})
			}
		}
	}
}

// GetOrCreateSandbox keeps also a first start with a key.
func TestGetOrCreateWithAKeyNeverDeletes(t *testing.T) {
	for _, state := range []string{"queued", "starting", "pausing", "stopping"} {
		for failure, fail := range failures {
			withClock(t, func(t *testing.T) {
				m := newMaking(t, sandbox(state, nil), sandbox(state, nil))
				m.fake.answer = func(prior func(seen) reply) func(seen) reply {
					return func(r seen) reply {
						if r.Path == "/v2/sandboxes/web" {
							return refusal(404, "not_found", nil)
						}
						return prior(r)
					}
				}(m.fake.answer)
				ctx, cancel := fail(context.Background(), m, sandbox(state, nil))
				defer cancel()
				if _, _, err := m.GetOrCreateSandbox(ctx, "web", heaven.SandboxOptions{IdempotencyKey: "k"}); err == nil {
					t.Error(state, failure, "no error")
				}
				same(t, changes(m.seen), []string{"POST /v2/sandboxes"})
			})
		}
	}
}

// A start that never got anywhere is deleted once, with the caller's key or
// without. It could go on later and cost money.
func TestUnusedFirstStartIsDeleted(t *testing.T) {
	for _, key := range []string{"k", ""} {
		for _, state := range []string{"queued", "starting"} {
			for failure, fail := range failures {
				for how, call := range makes {
					t.Run(how+"/"+state+"/"+failure+"/"+key, func(t *testing.T) {
						withClock(t, func(t *testing.T) {
							m := newMaking(t, sandbox("queued", nil), sandbox("queued", nil), sandbox(state, nil))
							ctx, cancel := fail(context.Background(), m, sandbox(state, nil))
							defer cancel()
							box, err := call(ctx, m, key)
							if err == nil || box.ID != "s" || ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
								t.Error(box, err)
							}
							sent := changes(m.seen)
							if len(sent) != 2 || sent[1] != "DELETE /v2/sandboxes/s" {
								t.Error(sent)
							}
						})
					})
				}
			}
		}
	}
}
