package heaven_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// reader is a command with open input, which takes it as Heaven's guest
// does: it skips what it has, takes nothing after a gap, and says how much it
// has in all.
type reader struct {
	got    []byte
	closed bool
	ended  bool                      // Heaven only repeats the offset then.
	room   func() int                // How much it reads during one request.
	fault  func(n int) (reply, bool) // What becomes of the answer to request n.
	parts  []part
}

type part struct {
	Offset int64
	Data   []byte
	End    bool
}

func (c *reader) answer(t *testing.T, r seen) reply {
	switch {
	case r.Method == "GET" && r.Path == "/v2/sandboxes/s":
		return sandbox("running", nil)
	case r.Path == "/v2/sandboxes/s/exec", r.Path == "/v2/sandboxes/s/jobs/j":
		return job("running", nil)
	case r.line() != "POST /v2/sandboxes/s/jobs/j/input":
		return refusal(500, "not_scripted", nil)
	}
	var p part
	var form map[string]any
	if json.Unmarshal([]byte(r.Body), &p) != nil || json.Unmarshal([]byte(r.Body), &form) != nil || len(form) != 3 || form["data"] == nil || len(p.Data) > 512<<10 || r.Key != "" {
		t.Errorf("not an input request: %.200s", r.Body)
	}
	c.parts = append(c.parts, p)
	if c.ended {
		return answer(200, fields{"sandbox": "s", "job": "j", "offset": p.Offset, "closed": true}, nil)
	}
	if skip := int64(len(c.got)) - p.Offset; !c.closed && skip >= 0 {
		more := p.Data[min(skip, int64(len(p.Data))):]
		all := len(more)
		if c.room != nil {
			more = more[:min(len(more), c.room())]
		}
		c.got = append(c.got, more...)
		c.closed = p.End && len(more) == all
	}
	if c.fault != nil {
		if a, ok := c.fault(len(c.parts)); ok {
			return a
		}
	}
	return answer(200, fields{"sandbox": "s", "job": "j", "offset": len(c.got), "closed": c.closed}, nil)
}

func (c *reader) start(t *testing.T, opts heaven.SandboxExecOptions) (*fake, heaven.SandboxJob) {
	t.Helper()
	f := serve(t, func(r seen) reply { return c.answer(t, r) })
	opts.Detached, opts.StdinOpen = true, true
	job, err := running(t, f).Exec(context.Background(), "cat", opts)
	if err != nil {
		t.Fatal(err)
	}
	return f, job
}

func random(n int) []byte {
	data := make([]byte, n)
	rand.New(rand.NewSource(1)).Read(data)
	return data
}

func TestExecOpensStdin(t *testing.T) {
	for _, c := range []struct {
		opts heaven.SandboxExecOptions
		body string
	}{
		{heaven.SandboxExecOptions{}, `{"command":"cat","stdin_open":true}`},
		{heaven.SandboxExecOptions{StdinTimeoutSeconds: 120}, `{"command":"cat","stdin_open":true,"stdin_timeout_seconds":120}`},
	} {
		f, _ := new(reader).start(t, c.opts)
		sameJSON(t, f.seen[1].Body, c.body)
	}
	f := script(t, sandbox("running", nil))
	box := running(t, f)
	for _, opts := range []heaven.SandboxExecOptions{
		{StdinOpen: true},
		{Detached: true, StdinTimeoutSeconds: 5},
		// Input comes with the command or while it runs, never both.
		{Detached: true, StdinOpen: true, Stdin: []byte("first")},
		{Detached: true, StdinOpen: true, Stdin: []byte{}},
	} {
		if _, err := box.Exec(context.Background(), "cat", opts); err == nil {
			t.Errorf("sent %+v", opts)
		}
		if _, err := box.Stop(context.Background(), opts); err == nil {
			t.Errorf("stopped with %+v", opts)
		}
	}
	same(t, len(f.seen), 1)
}

// A sandbox from before open input refuses it. The SDK never runs the
// command in another way by itself.
func TestOpenStdinHasNoFallback(t *testing.T) {
	for _, refused := range []reply{refusal(409, "sandbox_outdated", nil), refusal(400, "invalid_request", fields{"field": "stdin_open", "message": "Unknown field."})} {
		f := script(t, sandbox("running", nil), refused)
		_, err := running(t, f).Exec(context.Background(), "cat", heaven.SandboxExecOptions{Detached: true, StdinOpen: true, IdempotencyKey: "k"})
		if e := apiError(t, err); e.IdempotencyKey != "k" || e.Status == 400 && e.Field != "stdin_open" || len(f.seen) != 2 {
			t.Fatal(e, lines(f.seen))
		}
	}
	// A lost answer: the same request finds the same command.
	withClock(t, func(t *testing.T) {
		f := script(t, sandbox("running", nil), reply{}, job("running", nil))
		if _, err := running(t, f).Exec(context.Background(), "cat", heaven.SandboxExecOptions{Detached: true, StdinOpen: true}); err != nil {
			t.Fatal(err)
		}
		same(t, []string{f.seen[1].Key, f.seen[1].Body}, []string{f.seen[2].Key, f.seen[2].Body})
	})
}

func TestStdinArrivesOnceAndInOrder(t *testing.T) {
	data := random(1<<20 + 300<<10)
	for name, c := range map[string]*reader{
		"at once":       {},
		"slow reader":   {room: func() int { return 200_000 }},
		"lost answers":  {fault: func(n int) (reply, bool) { return faults[n%len(faults)], n%3 != 0 }},
		"slow and lost": {room: func() int { return 300_000 }, fault: func(n int) (reply, bool) { return reply{}, n%2 == 0 }},
	} {
		t.Run(name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				f, job := c.start(t, heaven.SandboxExecOptions{})
				in := job.StdinWriter(context.Background())
				if n, err := io.Copy(in, bytes.NewReader(data)); err != nil || n != int64(len(data)) {
					t.Fatal(n, err)
				}
				if c.closed {
					t.Fatal("ended before Close")
				}
				for range 2 { // Closing twice sends the end once.
					if err := in.Close(); err != nil || !c.closed {
						t.Fatal(err, c.closed)
					}
				}
				if !bytes.Equal(c.got, data) {
					t.Fatalf("the command read %d bytes, not the %d sent", len(c.got), len(data))
				}
				same(t, c.parts[0].Offset, int64(0))
				execs := 0
				for _, line := range changes(f.seen) {
					if strings.HasSuffix(line, "/exec") {
						execs++
					}
				}
				same(t, execs, 1)
			})
		})
	}
}

// A repeat after a lost answer is the same request, byte for byte.
func TestStdinRepeatsTheSameRequest(t *testing.T) {
	withClock(t, func(t *testing.T) {
		c := &reader{fault: func(n int) (reply, bool) { return reply{}, n < 3 }}
		f, job := c.start(t, heaven.SandboxExecOptions{})
		if n, err := job.WriteStdin(context.Background(), []byte("abc")); n != 3 || err != nil {
			t.Fatal(n, err)
		}
		sameJSON(t, f.seen[2].Body, `{"offset":0,"data":"YWJj","end":false}`)
		for _, r := range f.seen[2:] {
			same(t, r.Body, f.seen[2].Body)
		}
		same(t, len(f.seen), 5)
		same(t, string(c.got), "abc")
	})
}

// A command that does not read slows the writer down until ctx ends.
func TestStdinWaitsForTheReader(t *testing.T) {
	withClock(t, func(t *testing.T) {
		room := 2
		c := &reader{room: func() int { return room }}
		_, job := c.start(t, heaven.SandboxExecOptions{})
		c.room = func() int { n := room; room = 0; return n }
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		n, err := job.WriteStdin(ctx, []byte("abcdef"))
		if n != 2 || err != context.DeadlineExceeded || len(c.parts) > 45 {
			t.Fatal(n, err, len(c.parts))
		}
		room = 100
		if n, err := job.WriteStdin(context.Background(), []byte("cdef")); n != 4 || err != nil || string(c.got) != "abcdef" {
			t.Fatal(n, err, string(c.got))
		}
	})
}

// When it is not known what arrived, only the same bytes may follow, and the
// input cannot be closed as if it were complete.
func TestStdinAfterAFailedWrite(t *testing.T) {
	withClock(t, func(t *testing.T) {
		down := true
		c := &reader{room: func() int { return 4 }, fault: func(int) (reply, bool) { return hang, down }}
		_, job := c.start(t, heaven.SandboxExecOptions{})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		data := []byte("abcdefgh")
		n, err := job.WriteStdin(ctx, data)
		if n != 0 || err != context.DeadlineExceeded || string(c.got) != "abcd" {
			t.Fatal(n, err, string(c.got))
		}
		down = false
		sent := len(c.parts)
		if n, err := job.WriteStdin(context.Background(), []byte("other")); n != 0 || err == nil {
			t.Fatal(n, err)
		}
		if err := job.CloseStdin(context.Background()); err == nil {
			t.Fatal("closed an input that is not complete")
		}
		if _, err := job.WriteStdin(ctx, data); err != context.DeadlineExceeded {
			t.Fatal(err)
		}
		same(t, len(c.parts), sent)
		// Neither a status nor an empty write settles what became of the rest.
		at, err := job.StdinStatus(context.Background())
		if err != nil || at.Offset != 4 {
			t.Fatal(at, err)
		}
		job.WriteStdin(context.Background(), nil)
		_, moved := job.WriteStdinAt(context.Background(), nil, 4)
		_, other := job.WriteStdin(context.Background(), []byte("other"))
		_, otherAt := job.WriteStdinAt(context.Background(), []byte("other"), 4)
		for _, err := range []error{moved, other, otherAt, job.CloseStdin(context.Background())} {
			if e := apiError(t, err); e.Code != "stdin_conflict" || e.Job != "j" || !strings.HasSuffix(err.Error(), "Nothing was sent") {
				t.Fatal(err)
			}
		}
		same(t, len(c.parts), sent+1)
		// The rest may come in pieces of another size.
		for _, piece := range []string{"ab", "cde", "fghi"} {
			if n, err := job.WriteStdin(context.Background(), []byte(piece)); n != len(piece) || err != nil {
				t.Fatal(n, err)
			}
		}
		if err := job.CloseStdin(context.Background()); err != nil || string(c.got) != "abcdefghi" || !c.closed {
			t.Fatal(err, string(c.got), c.closed)
		}
	})

	// A refusal comes back at once, with the job that it is about.
	f := script(t, sandbox("running", nil), job("running", nil), refusal(409, "wrong_state", fields{"state": "paused"}))
	started, _ := running(t, f).Exec(context.Background(), "cat", heaven.SandboxExecOptions{Detached: true, StdinOpen: true})
	n, err := started.WriteStdin(context.Background(), []byte("abc"))
	if e := apiError(t, err); n != 0 || e.Code != "wrong_state" || e.State != "paused" || e.Job != "j" {
		t.Fatal(n, e)
	}
}

func TestWritersTakeTurns(t *testing.T) {
	c := &reader{room: func() int { return 7 }}
	_, started := c.start(t, heaven.SandboxExecOptions{})
	copied := started
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			from := started
			if i%2 == 0 {
				from = copied
			}
			if _, err := from.WriteStdin(context.Background(), []byte(strings.Repeat(string(rune('a'+i)), 50))); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	for i := range 8 {
		if letter := string(rune('a' + i)); !strings.Contains(string(c.got), strings.Repeat(letter, 50)) {
			t.Errorf("the write of %s was mixed with others: %s", letter, c.got)
		}
	}
	same(t, len(c.got), 400)

	// Waiting for the turn ends with ctx.
	withClock(t, func(t *testing.T) {
		c := &reader{room: func() int { return 0 }}
		_, job := c.start(t, heaven.SandboxExecOptions{})
		long, stop := context.WithTimeout(context.Background(), time.Minute)
		defer stop()
		done := make(chan error)
		go func() { _, err := job.WriteStdin(long, []byte("a")); done <- err }()
		time.Sleep(time.Second)
		short, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := job.CloseStdin(short); err != context.DeadlineExceeded {
			t.Error(err)
		}
		if err := <-done; err != context.DeadlineExceeded {
			t.Error(err)
		}
	})
}

// The answer about a command that takes no more says nothing certain about
// what arrived, so no byte of the last write counts and closing fails too.
func TestStdinThatTheCommandClosed(t *testing.T) {
	for name, end := range map[string]func(*reader){
		"ended":      func(c *reader) { c.ended = true },
		"head -c 2":  func(c *reader) { c.fault = closedAt(5) },
		"all of it?": func(c *reader) { c.fault = closedAt(6) },
	} {
		t.Run(name, func(t *testing.T) {
			c := &reader{}
			_, job := c.start(t, heaven.SandboxExecOptions{})
			if n, err := job.WriteStdin(context.Background(), []byte("abc")); n != 3 || err != nil {
				t.Fatal(n, err)
			}
			end(c)
			for _, data := range []string{"def", "other"} {
				n, err := job.WriteStdin(context.Background(), []byte(data))
				if e := apiError(t, err); n != 0 || e.Code != "stdin_closed" || e.Job != "j" || !errors.Is(err, io.ErrClosedPipe) {
					t.Fatal(n, err)
				}
			}
			if err := job.CloseStdin(context.Background()); !errors.Is(err, io.ErrClosedPipe) {
				t.Fatal(err)
			}
			at, err := job.StdinStatus(context.Background())
			if err != nil || at != (heaven.SandboxStdin{Offset: 3, Closed: true}) {
				t.Fatal(at, err)
			}
			same(t, len(c.parts), 2)
		})
	}

	// Closing is fine if all arrived before the command ended.
	c := &reader{}
	_, job := c.start(t, heaven.SandboxExecOptions{})
	job.WriteStdin(context.Background(), []byte("abc"))
	c.ended = true
	if err := job.CloseStdin(context.Background()); err != nil {
		t.Fatal(err)
	}

	// A new process cannot learn what an ended command got.
	c = &reader{got: []byte("abc"), ended: true}
	f, _ := c.start(t, heaven.SandboxExecOptions{})
	found, _ := f.GetJob(context.Background(), heaven.SandboxJobReference{Sandbox: "s", Job: "j"})
	_, at := found.WriteStdinAt(context.Background(), []byte("abc"), 0)
	_, next := found.WriteStdin(context.Background(), []byte("abc"))
	for _, err := range []error{at, next} {
		same(t, apiError(t, err).Code, "stdin_closed")
	}
}

func inputAnswer(offset int, closed bool) reply {
	return answer(200, fields{"sandbox": "s", "job": "j", "offset": offset, "closed": closed}, nil)
}

func closedAt(offset int) func(int) (reply, bool) {
	return func(int) (reply, bool) { return inputAnswer(offset, true), true }
}

// again finds a command that has input already, as another process does: by
// its reference, or with the same exec and key.
func again(t *testing.T, c *reader) map[string]heaven.SandboxJob {
	f, replayed := c.start(t, heaven.SandboxExecOptions{IdempotencyKey: "j"})
	found, err := f.GetJob(context.Background(), heaven.SandboxJobReference{Sandbox: "s", Job: "j"})
	if err != nil {
		t.Fatal(err)
	}
	return map[string]heaven.SandboxJob{"reference": found, "replay": replayed}
}

func TestStdinOfACommandThatMayExist(t *testing.T) {
	ctx := context.Background()
	for _, how := range []string{"reference", "replay"} {
		t.Run(how, func(t *testing.T) {
			// Nothing arrived yet: the write goes on at the start.
			c := &reader{}
			if n, err := again(t, c)[how].WriteStdin(ctx, []byte("ab")); n != 2 || err != nil || string(c.got) != "ab" {
				t.Fatal(n, err)
			}
			same(t, len(c.parts), 2)

			// It has input: neither a write nor the end may guess whose.
			c = &reader{got: []byte("abc")}
			job := again(t, c)[how]
			n, write := job.WriteStdin(ctx, []byte("abcdef"))
			closed := job.CloseStdin(ctx)
			for _, err := range []error{write, closed} {
				if e := apiError(t, err); n != 0 || e.Code != "stdin_offset" || !strings.Contains(e.Message, "3 bytes") {
					t.Fatal(n, err)
				}
			}
			if at, err := job.StdinStatus(ctx); err != nil || at != (heaven.SandboxStdin{Offset: 3}) {
				t.Fatal(at, err)
			}
			if _, err := job.WriteStdin(ctx, []byte("abcdef")); apiError(t, err).Code != "stdin_offset" {
				t.Fatal("a status chose where to go on", err)
			}
			// Past what it has, bytes would be missing.
			if n, err := job.WriteStdinAt(ctx, []byte("f"), 5); n != 0 || apiError(t, err).Code != "stdin_offset" {
				t.Fatal(n, err)
			}
			for _, p := range c.parts {
				if len(p.Data) != 0 || p.End {
					t.Fatal("sent", p)
				}
			}

			// The same input from its start, in pieces.
			if n, err := job.WriteStdinAt(ctx, []byte("ab"), 0); n != 2 || err != nil {
				t.Fatal(n, err)
			}
			if err := job.CloseStdin(ctx); apiError(t, err).Code != "stdin_offset" {
				t.Fatal("closed before the repeat was complete", err)
			}
			for _, piece := range []string{"cd", "ef"} {
				if n, err := job.WriteStdin(ctx, []byte(piece)); n != 2 || err != nil {
					t.Fatal(n, err)
				}
			}
			if err := job.CloseStdin(ctx); err != nil || string(c.got) != "abcdef" || !c.closed {
				t.Fatal(err, string(c.got))
			}

			// Only what follows, through a writer.
			c = &reader{got: []byte("abc")}
			job = again(t, c)[how]
			at, err := job.StdinStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := job.WriteStdinAt(ctx, nil, at.Offset); err != nil {
				t.Fatal(err)
			}
			in := job.StdinWriter(ctx)
			if _, err := io.WriteString(in, "def"); err != nil {
				t.Fatal(err)
			}
			if err := in.Close(); err != nil || string(c.got) != "abcdef" || !c.closed {
				t.Fatal(err, string(c.got))
			}

			// All of it arrived before, and only the end did not.
			c = &reader{got: []byte("abc")}
			job = again(t, c)[how]
			if _, err := job.WriteStdinAt(ctx, nil, 3); err != nil {
				t.Fatal(err)
			}
			if err := job.CloseStdin(ctx); err != nil || !c.closed {
				t.Fatal(err)
			}
		})
	}
}

// Input that someone else wrote never counts as the caller's.
func TestStdinFromSomeoneElse(t *testing.T) {
	ctx := context.Background()
	c := &reader{}
	_, job := c.start(t, heaven.SandboxExecOptions{})
	if _, err := job.WriteStdin(ctx, []byte("ab")); err != nil {
		t.Fatal(err)
	}
	c.got = append(c.got, "others"...)
	n, write := job.WriteStdin(ctx, []byte("cd"))
	if e := apiError(t, write); n != 0 || e.Code != "stdin_conflict" || !strings.Contains(e.Message, "WriteStdinAt") || !strings.Contains(e.Message, "at 8 after") {
		t.Fatal(n, write)
	}
	if err := job.CloseStdin(ctx); apiError(t, err).Code != "stdin_conflict" || c.closed {
		t.Fatal(err)
	}
	// The way on that the error names works.
	if n, err := job.WriteStdinAt(ctx, []byte("cd"), 8); n != 2 || err != nil || string(c.got) != "abotherscd" {
		t.Fatal(n, err, string(c.got))
	}

	c = &reader{}
	_, job = c.start(t, heaven.SandboxExecOptions{})
	c.got = []byte("others")
	job.StdinStatus(ctx)
	n, write = job.WriteStdin(ctx, []byte("cd"))
	closed := job.CloseStdin(ctx)
	if n != 0 || apiError(t, write).Code != "stdin_offset" || apiError(t, closed).Code != "stdin_offset" || len(c.parts) != 1 {
		t.Fatal(n, write, closed)
	}
	if n, err := job.WriteStdinAt(ctx, []byte("cd"), 6); n != 2 || err != nil || string(c.got) != "otherscd" {
		t.Fatal(n, err, string(c.got))
	}
}

// Closing goes on until Heaven says that the input is closed.
func TestCloseStdinWaitsUntilItIsClosed(t *testing.T) {
	withClock(t, func(t *testing.T) {
		open := inputAnswer(0, false)
		c := &reader{fault: func(n int) (reply, bool) { return open, n < 6 }}
		f, job := c.start(t, heaven.SandboxExecOptions{})
		if err := job.CloseStdin(context.Background()); err != nil || len(c.parts) != 6 {
			t.Fatal(err, len(c.parts))
		}
		for i := range 4 {
			if waited := f.seen[i+3].At.Sub(f.seen[i+2].At); waited < 100*time.Millisecond || waited > 500*time.Millisecond {
				t.Error("waited", waited)
			}
		}

		c = &reader{fault: func(int) (reply, bool) { return open, true }}
		_, job = c.start(t, heaven.SandboxExecOptions{})
		began := time.Now()
		if err := job.CloseStdin(context.Background()); apiError(t, err).Code != "no_answer" || time.Since(began) > 6*time.Minute {
			t.Fatal(err, time.Since(began))
		}
	})
}

// Input that stops arriving cancels the command, and its exit code can still
// be 0. The state says that it did not do all of its work.
func TestStdinTimeoutShowsInTheState(t *testing.T) {
	for _, code := range []int{143, 0} {
		f := script(t, sandbox("running", nil), job("running", nil), job("cancelled", fields{"exit_code": code, "stderr": "Heaven cancelled the command because its input stopped arriving.\n"}))
		started, err := running(t, f).Exec(context.Background(), "cat", heaven.SandboxExecOptions{Detached: true, StdinOpen: true, StdinTimeoutSeconds: 1})
		if err != nil {
			t.Fatal(err)
		}
		done, err := started.Wait(context.Background())
		if err != nil || done.State != "cancelled" || *done.ExitCode != code {
			t.Fatal(done, err)
		}
	}
}

// A wait and a stream give back the command with the same open input.
func TestReadsKeepTheOpenStdin(t *testing.T) {
	c := &reader{}
	f, started := c.start(t, heaven.SandboxExecOptions{})
	f.answer = func(prior func(seen) reply) func(seen) reply {
		return func(r seen) reply {
			if strings.HasSuffix(r.Path, "/logs") {
				return job("running", fields{"stdout": "x", "next": "1"})
			}
			return prior(r)
		}
	}(f.answer)
	if _, err := started.WriteStdin(context.Background(), []byte("a")); err != nil {
		t.Fatal(err)
	}
	for chunk, err := range started.Stream(context.Background(), "") {
		if err == nil {
			_, err = chunk.WriteStdin(context.Background(), []byte("b"))
		}
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	if _, err := started.WriteStdin(context.Background(), []byte("c")); err != nil {
		t.Fatal(err)
	}
	same(t, string(c.got), "abc")
	same(t, len(c.parts), 3) // None had to ask where to go on.
}

func TestUnreadableStdinAnswers(t *testing.T) {
	for _, body := range []string{`{}`, `{"sandbox":"s","job":"j","offset":3}`, `{"sandbox":"s","job":"j","closed":true}`, `{"sandbox":"s","job":"j","offset":null,"closed":false}`,
		`{"sandbox":"s","job":"j","offset":-1,"closed":false}`, `{"sandbox":"s","job":"other","offset":3,"closed":false}`, `{"sandbox":"s","offset":3,"closed":false}`} {
		c := &reader{fault: func(int) (reply, bool) { return reply{200, body}, true }}
		_, job := c.start(t, heaven.SandboxExecOptions{})
		n, err := job.WriteStdin(context.Background(), []byte("abc"))
		if e := apiError(t, err); n != 0 || e.Code != "no_answer" || e.Job != "j" {
			t.Error(body, n, err)
		}
	}
	// What a command has never becomes less.
	n := 0
	c := &reader{fault: func(int) (reply, bool) {
		n++
		return inputAnswer(3-n, false), true
	}}
	_, job := c.start(t, heaven.SandboxExecOptions{})
	if n, err := job.WriteStdin(context.Background(), []byte("abcdef")); n != 2 || apiError(t, err).Code != "no_answer" {
		t.Error(n, err)
	}
}
