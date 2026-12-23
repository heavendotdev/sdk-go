package heaven_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// live holds what the parts of TestLive share.
type live struct {
	ctx    context.Context
	c      *heaven.Client
	p      *proxy
	flight *inflight
	base   string // the proxy's address
	label  map[string]string
	id     string
	local  string
}

func (l *live) run(t *testing.T, box heaven.Sandbox, command string) string {
	t.Helper()
	job, err := box.Exec(l.ctx, command, heaven.SandboxExecOptions{})
	if err != nil || job.ExitCode == nil || *job.ExitCode != 0 {
		t.Fatalf("%s: %v %+v", command, err, job)
	}
	return job.Stdout
}

func (l *live) remove(t *testing.T, box heaven.Sandbox) {
	if box.ID == "" {
		return
	}
	cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if _, err := box.Delete(cleanup, heaven.SandboxChange{}); err != nil {
		t.Error("delete", box.ID, err)
	}
}

// inflight counts the SDK's requests that have not ended, so a copy can be
// shown to leave none behind.
type inflight struct {
	base http.RoundTripper
	n    atomic.Int64
}

func (f *inflight) RoundTrip(r *http.Request) (*http.Response, error) {
	f.n.Add(1)
	resp, err := f.base.RoundTrip(r)
	if err != nil {
		f.n.Add(-1)
		return nil, err
	}
	resp.Body = &countedBody{ReadCloser: resp.Body, done: func() { f.n.Add(-1) }}
	return resp, nil
}

type countedBody struct {
	io.ReadCloser
	once sync.Once
	done func()
}

func (b *countedBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.done)
	return err
}

// counted is seq -w 0 N-1, as a command in the sandbox prints it.
func counted(n int) string {
	var b strings.Builder
	width := len(fmt.Sprint(n - 1))
	for i := range n {
		fmt.Fprintf(&b, "%0*d\n", width, i)
	}
	return b.String()
}

// keptEnds checks output that was too long to keep whole: it is the start of
// want and its end, with one part missing between them.
func keptEnds(t *testing.T, what, got, want string) {
	t.Helper()
	if len(got) < 7<<20 || len(got) > 9<<20 {
		t.Fatalf("%s: %d bytes kept of %d", what, len(got), len(want))
	}
	head := 0
	for head < len(got) && got[head] == want[head] {
		head++
	}
	// The kept end can begin with bytes that the start also has.
	for tries := 0; head > 0 && tries < 64 && got[head:] != want[len(want)-(len(got)-head):]; tries++ {
		head--
	}
	if head < 2<<20 || got[head:] != want[len(want)-(len(got)-head):] {
		t.Fatalf("%s: not the first %d bytes and the end of the output", what, head)
	}
	t.Logf("%s: the first %d bytes and the last %d of %d", what, head, len(got)-head, len(want))
}

// longOutput runs commands that print 12,000,000 bytes, more than the 8 MiB
// that Heaven keeps of one.
func (l *live) longOutput(box heaven.Sandbox) func(*testing.T) {
	return func(t *testing.T) {
		const lines = 1500000
		command := fmt.Sprintf("seq -w 0 %d", lines-1)
		want := counted(lines)
		l.p.reset()
		job, err := box.Exec(l.ctx, command, heaven.SandboxExecOptions{})
		if err != nil || *job.ExitCode != 0 || !job.Truncated || job.StdoutBytes != int64(len(want)) || job.Stderr != "" {
			t.Fatalf("truncated %v, %d of %d bytes, %v", job.Truncated, len(job.Stdout), job.StdoutBytes, err)
		}
		keptEnds(t, "the result", job.Stdout, want)

		var out strings.Builder
		job, err = box.Exec(l.ctx, command, heaven.SandboxExecOptions{Stdout: &out})
		if err != nil || !job.Truncated || job.Stdout != out.String() {
			t.Fatalf("truncated %v, %d and %d bytes, %v", job.Truncated, len(job.Stdout), out.Len(), err)
		}
		keptEnds(t, "the writer", out.String(), want)

		started, err := box.Exec(l.ctx, command, heaven.SandboxExecOptions{Detached: true})
		if err != nil {
			t.Fatal(err)
		}
		out.Reset()
		cut := 0
		for chunk, err := range started.Stream(l.ctx, "") {
			if err != nil {
				t.Fatal(err)
			}
			if chunk.Truncated {
				cut++
			}
			out.WriteString(chunk.Stdout)
		}
		if cut != 1 {
			t.Errorf("%d chunks say that output is missing", cut)
		}
		keptEnds(t, "the stream", out.String(), want)
		if n := l.p.count("POST /v2/sandboxes/" + box.ID + "/exec"); n != 3 {
			t.Errorf("%d commands sent for 3", n)
		}
	}
}

// limited runs commands with keys of the same project that have fewer
// permissions: HEAVEN_TEST_KEY_RESULT with status, exec and result, as the
// guides suggest, and HEAVEN_TEST_KEY_EXEC with status and exec only. Heaven
// lets result read the logs too, and runs no command without it.
func (l *live) limited(box heaven.Sandbox) func(*testing.T) {
	return func(t *testing.T) {
		with := func(t *testing.T, name string) heaven.Sandbox {
			key := os.Getenv(name)
			if key == "" {
				t.Skip("set " + name)
			}
			c, err := heaven.New(heaven.Config{BaseURL: l.base, APIKey: key, Transport: l.flight})
			if err != nil {
				t.Fatal(err)
			}
			limited, err := c.GetSandbox(l.ctx, box.ID)
			if err != nil {
				t.Fatal(err)
			}
			l.p.reset()
			return limited
		}
		want := counted(300000) // 2,100,000 bytes, more than one answer has
		sent := func() int { return l.p.count("POST /v2/sandboxes/" + box.ID + "/exec") }

		t.Run("result", func(t *testing.T) {
			limited := with(t, "HEAVEN_TEST_KEY_RESULT")
			job, err := limited.Exec(l.ctx, "seq -w 0 299999", heaven.SandboxExecOptions{})
			if err != nil || *job.ExitCode != 0 || job.Truncated || job.Stdout != want {
				t.Fatalf("truncated %v, %d of %d bytes, %v", job.Truncated, len(job.Stdout), job.StdoutBytes, err)
			}
			var out strings.Builder
			job, err = limited.Exec(l.ctx, `for i in 1 2 3; do echo $i; sleep 1; done`, heaven.SandboxExecOptions{Stdout: &out})
			if err != nil || out.String() != "1\n2\n3\n" || job.Stdout != out.String() {
				t.Fatalf("%q %+v %v", out.String(), job, err)
			}
			if sent() != 2 {
				t.Errorf("%d commands sent for 2", sent())
			}
		})

		t.Run("exec only", func(t *testing.T) {
			limited := with(t, "HEAVEN_TEST_KEY_EXEC")
			// Heaven runs a command only for a key that may read its result.
			// The refusal comes before anything runs, and is not sent again.
			marker := "/work/exec-only-" + l.id[:8]
			for _, opts := range []heaven.SandboxExecOptions{{}, {Stdout: io.Discard}} {
				l.p.reset()
				job, err := limited.Exec(l.ctx, "touch "+marker, opts)
				var api *heaven.APIError
				if !errors.As(err, &api) || api.Status < 400 || api.Status >= 500 || job.ID != "" {
					t.Fatal(job, err)
				}
				t.Logf("a key without result: %d %s", api.Status, api.Code)
				if sent() != 1 {
					t.Errorf("%d commands sent for 1", sent())
				}
			}
			if got := l.run(t, box, "test -e "+marker+" && echo ran || echo none"); got != "none\n" {
				t.Error("a refused command ran")
			}
		})
	}
}

// splitNames downloads a folder whose long ASCII names the sandbox's tar
// writer splits between the USTAR prefix and name fields.
func (l *live) splitNames(box heaven.Sandbox) func(*testing.T) {
	return func(t *testing.T) {
		a, c := strings.Repeat("a", 60)+"/"+strings.Repeat("b", 60), strings.Repeat("c", 60)+"/"+strings.Repeat("d", 60)
		g, j := strings.Repeat("g", 100)+"/"+strings.Repeat("h", 100), strings.Repeat("j", 90)
		files := [][3]string{
			{a + "/" + strings.Repeat("e", 99), "644", "long name part"},
			{a + "/same.txt", "644", "under a"},
			{c + "/same.txt", "755", "under c"},
			{strings.Repeat("f", 100), "644", "exactly 100"},
			{g + "/" + strings.Repeat("i", 60), "644", "pax long"},
			{j + "/\u00e9\u00e9\u00e9.txt", "644", "pax unicode"},
			{"short.txt", "644", "short"},
			{"sub/precise.txt", "600", "precise"},
		}
		links := [][2]string{{a + "/link", "same.txt"}, {"longlink", "../" + strings.Repeat("k", 120)}}
		want := filepath.Join(l.local, "split-want")
		var script strings.Builder
		script.WriteString("set -e; rm -rf /work/split; mkdir /work/split; cd /work/split\n")
		for _, f := range files {
			fmt.Fprintf(&script, "mkdir -p '%s'; printf %%s '%s' > '%s'; chmod %s '%s'\n", filepath.Dir(f[0]), f[2], f[0], f[1], f[0])
			var mode os.FileMode
			fmt.Sscanf(f[1], "%o", &mode)
			write(t, filepath.Join(want, f[0]), f[2], mode)
		}
		for _, link := range links {
			fmt.Fprintf(&script, "ln -s '%s' '%s'\n", link[1], link[0])
			if err := os.Symlink(link[1], filepath.Join(want, link[0])); err != nil {
				t.Fatal(err)
			}
		}
		script.WriteString("find . ! -type l -exec touch -d @1700000000 {} +; touch -d @1700000000.123456 sub/precise.txt\n")
		whole := time.Unix(1700000000, 0)
		err := filepath.WalkDir(want, func(p string, e os.DirEntry, err error) error {
			if err != nil || e.Type()&os.ModeSymlink != 0 {
				return err
			}
			at := whole
			if strings.HasSuffix(p, "precise.txt") {
				at = whole.Add(123456 * time.Microsecond)
			}
			return os.Chtimes(p, at, at)
		})
		if err != nil {
			t.Fatal(err)
		}
		l.run(t, box, script.String())
		got := filepath.Join(l.local, "split")
		copied, err := box.Download(l.ctx, "/work/split", got)
		if err != nil || copied.Files != int64(len(files)+len(links)) || len(copied.Skipped) != 0 {
			t.Fatal(copied, err)
		}
		same(t, timedTree(t, got), timedTree(t, want))
	}
}

// copies makes 20 uploads and 20 downloads in a row on one sandbox, with
// interrupted copies and lost answers among them. Each leaves no request
// running, and each copy commits once.
func (l *live) copies(box heaven.Sandbox) func(*testing.T) {
	return func(t *testing.T) {
		source := filepath.Join(l.local, "repeat")
		data := make([]byte, 1<<20+300<<10) // three chunks that do not compress
		rand.Read(data)
		write(t, filepath.Join(source, "data.bin"), string(data), 0o644)
		write(t, filepath.Join(source, "dir", "note.txt"), "note", 0o600)
		if err := os.Symlink("dir/note.txt", filepath.Join(source, "link")); err != nil {
			t.Fatal(err)
		}
		transfer := func(step string, offset bool) func(*http.Request) bool {
			return func(r *http.Request) bool {
				body := l.p.body(r)
				return strings.HasSuffix(r.URL.Path, "/transfer") && strings.Contains(body, `"step":"`+step+`"`) && (!offset || strings.Contains(body, `"offset":`))
			}
		}
		left := func(t *testing.T, what string) {
			t.Helper()
			if n := l.flight.n.Load(); n != 0 {
				t.Fatalf("%s left %d requests running", what, n)
			}
		}
		want := tree(t, source)
		for i := range 20 {
			remote := fmt.Sprintf("/work/repeat/%02d", i)
			back := filepath.Join(l.local, "repeat-back", fmt.Sprint(i))
			if i%5 == 1 {
				l.p.reset()
				cut, cancel := context.WithCancel(l.ctx)
				l.p.before(transfer("chunk", true), cancel)
				_, err := box.Upload(cut, source, remote)
				cancel()
				if !errors.Is(err, context.Canceled) {
					t.Fatal(i, "an interrupted upload:", err)
				}
				left(t, "an interrupted upload")
				if got := l.run(t, box, "test -e "+remote+" && echo there || echo none"); got != "none\n" {
					t.Fatal(i, "the interrupted upload left", got)
				}
			}
			l.p.reset()
			if i%5 == 3 {
				l.p.lose(1, transfer("chunk", true))
				l.p.lose(1, transfer("commit", false))
			}
			sent, err := box.Upload(l.ctx, source, remote)
			if err != nil || sent.Files != 3 {
				t.Fatal(i, sent, err)
			}
			left(t, "an upload")
			if i%5 == 3 && l.p.losses() != 2 {
				t.Errorf("%d: %d answers lost", i, l.p.losses())
			}
			if i%5 == 4 {
				l.p.reset()
				cut, cancel := context.WithCancel(l.ctx)
				l.p.before(transfer("chunk", true), cancel)
				_, err := box.Download(cut, remote, back)
				cancel()
				if !errors.Is(err, context.Canceled) {
					t.Fatal(i, "an interrupted download:", err)
				}
				left(t, "an interrupted download")
				if _, err := os.Lstat(back); err == nil {
					t.Fatal(i, "the interrupted download left files")
				}
			}
			l.p.reset()
			if i%5 == 0 {
				l.p.lose(1, transfer("chunk", true))
			}
			got, err := box.Download(l.ctx, remote, back)
			if err != nil || got.Files != 3 {
				t.Fatal(i, got, err)
			}
			left(t, "a download")
			same(t, tree(t, back), want)
		}
		if parts, _ := filepath.Glob(filepath.Join(l.local, "repeat-back", ".heaven-*")); len(parts) != 0 {
			t.Error(parts)
		}
		sums := l.run(t, box, `cd /work/repeat && for d in *; do sha256sum < $d/data.bin; done | sort | uniq -c | awk '{print $1}'; ls | wc -l`)
		if sums != "20\n20\n" {
			t.Errorf("in the sandbox: %q", sums)
		}
	}
}

// forkLabels forks a stopped sandbox without labels, with none and with its
// own, through a lost answer.
func (l *live) forkLabels(stopped heaven.Sandbox) func(*testing.T) {
	return func(t *testing.T) {
		before, err := l.c.GetSandbox(l.ctx, stopped.ID)
		if err != nil {
			t.Fatal(err)
		}
		forks := func(r *http.Request) bool { return r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/fork") }
		l.p.reset()
		omitted, err := stopped.Fork(l.ctx, heaven.SandboxForkOptions{})
		t.Cleanup(func() { l.remove(t, omitted) })
		if err != nil || len(omitted.Labels) != 0 || strings.Contains(l.p.log(), `"labels"`) {
			t.Fatal("without labels:", omitted.Labels, err, l.p.log())
		}
		l.p.reset()
		empty, err := stopped.Fork(l.ctx, heaven.SandboxForkOptions{Labels: map[string]string{}})
		t.Cleanup(func() { l.remove(t, empty) })
		if err != nil || len(empty.Labels) != 0 || !strings.Contains(l.p.log(), `"labels":{}`) {
			t.Fatal("with none:", empty.Labels, err, l.p.log())
		}

		own := map[string]string{"sdk-go-live": l.id[:12], "role": "copy"}
		key := "fork-labels-" + l.id
		l.p.reset()
		l.p.lose(1, forks)
		labelled, err := stopped.Fork(l.ctx, heaven.SandboxForkOptions{Labels: own, QueueTimeoutSeconds: 600, IdempotencyKey: key})
		t.Cleanup(func() { l.remove(t, labelled) })
		if err != nil || labelled.State != "running" || !equal(labelled.Labels, own) || l.p.losses() != 1 || l.p.count("/fork") != 2 {
			t.Fatal("with its own:", labelled, err, l.p.log())
		}
		again, err := stopped.Fork(l.ctx, heaven.SandboxForkOptions{Labels: own, QueueTimeoutSeconds: 600, IdempotencyKey: key})
		if err != nil || again.ID != labelled.ID {
			t.Fatal("a repeated fork made another copy:", again, err)
		}
		found, err := l.c.ListSandboxes(l.ctx, heaven.SandboxListOptions{Labels: map[string]string{"role": "copy"}})
		if err != nil || len(found) != 1 || found[0].ID != labelled.ID {
			t.Fatal("the label finds", found, err)
		}

		// Heaven copies the original's labels, with changes, through a lost
		// answer.
		copies := map[string]string{"role": "copied", "sdk-go-live": ""}
		want := map[string]string{"role": "copied"}
		for name, value := range before.Labels {
			if name != "sdk-go-live" {
				want[name] = value
			}
		}
		key = "fork-copy-labels-" + l.id
		l.p.reset()
		l.p.lose(1, forks)
		copied, err := stopped.Fork(l.ctx, heaven.SandboxForkOptions{CopyLabels: true, Labels: copies, IdempotencyKey: key})
		t.Cleanup(func() { l.remove(t, copied) })
		if err != nil || !equal(copied.Labels, want) || l.p.count("/fork") != 2 {
			t.Fatal("copied labels:", copied, err, l.p.log())
		}
		// A repeat sends the same request and finds the same copy.
		again, err = stopped.Fork(l.ctx, heaven.SandboxForkOptions{CopyLabels: true, Labels: copies, IdempotencyKey: key})
		if err != nil || again.ID != copied.ID || !equal(again.Labels, want) {
			t.Fatal("a repeat:", again, err)
		}
		sent := l.p.find("POST", "/v2/sandboxes/"+stopped.ID+"/fork")
		if len(sent) != 3 {
			t.Fatal("a fork, the one after its lost answer and a repeat:", l.p.log())
		}
		for _, fork := range sent {
			if fork.key != key {
				t.Errorf("a fork went with the key %q", fork.key)
			}
			sameJSON(t, fork.body, `{"source_run":"`+stopped.Run+`","labels":{"role":"copied","sdk-go-live":""},"copy_labels":true}`)
		}
		after, err := l.c.GetSandbox(l.ctx, stopped.ID)
		if err != nil || !equal(after.Labels, before.Labels) || after.State != "stopped" {
			t.Fatal("the original changed:", before.Labels, after, err)
		}
	}
}

// expired is a start that Heaven ended because no room came free in time.
func expired(box heaven.Sandbox, err error) bool {
	var api *heaven.APIError
	return errors.As(err, &api) && api.Code == "sandbox_failed" && box.Reason != nil && box.Reason.Code == "queue_expired"
}

func uncharged(box heaven.Sandbox) bool { return box.Cost == nil || box.Cost.SoFarMicros == 0 }

// queue fills the nodes and then shows that a start waits only as long as
// its deadline, costs nothing and never starts later, unlike one whose
// caller stops waiting.
func (l *live) queue(stopped heaven.Sandbox) func(*testing.T) {
	return func(t *testing.T) {
		// A create with a deadline starts as any other. This one holds a
		// value only in its memory, and pauses.
		asked := time.Now()
		held, err := l.c.CreateSandbox(l.ctx, heaven.SandboxOptions{Size: "small", Labels: l.label, QueueTimeoutSeconds: 600, Detached: true})
		if err != nil || held.State != "queued" || held.QueueExpiresAt == nil {
			t.Fatal("a create with a deadline:", held, err)
		}
		if until := held.QueueExpiresAt.Sub(asked); until < 590*time.Second || until > 610*time.Second {
			t.Error("a create of 600 seconds waits until", held.QueueExpiresAt)
		}
		if held, err = held.Wait(l.ctx); err != nil || held.State != "running" {
			t.Fatal(held, err)
		}
		l.run(t, held, `setsid nohup sh -c 'n=73; while :; do echo $n > /tmp/memory; sleep 1; done' </dev/null >/dev/null 2>&1 &`)
		if held, err = held.Pause(l.ctx, heaven.SandboxChange{}); err != nil {
			t.Fatal(err)
		}

		// Fill the nodes until a start of each size waits past its deadline.
		// Each one runs until its sandbox is deleted, so the nodes must hold
		// all of their memory at once.
		var fillers []heaven.Sandbox
		defer func() {
			for _, box := range fillers {
				l.remove(t, box)
			}
		}()
		for _, size := range []string{"medium", "small"} {
			for i := 0; ; i++ {
				if i == 16 {
					t.Fatal("the nodes did not fill up")
				}
				l.p.reset()
				box, err := l.c.CreateSandbox(l.ctx, heaven.SandboxOptions{Size: size, Labels: l.label, QueueTimeoutSeconds: 15})
				if err == nil {
					fillers = append(fillers, box)
					continue
				}
				if !expired(box, err) || box.State != "failed" || !uncharged(box) || l.p.count("DELETE") != 0 {
					t.Fatal(size, box, err, l.p.log())
				}
				t.Logf("%d sandboxes fill the nodes for %s", len(fillers), size)
				break
			}
		}
		// A node that offers more memory than it has stops some of them.
		for _, box := range fillers {
			if now, err := l.c.GetSandbox(l.ctx, box.ID); err != nil || now.State != "running" {
				t.Fatalf("a sandbox that fills the nodes stopped: %+v %v", now, err)
			}
		}

		// The same create after a lost answer, and again with its key.
		creates := func(r *http.Request) bool { return r.Method == "POST" && r.URL.Path == "/v2/sandboxes" }
		key := "queue-" + l.id
		l.p.reset()
		l.p.lose(1, creates)
		began := time.Now()
		lapsed, err := l.c.CreateSandbox(l.ctx, heaven.SandboxOptions{Size: "small", Labels: l.label, QueueTimeoutSeconds: 10, IdempotencyKey: key})
		if !expired(lapsed, err) || lapsed.State != "failed" || !uncharged(lapsed) || l.p.count("POST /v2/sandboxes {") != 2 || l.p.count("DELETE") != 0 {
			t.Fatal("a create past its deadline:", lapsed, err, l.p.log())
		}
		if waited := time.Since(began); waited < 9*time.Second || waited > 2*time.Minute {
			t.Error("the deadline ended it after", waited)
		}
		repeated, err := l.c.CreateSandbox(l.ctx, heaven.SandboxOptions{Size: "small", Labels: l.label, QueueTimeoutSeconds: 10, IdempotencyKey: key})
		if repeated.ID != lapsed.ID || !expired(repeated, err) {
			t.Fatal("the repeated create:", repeated, err)
		}

		// A caller who stops waiting is not a deadline: the SDK deletes the
		// new sandbox.
		l.p.reset()
		wait, cancel := context.WithTimeout(l.ctx, 5*time.Second)
		abandoned, err := l.c.CreateSandbox(wait, heaven.SandboxOptions{Size: "small", Labels: l.label})
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) || expired(abandoned, err) || l.p.count("DELETE /v2/sandboxes/"+abandoned.ID) != 1 {
			t.Fatal("a caller's deadline:", abandoned, err, l.p.log())
		}

		// Detached keeps the deadline after the caller has gone.
		detached, err := l.c.CreateSandbox(l.ctx, heaven.SandboxOptions{Size: "small", Labels: l.label, QueueTimeoutSeconds: 10, Detached: true})
		if err != nil || detached.State != "queued" || detached.QueueExpiresAt == nil {
			t.Fatal("detached:", detached, err)
		}

		// A start, a resume and a fork past their deadlines keep the save.
		l.p.reset()
		started, err := stopped.Start(l.ctx, heaven.SandboxStartOptions{QueueTimeoutSeconds: 10})
		if !expired(started, err) || started.State != "stopped" {
			t.Fatal("a start past its deadline:", started, err)
		}
		resumed, err := held.Resume(l.ctx, heaven.SandboxStartOptions{QueueTimeoutSeconds: 10})
		if !expired(resumed, err) || resumed.State != "paused" {
			t.Fatal("a resume past its deadline:", resumed, err)
		}
		forked, err := stopped.Fork(l.ctx, heaven.SandboxForkOptions{QueueTimeoutSeconds: 10, Labels: l.label})
		if !expired(forked, err) || forked.State != "failed" || !uncharged(forked) || l.p.count("DELETE") != 0 {
			t.Fatal("a fork past its deadline:", forked, err, l.p.log())
		}
		if detached, err = detached.Wait(l.ctx); !expired(detached, err) {
			t.Fatal("detached:", detached, err)
		}

		// Room comes free. Nothing that expired starts or costs anything.
		for _, box := range fillers {
			l.remove(t, box)
		}
		fillers = nil
		time.Sleep(20 * time.Second)
		for _, want := range []struct {
			box   heaven.Sandbox
			state string
		}{{lapsed, "failed"}, {detached, "failed"}, {forked, "failed"}, {stopped, "stopped"}, {held, "paused"}} {
			now, err := l.c.GetSandbox(l.ctx, want.box.ID)
			if err != nil || now.State != want.state || want.state == "failed" && !uncharged(now) {
				t.Errorf("%s later: %+v %v", want.box.ID, now, err)
			}
		}

		// The saves are whole.
		if started, err = stopped.Start(l.ctx, heaven.SandboxStartOptions{QueueTimeoutSeconds: 600}); err != nil || started.State != "running" {
			t.Fatal(started, err)
		}
		if l.run(t, started, "cat /work/kept") != "kept\n" {
			t.Error("the start lost the file")
		}
		if resumed, err = held.Resume(l.ctx, heaven.SandboxStartOptions{QueueTimeoutSeconds: 600}); err != nil || resumed.State != "running" {
			t.Fatal(resumed, err)
		}
		if got := l.run(t, resumed, `pgrep -f "[n]=73" >/dev/null && cat /tmp/memory`); got != "73\n" {
			t.Errorf("the resume lost the memory: %q", got)
		}
		if _, err := started.Stop(l.ctx, heaven.SandboxChange{}); err != nil {
			t.Fatal(err)
		}
		l.remove(t, resumed)
	}
}

// TestLiveOlderHeaven checks the new options against a deployment from
// before them:
//
//	HEAVEN_TEST_OLDER_ORIGIN=https://... HEAVEN_TEST_OLDER_KEY=... go test -run TestLiveOlderHeaven ./...
//
// A website from before them refuses them with 400 and the field. A newer
// website in front of an older controller answers 503 for a queue deadline.
// Either way nothing is made, and calls without them work as before.
func TestLiveOlderHeaven(t *testing.T) {
	origin := os.Getenv("HEAVEN_TEST_OLDER_ORIGIN")
	if origin == "" {
		t.Skip("set HEAVEN_TEST_OLDER_ORIGIN and HEAVEN_TEST_OLDER_KEY to a disposable deployment from before queue deadlines and fork labels")
	}
	c, err := heaven.New(heaven.Config{BaseURL: origin, APIKey: os.Getenv("HEAVEN_TEST_OLDER_KEY")})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := heaven.NewIdempotencyKey()
	label := map[string]string{"sdk-go-older": id[:12]}
	ctx := t.Context()
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		boxes, _ := c.ListSandboxes(cleanup, heaven.SandboxListOptions{Labels: label})
		for _, box := range boxes {
			box.Delete(cleanup, heaven.SandboxChange{})
		}
	})
	refused := func(err error, field string) bool {
		var api *heaven.APIError
		return errors.As(err, &api) && (api.Status == 400 && api.Field == field || api.Status == 503 && field == "queue_timeout_seconds")
	}
	if _, err := c.CreateSandbox(ctx, heaven.SandboxOptions{Size: "small", Labels: label, QueueTimeoutSeconds: 60}); !refused(err, "queue_timeout_seconds") {
		t.Fatal("a queue deadline:", err)
	}
	if list, err := c.ListSandboxes(ctx, heaven.SandboxListOptions{Labels: label}); err != nil || len(list) != 0 {
		t.Fatal("a refused create made", list, err)
	}
	box, err := c.CreateSandbox(ctx, heaven.SandboxOptions{Size: "small", Labels: label})
	if err != nil {
		t.Fatal(err)
	}
	stopped, err := box.Stop(ctx, heaven.SandboxChange{})
	if err != nil {
		t.Fatal(err)
	}
	copied, err := stopped.Fork(ctx, heaven.SandboxForkOptions{Labels: label})
	switch {
	case refused(err, "labels"):
	case err == nil && equal(copied.Labels, label):
		t.Log("this Heaven takes labels on a fork")
	default:
		t.Fatal("fork labels:", copied, err)
	}
	if copied, err = stopped.Fork(ctx, heaven.SandboxForkOptions{}); err != nil {
		t.Fatal("a fork without the new options:", err)
	}
	copied.Delete(ctx, heaven.SandboxChange{})
}
