package heaven_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// Run only against a disposable deployment and project of your own:
//
//	HEAVEN_TEST_ORIGIN=https://localhost:8743 go test -v -run TestLive -timeout 20m ./...
//
// HEAVEN_API_KEY is a key of that project. Each request goes through a proxy
// on this computer that can hold back answers, lose them after Heaven has
// acted, or call a function first. Heaven must take queue deadlines and fork
// labels: TestLiveOlderHeaven checks a deployment from before them. With
// HEAVEN_TEST_KEY_RESULT and HEAVEN_TEST_KEY_EXEC, keys of the same project
// with fewer permissions (live.limited), commands run with those too. Queue
// deadlines fill the nodes with sandboxes that run at once, so give the
// test a deployment of its own whose nodes hold the memory they offer. If
// they share a machine that does not, close all but one to new work first.
func TestLive(t *testing.T) {
	origin := os.Getenv("HEAVEN_TEST_ORIGIN")
	if origin == "" {
		t.Skip("set HEAVEN_TEST_ORIGIN and HEAVEN_API_KEY to a disposable deployment")
	}
	upstream, err := url.Parse(origin)
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{upstream: upstream, client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	server := httptest.NewServer(p)
	t.Cleanup(server.Close)
	flight := &inflight{base: http.DefaultTransport}
	c, err := heaven.New(heaven.Config{BaseURL: server.URL, APIKey: os.Getenv("HEAVEN_API_KEY"), Transport: flight})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := heaven.NewIdempotencyKey()
	label := map[string]string{"sdk-go-live": id[:12]}
	ctx := t.Context()
	l := &live{ctx: ctx, c: c, p: p, flight: flight, base: server.URL, label: label, id: id, local: t.TempDir()}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		boxes, err := c.ListSandboxes(cleanup, heaven.SandboxListOptions{Labels: label})
		if err != nil {
			t.Error(err)
		}
		for _, box := range boxes {
			if _, err := box.Delete(cleanup, heaven.SandboxChange{}); err != nil {
				t.Error("delete", box.ID, err)
			}
		}
	})
	// remove deletes a sandbox that the label cannot find.
	remove := func(box heaven.Sandbox) {
		if box.ID == "" {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := box.Delete(cleanup, heaven.SandboxChange{}); err != nil {
			t.Error("delete", box.ID, err)
		}
	}
	runs := func(r *http.Request) bool { return r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/v2/runs/") }
	jobs := func(r *http.Request) bool { return r.Method == "GET" && strings.Contains(r.URL.Path, "/jobs/") }
	creates := func(r *http.Request) bool { return r.Method == "POST" && r.URL.Path == "/v2/sandboxes" }
	run := func(t *testing.T, box heaven.Sandbox, command string) string {
		t.Helper()
		job, err := box.Exec(ctx, command, heaven.SandboxExecOptions{})
		if err != nil || *job.ExitCode != 0 {
			t.Fatalf("%s: %v %+v", command, err, job)
		}
		return job.Stdout
	}

	var box heaven.Sandbox
	t.Run("create through a lost answer and an outage", func(t *testing.T) {
		p.reset()
		p.lose(1, creates)
		// By the time the create goes again, a fast Heaven already runs the
		// sandbox and says so, and then no status is ever read. So the second
		// answer always calls it queued, as it was when Heaven accepted it. The
		// rest of the answer is Heaven's own.
		p.change(creates, func(answer map[string]any) { answer["state"] = "queued" })
		p.outage(8*time.Second, runs)
		began := time.Now()
		box, err = c.CreateSandbox(ctx, heaven.SandboxOptions{Size: "small", Labels: label, IdempotencyKey: "live-" + id})
		took := time.Since(began)
		if err != nil || box.State != "running" {
			t.Fatal(box, err)
		}
		t.Logf("running after %v, %d status reads refused", took.Round(time.Second), p.refusals())
		if p.refusals() == 0 || took < 8*time.Second {
			t.Error("the outage did not happen")
		}
		// The create went twice as it was, and Heaven's own answers to both,
		// the lost one too, name the one sandbox and its one run.
		sent := p.find("POST", "/v2/sandboxes")
		if len(sent) != 2 || p.losses() != 1 || p.count("DELETE") != 0 {
			t.Fatal(p.log())
		}
		for i, create := range sent {
			var answer struct{ Sandbox, Run, State string }
			if err := json.Unmarshal(create.answer, &answer); err != nil || create.status/100 != 2 || create.key != "live-"+id || create.body != sent[0].body ||
				answer.Sandbox != box.ID || answer.Run != box.Run {
				t.Errorf("create %d: status %d, sandbox %q and run %q for %s and %s, %v", i+1, create.status, answer.Sandbox, answer.Run, box.ID, box.Run, err)
			}
			t.Logf("create %d: Heaven called the sandbox %s", i+1, answer.State)
		}
		again, err := c.CreateSandbox(ctx, heaven.SandboxOptions{Size: "small", Labels: label, IdempotencyKey: "live-" + id})
		if err != nil || again.ID != box.ID {
			t.Fatal("a repeated create made another sandbox", again, err)
		}
		list, err := c.ListSandboxes(ctx, heaven.SandboxListOptions{Labels: label})
		if err != nil || len(list) != 1 {
			t.Fatal(list, err)
		}
	})
	if box.ID == "" {
		t.FailNow()
	}

	t.Run("command options", func(t *testing.T) {
		job, err := box.Exec(ctx, `pwd; echo "$GREETING"; cat`, heaven.SandboxExecOptions{Cwd: "/tmp", Env: map[string]string{"GREETING": "hello"}, Stdin: []byte("from stdin\n")})
		if err != nil || job.Stdout != "/tmp\nhello\nfrom stdin\n" {
			t.Fatalf("%q %v", job.Stdout, err)
		}
		job, err = box.Exec(ctx, `od -An -tx1 | tr -d ' \n'`, heaven.SandboxExecOptions{Stdin: []byte{0, 0xff, 0x10}})
		if err != nil || job.Stdout != "00ff10" {
			t.Fatalf("%q %v", job.Stdout, err)
		}
		if job, err = box.Exec(ctx, `cat | wc -c`, heaven.SandboxExecOptions{Stdin: []byte{}}); err != nil || strings.TrimSpace(job.Stdout) != "0" {
			t.Fatalf("%q %v", job.Stdout, err)
		}
	})

	t.Run("live and whole output", func(t *testing.T) {
		var out writes
		began := time.Now()
		job, err := box.Exec(ctx, `for i in 1 2 3 4; do echo line $i; sleep 1; done; echo err >&2; exit 3`, heaven.SandboxExecOptions{Stdout: &out, Stderr: &out})
		if err != nil || *job.ExitCode != 3 || job.Stdout != "line 1\nline 2\nline 3\nline 4\n" || job.Stderr != "err\n" {
			t.Fatalf("%+v %v", job, err)
		}
		if len(out.at) < 3 || out.at[0].Sub(began) > 2500*time.Millisecond {
			t.Errorf("output did not come as it was written: %v", out.at)
		}
		// More than one answer carries, and less than Heaven keeps.
		job, err = box.Exec(ctx, `head -c 3000000 /dev/urandom | base64 -w 0 | tee /work/big | sha256sum | cut -c1-64 >&2; cat /work/big`, heaven.SandboxExecOptions{})
		if err != nil || job.Truncated || len(job.Stdout) != 4000000 {
			t.Fatalf("%d bytes, truncated %v, %v", len(job.Stdout), job.Truncated, err)
		}
		if got := strings.TrimSpace(job.Stderr); got != sha(job.Stdout) {
			t.Errorf("the output differs: %s, %s", got, sha(job.Stdout))
		}
		// A writer that fails ends the wait, and the command goes on.
		job, err = box.Exec(ctx, `echo first; sleep 3; echo done > /work/went-on`, heaven.SandboxExecOptions{Stdout: failing{io.ErrShortWrite}})
		if !errors.Is(err, io.ErrShortWrite) {
			t.Fatal(err)
		}
		if job, err = job.Wait(ctx); err != nil || *job.ExitCode != 0 || run(t, box, "cat /work/went-on") != "done\n" {
			t.Fatal(job, err)
		}
	})
	t.Run("more than Heaven keeps of the output", l.longOutput(box))
	t.Run("keys with fewer permissions", l.limited(box))

	t.Run("stream, outage and cancel", func(t *testing.T) {
		job, err := box.Exec(ctx, `for i in $(seq 1 12); do echo $i; sleep 1; done`, heaven.SandboxExecOptions{Detached: true})
		if err != nil {
			t.Fatal(err)
		}
		p.reset()
		var out strings.Builder
		outaged := false
		for chunk, err := range job.Stream(ctx, "") {
			if err != nil {
				t.Fatal(err)
			}
			out.WriteString(chunk.Stdout)
			if strings.HasPrefix(out.String(), "1\n") && !outaged {
				p.outage(8*time.Second, jobs) // in the middle of it
				outaged = true
			}
		}
		var want strings.Builder
		for i := 1; i <= 12; i++ {
			fmt.Fprintln(&want, i)
		}
		if out.String() != want.String() || p.refusals() == 0 {
			t.Fatalf("%q after %d refusals", out.String(), p.refusals())
		}
		p.reset()

		long, err := box.Exec(ctx, `trap 'echo term; exit 7' TERM; echo started; sleep 600 & wait`, heaven.SandboxExecOptions{Detached: true})
		if err != nil {
			t.Fatal(err)
		}
		for chunk, err := range long.Stream(ctx, "") {
			if err != nil || strings.Contains(chunk.Stdout, "started") {
				break
			}
		}
		ended, err := long.Cancel(ctx, heaven.SandboxCancelOptions{})
		if err != nil || ended.State == "running" {
			t.Fatal(ended, err)
		}
		t.Logf("cancelled: %s, exit %v, %q", ended.State, deref(ended.ExitCode), ended.Stdout)
		if again, err := long.Cancel(ctx, heaven.SandboxCancelOptions{Force: true}); err != nil || again.State != ended.State {
			t.Fatal("a second cancel changed it", again, err)
		}
		if left := run(t, box, `pgrep -c -f "[s]leep 600" || true`); strings.TrimSpace(left) != "0" {
			t.Errorf("%s still run", left)
		}
	})

	t.Run("exec waits through an outage", func(t *testing.T) {
		p.reset()
		p.outage(8*time.Second, jobs)
		// Longer than the first request, which Heaven holds for 20 seconds.
		job, err := box.Exec(ctx, `sleep 24; echo done`, heaven.SandboxExecOptions{})
		if err != nil || job.Stdout != "done\n" || p.refusals() == 0 {
			t.Fatal(job, err, p.refusals())
		}
		if p.count("POST /v2/sandboxes/"+box.ID+"/exec") != 1 {
			t.Error("the command was sent again", p.log())
		}
	})

	local := t.TempDir()
	t.Run("upload and download a folder", func(t *testing.T) {
		project := filepath.Join(local, "project")
		big := make([]byte, 3<<20+7)
		rand.Read(big)
		write(t, filepath.Join(project, "data", "big.bin"), string(big), 0o644)
		write(t, filepath.Join(project, "run.sh"), "#!/bin/sh\necho ran\n", 0o755)
		write(t, filepath.Join(project, "data", "small.txt"), "small", 0o600)
		write(t, filepath.Join(local, "secret.txt"), "SECRET-OUTSIDE", 0o600)
		for name, target := range map[string]string{"near": "data/small.txt", "far": "/etc", "secret": "../secret.txt"} {
			if err := os.Symlink(target, filepath.Join(project, name)); err != nil {
				t.Fatal(err)
			}
		}
		p.reset()
		chunks := func(r *http.Request) bool {
			return strings.HasSuffix(r.URL.Path, "/transfer") && strings.Contains(p.body(r), `"step":"chunk"`)
		}
		commits := func(r *http.Request) bool {
			return strings.HasSuffix(r.URL.Path, "/transfer") && strings.Contains(p.body(r), `"step":"commit"`)
		}
		p.lose(2, chunks)
		p.lose(1, commits)
		sent, err := box.Upload(ctx, project, "/work/project")
		if err != nil || sent.Files != 6 {
			t.Fatal(sent, err)
		}
		if p.losses() != 3 {
			t.Error("lost", p.losses())
		}
		got := run(t, box, `cd /work/project && sha256sum data/big.bin | cut -c1-64; stat -c '%a %n' run.sh data/small.txt; readlink near far secret; ./run.sh; grep -rs SECRET-OUTSIDE . || echo no secret`)
		want := sha(string(big)) + "\n755 run.sh\n600 data/small.txt\ndata/small.txt\n/etc\n../secret.txt\nran\nno secret\n"
		if got != want {
			t.Fatalf("in the sandbox:\n%s\nwant\n%s", got, want)
		}

		p.reset()
		p.lose(1, chunks)
		p.outage(8*time.Second, chunks)
		back := filepath.Join(local, "back")
		if got, err := box.Download(ctx, "/work/project", back); err != nil || got.Files != 6 || p.refusals() == 0 {
			t.Fatal(got, err, p.refusals())
		}
		same(t, tree(t, back), tree(t, project))
	})

	t.Run("download never writes through a link", func(t *testing.T) {
		run(t, box, `mkdir -p /work/unsafe/sub && echo inside > /work/unsafe/sub/f && ln -s / /work/unsafe/root && ln -s ../../../../../../etc/passwd /work/unsafe/up`)
		elsewhere := filepath.Join(local, "elsewhere")
		write(t, filepath.Join(elsewhere, "mine"), "mine", 0o644)
		target := filepath.Join(local, "unsafe")
		if err := os.MkdirAll(target, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(elsewhere, filepath.Join(target, "sub")); err != nil {
			t.Fatal(err)
		}
		before := tree(t, elsewhere)
		if _, err := box.Download(ctx, "/work/unsafe", target); err != nil {
			t.Fatal(err)
		}
		same(t, tree(t, elsewhere), before)
		if data, _ := os.ReadFile(filepath.Join(target, "sub", "f")); string(data) != "inside\n" {
			t.Error(string(data))
		}
		for name, want := range map[string]string{"root": "/", "up": "../../../../../../etc/passwd"} {
			if got, err := os.Readlink(filepath.Join(target, name)); err != nil || got != want {
				t.Error(name, got, err)
			}
		}
	})

	t.Run("names that a tar header splits", l.splitNames(box))
	t.Run("an interrupted copy changes nothing", func(t *testing.T) {
		for _, direction := range []string{"upload", "download"} {
			p.reset()
			cut, cancel := context.WithCancel(ctx)
			p.before(func(r *http.Request) bool {
				return strings.HasSuffix(r.URL.Path, "/transfer") && strings.Contains(p.body(r), `"step":"chunk"`) && strings.Contains(p.body(r), `"offset":`)
			}, cancel)
			var err error
			if direction == "upload" {
				_, err = box.Upload(cut, filepath.Join(local, "project"), "/work/interrupted")
			} else {
				_, err = box.Download(cut, "/work/project", filepath.Join(local, "interrupted"))
			}
			cancel()
			if !errors.Is(err, context.Canceled) || p.count(`"step":"abort"`) != 1 {
				t.Fatal(direction, err, p.log())
			}
		}
		if got := run(t, box, `test -e /work/interrupted && echo there || echo none`); got != "none\n" {
			t.Error("the upload left", got)
		}
		if _, err := os.Lstat(filepath.Join(local, "interrupted")); err == nil {
			t.Error("the download left files")
		}
		if parts, _ := filepath.Glob(filepath.Join(local, ".heaven-*")); len(parts) != 0 {
			t.Error(parts)
		}
		// The sandbox has room for the next copy.
		p.reset()
		if _, err := box.Upload(ctx, filepath.Join(local, "project", "run.sh"), "/work/after.sh"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("20 copies in a row", l.copies(box))
	t.Run("stop, start, pause and resume through outages", func(t *testing.T) {
		run(t, box, `echo kept > /work/kept`)
		p.reset()
		p.outage(8*time.Second, runs)
		stopped, err := box.Stop(ctx, heaven.SandboxChange{})
		if err != nil || stopped.State != "stopped" || p.refusals() == 0 {
			t.Fatal(stopped, err, p.refusals())
		}
		p.reset()
		p.outage(8*time.Second, runs)
		hour := 3600
		started, err := stopped.Start(ctx, heaven.SandboxStartOptions{IdleTimeoutSeconds: &hour})
		if err != nil || started.State != "running" || started.IdleTimeoutSeconds == nil || *started.IdleTimeoutSeconds != int64(hour) || p.refusals() == 0 {
			t.Fatal(started, err, p.refusals())
		}
		if p.count("/start") != 1 {
			t.Error(p.log())
		}
		if run(t, started, "cat /work/kept") != "kept\n" {
			t.Error("the file was lost")
		}
		run(t, started, `setsid nohup sh -c 'n=41; while :; do echo $n > /tmp/memory; sleep 1; done' </dev/null >/dev/null 2>&1 &`)
		p.reset()
		p.outage(8*time.Second, runs)
		paused, err := started.Pause(ctx, heaven.SandboxChange{})
		if err != nil || paused.State != "paused" {
			t.Fatal(paused, err)
		}
		p.reset()
		p.outage(8*time.Second, runs)
		never := 0
		resumed, err := paused.Resume(ctx, heaven.SandboxStartOptions{IdleTimeoutSeconds: &never})
		if err != nil || resumed.State != "running" || resumed.IdleTimeoutSeconds == nil || *resumed.IdleTimeoutSeconds != 0 || p.refusals() == 0 {
			t.Fatal(resumed, err, p.refusals())
		}
		// The program that only lived in memory goes on.
		if got := run(t, resumed, `pgrep -f "[n]=41" >/dev/null && cat /tmp/memory`); got != "41\n" {
			t.Errorf("%q", got)
		}
		box = resumed
	})

	t.Run("fork through an outage", func(t *testing.T) {
		stopped, err := box.Stop(ctx, heaven.SandboxChange{})
		if err != nil {
			t.Fatal(err)
		}
		p.reset()
		p.outage(8*time.Second, runs)
		copied, err := stopped.Fork(ctx, heaven.SandboxForkOptions{})
		t.Cleanup(func() { remove(copied) })
		if err != nil || copied.State != "running" || copied.ID == box.ID || p.refusals() == 0 || p.count("DELETE") != 0 {
			t.Fatal(copied, err, p.refusals(), p.log())
		}
		if run(t, copied, "cat /work/kept") != "kept\n" {
			t.Error("the copy lacks the file")
		}
		if _, err := copied.Delete(ctx, heaven.SandboxChange{}); err != nil {
			t.Fatal(err)
		}
		box = stopped
	})
	t.Run("fork labels", l.forkLabels(box))
	t.Run("queue deadlines", l.queue(box))

	t.Run("the caller ends a wait", func(t *testing.T) {
		for _, end := range []string{"cancel", "deadline"} {
			p.reset()
			p.outage(time.Hour, runs)
			wait, cancel := context.WithTimeout(ctx, 6*time.Second)
			if end == "cancel" {
				time.AfterFunc(4*time.Second, cancel)
			}
			made, err := c.CreateSandbox(wait, heaven.SandboxOptions{Size: "small", Labels: label})
			cancel()
			if made.ID == "" || !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) || p.count("DELETE /v2/sandboxes/"+made.ID) != 1 {
				t.Fatal(end, made, err, p.log())
			}
			p.reset()
			gone, err := c.GetSandbox(ctx, made.ID)
			if err != nil || gone.State != "deleting" && gone.State != "deleted" {
				t.Fatal(end, gone, err)
			}
		}
		// Detached keeps it, whatever happens to the wait.
		p.reset()
		p.outage(8*time.Second, runs)
		kept, err := c.CreateSandbox(ctx, heaven.SandboxOptions{Size: "small", Labels: label, Detached: true})
		if err != nil || kept.State == "running" {
			t.Fatal(kept, err)
		}
		if kept, err = kept.Wait(ctx); err != nil || kept.State != "running" || p.count("DELETE") != 0 {
			t.Fatal(kept, err)
		}
		if _, err := kept.Delete(ctx, heaven.SandboxChange{}); err != nil {
			t.Fatal(err)
		}
	})
}

type writes struct {
	mu sync.Mutex
	at []time.Time
}

func (w *writes) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.at = append(w.at, time.Now())
	return len(p), nil
}

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func deref(n *int) any {
	if n == nil {
		return nil
	}
	return *n
}

func equal(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// proxy forwards to Heaven and can fail on purpose.
type proxy struct {
	upstream *url.URL
	client   *http.Client

	mu            sync.Mutex
	seen          []*sent
	rules         []*fault
	refused, lost int
	bodies        map[*http.Request]string
}

// sent is a request that the proxy saw, with Heaven's own status and answer if
// it went on to Heaven, also when the answer was lost or changed on its way back.
type sent struct {
	method, path, key, body string
	status                  int
	answer                  []byte
}

func (s *sent) String() string { return s.method + " " + s.path + " " + s.body }

type fault struct {
	match  func(*http.Request) bool
	length time.Duration // answer with a proxy's error page for this long from the first match
	from   time.Time
	lose   int                  // forward, then lose this many answers
	call   func()               // call before forwarding, once
	change func(map[string]any) // change each answer that is not lost
}

func (p *proxy) reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.seen, p.rules, p.refused, p.lost = nil, nil, 0, 0
}

func (p *proxy) outage(d time.Duration, match func(*http.Request) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rules = append(p.rules, &fault{match: match, length: d})
}

func (p *proxy) lose(n int, match func(*http.Request) bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rules = append(p.rules, &fault{match: match, lose: n})
}

func (p *proxy) before(match func(*http.Request) bool, call func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rules = append(p.rules, &fault{match: match, call: call})
}

func (p *proxy) change(match func(*http.Request) bool, change func(answer map[string]any)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.rules = append(p.rules, &fault{match: match, change: change})
}

// find returns the requests with this method and path, in order.
func (p *proxy) find(method, path string) (found []sent) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, s := range p.seen {
		if s.method == method && s.path == path {
			found = append(found, *s)
		}
	}
	return found
}

func (p *proxy) refusals() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.refused
}

func (p *proxy) losses() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lost
}

// log is what the proxy saw, without the data of copies.
func (p *proxy) log() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var b strings.Builder
	for _, request := range p.seen {
		s := request.String()
		if len(s) > 200 {
			s = s[:200] + "…"
		}
		b.WriteString(s + "\n")
	}
	return b.String()
}

func (p *proxy) count(part string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, s := range p.seen {
		if strings.Contains(s.String(), part) {
			n++
		}
	}
	return n
}

// body is what a request that the proxy has read carries.
func (p *proxy) body(r *http.Request) string { return p.bodies[r] }

func (p *proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	p.mu.Lock()
	if p.bodies == nil {
		p.bodies = map[*http.Request]string{}
	}
	p.bodies[r] = string(body)
	request := &sent{method: r.Method, path: r.URL.Path, key: r.Header.Get("Idempotency-Key"), body: string(body)}
	p.seen = append(p.seen, request)
	refuse, lose := false, false
	var calls []func()
	var changes []func(map[string]any)
	for _, f := range p.rules {
		if !f.match(r) {
			continue
		}
		switch {
		case f.length > 0:
			if f.from.IsZero() {
				f.from = time.Now()
			}
			if time.Since(f.from) < f.length {
				refuse = true
			}
		case f.lose > 0:
			f.lose--
			lose = true
		case f.call != nil:
			calls = append(calls, f.call)
			f.call = nil
		case f.change != nil:
			changes = append(changes, f.change)
		}
	}
	delete(p.bodies, r)
	if refuse {
		p.refused++
	}
	if lose {
		p.lost++
	}
	p.mu.Unlock()
	for _, call := range calls {
		call()
	}
	if refuse {
		// A proxy's own pages, as Cloudflare and others answer.
		status := []int{503, 500, 520, 502, 522, 524, 530}[p.refusals()%7]
		w.WriteHeader(status)
		fmt.Fprintf(w, "<html>error code: %d</html>", status)
		return
	}
	target := *p.upstream
	target.Path, target.RawQuery = r.URL.Path, r.URL.RawQuery
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target.String(), bytes.NewReader(body))
	if err != nil {
		panic(err)
	}
	for _, h := range []string{"Authorization", "Accept", "Content-Type", "Idempotency-Key", "User-Agent"} {
		if v := r.Header.Get(h); v != "" {
			req.Header.Set(h, v)
		}
	}
	resp, err := p.client.Do(req)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	data, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	p.mu.Lock()
	request.status, request.answer = resp.StatusCode, data
	p.mu.Unlock()
	if lose {
		panic(http.ErrAbortHandler) // Heaven acted, and the answer is lost.
	}
	var answer map[string]any
	if len(changes) > 0 && resp.StatusCode < 300 && json.Unmarshal(data, &answer) == nil {
		for _, change := range changes {
			change(answer)
		}
		if data, err = json.Marshal(answer); err != nil {
			panic(err)
		}
	}
	for _, h := range []string{"Content-Type", "Retry-After"} {
		if v := resp.Header.Get(h); v != "" {
			w.Header().Set(h, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(data)
}
