package heaven_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
	"golang.org/x/text/unicode/norm"
)

// A program written before Exec took command options keeps compiling: its
// own interfaces and function values name SandboxChange.
type olderCaller interface {
	Exec(context.Context, string, heaven.SandboxChange) (heaven.SandboxJob, error)
	Stop(context.Context, heaven.SandboxChange) (heaven.Sandbox, error)
	Pause(context.Context, heaven.SandboxChange) (heaven.Sandbox, error)
	Delete(context.Context, heaven.SandboxChange) (heaven.Sandbox, error)
	Start(context.Context, heaven.SandboxStartOptions) (heaven.Sandbox, error)
	Resume(context.Context, heaven.SandboxStartOptions) (heaven.Sandbox, error)
	Fork(context.Context, heaven.SandboxForkOptions) (heaven.Sandbox, error)
	Update(context.Context, heaven.SandboxTimers) (heaven.Sandbox, error)
	Logs(context.Context, string, string) (heaven.SandboxJob, error)
	Result(context.Context, string) (heaven.SandboxJob, error)
}

var (
	_ olderCaller = heaven.Sandbox{}
	_             = func(box heaven.Sandbox) func(context.Context, string, heaven.SandboxChange) (heaven.SandboxJob, error) {
		return box.Exec
	}
	_ = func(job heaven.SandboxJob) func(context.Context) (heaven.SandboxJob, error) { return job.Wait }
)

// An older call sends what it always sent, once.
func TestOlderCallsSendWhatTheyDid(t *testing.T) {
	f := script(t, sandbox("running", nil), job("finished", fields{"stdout": "hi\n"}),
		sandbox("stopping", nil), sandbox("stopped", nil), sandbox("deleting", nil), sandbox("deleted", nil))
	box := running(t, f)
	var older olderCaller = box
	got, err := older.Exec(context.Background(), "echo hi", heaven.SandboxChange{IdempotencyKey: "k"})
	if err != nil || got.Stdout != "hi\n" || *got.ExitCode != 0 {
		t.Fatal(got, err)
	}
	if _, err := older.Stop(context.Background(), heaven.SandboxChange{}); err != nil {
		t.Fatal(err)
	}
	if _, err := older.Delete(context.Background(), heaven.SandboxChange{}); err != nil {
		t.Fatal(err)
	}
	same(t, f.seen[1].Body, `{"command":"echo hi","wait_seconds":20}`)
	same(t, f.seen[1].Key, "k")
	same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/exec", "POST /v2/sandboxes/s/stop", "DELETE /v2/sandboxes/s?wait_seconds=20"})
}

// A key without the logs permission still gets the output that a writer
// asked for, from the result once the command has ended. The command is
// sent once.
func TestLiveOutputWithoutTheLogsPermission(t *testing.T) {
	withClock(t, func(t *testing.T) {
		results := 0
		f := serve(t, func(r seen) reply {
			switch {
			case r.Method == "GET" && r.Path == "/v2/sandboxes/s":
				return sandbox("running", nil)
			case r.Method == "POST":
				return job("running", nil)
			case strings.HasSuffix(r.Path, "/logs"):
				return refusal(403, "permission_missing", fields{"permission": "logs"})
			}
			if results++; results < 3 {
				return job("running", fields{"stdout": "a"})
			}
			return job("finished", fields{"stdout": "ab", "stderr": "c", "exit_code": 4})
		})
		var stdout, stderr strings.Builder
		got, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Stdout: &stdout, Stderr: &stderr})
		if err != nil || *got.ExitCode != 4 || got.Stdout != "ab" || stdout.String() != "ab" || stderr.String() != "c" {
			t.Fatal(got, err, stdout.String(), stderr.String())
		}
		same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/exec"})
		same(t, len(f.seen), 6) // the sandbox, the command, one logs read, three results
	})

	// Once some output came from the logs, a refusal ends the wait: writing
	// the result as well would repeat it.
	f := logs(t, fields{"stdout": "a", "stderr": ""}, fields{"stdout": "b", "stderr": ""})
	f.answer = func(prior func(seen) reply) func(seen) reply {
		return func(r seen) reply {
			if strings.Contains(r.Query, "after=1") {
				return refusal(403, "permission_missing", fields{"permission": "logs"})
			}
			return prior(r)
		}
	}(f.answer)
	var stdout strings.Builder
	got, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Stdout: &stdout})
	if e := apiError(t, err); e.Permission != "logs" || got.ID != "j" || stdout.String() != "a" {
		t.Fatal(got, err, stdout.String())
	}
	same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/exec"})
}

// Wait on a command whose result was cut short keeps that result when the
// key cannot read the logs.
func TestWaitKeepsTheResultWithoutTheLogsPermission(t *testing.T) {
	f := script(t, sandbox("running", nil), job("running", nil),
		job("finished", fields{"stdout": "head\n[... output truncated ...]\ntail", "truncated": true, "stdout_bytes": 9 << 20}),
		refusal(403, "permission_missing", fields{"permission": "logs"}))
	started, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxChange{Detached: true})
	if err != nil {
		t.Fatal(err)
	}
	got, err := started.Wait(context.Background())
	if err != nil || !got.Truncated || got.StdoutBytes != 9<<20 || !strings.HasPrefix(got.Stdout, "head\n") {
		t.Fatal(got, err)
	}
	same(t, changes(f.seen), []string{"POST /v2/sandboxes/s/exec"})
}

// A negative MaxRetries still means never, also while waiting.
func TestNegativeMaxRetriesNeverRetries(t *testing.T) {
	withClock(t, func(t *testing.T) {
		f := outage(t, time.Minute, func(seen) reply { return sandbox("stopping", nil) }, func(seen) reply { return sandbox("stopped", nil) })
		c, err := heaven.New(heaven.Config{APIKey: "test-only", BaseURL: "http://localhost", Transport: f, MaxRetries: -1})
		if err != nil {
			t.Fatal(err)
		}
		box, err := c.GetSandbox(context.Background(), "s")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := box.Stop(context.Background(), heaven.SandboxChange{}); err == nil {
			t.Fatal("the outage did not end the wait")
		}
		same(t, lines(f.seen), []string{"GET /v2/sandboxes/s", "POST /v2/sandboxes/s/stop", "GET /v2/runs/r?wait_seconds=20"})
	})
}

// The sandbox packs a folder with Go's archive/tar, which leaves out PAX
// records when it can: an ASCII name longer than 100 bytes of an entry with a
// time in whole seconds is split between the USTAR prefix and name fields.
// Download keeps every name, mode, time and link of such a tree.
func TestDownloadKeepsNamesThatUSTARSplits(t *testing.T) {
	d := newDisk(t)
	a, c := strings.Repeat("a", 60)+"/"+strings.Repeat("b", 60), strings.Repeat("c", 60)+"/"+strings.Repeat("d", 60)
	g, j := strings.Repeat("g", 100)+"/"+strings.Repeat("h", 100), strings.Repeat("j", 90)
	files := map[string]string{
		a + "/" + strings.Repeat("e", 99): "644 long name part", // prefix 121 bytes, name 99
		a + "/same.txt":                   "644 under a",
		c + "/same.txt":                   "755 under c", // the same name under another long folder
		strings.Repeat("f", 100):          "644 exactly 100",
		g + "/" + strings.Repeat("i", 60): "644 pax long", // too long to split
		j + "/\u00e9\u00e9\u00e9.txt":     "644 pax unicode",
		"short.txt":                       "644 short",
		"sub/precise.txt":                 "600 precise", // a time with a fraction of a second
	}
	links := map[string]string{a + "/link": "same.txt", "longlink": "../" + strings.Repeat("k", 120)}
	root := filepath.Join(d.root, "app")
	whole := time.Unix(1700000000, 0)
	for name, v := range files {
		mode, data, _ := strings.Cut(v, " ")
		var perm os.FileMode
		fmt.Sscanf(mode, "%o", &perm)
		write(t, filepath.Join(root, name), data, perm)
	}
	for name, target := range links {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	err := filepath.WalkDir(root, func(p string, e os.DirEntry, err error) error {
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
	want := timedTree(t, root)
	f := serve(t, d.answer)
	local := filepath.Join(t.TempDir(), "app")
	got, err := running(t, f).Download(context.Background(), "app", local)
	if err != nil || got.Files != int64(len(files)+len(links)) || len(got.Skipped) != 0 {
		t.Fatal(got, err)
	}
	same(t, timedTree(t, local), want)

	// And back: what Upload sends unpacks to the same tree.
	if _, err := running(t, f).Upload(context.Background(), local, "again"); err != nil {
		t.Fatal(err)
	}
	same(t, timedTree(t, filepath.Join(d.root, "again")), want)
}

// timedTree is tree with each file's and folder's time.
func timedTree(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	for _, line := range tree(t, root) {
		name, _, _ := strings.Cut(line, " ")
		st, err := os.Lstat(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		if st.Mode()&os.ModeSymlink == 0 {
			line += " " + st.ModTime().UTC().Format(time.RFC3339Nano)
		}
		out = append(out, line)
	}
	slices.Sort(out)
	return out
}

// Download and Upload tell names apart as macOS and Windows do. This needs
// golang.org/x/text 0.42 or newer: older releases built with Go 1.27 turn
// some names into others that are not the same name.
func TestFolderNamesNormalizeAsTheCLIDoes(t *testing.T) {
	name := "i\U000113c2\u0300\u0316"
	if got := norm.NFC.String(name); norm.NFD.String(got) != norm.NFD.String(name) {
		t.Fatalf("NFC(%+q) = %+q, another name", name, got)
	}
}
