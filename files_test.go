package heaven_test

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	heaven "github.com/heavendotdev/sdk-go"
)

// files answers what a sandbox does with small files and stat, and copies as
// sandboxDisk does.
func (d *sandboxDisk) files(r seen) reply {
	local := func(name string) string {
		if !strings.HasPrefix(name, "/") {
			name = "/work/" + name
		}
		return d.root + name // The kernel takes it from here, with links and "..".
	}
	switch {
	case strings.HasSuffix(r.Path, "/files"):
		query, _ := url.ParseQuery(r.Query)
		name := local(query.Get("path"))
		if r.Method == "GET" {
			data, err := os.ReadFile(name)
			if err != nil || len(data) > 1<<20 {
				return refusal(409, "file_refused", nil)
			}
			return reply{200, string(data)}
		}
		tmp := filepath.Join(filepath.Dir(name), ".heaven-upload-test")
		if len(r.Body) > 1<<20 || os.WriteFile(tmp, []byte(r.Body), 0o600) != nil || os.Rename(tmp, name) != nil {
			os.Remove(tmp)
			return refusal(409, "file_refused", nil)
		}
		return answer(200, fields{"bytes": len(r.Body)}, nil)
	case strings.HasSuffix(r.Path, "/fs"):
		var q struct{ Op, Path string }
		if json.Unmarshal([]byte(r.Body), &q) != nil || q.Op != "stat" {
			d.t.Errorf("not a stat: %s", r.Body)
		}
		name := local(q.Path)
		st, err := os.Lstat(name)
		if err != nil {
			return refusal(404, "path_not_found", nil)
		}
		kind := map[os.FileMode]string{0: "file", os.ModeDir: "directory", os.ModeSymlink: "symlink"}[st.Mode().Type()]
		folder, err := filepath.EvalSymlinks(name[:strings.LastIndex(name, "/")+1])
		if err != nil {
			d.t.Fatal(err)
		}
		root, _ := filepath.EvalSymlinks(d.root)
		shown := strings.TrimPrefix(folder, root)
		if !strings.HasSuffix(name, "/") && filepath.Base(name) != "." {
			shown += "/" + filepath.Base(name)
		}
		return answer(200, fields{"sandbox": "s", "entry": fields{"path": shown, "kind": kind, "size": st.Size()}}, nil)
	}
	return d.answer(r)
}

// ways are how the content of files travelled.
func ways(requests []seen) (out []string) {
	for _, r := range requests {
		way := r.Method + " " + r.Path[strings.LastIndex(r.Path, "/")+1:]
		if len(out) == 0 || out[len(out)-1] != way {
			out = append(out, way)
		}
	}
	return out
}

func noise(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

func workDisk(t *testing.T) (*sandboxDisk, *fake, heaven.SandboxFS) {
	d := newDisk(t)
	if err := os.Mkdir(filepath.Join(d.root, "work"), 0o755); err != nil {
		t.Fatal(err)
	}
	f := serve(t, d.files)
	fs := running(t, f).FS()
	f.seen = nil
	return d, f, fs
}

func TestFSReadsAndWritesAnySize(t *testing.T) {
	ctx := context.Background()
	d, f, fs := workDisk(t)
	write(t, filepath.Join(d.root, "srv", "real", "keep"), "k", 0o644)
	if err := os.Symlink("../srv/real", filepath.Join(d.root, "work", "link")); err != nil {
		t.Fatal(err)
	}
	for name, at := range map[string]string{"new.bin": "work/new.bin", "/work/abs.bin": "work/abs.bin", "/srv/out.bin": "srv/out.bin",
		"link/../up.bin": "srv/up.bin", "link/in.bin": "srv/real/in.bin"} {
		sizes := []int{5, 1<<20 + 1} // The second one replaces a file.
		if name == "new.bin" {
			sizes = []int{0, 5, 1 << 20, 1<<20 + 1, 3<<20 + 7, 2 << 20}
		}
		for _, n := range sizes {
			data := noise(n)
			f.seen = nil
			if err := fs.Write(ctx, name, data); err != nil {
				t.Fatal(name, n, err)
			}
			wrote := ways(f.seen)
			on := filepath.Join(d.root, at)
			stored, err := os.ReadFile(on)
			st, _ := os.Stat(on)
			if err != nil || !bytes.Equal(stored, data) || st.Mode() != 0o600 {
				t.Fatal(name, n, len(stored), st, err)
			}
			f.seen = nil
			got, err := fs.Read(ctx, name)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatal(name, n, len(got), err)
			}
			if n <= 1<<20 {
				same(t, [][]string{wrote, ways(f.seen)}, [][]string{{"POST files"}, {"GET files"}})
			} else {
				same(t, [][]string{wrote, ways(f.seen)}, [][]string{{"POST fs", "POST transfer"}, {"GET files", "POST fs", "POST transfer"}})
			}
		}
	}
	same(t, slices.Contains(d.steps, "abort"), false)
	// It follows a link to a large file, as other programs do.
	if err := os.Symlink("new.bin", filepath.Join(d.root, "work", "to")); err != nil {
		t.Fatal(err)
	}
	if got, err := fs.Read(ctx, "to"); err != nil || len(got) != 2<<20 {
		t.Fatal(len(got), err)
	}
	// Text that compresses well.
	text := bytes.Repeat([]byte("line\n"), 1<<20)
	if err := fs.Write(ctx, "text", text); err != nil {
		t.Fatal(err)
	}
	if got, err := fs.Read(ctx, "text"); err != nil || !bytes.Equal(got, text) {
		t.Fatal(len(got), err)
	}
}

// Whatever is at the path, a write of any size replaces no folder, and a large
// one does not change what a link leads to.
func TestFSWriteRefusesFoldersAndLinks(t *testing.T) {
	ctx := context.Background()
	d, f, fs := workDisk(t)
	work := filepath.Join(d.root, "work")
	write(t, filepath.Join(work, "full", "keep"), "k", 0o644)
	write(t, filepath.Join(work, "real"), "mine", 0o755)
	if err := errors.Join(os.Mkdir(filepath.Join(work, "empty"), 0o755), os.Symlink("real", filepath.Join(work, "link")),
		os.Symlink("full", filepath.Join(work, "folder")), os.Symlink("gone", filepath.Join(work, "dangling"))); err != nil {
		t.Fatal(err)
	}
	before, small, large := tree(t, work), []byte("x"), noise(1<<20+1)
	for path, code := range map[string]string{"empty": "file_refused", "full": "file_refused", "missing/a": "path_not_found", "real/a": "path_not_found",
		"link": "file_refused", "folder": "file_refused", "dangling": "file_refused", ".": "file_refused"} {
		f.seen = nil
		if e := apiError(t, fs.Write(ctx, path, large)); e.Code != code || e.OutcomeUnknown() || slices.Contains(ways(f.seen), "POST transfer") {
			t.Error(path, e, ways(f.seen))
		}
		if !slices.Contains([]string{"link", "folder", "dangling"}, path) {
			if e := apiError(t, fs.Write(ctx, path, small)); e.Code != "file_refused" || e.OutcomeUnknown() {
				t.Error(path, e)
			}
		}
	}
	f.seen = nil
	for _, data := range [][]byte{small, large} {
		for _, path := range []string{"full/", "new/", "a\x00b", "\xff"} {
			if fs.Write(ctx, path, data) == nil {
				t.Errorf("sent %q", path)
			}
		}
	}
	same(t, len(f.seen), 0)
	same(t, tree(t, work), before)

	// A folder that comes up only after the look is the sandbox's to refuse.
	d.on = func(step string, _ int64) (reply, bool) {
		if step == "commit" {
			os.Mkdir(filepath.Join(work, "late"), 0o755)
		}
		return reply{}, false
	}
	if e := apiError(t, fs.Write(ctx, "late", large)); e.Code != "file_refused" || e.OutcomeUnknown() {
		t.Error(e)
	}
	same(t, []any{len(d.streams), d.steps[len(d.steps)-1]}, []any{0, "abort"})
}

func TestFSWriteWithAKey(t *testing.T) {
	ctx, key := context.Background(), heaven.SandboxWriteOptions{IdempotencyKey: "k"}
	_, f, fs := workDisk(t)
	if err := fs.Write(ctx, "a", make([]byte, 1<<20), key); err != nil {
		t.Fatal(err)
	}
	same(t, f.seen[0].Key, "k")
	f.seen = nil
	e := apiError(t, fs.Write(ctx, "a", make([]byte, 1<<20+1), key))
	same(t, []any{e.Code, e.Field, e.IdempotencyKey, e.OutcomeUnknown()}, []any{"invalid_request", "idempotency_key", "k", false})
	if fs.Write(ctx, "a", nil, key, key) == nil {
		t.Error("took two options")
	}
	same(t, len(f.seen), 0)
}

// A small write that may have been made is left at that. The caller can send
// it again with its key.
func TestFSWriteIsNeverSentInAnotherWay(t *testing.T) {
	ctx := context.Background()
	for name, a := range map[string]reply{"lost": lost, "unavailable": unavailable, "nothing": {200, `{}`}, "another size": {200, `{"bytes":2}`}} {
		withClock(t, func(t *testing.T) {
			f := serve(t, func(r seen) reply {
				if r.Path == "/v2/sandboxes/s" {
					return sandbox("running", nil)
				}
				return a
			})
			err := running(t, f).FS().Write(ctx, "a", []byte("abc"))
			e := apiError(t, err)
			if !e.OutcomeUnknown() || e.IdempotencyKey == "" || e.IdempotencyKey != f.seen[1].Key {
				t.Error(name, e)
			}
			for _, r := range f.seen[1:] {
				same(t, []string{r.line(), r.Key}, []string{"POST /v2/sandboxes/s/files?path=a", e.IdempotencyKey})
			}
		})
	}
}

// Before the sandbox is told to put a large file in place, a failure changes
// nothing, and says so. After that, nobody knows.
func TestFSLargeWriteOutcome(t *testing.T) {
	for name, c := range map[string]struct {
		on      func(cancel func(), step string, n int) (reply, bool) // n counts the steps of this kind.
		code    string
		unknown bool
	}{
		"refused start": {func(_ func(), step string, _ int) (reply, bool) {
			return refusal(409, "sandbox_outdated", nil), step == "start"
		}, "sandbox_outdated", false},
		"lost chunks": {func(_ func(), step string, _ int) (reply, bool) { return lost, step == "chunk" }, "no_answer", false},
		"cancelled during a chunk": {func(cancel func(), step string, _ int) (reply, bool) {
			if step == "chunk" {
				cancel()
			}
			return reply{}, false
		}, "", false},
		"refused commit": {func(_ func(), step string, _ int) (reply, bool) {
			return refusal(409, "file_refused", nil), step == "commit"
		}, "file_refused", false},
		"lost commits": {func(_ func(), step string, _ int) (reply, bool) { return lost, step == "commit" }, "outcome_unknown", true},
		"lost commit, then refused": {func(_ func(), step string, n int) (reply, bool) {
			return []reply{lost, refusal(409, "wrong_state", nil)}[min(n, 1)], step == "commit"
		}, "outcome_unknown", true},
		"still at it, then refused": {func(_ func(), step string, n int) (reply, bool) {
			return []reply{{200, `{"run":"r","size":0,"offset":0,"growing":true}`}, refusal(409, "wrong_state", nil)}[min(n, 1)], step == "commit"
		}, "outcome_unknown", true},
		"cancelled during the commit": {func(cancel func(), step string, _ int) (reply, bool) {
			if step == "commit" {
				cancel()
			}
			return hang, step == "commit"
		}, "outcome_unknown", true},
	} {
		t.Run(name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				d, f, fs := workDisk(t)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				count := map[string]int{}
				d.on = func(step string, _ int64) (reply, bool) {
					count[step]++
					return c.on(cancel, step, count[step]-1)
				}
				err := fs.Write(ctx, "big", noise(2<<20))
				if strings.HasPrefix(name, "cancelled") && !errors.Is(err, context.Canceled) {
					t.Error("not cancelled", err)
				}
				var e *heaven.APIError
				if errors.As(err, &e); c.code != "" {
					if e == nil || e.Code != c.code || c.unknown && e.IdempotencyKey != "" {
						t.Error(err)
					}
				}
				if err == nil || e != nil && e.OutcomeUnknown() != c.unknown {
					t.Error(err)
				}
				// It was one copy, and the sandbox can forget it.
				starts := map[string]bool{}
				for _, r := range f.seen {
					var q struct{ Transfer heaven.SandboxTransfer }
					if json.Unmarshal([]byte(r.Body), &q); q.Transfer.ID != "" {
						starts[q.Transfer.ID] = true
					}
				}
				if len(starts) != 1 || slices.Contains(ways(f.seen), "POST files") || len(d.streams) != 0 {
					t.Error(starts, ways(f.seen), len(d.streams))
				}
			})
		})
	}
	// Lost answers alone do no harm.
	withClock(t, func(t *testing.T) {
		d, _, fs := workDisk(t)
		d.lose["chunk@\x01"], d.lose["commit@\x00"] = true, true
		data := noise(2 << 20)
		if err := fs.Write(context.Background(), "big", data); err != nil {
			t.Fatal(err)
		}
		d.lose["chunk@\x01"], d.lose["commit@\x00"] = true, true
		if got, err := fs.Read(context.Background(), "big"); err != nil || !bytes.Equal(got, data) {
			t.Fatal(len(got), err)
		}
	})
}

func TestFSReadRefusesWhatIsNoFile(t *testing.T) {
	ctx := context.Background()
	d, f, fs := workDisk(t)
	work := filepath.Join(d.root, "work")
	write(t, filepath.Join(work, "folder", "big"), string(noise(8<<20)), 0o644)
	if err := os.Symlink("folder", filepath.Join(work, "link")); err != nil {
		t.Fatal(err)
	}
	for path, code := range map[string]string{"missing": "path_not_found", "folder": "file_refused", "link": "file_refused"} {
		f.seen, d.steps = nil, nil
		got, err := fs.Read(ctx, path)
		if e := apiError(t, err); got != nil || e.Code != code || path == "link" && !strings.Contains(e.Message, "folder") {
			t.Error(path, e)
		}
		// Only a link has to be opened to know, and then not read to its end.
		if path != "link" && len(d.steps) != 0 || len(d.steps) > 14 || len(d.streams) != 0 {
			t.Error(path, d.steps, len(d.streams))
		}
		if path == "link" && (len(d.steps) == 0 || d.steps[len(d.steps)-1] != "abort") {
			t.Error("the copy of the link was not aborted", d.steps)
		}
	}

	// The stream comes from the sandbox, which can send anything.
	write(t, filepath.Join(work, "big"), string(noise(1<<20+1)), 0o644)
	file, dir := tar.Header{Name: ".", Typeflag: tar.TypeReg}, tar.Header{Name: ".", Typeflag: tar.TypeDir}
	for name, stream := range map[string][]byte{
		"folder":    hostile(t, false, dir),
		"link":      hostile(t, false, tar.Header{Name: ".", Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"}),
		"two files": hostile(t, false, file, tar.Header{Name: "b", Typeflag: tar.TypeReg}),
		"name":      hostile(t, false, tar.Header{Name: "../b", Typeflag: tar.TypeReg}),
		"nothing":   hostile(t, false),
		"cut":       hostile(t, true, file),
		"tail":      append(hostile(t, false, file), "more"...),
		"no stream": []byte("<html>"),
		"empty":     {},
	} {
		d.stream = stream
		if got, err := fs.Read(ctx, "big"); got != nil || apiError(t, err).Code != "file_refused" || len(d.streams) != 0 {
			t.Error(name, got, err, len(d.streams))
		}
	}

	// A file in /proc says that it is empty, and a copy of it is cut off.
	d.stream = hostile(t, false, file)
	prior := f.answer
	f.answer = func(r seen) reply {
		a := prior(r)
		if strings.Contains(r.Body, `"step":"commit"`) {
			a.body = strings.Replace(a.body, `"files":0`, `"files":1,"changed":["."]`, 1)
		}
		return a
	}
	if got, err := fs.Read(ctx, "big"); got != nil || apiError(t, err).Code != "file_refused" {
		t.Error(got, err)
	}
}

func TestFSCopiesNextToSingleFiles(t *testing.T) {
	ctx := context.Background()
	d, _, fs := workDisk(t)
	local := t.TempDir()
	data := string(noise(2 << 20))
	write(t, filepath.Join(local, "run.sh"), data, 0o755)
	sent, err := fs.CopyFromLocal(ctx, filepath.Join(local, "run.sh"), "/work/new/run.sh")
	if err != nil || sent.Files != 1 {
		t.Fatal(sent, err)
	}
	got, err := fs.CopyToLocal(ctx, "/work/new/run.sh", filepath.Join(local, "back", "run.sh"))
	if err != nil || got.Files != 1 {
		t.Fatal(got, err)
	}
	st, err := os.Stat(filepath.Join(local, "back", "run.sh"))
	if back, _ := os.ReadFile(filepath.Join(local, "back", "run.sh")); err != nil || string(back) != data || st.Mode() != 0o755 {
		t.Fatal(st, err)
	}

	// A file takes no folder's place, not even an empty one's, on either side.
	for _, dir := range []string{filepath.Join(d.root, "work", "empty"), filepath.Join(local, "empty")} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	before := append(tree(t, d.root), tree(t, local)...)
	_, up := fs.CopyFromLocal(ctx, filepath.Join(local, "run.sh"), "/work/empty")
	_, down := fs.CopyToLocal(ctx, "/work/new/run.sh", filepath.Join(local, "empty"))
	for _, err := range []error{up, down} {
		same(t, apiError(t, err).Code, "file_refused")
	}
	same(t, append(tree(t, d.root), tree(t, local)...), before)
	same(t, len(d.streams) > 2, false) // Only those that worked are left to run out.
	steps := len(d.steps)
	_, up = fs.CopyFromLocal(ctx, filepath.Join(local, "run.sh"), "/work/\xff")
	_, down = fs.CopyToLocal(ctx, "a\x00b", filepath.Join(local, "x"))
	if up == nil || down == nil || len(d.steps) != steps {
		t.Error("sent a name that JSON changes")
	}
}
