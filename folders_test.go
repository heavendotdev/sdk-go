package heaven_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
	"github.com/heavendotdev/sdk-go/internal/folder"
)

// sandboxDisk is the other end of a copy, written with the same folder
// engine that the sandbox uses. root stands for the sandbox's disk.
type sandboxDisk struct {
	t       *testing.T
	root    string
	stream  []byte // what a pack sends instead of packing, if set
	copied  int64  // how many files and links it says that stream has
	streams map[string]*diskCopy
	steps   []string
	// on runs before each step, and may answer instead of it.
	on func(step string, offset int64) (reply, bool)
	// lose drops the answer after the step is done, once per step and offset.
	lose map[string]bool
}

type diskCopy struct {
	buf    []byte
	chunks map[int64][]byte
	files  int64
	done   reply
}

func newDisk(t *testing.T) *sandboxDisk {
	return &sandboxDisk{t: t, root: t.TempDir(), streams: map[string]*diskCopy{}, lose: map[string]bool{}}
}

func (d *sandboxDisk) answer(r seen) reply {
	if r.Path == "/v2/sandboxes/s" {
		return sandbox("running", nil)
	}
	var q struct {
		Transfer heaven.SandboxTransfer
		Run      string
		Data     []byte
	}
	if json.Unmarshal([]byte(r.Body), &q) != nil || r.Path != "/v2/sandboxes/s/transfer" {
		d.t.Errorf("not a transfer: %s %s", r.line(), r.Body)
		return refusal(400, "invalid_request", nil)
	}
	step, at := q.Transfer.Step, q.Transfer.Offset
	d.steps = append(d.steps, step)
	if d.on != nil {
		if a, ok := d.on(step, at); ok {
			return a
		}
	}
	if (q.Run == "") != (step == "start") || q.Run != "" && q.Run != "r" {
		d.t.Errorf("step %s with run %q", step, q.Run)
	}
	a := d.do(q.Transfer, q.Data)
	if key := step + "@" + string(rune(at/(512<<10))); d.lose[key] {
		delete(d.lose, key)
		return reply{} // done, but the answer is lost
	}
	return a
}

func (d *sandboxDisk) do(t heaven.SandboxTransfer, data []byte) reply {
	c := d.streams[t.ID]
	if c == nil && t.Step != "start" {
		return refusal(409, "file_refused", nil)
	}
	ok := func(more fields) reply { return answer(200, fields{"run": "r", "size": 0, "offset": 0}, more) }
	target := filepath.Join(d.root, t.Path)
	switch t.Step {
	case "start":
		if c != nil {
			return ok(fields{"growing": t.Direction == "pack"})
		}
		c = &diskCopy{chunks: map[int64][]byte{}}
		d.streams[t.ID] = c
		if t.Direction == "pack" {
			if c.buf, c.files = d.stream, d.copied; c.buf == nil {
				var b bytes.Buffer
				report, err := folder.Pack(&b, target)
				if err != nil {
					d.t.Fatal(err)
				}
				c.buf, c.files = b.Bytes(), report.Files
			}
		}
		return ok(fields{"growing": t.Direction == "pack"})
	case "chunk":
		if t.Direction == "unpack" {
			c.chunks[t.Offset] = data
			end := t.Offset + int64(len(data))
			return ok(fields{"size": end, "offset": end, "growing": true})
		}
		part := c.buf[min(int(t.Offset), len(c.buf)):min(int(t.Offset)+512<<10, len(c.buf))]
		end := t.Offset + int64(len(part))
		return ok(fields{"size": max(int64(len(c.buf)), end), "offset": end, "data": part, "growing": end < int64(len(c.buf))})
	case "commit":
		if c.done.status != 0 {
			return c.done
		}
		if t.Direction == "unpack" {
			for _, at := range slices.Sorted(func(yield func(int64) bool) {
				for at := range c.chunks {
					if !yield(at) {
						return
					}
				}
			}) {
				c.buf = append(c.buf, c.chunks[at]...)
			}
		}
		sum := sha256.Sum256(c.buf)
		if hex.EncodeToString(sum[:]) != t.Digest {
			return refusal(409, "file_refused", nil)
		}
		if t.Direction == "unpack" {
			if _, err := folder.Check(bytes.NewReader(c.buf), target); err != nil {
				return refusal(409, "file_refused", fields{"message": err.Error()})
			}
			report, err := folder.Unpack(bytes.NewReader(c.buf), target)
			if err != nil {
				d.t.Fatal(err)
			}
			c.files = report.Files
		}
		size := len(c.buf)
		c.done = ok(fields{"size": size, "offset": size, "committed": true, "digest": t.Digest, "files": c.files})
		return c.done
	case "abort":
		delete(d.streams, t.ID)
		return ok(nil)
	}
	return refusal(400, "invalid_request", nil)
}

func write(t *testing.T, name, data string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(data), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(name, mode); err != nil {
		t.Fatal(err)
	}
}

// tree lists what is in a folder: names, modes, links and contents.
func tree(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(root, func(p string, e os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		st, err := os.Lstat(p)
		if err != nil {
			return err
		}
		line := rel + " " + st.Mode().String()
		switch {
		case st.Mode()&os.ModeSymlink != 0:
			target, _ := os.Readlink(p)
			line += " -> " + target
		case st.Mode().IsRegular():
			data, _ := os.ReadFile(p)
			sum := sha256.Sum256(data)
			line += " " + hex.EncodeToString(sum[:4])
		}
		out = append(out, line)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func project(t *testing.T) string {
	dir := filepath.Join(t.TempDir(), "project")
	big := make([]byte, 3<<20+5) // several chunks that do not compress
	rand.Read(big)
	write(t, filepath.Join(dir, "a", "big.bin"), string(big), 0o644)
	write(t, filepath.Join(dir, "run.sh"), "#!/bin/sh\necho hi\n", 0o755)
	write(t, filepath.Join(dir, "a", "b.txt"), "b", 0o600)
	if err := os.Mkdir(filepath.Join(dir, "empty"), 0o750); err != nil {
		t.Fatal(err)
	}
	// Links are copied as links. Neither is followed.
	if err := os.Symlink("a/b.txt", filepath.Join(dir, "near")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc", filepath.Join(dir, "far")); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestFoldersCopyBothWays(t *testing.T) {
	withClock(t, func(t *testing.T) {
		local := project(t)
		disk := newDisk(t)
		// Lost answers of a chunk and a commit, then a few seconds of outage.
		disk.lose["chunk@\x01"], disk.lose["commit@\x00"] = true, true
		var began time.Time
		n := 0
		disk.on = func(step string, offset int64) (reply, bool) {
			if step != "chunk" || offset < 2<<20 {
				return reply{}, false
			}
			if began.IsZero() {
				began = time.Now()
			}
			if time.Since(began) < 8*time.Second {
				n++
				return faults[n%len(faults)], true
			}
			return reply{}, false
		}
		f := serve(t, disk.answer)
		box := running(t, f)
		sent, err := box.Upload(context.Background(), local, "/work/project")
		if err != nil || sent.Files != 5 || len(sent.Skipped)+len(sent.Changed) != 0 {
			t.Fatal(sent, err)
		}
		if n == 0 {
			t.Error("no outage")
		}
		same(t, tree(t, filepath.Join(disk.root, "work", "project")), tree(t, local))
		if target, _ := os.Readlink(filepath.Join(disk.root, "work", "project", "far")); target != "/etc" {
			t.Error("the link was not kept", target)
		}

		disk.lose["chunk@\x02"], disk.lose["commit@\x00"] = true, true
		back := filepath.Join(t.TempDir(), "deep", "back")
		got, err := box.Download(context.Background(), "/work/project", back)
		if err != nil || got.Files != 5 {
			t.Fatal(got, err)
		}
		same(t, tree(t, back), tree(t, local))
		leftovers, _ := filepath.Glob(filepath.Join(filepath.Dir(back), ".heaven-*"))
		same(t, len(leftovers), 0)
		if slices.Contains(disk.steps, "abort") {
			t.Error("aborted a copy that worked")
		}

		// One file goes the same way, and takes the name it is given.
		if _, err := box.Upload(context.Background(), filepath.Join(local, "run.sh"), "/work/one.sh"); err != nil {
			t.Fatal(err)
		}
		one := filepath.Join(t.TempDir(), "one.sh")
		if _, err := box.Download(context.Background(), "/work/one.sh", one); err != nil {
			t.Fatal(err)
		}
		if st, err := os.Stat(one); err != nil || st.Mode().Perm() != 0o755 {
			t.Fatal(st, err)
		}
	})
}

// hostile makes a stream as a sandbox could, whatever it says.
func hostile(t *testing.T, cut bool, headers ...tar.Header) []byte {
	var b bytes.Buffer
	z := gzip.NewWriter(&b)
	w := tar.NewWriter(z)
	for _, h := range headers {
		if h.Typeflag == tar.TypeReg {
			h.Size = 1
		}
		if h.Mode == 0 {
			h.Mode = 0o644
		}
		if err := w.WriteHeader(&h); err != nil {
			t.Fatal(err)
		}
		if h.Typeflag == tar.TypeReg {
			w.Write([]byte("x"))
		}
	}
	w.Close()
	z.Close()
	if cut {
		return b.Bytes()[:b.Len()/2]
	}
	return b.Bytes()
}

// What a download does about names that meet, in the cases of contract.json
// that all SDKs share. The disk under the test says which result is right.
func TestDownloadOfNamesThatMeet(t *testing.T) {
	type result struct {
		Files   int64
		Skipped []string
		Holds   map[string]string
	}
	var shared struct {
		Folders []struct {
			Name            string
			Here, Sent      [][2]string
			Alike           [2]string
			Together, Apart result
		}
	}
	raw, err := os.ReadFile("testdata/contract.json")
	if err != nil || json.Unmarshal(raw, &shared) != nil || len(shared.Folders) == 0 {
		t.Fatal("no shared folder cases", err)
	}
	for _, c := range shared.Folders {
		t.Run(c.Name, func(t *testing.T) {
			probe, target := t.TempDir(), t.TempDir()
			write(t, filepath.Join(probe, c.Alike[0]), "", 0o644)
			want := c.Apart
			if _, err := os.Lstat(filepath.Join(probe, c.Alike[1])); err == nil {
				want = c.Together
			}
			for _, e := range c.Here {
				write(t, filepath.Join(target, e[0]), e[1], 0o644)
			}
			var stream bytes.Buffer
			z := gzip.NewWriter(&stream)
			w := tar.NewWriter(z)
			disk := newDisk(t)
			for _, e := range append([][2]string{{".", "/"}}, c.Sent...) {
				h := tar.Header{Name: e[0], Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(e[1]))}
				if link, ok := strings.CutPrefix(e[1], "-> "); ok {
					h.Typeflag, h.Linkname, h.Size = tar.TypeSymlink, link, 0
				} else if e[1] == "/" {
					h.Typeflag, h.Mode, h.Size = tar.TypeDir, 0o755, 0
				}
				if h.Typeflag != tar.TypeDir {
					disk.copied++
				}
				if err := w.WriteHeader(&h); err != nil {
					t.Fatal(err)
				}
				w.Write([]byte(e[1])[:h.Size])
			}
			w.Close()
			z.Close()
			disk.stream = stream.Bytes()
			got, err := running(t, serve(t, disk.answer)).Download(context.Background(), "app", target)
			if err != nil || got.Files != want.Files || !slices.Equal(got.Skipped, want.Skipped) || len(got.Changed) > 0 {
				t.Errorf("got %+v (%v), want %d files without %q", got, err, want.Files, want.Skipped)
			}
			for name, content := range want.Holds {
				at := filepath.Join(target, name)
				found, link := "", ""
				if st, err := os.Lstat(at); err == nil && st.IsDir() {
					found = "/"
				} else if link, err = os.Readlink(at); err == nil {
					found = "-> " + link
				} else {
					data, _ := os.ReadFile(at)
					found = string(data)
				}
				if found != content {
					t.Errorf("%s has %q, want %q", name, found, content)
				}
			}
			if all := tree(t, target); len(all)-1 != len(want.Holds) {
				t.Errorf("the folder holds %q, want %d of them", all[1:], len(want.Holds))
			}
		})
	}
}

// Whatever the sandbox sends, nothing is written outside the target, and a
// stream that is refused changes nothing at all.
func TestDownloadRefusesWhatCouldEscape(t *testing.T) {
	dir := tar.Header{Name: ".", Typeflag: tar.TypeDir, Mode: 0o755}
	file := func(name string) tar.Header { return tar.Header{Name: name, Typeflag: tar.TypeReg} }
	for name, stream := range map[string][]byte{
		"parent":       hostile(t, false, dir, file("../escape")),
		"absolute":     hostile(t, false, dir, file("/tmp/escape")),
		"through link": hostile(t, false, dir, tar.Header{Name: "l", Typeflag: tar.TypeSymlink, Linkname: ".."}, file("l/escape")),
		"twice":        hostile(t, false, dir, file("keep"), file("keep")),
		"device":       hostile(t, false, dir, tar.Header{Name: "null", Typeflag: tar.TypeChar, Devmajor: 1, Devminor: 3}),
		"no parent":    hostile(t, false, dir, file("missing/escape")),
		"root link":    hostile(t, false, tar.Header{Name: ".", Typeflag: tar.TypeSymlink, Linkname: "/etc"}),
		"cut":          hostile(t, true, dir, file("a"), file("b"), file("c")),
		"not a stream": []byte("<html>"),
	} {
		t.Run(name, func(t *testing.T) {
			parent := t.TempDir()
			target := filepath.Join(parent, "in", "target")
			write(t, filepath.Join(target, "keep"), "mine", 0o644)
			before := tree(t, parent)
			disk := newDisk(t)
			disk.stream = stream
			f := serve(t, disk.answer)
			_, err := running(t, f).Download(context.Background(), "/work/x", target)
			if e := apiError(t, err); e.Code != "file_refused" {
				t.Fatal(err)
			}
			same(t, tree(t, parent), before)
			if _, err := os.Lstat(filepath.Join(parent, "in", "escape")); err == nil {
				t.Fatal("wrote outside")
			}
			same(t, disk.steps[len(disk.steps)-1], "abort")
		})
	}
}

// A link in the local folder is replaced, never followed.
func TestDownloadNeverWritesThroughALocalLink(t *testing.T) {
	disk := newDisk(t)
	write(t, filepath.Join(disk.root, "work", "out", "sub", "f"), "from the sandbox", 0o644)
	parent := t.TempDir()
	elsewhere := filepath.Join(parent, "elsewhere")
	write(t, filepath.Join(elsewhere, "mine"), "mine", 0o644)
	target := filepath.Join(parent, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(elsewhere, filepath.Join(target, "sub")); err != nil {
		t.Fatal(err)
	}
	before := tree(t, elsewhere)
	f := serve(t, disk.answer)
	if _, err := running(t, f).Download(context.Background(), "/work/out", target); err != nil {
		t.Fatal(err)
	}
	same(t, tree(t, elsewhere), before)
	if data, err := os.ReadFile(filepath.Join(target, "sub", "f")); err != nil || string(data) != "from the sandbox" {
		t.Fatal(string(data), err)
	}
	if st, _ := os.Lstat(filepath.Join(target, "sub")); !st.IsDir() {
		t.Fatal("still a link")
	}
}

// The sandbox takes a chunk only up to 16 past the first gap. While the first
// one gets no answer, the others stay within that.
func TestUploadStaysInTheWindow(t *testing.T) {
	withClock(t, func(t *testing.T) {
		const chunk, window = 512 << 10, 16 * 512 << 10
		local := filepath.Join(t.TempDir(), "big")
		big := make([]byte, 40*chunk)
		rand.Read(big)
		write(t, local, string(big), 0o644)
		disk := newDisk(t)
		arrived, late := map[int64]bool{}, false
		var size, farthest int64
		disk.on = func(step string, offset int64) (reply, bool) {
			if step != "chunk" {
				return reply{}, false
			}
			if offset == 0 && !late {
				late = true
				return hang, true
			}
			farthest = max(farthest, offset-size)
			if offset > size+window {
				return refusal(409, "file_refused", nil), true
			}
			for arrived[offset] = true; arrived[size]; {
				size += chunk
			}
			return reply{}, false
		}
		box := running(t, serve(t, disk.answer))
		if _, err := box.Upload(context.Background(), local, "/work/big"); err != nil {
			t.Fatal(err)
		}
		if farthest != window {
			t.Fatalf("went %d chunks past the late one", farthest/chunk)
		}
		if got, err := os.ReadFile(filepath.Join(disk.root, "work", "big")); err != nil || !bytes.Equal(got, big) {
			t.Fatal("the copy differs", err)
		}
	})
}

// Ending ctx ends a copy. The sandbox forgets it, and neither side changes.
func TestInterruptedCopyChangesNothing(t *testing.T) {
	for _, direction := range []string{"upload", "download"} {
		t.Run(direction, func(t *testing.T) {
			disk := newDisk(t)
			local := project(t)
			if direction == "download" {
				if _, err := (&folderCopier{t, disk}).upload(local); err != nil {
					t.Fatal(err)
				}
				disk.streams = map[string]*diskCopy{}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			disk.on = func(step string, offset int64) (reply, bool) {
				if step == "chunk" && offset > 0 {
					cancel()
				}
				return reply{}, false
			}
			f := serve(t, disk.answer)
			box := running(t, f)
			back := filepath.Join(t.TempDir(), "back")
			var err error
			if direction == "upload" {
				_, err = box.Upload(ctx, local, "/work/fresh")
			} else {
				_, err = box.Download(ctx, "/work/project", back)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			same(t, disk.steps[len(disk.steps)-1], "abort")
			same(t, len(disk.streams), 0)
			for _, p := range []string{filepath.Join(disk.root, "work", "fresh"), back} {
				if _, err := os.Lstat(p); err == nil {
					t.Error("wrote", p)
				}
			}
			leftovers, _ := filepath.Glob(filepath.Join(filepath.Dir(back), ".heaven-*"))
			same(t, len(leftovers), 0)
		})
	}
}

// A file that cannot be read ends an upload while a chunk is on its way. The
// reason is that file, not the chunk that was given up for it.
func TestUploadSaysWhyItStopped(t *testing.T) {
	local := t.TempDir()
	big := make([]byte, 1<<20) // two chunks, fewer than go at once
	rand.Read(big)
	os.WriteFile(filepath.Join(local, "a"), big, 0o600)
	os.WriteFile(filepath.Join(local, "b"), []byte("secret"), 0)
	if f, err := os.Open(filepath.Join(local, "b")); err == nil {
		f.Close()
		t.Skip("this user reads every file")
	}
	disk := newDisk(t)
	disk.on = func(step string, offset int64) (reply, bool) { return hang, step == "chunk" }
	f := serve(t, disk.answer)
	if _, err := running(t, f).Upload(context.Background(), local, "/work/fresh"); !errors.Is(err, os.ErrPermission) {
		t.Fatal(err)
	}
}

// folderCopier puts a folder on the disk through the SDK.
type folderCopier struct {
	t    *testing.T
	disk *sandboxDisk
}

func (c *folderCopier) upload(local string) (heaven.SandboxCopy, error) {
	return running(c.t, serve(c.t, c.disk.answer)).Upload(context.Background(), local, "/work/project")
}

// The sandbox's own reason for a refusal reaches the caller.
func TestRefusedCopy(t *testing.T) {
	disk := newDisk(t)
	write(t, filepath.Join(disk.root, "work", "project", "run.sh", "inside"), "a folder where the copy has a file", 0o644)
	_, err := (&folderCopier{t, disk}).upload(project(t))
	if e := apiError(t, err); e.Code != "file_refused" || !strings.Contains(e.Message, "run.sh is a folder with files in it") {
		t.Fatal(err)
	}
	same(t, disk.steps[len(disk.steps)-1], "abort")

	f := serve(t, func(r seen) reply {
		if r.Path == "/v2/sandboxes/s" {
			return sandbox("running", nil)
		}
		return refusal(409, "sandbox_outdated", nil)
	})
	_, err = running(t, f).Upload(context.Background(), t.TempDir(), "/work/x")
	same(t, apiError(t, err).Code, "sandbox_outdated")
	same(t, len(f.seen), 2) // nothing to abort
}

// The SDK carries the same folder engine as the CLI and the sandbox.
func TestFolderEngineIsTheCLIs(t *testing.T) {
	for _, name := range []string{"folder.go", "open_unix.go", "open_other.go"} {
		ours, err := os.ReadFile(filepath.Join("internal", "folder", name))
		if err != nil {
			t.Fatal(err)
		}
		theirs, err := os.ReadFile(filepath.Join("..", "..", "internal", "folder", name))
		if errors.Is(err, os.ErrNotExist) {
			t.Skip("outside the Heaven repository")
		}
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(ours, theirs) {
			t.Errorf("copy public/internal/folder/%s to public/sdk/go/internal/folder", name)
		}
	}
}
