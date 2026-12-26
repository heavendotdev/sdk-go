// Package folder copies one file or folder as a compressed tar stream. It
// keeps links, permission bits and modification times. Both ends treat the
// other as hostile: nothing outside the folder that the caller names is read
// or written, whatever the stream or the links in either tree say.
//
// The guest agent, the CLI and the Go SDK are separate modules, so each
// holds an identical copy of this package. Tests compare them.
package folder

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// Report says what a copy could not do exactly. Each list stops at a few
// names. Neither is an error: the rest of the copy is complete.
type Report struct {
	Files   int64    // files and links
	Left    int64    // those of a stream that this computer cannot hold
	Skipped []string // their names, names this computer cannot give a file, and sockets, pipes and devices
	Changed []string // files that were written to while they were read
}

const maxNamed = 20

func name(list *[]string, s string) {
	if !utf8.ValidString(s) {
		s = strconv.Quote(s) // so that it can be typed
	}
	if len(*list) < maxNamed {
		*list = append(*list, s)
	}
}

// Error is a reason that both ends may show. It names only paths inside the
// copied folder.
type Error struct{ Reason, Path string }

func (e *Error) Error() string { return e.Path + " " + e.Reason }

const (
	ReasonShrunk   = "became shorter while it was read. Copy it again once nothing writes to it"
	ReasonNotEmpty = "is a folder with files in it, where the copy has a file or a link"
	ReasonName     = "has a name that this copy cannot carry"
	ReasonInvalid  = "is not valid in a folder copy"
	ReasonType     = "is not a file or a folder"
)

// nameRecord carries the name of a file that is copied by itself, so that it
// can go into a folder under that name. Builds from before ignore it.
const nameRecord = "HEAVEN.name"

// Files up to this size are read before they are sent, so one that changes
// meanwhile is read again.
const smallFile = 1 << 20

// A write sets the time of a file before it changes the data, and that clock
// moves in steps. Only when the time is this old does another write show.
const settled = 20 * time.Millisecond

// Pack writes the file or folder at source, which it opens as any program
// would. It never follows a link inside the folder.
func Pack(w io.Writer, source string) (Report, error) { return pack(w, source, "") }

// PackNamed is Pack that also gives the name of a file by itself, so that the
// other side can put it into a folder.
func PackNamed(w io.Writer, source string) (Report, error) {
	return pack(w, source, filepath.Base(source))
}

func pack(w io.Writer, source, name string) (Report, error) {
	var r Report
	z, err := gzip.NewWriterLevel(w, gzip.BestSpeed)
	if err != nil {
		return r, err
	}
	p := packer{tar: tar.NewWriter(z), report: &r}
	st, err := os.Stat(source)
	if err != nil {
		return r, err
	}
	switch {
	case st.IsDir():
		if p.root, err = os.OpenRoot(source); err != nil {
			return r, err
		}
		defer p.root.Close()
		err = p.dir(".", st)
	case st.Mode().IsRegular():
		p.name = name
		var f *os.File
		if f, err = os.Open(source); err == nil {
			err = p.file(".", f, st)
			f.Close()
		}
	default:
		err = &Error{ReasonType, filepath.Base(source)}
	}
	return r, errors.Join(err, p.tar.Close(), z.Close())
}

type packer struct {
	root   *os.Root
	tar    *tar.Writer
	report *Report
	name   string // of a file by itself
	buf    []byte // reused across files
}

func (p *packer) buffer(size int) []byte {
	p.buf = slices.Grow(p.buf[:0], size)[:size]
	return p.buf
}

func (p *packer) header(name string, kind byte, st fs.FileInfo) *tar.Header {
	mode := st.Mode().Perm()
	if filepath.Separator != '/' {
		mode &= 0755 // Windows calls every file writable for everybody
	}
	h := &tar.Header{Name: name, Typeflag: kind, Mode: int64(mode), ModTime: st.ModTime().Truncate(time.Microsecond), Format: tar.FormatPAX}
	if name == "." && p.name != "" {
		h.PAXRecords = map[string]string{nameRecord: p.name}
	}
	return h
}

func (p *packer) dir(dir string, st fs.FileInfo) error {
	if err := p.tar.WriteHeader(p.header(dir, tar.TypeDir, st)); err != nil {
		return err
	}
	f, err := p.root.Open(dir)
	if err != nil {
		return err
	}
	names, err := f.Readdirnames(-1)
	f.Close()
	if err != nil {
		return err
	}
	slices.Sort(names)
	for _, base := range names {
		child := path.Join(dir, base)
		if !validName(child) {
			name(&p.report.Skipped, child)
			continue
		}
		st, err := p.root.Lstat(child)
		if errors.Is(err, fs.ErrNotExist) {
			continue // it went away, as it could have a moment earlier
		}
		if err != nil {
			return err
		}
		switch {
		case st.IsDir():
			err = p.dir(child, st)
		case st.Mode().IsRegular():
			err = p.open(child, st)
		case st.Mode()&fs.ModeSymlink != 0:
			var target string
			if target, err = p.root.Readlink(child); err == nil {
				h := p.header(child, tar.TypeSymlink, st)
				h.Linkname = target
				err = p.tar.WriteHeader(h)
				p.report.Files++
			}
		default:
			name(&p.report.Skipped, child)
		}
		if errors.Is(err, fs.ErrNotExist) {
			err = nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (p *packer) open(child string, st fs.FileInfo) error {
	f, err := p.root.OpenFile(child, os.O_RDONLY|nonblock, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	// A link can have taken the file's place since. It leads nowhere outside
	// the folder, but this is not the file that was there.
	now, err := f.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(st, now) {
		if !now.Mode().IsRegular() {
			name(&p.report.Skipped, child)
			return nil
		}
		if again, err := p.root.Lstat(child); err != nil || !os.SameFile(again, now) {
			name(&p.report.Changed, child)
			return err
		}
	}
	return p.file(child, f, now)
}

func (p *packer) file(child string, f *os.File, st fs.FileInfo) error {
	fresh := func() time.Duration {
		if age := time.Since(st.ModTime()); age >= 0 { // else its clock is not ours
			return settled - age
		}
		return 0
	}
	quiet := false
	settle := func() (err error) {
		if wait := fresh(); wait > 0 {
			time.Sleep(wait)
			if st, err = f.Stat(); err != nil {
				return err
			}
		}
		quiet = fresh() <= 0
		return nil
	}
	same := func() (bool, error) {
		now, err := f.Stat()
		if err != nil {
			return false, err
		}
		unchanged := quiet && now.Size() == st.Size() && now.ModTime().Equal(st.ModTime())
		st = now
		return unchanged, nil
	}
	unchanged := true
	if st.Size() <= smallFile {
		var data []byte
		for range 3 {
			if err := settle(); err != nil {
				return err
			}
			if st.Size() > smallFile {
				break // it grew while settling, so stream it below
			}
			data = p.buffer(int(st.Size()) + 1)
			n, err := f.ReadAt(data, 0)
			if err != nil && err != io.EOF {
				return err
			}
			data = data[:n]
			if unchanged, err = same(); err != nil {
				return err
			}
			if unchanged && int64(n) == st.Size() || st.Size() > smallFile {
				break
			}
			unchanged = false
		}
		if st.Size() <= smallFile {
			h := p.header(child, tar.TypeReg, st)
			h.Size = int64(len(data))
			if err := p.tar.WriteHeader(h); err != nil {
				return err
			}
			if _, err := p.tar.Write(data); err != nil {
				return err
			}
			p.done(child, unchanged)
			return nil
		}
	}
	if err := settle(); err != nil {
		return err
	}
	h := p.header(child, tar.TypeReg, st)
	h.Size = st.Size()
	if err := p.tar.WriteHeader(h); err != nil {
		return err
	}
	if n, err := io.CopyBuffer(p.tar, io.LimitReader(f, h.Size), p.buffer(32<<10)); err != nil {
		return err
	} else if n != h.Size {
		return &Error{ReasonShrunk, child}
	}
	unchanged, err := same()
	if err != nil {
		return err
	}
	p.done(child, unchanged)
	return nil
}

func (p *packer) done(child string, unchanged bool) {
	p.report.Files++
	if !unchanged {
		name(&p.report.Changed, child)
	}
}

// safeName is a name that a stream may carry: one below its folder.
func safeName(s string) bool {
	return path.Clean(s) == s && !path.IsAbs(s) && s != "." && s != ".." && !strings.HasPrefix(s, "../") &&
		!strings.ContainsRune(s, 0)
}

// validName is a safe name that this computer can give a file.
func validName(s string) bool {
	return safeName(s) && filepath.IsLocal(filepath.FromSlash(s)) &&
		(filepath.Separator == '/' || !strings.ContainsAny(s, `\:`)) &&
		(runtime.GOOS != "darwin" || utf8.ValidString(s))
}

// Into is where a stream goes. A file by itself goes into a folder that is
// at target already, as cp puts it: under name, or if that is empty, under
// the name that the stream gives.
func Into(r io.Reader, target, name string) string {
	t, err := reader(r)
	if err != nil {
		return target
	}
	h, err := t.Next()
	if err != nil || h.Typeflag != tar.TypeReg {
		return target
	}
	if name == "" {
		name = h.PAXRecords[nameRecord]
	}
	if st, err := os.Stat(target); err != nil || !st.IsDir() || strings.Contains(name, "/") || !validName(name) {
		return target
	}
	return filepath.Join(target, name)
}

// Plan is what a stream would write. Nothing has changed yet.
type Plan struct {
	Folder       bool
	Files, Bytes int64
}

// Check reads the whole stream and compares it with what is at target, so
// that a copy which cannot work leaves everything as it was.
func Check(r io.Reader, target string) (Plan, error) {
	var plan Plan
	t, err := reader(r)
	if err != nil {
		return plan, err
	}
	var root *os.Root
	defer func() {
		if root != nil {
			root.Close()
		}
	}()
	kinds := map[string]byte{}
	for first := true; ; first = false {
		h, err := t.Next()
		if err == io.EOF && !first {
			return plan, nil
		}
		if err != nil {
			return plan, err
		}
		child := path.Clean(h.Name)
		if err := entry(h, child, first, kinds); err != nil {
			return plan, err
		}
		kinds[child] = h.Typeflag
		if first {
			plan.Folder = h.Typeflag == tar.TypeDir
			st, err := os.Stat(target)
			switch {
			case errors.Is(err, fs.ErrNotExist):
			case err != nil:
				return plan, err
			case plan.Folder && !st.IsDir() || !plan.Folder && !st.Mode().IsRegular():
				return plan, &Error{ReasonType, filepath.Base(target)}
			case plan.Folder:
				if root, err = os.OpenRoot(target); err != nil {
					return plan, err
				}
			}
		} else if root != nil && h.Typeflag != tar.TypeDir && validName(child) {
			if empty, err := emptyFolder(root, child); err != nil {
				return plan, err
			} else if !empty {
				return plan, &Error{ReasonNotEmpty, child}
			}
		}
		if h.Typeflag != tar.TypeDir {
			plan.Files++
		}
		plan.Bytes += h.Size
		if _, err := io.Copy(io.Discard, t); err != nil {
			return plan, err
		}
	}
}

// emptyFolder is true for anything that a file can replace.
func emptyFolder(root *os.Root, child string) (bool, error) {
	st, err := root.Lstat(child)
	if err != nil || !st.IsDir() {
		return true, nil // not there, or not below a real folder
	}
	f, err := root.Open(child)
	if err != nil {
		return false, err
	}
	defer f.Close()
	_, err = f.Readdirnames(1)
	if err == io.EOF {
		return true, nil
	}
	return false, err
}

func reader(r io.Reader) (*tar.Reader, error) {
	z, err := gzip.NewReader(bufio.NewReaderSize(r, 64<<10))
	if err != nil {
		return nil, err
	}
	return tar.NewReader(z), nil
}

// entry checks one header. Every parent is a folder of the same stream, so
// it is a real folder by the time something is written below it.
func entry(h *tar.Header, child string, first bool, kinds map[string]byte) error {
	ok := h.Typeflag == tar.TypeReg || h.Typeflag == tar.TypeDir || h.Typeflag == tar.TypeSymlink && h.Linkname != "" && h.Size == 0
	if first {
		ok = ok && child == "." && h.Typeflag != tar.TypeSymlink
	} else {
		ok = ok && child != "." && kinds[child] == 0 && kinds[path.Dir(child)] == tar.TypeDir
	}
	if !ok || h.Size < 0 {
		return &Error{ReasonInvalid, child}
	}
	if !first && !safeName(child) {
		return &Error{ReasonName, child}
	}
	return nil
}

// places has the names that a copy has written, by what they have in common.
// macOS and Windows give README and readme one place, and macOS also straße and
// strasse, and both ways to write an accent.
type places map[string][]string

// taken reports whether an earlier name of the stream has the place of child.
func (p places) taken(root *os.Root, child string) bool {
	// Alike is wide, since the disk decides. Folding makes ß and ss one, and
	// needs capitals first because it leaves out small Cherokee letters.
	key := cases.Fold().String(strings.ToUpper(norm.NFD.String(child)))
	for _, earlier := range p[key] {
		a, err1 := root.Lstat(earlier)
		b, err2 := root.Lstat(child)
		if err1 == nil && err2 == nil && os.SameFile(a, b) {
			return true
		}
	}
	p[key] = append(p[key], child)
	return false
}

// Unpack writes a stream that Check has accepted. Each file takes its name
// only once it is complete, so a program never opens half of one.
func Unpack(r io.Reader, target string) (Report, error) {
	var report Report
	t, err := reader(r)
	if err != nil {
		return report, err
	}
	h, err := t.Next()
	if err != nil {
		return report, err
	}
	kinds := map[string]byte{}
	if err := entry(h, path.Clean(h.Name), true, kinds); err != nil {
		return report, err
	}
	kinds["."] = h.Typeflag
	parent := filepath.Dir(filepath.Clean(target))
	if err := os.MkdirAll(parent, 0755); err != nil {
		return report, err
	}
	buf := make([]byte, 32<<10)
	if h.Typeflag == tar.TypeReg {
		// The name can be a link to the file, as for any other program.
		if real, err := filepath.EvalSymlinks(target); err == nil {
			target, parent = real, filepath.Dir(real)
		}
		root, err := os.OpenRoot(parent)
		if err != nil {
			return report, err
		}
		defer root.Close()
		report.Files++
		return report, writeFile(root, filepath.Base(target), h, t, buf)
	}
	_, missing := os.Stat(target)
	if missing != nil {
		if err := os.Mkdir(target, 0700); err != nil {
			return report, err
		}
	}
	root, err := os.OpenRoot(target)
	if err != nil {
		return report, err
	}
	defer root.Close()
	// Links come last, so nothing in the stream is ever written through one.
	// Folders get their final mode and time after everything inside them.
	var links, dirs []*tar.Header
	written, left := places{}, map[string]bool{}
	leave := func(h *tar.Header) {
		if h.Typeflag != tar.TypeDir {
			report.Left++
		}
		left[h.Name] = true
		if !left[path.Dir(h.Name)] {
			name(&report.Skipped, h.Name)
		}
	}
	if missing != nil {
		dirs = append(dirs, h)
	}
	for {
		h, err := t.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return report, err
		}
		child := path.Clean(h.Name)
		if err := entry(h, child, false, kinds); err != nil {
			return report, err
		}
		kinds[child], h.Name = h.Typeflag, child
		if left[path.Dir(child)] || !validName(child) {
			leave(h)
			continue
		}
		if h.Typeflag != tar.TypeSymlink && written.taken(root, child) {
			// Two folders become one. Nothing else gives way to a later name.
			if st, err := root.Lstat(child); err != nil || !st.IsDir() || h.Typeflag != tar.TypeDir {
				leave(h)
				continue
			}
		}
		switch h.Typeflag {
		case tar.TypeSymlink:
			links = append(links, h)
		case tar.TypeDir:
			dirs = append(dirs, h)
			err = makeFolder(root, child)
		default:
			report.Files++
			err = writeFile(root, child, h, t, buf)
		}
		if err != nil {
			return report, err
		}
	}
	for _, h := range links {
		if written.taken(root, h.Name) {
			leave(h)
			continue
		}
		tmp := path.Join(path.Dir(h.Name), temporary())
		if err := root.Symlink(h.Linkname, tmp); err != nil {
			if filepath.Separator != '/' { // Windows lets few accounts make one
				leave(h)
				continue
			}
			return report, err
		}
		if err := place(root, tmp, h.Name); err != nil {
			return report, err
		}
		report.Files++
	}
	for _, h := range slices.Backward(dirs) {
		if err := errors.Join(root.Chmod(h.Name, h.FileInfo().Mode().Perm()), root.Chtimes(h.Name, h.ModTime, h.ModTime)); err != nil {
			return report, err
		}
	}
	return report, nil
}

func temporary() string { return ".heaven-" + rand.Text() }

// makeFolder leaves a real folder that we can write to under this name.
func makeFolder(root *os.Root, child string) error {
	st, err := root.Lstat(child)
	if err == nil && !st.IsDir() {
		if err := root.Remove(child); err != nil {
			return err
		}
		err = fs.ErrNotExist
	}
	if err == nil {
		return root.Chmod(child, st.Mode().Perm()|0700)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return root.Mkdir(child, 0700)
}

func writeFile(root *os.Root, child string, h *tar.Header, r io.Reader, buf []byte) error {
	tmp := path.Join(path.Dir(child), temporary())
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	// Hide File.ReadFrom so CopyBuffer uses the same buffer for every file.
	_, err = io.CopyBuffer(struct{ io.Writer }{f}, r, buf)
	err = errors.Join(err, f.Chmod(h.FileInfo().Mode().Perm()), f.Close())
	if err == nil {
		err = root.Chtimes(tmp, h.ModTime, h.ModTime)
	}
	if err != nil {
		root.Remove(tmp)
		return err
	}
	return place(root, tmp, child)
}

func place(root *os.Root, tmp, child string) error {
	if st, err := root.Lstat(child); err == nil && st.IsDir() {
		if err := root.Remove(child); err != nil { // only an empty one
			root.Remove(tmp)
			return &Error{ReasonNotEmpty, child}
		}
	}
	if err := root.Rename(tmp, child); err != nil {
		root.Remove(tmp)
		return fmt.Errorf("replace %s: %w", child, err)
	}
	return nil
}
