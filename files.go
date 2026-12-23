package heaven

import (
	"archive/tar"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/heavendotdev/sdk-go/internal/contract"
	"github.com/heavendotdev/sdk-go/internal/folder"
)

// One request carries a file of up to this size. A larger one travels as a
// folder copy does.
const directFile = 1 << 20

// SandboxWriteOptions holds the options of Write.
type SandboxWriteOptions struct {
	// IdempotencyKey belongs to this one write of up to 1 MiB. More data goes
	// in several requests, which have no key, so Write refuses one with it.
	IdempotencyKey string
}

// Read reads a whole file of any size into memory, and follows a link. For a
// file that does not fit there, use CopyToLocal. A file that a program writes
// to meanwhile can be partly old and partly new.
func (f SandboxFS) Read(ctx context.Context, path string) ([]byte, error) {
	if err := sendable(ctx, fsPath(path)); err != nil {
		return nil, err
	}
	data, refusal := f.box.ReadFile(ctx, path)
	if !refusedWith(refusal, "file_refused") && !refusedWith(refusal, "too_large") {
		return data, waitError(ctx, refusal)
	}
	// It can be too large for one answer, a folder or not there at all.
	entry, err := f.Stat(ctx, path)
	if err != nil {
		return nil, err
	}
	if entry.Kind == "directory" {
		return nil, notAFile(path, "is a folder")
	}
	c, err := f.box.client.folderCopy(f.box.ID, "pack", entry.Path)
	if err != nil {
		return nil, err
	}
	data, changed, err := c.read(ctx)
	if err != nil {
		c.abort()
		return nil, refused(err)
	}
	if changed && len(data) <= directFile {
		// One that says a wrong size, as in /proc, comes cut off.
		return nil, refusal
	}
	return data, nil
}

// Write makes a file with this data, of any size, or replaces the file that is
// there. It never replaces a folder. The folder that the file goes in must be
// there, and the new file is only for root (mode 0600). A program never sees
// half of it.
//
// Up to 1 MiB takes the place of a link at path. More is refused there with
// "file_refused", because it would change the file that the link leads to.
//
// If an error has OutcomeUnknown, the file may have been written. Up to 1 MiB
// can be sent again with the IdempotencyKey of the error. More than that has
// the code "outcome_unknown", so look at the path first. Write never sends the
// data again by itself in another way.
func (f SandboxFS) Write(ctx context.Context, path string, data []byte, opts ...SandboxWriteOptions) error {
	opt, err := only(opts)
	if err == nil {
		err = sendable(ctx, fsPath(path))
	}
	if err != nil {
		return err
	}
	if strings.HasSuffix(path, "/") {
		return errors.New("heaven: the path ends with a slash, so it names a folder. Nothing was sent")
	}
	if len(data) > directFile {
		return f.writeLarge(ctx, path, data, opt)
	}
	// The copy is never nil, so an empty file is sent as one.
	req := request(contract.UploadRequest(f.box.ID, contract.UploadFields{Path: path}, append([]byte{}, data...))).change(opt.IdempotencyKey)
	req.files = true
	v, err := whole[contract.UploadResult](ctx, f.box.client, req)
	if err == nil && v.Bytes != int64(len(data)) {
		err = req.noAnswer("Heaven's answer about the file does not fit what was sent.", 0, nil)
	}
	return changeError(ctx, err)
}

func (f SandboxFS) writeLarge(ctx context.Context, path string, data []byte, opt SandboxWriteOptions) error {
	if opt.IdempotencyKey != "" {
		return &APIError{Code: "invalid_request", Field: "idempotency_key", IdempotencyKey: opt.IdempotencyKey,
			Message: "Only a write of up to 1 MiB takes an IdempotencyKey, and this one has more. Nothing was sent."}
	}
	target, err := f.place(ctx, path)
	if err != nil {
		return err
	}
	_, placing, err := f.box.copyIn(ctx, target, func(w io.Writer) (folder.Report, error) { return packBytes(w, data) })
	var api *APIError
	if !placing || err == nil || errors.As(err, &api) && !api.OutcomeUnknown() {
		return err // Nothing changed, or all of it did.
	}
	return &APIError{Code: "outcome_unknown", cause: err,
		Message: "The sandbox did not confirm the write, so the file may have been written. Look at the path before you write it again."}
}

// place is where a copy has to go to do what a small write does. A copy itself
// follows a link at its path, makes missing folders and takes the ".." after a
// link for the link's own folder.
func (f SandboxFS) place(ctx context.Context, file string) (string, error) {
	entry, err := f.Stat(ctx, file)
	if !refusedWith(err, "path_not_found") {
		switch {
		case err != nil || entry.Kind == "file":
			return entry.Path, err
		case entry.Kind == "directory":
			return "", notAFile(file, "is a folder")
		case entry.Kind == "symlink":
			return "", notAFile(file, "is a link, and a write of more than 1 MiB would change the file that it leads to. Write to that file, or remove the link first")
		}
		return "", notAFile(file, "is not a file")
	}
	dir, name := path.Split(file)
	parent, err := f.Stat(ctx, cmp.Or(dir, "."))
	return path.Join(parent.Path, name), err
}

func notAFile(path, why string) error {
	return &APIError{Code: "file_refused", Message: path + " " + why + "."}
}

// CopyFromLocal copies a file or a whole folder of any size from this computer
// into the sandbox. It is Upload.
func (f SandboxFS) CopyFromLocal(ctx context.Context, local, remote string) (SandboxCopy, error) {
	if err := sendable(ctx, fsPath(remote)); err != nil {
		return SandboxCopy{}, err
	}
	return f.box.Upload(ctx, local, remote)
}

// CopyToLocal copies a file or a whole folder of any size from the sandbox to
// this computer. It is Download.
func (f SandboxFS) CopyToLocal(ctx context.Context, remote, local string) (SandboxCopy, error) {
	if err := sendable(ctx, fsPath(remote)); err != nil {
		return SandboxCopy{}, err
	}
	return f.box.Download(ctx, remote, local)
}

// packBytes writes a file as folder.Pack does, with the mode of a small write.
func packBytes(w io.Writer, data []byte) (folder.Report, error) {
	z, err := gzip.NewWriterLevel(w, gzip.BestSpeed)
	if err != nil {
		return folder.Report{}, err
	}
	t := tar.NewWriter(z)
	err = t.WriteHeader(&tar.Header{Name: ".", Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(data)),
		ModTime: time.Now().Truncate(time.Microsecond), Format: tar.FormatPAX})
	if err == nil {
		_, err = t.Write(data)
	}
	return folder.Report{Files: 1}, errors.Join(err, t.Close(), z.Close())
}

// read takes a pack of one file into memory. changed means that a program
// wrote to the file meanwhile.
func (f *folderCopy) read(ctx context.Context) (data []byte, changed bool, err error) {
	if _, err := f.step(ctx, "start", 0, "", nil); err != nil {
		return nil, false, err
	}
	r, w := io.Pipe()
	unpacked := make(chan error, 1)
	go func() {
		var err error
		if data, err = unpackBytes(r); err != nil {
			err = damaged(err)
		}
		r.CloseWithError(err) // It ends receive, for example at a folder.
		unpacked <- err
	}()
	sum := sha256.New()
	err = f.receive(ctx, w, sum)
	w.CloseWithError(err)
	if bad := <-unpacked; err == nil {
		err = bad
	}
	if err != nil {
		return nil, false, err
	}
	v, err := f.commit(ctx, sum)
	if err == nil && v.Files != 1 {
		err = &APIError{Code: "file_refused", Message: "The copy is not one file."}
	}
	return data, len(v.Changed) > 0, err
}

// unpackBytes reads a stream to its end if it has one file and nothing else.
func unpackBytes(r io.Reader) ([]byte, error) {
	z, err := gzip.NewReader(r)
	if err != nil {
		return nil, err
	}
	t := tar.NewReader(z)
	h, err := t.Next()
	if err != nil {
		return nil, fmt.Errorf("no file: %w", err)
	}
	if h.Typeflag == tar.TypeDir {
		return nil, &folder.Error{Reason: "leads to a folder, not to a file", Path: "The path"}
	}
	if h.Typeflag != tar.TypeReg || path.Clean(h.Name) != "." {
		return nil, &folder.Error{Reason: folder.ReasonInvalid, Path: h.Name}
	}
	data, err := io.ReadAll(t)
	if err != nil {
		return nil, err
	}
	if _, err := t.Next(); err != io.EOF {
		return nil, errors.Join(errors.New("more than one file"), err)
	}
	// What is left has the checksum. The other end waits until it is read.
	_, err = io.Copy(io.Discard, z)
	return data, err
}
