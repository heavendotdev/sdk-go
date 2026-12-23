package heaven

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// SandboxFS works with the files of a running sandbox. A project key needs the
// files permission. Read and Write carry the bytes of one file, and
// CopyFromLocal and CopyToLocal copy files and whole folders from and to this
// computer.
//
// A relative path starts in /work, also the new path of Rename. Mkdir and
// Rename never replace what is already there. Write and the copies replace
// files, and never a folder with files in it.
//
// The code "path_not_found" means that nothing is at the path. "not_found" is
// about the sandbox, or comes from a Heaven without these calls. A sandbox
// that was started before Heaven had them answers "sandbox_outdated" until you
// stop and start it.
//
// "outcome_unknown" means that the sandbox did not confirm a change, so it may
// have been made. Look at the path before you make the change again. The same
// idempotency key only gets the same answer, and a new one can make the change
// twice.
type SandboxFS struct{ box Sandbox }

// FS is the sandbox's file system.
func (s Sandbox) FS() SandboxFS { return SandboxFS{s} }

// SandboxFSEntry is a file or folder. A link is an entry of its own.
type SandboxFSEntry struct {
	Path string `json:"path"` // Absolute.
	Kind string `json:"kind"` // "file", "directory", "symlink" or "other".
	Size int64  `json:"size"` // In bytes.
}

// SandboxMkdirOptions holds the options of Mkdir. Parents also makes the
// folders above it that are missing, and takes a folder that is already there
// for done.
type SandboxMkdirOptions struct {
	Parents        bool
	IdempotencyKey string
}

// SandboxEdit replaces one piece of text in a file. Both texts have up to
// 1 MiB together.
type SandboxEdit struct {
	// OldText must be in the file exactly once.
	OldText string
	// NewText takes its place. Empty text removes OldText.
	NewText string
	// ExpectedSHA256 is the digest of the file that you mean to change, in
	// lowercase hex. If the file has changed since, nothing happens. Empty skips that
	// check.
	ExpectedSHA256 string
	IdempotencyKey string
}

// List reads what is directly in a folder:
//
//	for entry, err := range box.FS().List(ctx, "/work") {
//		if err != nil {
//			return err
//		}
//		fmt.Println(entry.Path, entry.Kind, entry.Size)
//	}
//
// It asks for the next page when the loop gets there. An error ends it.
func (f SandboxFS) List(ctx context.Context, path string) iter.Seq2[SandboxFSEntry, error] {
	return f.pages(ctx, func(cursor string) call {
		return request(contract.FSListRequest(f.box.ID, contract.FSListFields{Path: path, Cursor: cursor, Limit: chosen(contract.MaxPage)}))
	}, fsPath(path))
}

// Search finds everything below the folder path whose path from there contains
// query. So a folder that matches brings all that is in it. query is plain
// text in upper and lower case as written, not a pattern. It reads page by
// page, as List does.
func (f SandboxFS) Search(ctx context.Context, path, query string) iter.Seq2[SandboxFSEntry, error] {
	return f.pages(ctx, func(cursor string) call {
		return request(contract.FSSearchRequest(f.box.ID, contract.FSSearchFields{Path: path, Query: query, Cursor: cursor, Limit: chosen(contract.MaxPage)}))
	}, fsPath(path), fsText{"query", query, false})
}

func (f SandboxFS) pages(ctx context.Context, from func(cursor string) call, texts ...fsText) iter.Seq2[SandboxFSEntry, error] {
	return paged(func(cursor string) ([]SandboxFSEntry, string, error) {
		page, err := sendFS[contract.FSPage](ctx, f, from(cursor), texts...)
		entries := make([]SandboxFSEntry, len(page.Entries))
		for i, v := range page.Entries {
			entries[i] = fsEntryOf(v)
		}
		// An older Heaven has only next.
		return entries, cmp.Or(value(page.NextCursor), page.Next), err
	})
}

// Stat reads one entry. It fails with "path_not_found" if there is nothing at
// path.
func (f SandboxFS) Stat(ctx context.Context, path string) (SandboxFSEntry, error) {
	req := request(contract.FSStatRequest(f.box.ID, contract.FSStatFields{Path: path}))
	v, err := sendFS[contract.FSStat](ctx, f, req, fsPath(path))
	if err != nil {
		return SandboxFSEntry{}, err
	}
	return fsEntryOf(v.Entry), nil
}

// Exists says whether there is anything at path.
func (f SandboxFS) Exists(ctx context.Context, path string) (bool, error) {
	req := request(contract.FSExistsRequest(f.box.ID, contract.FSExistsFields{Path: path}))
	v, err := sendFS[contract.FSExists](ctx, f, req, fsPath(path))
	return err == nil && v.Exists, err
}

// Mkdir makes a folder. It fails with "path_exists" if something is there,
// unless it is a folder and opts.Parents is set.
func (f SandboxFS) Mkdir(ctx context.Context, path string, opts SandboxMkdirOptions) error {
	req := request(contract.FSMkdirRequest(f.box.ID, contract.FSMkdirFields{Path: path, Parents: chosen(opts.Parents)}))
	_, err := sendFS[contract.FSChange](ctx, f, req.change(opts.IdempotencyKey), fsPath(path))
	return err
}

// Remove removes a file, a link or an empty folder. For a folder with files in it,
// use ExecArgv with rm.
func (f SandboxFS) Remove(ctx context.Context, path, idempotencyKey string) error {
	req := request(contract.FSRemoveRequest(f.box.ID, contract.FSRemoveFields{Path: path}))
	_, err := sendFS[contract.FSChange](ctx, f, req.change(idempotencyKey), fsPath(path))
	return err
}

// Rename moves a file, folder or link from path to its new path, to. It fails
// with "path_exists" if something is already there.
func (f SandboxFS) Rename(ctx context.Context, path, to, idempotencyKey string) error {
	req := request(contract.FSRenameRequest(f.box.ID, contract.FSRenameFields{Path: path, To: to}))
	_, err := sendFS[contract.FSChange](ctx, f, req.change(idempotencyKey), fsPath(path), fsText{"new path", to, false})
	return err
}

var fsDigest = regexp.MustCompile("^[0-9a-f]{64}$")

// Edit replaces the one place in a text file that has edit.OldText. If the
// text is not there, or is there more than once, nothing changes. The file has
// up to 1 MiB, before and after. Edit returns the SHA-256 digest of the new
// content, the ExpectedSHA256 of a next edit.
//
// A new file takes the old one's place, with its owner and permissions. So
// another hard link to the old one keeps the old content.
func (f SandboxFS) Edit(ctx context.Context, path string, edit SandboxEdit) (sha256 string, err error) {
	if edit.OldText == "" {
		return "", errors.New("heaven: OldText is empty, so there is nothing to replace. Nothing was sent")
	}
	req := request(contract.FSEditRequest(f.box.ID, contract.FSEditFields{Path: path, OldText: edit.OldText, NewText: edit.NewText, ExpectedSHA256: edit.ExpectedSHA256})).change(edit.IdempotencyKey)
	v, err := sendFS[contract.FSEditResult](ctx, f, req, fsPath(path), fsText{"OldText", edit.OldText, true}, fsText{"NewText", edit.NewText, true})
	if err != nil {
		return "", err
	}
	if !fsDigest.MatchString(v.SHA256) {
		// The next edit takes it as its ExpectedSHA256, and an empty one would
		// take the guard off.
		return "", req.noAnswer("Heaven's answer about the edit does not say the digest of the new content.", 0, nil)
	}
	return v.SHA256, nil
}

func fsEntryOf(v contract.FSEntry) SandboxFSEntry {
	return SandboxFSEntry{Path: v.Path, Kind: v.Kind, Size: v.Size}
}

// fsText is something that a request names. Only the content of a file can
// have a NUL character.
type fsText struct {
	name, value string
	content     bool
}

func fsPath(path string) fsText { return fsText{"path", path, false} }

// sendFS sends one operation, unless JSON would change one of its texts.
func sendFS[T contract.Answer](ctx context.Context, f SandboxFS, req call, texts ...fsText) (T, error) {
	if err := sendable(ctx, texts...); err != nil {
		var none T
		return none, err
	}
	v, err := whole[T](ctx, f.box.client, req)
	return v, changeError(ctx, err)
}

// sendable refuses texts that JSON would change.
func sendable(ctx context.Context, texts ...fsText) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// JSON would replace bytes that are not text, and name another file.
	for _, t := range texts {
		if !utf8.ValidString(t.value) {
			return fmt.Errorf("heaven: the %s is not valid UTF-8. Nothing was sent", t.name)
		}
		if !t.content && strings.ContainsRune(t.value, 0) {
			return fmt.Errorf("heaven: the %s has a NUL character. Nothing was sent", t.name)
		}
	}
	return nil
}
