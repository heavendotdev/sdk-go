package heaven

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/heavendotdev/sdk-go/internal/contract"
	"github.com/heavendotdev/sdk-go/internal/folder"
)

// A file or folder travels as one compressed tar stream, in the same form as
// the CLI and the sandbox use. Every chunk but the last has this size.
const copyChunk = 512 << 10

// How many chunks are on their way at once, which makes a copy over a long
// line fast.
const copyWindow = 4

// How far past the first gap the sandbox takes a chunk of an upload. It
// refuses one further on until the late one is there.
const copyAhead = 16 * copyChunk

// SandboxCopy is what Upload or Download copied.
type SandboxCopy struct {
	Files int64 // files and links
	// Skipped names sockets, pipes and devices, which no copy can carry, and
	// files whose names this computer cannot tell from others.
	Skipped []string
	// Changed names files that a program wrote to during the copy. Check them.
	Changed []string
}

// Upload copies a file or a whole folder of any size into the sandbox.
// remote is its new path, and a relative one starts in /work. Links,
// permissions and times are kept, and no link in local is followed. Files
// of the same name are replaced and others stay. Nothing changes in the
// sandbox until all of it has arrived. Ending ctx ends the copy.
func (s Sandbox) Upload(ctx context.Context, local, remote string) (SandboxCopy, error) {
	if err := segment("sandbox", s.ID); err != nil {
		return SandboxCopy{}, err
	}
	if _, err := os.Stat(local); err != nil {
		return SandboxCopy{}, err
	}
	copied, _, err := s.copyIn(ctx, remote, func(w io.Writer) (folder.Report, error) { return folder.Pack(w, local) })
	return copied, err
}

// copyIn puts what pack writes at remote. After an error, placing says that
// the sandbox was told to put it in place. Before that, nothing has changed.
func (s Sandbox) copyIn(ctx context.Context, remote string, pack func(io.Writer) (folder.Report, error)) (copied SandboxCopy, placing bool, err error) {
	f, err := s.client.folderCopy(s.ID, "unpack", remote)
	if err != nil {
		return SandboxCopy{}, false, err
	}
	report, err := f.upload(ctx, pack)
	if err != nil {
		f.abort()
		return SandboxCopy{}, f.placing, refused(err)
	}
	return SandboxCopy{report.Files, report.Skipped, report.Changed}, true, nil
}

// Download copies a file or a whole folder of any size out of the sandbox.
// local is its new path. Links, permissions and times are kept. Whatever
// the sandbox sends, nothing is ever written outside local and no link
// there is followed. Files of the same name are replaced and others stay.
// Nothing changes until all of it has arrived. Ending ctx ends the copy.
func (s Sandbox) Download(ctx context.Context, remote, local string) (SandboxCopy, error) {
	if err := segment("sandbox", s.ID); err != nil {
		return SandboxCopy{}, err
	}
	target, err := filepath.Abs(local)
	if err != nil {
		return SandboxCopy{}, err
	}
	f, err := s.client.folderCopy(s.ID, "pack", remote)
	if err != nil {
		return SandboxCopy{}, err
	}
	got, err := f.download(ctx, target)
	if err != nil {
		f.abort()
		return SandboxCopy{}, refused(err)
	}
	return got, nil
}

// refused reports a stream that a copy cannot take as Heaven does.
func refused(err error) error {
	var named *folder.Error
	if errors.As(err, &named) {
		return &APIError{Code: "file_refused", Message: named.Error() + ".", cause: err}
	}
	return err
}

// damaged reports a stream that is not one that a sandbox makes.
func damaged(err error) error {
	var path *fs.PathError
	var link *os.LinkError
	var named *folder.Error
	if errors.As(err, &path) || errors.As(err, &link) || errors.As(err, &named) {
		return err
	}
	return &APIError{Code: "file_refused", Message: "The copy is damaged: " + err.Error() + ".", cause: err}
}

// folderCopy is one copy, which the sandbox knows by its ID. It knows a
// repeated step by its offset, so a lost answer does no harm.
type folderCopy struct {
	client        *Client
	sandbox       string
	id, direction string
	remote        string
	run           string // set by the start step, before any other
	placing       bool   // An unpack was told to put its files in place.
}

func (c *Client) folderCopy(sandbox, direction, remote string) (*folderCopy, error) {
	id, err := NewIdempotencyKey()
	if err != nil {
		return nil, err
	}
	return &folderCopy{client: c, sandbox: sandbox, id: "c_" + id, direction: direction, remote: remote}, nil
}

// step sends one step until it has an answer.
func (f *folderCopy) step(ctx context.Context, step string, offset int64, digest string, data []byte) (SandboxTransferResult, error) {
	if err := ctx.Err(); err != nil {
		return SandboxTransferResult{}, err
	}
	req := transferCall(f.sandbox, SandboxTransfer{ID: f.id, Path: f.remote, Direction: f.direction, Step: step, Offset: offset, Digest: digest}, f.run, data)
	// Once the sandbox knows the copy, it outlasts a lost connection.
	req.files, req.going = true, f.run != ""
	// Only the commit changes files. A repeat of one may find them changed.
	req.changes, req.unsure = f.direction == "unpack" && step == "commit", f.placing
	if req.changes {
		f.placing = true // Chunks go in parallel, and only read it.
	}
	answer, err := typed[contract.TransferResult](ctx, f.client, req)
	v := transferOf(answer)
	if err != nil {
		return v, waitError(ctx, err)
	}
	sent := int64(len(data))
	if f.direction == "pack" {
		sent = int64(len(v.Data))
	}
	if v.Run == "" || f.run != "" && v.Run != f.run || v.Size < 0 || v.Offset < 0 || v.Offset > v.Size || len(v.Data) > copyChunk ||
		step == "chunk" && v.Offset != offset+sent {
		return v, req.noAnswer("Heaven's answer about the copy could not be read.", 0, nil)
	}
	if step == "start" {
		f.run = v.Run // before any other step begins
	}
	return v, nil
}

// commit has the sandbox check the stream and, for an upload, put it in
// place.
func (f *folderCopy) commit(ctx context.Context, sum hash.Hash) (SandboxTransferResult, error) {
	digest := hex.EncodeToString(sum.Sum(nil))
	for {
		v, err := f.step(ctx, "commit", 0, digest, nil)
		if err != nil {
			return v, err
		}
		if v.Growing {
			continue // The sandbox holds each answer while it works.
		}
		if !v.Committed || v.Digest != digest {
			return v, &APIError{Code: "file_refused", Message: "The copy did not arrive whole: its SHA-256 digest differs."}
		}
		return v, nil
	}
}

// abort ends what is under way, and lets the sandbox forget the copy.
func (f *folderCopy) abort() {
	if f.run == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f.step(ctx, "abort", 0, "", nil)
}

func (f *folderCopy) upload(ctx context.Context, pack func(io.Writer) (folder.Report, error)) (folder.Report, error) {
	if _, err := f.step(ctx, "start", 0, "", nil); err != nil {
		return folder.Report{}, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c := &chunker{ctx: ctx, cancel: cancel, copy: f, sum: sha256.New(), ended: make(chan struct{}, 1)}
	report, err := pack(c)
	if err == nil {
		err = c.flush()
	}
	if err != nil {
		// Read before the chunks still on their way are canceled, which would
		// hide why: a file that cannot be read, say.
		if failure := c.failure(); failure != nil {
			err = failure
		}
		cancel()
	}
	c.sending.Wait()
	if err == nil {
		err = c.failure()
	}
	if err != nil {
		return report, err
	}
	v, err := f.commit(ctx, c.sum)
	if err == nil && v.Files != report.Files {
		err = &APIError{Code: "file_refused", Message: fmt.Sprintf("The copy is not complete: the sandbox wrote %d of %d files.", v.Files, report.Files)}
	}
	return report, err
}

// chunker takes the stream of an upload and sends it in chunks, a few at
// once.
type chunker struct {
	ctx     context.Context
	cancel  context.CancelFunc
	copy    *folderCopy
	sum     hash.Hash
	part    []byte
	offset  int64         // where part begins
	ended   chan struct{} // some chunk has its answer
	sending sync.WaitGroup
	mu      sync.Mutex
	open    []int64 // the offsets on their way, oldest first
	err     error
}

// place takes a place for the chunk at offset if it can go now. It never
// goes further past the oldest one on its way than the sandbox takes it.
func (c *chunker) place(offset int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.open) >= copyWindow || len(c.open) > 0 && offset-c.open[0] > copyAhead {
		return c.err != nil
	}
	c.open = append(c.open, offset)
	return true
}

// done gives the place of the chunk at offset back.
func (c *chunker) done(offset int64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.open = slices.DeleteFunc(c.open, func(at int64) bool { return at == offset })
	if c.err == nil && err != nil {
		c.err = err
		c.cancel()
	}
	select {
	case c.ended <- struct{}{}:
	default:
	}
}

func (c *chunker) failure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *chunker) Write(p []byte) (int, error) {
	c.sum.Write(p)
	for rest := p; len(rest) > 0; {
		n := min(len(rest), copyChunk-len(c.part))
		c.part = append(c.part, rest[:n]...)
		rest = rest[n:]
		if len(c.part) == copyChunk {
			if err := c.flush(); err != nil {
				return 0, err
			}
		}
	}
	return len(p), nil
}

func (c *chunker) flush() error {
	part, offset := c.part, c.offset
	c.part, c.offset = make([]byte, 0, copyChunk), offset+int64(len(part))
	if len(part) == 0 {
		return c.failure()
	}
	for !c.place(offset) {
		select {
		case <-c.ended:
		case <-c.ctx.Done():
			return errors.Join(c.failure(), c.ctx.Err())
		}
	}
	if err := c.failure(); err != nil {
		return err
	}
	c.sending.Add(1)
	go func() {
		defer c.sending.Done()
		_, err := c.copy.step(c.ctx, "chunk", offset, "", part)
		c.done(offset, err)
	}()
	return nil
}

// download collects the stream in a file beside the target and writes it
// out only once it is complete and checked, so a copy that fails changes
// nothing.
func (f *folderCopy) download(ctx context.Context, target string) (SandboxCopy, error) {
	if _, err := f.step(ctx, "start", 0, "", nil); err != nil {
		return SandboxCopy{}, err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return SandboxCopy{}, err
	}
	staged := filepath.Join(filepath.Dir(target), ".heaven-"+f.id+".part")
	part, err := os.OpenFile(staged, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return SandboxCopy{}, err
	}
	defer os.Remove(staged)
	defer part.Close()
	sum := sha256.New()
	if err := f.receive(ctx, part, sum); err != nil {
		return SandboxCopy{}, err
	}
	v, err := f.commit(ctx, sum)
	if err != nil {
		return SandboxCopy{}, err
	}
	if _, err := part.Seek(0, io.SeekStart); err != nil {
		return SandboxCopy{}, err
	}
	if _, err := folder.Check(part, target); err != nil {
		return SandboxCopy{}, damaged(err)
	}
	if _, err := part.Seek(0, io.SeekStart); err != nil {
		return SandboxCopy{}, err
	}
	report, err := folder.Unpack(part, target)
	if err != nil {
		return SandboxCopy{}, &APIError{Code: "file_refused", Message: "The copy did not finish, and some of it may be written: " + err.Error() + ".", cause: err}
	}
	if report.Files+report.Left != v.Files {
		return SandboxCopy{}, &APIError{Code: "file_refused", Message: fmt.Sprintf("The copy is not complete: %d of %d files were written.", report.Files, v.Files)}
	}
	return SandboxCopy{report.Files, append(report.Skipped, v.Skipped...), v.Changed}, nil
}

// receive asks for several chunks at once and writes them in their order.
func (f *folderCopy) receive(ctx context.Context, w io.Writer, sum hash.Hash) error {
	// No request of this copy outlasts it, also those past the end.
	var asking sync.WaitGroup
	defer asking.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type answer struct {
		v   SandboxTransferResult
		err error
	}
	ask := func(at int64) <-chan answer {
		done := make(chan answer, 1)
		asking.Add(1)
		go func() {
			defer asking.Done()
			for {
				v, err := f.step(ctx, "chunk", at, "", nil)
				// Nothing yet means that the sandbox still reads its files.
				if err != nil || !v.Growing || len(v.Data) > 0 {
					done <- answer{v, err}
					return
				}
			}
		}()
		return done
	}
	var asked []<-chan answer
	var next int64
	for {
		for len(asked) < copyWindow {
			asked = append(asked, ask(next))
			next += copyChunk
		}
		a := <-asked[0]
		asked = asked[1:]
		if a.err != nil {
			return a.err
		}
		if _, err := w.Write(a.v.Data); err != nil {
			return err
		}
		sum.Write(a.v.Data)
		if !a.v.Growing {
			return nil // What was asked past the end is not needed.
		}
		if len(a.v.Data) != copyChunk {
			return call{}.noAnswer("Heaven's answer about the copy could not be read.", 0, nil)
		}
	}
}
