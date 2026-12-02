package heaven

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Files move through /v1/computer/exec as scp moves them (docs/API.md,
// "Running commands in a Computer"): an upload is the request body, a
// download the answer's, each streamed so a file of any size takes the same
// memory.

// transferStall ends a transfer that makes no progress for this long. A
// transfer that keeps moving may take as long as it needs.
const transferStall = time.Minute

// UploadResult is an upload's answer: the file's path in the Computer and
// the bytes it now holds.
type UploadResult struct {
	Path  string `json:"path"`
	Bytes int64  `json:"bytes"`
}

// UploadOptions are an upload's options.
type UploadOptions struct {
	// Mode sets the file's permissions, such as 0o644 (fs.ModeSetuid,
	// fs.ModeSetgid and fs.ModeSticky included). Zero keeps those of a file
	// already there, so 0o000 itself cannot be set here.
	Mode fs.FileMode
}

// Upload replaces the file at path in computer with what r reads, to its
// end. Heaven writes beside the old file and renames over it once the bytes
// are whole, so a refused or broken upload leaves the old file as it was.
// The upload asks Expect: 100-continue, so a refusal (a missing Computer,
// a path it may not write) comes back before r is read.
//
// Repeating an upload is harmless, so one whose connection failed is sent
// once more when r can be read again: an io.Seeker (such as an *os.File,
// from where it stands) or a reader never read. Otherwise its answer lost
// after r was read to its end is an *APIError of Kind "unknown" (read the
// file to see whether it changed), and one broken before then is Kind
// "unavailable", with the file unchanged. An error from r itself is
// returned as it is.
func (c *Client) Upload(ctx context.Context, computer, path string, r io.Reader, opts UploadOptions) (UploadResult, error) {
	if computer == "" || path == "" || r == nil {
		return UploadResult{}, errors.New("heaven: supply a Computer, a path in it and a reader")
	}
	query := url.Values{"computer": {computer}, "upload": {path}}
	if opts.Mode != 0 {
		mode, err := octal(opts.Mode)
		if err != nil {
			return UploadResult{}, err
		}
		query.Set("mode", mode)
	}
	seeker, _ := r.(io.Seeker)
	var start int64
	if seeker != nil {
		var err error
		if start, err = seeker.Seek(0, io.SeekCurrent); err != nil {
			seeker = nil // a pipe or terminal: read once
		}
	}
	for attempt := 0; ; attempt++ {
		body := newSource(r)
		up, resp, err := c.uploadOnce(ctx, query, body)
		if err == nil {
			return up, nil
		}
		started, whole, sent, failed := body.state()
		if failed != nil {
			return UploadResult{}, failed
		}
		var api *APIError
		if errors.As(err, &api) {
			return UploadResult{}, api // Heaven's refusal, a redirect, or an answer not Heaven's
		}
		if attempt == 0 && ctx.Err() == nil && (seeker != nil || !started) {
			// Before the source is touched again, the transport must be done with it.
			select {
			case <-body.closed:
			case <-ctx.Done():
				return UploadResult{}, ctx.Err()
			}
			if seeker != nil {
				body.settled()
				_, err = seeker.Seek(start, io.SeekStart)
			}
			if err != nil {
				return UploadResult{}, err
			}
			continue
		}
		lost := &APIError{Kind: "unavailable", cause: err}
		switch {
		case whole:
			lost.Kind = "unknown"
			lost.Message = fmt.Sprintf("the upload to %s on %s was sent whole but its answer was lost, so whether the file was replaced is unknown: read it to see, or send it again", path, computer)
		case started:
			lost.Message = fmt.Sprintf("the upload to %s on %s was cut short after %d bytes, so the file is unchanged", path, computer, sent)
		default:
			lost.Message = fmt.Sprintf("the upload to %s on %s could not be sent, so the file is unchanged", path, computer)
		}
		if resp != nil {
			lost.Status, lost.ReferenceID = resp.StatusCode, resp.Header.Get("Heaven-Request-Id")
		}
		return UploadResult{}, lost
	}
}

// UploadFile replaces the file at path in computer with the local file at
// localPath, read as it is sent.
func (c *Client) UploadFile(ctx context.Context, computer, localPath, path string, opts UploadOptions) (UploadResult, error) {
	f, err := os.Open(localPath)
	if err != nil {
		return UploadResult{}, err
	}
	defer f.Close()
	return c.Upload(ctx, computer, path, f, opts)
}

// Download writes the file at path in computer to w as it arrives and
// returns how many bytes it wrote. A missing or unreadable file is refused
// (an *APIError) before any byte. A download cut short returns the bytes
// written so far and an *APIError of Kind "unavailable" that wraps
// io.ErrUnexpectedEOF: w then holds only the start of the file, for the
// caller to discard, or use DownloadFile. It is sent once more only when no
// byte has arrived. An error from w itself is returned as it is.
func (c *Client) Download(ctx context.Context, computer, path string, w io.Writer) (int64, error) {
	return c.download(ctx, computer, path, w, nil)
}

// DownloadFile writes the file at path in computer to localPath and returns
// how many bytes it wrote. It writes beside localPath and renames over it
// only once the file is whole, so a refusal or a download cut short leaves a
// file already there as it was; one cut short starts over once. A replaced
// file keeps its permissions; a new one gets the umask's.
func (c *Client) DownloadFile(ctx context.Context, computer, path, localPath string) (int64, error) {
	var tag [6]byte
	if _, err := rand.Read(tag[:]); err != nil {
		return 0, err
	}
	part := filepath.Join(filepath.Dir(localPath), "."+filepath.Base(localPath)+"."+hex.EncodeToString(tag[:])+".part")
	f, err := os.OpenFile(part, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return 0, err
	}
	placed := false
	defer func() {
		if !placed {
			f.Close()
			os.Remove(part)
		}
	}()
	restart := func() error {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return f.Truncate(0)
	}
	n, err := c.download(ctx, computer, path, f, restart)
	if err != nil {
		return 0, err
	}
	if err := f.Sync(); err != nil {
		return 0, err
	}
	if fi, err := os.Stat(localPath); err == nil {
		if err := f.Chmod(fi.Mode().Perm()); err != nil {
			return 0, err
		}
	}
	if err := f.Close(); err != nil {
		return 0, err
	}
	if err := os.Rename(part, localPath); err != nil {
		return 0, err
	}
	placed = true
	return n, nil
}

func (c *Client) uploadOnce(ctx context.Context, query url.Values, body *source) (UploadResult, *http.Response, error) {
	ctx, dog := watch(ctx)
	defer dog.stop()
	body.dog = dog
	req, err := c.fileRequest(ctx, http.MethodPost, query, body)
	if err != nil {
		return UploadResult{}, nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Expect", "100-continue")
	resp, err := c.http.Do(req)
	if err != nil {
		return UploadResult{}, nil, dog.why(err)
	}
	reply, err := readReply(resp, call{method: http.MethodPost, path: req.URL.Path})
	if err != nil {
		return UploadResult{}, resp, dog.why(err)
	}
	var up UploadResult
	if err := json.Unmarshal(reply.Data, &up); err != nil {
		return UploadResult{}, resp, err
	}
	return up, nil, nil
}

func (c *Client) download(ctx context.Context, computer, path string, w io.Writer, restart func() error) (int64, error) {
	if computer == "" || path == "" || w == nil {
		return 0, errors.New("heaven: supply a Computer, a path in it and a writer")
	}
	query := url.Values{"computer": {computer}, "download": {path}}
	for attempt := 0; ; attempt++ {
		n, err := c.downloadOnce(ctx, query, w)
		var lost *lostDownload
		if !errors.As(err, &lost) {
			return n, err // the whole file, Heaven's refusal, or w's own error
		}
		if attempt == 0 && ctx.Err() == nil && (n == 0 || restart != nil) {
			if n > 0 {
				if err := restart(); err != nil {
					return 0, err
				}
			}
			continue
		}
		e := &APIError{Kind: "unavailable", Message: "the download could not be read; a download changes nothing, so send it again", cause: lost.cause}
		if n > 0 {
			e.Message = fmt.Sprintf("the download of %s from %s was cut short after %d bytes; a download changes nothing, so send it again", path, computer, n)
			e.cause = fmt.Errorf("%w: %w", io.ErrUnexpectedEOF, lost.cause)
		}
		if lost.resp != nil {
			e.Status, e.ReferenceID = lost.resp.StatusCode, lost.resp.Header.Get("Heaven-Request-Id")
		}
		return n, e
	}
}

// lostDownload is a download whose connection failed or whose answer was
// not Heaven's: it may be sent again.
type lostDownload struct {
	resp  *http.Response
	cause error
}

func (e *lostDownload) Error() string { return e.cause.Error() }

func (c *Client) downloadOnce(ctx context.Context, query url.Values, w io.Writer) (int64, error) {
	ctx, dog := watch(ctx)
	defer dog.stop()
	req, err := c.fileRequest(ctx, http.MethodGet, query, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, &lostDownload{cause: dog.why(err)}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, err := readReply(resp, call{method: http.MethodGet, path: req.URL.Path})
		var api *APIError
		if errors.As(err, &api) {
			return 0, api
		}
		return 0, &lostDownload{resp: resp, cause: fmt.Errorf("unexpected HTTP %d response: %v", resp.StatusCode, err)}
	}
	buf := make([]byte, 64<<10)
	var n int64
	for {
		k, err := resp.Body.Read(buf)
		if k > 0 {
			dog.pause() // w's pace is not Heaven's
			_, werr := w.Write(buf[:k])
			dog.resume()
			if werr != nil {
				return n, werr
			}
			n += int64(k)
		}
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			// A chunked answer that ends before its last chunk: the host
			// stopped. Never taken for the whole file.
			return n, &lostDownload{resp: resp, cause: dog.why(err)}
		}
	}
}

func (c *Client) fileRequest(ctx context.Context, method string, query url.Values, body io.Reader) (*http.Request, error) {
	target := c.base
	target.Path = "/v1/computer/exec"
	target.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, method, target.String(), body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "heaven-go/0.1")
	return req, nil
}

// source is an upload's body: r as the transport reads it, counting what it
// read and whether it reached the end, keeping r's own error apart from
// the connection's. Once the transport closes it, it reads no more.
type source struct {
	r      io.Reader
	dog    *watchdog
	closed chan struct{}
	once   sync.Once

	mu             sync.Mutex
	idle           *sync.Cond // signaled when a read of r returns
	reading        bool
	started, whole bool
	sent           int64
	failed         error
}

func newSource(r io.Reader) *source {
	s := &source{r: r, closed: make(chan struct{})}
	s.idle = sync.NewCond(&s.mu)
	return s
}

var errBodyClosed = errors.New("heaven: upload body closed")

func (s *source) Read(p []byte) (int, error) {
	s.mu.Lock()
	select {
	case <-s.closed:
		s.mu.Unlock()
		return 0, errBodyClosed
	default:
	}
	s.started, s.reading = true, true
	s.mu.Unlock()
	s.dog.pause() // r's pace is not Heaven's
	n, err := s.r.Read(p)
	s.dog.resume()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reading = false
	s.idle.Broadcast()
	s.sent += int64(n)
	switch {
	case err == io.EOF:
		s.whole = true
	case err != nil:
		s.failed = err
	}
	return n, err
}

// settled waits for a read of r still running when the transport closed
// the body: one that rewinds r must not race it.
func (s *source) settled() {
	s.mu.Lock()
	for s.reading {
		s.idle.Wait()
	}
	s.mu.Unlock()
}

func (s *source) Close() error {
	s.once.Do(func() { close(s.closed) })
	return nil
}

func (s *source) state() (started, whole bool, sent int64, failed error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started, s.whole, s.sent, s.failed
}

// watchdog cancels a transfer that makes no progress for transferStall,
// while it is not paused.
type watchdog struct {
	mu     sync.Mutex
	timer  *time.Timer
	cancel context.CancelCauseFunc
	ctx    context.Context
}

var errStalled = errors.New("heaven made no progress for a minute")

func watch(ctx context.Context) (context.Context, *watchdog) {
	ctx, cancel := context.WithCancelCause(ctx)
	d := &watchdog{cancel: cancel, ctx: ctx}
	d.timer = time.AfterFunc(transferStall, func() { cancel(errStalled) })
	return ctx, d
}

func (d *watchdog) pause() {
	d.mu.Lock()
	d.timer.Stop()
	d.mu.Unlock()
}

func (d *watchdog) resume() {
	d.mu.Lock()
	d.timer.Reset(transferStall)
	d.mu.Unlock()
}

func (d *watchdog) stop() {
	d.pause()
	d.cancel(nil)
}

// why names a stall as the cause of the error it led to.
func (d *watchdog) why(err error) error {
	if errors.Is(context.Cause(d.ctx), errStalled) {
		return fmt.Errorf("%w: %w", errStalled, err)
	}
	return err
}

func octal(m fs.FileMode) (string, error) {
	if m&^(fs.ModePerm|fs.ModeSetuid|fs.ModeSetgid|fs.ModeSticky) != 0 {
		return "", errors.New("heaven: UploadOptions.Mode holds only permission bits")
	}
	v := uint32(m.Perm())
	if m&fs.ModeSetuid != 0 {
		v |= 0o4000
	}
	if m&fs.ModeSetgid != 0 {
		v |= 0o2000
	}
	if m&fs.ModeSticky != 0 {
		v |= 0o1000
	}
	return fmt.Sprintf("%04o", v), nil
}
