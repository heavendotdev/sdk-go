package heaven_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// fileLobby moves files as the lobby's /v1/computer/exec does
// (internal/lobby/remote_files.go): an upload is the request body, refused
// before it is read when the Computer or path is wrong, and answered
// {path, bytes} once whole; a download is the file's bytes, and one the host
// cut short ends the answer without its last chunk, never as a whole file.
type fileLobby struct {
	mu     sync.Mutex
	files  map[string][]byte
	script []string // one step per request: lose_answer, cut_upload, cut_download, proxy_502
	seen   []*http.Request
	client *heaven.Client
}

func newFileLobby(t *testing.T) *fileLobby {
	t.Helper()
	l := &fileLobby{files: map[string][]byte{}}
	server := httptest.NewServer(http.HandlerFunc(l.serve))
	t.Cleanup(server.Close)
	c, err := heaven.New(heaven.Config{APIKey: "test-only", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	l.client = c
	return l
}

func (l *fileLobby) refuse(w http.ResponseWriter, status int, kind, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Heaven-Request-Id", "req-files")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]any{"version": 1, "error": map[string]string{"kind": kind, "message": message}})
}

func (l *fileLobby) serve(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	l.seen = append(l.seen, r)
	step := ""
	if len(l.script) > 0 {
		step, l.script = l.script[0], l.script[1:]
	}
	l.mu.Unlock()
	q := r.URL.Query()
	switch {
	case r.Header.Get("Authorization") != "Bearer test-only":
		l.refuse(w, 401, "unauthenticated", "no key")
		return
	case step == "proxy_502":
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadGateway)
		io.WriteString(w, "<html>bad gateway</html>")
		return
	case q.Get("computer") == "missing":
		l.refuse(w, 404, "not_found", `No Computer "missing" that you can access.`)
		return
	}
	if r.Method == http.MethodPost {
		path := q.Get("upload")
		if strings.HasPrefix(path, "/root/") {
			l.refuse(w, 403, "denied", `Could not write "`+path+`": permission denied.`)
			return
		}
		var body []byte
		buf := make([]byte, 32<<10)
		for {
			n, err := r.Body.Read(buf)
			body = append(body, buf[:n]...)
			if step == "cut_upload" && len(body) > 0 {
				panic(http.ErrAbortHandler) // some of the file, then the connection breaks
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				panic(http.ErrAbortHandler) // the client broke off: the old file stays
			}
		}
		if step == "lose_answer" {
			panic(http.ErrAbortHandler) // the whole file, and no answer
		}
		l.mu.Lock()
		l.files[path] = body
		l.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"version": 1, "data": map[string]any{"path": path, "bytes": len(body)}})
		return
	}
	l.mu.Lock()
	data, ok := l.files[q.Get("download")]
	l.mu.Unlock()
	if !ok {
		l.refuse(w, 404, "not_found", `Could not read "`+q.Get("download")+`": no such file or directory.`)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Write(data[:len(data)/2])
	w.(http.Flusher).Flush()
	if step == "cut_download" {
		panic(http.ErrAbortHandler) // the host stopped: no last chunk
	}
	w.Write(data[len(data)/2:])
}

func (l *fileLobby) put(path string, data []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.files[path] = data
}

func (l *fileLobby) plan(steps ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.script = steps
}

func (l *fileLobby) request(i int) *http.Request {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.seen[i]
}

func (l *fileLobby) file(path string) ([]byte, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	data, ok := l.files[path]
	return data, ok
}

func (l *fileLobby) requests() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.seen)
}

// binary is every byte value, 75 KiB.
var binary = bytes.Repeat(func() []byte {
	b := make([]byte, 256)
	for i := range b {
		b[i] = byte(i)
	}
	return b
}(), 300)

// readOnce hides a reader's other methods, as a pipe or a socket has none.
type readOnce struct{ io.Reader }

// repeated reads b over and over.
type repeated struct {
	b []byte
	i int
}

func (r *repeated) Read(p []byte) (int, error) {
	n := copy(p, r.b[r.i:])
	r.i = (r.i + n) % len(r.b)
	return n, nil
}

func TestFilesRoundTrip(t *testing.T) {
	l := newFileLobby(t)
	ctx := context.Background()
	up, err := l.client.Upload(ctx, "my-site", "/srv/blob", bytes.NewReader(binary), heaven.UploadOptions{Mode: 0o640})
	if err != nil || up != (heaven.UploadResult{Path: "/srv/blob", Bytes: int64(len(binary))}) {
		t.Fatalf("upload: %+v %v", up, err)
	}
	if r := l.request(0); r.URL.Query().Get("mode") != "0640" || r.URL.Query().Get("computer") != "my-site" || r.Header.Get("Content-Type") != "application/octet-stream" || r.Header.Get("Idempotency-Key") != "" {
		t.Fatalf("upload request: %v %v", r.URL.Query(), r.Header)
	}
	var out bytes.Buffer
	if n, err := l.client.Download(ctx, "my-site", "/srv/blob", &out); err != nil || n != int64(len(binary)) || !bytes.Equal(out.Bytes(), binary) {
		t.Fatalf("download: %d %v", n, err)
	}
	if up, err := l.client.Upload(ctx, "my-site", "/srv/empty", strings.NewReader(""), heaven.UploadOptions{}); err != nil || up.Bytes != 0 {
		t.Fatalf("empty upload: %+v %v", up, err)
	}
	out.Reset()
	if n, err := l.client.Download(ctx, "my-site", "/srv/empty", &out); err != nil || n != 0 || out.Len() != 0 {
		t.Fatalf("empty download: %d %v", n, err)
	}
	if _, err := l.client.Upload(ctx, "my-site", "/srv/setuid", strings.NewReader("x"), heaven.UploadOptions{Mode: 0o755 | os.ModeSetuid}); err != nil || l.request(l.requests()-1).URL.Query().Get("mode") != "4755" {
		t.Fatalf("setuid mode: %v", err)
	}
}

func TestFilesLocalFilesAndPipes(t *testing.T) {
	l := newFileLobby(t)
	ctx := context.Background()
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "app.tar"), binary, 0o644)
	if _, err := l.client.UploadFile(ctx, "my-site", filepath.Join(dir, "app.tar"), "/srv/app.tar", heaven.UploadOptions{}); err != nil {
		t.Fatal(err)
	}
	if n, err := l.client.DownloadFile(ctx, "my-site", "/srv/app.tar", filepath.Join(dir, "copy.tar")); err != nil || n != int64(len(binary)) {
		t.Fatalf("download file: %d %v", n, err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "copy.tar")); !bytes.Equal(got, binary) {
		t.Fatal("copy differs")
	}
	if names := dirNames(t, dir); !slices.Equal(names, []string{"app.tar", "copy.tar"}) {
		t.Fatalf("left behind: %v", names)
	}
	pr, pw := io.Pipe()
	go func() {
		for range 3 {
			pw.Write(binary)
		}
		pw.Close()
	}()
	if up, err := l.client.Upload(ctx, "my-site", "/srv/piped", pr, heaven.UploadOptions{}); err != nil || up.Bytes != int64(3*len(binary)) {
		t.Fatalf("pipe: %+v %v", up, err)
	}
}

func TestFilesRefusalsComeBeforeTheFileIsRead(t *testing.T) {
	l := newFileLobby(t)
	ctx := context.Background()
	pr, pw := io.Pipe()
	go pw.Write([]byte("first bytes"))
	_, err := l.client.Upload(ctx, "missing", "/srv/x", pr, heaven.UploadOptions{})
	var api *heaven.APIError
	if !errors.As(err, &api) || api.Kind != "not_found" || api.Status != 404 || api.ReferenceID != "req-files" {
		t.Fatalf("missing Computer: %#v", err)
	}
	buf := make([]byte, 64)
	if n, _ := pr.Read(buf); string(buf[:n]) != "first bytes" {
		t.Fatalf("the pipe was read: %q", buf[:n])
	}
	if _, err := l.client.Upload(ctx, "my-site", "/root/x", strings.NewReader("data"), heaven.UploadOptions{}); !errors.As(err, &api) || api.Kind != "denied" {
		t.Fatalf("denied: %v", err)
	}
	if _, err := l.client.Download(ctx, "my-site", "/srv/none", io.Discard); !errors.As(err, &api) || api.Kind != "not_found" {
		t.Fatalf("missing file: %v", err)
	}
	if l.requests() != 3 {
		t.Fatalf("%d requests, want 3: a refusal is not sent again", l.requests())
	}
}

func TestFilesUploadSentAgainOnlyWhenItCanBeReadAgain(t *testing.T) {
	l := newFileLobby(t)
	ctx := context.Background()
	l.plan("lose_answer")
	f, _ := os.CreateTemp(t.TempDir(), "src")
	f.Write(binary)
	f.Seek(1000, io.SeekStart) // sent from where it stands, and again from there
	if up, err := l.client.Upload(ctx, "my-site", "/srv/again", f, heaven.UploadOptions{}); err != nil || up.Bytes != int64(len(binary)-1000) {
		t.Fatalf("seekable: %+v %v", up, err)
	}
	if got, _ := l.file("/srv/again"); !bytes.Equal(got, binary[1000:]) || l.requests() != 2 {
		t.Fatalf("resent %d bytes in %d requests", len(got), l.requests())
	}

	l.plan("lose_answer")
	_, err := l.client.Upload(ctx, "my-site", "/srv/once", readOnce{bytes.NewReader(binary)}, heaven.UploadOptions{})
	var api *heaven.APIError
	if !errors.As(err, &api) || api.Kind != "unknown" || !strings.Contains(api.Message, "sent whole") || l.requests() != 3 {
		t.Fatalf("read once, answer lost: %v after %d requests", err, l.requests())
	}

	l.put("/srv/old", []byte("old"))
	l.plan("cut_upload")
	// Far more than a machine buffers between the client and the server (a
	// loopback connection takes a few MiB, more on a busy machine), so the
	// cut always comes before the end. Made as it is read: 75 MiB.
	_, err = l.client.Upload(ctx, "my-site", "/srv/old", readOnce{io.LimitReader(&repeated{b: binary}, int64(len(binary))*1024)}, heaven.UploadOptions{})
	if !errors.As(err, &api) || api.Kind != "unavailable" || !strings.Contains(api.Message, "so the file is unchanged") || l.requests() != 4 {
		t.Fatalf("read once, cut short: %v after %d requests", err, l.requests())
	}
	if got, _ := l.file("/srv/old"); string(got) != "old" {
		t.Fatalf("the old file changed: %q", got)
	}
}

func TestFilesSourceAndDestinationErrorsAreTheirOwn(t *testing.T) {
	l := newFileLobby(t)
	ctx := context.Background()
	broken := errors.New("disk read failed")
	if _, err := l.client.Upload(ctx, "my-site", "/srv/x", io.MultiReader(strings.NewReader("some"), errReader{broken}), heaven.UploadOptions{}); !errors.Is(err, broken) {
		t.Fatalf("source error: %v", err)
	}
	if _, ok := l.file("/srv/x"); ok {
		t.Fatal("a broken upload was kept")
	}
	l.put("/srv/f", binary)
	full := errors.New("no space left on device")
	if _, err := l.client.Download(ctx, "my-site", "/srv/f", errWriter{full}); !errors.Is(err, full) || l.requests() != 2 {
		t.Fatalf("destination error: %v after %d requests", err, l.requests())
	}
}

func TestFilesDownloadCutShort(t *testing.T) {
	l := newFileLobby(t)
	ctx := context.Background()
	l.put("/srv/big", binary)
	l.plan("cut_download")
	var out bytes.Buffer
	n, err := l.client.Download(ctx, "my-site", "/srv/big", &out)
	var api *heaven.APIError
	if !errors.As(err, &api) || api.Kind != "unavailable" || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("cut download: %v", err)
	}
	if n != int64(len(binary)/2) || !bytes.Equal(out.Bytes(), binary[:n]) || l.requests() != 1 {
		t.Fatalf("got %d bytes in %d requests", n, l.requests())
	}

	dir := t.TempDir()
	dest := filepath.Join(dir, "big")
	l.plan("cut_download")
	if n, err := l.client.DownloadFile(ctx, "my-site", "/srv/big", dest); err != nil || n != int64(len(binary)) {
		t.Fatalf("a file download cut once starts over: %d %v", n, err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, binary) {
		t.Fatal("the restarted file differs")
	}
	os.WriteFile(dest, []byte("kept"), 0o640)
	os.Chmod(dest, 0o640)
	l.plan("cut_download", "cut_download")
	if _, err := l.client.DownloadFile(ctx, "my-site", "/srv/big", dest); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("cut twice: %v", err)
	}
	if _, err := l.client.DownloadFile(ctx, "my-site", "/srv/none", dest); !errors.As(err, &api) || api.Kind != "not_found" {
		t.Fatalf("missing: %v", err)
	}
	if got, _ := os.ReadFile(dest); string(got) != "kept" || !slices.Equal(dirNames(t, dir), []string{"big"}) {
		t.Fatalf("the file already there changed or a part file stayed: %q %v", got, dirNames(t, dir))
	}
	if _, err := l.client.DownloadFile(ctx, "my-site", "/srv/big", dest); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(dest); fi.Mode().Perm() != 0o640 {
		t.Fatalf("a replaced file's mode is %v, want 0640", fi.Mode().Perm())
	}
}

func TestFilesProxyAnswerToADownloadIsSentAgain(t *testing.T) {
	l := newFileLobby(t)
	l.put("/srv/f", []byte("data"))
	l.plan("proxy_502")
	var out bytes.Buffer
	if _, err := l.client.Download(context.Background(), "my-site", "/srv/f", &out); err != nil || out.String() != "data" || l.requests() != 2 {
		t.Fatalf("%q %v after %d requests", out.String(), err, l.requests())
	}
}

func TestFilesArgumentsAreCheckedFirst(t *testing.T) {
	l := newFileLobby(t)
	ctx := context.Background()
	for _, err := range []error{
		func() error {
			_, err := l.client.Upload(ctx, "my-site", "", strings.NewReader("x"), heaven.UploadOptions{})
			return err
		}(),
		func() error {
			_, err := l.client.Upload(ctx, "my-site", "/srv/x", nil, heaven.UploadOptions{})
			return err
		}(),
		func() error {
			_, err := l.client.Upload(ctx, "my-site", "/srv/x", strings.NewReader("x"), heaven.UploadOptions{Mode: os.ModeDir | 0o755})
			return err
		}(),
		func() error { _, err := l.client.Download(ctx, "", "/srv/x", io.Discard); return err }(),
	} {
		if err == nil {
			t.Error("accepted")
		}
	}
	if l.requests() != 0 {
		t.Fatalf("%d requests sent", l.requests())
	}
}

func TestFilesCanceled(t *testing.T) {
	l := newFileLobby(t)
	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	go func() {
		pw.Write(binary)
		cancel()
		time.Sleep(50 * time.Millisecond)
		pw.Write(binary)
		pw.Close()
	}()
	if _, err := l.client.Upload(ctx, "my-site", "/srv/canceled", pr, heaven.UploadOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	if _, ok := l.file("/srv/canceled"); ok {
		t.Fatal("a canceled upload was kept")
	}
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}
