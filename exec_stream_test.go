package heaven_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// stream begins a streamed answer and returns a function that writes one
// line of it, flushed.
func stream(w http.ResponseWriter) func(v any) error {
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Heaven-Request-Id", "req-stream")
	w.WriteHeader(http.StatusOK)
	w.(http.Flusher).Flush()
	return func(v any) error {
		raw, _ := json.Marshal(v)
		if _, err := w.Write(append(raw, '\n')); err != nil {
			return err
		}
		return http.NewResponseController(w).Flush()
	}
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

// writerFunc is an io.Writer from a function.
type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestExecStreamGivesOutputBeforeTheCommandEnds(t *testing.T) {
	read, ended := make(chan struct{}), make(chan struct{})
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "POST" || r.URL.Path != "/v1/computer/exec" || q.Get("computer") != "blog" || q.Get("command") != "make" ||
			r.Header.Get("Accept") != "application/x-ndjson" || r.Header.Get("Idempotency-Key") != "" {
			t.Errorf("request: %s %s %v", r.Method, r.URL, r.Header)
		}
		line := stream(w)
		_ = line(map[string]string{"stdout": b64("building\n")})
		select { // the command goes on until the client has its first output
		case <-read:
		case <-time.After(10 * time.Second):
			t.Error("the client never received the first output")
		}
		_ = line(map[string]string{"stdout": b64("done\n")})
		_ = line(map[string]int{"exit_code": 0})
		close(ended)
	})
	var out bytes.Buffer
	first := true
	stdout := writerFunc(func(p []byte) (int, error) {
		if first {
			first = false
			select {
			case <-ended:
				t.Error("the first output arrived only after the command ended")
			default:
			}
			close(read)
		}
		return out.Write(p)
	})
	exit, err := c.ExecStream(context.Background(), "blog", "make", nil, stdout, nil)
	if err != nil || exit != 0 || out.String() != "building\ndone\n" {
		t.Fatalf("exit %d, err %v, output %q", exit, err, out.String())
	}
}

func TestExecStreamKeepsChannelsApartAsBytesAndReturnsANonZeroExit(t *testing.T) {
	binary := string([]byte{0, 1, 0xff, 0xe2, '\n'})
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		line := stream(w)
		_ = line(map[string]string{"stdout": b64(binary)})
		_ = line(map[string]string{"stderr": b64("warning: x\n")})
		_ = line(map[string]string{"stdout": b64("more")})
		_ = line(map[string]bool{"later": true}) // a line this SDK does not know is skipped
		_ = line(map[string]int{"exit_code": 3})
	})
	var stdout, stderr bytes.Buffer
	exit, err := c.ExecStream(context.Background(), "blog", "make", nil, &stdout, &stderr)
	if err != nil || exit != 3 {
		t.Fatalf("exit %d, err %v", exit, err)
	}
	if stdout.String() != binary+"more" || stderr.String() != "warning: x\n" {
		t.Fatalf("stdout %q, stderr %q", stdout.String(), stderr.String())
	}
}

func TestExecStreamCutShortIsUnknownAndNeverSentAgain(t *testing.T) {
	var requests atomic.Int32
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_ = stream(w)(map[string]string{"stdout": b64("half")})
		panic(http.ErrAbortHandler) // the connection closes mid-answer
	})
	var out bytes.Buffer
	_, err := c.ExecStream(context.Background(), "blog", "deploy", nil, &out, nil)
	var stream *heaven.StreamError
	if !errors.As(err, &stream) || stream.Lobby || stream.ReferenceID != "req-stream" {
		t.Fatalf("err %v", err)
	}
	if out.String() != "half" || requests.Load() != 1 {
		t.Fatalf("output %q, %d requests", out.String(), requests.Load())
	}
}

func TestExecStreamWithoutAnExitStatusIsUnknown(t *testing.T) {
	for name, lines := range map[string][]any{
		"ended":   {map[string]string{"stdout": b64("x")}},
		"garbled": {map[string]string{"stdout": "not base64!"}, map[string]int{"exit_code": 0}},
	} {
		c := client(t, func(w http.ResponseWriter, r *http.Request) {
			line := stream(w)
			for _, l := range lines {
				_ = line(l)
			}
		})
		_, err := c.ExecStream(context.Background(), "blog", "deploy", nil, nil, nil)
		var stream *heaven.StreamError
		if !errors.As(err, &stream) || stream.Lobby {
			t.Errorf("%s: err %v", name, err)
		}
	}
}

func TestExecStreamEndsWithTheLobbysErrorLine(t *testing.T) {
	message := "The connection closed before the command finished, so whether it ran is unknown. Check the Computer before running it again."
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		line := stream(w)
		_ = line(map[string]string{"stderr": b64("partial\n")})
		_ = line(map[string]string{"error": message})
	})
	var stderr bytes.Buffer
	_, err := c.ExecStream(context.Background(), "blog", "deploy", nil, nil, &stderr)
	var stream *heaven.StreamError
	if !errors.As(err, &stream) || !stream.Lobby || stream.Message != message || stderr.String() != "partial\n" {
		t.Fatalf("err %#v, stderr %q", err, stderr.String())
	}
}

func TestExecStreamRefusedBeforeItBeginsIsAnAPIErrorSentOnce(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		kind   string
	}{
		{409, `{"version":1,"error":{"kind":"conflict","message":"blog is paused. Run ` + "`resume blog`" + ` first.","action":{"command":"resume","line":"resume blog"}}}`, "conflict"},
		{429, `{"version":1,"error":{"kind":"busy","message":"The host is busy, so the command did not run."}}`, "busy"},
		{502, `<html>bad gateway</html>`, "unknown"}, // a proxy's: the command may have started
	} {
		var requests atomic.Int32
		c := client(t, func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			w.WriteHeader(tc.status)
			_, _ = io.WriteString(w, tc.body)
		})
		_, err := c.ExecStream(context.Background(), "blog", "make", nil, nil, nil)
		var api *heaven.APIError
		var stream *heaven.StreamError
		if !errors.As(err, &api) || errors.As(err, &stream) || api.Kind != tc.kind || api.Status != tc.status || requests.Load() != 1 {
			t.Errorf("%d: err %v, %d requests", tc.status, err, requests.Load())
		}
	}
}

func TestExecStreamCanceledOrAFailedWriterStopsTheCommand(t *testing.T) {
	for _, how := range []string{"cancel", "writer"} {
		gone := make(chan struct{})
		c := client(t, func(w http.ResponseWriter, r *http.Request) {
			line := stream(w)
			defer close(gone) // the lobby closes the host session when its client leaves
			for i := 0; i < 300; i++ {
				if line(map[string]string{"stdout": b64(fmt.Sprintf("line %d\n", i))}) != nil || r.Context().Err() != nil {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Errorf("%s: the client never left", how)
		})
		ctx, cancel := context.WithCancel(context.Background())
		failure := errors.New("disk full")
		stdout := writerFunc(func(p []byte) (int, error) {
			if how == "writer" {
				return 0, failure
			}
			cancel()
			return len(p), nil
		})
		_, err := c.ExecStream(ctx, "blog", "tail -f log", nil, stdout, nil)
		cancel()
		var stream *heaven.StreamError
		want := map[string]error{"cancel": context.Canceled, "writer": failure}[how]
		if !errors.As(err, &stream) || stream.Lobby || !errors.Is(err, want) {
			t.Errorf("%s: err %v", how, err)
		}
		select {
		case <-gone:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s: the request did not end", how)
		}
	}
}

func TestExecStreamDeadlineEndsAQuietCommand(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		_ = stream(w)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := c.ExecStream(ctx, "blog", "sleep 600", nil, nil, nil)
	var stream *heaven.StreamError
	if !errors.As(err, &stream) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
		t.Fatalf("err %v after %s", err, time.Since(start))
	}
}

func TestExecStreamSendsInputAsTheBody(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("Content-Type") != "application/octet-stream" {
			t.Error("input sent without its content type")
		}
		line := stream(w)
		_ = line(map[string]string{"stdout": b64(strings.ToUpper(string(body)))})
		_ = line(map[string]int{"exit_code": 0})
	})
	var out bytes.Buffer
	exit, err := c.ExecStream(context.Background(), "blog", "tr a-z A-Z", strings.NewReader("hello"), &out, nil)
	if err != nil || exit != 0 || out.String() != "HELLO" {
		t.Fatalf("exit %d, err %v, output %q", exit, err, out.String())
	}
}
