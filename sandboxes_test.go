package heaven_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	heaven "github.com/heavendotdev/sdk-go"
)

const queuedBox = `{"sandbox":"s","ticket":"t","phase":"queued","pending":true}`
const runningBox = `{"sandbox":"s","ticket":"t","phase":"running","pending":false}`
const closedBox = `{"sandbox":"s","ticket":"t","phase":"closed","pending":false,"outcome":"destroyed"}`

func TestSandboxLocalCancellation(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/sandbox/create":
			w.WriteHeader(202)
			fmt.Fprint(w, queuedBox)
		case "/v1/sandbox/modify":
			var body map[string]string
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["action"] != "cancel" || body["ticket"] != "t" {
				t.Error(body)
			}
			fmt.Fprint(w, closedBox)
		case "/v1/sandbox/":
			w.WriteHeader(403)
			fmt.Fprint(w, `{"error":"wrong project","code":"forbidden"}`)
		default:
			t.Error(r.URL.Path)
		}
	})
	ctx := context.Background()
	box, err := c.CreateSandbox(ctx, heaven.SandboxOptions{Detached: true})
	if err != nil || !box.Pending {
		t.Fatal(box, err)
	}
	done, cancel := context.WithCancel(ctx)
	cancel()
	box, err = box.Wait(done)
	if !errors.Is(err, context.Canceled) || box.Ticket != "t" {
		t.Fatal(err)
	}
	if _, err = box.Cancel(ctx, ""); err != nil {
		t.Fatal(err)
	}
	_, err = c.GetSandbox(ctx, "other")
	var api *heaven.APIError
	if !errors.As(err, &api) || api.Kind != "forbidden" || api.Status != 403 {
		t.Fatal(err)
	}
}

func TestSandboxProject(t *testing.T) {
	var cleaned atomic.Bool
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.Header.Get("Idempotency-Key") == "" {
			t.Error("missing key")
		}
		q := r.URL.Query()
		switch r.URL.Path {
		case "/v1/sandbox/create":
			w.WriteHeader(202)
			fmt.Fprint(w, queuedBox)
		case "/v1/sandbox/":
			if q.Get("ticket") != "t" {
				t.Error(q)
			}
			fmt.Fprint(w, runningBox)
		case "/v1/sandbox/exec":
			var body map[string]string
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["job"] != "j" || r.Header.Get("Idempotency-Key") != "j" {
				t.Error(body)
			}
			w.WriteHeader(202)
			fmt.Fprint(w, `{"job":"j","sandbox":"s","pending":true}`)
		case "/v1/sandbox/result":
			if q.Get("job") != "j" || q.Get("sandbox") != "s" {
				t.Error(q)
			}
			fmt.Fprint(w, `{"job":"j","sandbox":"s","exit_code":7,"output":"b2sK"}`)
		case "/v1/sandbox/logs":
			if q.Get("offset") != "1" {
				t.Error(q)
			}
			fmt.Fprint(w, `{"output":"/w==","next":2}`)
		case "/v1/sandbox/file":
			if q.Get("path") != "/a b" {
				t.Error(q)
			}
			if r.Method == "GET" {
				w.Write([]byte{255})
				return
			}
			data, _ := io.ReadAll(r.Body)
			if string(data) != "\xff" || r.Header.Get("Content-Type") != "application/octet-stream" {
				t.Error(data)
			}
			fmt.Fprint(w, `{"bytes":1}`)
		case "/v1/sandbox/preview":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["visibility"] != "private" {
				t.Error(body)
			}
			fmt.Fprint(w, `{"name":"demo","revision":1}`)
		case "/v1/sandbox/delete":
			cleaned.Store(true)
			fmt.Fprint(w, closedBox)
		default:
			t.Error(r.URL.Path)
		}
	})
	ctx := context.Background()
	callback := errors.New("callback")
	err := c.WithSandbox(ctx, heaven.SandboxOptions{}, func(s heaven.Sandbox) error {
		job, err := s.Exec(ctx, "cmd", heaven.SandboxChange{RequestID: "j"})
		if err != nil || job.Text() != "ok\n" || job.ExitCode == nil || *job.ExitCode != 7 {
			t.Fatal(job, err)
		}
		logs, err := s.Logs(ctx, "j", 1)
		if err != nil || logs.Next != 2 || string(logs.Output) != "\xff" {
			t.Fatal(logs, err)
		}
		if count, err := s.WriteFile(ctx, "/a b", []byte{255}, ""); err != nil || count != 1 {
			t.Fatal(count, err)
		}
		if data, err := s.ReadFile(ctx, "/a b"); err != nil || string(data) != "\xff" {
			t.Fatal(data, err)
		}
		if p, err := s.Preview(ctx, 3000, heaven.PreviewOptions{}); err != nil || p.Revision != 1 {
			t.Fatal(p, err)
		}
		return callback
	})
	if !errors.Is(err, callback) || !cleaned.Load() {
		t.Fatal(err, cleaned.Load())
	}
}

func TestSandboxProjectStorageAndJobRetry(t *testing.T) {
	var first atomic.Pointer[string]
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.URL.Path {
		case "/v1/project/":
			fmt.Fprint(w, `{"selected":"p","project":{"id":"p"},"actions":["files"]}`)
		case "/v1/sandbox/":
			fmt.Fprint(w, runningBox)
		case "/v1/sandbox/storage":
			if q.Get("save") != "save" || q.Get("sandbox") != "s" {
				t.Error(q)
			}
			fmt.Fprint(w, `{"storage":{"save":"save","free_until":10}}`)
		case "/v1/sandbox/quote":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["seconds"] != float64(90) {
				t.Error(body)
			}
			fmt.Fprint(w, `{"storage":{"quote":"price","maximum":20,"micros_per_gib_second":0,"micros_per_gib_30_days":20000}}`)
		case "/v1/sandbox/extend":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["quote"] != "price" || r.Header.Get("Idempotency-Key") != "extend-1" {
				t.Error(body)
			}
			fmt.Fprint(w, `{"storage":{"expires_at":100}}`)
		case "/v1/sandbox/exec":
			var body map[string]string
			job := r.Header.Get("Idempotency-Key")
			if json.NewDecoder(r.Body).Decode(&body) != nil || job == "" || body["job"] != job {
				t.Error(body)
			}
			if first.CompareAndSwap(nil, &job) {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				conn.Close()
				return
			}
			if *first.Load() != job {
				t.Error("job changed during retry")
			}
			json.NewEncoder(w).Encode(map[string]any{"job": job, "sandbox": "s", "exit_code": 0})
		default:
			t.Error(r.URL.Path)
		}
	})
	ctx := context.Background()
	if project, err := c.Project(ctx); err != nil || project.Selected != "p" || project.Project.ID != "p" {
		t.Fatal(project, err)
	}
	box, err := c.GetSandbox(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	if saved, err := box.Storage(ctx, "save"); err != nil || saved.Storage.FreeUntil != 10 {
		t.Fatal(saved, err)
	}
	quote, err := box.Quote(ctx, 90)
	if err != nil || quote.Storage.Maximum != 20 || quote.Storage.MicrosPerGiB30Days != 20_000 {
		t.Fatal(quote, err)
	}
	if saved, err := box.Extend(ctx, quote.Storage.Quote, "extend-1"); err != nil || saved.Storage.ExpiresAt != 100 {
		t.Fatal(saved, err)
	}
	if job, err := box.Exec(ctx, "true", heaven.SandboxChange{}); err != nil || job.Job != *first.Load() {
		t.Fatal(job, err)
	}
}

func TestSandboxPollErrorsAndCreationTime(t *testing.T) {
	const created = "2026-12-13T10:01:00Z"
	var n atomic.Int32
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		step := n.Add(1)
		if (step == 1 || step == 4) != (r.Method == "POST") {
			t.Errorf("step %d got %s", step, r.Method)
		}
		switch step {
		case 1:
			w.WriteHeader(202)
			fmt.Fprint(w, queuedBox)
		case 2, 5:
			w.WriteHeader(403)
			fmt.Fprint(w, `{"error":"cannot poll","code":"forbidden"}`)
		case 3:
			fmt.Fprint(w, runningBox)
		case 4:
			w.WriteHeader(202)
			fmt.Fprint(w, `{"sandbox":"s","job":"j","pending":true}`)
		case 6:
			fmt.Fprint(w, `{"sandbox":"s","job":"j","exit_code":7}`)
		case 7:
			fmt.Fprintf(w, `{"sandboxes":[{"sandbox":"s","ticket":"t","phase":"running","created_at":%q}]}`, created)
		default:
			t.Errorf("unexpected request %d", step)
		}
	})
	ctx := context.Background()
	box, err := c.CreateSandbox(ctx, heaven.SandboxOptions{})
	var api *heaven.APIError
	if !errors.As(err, &api) || api.Kind != "forbidden" || api.Status != 403 || api.OperationID != "t" || box.Ticket != "t" {
		t.Fatal(box, err)
	}
	box, err = c.SandboxTicket(ctx, api.OperationID)
	if err != nil || box.CreatedAt != "" {
		t.Fatal(box, err)
	}
	job, err := box.Exec(ctx, "cmd", heaven.SandboxChange{})
	if !errors.As(err, &api) || api.OperationID != "j" || job.Job != "j" {
		t.Fatal(job, err)
	}
	result, err := box.Result(ctx, api.OperationID)
	if err != nil || result.ExitCode == nil || *result.ExitCode != 7 {
		t.Fatal(result, err)
	}
	list, err := c.ListSandboxes(ctx)
	if err != nil || len(list) != 1 || list[0].CreatedAt != created {
		t.Fatal(list, err)
	}
}
