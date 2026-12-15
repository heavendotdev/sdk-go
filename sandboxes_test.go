package heaven_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	heaven "github.com/heavendotdev/sdk-go"
)

const queuedBox = `{"sandbox":"s","ticket":"t","phase":"queued","pending":true}`
const runningBox = `{"sandbox":"s","ticket":"t","phase":"running","pending":false}`
const closedBox = `{"sandbox":"s","ticket":"t","phase":"closed","pending":false,"outcome":"destroyed"}`

func savedBox(persistence string) string {
	return fmt.Sprintf(`{"sandbox":"s","ticket":"t","phase":"closed","outcome":"suspended","persistence":%q}`, persistence)
}

// hit is one request as the server saw it.
type hit struct{ Method, Path, Query, Key, Type, Body string }

// record serves reply for each request and keeps every request it saw.
func record(t *testing.T, reply func(hit) (int, string)) (*heaven.Client, func() []hit) {
	var mu sync.Mutex
	var hits []hit
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		data, _ := io.ReadAll(r.Body)
		h := hit{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Idempotency-Key"), r.Header.Get("Content-Type"), string(data)}
		mu.Lock()
		hits = append(hits, h)
		mu.Unlock()
		status, body := reply(h)
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	})
	return c, func() []hit {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(hits)
	}
}

func TestSandboxLocalCancellation(t *testing.T) {
	c, hits := record(t, func(h hit) (int, string) {
		switch h.Method + " " + h.Path {
		case "POST /v1/sandboxes":
			return 202, queuedBox
		case "POST /v1/sandbox-tickets/t/cancel":
			return 200, `{"sandbox":"s","ticket":"t","phase":"closed","outcome":"cancelled"}`
		case "GET /v1/sandboxes/other":
			return 403, `{"error":"wrong project","code":"forbidden"}`
		}
		t.Error(h)
		return 404, `{"error":"no route","code":"not_found"}`
	})
	ctx := context.Background()
	box, err := c.CreateSandbox(ctx, heaven.SandboxOptions{Detached: true, RequestID: "create-1", Nested: true, Template: strings.Repeat("a", 64), TemplateDigest: strings.Repeat("b", 64)})
	if err != nil || !box.Pending {
		t.Fatal(box, err)
	}
	done, cancel := context.WithCancel(ctx)
	cancel()
	box, err = box.Wait(done)
	if !errors.Is(err, context.Canceled) || box.Ticket != "t" || !box.Pending {
		t.Fatal(box, err)
	}
	if _, err = box.Cancel(ctx, "cancel-1"); err != nil {
		t.Fatal(err)
	}
	_, err = c.GetSandbox(ctx, "other")
	var api *heaven.APIError
	if !errors.As(err, &api) || api.Kind != "forbidden" || api.Status != 403 {
		t.Fatal(err)
	}
	// The cancelled wait read nothing, and the cancel is a keyed {} on the ticket alone.
	want := []hit{
		{"POST", "/v1/sandboxes", "", "create-1", "application/json", fmt.Sprintf(`{"nested":true,"template":%q,"template_digest":%q}`, strings.Repeat("a", 64), strings.Repeat("b", 64))},
		{"POST", "/v1/sandbox-tickets/t/cancel", "", "cancel-1", "application/json", "{}"},
		{"GET", "/v1/sandboxes/other", "", "", "", ""},
	}
	if got := hits(); !slices.Equal(got, want) {
		t.Fatalf("got %+v", got)
	}
}

func TestSandboxProject(t *testing.T) {
	var cleaned atomic.Bool
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" && r.Header.Get("Idempotency-Key") == "" {
			t.Error("missing key")
		}
		q := r.URL.Query()
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/sandboxes":
			w.WriteHeader(202)
			fmt.Fprint(w, queuedBox)
		case "GET /v1/sandbox-tickets/t":
			fmt.Fprint(w, runningBox)
		case "POST /v1/sandboxes/s/exec":
			var body map[string]string
			if json.NewDecoder(r.Body).Decode(&body) != nil || len(body) != 2 || body["command"] != "cmd" || body["job"] != "j" || r.Header.Get("Idempotency-Key") != "j" {
				t.Error(body)
			}
			w.WriteHeader(202)
			fmt.Fprint(w, `{"job":"j","sandbox":"s","pending":true}`)
		case "GET /v1/sandboxes/s/jobs/j":
			fmt.Fprint(w, `{"job":"j","sandbox":"s","exit_code":7,"output":"b2sK"}`)
		case "GET /v1/sandboxes/s/jobs/j/logs":
			if q.Get("offset") != "1" {
				t.Error(q)
			}
			fmt.Fprint(w, `{"output":"/w==","next":2}`)
		case "GET /v1/sandboxes/s/files", "POST /v1/sandboxes/s/files":
			if q.Get("path") != "/a b" || len(q) != 1 {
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
		case "POST /v1/sandboxes/s/transfer":
			var b struct {
				Ticket   string
				Data     []byte
				Transfer heaven.SandboxTransfer
			}
			if json.NewDecoder(r.Body).Decode(&b) != nil || b.Ticket != "t" || b.Transfer.Step != "chunk" || string(b.Data) != "abc" {
				t.Error("invalid transfer request")
			}
			fmt.Fprint(w, `{"ticket":"t","size":3,"offset":3}`)
		case "POST /v1/sandboxes/s/previews":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["visibility"] != "private" || body["port"] != float64(3000) || body["sandbox"] != nil {
				t.Error(body)
			}
			fmt.Fprint(w, `{"name":"demo","revision":1}`)
		case "GET /v1/sandboxes/s/previews":
			fmt.Fprint(w, `{"previews":[{"name":"demo","revision":1}]}`)
		case "POST /v1/sandboxes/s/previews/withdraw":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || len(body) != 2 || body["name"] != "demo" || body["revision"] != float64(1) {
				t.Error(body)
			}
			fmt.Fprint(w, `{"withdrawn":true}`)
		case "DELETE /v1/sandboxes/s":
			if data, _ := io.ReadAll(r.Body); len(data) != 0 || r.Header.Get("Content-Type") != "" {
				t.Error("delete sent a body")
			}
			cleaned.Store(true)
			fmt.Fprint(w, closedBox)
		default:
			t.Error(r.Method, r.URL.Path)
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
		if v, err := s.Transfer(ctx, heaven.SandboxTransfer{ID: "up", Path: "project/a", Direction: "upload", Step: "chunk"}, "t", []byte("abc")); err != nil || v.Offset != 3 {
			t.Fatal(v, err)
		}
		if count, err := s.WriteFile(ctx, "/a b", []byte{255}, ""); err != nil || count != 1 {
			t.Fatal(count, err)
		}
		if data, err := s.ReadFile(ctx, "/a b"); err != nil || string(data) != "\xff" {
			t.Fatal(data, err)
		}
		p, err := s.Preview(ctx, 3000, heaven.PreviewOptions{})
		if err != nil || p.Revision != 1 {
			t.Fatal(p, err)
		}
		if list, err := s.Previews(ctx); err != nil || len(list) != 1 || list[0].Name != "demo" {
			t.Fatal(list, err)
		}
		if ok, err := s.Withdraw(ctx, p.Name, p.Revision, ""); err != nil || !ok {
			t.Fatal(ok, err)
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
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/project/":
			fmt.Fprint(w, `{"selected":"p","project":{"id":"p"},"actions":["files"]}`)
		case "GET /v1/project/wallet":
			fmt.Fprint(w, `{"cap":10,"available":4}`)
		case "GET /v1/sandboxes/s":
			fmt.Fprint(w, runningBox)
		case "GET /v1/sandboxes/s/storage":
			if q.Get("save") != "save" || len(q) != 1 {
				t.Error(q)
			}
			fmt.Fprint(w, `{"storage":{"save":"save","free_until":10}}`)
		case "POST /v1/sandboxes/s/storage/quote":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || len(body) != 1 || body["seconds"] != float64(90) {
				t.Error(body)
			}
			fmt.Fprint(w, `{"storage":{"quote":"price","maximum":20,"micros_per_gib_second":0,"micros_per_gib_30_days":20000}}`)
		case "POST /v1/sandboxes/s/storage/extend":
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || len(body) != 1 || body["quote"] != "price" || r.Header.Get("Idempotency-Key") != "extend-1" {
				t.Error(body)
			}
			fmt.Fprint(w, `{"storage":{"expires_at":100}}`)
		case "POST /v1/sandboxes/s/exec":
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
			t.Error(r.Method, r.URL.Path)
		}
	})
	ctx := context.Background()
	if project, err := c.Project(ctx); err != nil || project.Selected != "p" || project.Project.ID != "p" {
		t.Fatal(project, err)
	}
	if wallet, err := c.SandboxWallet(ctx); err != nil || wallet.Cap != 10 || wallet.Available != 4 {
		t.Fatal(wallet, err)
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
		paths := map[int32]string{
			1: "POST /v1/sandboxes", 2: "GET /v1/sandbox-tickets/t", 3: "GET /v1/sandbox-tickets/t",
			4: "POST /v1/sandboxes/s/exec", 5: "GET /v1/sandboxes/s/jobs/j", 6: "GET /v1/sandboxes/s/jobs/j",
			7: "GET /v1/sandboxes",
		}
		if got := r.Method + " " + r.URL.Path; got != paths[step] {
			t.Errorf("step %d got %s", step, got)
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
			fmt.Fprintf(w, `{"sandboxes":[{"sandbox":"s","ticket":"t","phase":"running","created_at":%q,"persistence":"files"}]}`, created)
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
	if err != nil || len(list) != 1 || list[0].CreatedAt != created || list[0].Persistence != "files" {
		t.Fatal(list, err)
	}
}

func TestSandboxSnapshot(t *testing.T) {
	c, hits := record(t, func(h hit) (int, string) {
		switch h.Method + " " + h.Path {
		case "GET /v1/sandboxes/s":
			return 200, savedBox("memory")
		case "POST /v1/sandboxes":
			return 200, `{"sandbox":"child","phase":"running"}`
		case "POST /v1/sandboxes/s/snapshots", "GET /v1/snapshots":
			return 200, `{"snapshots":[{"snapshot":"base","phase":"ready"}]}`
		case "DELETE /v1/snapshots/base":
			return 200, `{"snapshots":[{"snapshot":"base","phase":"deleted"}]}`
		}
		return 404, "{}"
	})
	ctx := context.Background()
	source, err := c.GetSandbox(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	saved, err := source.Snapshot(ctx, "base", "save")
	if err != nil || saved.Snapshot != "base" {
		t.Fatal(err, saved)
	}
	items, err := c.ListSandboxSnapshots(ctx)
	if err != nil || len(items) != 1 || items[0] != saved {
		t.Fatal(err, items)
	}
	child, err := c.CreateSandbox(ctx, heaven.SandboxOptions{Snapshot: "base"})
	if err != nil || child.ID != "child" {
		t.Fatal(err, child)
	}
	deleted, err := c.DeleteSandboxSnapshot(ctx, "base", "remove")
	if err != nil || deleted.Phase != "deleted" {
		t.Fatal(err, deleted)
	}
	got := hits()
	if got[1] != (hit{"POST", "/v1/sandboxes/s/snapshots", "", "save", "application/json", `{"snapshot":"base","source_ticket":"t"}`}) || got[3].Body != `{"snapshot":"base"}` || got[4].Body != "" {
		t.Fatal(got)
	}
}

func TestSandboxFork(t *testing.T) {
	c, hits := record(t, func(h hit) (int, string) {
		if h.Method == "GET" {
			return 200, savedBox("files")
		}
		return 200, `{"sandbox":"copy","ticket":"u","phase":"running"}`
	})
	ctx := context.Background()
	source, err := c.GetSandbox(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	child, err := source.Fork(ctx, heaven.SandboxForkOptions{Name: "child", RequestID: "op"})
	if err != nil || child.ID != "copy" || source.ID != "s" {
		t.Fatal(child, err)
	}
	if got := hits(); len(got) != 2 || got[1] != (hit{"POST", "/v1/sandboxes/s/fork", "", "op", "application/json", `{"name":"child","source_ticket":"t"}`}) {
		t.Fatalf("fork request: %+v", got)
	}
}

func TestSandboxLifecycleRoutes(t *testing.T) {
	c, hits := record(t, func(h hit) (int, string) {
		switch h.Method + " " + h.Path {
		case "GET /v1/sandboxes/s":
			return 200, `{"sandbox":"s","ticket":"t","phase":"suspended","persistence":"memory"}`
		case "POST /v1/sandboxes/s/stop":
			return 200, savedBox("files")
		case "POST /v1/sandboxes/s/suspend":
			return 200, savedBox("memory")
		case "POST /v1/sandboxes/s/start", "POST /v1/sandboxes/s/resume":
			return 200, runningBox
		case "DELETE /v1/sandboxes/s":
			return 200, closedBox
		}
		t.Error(h)
		return 404, `{"error":"no route","code":"not_found"}`
	})
	ctx := context.Background()
	box, err := c.GetSandbox(ctx, "s")
	if err != nil || box.Phase != "suspended" || box.Persistence != "memory" {
		t.Fatal(box, err)
	}
	steps := []func() (heaven.Sandbox, error){
		func() (heaven.Sandbox, error) { return box.Stop(ctx, heaven.SandboxChange{RequestID: "k-stop"}) },
		func() (heaven.Sandbox, error) { return box.Suspend(ctx, heaven.SandboxChange{RequestID: "k-suspend"}) },
		func() (heaven.Sandbox, error) {
			return box.Start(ctx, heaven.SandboxOptions{Name: "ignored", Size: "small", Seconds: 60, RequestID: "k-start"})
		},
		func() (heaven.Sandbox, error) { return box.Resume(ctx, heaven.SandboxOptions{RequestID: "k-resume"}) },
		func() (heaven.Sandbox, error) { return box.Delete(ctx, heaven.SandboxChange{RequestID: "k-delete"}) },
		func() (heaven.Sandbox, error) { return box.Destroy(ctx, heaven.SandboxChange{RequestID: "k-destroy"}) },
	}
	for i, step := range steps {
		if got, err := step(); err != nil || got.ID != "s" {
			t.Fatal(i, got, err)
		}
	}
	// Each change is one keyed request on its own path, with no action,
	// ticket or ID repeated in the body. Delete sends no body.
	want := []hit{
		{"GET", "/v1/sandboxes/s", "", "", "", ""},
		{"POST", "/v1/sandboxes/s/stop", "", "k-stop", "application/json", "{}"},
		{"POST", "/v1/sandboxes/s/suspend", "", "k-suspend", "application/json", "{}"},
		{"POST", "/v1/sandboxes/s/start", "", "k-start", "application/json", `{"size":"small","seconds":60}`},
		{"POST", "/v1/sandboxes/s/resume", "", "k-resume", "application/json", "{}"},
		{"DELETE", "/v1/sandboxes/s", "", "k-delete", "", ""},
		{"DELETE", "/v1/sandboxes/s", "", "k-destroy", "", ""},
	}
	if got := hits(); !slices.Equal(got, want) {
		t.Fatalf("got %+v", got)
	}
}

func TestSandboxDeleteRetriesExactly(t *testing.T) {
	var dropped atomic.Bool
	var keys []string
	var mu sync.Mutex
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/sandboxes/s":
			fmt.Fprint(w, runningBox)
			return
		case "DELETE /v1/sandboxes/s":
		default:
			t.Error(r.Method, r.URL.Path)
		}
		mu.Lock()
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		mu.Unlock()
		if dropped.CompareAndSwap(false, true) {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			conn.Close()
			return
		}
		fmt.Fprint(w, closedBox)
	})
	ctx := context.Background()
	box, err := c.GetSandbox(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	// The lost reply is sent again once, to the same path with the same key.
	if _, err := box.Delete(ctx, heaven.SandboxChange{}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatal(keys)
	}
}

func TestSandboxSaveDiscrimination(t *testing.T) {
	for _, tc := range []struct {
		name, route, reply string
		ok                 bool
	}{
		{"stop saved files", "stop", savedBox("files"), true},
		{"stop saved memory", "stop", savedBox("memory"), false},
		{"stop without persistence", "stop", `{"sandbox":"s","ticket":"t","phase":"closed","outcome":"suspended"}`, false},
		{"suspend saved memory", "suspend", savedBox("memory"), true},
		{"suspend fell back to files", "suspend", savedBox("files"), false},
		{"suspend without persistence", "suspend", `{"sandbox":"s","ticket":"t","phase":"closed","outcome":"suspended"}`, false},
		{"suspend destroyed", "suspend", closedBox, false},
		{"suspend phase only", "suspend", `{"sandbox":"s","ticket":"t","phase":"suspended","persistence":"memory"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The change is accepted, then completes on the ticket.
			c, hits := record(t, func(h hit) (int, string) {
				switch h.Method + " " + h.Path {
				case "GET /v1/sandboxes/s":
					return 200, runningBox
				case "POST /v1/sandboxes/s/" + tc.route:
					return 202, queuedBox
				case "GET /v1/sandbox-tickets/t":
					return 200, tc.reply
				}
				t.Error(h)
				return 404, `{"error":"no route","code":"not_found"}`
			})
			ctx := context.Background()
			box, err := c.GetSandbox(ctx, "s")
			if err != nil {
				t.Fatal(err)
			}
			opts := heaven.SandboxChange{RequestID: "k"}
			if tc.route == "stop" {
				box, err = box.Stop(ctx, opts)
			} else {
				box, err = box.Suspend(ctx, opts)
			}
			var api *heaven.APIError
			if tc.ok != (err == nil) {
				t.Fatal(box, err)
			}
			if !tc.ok && (!errors.As(err, &api) || api.Kind != "sandbox_failed" || api.OperationID != "t" || !strings.Contains(api.Message, "ticket t")) {
				t.Fatal(err)
			}
			// The failed wait still returns the finished snapshot, and no
			// second change was sent.
			if box.Ticket != "t" || box.Pending {
				t.Fatal(box)
			}
			posts := 0
			for _, h := range hits() {
				if h.Method != "GET" {
					posts++
				}
			}
			if posts != 1 {
				t.Fatal(hits())
			}
		})
	}
}

func TestSandboxDetachedChanges(t *testing.T) {
	var reads atomic.Int32
	c, hits := record(t, func(h hit) (int, string) {
		switch h.Method + " " + h.Path {
		case "GET /v1/sandboxes/s":
			return 200, runningBox
		case "POST /v1/sandboxes/s/suspend", "POST /v1/sandboxes/s/resume", "DELETE /v1/sandboxes/s":
			return 202, queuedBox
		case "GET /v1/sandbox-tickets/t":
			if reads.Add(1) == 1 {
				return 200, `{"sandbox":"s","ticket":"t","phase":"saving","pending":true}`
			}
			return 200, savedBox("memory")
		}
		t.Error(h)
		return 404, `{"error":"no route","code":"not_found"}`
	})
	ctx := context.Background()
	box, err := c.GetSandbox(ctx, "s")
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := box.Suspend(ctx, heaven.SandboxChange{Detached: true})
	if err != nil || !accepted.Pending || accepted.Ticket != "t" || reads.Load() != 0 {
		t.Fatal(accepted, err)
	}
	for _, detach := range []func() (heaven.Sandbox, error){
		func() (heaven.Sandbox, error) { return box.Resume(ctx, heaven.SandboxOptions{Detached: true}) },
		func() (heaven.Sandbox, error) { return box.Delete(ctx, heaven.SandboxChange{Detached: true}) },
	} {
		if got, err := detach(); err != nil || !got.Pending {
			t.Fatal(got, err)
		}
	}
	if reads.Load() != 0 {
		t.Fatal("a detached change waited")
	}
	// A timed-out wait keeps the handle, and a later wait still checks
	// that memory was saved.
	expired, cancel := context.WithCancel(ctx)
	cancel()
	held, err := accepted.Wait(expired)
	if !errors.Is(err, context.Canceled) || held.Ticket != "t" || !held.Pending {
		t.Fatal(held, err)
	}
	done, err := held.Wait(ctx)
	if err != nil || done.Persistence != "memory" || reads.Load() != 2 {
		t.Fatal(done, err)
	}
	// Suspend, resume and delete were each sent once, and waiting only read.
	changes := 0
	for _, h := range hits() {
		if h.Method != "GET" {
			changes++
		}
	}
	if changes != 3 {
		t.Fatal(hits())
	}
}

func TestSandboxPathSegments(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		t.Error("sent", r.Method, r.URL.String())
	})
	ctx := context.Background()
	long := strings.Repeat("a", 65)
	for _, id := range []string{"", "..", "a/b", "a%2Fb", "https://example.com/x", "a b", "a\nb", long, "é"} {
		if _, err := c.GetSandbox(ctx, id); err == nil {
			t.Error("GetSandbox accepted", id)
		}
		if _, err := c.SandboxTicket(ctx, id); err == nil {
			t.Error("SandboxTicket accepted", id)
		}
		box := heaven.Sandbox{ID: id, Ticket: id}
		if _, err := box.Cancel(ctx, ""); err == nil {
			t.Error("Cancel accepted", id)
		}
		if _, err := box.Stop(ctx, heaven.SandboxChange{}); err == nil {
			t.Error("Stop accepted", id)
		}
		if _, err := box.Delete(ctx, heaven.SandboxChange{}); err == nil {
			t.Error("Delete accepted", id)
		}
		if _, err := box.ReadFile(ctx, "/etc/hostname"); err == nil {
			t.Error("ReadFile accepted", id)
		}
	}
	box := heaven.Sandbox{ID: "s"}
	for _, job := range []string{"..", "j/logs", long} {
		if _, err := box.Result(ctx, job); err == nil {
			t.Error("Result accepted", job)
		}
		if _, err := box.Logs(ctx, job, 0); err == nil {
			t.Error("Logs accepted", job)
		}
		if _, err := box.Exec(ctx, "true", heaven.SandboxChange{RequestID: job}); err == nil {
			t.Error("Exec accepted job", job)
		}
	}
}
