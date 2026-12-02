package heaven_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

func client(t *testing.T, h http.HandlerFunc) *heaven.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-only" {
			t.Error("missing test credential")
		}
		h(w, r)
	}))
	t.Cleanup(server.Close)
	c, err := heaven.New(heaven.Config{APIKey: "test-only", BaseURL: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func recordings(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	// Use the current documentation examples in the infrastructure checkout.
	raw, err := os.ReadFile("../../web/apps/docs/generated/responses.json")
	if errors.Is(err, os.ErrNotExist) {
		raw, err = os.ReadFile("testdata/responses.json")
	}
	if err != nil {
		t.Fatal(err)
	}
	var fixtures map[string]json.RawMessage
	if err = json.Unmarshal(raw, &fixtures); err != nil {
		t.Fatal(err)
	}
	return fixtures
}

func TestLifecycle(t *testing.T) {
	fixtures := recordings(t)
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/computer/create":
			if r.Header.Get("Idempotency-Key") != "create-my-site" {
				t.Error("lost caller's request ID")
			}
			var body map[string]any
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["name"] != "my-site" || body["pool"] != "web" || body["request_id"] != nil {
				t.Error("invalid create fields", body)
			}
			w.Write(fixtures["computers/create"])
		case "GET /v1/computer/":
			if q.Has("computer") {
				if q.Get("computer") != "my-site" {
					t.Error(q)
				}
				fmt.Fprint(w, `{"version":1,"data":{"computer":{"computer":{"id":"abc","name":"my-site","tags":["build"]},"state":"running","pool_name":"web","ssh_dest":"my-site@heaven.dev"}}}`)
			} else {
				if q.Get("limit") != "2" || q.Get("after") != "a+b" || !reflect.DeepEqual(q["states"], []string{"running", "stopped"}) {
					t.Error(q)
				}
				w.Write(fixtures["computers/view"])
			}
		case "GET /v1/operation/":
			if q.Get("operation") != "op" {
				t.Error(q)
			}
			if q.Has("wait") && (q.Get("wait") != "true" || q.Get("timeout") != "2m0s") {
				t.Error(q)
			}
			w.Write(fixtures["operations/read"])
		case "POST /v1/computer/exec":
			if r.Header.Get("Idempotency-Key") != "" {
				t.Error("exec carried a retry key")
			}
			var body map[string]string
			if json.NewDecoder(r.Body).Decode(&body) != nil || body["command"] != "uname" || body["stdin"] != "YQBi" || body["computer"] != "my-site" {
				t.Error("invalid exec fields", body)
			}
			w.Write(fixtures["exec/run"])
		case "POST /v1/computer/delete":
			var body struct{ Computers []string }
			if r.Header.Get("Idempotency-Key") == "" || json.NewDecoder(r.Body).Decode(&body) != nil || !reflect.DeepEqual(body.Computers, []string{"my-site", "my-api"}) {
				t.Error("invalid delete")
			}
			w.Write(fixtures["computers/delete"])
		default:
			t.Errorf("unexpected route %s %s", r.Method, r.URL.String())
			http.NotFound(w, r)
		}
	})
	ctx := context.Background()
	created, err := c.CreateComputer(ctx, heaven.CreateOptions{Name: "my-site", Pool: "web", RequestID: "create-my-site"})
	if err != nil || created.Name != "my-site" || created.Operation.State != "accepted" || created.Operation.ComputerID == "" {
		t.Fatal(created, err)
	}
	page, err := c.ListComputers(ctx, heaven.ListOptions{Limit: 2, After: "a+b", States: []string{"running", "stopped"}})
	if err != nil || len(page.Computers) != 2 || page.Total != 2 || page.Computers[0].Pool != "web" {
		t.Fatal(page, err)
	}
	computer, err := c.GetComputer(ctx, "my-site")
	if err != nil || computer.ID != "abc" || computer.Pool != "web" || computer.SSHDest != "my-site@heaven.dev" || computer.State != "running" {
		t.Fatal(computer, err)
	}
	op, err := c.GetOperation(ctx, "op")
	if err != nil || op.State != "complete" {
		t.Fatal(op, err)
	}
	op, err = c.WaitOperation(ctx, "op", 2*time.Minute)
	if err != nil || op.Kind != "create" {
		t.Fatal(op, err)
	}
	run, err := c.Exec(ctx, "my-site", "uname", []byte("a\x00b"))
	if err != nil || run.ExitCode != 0 || !bytes.HasPrefix(run.Output, []byte("Linux my-site")) {
		t.Fatal(run, err)
	}
	del, err := c.DeleteComputers(ctx, []string{"my-site", "my-api"}, "")
	if err != nil || len(del.Results) != 2 || del.Results[1].Operation.Kind != "delete" {
		t.Fatal(del, err)
	}
}

func TestLostReply(t *testing.T) {
	for _, exec := range []bool{true, false} {
		t.Run(fmt.Sprint("exec=", exec), func(t *testing.T) {
			var calls atomic.Int32
			var key string
			c := client(t, func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if exec || n == 1 {
					key = r.Header.Get("Idempotency-Key")
					fmt.Fprint(w, `{"version":1,"data":`)
					return
				}
				if key == "" || key != r.Header.Get("Idempotency-Key") {
					t.Error("create retry changed key")
				}
				fmt.Fprintf(w, `{"version":1,"data":{"request_id":%q,"name":"once","operation":{"id":"op","state":"accepted"}}}`, key)
			})
			if exec {
				_, err := c.Exec(context.Background(), "test", "true", nil)
				var e *heaven.APIError
				if !errors.As(err, &e) || e.Kind != "unknown" || calls.Load() != 1 {
					t.Fatal(err, calls.Load())
				}
			} else {
				r, err := c.CreateComputer(context.Background(), heaven.CreateOptions{})
				if err != nil || r.Name != "once" || r.RequestID == "" || calls.Load() != 2 {
					t.Fatal(r, err, calls.Load())
				}
			}
		})
	}
}

func TestErrorsAndExit(t *testing.T) {
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "exec") {
			fmt.Fprint(w, `{"version":1,"data":{"exit_code":7,"output":null}}`)
			return
		}
		w.Header().Set("Retry-After", "8")
		w.Header().Set("Heaven-Request-Id", "support-ref")
		w.WriteHeader(429)
		fmt.Fprint(w, `{"version":1,"error":{"kind":"rate_limited","message":"wait a bit","operation_id":"op","action":{"command":"operation view","line":"operation view op"}}}`)
	})
	run, err := c.Exec(context.Background(), "a", "exit 7", nil)
	if err != nil || run.ExitCode != 7 || len(run.Output) != 0 {
		t.Fatal(run, err)
	}
	_, err = c.CreateComputer(context.Background(), heaven.CreateOptions{RequestID: "saved"})
	var e *heaven.APIError
	if !errors.As(err, &e) || e.Status != 429 || e.Kind != "rate_limited" || e.RequestID != "saved" || e.ReferenceID != "support-ref" || e.OperationID != "op" || e.RetryAfter != 8 || e.Action.Line != "operation view op" {
		t.Fatal(err)
	}
}

func TestCatalogCommand(t *testing.T) {
	fixtures := recordings(t)
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/command/":
			if r.URL.Query().Get("command") == "pool delete" {
				fmt.Fprint(w, `{"version":1,"data":{"commands":[{"name":"pool delete","flags":[{"name":"request-id"}],"retry":"reconcile","route":{"method":"POST","path":"/v1/pool/delete"}}]}}`)
			} else {
				w.Write(fixtures["command/view"])
			}
		case "/v1/account/":
			if r.Method != "GET" || r.URL.Query().Get("organization") != "one & two" {
				t.Error(r.Method, r.URL.Query())
			}
			w.Write(fixtures["account/view"])
		case "/v1/pool/delete":
			if r.Method != "POST" || r.Header.Get("Idempotency-Key") != "my-key" {
				t.Error(r.Method, r.Header.Get("Idempotency-Key"))
			}
			fmt.Fprint(w, `{"version":1,"data":{"request_id":"my-key"}}`)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
		}
	})
	reply, err := c.Command(context.Background(), "account list", map[string]any{"organization": "one & two"}, "")
	if err != nil || !json.Valid(reply.Data) {
		t.Fatal(reply, err)
	}
	_, err = c.Command(context.Background(), "pool delete", map[string]any{"pool": "web"}, "my-key")
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Command(context.Background(), "account view", nil, "unsupported")
	if err == nil {
		t.Fatal("read accepted request ID")
	}
	_, err = c.Command(context.Background(), "not a command", nil, "")
	if err == nil {
		t.Fatal("unrelated catalog entry dispatched")
	}
}

func TestRedirectAndContext(t *testing.T) {
	var other atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { other.Add(1) }))
	defer target.Close()
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/operation/" {
			<-r.Context().Done()
			return
		}
		http.Redirect(w, r, target.URL, 307)
	})
	_, err := c.Exec(context.Background(), "a", "true", nil)
	if err == nil || other.Load() != 0 {
		t.Fatal("redirect followed", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err = c.WaitOperation(ctx, "op", time.Minute)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("wait lost context deadline", err)
	}
	if _, err = heaven.New(heaven.Config{BaseURL: "http://example.com", APIKey: "test-only"}); err == nil {
		t.Fatal("accepted cleartext remote origin")
	}
}

func TestWaitReadsStateAfterServerTimeout(t *testing.T) {
	for _, extra := range []string{"", `,"operation_id":"op"`} {
		t.Run(extra, func(t *testing.T) {
			c := client(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("operation") != "op" {
					t.Error(r.URL.Query())
				}
				if r.URL.Query().Has("wait") {
					w.WriteHeader(503)
					fmt.Fprintf(w, `{"version":1,"error":{"kind":"unknown","message":"still in progress"%s}}`, extra)
					return
				}
				fmt.Fprint(w, `{"version":1,"data":{"operation":{"id":"op","state":"accepted"}}}`)
			})
			op, err := c.WaitOperation(context.Background(), "op", time.Second)
			if err != nil || op.State != "accepted" {
				t.Fatal(op, err)
			}
		})
	}
}

func TestClientFormattingKeepsKeyPrivate(t *testing.T) {
	cfg := heaven.Config{APIKey: "test-only-placeholder"}
	c, err := heaven.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []any{cfg, &cfg, c} {
		if strings.Contains(fmt.Sprintf("%v %+v %#v", v, v, v), cfg.APIKey) {
			t.Fatal("formatted client or configuration includes API key")
		}
	}
}
