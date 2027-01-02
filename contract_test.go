package heaven_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"iter"
	"maps"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
	"github.com/heavendotdev/sdk-go/internal/contract"
)

// example is one request of the contract with its answer. heaven-sdkgen writes
// them for every SDK.
type example struct {
	Operation, Name string
	IDs             map[string]string
	Fields          map[string]any
	Request         struct {
		Method, Path string
		Query        map[string]string
		Body         map[string]any
		Content      []byte
	}
	Status      int
	Answer      json.RawMessage
	AnswerBytes []byte `json:"answer_bytes"`
}

// operation is what the contract says about all requests of one kind.
type operation struct {
	Operation, Idempotency string
	MaxBytes               map[string]int `json:"max_bytes"`
}

func contractExamples(t *testing.T) (operations []operation, cases []example, refusals []json.RawMessage) {
	raw, err := os.ReadFile("testdata/contract.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Operations []operation
		Cases      []example
		Refusals   []json.RawMessage
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	return file.Operations, file.Cases, file.Refusals
}

// read makes the generated fields of an example.
func read[T any](t *testing.T, fields map[string]any) (v T) {
	t.Helper()
	raw, _ := json.Marshal(fields)
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func at[T any](p *T) (v T) {
	if p != nil {
		v = *p
	}
	return v
}

// publicCall makes the request of an example with what the SDK offers.
type publicCall func(ctx context.Context, t *testing.T, c *heaven.Client, box heaven.Sandbox, e example) (any, error)

var publicCalls = map[string]publicCall{
	"project_info": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		return c.Project(ctx)
	},
	"list": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		f, opts := read[contract.ListFields](t, e.Fields), heaven.SandboxListOptions{}
		if f.State != "" {
			opts.States = strings.Split(f.State, ",")
		}
		if name, value, ok := strings.Cut(f.Label, ":"); ok {
			opts.Labels = map[string]string{name: value}
		}
		return c.ListSandboxes(ctx, opts)
	},
	"status": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		return c.GetSandbox(ctx, e.IDs["sandbox"])
	},
	"run": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		return c.GetRun(ctx, e.IDs["run"])
	},
	"create": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		f := read[contract.CreateFields](t, e.Fields)
		return c.CreateSandbox(ctx, heaven.SandboxOptions{Name: f.Name, Size: f.Size, Nested: at(f.Nested), StopAfterSeconds: at(f.StopAfterSeconds),
			IdleTimeoutSeconds: f.IdleTimeoutSeconds, Labels: f.Labels, BudgetMicros: at(f.BudgetMicros), Outbound: f.Outbound, Snapshot: f.Snapshot,
			Template: f.Template, TemplateDigest: f.TemplateDigest, QueueTimeoutSeconds: at(f.QueueTimeoutSeconds), Detached: true})
	},
	"snapshot": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Snapshot(ctx, read[contract.SnapshotFields](t, e.Fields).Snapshot, "")
	},
	"snapshots": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		return c.ListSandboxSnapshots(ctx)
	},
	"delete_snapshot": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		return c.DeleteSandboxSnapshot(ctx, e.IDs["snapshot"], "")
	},
	"fork": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.ForkFields](t, e.Fields)
		return box.Fork(ctx, heaven.SandboxForkOptions{Name: f.Name, StopAfterSeconds: at(f.StopAfterSeconds), IdleTimeoutSeconds: f.IdleTimeoutSeconds,
			QueueTimeoutSeconds: at(f.QueueTimeoutSeconds), Labels: f.Labels, CopyLabels: at(f.CopyLabels), Detached: true})
	},
	"stop": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Stop(ctx, heaven.SandboxChange{Detached: true})
	},
	"start": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.StartFields](t, e.Fields)
		return box.Start(ctx, heaven.SandboxStartOptions{StopAfterSeconds: at(f.StopAfterSeconds), DiscardMemory: at(f.DiscardMemory),
			IdleTimeoutSeconds: f.IdleTimeoutSeconds, QueueTimeoutSeconds: at(f.QueueTimeoutSeconds), Detached: true})
	},
	"pause": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Pause(ctx, heaven.SandboxChange{Detached: true})
	},
	"resume": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.ResumeFields](t, e.Fields)
		return box.Resume(ctx, heaven.SandboxStartOptions{StopAfterSeconds: at(f.StopAfterSeconds), IdleTimeoutSeconds: f.IdleTimeoutSeconds,
			QueueTimeoutSeconds: at(f.QueueTimeoutSeconds), Detached: true})
	},
	"update": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.UpdateFields](t, e.Fields)
		return box.Update(ctx, heaven.SandboxTimers{IdleTimeoutSeconds: f.IdleTimeoutSeconds, StopAfterSeconds: f.StopAfterSeconds, Labels: f.Labels})
	},
	"cancel": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Cancel(ctx, "")
	},
	"delete": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Delete(ctx, heaven.SandboxChange{Detached: e.Fields["wait_seconds"] == nil})
	},
	"exec": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.ExecFields](t, e.Fields)
		opts := heaven.SandboxExecOptions{Cwd: f.Cwd, Env: f.Env, IdempotencyKey: f.Job, Detached: f.WaitSeconds == nil,
			StdinOpen: at(f.StdinOpen), StdinTimeoutSeconds: at(f.StdinTimeoutSeconds), ExecutionTimeoutSeconds: at(f.ExecutionTimeoutSeconds)}
		if stdin, ok := e.Fields["stdin"].(string); ok {
			opts.Stdin, _ = contract.Decoded(stdin, f.Encoding)
		}
		if f.WaitSeconds != nil { // The end of ctx decides how long Heaven may hold the answer.
			short, cancel := context.WithTimeout(ctx, time.Duration(*f.WaitSeconds)*time.Second+1500*time.Millisecond)
			defer cancel()
			ctx = short
		}
		return box.Exec(ctx, f.Command, opts)
	},
	"result": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Result(ctx, e.IDs["job"])
	},
	"logs": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Logs(ctx, e.IDs["job"], read[contract.LogsFields](t, e.Fields).After)
	},
	"jobs": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return all(box.Jobs().List(ctx, heaven.SandboxJobListOptions{PageSize: at(read[contract.JobsFields](t, e.Fields).Limit)}))
	},
	"cancel_job": func(ctx context.Context, t *testing.T, c *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		job, err := c.GetJob(ctx, heaven.SandboxJobReference{Sandbox: box.ID, Job: e.IDs["job"]})
		if err != nil {
			return nil, err
		}
		return job.Cancel(ctx, heaven.SandboxCancelOptions{Force: at(read[contract.CancelJobFields](t, e.Fields).Force), Detached: true})
	},
	"upload": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		n, err := box.WriteFile(ctx, read[contract.UploadFields](t, e.Fields).Path, e.Request.Content, "")
		return map[string]int64{"bytes": n}, err
	},
	"download": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.ReadFile(ctx, read[contract.DownloadFields](t, e.Fields).Path)
	},
	"preview": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.PreviewFields](t, e.Fields)
		return box.Preview(ctx, f.Port, heaven.PreviewOptions{Visibility: f.Visibility, ExpiresInSeconds: at(f.ExpiresInSeconds)})
	},
	"previews": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Previews(ctx)
	},
	"withdraw": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.WithdrawFields](t, e.Fields)
		ok, err := box.Withdraw(ctx, f.Name, f.Revision, "")
		return map[string]bool{"withdrawn": ok}, err
	},
	"wallet": func(ctx context.Context, t *testing.T, c *heaven.Client, _ heaven.Sandbox, e example) (any, error) {
		return c.SandboxWallet(ctx)
	},
	"storage": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return box.Storage(ctx)
	},
	"transfer": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.TransferFields](t, e.Fields)
		s := f.Transfer
		return box.Transfer(ctx, heaven.SandboxTransfer{ID: s.ID, Path: s.Path, Direction: s.Direction, Step: s.Step, Size: at(s.Size), Offset: at(s.Offset),
			Digest: s.Digest, Executable: at(s.Executable)}, f.Run, f.Data)
	},
	"fs_list": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return all(box.FS().List(ctx, read[contract.FSListFields](t, e.Fields).Path))
	},
	"fs_search": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.FSSearchFields](t, e.Fields)
		return all(box.FS().Search(ctx, f.Path, f.Query))
	},
	"fs_stat": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		entry, err := box.FS().Stat(ctx, read[contract.FSStatFields](t, e.Fields).Path)
		return map[string]any{"entry": entry}, err
	},
	"fs_exists": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		ok, err := box.FS().Exists(ctx, read[contract.FSExistsFields](t, e.Fields).Path)
		return map[string]any{"exists": ok}, err
	},
	"fs_mkdir": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.FSMkdirFields](t, e.Fields)
		return struct{}{}, box.FS().Mkdir(ctx, f.Path, heaven.SandboxMkdirOptions{Parents: at(f.Parents)})
	},
	"fs_remove": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		return struct{}{}, box.FS().Remove(ctx, read[contract.FSRemoveFields](t, e.Fields).Path, "")
	},
	"fs_rename": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.FSRenameFields](t, e.Fields)
		return struct{}{}, box.FS().Rename(ctx, f.Path, f.To, "")
	},
	"fs_edit": func(ctx context.Context, t *testing.T, _ *heaven.Client, box heaven.Sandbox, e example) (any, error) {
		f := read[contract.FSEditFields](t, e.Fields)
		sum, err := box.FS().Edit(ctx, f.Path, heaven.SandboxEdit{OldText: f.OldText, NewText: f.NewText, ExpectedSHA256: f.ExpectedSHA256})
		return map[string]any{"sha256": sum}, err
	},
}

func all[T any](pages iter.Seq2[T, error]) (list []T, err error) {
	for item, err := range pages {
		if err != nil {
			return list, err
		}
		list = append(list, item)
	}
	return list, nil
}

// What one input request says depends on those before it, so
// TestInputFollowsTheContract has its examples.
var ownTest = []string{"input"}

// The operations that this SDK does not offer.
var notOffered = []string{"templates", "feedback"}

// differs is what the SDK says in another way than an example does.
func differs(e example) {
	body, query := e.Request.Body, e.Request.Query
	switch e.Operation {
	case "list":
		query["limit"] = "200" // It reads whole lists.
	case "status", "logs":
		delete(query, "wait_seconds") // One read does not wait. Wait and Stream do.
	case "create", "stop", "resume":
		delete(body, "wait_seconds") // The wait is a read of the run.
	case "snapshot":
		body["source_run"] = "run_example" // Only of the save that the caller knows.
	case "exec":
		delete(body, "job") // The idempotency key becomes the job's ID.
	case "fs_list", "fs_search":
		body["limit"] = 200 // It asks for whole pages.
	case "fs_mkdir":
		if body["parents"] == false {
			delete(body, "parents") // False is the default.
		}
	case "preview":
		if body["visibility"] == nil {
			body["visibility"] = "private"
		}
	}
	if body["nested"] == false {
		delete(body, "nested") // False is the default.
	}
}

// notShown are the fields of an answer that the SDK's types leave out.
var notShown = map[string][]string{"exec": {"started_at", "finished_at"}, "result": {"started_at", "finished_at"}, "logs": {"started_at", "finished_at"},
	"cancel_job": {"started_at", "finished_at"}, "project_info": {"projects"}, "withdraw": {"pending"}, "fs_stat": {"sandbox"}, "fs_exists": {"sandbox"},
	"fs_mkdir": {"sandbox"}, "fs_remove": {"sandbox"}, "fs_rename": {"sandbox"}, "fs_edit": {"sandbox"}}

// shown compares a result with the answer that it was made of: each field that
// the answer has must be there with its value. Null, "" and a missing field
// are the same.
func shown(t *testing.T, where string, got, want any) {
	t.Helper()
	switch want := want.(type) {
	case map[string]any:
		fields, ok := got.(map[string]any)
		if !ok {
			t.Errorf("%s: got %v, want %v", where, got, want)
			return
		}
		for name, value := range want {
			shown(t, where+"."+name, fields[name], value)
		}
	case []any:
		items, ok := got.([]any)
		if !ok || len(items) != len(want) {
			t.Errorf("%s: got %v, want %v", where, got, want)
			return
		}
		for i := range want {
			shown(t, where, items[i], want[i])
		}
	default:
		if got != want && !(want == nil && got == "") {
			t.Errorf("%s: got %v, want %v", where, got, want)
		}
	}
}

func TestPublicCallsFollowTheContract(t *testing.T) {
	operations, cases, _ := contractExamples(t)
	idempotency := map[string]string{}
	for _, o := range operations {
		name := o.Operation
		idempotency[name] = o.Idempotency
		tested := publicCalls[name] != nil || slices.Contains(ownTest, name)
		if tested == slices.Contains(notOffered, name) {
			t.Errorf("the contract has %s: either add its call to publicCalls, or name it in notOffered", name)
		}
		if tested && !slices.ContainsFunc(cases, func(e example) bool { return e.Operation == name }) {
			t.Errorf("the contract has no example of %s", name)
		}
	}
	for _, name := range slices.Concat(slices.Collect(maps.Keys(publicCalls)), ownTest, notOffered) {
		if idempotency[name] == "" {
			t.Errorf("the contract has no %s any more", name)
		}
	}
	for _, e := range cases {
		call := publicCalls[e.Operation]
		if call == nil {
			continue
		}
		t.Run(e.Operation+"/"+e.Name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				differs(e)
				id, run := e.IDs["sandbox"], "run_example"
				if e.Operation == "fork" {
					run, _ = e.Request.Body["source_run"].(string) // It always names the run that it knows.
				}
				var last []reply // The pages before this example.
				if cursor := e.Request.Query["cursor"]; cursor != "" {
					last = []reply{answer(200, fields{"sandbox": id, "sandboxes": []any{}, "jobs": []any{}, "next_cursor": cursor}, nil)}
				} else if cursor := e.Request.Body["cursor"]; cursor != nil {
					last = []reply{answer(200, fields{"sandbox": id, "entries": []any{}, "next": cursor}, nil)}
				}
				before := len(last)
				ready, sent := false, 0
				f := serve(t, func(r seen) reply {
					switch {
					case strings.HasSuffix(r.Path, "/jobs/"+e.IDs["job"]) && e.Operation == "cancel_job":
						return job("running", fields{"sandbox": id, "job": e.IDs["job"]})
					case !ready:
						return sandbox("stopped", fields{"sandbox": id, "run": run})
					case len(last) > 0:
						next := last[0]
						last = last[1:]
						return next
					}
					if sent++; sent > 1 { // Only lists go on.
						return answer(200, fields{"sandbox": id, "sandboxes": []any{}, "jobs": []any{}, "next_cursor": nil, "entries": []any{}}, nil)
					}
					if e.Answer == nil {
						return reply{e.Status, string(e.AnswerBytes)}
					}
					return reply{e.Status, string(e.Answer)}
				})
				var box heaven.Sandbox
				if e.Operation == "cancel" {
					box, _ = f.GetRun(context.Background(), e.IDs["run"])
				} else if id != "" {
					box, _ = f.GetSandbox(context.Background(), id)
				}
				ready, f.seen = true, nil
				result, err := call(context.Background(), t, f.Client, box, e)
				if e.Operation == "exec" && e.Fields["stdin"] != nil && e.Fields["stdin_open"] == true {
					// The SDK takes one or the other.
					if err == nil || len(f.seen) != 0 {
						t.Fatal(err, lines(f.seen))
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}

				if e.Operation == "cancel_job" {
					before = 1 // It reads the command first.
				}
				got := f.seen[before]
				query := url.Values{}
				for name, value := range e.Request.Query {
					query.Set(name, value)
				}
				same(t, []string{got.Method, got.Path, got.Query}, []string{e.Request.Method, e.Request.Path, query.Encode()})
				if (idempotency[e.Operation] == "read") != (got.Key == "") {
					t.Errorf("%s with key %q", idempotency[e.Operation], got.Key)
				}
				switch {
				case e.Request.Body != nil:
					want, _ := json.Marshal(e.Request.Body)
					sameJSON(t, got.Body, string(want))
					same(t, got.Type, "application/json")
				case e.Request.Content != nil:
					same(t, []string{got.Body, got.Type}, []string{string(e.Request.Content), "application/octet-stream"})
				default:
					same(t, []string{got.Body, got.Type}, []string{"", ""})
				}

				if e.Answer == nil {
					same(t, result, any(e.AnswerBytes))
					return
				}
				var shows, want any
				raw, _ := json.Marshal(result)
				json.Unmarshal(raw, &shows)
				json.Unmarshal(e.Answer, &want)
				answered := want.(map[string]any)
				for _, name := range notShown[e.Operation] {
					delete(answered, name)
				}
				if answered["encoding"] == "base64" {
					for _, name := range []string{"stdout", "stderr"} {
						text, _ := base64.StdEncoding.DecodeString(answered[name].(string))
						same(t, reflect.ValueOf(result).FieldByName(strings.ToUpper(name[:1])+name[1:]).String(), string(text))
						delete(answered, name)
					}
				}
				for _, list := range []string{"sandboxes", "snapshots", "previews", "entries", "jobs"} {
					if items, ok := answered[list]; ok {
						want = items
						if shows == nil {
							shows = []any{}
						}
					}
				}
				shown(t, e.Operation, shows, want)
			})
		})
	}
}

// The SDK's writer sends all data before the end, and always says where a part
// begins, what is in it and that it is not the end.
func TestInputFollowsTheContract(t *testing.T) {
	ctx := context.Background()
	_, cases, _ := contractExamples(t)
	for _, e := range cases {
		if e.Operation != "input" {
			continue
		}
		t.Run(e.Name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				q := read[contract.InputFields](t, e.Fields)
				var a contract.InputResult
				if err := json.Unmarshal(e.Answer, &a); err != nil {
					t.Fatal(err)
				}
				var parts []seen
				at0 := 0 // The part that the example is about.
				if at(q.Offset) > 0 {
					at0 = 1
				}
				says := func(offset int64, closed bool) reply {
					return answer(200, fields{"sandbox": a.Sandbox, "job": a.Job, "offset": offset, "closed": closed}, nil)
				}
				f := serve(t, func(r seen) reply {
					switch r.Path {
					case "/v2/sandboxes/" + a.Sandbox:
						return sandbox("running", fields{"sandbox": a.Sandbox})
					case "/v2/sandboxes/" + a.Sandbox + "/exec":
						return job("running", fields{"sandbox": a.Sandbox, "job": a.Job})
					}
					parts = append(parts, r)
					var p part
					json.Unmarshal([]byte(r.Body), &p)
					switch i := len(parts) - 1; {
					case i < at0:
						return says(*q.Offset, false)
					case i == at0:
						return reply{e.Status, string(e.Answer)}
					}
					return says(p.Offset+int64(len(p.Data)), p.End)
				})
				box, _ := f.GetSandbox(ctx, a.Sandbox)
				started, err := box.Exec(ctx, "cat", heaven.SandboxExecOptions{Detached: true, StdinOpen: true})
				if err != nil {
					t.Fatal(err)
				}
				if at0 == 1 {
					if _, err := started.WriteStdinAt(ctx, nil, *q.Offset); err != nil {
						t.Fatal(err)
					}
				}
				want := e.Request.Body
				if want["data"] == nil {
					want["data"] = ""
				}
				if want["end"] == nil || len(q.Data) > 0 {
					want["end"] = false
				}
				wantBody, _ := json.Marshal(want)
				state := heaven.SandboxStdin{Offset: a.Offset, Closed: a.Closed}
				n := 0
				if len(q.Data) > 0 {
					n, err = started.WriteStdin(ctx, q.Data)
				}
				switch {
				case len(q.Data) > 0 && a.Closed:
					if n != 0 || apiError(t, err).Code != "stdin_closed" {
						t.Fatal(n, err)
					}
				case err != nil || n != len(q.Data):
					t.Fatal(n, err)
				case at(q.End):
					err = started.CloseStdin(ctx)
					state = heaven.SandboxStdin{Offset: *q.Offset + int64(n), Closed: true}
				}
				if err == nil || a.Closed {
					if got, err := started.StdinStatus(ctx); err != nil || got != state {
						t.Fatal(got, err, state)
					}
				}
				got := parts[at0]
				same(t, []string{got.Method, got.Path, got.Query, got.Key, got.Type}, []string{e.Request.Method, e.Request.Path, "", "", "application/json"})
				sameJSON(t, got.Body, string(wantBody))
				if rest := *q.Offset + int64(len(q.Data)) - a.Offset; len(q.Data) > 0 && rest > 0 && !a.Closed {
					var next part
					json.Unmarshal([]byte(parts[at0+1].Body), &next)
					same(t, next, part{Offset: a.Offset, Data: q.Data[int64(len(q.Data))-rest:]})
				}
			})
		})
	}
}

// Nothing is sent that is longer than the contract allows.
func TestLimitsFollowTheContract(t *testing.T) {
	limits := map[string]map[string]int{}
	operations, _, _ := contractExamples(t)
	for _, o := range operations {
		limits[o.Operation] = o.MaxBytes
	}
	ctx, most := context.Background(), limits["input"]["data"]
	c := &reader{}
	_, started := c.start(t, heaven.SandboxExecOptions{})
	if n, err := started.WriteStdin(ctx, random(most+1)); n != most+1 || err != nil {
		t.Fatal(n, err)
	}
	same(t, []int{len(c.parts), len(c.parts[0].Data), len(c.parts[1].Data)}, []int{2, most, 1})

	most = limits["transfer"]["data"]
	f := script(t, sandbox("running", nil), reply{200, `{"run":"r","size":0,"offset":0}`})
	box, step := running(t, f), heaven.SandboxTransfer{ID: "t", Path: "a", Direction: "upload", Step: "chunk"}
	_, fits := box.Transfer(ctx, step, "r", make([]byte, most))
	_, over := box.Transfer(ctx, step, "r", make([]byte, most+1))
	if fits != nil || over == nil || len(f.seen) != 2 {
		t.Fatal(fits, over, len(f.seen))
	}
}

// Every refusal reaches the caller with all that it says, also with a code or
// a field from a newer Heaven, and only those that ask for it are sent again.
func TestRefusalsFollowTheContract(t *testing.T) {
	_, _, refusals := contractExamples(t)
	for _, raw := range refusals {
		var r struct {
			Name   string
			Status int
			Again  bool
			Answer struct{ Error map[string]any }
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			t.Fatal(err)
		}
		t.Run(r.Name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				said := maps.Clone(r.Answer.Error)
				said["from_a_newer_heaven"] = map[string]any{"a": 1.0}
				f := serve(t, func(seen) reply { return answer(r.Status, fields{"error": said}, nil) })
				_, err := f.CreateSandbox(context.Background(), heaven.SandboxOptions{IdempotencyKey: "k"})
				e := apiError(t, err)
				same(t, []any{e.Status, e.IdempotencyKey, len(f.seen)}, []any{r.Status, "k", map[bool]int{true: 6, false: 1}[r.Again]})
				var shows map[string]any
				text, _ := json.Marshal(e)
				json.Unmarshal(text, &shows)
				unknown, _ := r.Answer.Error["outcome_unknown"].(bool)
				same(t, e.OutcomeUnknown(), unknown || r.Status >= 500)
				delete(r.Answer.Error, "outcome_unknown") // A method says so.
				delete(r.Answer.Error, "idempotency_key") // The SDK knows its own.
				shown(t, "error", shows, r.Answer.Error)
				var kept map[string]any
				json.Unmarshal(e.Raw(), &kept)
				same(t, kept, said)
			})
		})
	}
}

// Zero, false and empty are sent where they mean something, and left out where
// they are only what Go gives an option that nobody set.
func TestEmptyAndMissingAreNotTheSame(t *testing.T) {
	ctx, zero := context.Background(), 0
	run := func(call func(heaven.Sandbox) error) seen {
		t.Helper()
		f := serve(t, func(r seen) reply {
			switch {
			case strings.HasSuffix(r.Path, "/files"):
				return reply{200, `{"bytes":0}`}
			case strings.HasSuffix(r.Path, "/transfer"):
				return reply{200, `{"run":"r","size":0,"offset":0}`}
			case strings.HasSuffix(r.Path, "/exec"):
				return job("finished", nil)
			}
			return sandbox("running", nil)
		})
		box := running(t, f)
		f.seen = nil
		if err := call(box); err != nil {
			t.Fatal(err)
		}
		return f.seen[0]
	}
	exec := func(opts heaven.SandboxExecOptions) func(heaven.Sandbox) error {
		opts.Detached = true
		return func(s heaven.Sandbox) error { _, err := s.Exec(ctx, "cat", opts); return err }
	}
	update := func(timers heaven.SandboxTimers) func(heaven.Sandbox) error {
		return func(s heaven.Sandbox) error { _, err := s.Update(ctx, timers); return err }
	}
	fork := func(opts heaven.SandboxForkOptions) func(heaven.Sandbox) error {
		return func(s heaven.Sandbox) error { _, err := s.Fork(ctx, opts); return err }
	}
	for _, c := range []struct {
		body string
		call func(heaven.Sandbox) error
	}{
		{`{"command":"cat"}`, exec(heaven.SandboxExecOptions{Env: map[string]string{}})},
		{`{"command":"cat","stdin":""}`, exec(heaven.SandboxExecOptions{Stdin: []byte{}})},
		{`{"command":"cat","env":{"EMPTY":""},"stdin":"é"}`, exec(heaven.SandboxExecOptions{Env: map[string]string{"EMPTY": ""}, Stdin: []byte("é")})},
		{`{"command":"cat","cwd":"/","env":{"A":"1"},"stdin_open":true,"stdin_timeout_seconds":5}`,
			exec(heaven.SandboxExecOptions{Cwd: "/", Env: map[string]string{"A": "1"}, StdinOpen: true, StdinTimeoutSeconds: 5})},
		{`{"command":"cat","execution_timeout_seconds":86400}`, exec(heaven.SandboxExecOptions{ExecutionTimeoutSeconds: 86400})},
		{`{}`, update(heaven.SandboxTimers{})},
		{`{"idle_timeout_seconds":0}`, update(heaven.SandboxTimers{IdleTimeoutSeconds: &zero})},
		{`{"stop_after_seconds":0}`, update(heaven.SandboxTimers{StopAfterSeconds: &zero})},
		{`{"source_run":"r"}`, fork(heaven.SandboxForkOptions{})},
		{`{"source_run":"r","labels":{},"idle_timeout_seconds":0}`, fork(heaven.SandboxForkOptions{Labels: map[string]string{}, IdleTimeoutSeconds: &zero})},
		{`{"source_run":"r","labels":{"a":""},"copy_labels":true}`, fork(heaven.SandboxForkOptions{Labels: map[string]string{"a": ""}, CopyLabels: true})},
		{`{"transfer":{"id":"t","path":"","direction":"upload","step":"chunk"}}`, func(s heaven.Sandbox) error {
			_, err := s.Transfer(ctx, heaven.SandboxTransfer{ID: "t", Direction: "upload", Step: "chunk"}, "", []byte{})
			return err
		}},
	} {
		sameJSON(t, run(c.call).Body, c.body)
	}
	empty := run(func(s heaven.Sandbox) error { _, err := s.WriteFile(ctx, "/work/empty", nil, "k"); return err })
	same(t, []string{empty.line(), empty.Type, empty.Body, empty.Key}, []string{"POST /v2/sandboxes/s/files?path=%2Fwork%2Fempty", "application/octet-stream", "", "k"})

	f := serve(t, func(seen) reply { return sandbox("running", nil) })
	if _, err := f.CreateSandbox(ctx, heaven.SandboxOptions{Labels: map[string]string{}, IdleTimeoutSeconds: &zero}); err != nil {
		t.Fatal(err)
	}
	sameJSON(t, f.seen[0].Body, `{"idle_timeout_seconds":0}`)
}

// Resume cannot discard the memory. The option is refused and never dropped.
func TestResumeRefusesDiscardMemory(t *testing.T) {
	f := script(t, sandbox("paused", nil))
	_, err := running(t, f).Resume(context.Background(), heaven.SandboxStartOptions{DiscardMemory: true})
	if e := apiError(t, err); e.Code != "invalid_request" || e.Field != "discard_memory" || len(f.seen) != 1 {
		t.Fatal(e, lines(f.seen))
	}
}

// A Heaven from before a field leaves it out. The first answers of the v2 API
// had no times of a command, and none of a restart inside the sandbox. Only
// the calls for files and open input, which came later, insist on every field.
func TestAnswersFromAnOlderHeaven(t *testing.T) {
	const box = `{"sandbox":"s","name":"web","state":"running","reason":null,"run":"r","size":"small","nested":false,"template":null,"template_digest":null,
		"labels":{"team":"web"},"protected":false,"created_at":"2026-12-21T20:15:38Z","queued_at":null,"queue_expires_at":null,"started_at":"2026-12-21T20:15:39Z",
		"stopped_at":null,"stop_at":null,"idle_timeout_seconds":null,"idle_pause_at":null,"cost":null}`
	const ended = `{"sandbox":"s","job":"j","state":"finished","reason":null,"exit_code":0,"stdout":"Linux\n","stderr":"","encoding":"utf-8","truncated":false,"stdout_bytes":6,"stderr_bytes":0,"next":"6"}`
	f := script(t, reply{200, box}, reply{200, `{"sandboxes":[` + box + `,{"sandbox":"a","state":"paused"}]}`}, reply{200, ended}, reply{200, ended}, reply{200, ended},
		reply{200, `{"sandbox":"s","job":"j","state":"finished","exit_code":3,"stdout":"x"}`}, reply{202, `{"sandbox":"s","state":"stopping"}`})
	ctx := context.Background()
	got, err := f.GetSandbox(ctx, "s")
	if err != nil || got.ID != "s" || got.Run != "r" || got.Labels["team"] != "web" || got.RestartedAt != nil || got.IdleTimeoutSeconds != nil || got.Cost != nil {
		t.Fatal(got, err)
	}
	// Without a cursor there are no more pages.
	if boxes, err := f.ListSandboxes(ctx, heaven.SandboxListOptions{}); err != nil || len(boxes) != 2 || boxes[0].Name != "web" || boxes[1].ID != "a" || len(f.seen) != 2 {
		t.Fatal(boxes, err, lines(f.seen))
	}
	for name, read := range map[string]func() (heaven.SandboxJob, error){
		"exec":   func() (heaven.SandboxJob, error) { return got.Exec(ctx, "uname", heaven.SandboxExecOptions{}) },
		"result": func() (heaven.SandboxJob, error) { return got.Result(ctx, "j") },
		"job": func() (heaven.SandboxJob, error) {
			return f.GetJob(ctx, heaven.SandboxJobReference{Sandbox: "s", Job: "j"})
		},
	} {
		if job, err := read(); err != nil || job.ID != "j" || job.ExitCode == nil || *job.ExitCode != 0 || job.Stdout != "Linux\n" || job.Next != "6" {
			t.Fatal(name, job, err)
		}
	}
	if job, err := got.Result(ctx, "j"); err != nil || *job.ExitCode != 3 || job.Stdout != "x" || job.Truncated {
		t.Fatal(job, err)
	}
	if box, err := got.Stop(ctx, heaven.SandboxChange{Detached: true}); err != nil || box.State != "stopping" || box.Run != "" {
		t.Fatal(box, err)
	}
}

// An answer can have states, reasons and fields that this SDK does not know,
// and a file can look like an answer.
func TestAnswersFromANewerHeaven(t *testing.T) {
	const restarted = "2026-12-22T10:00:00.5Z"
	f := script(t, sandbox("hibernating", fields{"reason": fields{"code": "new", "message": "New.", "more": 1}, "restarted_at": restarted, "size": "huge", "new": []int{1}}),
		answer(200, fields{"sandboxes": []any{fields{"sandbox": "a", "restarted_at": restarted, "new": fields{}}}, "next_cursor": nil, "new": 1}, nil),
		job("dreaming", fields{"reason": fields{"code": "new", "message": "New."}, "encoding": "utf-9", "stdout": "text", "new": true}),
		reply{200, `{"error":{"code":"x","message":"y"}}`}, reply{200, `{"sandbox":5}`}, reply{200, `{"job":"j","encoding":"base64","stdout":"%"}`})
	ctx := context.Background()
	box, err := f.GetSandbox(ctx, "s")
	if err != nil || box.State != "hibernating" || box.Size != "huge" || box.Reason.Code != "new" || box.RestartedAt == nil || box.RestartedAt.Nanosecond() != 5e8 {
		t.Fatal(box, err)
	}
	if boxes, err := f.ListSandboxes(ctx, heaven.SandboxListOptions{}); err != nil || len(boxes) != 1 || boxes[0].ID != "a" || boxes[0].RestartedAt == nil {
		t.Fatal(boxes, err)
	}
	if job, err := box.Result(ctx, "j"); err != nil || job.State != "dreaming" || job.Reason.Code != "new" || job.Stdout != "text" || job.Encoding != "utf-9" {
		t.Fatal(job, err)
	}
	if data, err := box.ReadFile(ctx, "/work/a.json"); err != nil || string(data) != `{"error":{"code":"x","message":"y"}}` {
		t.Fatal(string(data), err)
	}
	// What cannot be read is no answer, not an empty one.
	_, malformed := f.GetSandbox(ctx, "s")
	_, undecoded := box.Result(ctx, "j")
	for _, err := range []error{malformed, undecoded} {
		same(t, apiError(t, err).Code, "no_answer")
	}
}
