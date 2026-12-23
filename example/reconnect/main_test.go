package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

	heaven "github.com/heavendotdev/sdk-go"
)

// stand answers as Heaven does: a key makes one sandbox or command, however
// often it is sent.
type stand struct {
	t         *testing.T
	sandboxes map[string]string // by key
	states    map[string]string // by sandbox
	jobs      map[string]bool   // by key, which is the job's ID
	exit      any               // the command's exit code
	requests  int
	dies      int // The answer to this request and to all after it is lost.
}

func (s *stand) RoundTrip(r *http.Request) (*http.Response, error) {
	var body map[string]any
	if r.Body != nil {
		json.NewDecoder(r.Body).Decode(&body)
	}
	if s.requests++; s.dies > 0 && s.requests > s.dies {
		return nil, errors.New("connection refused")
	}
	// The file is whole at any time, and has the key before that is used.
	var p progress
	data, _ := os.ReadFile(saved)
	if json.Unmarshal(data, &p) != nil || p.Key == "" {
		s.t.Errorf("%s %s with the file %q", r.Method, r.URL.Path, data)
	}
	key, parts := r.Header.Get("Idempotency-Key"), strings.Split(strings.TrimPrefix(r.URL.Path, "/v2/sandboxes"), "/")
	id, status := "", 200
	var answer map[string]any
	if len(parts) > 1 {
		if id = parts[1]; s.states[id] == "" || id == "sb_other" {
			s.t.Errorf("%s of a sandbox that is not its own", r.URL.Path)
		}
	}
	switch route := r.Method + " " + strings.Join(parts[min(2, len(parts)):], "/"); {
	case route == "POST " && id == "":
		if body["stop_after_seconds"] != 600.0 {
			s.t.Error("a sandbox without an end")
		}
		if id = s.sandboxes[key]; id == "" {
			id = fmt.Sprint("sb_", len(s.sandboxes))
			s.sandboxes[key], s.states[id] = id, "running"
		}
	case route == "GET ":
	case route == "DELETE ":
		s.states[id] = "deleted"
	case s.states[id] == "deleted":
		status, answer = 409, map[string]any{"error": map[string]any{"code": "wrong_state", "message": "It was deleted."}}
	case route == "POST exec":
		s.jobs[key] = true
		answer = map[string]any{"job": key, "state": "running"}
	case strings.HasSuffix(route, "/logs"):
		n := len(r.URL.Query().Get("after"))
		answer = map[string]any{"job": parts[3], "state": "running", "next": strings.Repeat("1", min(n+1, 3)), "stdout": "x", "stdout_bytes": 3}
		if n == 3 {
			answer["stdout"] = ""
		}
		if n >= 2 {
			answer["state"], answer["exit_code"] = "finished", s.exit
		}
	default:
		answer = map[string]any{"job": parts[3], "state": "finished", "exit_code": s.exit}
	}
	if answer == nil {
		answer = map[string]any{"sandbox": id, "state": s.states[id], "run": "r"}
	} else {
		answer["sandbox"] = id
	}
	if s.requests == s.dies {
		return nil, errors.New("connection reset")
	}
	w := httptest.NewRecorder()
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(answer)
	return w.Result(), nil
}

func open(t *testing.T) (*stand, *heaven.Client) {
	t.Chdir(t.TempDir())
	s := &stand{t: t, sandboxes: map[string]string{}, states: map[string]string{"sb_other": "running"}, jobs: map[string]bool{}, exit: 0}
	client, err := heaven.New(heaven.Config{APIKey: "test-only", BaseURL: "http://localhost", Transport: s, MaxRetries: -1})
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout, _ = os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	t.Cleanup(func() { os.Stdout.Close(); os.Stdout = stdout })
	return s, client
}

func files(t *testing.T) []string {
	t.Helper()
	names, err := filepath.Glob("*")
	if err != nil {
		t.Fatal(err)
	}
	return names
}

// Wherever a run breaks off, the next start goes on with its sandbox and its
// command, and the start after that begins anew.
func TestRunGoesOnWhereverItBrokeOff(t *testing.T) {
	whole := 0
	for dies := 0; dies <= whole; dies++ {
		t.Run(fmt.Sprint("request ", dies), func(t *testing.T) {
			s, client := open(t)
			synctest.Test(t, func(t *testing.T) {
				if s.dies = dies; dies > 0 {
					if err := run(t.Context(), client); err == nil {
						t.Fatal("it did not break off")
					}
					if names := files(t); len(names) != 1 || names[0] != saved {
						t.Fatal(names)
					}
				}
				s.dies = 0
				for runs := 1; runs <= 2; runs++ {
					if err := run(t.Context(), client); err != nil {
						t.Fatal(err)
					}
					if len(s.sandboxes) != runs || len(s.jobs) != runs || len(files(t)) != 0 {
						t.Fatal(s.sandboxes, s.jobs, files(t))
					}
					if dies == 0 && runs == 1 {
						whole = s.requests
					}
				}
				for id, state := range s.states {
					if (state == "deleted") == (id == "sb_other") {
						t.Error(id, state)
					}
				}
			})
		})
	}
	if whole < 8 {
		t.Fatal("a run has only", whole, "requests")
	}
}

func TestRunWithoutAnExitCode(t *testing.T) {
	s, client := open(t)
	s.exit = nil
	synctest.Test(t, func(t *testing.T) {
		if err := run(t.Context(), client); err != nil || len(files(t)) != 0 {
			t.Fatal(err, files(t))
		}
	})
}

func TestRunLeavesAnotherFileAlone(t *testing.T) {
	for _, data := range []string{`{"sandbox":"sb_other","job":"count"}`, `{"key":"k","sand`, ``} {
		s, client := open(t)
		if err := os.WriteFile(saved, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		err := run(context.Background(), client)
		kept, _ := os.ReadFile(saved)
		if err == nil || s.requests != 0 || string(kept) != data {
			t.Error(data, err, s.requests, string(kept))
		}
	}
}
