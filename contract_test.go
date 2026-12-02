package heaven_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// Each typed method sends to the route the lobby's command catalog gives its
// command (tests/api_routes.json in the infrastructure checkout), so a change
// to the API that moves one fails here until the SDK follows it. Skipped
// outside that checkout.
func TestRoutesAreTheCatalogs(t *testing.T) {
	raw, err := os.ReadFile("../../tests/api_routes.json")
	if errors.Is(err, os.ErrNotExist) {
		t.Skip("outside the heaven-infra repository")
	}
	if err != nil {
		t.Fatal(err)
	}
	var routes map[string]struct{ Method, Path string }
	if err := json.Unmarshal(raw, &routes); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var sent []string
	c := client(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		sent = append(sent, r.Method+" "+r.URL.Path)
		mu.Unlock()
		http.Error(w, `{"error":"stand-in"}`, http.StatusTeapot)
	})
	ctx := context.Background()
	// method, when set, is a documented second mode of the command's route:
	// a download reads the file with GET on exec's path (docs/API.md, files).
	calls := []struct {
		command, method string
		call            func()
	}{
		{"view", "", func() { c.ListComputers(ctx, heaven.ListOptions{}) }},
		{"view", "", func() { c.GetComputer(ctx, "my-site") }},
		{"create", "", func() { c.CreateComputer(ctx, heaven.CreateOptions{Name: "my-site", Pool: "web"}) }},
		{"delete", "", func() { c.DeleteComputers(ctx, []string{"my-site"}, "") }},
		{"operation view", "", func() { c.GetOperation(ctx, "op-1") }},
		{"operation view", "", func() { c.WaitOperation(ctx, "op-1", time.Second) }},
		{"exec", "", func() { c.Exec(ctx, "my-site", "true", nil) }},
		{"exec", "", func() { c.ExecStream(ctx, "my-site", "true", nil, io.Discard, io.Discard) }},
		{"exec", "", func() { c.Upload(ctx, "my-site", "/tmp/f", bytes.NewReader([]byte("x")), heaven.UploadOptions{}) }},
		{"exec", http.MethodGet, func() { c.Download(ctx, "my-site", "/tmp/f", io.Discard) }},
		{"command view", "", func() { c.Command(ctx, "pool view", nil, "") }},
	}
	for _, k := range calls {
		route, ok := routes[k.command]
		if !ok {
			t.Errorf("the catalog has no command %q", k.command)
			continue
		}
		mu.Lock()
		sent = nil
		mu.Unlock()
		k.call()
		mu.Lock()
		got := append([]string(nil), sent...)
		mu.Unlock()
		method := route.Method
		if k.method != "" {
			method = k.method
		}
		want := method + " " + route.Path
		if len(got) == 0 || got[0] != want {
			t.Errorf("%s: sent %v, the catalog's route is %s", k.command, got, want)
		}
	}
}
