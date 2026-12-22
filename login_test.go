package heaven

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type loginTransport func(*http.Request) (*http.Response, error)

func (f loginTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestProjectLogin(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("LocalAppData", dir)
	t.Setenv("HEAVEN_DOMAIN", "")
	t.Setenv("HEAVEN_PROJECT_ID", "")
	t.Setenv("HEAVEN_API_KEY", "")
	if err := os.Unsetenv("HEAVEN_API_KEY"); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "heaven")
	if err := os.MkdirAll(filepath.Join(root, "sign-in"), 0700); err != nil {
		t.Fatal(err)
	}
	write := func(file, s string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, file), []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	const path = "sign-in/runtime.example.json"
	write("hvn-host", "runtime.example\n")
	write(path, `{"id":"current","token":"hcli_fixture","expires_at":"2099-01-01T00:00:00Z"}`)
	write(path+".project", `{"session":"current","project":"11111111-2222-4333-8444-555555555555"}`)
	cfg := Config{Transport: loginTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != "https://runtime.example/v2/sandboxes?limit=200&project=11111111-2222-4333-8444-555555555555" || r.Header.Get("Authorization") != "Bearer hcli_fixture" {
			t.Fatal("wrong origin, project or credential")
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"sandboxes":[]}`))}, nil
	})}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HEAVEN_PROJECT_ID", "wrong")
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "HEAVEN_PROJECT_ID") {
		t.Fatalf("project mismatch: %v", err)
	}
	t.Setenv("HEAVEN_PROJECT_ID", "")
	write(path+".project", `{"session":"previous","project":"11111111-2222-4333-8444-555555555555"}`)
	if _, err := c.ListSandboxes(context.Background(), SandboxListOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "project use") {
		t.Fatalf("stale selection: %v", err)
	}
	write(path, `{"id":"current","token":"hcli_fixture","expires_at":"2001-01-01T00:00:00Z"}`)
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "auth login") {
		t.Fatalf("expired login: %v", err)
	}
	t.Setenv("HEAVEN_DOMAIN", "other.example")
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "HEAVEN_DOMAIN") {
		t.Fatalf("domain mismatch: %v", err)
	}
	t.Setenv("HEAVEN_API_KEY", "explicit")
	if c, err := New(cfg); err != nil || c.login != nil || c.key != "explicit" || c.base.Host != "other.example" {
		t.Fatal("ignored key")
	}
}
