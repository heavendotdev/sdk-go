package heaven

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Command calls a named JSON command using the lobby's catalog. Fields use
// the names in the API reference. A command taking a request ID gets one
// before it is sent; pass a saved ID to repeat that same change.
func (c *Client) Command(ctx context.Context, name string, fields map[string]any, requestID string) (Reply, error) {
	type entry struct {
		Name    string
		Aliases []string
		Route   struct{ Method, Path, View, Action string }
		Flags   []struct{ Name string }
	}
	result, err := typed[struct{ Commands []entry }](ctx, c, call{method: http.MethodGet, path: "/v1/command/", query: url.Values{"command": {name}}})
	if err != nil {
		return Reply{}, err
	}
	var e *entry
	for i := range result.Commands {
		item := &result.Commands[i]
		if item.Name == name || slices.Contains(item.Aliases, name) {
			e = item
			break
		}
	}
	if e == nil {
		return Reply{}, fmt.Errorf("heaven: no catalog entry for %q", name)
	}
	route := e.Route
	if !strings.HasPrefix(route.Path, "/v1/") || path.Clean(route.Path) != strings.TrimSuffix(route.Path, "/") || strings.ContainsAny(route.Path, "\\?#%") {
		return Reply{}, fmt.Errorf("heaven: %q has no valid HTTPS command route", name)
	}
	if _, ok := fields["request_id"]; ok {
		return Reply{}, errors.New("heaven: give the request ID separately from the fields")
	}
	fields = maps.Clone(fields)
	if fields == nil {
		fields = map[string]any{}
	}
	if route.View != "" {
		fields["view"] = route.View
	}
	if route.Action != "" {
		fields["action"] = route.Action
	}
	s := call{method: route.Method, path: route.Path}
	keyed := slices.ContainsFunc(e.Flags, func(f struct{ Name string }) bool { return f.Name == "request-id" })
	if requestID != "" && !keyed {
		return Reply{}, fmt.Errorf("heaven: %q does not take a request ID", name)
	}
	switch route.Method {
	case http.MethodGet:
		s.query = url.Values{}
		for k, v := range fields {
			switch v := v.(type) {
			case string:
				s.query.Set(k, v)
			case int:
				s.query.Set(k, strconv.Itoa(v))
			case bool:
				s.query.Set(k, strconv.FormatBool(v))
			case []string:
				for _, item := range v {
					s.query.Add(k, item)
				}
			default:
				return Reply{}, fmt.Errorf("heaven: invalid query type %T for field %q", v, k)
			}
		}
	case http.MethodPost:
		s.body = fields
		if keyed {
			s, err = change(route.Path, fields, requestID)
			if err != nil {
				return Reply{}, err
			}
		}
	default:
		return Reply{}, fmt.Errorf("heaven: unsupported catalog method %q", route.Method)
	}
	// The server can hold a command carrying wait for up to ten minutes.
	// The caller's context always takes precedence over the transport budget.
	if wait, ok := fields["wait"]; ok && wait != false && wait != "false" {
		s.wait = 10 * time.Minute
	}
	return c.send(ctx, s)
}
