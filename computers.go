package heaven

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// Computer is one entry in a list or a single Computer read by name.
type Computer struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Pool         string   `json:"pool"`
	State        string   `json:"state"`
	StateMessage string   `json:"state_message"`
	SSHDest      string   `json:"ssh_dest"`
	URL          string   `json:"url"`
	Tags         []string `json:"tags"`
}

type ComputerPage struct {
	Computers []Computer `json:"computers"`
	Total     int        `json:"total"`
	Next      string     `json:"next"`
}

type ListOptions struct {
	Pool, Tag, After string
	Limit            int
	States           []string
}

func (c *Client) ListComputers(ctx context.Context, opts ListOptions) (ComputerPage, error) {
	q := url.Values{}
	for k, v := range map[string]string{"pool": opts.Pool, "tag": opts.Tag, "after": opts.After} {
		if v != "" {
			q.Set(k, v)
		}
	}
	if opts.Limit != 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}
	for _, v := range opts.States {
		q.Add("states", v)
	}
	return typed[ComputerPage](ctx, c, call{method: http.MethodGet, path: "/v1/computer/", query: q})
}

func (c *Client) GetComputer(ctx context.Context, name string) (Computer, error) {
	if name == "" {
		return Computer{}, errors.New("heaven: a Computer name is required")
	}
	var result struct {
		Computer struct {
			Computer Computer `json:"computer"`
			State    string   `json:"state"`
			Message  string   `json:"state_message"`
			Pool     string   `json:"pool_name"`
			SSHDest  string   `json:"ssh_dest"`
			URL      string   `json:"url"`
		} `json:"computer"`
	}
	s := call{method: http.MethodGet, path: "/v1/computer/", query: url.Values{"computer": {name}}}
	reply, err := c.send(ctx, s)
	if err != nil {
		return Computer{}, err
	}
	if err := json.Unmarshal(reply.Data, &result); err != nil {
		return Computer{}, unreadable(s, nil, err)
	}
	v := result.Computer
	computer := v.Computer
	computer.State, computer.StateMessage, computer.Pool, computer.SSHDest, computer.URL = v.State, v.Message, v.Pool, v.SSHDest, v.URL
	return computer, nil
}

type Operation struct {
	ID         string      `json:"id"`
	ComputerID string      `json:"computer_id"`
	Kind       string      `json:"kind"`
	State      string      `json:"state"`
	Message    string      `json:"message"`
	ErrorCode  string      `json:"error_code"`
	Operations []Operation `json:"operations,omitempty"` // members of an operation group
}

type Accepted struct {
	RequestID string    `json:"request_id"`
	Name      string    `json:"name"`
	SSHDest   string    `json:"ssh_dest"`
	URL       string    `json:"url"`
	Operation Operation `json:"operation"`
}

type CreateOptions struct {
	Name      string   `json:"name,omitempty"`
	Pool      string   `json:"pool,omitempty"`
	Image     string   `json:"image,omitempty"`
	Tags      []string `json:"tags,omitempty"`
	RequestID string   `json:"-"`
}

// CreateComputer accepts a create for one Computer. Its operation identifies
// the work even if the caller disconnects. With no name Heaven selects one.
func (c *Client) CreateComputer(ctx context.Context, opts CreateOptions) (Accepted, error) {
	s, err := change("/v1/computer/create", opts, opts.RequestID)
	if err != nil {
		return Accepted{}, err
	}
	return typed[Accepted](ctx, c, s)
}

type Removal struct {
	Computer  Computer   `json:"computer"`
	Operation *Operation `json:"operation,omitempty"`
	Error     *APIError  `json:"error,omitempty"`
}
type Deletion struct {
	RequestID string    `json:"request_id"`
	Results   []Removal `json:"results"`
}

// DeleteComputers deletes the named Computers and their disks. A successful
// request can include per-Computer refusals in Results.
func (c *Client) DeleteComputers(ctx context.Context, names []string, requestID string) (Deletion, error) {
	if len(names) == 0 {
		return Deletion{}, errors.New("heaven: supply at least one Computer to delete")
	}
	s, err := change("/v1/computer/delete", map[string][]string{"computers": names}, requestID)
	if err != nil {
		return Deletion{}, err
	}
	return typed[Deletion](ctx, c, s)
}

// GetOperation returns an operation or operation group's current state.
func (c *Client) GetOperation(ctx context.Context, id string) (Operation, error) {
	return c.operation(ctx, id, 0)
}

// WaitOperation asks Heaven to hold the read for up to timeout (1s to 10m).
// It returns the latest state: "accepted" means work continues. Canceling ctx
// cancels the wait even while the server is holding the read.
func (c *Client) WaitOperation(ctx context.Context, id string, timeout time.Duration) (Operation, error) {
	if timeout < time.Second || timeout > 10*time.Minute {
		return Operation{}, errors.New("heaven: wait must be between 1s and 10m")
	}
	op, err := c.operation(ctx, id, timeout)
	var api *APIError
	if errors.As(err, &api) && api.cause == nil && api.Status == http.StatusServiceUnavailable && api.Kind == "unknown" && (api.OperationID == "" || api.OperationID == id) {
		// The lobby ended the wait while work was in progress. Read once
		// without waiting to learn its state, including a group without an error ID.
		return c.GetOperation(ctx, id)
	}
	return op, err
}

func (c *Client) operation(ctx context.Context, id string, wait time.Duration) (Operation, error) {
	if id == "" {
		return Operation{}, errors.New("heaven: an operation ID is required")
	}
	q := url.Values{"operation": {id}}
	if wait > 0 {
		q.Set("wait", "true")
		q.Set("timeout", wait.String())
	}
	reply, err := typed[struct {
		Operation Operation `json:"operation"`
	}](ctx, c, call{method: http.MethodGet, path: "/v1/operation/", query: q, wait: wait})
	return reply.Operation, err
}

type ExecResult struct {
	Output   []byte `json:"output"` // combined output, decoded from base64
	ExitCode int    `json:"exit_code"`
}

// Exec runs command once. A nonzero guest exit code is a result, not a
// transport error. A lost answer is unknown. Output is limited to 1 MiB and
// the command to 30 seconds by Heaven.
func (c *Client) Exec(ctx context.Context, computer, command string, stdin []byte) (ExecResult, error) {
	if computer == "" || command == "" {
		return ExecResult{}, errors.New("heaven: supply a Computer and command")
	}
	if len(stdin) > 1<<20 {
		return ExecResult{}, errors.New("heaven: bounded exec accepts up to 1 MiB of stdin")
	}
	input := struct {
		Computer string `json:"computer"`
		Command  string `json:"command"`
		Stdin    []byte `json:"stdin,omitempty"`
	}{computer, command, stdin}
	s := call{method: http.MethodPost, path: "/v1/computer/exec", body: input}
	result, err := typed[struct {
		Output   json.RawMessage `json:"output"`
		ExitCode *int            `json:"exit_code"`
	}](ctx, c, s)
	if err != nil {
		return ExecResult{}, err
	}
	if result.ExitCode == nil || result.Output == nil {
		return ExecResult{}, unreadable(s, nil, errors.New("missing exec result"))
	}
	var output []byte
	if err := json.Unmarshal(result.Output, &output); err != nil {
		return ExecResult{}, unreadable(s, nil, err)
	}
	return ExecResult{Output: output, ExitCode: *result.ExitCode}, nil
}
