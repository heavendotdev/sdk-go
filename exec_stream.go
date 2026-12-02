package heaven

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"time"
)

// StreamTimeout bounds ExecStream from sending to the exit status. The lobby
// stops a streamed command after an hour; the minute more lets its last line
// arrive. A context with an earlier deadline ends it sooner.
const StreamTimeout = 61 * time.Minute

// maxStreamLine is the longest line read; the lobby's are at most about 44 KiB.
const maxStreamLine = 16 << 20

// StreamError ends a streamed command that began but whose exit status never
// arrived. Whether it finished is unknown, and it is never run again: check
// the Computer before running it again.
type StreamError struct {
	// Message says what happened: the lobby's own words when Lobby is true.
	Message string
	// Lobby is true when the lobby ended the stream with its error line.
	// Otherwise the stream was cut, unreadable, past StreamTimeout,
	// canceled, or a writer failed (Unwrap says which).
	Lobby bool
	// ReferenceID is the Heaven-Request-Id header, for support.
	ReferenceID string
	cause       error
}

func (e *StreamError) Error() string {
	return "heaven: stream ended without an exit status: " + e.Message
}
func (e *StreamError) Unwrap() error { return e.cause }

// ExecStream runs command once in a Computer and writes its standard output
// and standard error to stdout and stderr (nil discards) as they arrive, then
// returns its exit status. A nonzero exit is a result, not an error. stdin, if
// not nil, is read and sent as the command's input as the command runs.
//
// A refusal before the command starts is an *APIError, as for Exec, and so is
// an answer lost before the stream began (Kind "unknown"). Once the stream has
// begun, an end without an exit status is a *StreamError. Canceling ctx, or a
// writer's error, ends the request, which stops the command. Nothing is sent
// again and no output is given twice.
func (c *Client) ExecStream(ctx context.Context, computer, command string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	if computer == "" || command == "" {
		return -1, errors.New("heaven: supply a Computer and command")
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	if stdin == nil {
		stdin = http.NoBody
	}
	ctx, cancel := context.WithTimeout(ctx, StreamTimeout)
	defer cancel()
	target := c.base
	target.Path = "/v1/computer/exec"
	target.RawQuery = url.Values{"computer": {computer}, "command": {command}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), stdin)
	if err != nil {
		return -1, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	req.Header.Set("Accept", "application/x-ndjson")
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("User-Agent", "heaven-go/0.1")
	s := call{method: http.MethodPost, path: target.Path}
	resp, err := c.http.Do(req)
	if err != nil {
		return -1, unreadable(s, nil, err)
	}
	media, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK || media != "application/x-ndjson" {
		// The lobby's refusal before the command started, or not its answer.
		_, err = readReply(resp, s)
		var api *APIError
		if !errors.As(err, &api) {
			api = unreadable(s, resp, err)
		}
		return -1, api
	}
	defer resp.Body.Close()
	ref := resp.Header.Get("Heaven-Request-Id")
	lost := func(message string, cause error) *StreamError {
		switch {
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
			message = "no exit status within the stream's time"
			cause = ctx.Err()
		case ctx.Err() != nil:
			message = "the stream was canceled"
			cause = ctx.Err()
		}
		return &StreamError{Message: message + "; whether the command finished is unknown", ReferenceID: ref, cause: cause}
	}
	lines := bufio.NewScanner(resp.Body)
	lines.Buffer(make([]byte, 64<<10), maxStreamLine)
	for lines.Scan() {
		if len(lines.Bytes()) == 0 {
			continue
		}
		var line struct {
			Stdout   *[]byte `json:"stdout"`
			Stderr   *[]byte `json:"stderr"`
			ExitCode *int    `json:"exit_code"`
			Error    *string `json:"error"`
		}
		if err := json.Unmarshal(lines.Bytes(), &line); err != nil {
			return -1, lost("a line of the stream could not be read", err)
		}
		for _, out := range []struct {
			data *[]byte
			w    io.Writer
		}{{line.Stdout, stdout}, {line.Stderr, stderr}} {
			if out.data == nil {
				continue
			}
			if _, err := out.w.Write(*out.data); err != nil {
				return -1, &StreamError{Message: fmt.Sprintf("writing the output failed, so the command was stopped: %v", err), ReferenceID: ref, cause: err}
			}
		}
		switch {
		case line.ExitCode != nil:
			return *line.ExitCode, nil
		case line.Error != nil:
			return -1, &StreamError{Message: *line.Error, Lobby: true, ReferenceID: ref}
		}
	}
	if err := lines.Err(); err != nil {
		return -1, lost("the stream was cut", err)
	}
	return -1, lost("the stream ended without the command's exit status", io.ErrUnexpectedEOF)
}
