package heaven

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// SandboxStdin says how far the open standard input of a command is.
type SandboxStdin struct {
	// Offset counts the bytes of the whole input that the command has taken.
	// Once Closed is true, it is only what was confirmed before that, and more
	// can have arrived: Heaven no longer says how much.
	Offset int64
	// Closed means that the command takes no more: its input was ended, it
	// closed its input or ended itself, or it was started without StdinOpen.
	Closed bool
}

// jobInput is what a writer knows about the open input of a command. Every
// copy of a SandboxJob shares it, so their writes never mix.
type jobInput struct {
	turn chan struct{} // Holds one value while someone sends.
	// set means that offset is where the caller's next byte goes: the command
	// is new, or the caller said so. It is not for a command that can already
	// have input from elsewhere.
	set    bool
	offset int64
	// taken is the most that an answer confirmed while the input was open.
	taken int64
	// ours is how far the input can be the caller's. If the command has more,
	// someone else wrote it.
	ours   int64
	closed bool
	// rest is what a failed write sent, from restAt on. Some of it can have
	// arrived or still arrive, so only the same bytes may go there.
	rest   []byte
	restAt int64
}

// newJobInput is the input of a command that can have some already.
func newJobInput() *jobInput { return &jobInput{turn: make(chan struct{}, 1)} }

// openJobInput is the input of a command that was just started.
func openJobInput() *jobInput {
	in := newJobInput()
	in.set = true
	return in
}

func (in *jobInput) lock(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case in.turn <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (in *jobInput) unlock() { <-in.turn }

// sendInput sends one part of a command's input until it has an answer. A
// part says where it begins, so a repeat gives the command nothing twice and
// needs no idempotency key.
func (j SandboxJob) sendInput(ctx context.Context, offset int64, data []byte, end bool) (SandboxStdin, error) {
	if data == nil {
		data = []byte{} // It is sent as "".
	}
	req := request(contract.InputRequest(j.Sandbox, j.ID, contract.InputFields{Offset: &offset, Data: data, End: &end}))
	req.files, req.going = true, true
	req.changes = len(data) > 0 || end // Otherwise it only asks how far the input is.
	v, err := whole[contract.InputResult](ctx, j.client, req)
	if err == nil && (v.Offset < 0 || v.Job != j.ID) {
		err = req.noAnswer("Heaven's answer about the input could not be read.", 0, nil)
	}
	if err != nil {
		var api *APIError
		if errors.As(err, &api) {
			api.Job = j.ID
		}
		return SandboxStdin{}, waitError(ctx, err)
	}
	return SandboxStdin{Offset: v.Offset, Closed: v.Closed}, nil
}

// ask sends data, which begins at offset, and notes what the answer confirms.
// The caller has the turn, as for all that follows.
func (in *jobInput) ask(ctx context.Context, j SandboxJob, data []byte, end bool) error {
	v, err := j.sendInput(ctx, in.offset, data, end)
	switch {
	case err != nil:
		return err
	case v.Closed:
		// The offset confirms nothing. For a command that has ended, it only
		// repeats the one that was sent.
		in.closed = true
	case v.Offset < in.taken:
		return &APIError{Code: "no_answer", Message: "Heaven's answer about the input could not be read.", Job: j.ID, unsure: len(data) > 0 || end}
	default:
		in.taken = v.Offset
	}
	return nil
}

// fits reports whether data can go at offset although some of rest may have
// arrived.
func (in *jobInput) fits(data []byte, offset int64) bool {
	from, to := max(offset, in.restAt), min(offset+int64(len(data)), in.restAt+int64(len(in.rest)))
	return from >= to || bytes.Equal(data[from-offset:to-offset], in.rest[from-in.restAt:to-in.restAt])
}

// moveTo is where the caller goes on. The command has all before it.
func (in *jobInput) moveTo(offset int64) {
	in.offset = offset
	if done := min(offset-in.restAt, int64(len(in.rest))); done > 0 {
		in.rest, in.restAt = in.rest[done:], in.restAt+done
	}
	if len(in.rest) == 0 {
		in.rest = nil
	}
}

// write sends data from offset on.
func (in *jobInput) write(ctx context.Context, j SandboxJob, data []byte) (n int, err error) {
	if !in.fits(data, in.offset) {
		if in.closed {
			return 0, j.stdinClosed()
		}
		return 0, j.stdinUnfinished()
	}
	if in.taken > in.ours {
		return 0, j.stdinOffset(in.taken, "It has input that was not written here.")
	}
	var idle backoff
	for {
		// This much is confirmed, of a repeat or of the last request.
		had := max(0, min(in.taken-in.offset, int64(len(data)-n)))
		in.moveTo(in.offset + had)
		if n += int(had); n == len(data) {
			return n, nil
		}
		if in.closed {
			return n, j.stdinClosed()
		}
		part := data[n:min(len(data), n+contract.MaxInputBytes)]
		in.ours = max(in.ours, in.offset+int64(len(part)))
		asked, before := time.Now(), in.taken
		err := in.ask(ctx, j, part, false)
		switch {
		case err != nil:
		case in.closed:
			err = j.stdinClosed()
		case in.taken > in.ours:
			err = j.stdinPlace("stdin_conflict", in.taken, "Someone else writes to it as well, so some of these bytes can be missing.")
		case in.taken == before:
			err = idle.wait(ctx, asked)
		default:
			idle = backoff{}
		}
		if err != nil {
			if len(part) > len(in.rest) {
				in.rest, in.restAt = bytes.Clone(part), in.offset
			}
			return n, err
		}
	}
}

// backoff waits a little longer each time that Heaven answers at once although
// nothing went on. Usually it holds the answer while the command is slow to
// read. The waits stay below the shortest StdinTimeoutSeconds.
type backoff struct{ step time.Duration }

func (b *backoff) wait(ctx context.Context, asked time.Time) error {
	if time.Since(asked) >= time.Second {
		return ctx.Err()
	}
	b.step = min(max(2*b.step, 100*time.Millisecond), 500*time.Millisecond)
	return sleep(ctx, b.step)
}

func (j SandboxJob) stdinUnfinished() error {
	return &APIError{Code: "stdin_conflict", Job: j.ID, Message: "The last write to command " + j.ID +
		" failed, and some of it may have arrived. Write the rest of the same bytes first, or cancel the command. Nothing was sent"}
}

func (j SandboxJob) stdinClosed() error {
	return &APIError{Code: "stdin_closed", Job: j.ID, cause: io.ErrClosedPipe, Message: "Command " + j.ID +
		" takes no more input, and it is not known whether the last bytes arrived. Its input was ended, it closed its input or ended itself, or it was started without StdinOpen."}
}

func (j SandboxJob) stdinOffset(taken int64, why string) error {
	return j.stdinPlace("stdin_offset", taken, why)
}

func (j SandboxJob) stdinPlace(code string, taken int64, why string) error {
	return &APIError{Code: code, Job: j.ID, Message: fmt.Sprintf(
		"Command %s has %d bytes of input. %s Say with WriteStdinAt where yours goes on: at 0 to repeat the same input from its start, or at %d after what it has.", j.ID, taken, why, taken)}
}

// WriteStdin gives a command that was started with StdinOpen more of its
// standard input. It waits until the command has taken all of data, for as
// long as ctx allows, so a slow reader slows the writer down.
//
//	job, err := box.Exec(ctx, "python3 -i", heaven.SandboxExecOptions{Detached: true, StdinOpen: true})
//	_, err = job.WriteStdin(ctx, []byte("print(6 * 7)\n"))
//	err = job.CloseStdin(ctx)
//
// It returns how many bytes of data have arrived for certain. After an error,
// go on with the rest, data[n:], byte for byte. Some of it may have arrived,
// and the command gets no byte twice. Until then, other bytes and CloseStdin
// are refused with "stdin_conflict" before anything is sent. Input that you
// cannot finish must not look complete, so cancel the command instead.
//
// The error "stdin_closed" means that the command takes no more, and is also
// an io.ErrClosedPipe. "stdin_offset" means that the command already has
// input that you did not write with this job, as after GetJob, Result or an
// Exec with an IdempotencyKey that you used before. Then use WriteStdinAt.
// If someone else writes while you do, that is a "stdin_conflict" too.
//
// Calls on a job and its copies take turns. Write to a command from one
// process at a time.
func (j SandboxJob) WriteStdin(ctx context.Context, data []byte) (n int, err error) {
	in := j.stdin
	if err := in.lock(ctx); err != nil {
		return 0, err
	}
	defer in.unlock()
	if len(data) == 0 {
		return 0, nil
	}
	if !in.set && !in.closed {
		if err := in.ask(ctx, j, nil, false); err != nil {
			return 0, err
		}
		if in.taken > 0 && !in.closed {
			return 0, j.stdinOffset(in.taken, "It is not known whether that is yours.")
		}
		in.set = !in.closed
	}
	return in.write(ctx, j, data)
}

// WriteStdinAt is WriteStdin for data that begins at offset in the whole
// input. Later calls of WriteStdin go on after it. Use it to go on with a
// command that already has input. There are two ways:
//
//   - Repeat the same input from its start, at 0. What the command has is
//     skipped. The SDK cannot compare it, so the bytes must be the same.
//   - Go on after what it has, at the Offset of StdinStatus.
//
// Without data it sends none and only sets where the next write goes, for
// StdinWriter. An offset past what the command has is refused with
// "stdin_offset". The rule for the rest of a failed write holds here too.
func (j SandboxJob) WriteStdinAt(ctx context.Context, data []byte, offset int64) (n int, err error) {
	if offset < 0 {
		return 0, errors.New("heaven: the offset is negative. Nothing was sent")
	}
	in := j.stdin
	if err := in.lock(ctx); err != nil {
		return 0, err
	}
	defer in.unlock()
	if !in.closed && (len(data) == 0 && len(in.rest) > 0 || !in.fits(data, offset)) {
		return 0, j.stdinUnfinished()
	}
	if !in.closed && !(in.set && offset == in.offset && in.taken <= in.ours) {
		if err := in.ask(ctx, j, nil, false); err != nil {
			return 0, err
		}
	}
	if offset > in.taken || len(data) == 0 {
		if in.closed {
			return 0, j.stdinClosed()
		}
		if offset > in.taken {
			return 0, j.stdinOffset(in.taken, fmt.Sprintf("Bytes would be missing before %d.", offset))
		}
	}
	in.set, in.ours = true, max(in.ours, in.taken)
	in.moveTo(offset)
	return in.write(ctx, j, data)
}

// CloseStdin ends the input of a command that was started with StdinOpen, so
// it reads the end of its input after all that you wrote. It returns once the
// command's input is closed. Calling it again is safe, and so is closing an
// input that the command has closed itself, if all that you wrote arrived.
//
// It fails if the input may not be complete: with "stdin_conflict" after a
// write that failed, until its rest has arrived, and with "stdin_offset" if
// the command has input that you did not write with this job. Call
// WriteStdinAt without data first then, at the offset where the input ends.
// The command runs on. Wait waits for it.
func (j SandboxJob) CloseStdin(ctx context.Context) error {
	in := j.stdin
	if err := in.lock(ctx); err != nil {
		return err
	}
	defer in.unlock()
	if len(in.rest) > 0 {
		if in.closed {
			return j.stdinClosed()
		}
		return j.stdinUnfinished()
	}
	if !in.set && !in.closed {
		if err := in.ask(ctx, j, nil, false); err != nil {
			return err
		}
	}
	var idle backoff
	for began := time.Now(); !in.closed; {
		if in.taken != in.offset {
			return j.stdinOffset(in.taken, "That is not where yours ends, so it was not closed.")
		}
		in.set = true
		if time.Since(began) >= reconnect {
			return &APIError{Code: "no_answer", Job: j.ID, Message: "The input of command " + j.ID + " did not close in time. Call CloseStdin again, or cancel the command."}
		}
		asked := time.Now()
		if err := in.ask(ctx, j, nil, true); err != nil {
			return err
		}
		if !in.closed {
			if err := idle.wait(ctx, asked); err != nil {
				return err
			}
		}
	}
	return nil
}

// StdinStatus reads how much of its input the command has taken. It also
// tells Heaven that you are still there: call it at least once every
// StdinTimeoutSeconds while you have nothing to write. It never changes where
// your next write goes, nor what is allowed after a write that failed.
func (j SandboxJob) StdinStatus(ctx context.Context) (SandboxStdin, error) {
	in := j.stdin
	if err := in.lock(ctx); err != nil {
		return SandboxStdin{}, err
	}
	defer in.unlock()
	if !in.closed {
		if err := in.ask(ctx, j, nil, false); err != nil {
			return SandboxStdin{}, err
		}
	}
	return SandboxStdin{Offset: in.taken, Closed: in.closed}, nil
}

// StdinWriter is the open input of the command as an io.WriteCloser, for
// io.Copy and everything else that writes. ctx is for all of its calls. Write
// is WriteStdin and Close is CloseStdin, so close it only once all of the
// input is written, and otherwise cancel the command:
//
//	in := job.StdinWriter(ctx)
//	if _, err := io.Copy(in, file); err != nil {
//		_, stopped := job.Cancel(context.WithoutCancel(ctx), heaven.SandboxCancelOptions{})
//		return errors.Join(err, stopped)
//	}
//	err := in.Close()
func (j SandboxJob) StdinWriter(ctx context.Context) io.WriteCloser { return stdinWriter{ctx, j} }

type stdinWriter struct {
	ctx context.Context
	job SandboxJob
}

func (w stdinWriter) Write(p []byte) (int, error) { return w.job.WriteStdin(w.ctx, p) }
func (w stdinWriter) Close() error                { return w.job.CloseStdin(w.ctx) }
