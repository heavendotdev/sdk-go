package heaven_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	heaven "github.com/heavendotdev/sdk-go"
)

// Output that Heaven no longer has shows as a chunk, also if none follows,
// and nothing is repeated.
func TestStreamTellsWhatIsMissing(t *testing.T) {
	log := func(state, next, out string, truncated bool) reply {
		return job(state, fields{"next": next, "stdout": out, "truncated": truncated})
	}
	for name, c := range map[string]struct {
		after   string
		answers []reply
		got     []string // stdout, truncated and next of each chunk
	}{
		"the end is lost":     {"", []reply{log("running", "2", "ab", false), log("finished", "9", "", true), log("finished", "9", "", false)}, []string{"ab false 2", " true 9"}},
		"more after a loss":   {"3", []reply{log("finished", "9", "", true), log("finished", "11", "yz", false), log("finished", "11", "", false)}, []string{" true 9", "yz false 11"}},
		"loss while it runs":  {"3", []reply{log("running", "9", "", true), log("running", "9", "", true), log("finished", "11", "yz", false), log("finished", "11", "", false)}, []string{" true 9", "yz false 11"}},
		"told once":           {"", []reply{log("finished", "2", "ab", true), log("finished", "2", "", true)}, []string{"ab true 2"}},
		"past the end":        {"99", []reply{log("finished", "5", "", false)}, []string{" true 99"}},
		"back while it runs":  {"5", []reply{log("running", "2", "", false), log("running", "3", "c", false), log("finished", "7", "xy", false), log("finished", "7", "", false)}, []string{" true 5", "xy false 7"}},
		"back with output":    {"5", []reply{log("finished", "5", "abcde", false)}, []string{" true 5"}},
		"no next":             {"5", []reply{log("finished", "", "abc", false)}, []string{" true 5"}},
		"nothing was printed": {"", []reply{log("finished", "0", "", false)}, nil},
		"nothing more":        {"5", []reply{log("finished", "5", "", false)}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			withClock(t, func(t *testing.T) {
				f := script(t, append([]reply{job("running", nil)}, c.answers...)...)
				found, err := f.GetJob(context.Background(), heaven.SandboxJobReference{Sandbox: "s", Job: "j", After: c.after})
				if err != nil {
					t.Fatal(err)
				}
				var got []string
				for chunk, err := range found.Stream(context.Background(), c.after) {
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, fmt.Sprint(chunk.Stdout, " ", chunk.Truncated, " ", chunk.Next))
				}
				same(t, got, c.got)
				same(t, len(f.seen), 1+len(c.answers))
			})
		})
	}
}

// A log that stays behind the reader is asked for with pauses, always from
// where the reader is.
func TestStreamDoesNotSpinOnALogThatWentBack(t *testing.T) {
	withClock(t, func(t *testing.T) {
		f := serve(t, func(r seen) reply {
			if !strings.HasSuffix(r.Path, "/logs") {
				return job("running", nil)
			}
			return job("running", fields{"next": "2", "stdout": "ab"})
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		found, _ := f.GetJob(ctx, heaven.SandboxJobReference{Sandbox: "s", Job: "j", After: "5"})
		chunks := 0
		var last error
		for chunk, err := range found.Stream(ctx, "5") {
			chunks++
			last = err
			same(t, []string{chunk.Stdout, chunk.Next}, []string{"", "5"})
		}
		if chunks != 2 || last != context.DeadlineExceeded || len(f.seen) > 45 {
			t.Fatal(chunks, last, len(f.seen))
		}
		for _, r := range f.seen[1:] {
			if !strings.Contains(r.Query, "after=5") {
				t.Fatal(r.Query)
			}
		}
	})
}

// Exec with a writer says the same in its result.
func TestExecTellsWhatIsMissing(t *testing.T) {
	f := script(t, sandbox("running", nil), job("running", nil), job("running", fields{"next": "2", "stdout": "ab"}),
		job("finished", fields{"next": "9", "truncated": true}), job("finished", fields{"next": "9"}))
	var out strings.Builder
	done, err := running(t, f).Exec(context.Background(), "make", heaven.SandboxExecOptions{Stdout: &out})
	if err != nil || !done.Truncated || done.Stdout != "ab" || out.String() != "ab" {
		t.Fatal(done, err)
	}
}

// A character that is cut between two answers, and between two processes,
// arrives whole.
func TestOutputKeepsSplitCharacters(t *testing.T) {
	const text = "aé日本🙂z"
	at := func(r seen) int {
		var n int
		for _, part := range strings.Split(r.Query, "&") {
			fmt.Sscanf(part, "after=%d", &n)
		}
		return n
	}
	f := serve(t, func(r seen) reply {
		if !strings.HasSuffix(r.Path, "/logs") {
			return job("running", nil)
		}
		n := at(r)
		if n == len(text) {
			return job("finished", fields{"next": fmt.Sprint(n)})
		}
		return job("running", fields{"next": fmt.Sprint(n + 1), "encoding": "base64", "stdout": base64.StdEncoding.EncodeToString([]byte(text[n : n+1]))})
	})
	withClock(t, func(t *testing.T) {
		ref := heaven.SandboxJobReference{Sandbox: "s", Job: "j"}
		var out strings.Builder
		for range len(text) { // Each process reads one byte and stores how far it is.
			found, err := f.GetJob(context.Background(), ref)
			if err != nil {
				t.Fatal(err)
			}
			for chunk, err := range found.Stream(context.Background(), ref.After) {
				if err != nil {
					t.Fatal(err)
				}
				out.WriteString(chunk.Stdout)
				ref = found.Reference(chunk.Next)
				break
			}
		}
		same(t, out.String(), text)
	})
}
