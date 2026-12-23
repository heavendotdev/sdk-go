package heaven_test

import (
	"context"
	"encoding/json"
	"os/exec"
	"strings"
	"testing"

	heaven "github.com/heavendotdev/sdk-go"
)

func TestExecArgvQuotesEveryArgument(t *testing.T) {
	for _, c := range []struct {
		argv    []string
		command string
	}{
		{[]string{"true"}, `'true'`},
		{[]string{"my program"}, `'my program'`}, // One argument is a program, not a line of bash.
		{[]string{"A=1", "if", "~", ""}, `'A=1' 'if' '~' ''`},
		{[]string{"echo", "it's", "'"}, `'echo' 'it'\''s' ''\'''`},
		{[]string{"echo", "$HOME `id` $(id) * ; | & > \\ \" ! {a,b}\n\t#é"}, "'echo' '$HOME `id` $(id) * ; | & > \\ \" ! {a,b}\n\t#é'"},
	} {
		f := script(t, sandbox("running", nil), job("finished", nil))
		if _, err := running(t, f).ExecArgv(context.Background(), c.argv, heaven.SandboxExecOptions{Cwd: "/tmp", IdempotencyKey: "k"}); err != nil {
			t.Fatal(err)
		}
		var body struct{ Command, Cwd string }
		if err := json.Unmarshal([]byte(f.seen[1].Body), &body); err != nil {
			t.Fatal(err)
		}
		same(t, []string{f.seen[1].line(), f.seen[1].Key, body.Command, body.Cwd}, []string{"POST /v2/sandboxes/s/exec", "k", c.command, "/tmp"})
	}

	f := script(t, sandbox("running", nil))
	box := running(t, f)
	for _, bad := range [][]string{nil, {}, {"echo", "a\x00b"}, {"\x00"}, {"cat", "\xff"}} {
		if _, err := box.ExecArgv(context.Background(), bad, heaven.SandboxExecOptions{}); err == nil || !strings.HasSuffix(err.Error(), "Nothing was sent") {
			t.Errorf("%q: %v", bad, err)
		}
	}
	same(t, len(f.seen), 1)
}

// Bash gives the program the same arguments back.
func TestBashReadsTheArgumentsUnchanged(t *testing.T) {
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	args := []string{"", "a b", "'", `"`, `\`, "$HOME", "`id`", "$(id)", "*", "~", "-n", "--", ";", "&&", "|", ">x", "#", "!", "{a,b}", "[a-z]", "a\nb\n", "\t", "é", "A=1", ""}
	f := script(t, sandbox("running", nil), job("finished", nil))
	if _, err := running(t, f).ExecArgv(context.Background(), append([]string{"printf", `%s\0`}, args...), heaven.SandboxExecOptions{}); err != nil {
		t.Fatal(err)
	}
	var body struct{ Command string }
	json.Unmarshal([]byte(f.seen[1].Body), &body)
	cmd := exec.Command(bash, "-c", body.Command)
	cmd.Dir = t.TempDir()
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	same(t, strings.Split(strings.TrimSuffix(string(out), "\x00"), "\x00"), args)
}
