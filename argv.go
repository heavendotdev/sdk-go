package heaven

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// ExecArgv runs a program with exactly these arguments, as Exec runs a bash
// command. The first is the program. Bash changes nothing in them: spaces,
// quotes, $, * and line breaks arrive as they are, and an empty string is an
// argument of its own.
//
//	job, err := box.ExecArgv(ctx, []string{"git", "commit", "-m", message}, heaven.SandboxExecOptions{Cwd: "/work/app"})
//
// For pipes, variables or several commands, use Exec.
func (s Sandbox) ExecArgv(ctx context.Context, argv []string, opts SandboxExecOptions) (SandboxJob, error) {
	command, err := quoteArgv(argv)
	if err != nil {
		return SandboxJob{}, err
	}
	return s.Exec(ctx, command, opts)
}

// quoteArgv is argv as one line of bash. Every argument is quoted, also a
// plain one, so that none is read as a keyword, an alias or an assignment.
func quoteArgv(argv []string) (string, error) {
	if len(argv) == 0 {
		return "", errors.New("heaven: argv is empty, and its first argument names the program. Nothing was sent")
	}
	quoted := make([]string, len(argv))
	for i, arg := range argv {
		if strings.ContainsRune(arg, 0) {
			return "", fmt.Errorf("heaven: argv[%d] has a NUL character, which no argument can carry. Nothing was sent", i)
		}
		// JSON would replace the bytes, and the program would get another argument.
		if !utf8.ValidString(arg) {
			return "", fmt.Errorf("heaven: argv[%d] is not valid UTF-8. Nothing was sent", i)
		}
		quoted[i] = "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
	}
	return strings.Join(quoted, " "), nil
}
