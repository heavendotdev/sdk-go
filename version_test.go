package heaven

import (
	"runtime"
	"strings"
	"testing"
)

func TestAbout(t *testing.T) {
	system := "heaven-go/" + Version + " (" + runtime.GOOS + "; " + runtime.GOARCH + "; go/" + strings.TrimPrefix(runtime.Version(), "go")
	for _, c := range []struct {
		env       map[string]string
		want      string
		untracked bool
	}{
		{map[string]string{"CLAUDECODE": "1", "CURSOR_AGENT": "private"}, system + "; claude-code)", false},
		{map[string]string{"DO_NOT_TRACK": "0"}, system + ")", false},
		{map[string]string{"CLAUDECODE": "1", "DO_NOT_TRACK": "1"}, "heaven-go/" + Version, true},
	} {
		if got, untracked := about(func(name string) string { return c.env[name] }); got != c.want || untracked != c.untracked {
			t.Errorf("%v: %q %v", c.env, got, untracked)
		}
	}
}
