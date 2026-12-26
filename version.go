package heaven

import (
	"runtime"
	"strings"

	"github.com/heavendotdev/sdk-go/internal/contract"
)

// Version is this module's release. Its repository's tag is vVersion, made
// when the release is published (sdk/RELEASING.md).
const Version = "0.12.1"

// about is the User-Agent, which says which SDK, system, Go and coding agent
// send a request, or only the SDK after DO_NOT_TRACK.
func about(getenv func(string) string) (agent string, untracked bool) {
	const sdk = "heaven-go/" + Version
	if v := getenv("DO_NOT_TRACK"); v != "" && v != "0" {
		return sdk, true
	}
	words := []string{runtime.GOOS, runtime.GOARCH, "go/" + strings.TrimPrefix(runtime.Version(), "go")}
	for _, a := range contract.Agents {
		if getenv(a[0]) != "" {
			words = append(words, a[1])
			break
		}
	}
	return sdk + " (" + strings.Join(words, "; ") + ")", false
}
