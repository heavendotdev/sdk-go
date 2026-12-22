//go:build !go1.25

package heaven_test

import (
	"testing"
	"time"
)

// The SDK still supports Go 1.22. Exercise the same in-process requests
// with real timers on toolchains that predate testing/synctest.
const clockSlop = 100 * time.Millisecond

func withClock(t *testing.T, run func(*testing.T)) { run(t) }
