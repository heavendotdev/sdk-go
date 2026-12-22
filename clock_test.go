//go:build go1.25

package heaven_test

import "testing/synctest"

const clockSlop = 0

var withClock = synctest.Test
