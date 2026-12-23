package heaven_test

import "testing/synctest"

// Each test with a clock runs on a fake one, so it takes no real time.
var withClock = synctest.Test
