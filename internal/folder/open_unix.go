//go:build unix

package folder

import "syscall"

// A pipe that has taken a file's place must not hold up the copy.
const nonblock = syscall.O_NONBLOCK
