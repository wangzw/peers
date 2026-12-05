//go:build linux

package relay

import "errors"

// memoryRoot is the directory every file the Linux reading opens lies under;
// tests replace it and production keeps "/".
var memoryRoot = "/"

// platformMemory reads the memory available to the relay on Linux.
func platformMemory() (int64, string, error) {
	return 0, "", errors.New("not implemented")
}
