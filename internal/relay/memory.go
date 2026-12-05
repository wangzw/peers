package relay

import "errors"

// availableMemory returns the bytes available to the relay, the source
// "cgroup" or "system", and an error naming the file or call it tried when the
// platform reading fails.
func availableMemory() (int64, string, error) {
	return 0, "", errors.New("not implemented")
}

// readPlatformMemory reads the memory available from the platform; tests
// replace it and production never does.
var readPlatformMemory = platformMemory
