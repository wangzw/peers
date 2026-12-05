//go:build darwin

package relay

import "errors"

// sysctlMemory reads the system's memory size; tests replace it and production
// never does.
var sysctlMemory = func() (uint64, error) {
	return 0, errors.New("not implemented")
}

// platformMemory reads the memory available to the relay on macOS.
func platformMemory() (int64, string, error) {
	return 0, "", errors.New("not implemented")
}
