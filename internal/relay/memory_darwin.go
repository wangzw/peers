//go:build darwin

package relay

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// sysctlMemory reads the system's memory size; tests replace it and production
// never does.
var sysctlMemory = func() (uint64, error) {
	return unix.SysctlUint64("hw.memsize")
}

// platformMemory reads the memory available to the relay on macOS.
func platformMemory() (int64, string, error) {
	value, err := sysctlMemory()
	if err != nil {
		return 0, "", fmt.Errorf("sysctl hw.memsize: %w", err)
	}
	return int64(value), "system", nil
}
