//go:build darwin

package relay

import (
	"errors"
	"strings"
	"testing"
)

// stubSysctlMemory replaces the system memory reading for a test.
func stubSysctlMemory(t *testing.T, value uint64, err error) {
	t.Helper()
	old := sysctlMemory
	sysctlMemory = func() (uint64, error) { return value, err }
	t.Cleanup(func() { sysctlMemory = old })
}

// TestPlatformMemoryDarwinSysctl checks that the sysctl value is returned with
// source system.
func TestPlatformMemoryDarwinSysctl(t *testing.T) {
	stubSysctlMemory(t, 12345, nil)
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 12345 || source != "system" {
		t.Fatalf("got %d from %s, want 12345 from system", n, source)
	}
}

// TestPlatformMemoryDarwinSysctlError checks that a failed sysctl names the
// call.
func TestPlatformMemoryDarwinSysctlError(t *testing.T) {
	stubSysctlMemory(t, 0, errors.New("boom"))
	_, _, err := platformMemory()
	if err == nil || !strings.Contains(err.Error(), "sysctl hw.memsize") {
		t.Fatalf("error is %v, want it to name sysctl hw.memsize", err)
	}
}

// TestPlatformMemoryDarwinReal checks the real reading on the host.
func TestPlatformMemoryDarwinReal(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	n, source, err := platformMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n <= 0 {
		t.Fatalf("real memory reading is %d, want a positive value", n)
	}
	if source != "system" {
		t.Fatalf("real memory source is %q, want system", source)
	}
}
