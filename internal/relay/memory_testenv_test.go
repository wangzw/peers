//go:build peers_testenv

package relay

import (
	"strings"
	"testing"
)

// TestMemoryTestenvOverride checks that the test-build byte count replaces the
// whole result, GOMEMLIMIT included.
func TestMemoryTestenvOverride(t *testing.T) {
	stubPlatformMemory(t, 999, "system", nil)
	t.Setenv("GOMEMLIMIT", "1")
	t.Setenv(relayMemoryAvailableEnv, "12345")
	n, source, err := availableMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 12345 || source != "system" {
		t.Fatalf("got %d from %s, want 12345 from system", n, source)
	}
}

// TestMemoryTestenvUnknown checks that the value unknown is an error naming the
// variable.
func TestMemoryTestenvUnknown(t *testing.T) {
	t.Setenv(relayMemoryAvailableEnv, "unknown")
	_, _, err := availableMemory()
	if err == nil || !strings.Contains(err.Error(), relayMemoryAvailableEnv) {
		t.Fatalf("error is %v, want it to name %s", err, relayMemoryAvailableEnv)
	}
}

// TestMemoryTestenvBadValue checks that another value is an error naming the
// variable and saying it is not a byte count.
func TestMemoryTestenvBadValue(t *testing.T) {
	for _, value := range []string{"lots", "0", "-1", "12MiB"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv(relayMemoryAvailableEnv, value)
			_, _, err := availableMemory()
			if err == nil || !strings.Contains(err.Error(), relayMemoryAvailableEnv) || !strings.Contains(err.Error(), "not a byte count") {
				t.Fatalf("error is %v, want it to name %s and say it is not a byte count", err, relayMemoryAvailableEnv)
			}
		})
	}
}

// TestMemoryTestenvUnset checks that an unset variable leaves the real
// reading.
func TestMemoryTestenvUnset(t *testing.T) {
	stubPlatformMemory(t, 777, "cgroup", nil)
	t.Setenv(relayMemoryAvailableEnv, "")
	n, source, err := availableMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 777 || source != "cgroup" {
		t.Fatalf("got %d from %s, want 777 from cgroup", n, source)
	}
}
