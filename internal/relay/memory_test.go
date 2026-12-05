package relay

import (
	"errors"
	"strings"
	"testing"
)

// stubPlatformMemory replaces the platform reading for a test.
func stubPlatformMemory(t *testing.T, n int64, source string, err error) {
	t.Helper()
	old := readPlatformMemory
	readPlatformMemory = func() (int64, string, error) { return n, source, err }
	t.Cleanup(func() { readPlatformMemory = old })
}

// TestMemoryGOMEMLIMITClampsToPlatform checks that a larger limit leaves the
// platform value in place.
func TestMemoryGOMEMLIMITClampsToPlatform(t *testing.T) {
	stubPlatformMemory(t, 1000, "cgroup", nil)
	t.Setenv("GOMEMLIMIT", "2000")
	n, source, err := availableMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 1000 || source != "cgroup" {
		t.Fatalf("got %d from %s, want 1000 from cgroup", n, source)
	}
}

// TestMemoryGOMEMLIMITBelowPlatform checks that a smaller limit replaces the
// platform value and keeps its source.
func TestMemoryGOMEMLIMITBelowPlatform(t *testing.T) {
	stubPlatformMemory(t, 1000, "system", nil)
	t.Setenv("GOMEMLIMIT", "500")
	n, source, err := availableMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 500 || source != "system" {
		t.Fatalf("got %d from %s, want 500 from system", n, source)
	}
}

// TestMemoryGOMEMLIMITSuffixes checks every unit suffix the runtime accepts.
func TestMemoryGOMEMLIMITSuffixes(t *testing.T) {
	cases := []struct {
		value string
		want  int64
	}{
		{"1024", 1024},
		{"7B", 7},
		{"1KiB", 1 << 10},
		{"2MiB", 2 << 20},
		{"3GiB", 3 << 30},
		{"1TiB", 1 << 40},
	}
	for _, tc := range cases {
		t.Run(tc.value, func(t *testing.T) {
			stubPlatformMemory(t, 1<<50, "system", nil)
			t.Setenv("GOMEMLIMIT", tc.value)
			n, _, err := availableMemory()
			if err != nil {
				t.Fatalf("read memory: %v", err)
			}
			if n != tc.want {
				t.Fatalf("GOMEMLIMIT=%s gave %d, want %d", tc.value, n, tc.want)
			}
		})
	}
}

// TestMemoryGOMEMLIMITNotSet checks values the runtime does not accept as a
// byte count.
func TestMemoryGOMEMLIMITNotSet(t *testing.T) {
	for _, value := range []string{"", "off", "lots", "-5", "1KB", "1GB", "1.5GiB"} {
		t.Run(value, func(t *testing.T) {
			stubPlatformMemory(t, 1000, "system", nil)
			t.Setenv("GOMEMLIMIT", value)
			n, _, err := availableMemory()
			if err != nil {
				t.Fatalf("read memory: %v", err)
			}
			if n != 1000 {
				t.Fatalf("GOMEMLIMIT=%q gave %d, want the platform value 1000", value, n)
			}
		})
	}
}

// TestMemoryPlatformError checks that a failed platform reading is an error
// even when GOMEMLIMIT is set.
func TestMemoryPlatformError(t *testing.T) {
	stubPlatformMemory(t, 0, "", errors.New("boom"))
	t.Setenv("GOMEMLIMIT", "1")
	_, _, err := availableMemory()
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("error is %v, want the platform error", err)
	}
}
