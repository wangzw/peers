//go:build !peers_testenv

package relay

import "testing"

// TestMemoryReleaseIgnoresTestVariable checks that a release build does not
// read the test-build variable.
func TestMemoryReleaseIgnoresTestVariable(t *testing.T) {
	stubPlatformMemory(t, 512, "system", nil)
	t.Setenv("PEERS_TEST_RELAY_MEMORY_AVAILABLE", "12345")
	n, source, err := availableMemory()
	if err != nil {
		t.Fatalf("read memory: %v", err)
	}
	if n != 512 || source != "system" {
		t.Fatalf("got %d from %s, want the platform value 512", n, source)
	}
}
