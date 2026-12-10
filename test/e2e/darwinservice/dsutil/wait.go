//go:build e2e_darwin || !e2e

package dsutil

import (
	"os/exec"
	"strconv"
	"testing"
	"time"
)

// PollInterval is how often waits recheck their condition.
const PollInterval = 250 * time.Millisecond

// WaitFor polls check until it reports done, failing the test with the last
// detail once bound passes.
func WaitFor(t *testing.T, bound time.Duration, what string, check func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		ok, detail := check()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s: %s", bound, what, detail)
		}
		time.Sleep(PollInterval)
	}
}

// ProcessAlive reports whether pid names a running process.
func ProcessAlive(pid int) bool {
	out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "pid=").Output()
	return err == nil && len(out) > 0
}
