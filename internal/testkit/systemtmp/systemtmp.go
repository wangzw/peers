// Package systemtmp creates temporary directories outside any git repository.
//
// The gates run under a temporary directory inside the checkout (CLAUDE.md,
// "Checks"), where git finds the checkout above a test's temporary directory.
// A test that needs a directory outside every repository calls Dir, which
// creates one under the system temporary directory. The gate replaces TMPDIR,
// so it exports the caller's original temporary directory in SystemTmpdirEnv.
package systemtmp

import (
	"os"
	"testing"
)

// SystemTmpdirEnv names the variable holding the system temporary directory
// when a gate replaced TMPDIR with a directory inside the checkout. The gate
// sets it to the caller's TMPDIR before the replacement, or to /tmp when that
// was empty.
const SystemTmpdirEnv = "PEERS_TEST_SYSTEM_TMPDIR"

// Dir returns a fresh temporary directory under the system temporary directory
// and removes it when the test ends. The directory is outside the checkout the
// gate runs in, so git started in it does not discover the checkout above.
func Dir(t testing.TB) string {
	t.Helper()
	root := os.Getenv(SystemTmpdirEnv)
	if root == "" {
		root = os.TempDir()
	}
	dir, err := os.MkdirTemp(root, "peers-test-")
	if err != nil {
		t.Fatalf("creating a temporary directory under %s: %v", root, err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("removing %s: %v", dir, err)
		}
	})
	return dir
}
