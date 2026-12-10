//go:build e2e

package bar

import (
	"os"
	"testing"
)

// TestMain writes a marker when the test binary runs, so a lister that builds
// the package and runs go test -list is caught; reading the declarations from
// the files must not run it.
func TestMain(m *testing.M) {
	if path := os.Getenv("SCOPE_TEST_MAIN_MARKER"); path != "" {
		_ = os.WriteFile(path, []byte("ran"), 0o644)
	}
	os.Exit(m.Run())
}

func TestBar(t *testing.T) {}
