//go:build peers_testenv

package service

import (
	"errors"
	"io/fs"
	"os"
	"testing"

	"github.com/wangzw/peers/internal/config"
)

// TestRuntimeDirCreation checks that CheckRuntimeDir creates the runtime
// directory under the test root the peers_testenv hooks install.
func TestRuntimeDirCreation(t *testing.T) {
	if os.Getenv("PEERS_TEST_RUNTIME_ROOT") == "" {
		t.Skip("PEERS_TEST_RUNTIME_ROOT is not set")
	}
	dir := RuntimeDir(os.Geteuid())
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("remove the runtime directory: %v", err)
	}
	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the runtime directory exists before CheckRuntimeDir: %v", err)
	}

	if err := CheckRuntimeDir(); err != nil {
		t.Fatalf("CheckRuntimeDir: %v", err)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("CheckRuntimeDir did not create the runtime directory: %v", err)
	}
	if err := config.CheckRuntimeDir(); err != nil {
		t.Fatalf("config.CheckRuntimeDir: %v", err)
	}
}
