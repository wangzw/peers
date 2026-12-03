package service

import (
	"os"
	"path/filepath"
	"testing"
)

// shortProbeSocket keeps the Unix socket path under the sun_path limit, which
// t.TempDir plus the test name can exceed on macOS.
func shortProbeSocket(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "broker.sock")
	if len(path) <= 103 {
		return path
	}
	dir, err := os.MkdirTemp("/tmp", "ap-svc-sock-")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "broker.sock")
}
