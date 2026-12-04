//go:build e2e_darwin

package dsutil

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// WriteUserConfig writes the account's Broker configuration with listen as the
// Broker's listen address.
func WriteUserConfig(t *testing.T, listen string) {
	t.Helper()
	dir := filepath.Join(os.Getenv("HOME"), ".peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating %s: %v", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("chmod %s: %v", dir, err)
	}
	content := fmt.Sprintf("broker:\n  listen: %q\nlink:\n  reconnect_min: 1s\n  reconnect_max: 2s\n", listen)
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(content), 0o600); err != nil {
		t.Fatalf("writing the user configuration: %v", err)
	}
}
