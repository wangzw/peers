package config

import (
	"os"
	"path/filepath"
	"testing"
)

// TestLoadCreatesMissingUserDirectory checks that loading the user form creates
// a missing data directory with the permission the Broker requires.
func TestLoadCreatesMissingUserDirectory(t *testing.T) {
	base := t.TempDir()
	home := filepath.Join(base, "home")
	if err := os.Mkdir(home, 0o755); err != nil {
		t.Fatal(err)
	}
	dataDir := filepath.Join(home, ".peers")
	if _, err := os.Lstat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("%s exists before the load", dataDir)
	}

	oldRoot := runtimeRoot
	runtimeRoot = func(int) string { return filepath.Join(base, "runtime") }
	t.Cleanup(func() { runtimeRoot = oldRoot })

	c := newCore()
	c.noBackground = true
	c.checkRuntime = func() (string, error) { return "", nil }
	c.homeDir = func() (string, error) { return home, nil }
	c.euid = func() int { return os.Geteuid() }
	c.hostname = func() (string, error) { return "hostA", nil }
	c.accountName = func() (string, error) { return "tester", nil }
	c.routesSrc = fixedRoutes{}
	t.Cleanup(c.close)

	if err := c.load(ModeUser, ""); err != nil {
		t.Fatalf("load() error = %v", err)
	}

	info, err := os.Lstat(dataDir)
	if err != nil {
		t.Fatalf("lstat %s: %v", dataDir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dataDir)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Fatalf("%s mode = %#o, want 0700", dataDir, perm)
	}
}
