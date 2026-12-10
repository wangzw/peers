package socktest

import (
	"os"
	"path/filepath"
	"testing"
)

// TestDir checks that Dir returns an existing directory.
func TestDir(t *testing.T) {
	dir := Dir(t)
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat %s: %v", dir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%s is not a directory", dir)
	}
}

// TestPath checks that Path joins a name under the directory Dir returns.
func TestPath(t *testing.T) {
	path := Path(t, "broker.sock")
	if got, want := filepath.Base(path), "broker.sock"; got != want {
		t.Fatalf("Path base = %q, want %q", got, want)
	}
}

// TestMaxPath checks that MaxPath is the 103-byte path limit.
func TestMaxPath(t *testing.T) {
	if MaxPath != 103 {
		t.Fatalf("MaxPath = %d, want 103", MaxPath)
	}
}

// TestMaxName checks that MaxName is the 24-byte name limit.
func TestMaxName(t *testing.T) {
	if MaxName != 24 {
		t.Fatalf("MaxName = %d, want 24", MaxName)
	}
}
