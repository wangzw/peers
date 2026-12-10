package systemtmp

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

// TestDirUsesSystemTmpdirEnv checks that the gate's exported location wins over
// the process temporary directory.
func TestDirUsesSystemTmpdirEnv(t *testing.T) {
	root := t.TempDir()
	t.Setenv(SystemTmpdirEnv, root)

	if got := filepath.Dir(Dir(t)); got != root {
		t.Fatalf("Dir parent = %q, want %q", got, root)
	}
}

// TestDirFallsBackToProcessTempDir checks the location outside a gate.
func TestDirFallsBackToProcessTempDir(t *testing.T) {
	root := t.TempDir()
	t.Setenv(SystemTmpdirEnv, "")
	t.Setenv("TMPDIR", root)

	if got := filepath.Dir(Dir(t)); got != os.TempDir() {
		t.Fatalf("Dir parent = %q, want %q", got, os.TempDir())
	}
}

// TestDirRemovedAtCleanup checks that the test end removes what Dir made.
func TestDirRemovedAtCleanup(t *testing.T) {
	t.Setenv(SystemTmpdirEnv, t.TempDir())

	var dir string
	t.Run("create", func(t *testing.T) {
		dir = Dir(t)
	})

	if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat(%s) = %v after the test ended, want a removed directory", dir, err)
	}
}
