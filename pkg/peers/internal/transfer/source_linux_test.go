//go:build linux

package transfer

import (
	"os"
	"path/filepath"
	"testing"
)

// TestSourceLinuxDescriptorPath checks that the descriptor's path is the
// resolved file path.
func TestSourceLinuxDescriptorPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := descriptorPath(f)
	if err != nil {
		t.Fatal(err)
	}
	if got != resolved {
		t.Fatalf("descriptorPath = %q, want %q", got, resolved)
	}
}

// TestSourceLinuxPseudoFileSystem checks that procfs counts as a pseudo file
// system and a temporary file does not.
func TestSourceLinuxPseudoFileSystem(t *testing.T) {
	proc, err := os.Open("/proc/self/environ")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = proc.Close() }()
	if pseudo, err := isPseudoFileSystem(int(proc.Fd())); err != nil || !pseudo {
		t.Fatalf("procfs: pseudo = %v, err = %v", pseudo, err)
	}

	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if pseudo, err := isPseudoFileSystem(int(f.Fd())); err != nil || pseudo {
		t.Fatalf("ordinary volume: pseudo = %v, err = %v", pseudo, err)
	}
}

// TestSourceLinuxCaseSensitive checks that a Linux volume does not fold case.
func TestSourceLinuxCaseSensitive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	if volumeCaseInsensitive(int(f.Fd())) {
		t.Fatal("a Linux volume reported case-insensitive")
	}
}

// TestSourceLinuxDescriptorPathClosed checks that a closed descriptor has no
// path.
func TestSourceLinuxDescriptorPathClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := descriptorPath(f); err == nil {
		t.Fatal("a closed descriptor reported a path")
	}
}

// TestSourceLinuxPseudoFileSystemError checks that an invalid descriptor
// reports the system error.
func TestSourceLinuxPseudoFileSystemError(t *testing.T) {
	if _, err := isPseudoFileSystem(-1); err == nil {
		t.Fatal("an invalid descriptor was accepted")
	}
}
