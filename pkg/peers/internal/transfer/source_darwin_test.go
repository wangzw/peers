//go:build darwin

package transfer

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSourceDarwinDescriptorPathThroughSymlinkedDirectory checks that a file
// reached through a symbolic-link directory reports the target as its real
// path.
func TestSourceDarwinDescriptorPathThroughSymlinkedDirectory(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(real, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(real, link); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: filepath.Join(link, "file")})
	if err != nil {
		t.Fatalf("OpenSource: %v", err)
	}
	defer func() { _ = s.Close() }()
	resolved, err := filepath.EvalSymlinks(file)
	if err != nil {
		t.Fatal(err)
	}
	if s.realPath != resolved {
		t.Fatalf("realPath = %q, want %q", s.realPath, resolved)
	}
}

// TestSourceDarwinVolumeCaseInsensitive checks that the default volume a
// temporary directory lies on reports case-insensitive, and that OpenSource
// folds a case-variant never-send entry through it.
func TestSourceDarwinVolumeCaseInsensitive(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "key")
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if !volumeCaseInsensitive(int(f.Fd())) {
		_ = f.Close()
		t.Fatal("the default volume reported case-sensitive")
	}
	_ = f.Close()

	_, err = OpenSource(context.Background(), Policy{NeverSend: []string{strings.ToUpper(path)}}, SourceRequest{Path: path})
	if err == nil || !strings.Contains(err.Error(), "is under the never-send entry") {
		t.Fatalf("error = %v, want a case-folded never-send hit", err)
	}
}

// TestSourceDarwinFpathconfErrorFolds checks that an unreadable case
// sensitivity counts as case-insensitive.
func TestSourceDarwinFpathconfErrorFolds(t *testing.T) {
	if !volumeCaseInsensitive(-1) {
		t.Fatal("an unreadable case sensitivity did not fold")
	}
}
