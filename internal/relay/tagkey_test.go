package relay

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLoadOrCreateTagKeyCreatesKey checks that a missing key is generated,
// written with mode 0600 and returned.
func TestLoadOrCreateTagKeyCreatesKey(t *testing.T) {
	dir := t.TempDir()
	key, err := loadOrCreateTagKey(dir)
	if err != nil {
		t.Fatalf("load the tag key: %v", err)
	}
	if key == [32]byte{} {
		t.Fatal("generated an all-zero key")
	}
	path := filepath.Join(dir, "dialer-tag.key")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read the key file: %v", err)
	}
	if !bytes.Equal(data, key[:]) {
		t.Fatal("the key file does not hold the returned key")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat the key file: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("key file mode is %04o, want 0600", perm)
	}
}

// TestLoadOrCreateTagKeyKeepsExisting checks that a second call returns the
// same key without rewriting the file.
func TestLoadOrCreateTagKeyKeepsExisting(t *testing.T) {
	dir := t.TempDir()
	first, err := loadOrCreateTagKey(dir)
	if err != nil {
		t.Fatalf("load the tag key: %v", err)
	}
	path := filepath.Join(dir, "dialer-tag.key")
	before, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat the key file: %v", err)
	}
	second, err := loadOrCreateTagKey(dir)
	if err != nil {
		t.Fatalf("load the tag key again: %v", err)
	}
	if first != second {
		t.Fatal("a second call returned a different key")
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat the key file again: %v", err)
	}
	if !os.SameFile(before, after) {
		t.Fatal("a second call rewrote the key file")
	}
}

// TestLoadOrCreateTagKeyRejectsWrongSize checks that a file of another size
// returns the error and is left in place.
func TestLoadOrCreateTagKeyRejectsWrongSize(t *testing.T) {
	for _, size := range []int{31, 33} {
		dir := t.TempDir()
		path := filepath.Join(dir, "dialer-tag.key")
		body := bytes.Repeat([]byte{1}, size)
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatalf("write the key file: %v", err)
		}
		_, err := loadOrCreateTagKey(dir)
		if err == nil {
			t.Fatalf("a key file of %d bytes was accepted", size)
		}
		if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "is not a dialer tag key of 32 bytes") {
			t.Fatalf("error %q does not name the path and the reason", err)
		}
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("the key file was removed: %v", readErr)
		}
		if !bytes.Equal(data, body) {
			t.Fatal("the key file was changed")
		}
	}
}

// TestLoadOrCreateTagKeyRejectsDirectory checks that a directory at the key
// path returns the error and is left in place.
func TestLoadOrCreateTagKeyRejectsDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dialer-tag.key")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatalf("create the directory: %v", err)
	}
	_, err := loadOrCreateTagKey(dir)
	if err == nil {
		t.Fatal("a directory was accepted as the key")
	}
	if !strings.Contains(err.Error(), path) {
		t.Fatalf("error %q does not name %s", err, path)
	}
	info, statErr := os.Stat(path)
	if statErr != nil {
		t.Fatalf("the directory was removed: %v", statErr)
	}
	if !info.IsDir() {
		t.Fatal("the directory was replaced by a file")
	}
}

// TestLoadOrCreateTagKeyRejectsSymlink checks that a symbolic link at the key
// path returns the error without following it.
func TestLoadOrCreateTagKeyRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "elsewhere")
	body := bytes.Repeat([]byte{2}, 32)
	if err := os.WriteFile(target, body, 0o600); err != nil {
		t.Fatalf("write the target: %v", err)
	}
	path := filepath.Join(dir, "dialer-tag.key")
	if err := os.Symlink(target, path); err != nil {
		t.Fatalf("create the symbolic link: %v", err)
	}
	_, err := loadOrCreateTagKey(dir)
	if err == nil {
		t.Fatal("a symbolic link was accepted as the key")
	}
	want := fmt.Sprintf("%s is not a dialer tag key of 32 bytes; remove it to have the relay generate a new key, which changes every dialer tag", path)
	if err.Error() != want {
		t.Fatalf("error is %q, want %q", err, want)
	}
	info, statErr := os.Lstat(path)
	if statErr != nil {
		t.Fatalf("the symbolic link was removed: %v", statErr)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatal("the symbolic link was replaced by a file")
	}
	data, readErr := os.ReadFile(target)
	if readErr != nil {
		t.Fatalf("read the target: %v", readErr)
	}
	if !bytes.Equal(data, body) {
		t.Fatal("the target was changed")
	}
}

// TestLoadOrCreateTagKeyRemovesLeftoverTemp checks that a loader removes a
// temporary file another write left.
func TestLoadOrCreateTagKeyRemovesLeftoverTemp(t *testing.T) {
	dir := t.TempDir()
	leftover := filepath.Join(dir, ".dialer-tag.key.0123abcd.tmp")
	if err := os.WriteFile(leftover, []byte("x"), 0o600); err != nil {
		t.Fatalf("write the leftover: %v", err)
	}
	if _, err := loadOrCreateTagKey(dir); err != nil {
		t.Fatalf("load the tag key: %v", err)
	}
	if _, err := os.Stat(leftover); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the leftover was not removed: %v", err)
	}
}
