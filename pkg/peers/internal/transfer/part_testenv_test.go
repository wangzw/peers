//go:build peers_testenv

package transfer

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestTestHooksUnset checks the hooks' reading when unset or non-numeric.
func TestTestHooksUnset(t *testing.T) {
	t.Setenv("PEERS_TEST_FILE_LINK_AT_PUBLISH", "")
	if _, ok := testLinkAtPublish(); ok {
		t.Fatal("an empty link hook reported a value")
	}
	t.Setenv("PEERS_TEST_FILE_NO_SPACE_AFTER", "")
	if _, ok := testNoSpaceAfter(); ok {
		t.Fatal("an empty space hook reported a value")
	}
	t.Setenv("PEERS_TEST_FILE_NO_SPACE_AFTER", "many")
	if _, ok := testNoSpaceAfter(); ok {
		t.Fatal("a non-numeric space hook reported a value")
	}
}

// TestPartLinkAtPublish checks that a link planted at the first published
// name is neither followed nor changed.
func TestPartLinkAtPublish(t *testing.T) {
	d := testReceiveDir(t)
	target := filepath.Join(t.TempDir(), "target")
	if err := os.WriteFile(target, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write target: %v", err)
	}
	t.Setenv("PEERS_TEST_FILE_LINK_AT_PUBLISH", target)
	p := createTestPart(t, d, 3)
	if err := p.WriteAt(0, []byte("abc")); err != nil {
		t.Fatalf("WriteAt: %v", err)
	}
	published, err := p.Finish(sumHex([]byte("abc")))
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	entries, err := os.ReadDir(d.Path())
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	var links, files int
	for _, e := range entries {
		if e.Type()&os.ModeSymlink != 0 {
			links++
			got, err := os.Readlink(filepath.Join(d.Path(), e.Name()))
			if err != nil {
				t.Fatalf("readlink: %v", err)
			}
			if got != target {
				t.Fatalf("planted link points to %q, want %q", got, target)
			}
			continue
		}
		files++
	}
	if links != 1 || files != 1 {
		t.Fatalf("directory holds %d links and %d files, want one of each", links, files)
	}
	if info, err := os.Lstat(published); err != nil || info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("published file is a symbolic link: %v", err)
	}
	content, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read target: %v", err)
	}
	if !bytes.Equal(content, []byte("keep")) {
		t.Fatalf("target content = %q, want unchanged", content)
	}
}

// TestPartNoSpaceAfter checks that writes fail with ErrNoSpace once the hook's
// byte count is reached.
func TestPartNoSpaceAfter(t *testing.T) {
	d := testReceiveDir(t)
	t.Setenv("PEERS_TEST_FILE_NO_SPACE_AFTER", "100")
	p := createTestPart(t, d, 1000)
	defer func() { _ = p.Abort() }()
	if err := p.WriteAt(0, bytes.Repeat([]byte("x"), 50)); err != nil {
		t.Fatalf("WriteAt(50 bytes) = %v, want success", err)
	}
	if err := p.WriteAt(50, bytes.Repeat([]byte("x"), 60)); !errors.Is(err, ErrNoSpace) {
		t.Fatalf("WriteAt past the hook = %v, want ErrNoSpace", err)
	}
	if p.Verified() != 50 {
		t.Fatalf("Verified = %d, want 50", p.Verified())
	}
}
