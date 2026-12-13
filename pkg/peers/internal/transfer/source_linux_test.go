//go:build linux

package transfer

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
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

// TestSourceLinuxFIFONotOpened checks that refusing a FIFO does not open it for
// reading: a writer blocked opening it for writing stays blocked.
func TestSourceLinuxFIFONotOpened(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	writerDone := make(chan struct{})
	go func() {
		f, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err == nil {
			_ = f.Close()
		}
		close(writerDone)
	}()
	time.Sleep(100 * time.Millisecond)

	_, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: fifo})
	if err == nil || !strings.Contains(err.Error(), "is a FIFO") {
		t.Fatalf("error = %v, want the FIFO text", err)
	}
	select {
	case <-writerDone:
		t.Fatal("the blocked writer was released by OpenSource")
	case <-time.After(time.Second):
	}

	reader, rerr := os.OpenFile(fifo, os.O_RDONLY, 0)
	if rerr != nil {
		t.Fatal(rerr)
	}
	<-writerDone
	_ = reader.Close()
}

// TestSourceLinuxSymlinkChainTooManyLinks checks that a chain of 41 symbolic
// links fails the open with the kernel's ELOOP text.
func TestSourceLinuxSymlinkChainTooManyLinks(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	prev := target
	for i := 0; i < 41; i++ {
		link := filepath.Join(dir, fmt.Sprintf("link%02d", i))
		if err := os.Symlink(prev, link); err != nil {
			t.Fatal(err)
		}
		prev = link
	}
	_, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: prev})
	if err == nil || !strings.Contains(err.Error(), "too many levels of symbolic links") {
		t.Fatalf("error = %v, want the kernel's ELOOP text", err)
	}
}

// TestSourceLinuxSymlinkToFIFONotOpened checks that a symbolic link to a FIFO
// is refused without opening the FIFO: a blocked writer stays blocked.
func TestSourceLinuxSymlinkToFIFONotOpened(t *testing.T) {
	dir := t.TempDir()
	fifo := filepath.Join(dir, "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(fifo, link); err != nil {
		t.Fatal(err)
	}
	writerDone := make(chan struct{})
	go func() {
		f, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err == nil {
			_ = f.Close()
		}
		close(writerDone)
	}()
	time.Sleep(100 * time.Millisecond)

	_, err := OpenSource(context.Background(), Policy{}, SourceRequest{Path: link})
	if err == nil || !strings.Contains(err.Error(), "is a FIFO") {
		t.Fatalf("error = %v, want the FIFO text", err)
	}
	select {
	case <-writerDone:
		t.Fatal("the blocked writer was released by OpenSource")
	case <-time.After(time.Second):
	}

	reader, rerr := os.OpenFile(fifo, os.O_RDONLY, 0)
	if rerr != nil {
		t.Fatal(rerr)
	}
	<-writerDone
	_ = reader.Close()
}

// TestSourceLinuxDeletedSuffix checks that the suffix is stripped only from an
// unlinked file and not from a live file whose name ends in it.
func TestSourceLinuxDeletedSuffix(t *testing.T) {
	dir := t.TempDir()
	live := filepath.Join(dir, "x (deleted)")
	if err := os.WriteFile(live, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(live)
	if err != nil {
		t.Fatal(err)
	}
	got, err := descriptorPath(f)
	_ = f.Close()
	if err != nil || got != live {
		t.Fatalf("live descriptorPath = (%q, %v), want %q", got, err, live)
	}

	gone := filepath.Join(dir, "gone")
	if err := os.WriteFile(gone, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	g, err := os.Open(gone)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(gone); err != nil {
		t.Fatal(err)
	}
	got, err = descriptorPath(g)
	_ = g.Close()
	if err != nil || got != gone {
		t.Fatalf("deleted descriptorPath = (%q, %v), want %q", got, err, gone)
	}
}

// TestSourceSpecialKind checks the kinds an unopenable path is classified as.
func TestSourceSpecialKind(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "fifo")
	if err := unix.Mkfifo(fifo, 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		path string
		want string
	}{
		{fifo, "FIFO"},
		{"/dev/null", "device"},
		{t.TempDir(), ""},
	}
	for _, tc := range cases {
		if got := specialKind(tc.path); got != tc.want {
			t.Errorf("specialKind(%q) = %q, want %q", tc.path, got, tc.want)
		}
	}
}
