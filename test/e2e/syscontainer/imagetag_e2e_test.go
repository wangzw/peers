//go:build e2e

package syscontainer

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSystemImageTagCoversCopiedFiles checks that the tag covers the files the
// Dockerfile copies as well as the Dockerfile and the base image, so editing
// one of them rebuilds the image instead of reusing a stale one. It reads
// files only and needs no docker.
func TestSystemImageTagCoversCopiedFiles(t *testing.T) {
	dir := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}

	const dockerfile = "FROM base\nCOPY claude /usr/local/bin/claude\n"
	write("Dockerfile", dockerfile)
	write("claude", "#!/bin/sh\nexit 0\n")

	first, err := systemImageTagFor("base", dir, false)
	if err != nil {
		t.Fatalf("systemImageTagFor: %v", err)
	}
	if !strings.HasPrefix(first, "peers-e2e-system:") {
		t.Fatalf("tag = %q, want the peers-e2e-system prefix", first)
	}

	write("claude", "#!/bin/sh\nexit 2\n")
	second, err := systemImageTagFor("base", dir, false)
	if err != nil {
		t.Fatalf("systemImageTagFor: %v", err)
	}
	if second == first {
		t.Fatalf("changing a copied file left the tag %q unchanged", first)
	}

	write("Dockerfile", dockerfile+"RUN true\n")
	third, err := systemImageTagFor("base", dir, false)
	if err != nil {
		t.Fatalf("systemImageTagFor: %v", err)
	}
	if third == second {
		t.Fatalf("changing the Dockerfile left the tag %q unchanged", second)
	}

	fourth, err := systemImageTagFor("other-base", dir, false)
	if err != nil {
		t.Fatalf("systemImageTagFor: %v", err)
	}
	if fourth == third {
		t.Fatalf("changing the base image left the tag %q unchanged", third)
	}

	// The image built without the relay account has its own tag and prefix, so
	// a run that needs the account and one that tests creating it never share
	// an image.
	bare, err := systemImageTagFor("other-base", dir, true)
	if err != nil {
		t.Fatalf("systemImageTagFor(bare): %v", err)
	}
	if bare == fourth {
		t.Fatalf("the image without the relay account shares the tag %q", fourth)
	}
	if !strings.HasPrefix(bare, "peers-e2e-system-bare:") {
		t.Fatalf("the image without the relay account has tag %q, want the bare prefix", bare)
	}
}
