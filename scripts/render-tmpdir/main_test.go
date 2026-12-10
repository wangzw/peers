package main

import (
	"strings"
	"testing"
)

// TestLimits checks the socket suffix and the path limit it is measured
// against, the numbers shared with peerstest.
func TestLimits(t *testing.T) {
	if maxSocketPath != 103 {
		t.Errorf("maxSocketPath = %d, want 103", maxSocketPath)
	}
	if got := len(socketSuffix); got != 45 {
		t.Errorf("len(socketSuffix) = %d, want 45", got)
	}
}

// TestSocketFits checks the boundary of the browser socket path limit,
// including a trailing separator on the directory.
func TestSocketFits(t *testing.T) {
	longest := maxSocketPath - len(socketSuffix)
	cases := []struct {
		dir  string
		want bool
	}{
		{"/tmp", true},
		{strings.Repeat("d", longest), true},
		{strings.Repeat("d", longest+1), false},
		{strings.Repeat("d", longest) + "/", true},
		{strings.Repeat("d", longest+1) + "/", false},
	}
	for _, c := range cases {
		if got := socketFits(c.dir); got != c.want {
			t.Errorf("socketFits(%d bytes) = %v, want %v", len(c.dir), got, c.want)
		}
	}
}

// TestRootFitsReservesCreatedDirectory checks that a fallback root is accepted
// only when the directory tempdir-run creates below it still fits.
func TestRootFitsReservesCreatedDirectory(t *testing.T) {
	longest := maxSocketPath - len(socketSuffix) - createdLen
	if !rootFits(strings.Repeat("r", longest)) {
		t.Errorf("rootFits(%d bytes) = false, want true", longest)
	}
	if rootFits(strings.Repeat("r", longest+1)) {
		t.Errorf("rootFits(%d bytes) = true, want false", longest+1)
	}
}

// TestChooseFallback checks that a long TMPDIR selects the first fallback
// root and a short one keeps TMPDIR unchanged.
func TestChooseFallback(t *testing.T) {
	short := "/tmp"
	long := strings.Repeat("x", maxSocketPath)
	cases := []struct {
		name  string
		tmp   string
		roots []string
		want  string
	}{
		{"short TMPDIR", short, []string{"/var/empty", "/tmp"}, ""},
		{"long TMPDIR takes the first root", long, []string{"/var/empty", "/tmp"}, "/var/empty"},
		{"long TMPDIR skips a root that does not fit", long, []string{long, "/tmp"}, "/tmp"},
	}
	for _, c := range cases {
		got, err := choose(c.tmp, c.roots)
		if err != nil {
			t.Errorf("%s: choose: %v", c.name, err)
			continue
		}
		if got != c.want {
			t.Errorf("%s: choose = %q, want %q", c.name, got, c.want)
		}
	}
}

// TestFallbackRoots checks that the gate's system temporary directory is tried
// before /tmp and that an unset variable leaves only /tmp.
func TestFallbackRoots(t *testing.T) {
	t.Setenv("PEERS_TEST_SYSTEM_TMPDIR", "")
	if got := fallbackRoots(); len(got) != 1 || got[0] != defaultTmpdir {
		t.Errorf("fallbackRoots() = %q, want [%q]", got, defaultTmpdir)
	}
	t.Setenv("PEERS_TEST_SYSTEM_TMPDIR", "/var/tmp")
	want := []string{"/var/tmp", defaultTmpdir}
	if got := fallbackRoots(); len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("fallbackRoots() = %q, want %q", got, want)
	}
}

// TestChooseNoRootFits checks that choose reports an error when neither TMPDIR
// nor any fallback root leaves room for the socket.
func TestChooseNoRootFits(t *testing.T) {
	long := strings.Repeat("x", maxSocketPath)
	if root, err := choose(long, []string{long, long}); err == nil {
		t.Fatalf("choose = %q, want an error", root)
	}
}
