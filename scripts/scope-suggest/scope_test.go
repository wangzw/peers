package main

import (
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// testName matches an I1 test name.
var testName = regexp.MustCompile(`^Test[A-Za-z0-9_]*$`)

// TestScopeLinesParseUnderFormat checks that every non-comment line the writer
// emits follows I1: a keyword, a ./ package without ..., a legal test name, and
// at most one trailing comment.
func TestScopeLinesParseUnderFormat(t *testing.T) {
	s := newSuggestion("aaaa", "bbbb")
	s.addPackage(UnitRound, "./internal/config", "changed package")
	s.addTest(E2ERound, "./test/e2e/system", "TestREQBrokerConfig009_X", "requirement REQ-broker-config-009")
	s.addComment("no rule maps README.md")
	for _, line := range strings.Split(strings.TrimSuffix(s.Format(), "\n"), "\n") {
		if strings.HasPrefix(line, "# ") {
			continue
		}
		entry, _, _ := strings.Cut(line, " #")
		fields := strings.Fields(entry)
		if len(fields) < 2 {
			t.Fatalf("line %q has too few fields", line)
		}
		switch fields[0] {
		case "unit", "e2e":
			if !strings.HasPrefix(fields[1], "./") || strings.Contains(fields[1], "...") {
				t.Fatalf("line %q has a bad package", line)
			}
			for _, name := range fields[2:] {
				if !testName.MatchString(name) {
					t.Fatalf("line %q has a bad test name %q", line, name)
				}
			}
		case "full", "none":
		default:
			t.Fatalf("line %q has an unknown keyword", line)
		}
		if strings.Count(line, " #") > 1 {
			t.Fatalf("line %q has more than one comment", line)
		}
	}
}

// TestWriterJoinsReasons checks that two reasons for one test share one line.
func TestWriterJoinsReasons(t *testing.T) {
	s := newSuggestion("a", "b")
	s.addTest(E2ERound, "./test/e2e", "TestX", "first")
	s.addTest(E2ERound, "./test/e2e", "TestX", "second")
	want := "# scope-suggest -base a -head b\ne2e ./test/e2e TestX # first; second\n"
	if got := s.Format(); got != want {
		t.Fatalf("Format = %q, want %q", got, want)
	}
}

// TestWriterWholeAbsorbsNamed checks that a whole-package entry replaces the
// named entries of its package and keeps their reasons.
func TestWriterWholeAbsorbsNamed(t *testing.T) {
	s := newSuggestion("a", "b")
	s.addTest(UnitRound, "./internal/config", "TestOne", "named reason")
	s.addPackage(UnitRound, "./internal/config", "whole reason")
	want := "# scope-suggest -base a -head b\nunit ./internal/config # named reason; whole reason\n"
	if got := s.Format(); got != want {
		t.Fatalf("Format = %q, want %q", got, want)
	}
}

// TestWriterFullHasNoOtherEntry checks that a full result is the header and the
// full line only.
func TestWriterFullHasNoOtherEntry(t *testing.T) {
	s := newSuggestion("a", "b")
	s.addPackage(UnitRound, "./internal/config", "changed package")
	s.addFull("Makefile matches Makefile")
	lines := strings.Split(strings.TrimSuffix(s.Format(), "\n"), "\n")
	want := []string{
		"# scope-suggest -base a -head b",
		"full # Makefile matches Makefile",
	}
	if !reflect.DeepEqual(lines, want) {
		t.Fatalf("lines = %q, want %q", lines, want)
	}
}

// TestWriterNoneWhenEmpty checks that a scope that names no test is one none
// line followed by its reasons as comments.
func TestWriterNoneWhenEmpty(t *testing.T) {
	s := newSuggestion("a", "b")
	s.addComment("docs-check: docs/x.md")
	s.markNoneIfEmpty()
	want := "# scope-suggest -base a -head b\nnone\n# docs-check: docs/x.md\n"
	if got := s.Format(); got != want {
		t.Fatalf("Format = %q, want %q", got, want)
	}
}

// TestWriterNoneNotWithEntry checks that an entry suppresses the none line.
func TestWriterNoneNotWithEntry(t *testing.T) {
	s := newSuggestion("a", "b")
	s.addTest(UnitRound, "./pkg/a", "TestA", "reason")
	s.markNoneIfEmpty()
	if got := s.Format(); strings.Contains(got, "none") {
		t.Fatalf("none line with an entry:\n%s", got)
	}
}

// TestWriterOrderIsStable checks that inputs added in a different order give
// byte-identical output.
func TestWriterOrderIsStable(t *testing.T) {
	first := newSuggestion("a", "b")
	first.addTest(E2ERound, "./test/e2e/system", "TestB", "r2")
	first.addTest(E2ERound, "./test/e2e", "TestA", "r1")
	first.addTest(UnitRound, "./internal/link", "TestL", "r3")
	first.addComment("z comment")
	first.addComment("a comment")

	second := newSuggestion("a", "b")
	second.addComment("a comment")
	second.addTest(UnitRound, "./internal/link", "TestL", "r3")
	second.addTest(E2ERound, "./test/e2e", "TestA", "r1")
	second.addTest(E2ERound, "./test/e2e/system", "TestB", "r2")
	second.addComment("z comment")

	if first.Format() != second.Format() {
		t.Fatalf("order changes output:\n%s\n---\n%s", first.Format(), second.Format())
	}
}
