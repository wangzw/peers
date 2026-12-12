package main

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// TestEveryCodePointMatchesTheGoPredicate checks that membership in each
// emitted set equals the Go predicate for every code point, so the SDKs can
// never disagree with the Broker about a character class.
func TestEveryCodePointMatchesTheGoPredicate(t *testing.T) {
	ts := tables()
	build(ts)
	for _, tab := range ts {
		for r := rune(0); r <= utf8.MaxRune; r++ {
			if got, want := contains(tab.ranges, r), tab.pred(r); got != want {
				t.Fatalf("%s: code point U+%04X: table membership %v, predicate %v", tab.name, r, got, want)
			}
		}
	}
}

// TestRangesAreSortedDisjointAndMerged checks the shape of every set: ranges
// ascend, do not overlap, and are merged so that two adjacent accepted code
// points never start a new range.
func TestRangesAreSortedDisjointAndMerged(t *testing.T) {
	ts := tables()
	build(ts)
	for _, tab := range ts {
		if len(tab.ranges) == 0 {
			t.Fatalf("%s: no ranges", tab.name)
		}
		for i, r := range tab.ranges {
			if r.lo > r.hi {
				t.Fatalf("%s: range %d is inverted: %U..%U", tab.name, i, r.lo, r.hi)
			}
			if i == 0 {
				continue
			}
			prev := tab.ranges[i-1]
			if r.lo <= prev.hi {
				t.Fatalf("%s: range %d overlaps or is unsorted: %U..%U after %U..%U", tab.name, i, r.lo, r.hi, prev.lo, prev.hi)
			}
			if r.lo == prev.hi+1 {
				t.Fatalf("%s: ranges %d and %d are adjacent and not merged: %U..%U, %U..%U", tab.name, i-1, i, prev.lo, prev.hi, r.lo, r.hi)
			}
		}
	}
}

// TestTwoRunsAreIdentical checks that the output is deterministic, so gen-check
// compares bytes rather than a semantic equivalent.
func TestTwoRunsAreIdentical(t *testing.T) {
	render := func() string {
		ts := tables()
		build(ts)
		var b strings.Builder
		if err := renderPython(&b, ts); err != nil {
			t.Fatalf("renderPython: %v", err)
		}
		return b.String()
	}
	if first, second := render(), render(); first != second {
		t.Fatalf("two runs differ")
	}
}

// TestHeaderNamesUnicodeVersionAndCommand checks that the header carries the
// toolchain's Unicode version and the command, which is what ties the committed
// file to the tables it was generated from.
func TestHeaderNamesUnicodeVersionAndCommand(t *testing.T) {
	ts := tables()
	build(ts)
	var b strings.Builder
	if err := renderPython(&b, ts); err != nil {
		t.Fatalf("renderPython: %v", err)
	}
	out := b.String()
	for _, want := range []string{
		"Unicode version: " + unicode.Version,
		"go run ./scripts/gen-sdk-unicode -python sdk/python/src/peers/_unicode_tables.py",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("header does not contain %q", want)
		}
	}
}
