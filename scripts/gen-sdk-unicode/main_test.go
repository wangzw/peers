package main

import (
	"fmt"
	"regexp"
	"strconv"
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

// TestLowercaseMappingIsTheSimpleLowercase checks that the mapping pairs are
// exactly Go's simple lowercase of every code point that has one, in ascending
// order, and that both renderers write them.
func TestLowercaseMappingIsTheSimpleLowercase(t *testing.T) {
	pairs := lowercasePairs()
	if len(pairs) == 0 {
		t.Fatal("no lowercase pairs")
	}
	want := 0
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if unicode.ToLower(r) != r {
			want++
		}
	}
	if len(pairs) != want {
		t.Fatalf("%d pairs, want %d", len(pairs), want)
	}
	for i, p := range pairs {
		if p.to != unicode.ToLower(p.from) || p.from == p.to {
			t.Fatalf("pair %d: U+%04X -> U+%04X, want U+%04X", i, p.from, p.to, unicode.ToLower(p.from))
		}
		if i > 0 && p.from <= pairs[i-1].from {
			t.Fatalf("pair %d is not ascending: U+%04X after U+%04X", i, p.from, pairs[i-1].from)
		}
	}
	ts := tables()
	build(ts)
	python, err := render(ts, renderPython)
	if err != nil {
		t.Fatalf("renderPython: %v", err)
	}
	if !strings.Contains(python, "LOWERCASE = (") {
		t.Fatalf("Python output lacks the lowercase mapping")
	}
	typescript, err := render(ts, renderTypeScript)
	if err != nil {
		t.Fatalf("renderTypeScript: %v", err)
	}
	if !strings.Contains(typescript, "export const lower: readonly number[] = [") {
		t.Fatalf("TypeScript output lacks the lowercase mapping")
	}
}

func typescriptTables(t *testing.T) map[string][]cpRange {
	t.Helper()
	ts := tables()
	build(ts)
	out, err := render(ts, renderTypeScript)
	if err != nil {
		t.Fatalf("renderTypeScript: %v", err)
	}
	got, err := parseTypeScriptTables(out)
	if err != nil {
		t.Fatalf("parseTypeScriptTables: %v", err)
	}
	return got
}

func parseTypeScriptTables(out string) (map[string][]cpRange, error) {
	block := regexp.MustCompile(`(?s)export const (\w+): readonly number\[\] = \[\n(.*?)\n\];`)
	number := regexp.MustCompile(`0x[0-9A-Fa-f]+`)
	tables := make(map[string][]cpRange)
	for _, m := range block.FindAllStringSubmatch(out, -1) {
		fields := number.FindAllString(m[2], -1)
		if len(fields)%2 != 0 {
			return nil, fmt.Errorf("%s: odd number of code points", m[1])
		}
		ranges := make([]cpRange, 0, len(fields)/2)
		for i := 0; i < len(fields); i += 2 {
			lo, err := strconv.ParseUint(fields[i][2:], 16, 32)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", m[1], err)
			}
			hi, err := strconv.ParseUint(fields[i+1][2:], 16, 32)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", m[1], err)
			}
			ranges = append(ranges, cpRange{lo: rune(lo), hi: rune(hi)})
		}
		tables[m[1]] = ranges
	}
	return tables, nil
}

// TestTypeScriptWriterNamesSampleCodePoints checks the generated module's
// membership for one sample of each class, so the writer cannot emit a
// well-formed file that says the wrong thing.
func TestTypeScriptWriterNamesSampleCodePoints(t *testing.T) {
	got := typescriptTables(t)
	cases := []struct {
		table string
		r     rune
		want  bool
	}{
		{"space", 0x0085, true},
		{"cf", 0x200B, true},
		{"cf", 0xFEFF, true},
		{"lowerChanges", 0x0130, true},
		{"print", 0x00AD, false},
	}
	for _, c := range cases {
		ranges, ok := got[c.table]
		if !ok {
			t.Fatalf("generated module has no %s array", c.table)
		}
		if has := contains(ranges, c.r); has != c.want {
			t.Fatalf("%s: U+%04X membership %v, want %v", c.table, c.r, has, c.want)
		}
	}
}

// TestTypeScriptEveryCodePointMatchesTheGoPredicate checks the parsed arrays
// against every code point, so the TypeScript module and the Broker never
// disagree about a character class.
func TestTypeScriptEveryCodePointMatchesTheGoPredicate(t *testing.T) {
	got := typescriptTables(t)
	for _, tab := range tables() {
		ranges, ok := got[tab.tsName]
		if !ok {
			t.Fatalf("generated module has no %s array", tab.tsName)
		}
		for r := rune(0); r <= utf8.MaxRune; r++ {
			if has, want := contains(ranges, r), tab.pred(r); has != want {
				t.Fatalf("%s: code point U+%04X: module membership %v, predicate %v", tab.tsName, r, has, want)
			}
		}
	}
}

// TestTypeScriptTwoRunsAreIdentical checks that the TypeScript output is
// deterministic, so gen-check compares bytes rather than a semantic
// equivalent.
func TestTypeScriptTwoRunsAreIdentical(t *testing.T) {
	ts := tables()
	build(ts)
	first, err := render(ts, renderTypeScript)
	if err != nil {
		t.Fatalf("renderTypeScript: %v", err)
	}
	second, err := render(ts, renderTypeScript)
	if err != nil {
		t.Fatalf("renderTypeScript: %v", err)
	}
	if first != second {
		t.Fatalf("two runs differ")
	}
}

// TestTypeScriptHeaderNamesUnicodeVersionAndCommand checks the TypeScript
// header's version and command, which tie the committed file to its source.
func TestTypeScriptHeaderNamesUnicodeVersionAndCommand(t *testing.T) {
	ts := tables()
	build(ts)
	out, err := render(ts, renderTypeScript)
	if err != nil {
		t.Fatalf("renderTypeScript: %v", err)
	}
	for _, want := range []string{
		"Unicode version: " + unicode.Version,
		"go run ./scripts/gen-sdk-unicode -typescript sdk/typescript/src/unicodeTables.ts",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("header does not contain %q", want)
		}
	}
}

// TestLineAndParagraphSeparatorTables checks that the Zl and Zp tables hold
// exactly U+2028 and U+2029, and that both files render them.
func TestLineAndParagraphSeparatorTables(t *testing.T) {
	want := map[string]cpRange{
		"LINE_SEPARATOR":      {lo: 0x2028, hi: 0x2028},
		"PARAGRAPH_SEPARATOR": {lo: 0x2029, hi: 0x2029},
	}
	ts := tables()
	build(ts)
	seen := map[string]bool{}
	for _, tab := range ts {
		r, ok := want[tab.name]
		if !ok {
			continue
		}
		seen[tab.name] = true
		if len(tab.ranges) != 1 || tab.ranges[0] != r {
			t.Errorf("%s ranges = %v, want [%+v]", tab.name, tab.ranges, r)
		}
	}
	for name := range want {
		if !seen[name] {
			t.Errorf("no %s table", name)
		}
	}

	// The TypeScript module's arrays hold the same ranges.
	generated := typescriptTables(t)
	for tsName, r := range map[string]cpRange{"zl": want["LINE_SEPARATOR"], "zp": want["PARAGRAPH_SEPARATOR"]} {
		ranges, ok := generated[tsName]
		if !ok {
			t.Fatalf("generated module has no %s array", tsName)
		}
		if len(ranges) != 1 || ranges[0] != r {
			t.Errorf("%s ranges = %v, want [%+v]", tsName, ranges, r)
		}
	}

	// The Python module renders both tables.
	out, err := render(ts, renderPython)
	if err != nil {
		t.Fatalf("renderPython: %v", err)
	}
	for _, fragment := range []string{
		"LINE_SEPARATOR = (", "(0x002028, 0x002028)",
		"PARAGRAPH_SEPARATOR = (", "(0x002029, 0x002029)",
	} {
		if !strings.Contains(out, fragment) {
			t.Errorf("Python output lacks %q", fragment)
		}
	}
}
