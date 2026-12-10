package main

import (
	"fmt"
	"sort"
	"strings"
)

// Round selects the test round an entry runs in.
type Round int

const (
	// UnitRound is the unit and testenv round that make test runs.
	UnitRound Round = iota
	// E2ERound is the Linux end-to-end round that make e2e runs.
	E2ERound
)

// Suggestion accumulates a scope file: the header, a full line or a none line,
// unit and e2e entries, and comment lines. Entries carry their reasons as
// trailing comments.
type Suggestion struct {
	base, head string
	full       []string
	none       bool
	entries    map[entryKey]*entry
	comments   []string
}

type entryKey struct {
	round Round
	pkg   string
}

type entry struct {
	whole   bool
	reasons []string
	tests   map[string][]string
}

// newSuggestion returns an empty suggestion for the given revisions.
func newSuggestion(base, head string) *Suggestion {
	return &Suggestion{base: base, head: head, entries: map[entryKey]*entry{}}
}

// addFull records that the scope needs the full suite for reason.
func (s *Suggestion) addFull(reason string) {
	s.full = appendUnique(s.full, reason)
}

// markNoneIfEmpty records that the scope names no test, when nothing forces
// full and no entry was added.
func (s *Suggestion) markNoneIfEmpty() {
	if len(s.full) == 0 && len(s.entries) == 0 {
		s.none = true
	}
}

// addPackage adds a whole-package entry, absorbing any named entries of the
// same package and round and keeping their reasons.
func (s *Suggestion) addPackage(round Round, pkg, reason string) {
	e := s.entry(round, pkg)
	e.whole = true
	e.reasons = appendUnique(e.reasons, reason)
	for _, rs := range e.tests {
		for _, r := range rs {
			e.reasons = appendUnique(e.reasons, r)
		}
	}
	e.tests = map[string][]string{}
}

// addTest adds a named test entry, or one more reason to a whole-package entry.
func (s *Suggestion) addTest(round Round, pkg, name, reason string) {
	e := s.entry(round, pkg)
	if e.whole {
		e.reasons = appendUnique(e.reasons, reason)
		return
	}
	e.tests[name] = appendUnique(e.tests[name], reason)
}

// addComment adds a comment line, without its leading "# ".
func (s *Suggestion) addComment(text string) {
	if text != "" {
		s.comments = append(s.comments, text)
	}
}

// entry returns the entry of a package and round, creating it when absent.
func (s *Suggestion) entry(round Round, pkg string) *entry {
	k := entryKey{round: round, pkg: pkg}
	e := s.entries[k]
	if e == nil {
		e = &entry{tests: map[string][]string{}}
		s.entries[k] = e
	}
	return e
}

// Format returns the scope file text. A full result is the header and the full
// line only; a none result is the header, the none line and the comment lines;
// otherwise the header is followed by the unit entries, the e2e entries and the
// comment lines, each sorted.
func (s *Suggestion) Format() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# scope-suggest -base %s -head %s\n", s.base, s.head)
	if len(s.full) > 0 {
		fmt.Fprintf(&b, "full # %s\n", strings.Join(sortedUnique(s.full), "; "))
		return b.String()
	}
	if s.none {
		b.WriteString("none\n")
		for _, c := range sortedUnique(s.comments) {
			fmt.Fprintf(&b, "# %s\n", c)
		}
		return b.String()
	}

	keys := make([]entryKey, 0, len(s.entries))
	for k := range s.entries {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].round != keys[j].round {
			return keys[i].round < keys[j].round
		}
		return keys[i].pkg < keys[j].pkg
	})
	for _, k := range keys {
		e := s.entries[k]
		keyword := "unit"
		if k.round == E2ERound {
			keyword = "e2e"
		}
		if e.whole {
			b.WriteString(formatEntry(keyword, k.pkg, nil, e.reasons))
			continue
		}
		names := make([]string, 0, len(e.tests))
		for name := range e.tests {
			names = append(names, name)
		}
		for _, name := range sortedUnique(names) {
			b.WriteString(formatEntry(keyword, k.pkg, []string{name}, e.tests[name]))
		}
	}

	for _, c := range sortedUnique(s.comments) {
		fmt.Fprintf(&b, "# %s\n", c)
	}
	return b.String()
}

// formatEntry returns one entry line with its reasons as a trailing comment.
func formatEntry(keyword, pkg string, names, reasons []string) string {
	fields := append([]string{keyword, pkg}, names...)
	line := strings.Join(fields, " ")
	if rs := sortedUnique(reasons); len(rs) > 0 {
		line += " # " + strings.Join(rs, "; ")
	}
	return line + "\n"
}

// appendUnique appends s when it is not already present.
func appendUnique(list []string, s string) []string {
	for _, existing := range list {
		if existing == s {
			return list
		}
	}
	return append(list, s)
}

// sortedUnique returns items deduplicated and sorted.
func sortedUnique(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for _, s := range items {
		seen[s] = true
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
