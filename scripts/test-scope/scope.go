// Package main implements test-scope, which reads a scope file (I1 of the
// scoped train gate), checks it against the packages and tests the go tool
// reports, plans the go test invocations it selects, and runs them.
//
// A scope file is a UTF-8 text file with one entry per line. Blank lines and
// lines whose first non-space character is "#" are comments, and text after
// " #" on an entry line is a comment too. The entries are:
//
//	full                                  # reasons
//	none                                  # no test needed
//	unit <package> [<TestName> ...]
//	e2e <package> [<TestName> ...]
//
// <package> is a module-relative package path starting with "./" (as go test
// takes it), without "...", except the single entry "unit ./...", which means
// every package of the unit and testenv rounds as make test runs them.
// <TestName> is a top-level test function name (^Test[A-Za-z0-9_]*$); subtests
// are not selectable. The same package may appear on several lines and the
// union runs; a whole-package unit entry absorbs named entries of the same
// package, while a named e2e test of a package also run whole stays selected so
// it runs even when the full tier lists it.
//
// "full" alone refuses the file: a segment that needs the full suite runs
// make check instead. "none" alone, comments aside, means the segment needs no
// unit or e2e test beyond the static gates: the runner says so in one line and
// runs nothing. Combining "none" with any other entry, "full" included, is an
// error.
package main

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// Round is one test round a scope selects.
type Round int

const (
	// RoundUnit is the unit round make test runs with -race.
	RoundUnit Round = iota
	// RoundTestenv is the peers_testenv round make test runs with -tags.
	RoundTestenv
	// RoundE2E is the end-to-end round make e2e runs.
	RoundE2E
)

func (r Round) String() string {
	switch r {
	case RoundUnit:
		return "unit"
	case RoundTestenv:
		return "testenv"
	case RoundE2E:
		return "e2e"
	}
	return "unknown"
}

// testName matches the top-level test names a scope may select.
var testNamePattern = regexp.MustCompile(`^Test[A-Za-z0-9_]*$`)

// entry is one parsed line of a scope file.
type entry struct {
	line  int
	full  bool
	none  bool
	round Round
	pkg   string
	names []string
}

// pkgNames is one validated entry after resolution: a package and the names it
// listed (empty for a whole-package entry).
type pkgNames struct {
	pkg   string
	names []string
}

// unitTestNames holds one package's top-level test names split by the build
// condition that makes them available: plain names run under no tag, tagged
// names only under peers_testenv.
type unitTestNames struct {
	plain  map[string]bool
	tagged map[string]bool
}

// hookSet is every hook test make test's testenv round would run.
type hookSet struct {
	packages []string
	names    []string
}

// lister resolves the packages and test names a scope may name. Its methods
// return "./"-relative package spellings, as a scope writes them.
type lister interface {
	// unitPackages returns every package the unit and testenv rounds can name.
	unitPackages() ([]string, error)
	// unitTests returns pkg's top-level test names, split by build condition.
	unitTests(pkg string) (unitTestNames, error)
	// hookTests returns every hook package and hook test name, for unit ./...
	hookTests() (hookSet, error)
	// e2ePackages returns every package under ./test/e2e/... built with the
	// e2e tag on Linux.
	e2ePackages() ([]string, error)
	// e2eTests returns pkg's top-level test names built with the e2e tag.
	e2eTests(pkg string) ([]string, error)
	// importPath returns the import path a "./"-relative package spelling names,
	// which is what go test reports in its events.
	importPath(spelling string) (string, error)
}

// checkedScope is a scope file that passed every check, merged into the set the
// unit, testenv and e2e rounds run.
type checkedScope struct {
	file string

	// none means the file's only entry is none: the segment needs no unit or
	// e2e test beyond the static gates.
	none bool

	unitAll   bool
	unitWhole []string            // packages run whole in the unit round
	unitNamed map[string][]string // package -> plain named tests for the unit round

	// unitWholeHasPlain reports, per whole package, whether its expectation
	// belongs to the unit round (it has plain tests, or no tests at all) rather
	// than the testenv round (its only tests need peers_testenv).
	unitWholeHasPlain map[string]bool

	testenvPkgs  []string            // packages whose hook tests run
	testenvNames []string            // every hook test name in those packages
	testenvNamed map[string][]string // package -> named tests valid only under peers_testenv

	e2eWhole []string
	e2eNamed map[string][]string

	// unitPlain is, per unit package in scope, the top-level names the unit
	// round's build sees. Planning uses it to report a same-name test of another
	// package an invocation will also run.
	unitPlain map[string]map[string]bool

	// e2eDeclared is, per e2e package in scope, its top-level test names.
	e2eDeclared map[string]map[string]bool

	// importOf maps a scope package spelling to the import path go test reports
	// in its events, which is what a testreport expectation must name.
	importOf map[string]string
}

// importPath returns the import path of a scope package for an expectation. A
// scope built without the map (a unit test fixture) falls back to the spelling.
func (cs *checkedScope) importPath(pkg string) string {
	if ip, ok := cs.importOf[pkg]; ok {
		return ip
	}
	return pkg
}

// parseScope splits data into entries and returns every syntax error, each
// written as "file:line: message".
func parseScope(file string, data []byte) ([]entry, []string) {
	var entries []entry
	var errs []string
	fail := func(line int, format string, args ...any) {
		errs = append(errs, fmt.Sprintf("%s:%d: %s", file, line, fmt.Sprintf(format, args...)))
	}
	for i, raw := range strings.Split(string(data), "\n") {
		line := i + 1
		if idx := strings.Index(raw, " #"); idx >= 0 {
			raw = raw[:idx]
		}
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		fields := strings.Fields(trimmed)
		switch fields[0] {
		case "full":
			if len(fields) != 1 {
				fail(line, "full takes no arguments (got %q)", trimmed)
				continue
			}
			entries = append(entries, entry{line: line, full: true})
		case "none":
			if len(fields) != 1 {
				fail(line, "none takes no arguments (got %q)", trimmed)
				continue
			}
			entries = append(entries, entry{line: line, none: true})
		case "unit", "e2e":
			round := RoundUnit
			if fields[0] == "e2e" {
				round = RoundE2E
			}
			if len(fields) < 2 {
				fail(line, "%s needs a package", fields[0])
				continue
			}
			pkg := fields[1]
			if !validPackage(round, pkg, fail, line) {
				continue
			}
			names := fields[2:]
			if pkg == "./..." && len(names) > 0 {
				fail(line, "unit ./... takes no test names (got %q)", strings.Join(names, " "))
				continue
			}
			ok := true
			for _, name := range names {
				if !testNamePattern.MatchString(name) {
					fail(line, "malformed test name %q", name)
					ok = false
				}
			}
			if !ok {
				continue
			}
			entries = append(entries, entry{line: line, round: round, pkg: pkg, names: names})
		default:
			fail(line, "unknown keyword %q", fields[0])
		}
	}
	if len(entries) > 1 {
		for _, e := range entries {
			if !e.none {
				continue
			}
			other := entries[0]
			if other.none {
				other = entries[1]
			}
			fail(e.line, "none must be the only entry in the scope file; line %d holds another entry", other.line)
			break
		}
	}
	if len(entries) == 0 && len(errs) == 0 {
		errs = append(errs, fmt.Sprintf("%s:1: empty scope file: no entry", file))
	}
	return entries, errs
}

// validPackage checks one entry's package spelling and reports the reason it is
// invalid.
func validPackage(round Round, pkg string, fail func(int, string, ...any), line int) bool {
	if round == RoundUnit && pkg == "./..." {
		return true
	}
	if !strings.HasPrefix(pkg, "./") {
		fail(line, "package %q must start with ./", pkg)
		return false
	}
	if strings.Contains(pkg, "...") {
		fail(line, "package %q may not use ...; only \"unit ./...\" is allowed", pkg)
		return false
	}
	return true
}

// newCheckedScope returns an empty checked scope with its maps ready.
func newCheckedScope(file string) *checkedScope {
	return &checkedScope{
		file:              file,
		unitNamed:         map[string][]string{},
		unitWholeHasPlain: map[string]bool{},
		testenvNamed:      map[string][]string{},
		e2eNamed:          map[string][]string{},
		unitPlain:         map[string]map[string]bool{},
		e2eDeclared:       map[string]map[string]bool{},
		importOf:          map[string]string{},
	}
}

// checkScope parses data and resolves every package and test name through l. It
// returns the merged scope, or every error joined in one slice, each written as
// "file:line: message". A "full" entry is refused with its line.
func checkScope(file string, data []byte, l lister) (*checkedScope, []string) {
	entries, errs := parseScope(file, data)
	if len(errs) > 0 {
		return nil, errs
	}

	cs := newCheckedScope(file)
	if len(entries) == 1 && entries[0].none {
		cs.none = true
		return cs, nil
	}
	fail := func(line int, format string, args ...any) {
		errs = append(errs, fmt.Sprintf("%s:%d: %s", file, line, fmt.Sprintf(format, args...)))
	}

	var haveUnit, haveE2E bool
	for _, e := range entries {
		switch e.round {
		case RoundUnit:
			haveUnit = true
		case RoundE2E:
			haveE2E = true
		}
	}

	var unitPkgs map[string]bool
	if haveUnit {
		ps, err := l.unitPackages()
		if err != nil {
			return nil, []string{fmt.Sprintf("%s: %v", file, err)}
		}
		unitPkgs = toSet(ps)
	}
	var e2ePkgs map[string]bool
	if haveE2E {
		ps, err := l.e2ePackages()
		if err != nil {
			return nil, []string{fmt.Sprintf("%s: %v", file, err)}
		}
		e2ePkgs = toSet(ps)
	}

	unitCache := map[string]unitTestNames{}
	e2eCache := map[string]map[string]bool{}
	unitTestsOf := func(pkg string) (unitTestNames, bool) {
		if t, ok := unitCache[pkg]; ok {
			return t, true
		}
		t, err := l.unitTests(pkg)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", file, err))
			return unitTestNames{}, false
		}
		unitCache[pkg] = t
		return t, true
	}
	e2eTestsOf := func(pkg string) (map[string]bool, bool) {
		if t, ok := e2eCache[pkg]; ok {
			return t, true
		}
		names, err := l.e2eTests(pkg)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", file, err))
			return nil, false
		}
		t := toSet(names)
		e2eCache[pkg] = t
		return t, true
	}

	var unitLines []pkgNames
	var e2eLines []pkgNames

	for _, e := range entries {
		if e.full {
			fail(e.line, "full scope: run make check instead of make check-scope")
			continue
		}
		switch e.round {
		case RoundUnit:
			if e.pkg == "./..." {
				cs.unitAll = true
				unitLines = append(unitLines, pkgNames{pkg: "./..."})
				continue
			}
			if !unitPkgs[e.pkg] {
				fail(e.line, "package %s is not a package of the unit round", e.pkg)
				continue
			}
			tests, ok := unitTestsOf(e.pkg)
			if !ok {
				continue
			}
			valid := true
			for _, name := range e.names {
				if !tests.plain[name] && !tests.tagged[name] {
					fail(e.line, "test %s is not a top-level test of %s", name, e.pkg)
					valid = false
				}
			}
			if valid {
				if _, ok := cs.importOf[e.pkg]; !ok {
					ip, err := l.importPath(e.pkg)
					if err != nil {
						errs = append(errs, fmt.Sprintf("%s: %v", file, err))
						valid = false
					} else {
						cs.importOf[e.pkg] = ip
					}
				}
			}
			if valid {
				unitLines = append(unitLines, pkgNames{pkg: e.pkg, names: e.names})
			}
		case RoundE2E:
			if !e2ePkgs[e.pkg] {
				fail(e.line, "package %s is not a package of the e2e round", e.pkg)
				continue
			}
			tests, ok := e2eTestsOf(e.pkg)
			if !ok {
				continue
			}
			valid := true
			for _, name := range e.names {
				if !tests[name] {
					fail(e.line, "test %s is not a top-level test of %s", name, e.pkg)
					valid = false
				}
			}
			if valid {
				if _, ok := cs.importOf[e.pkg]; !ok {
					ip, err := l.importPath(e.pkg)
					if err != nil {
						errs = append(errs, fmt.Sprintf("%s: %v", file, err))
						valid = false
					} else {
						cs.importOf[e.pkg] = ip
					}
				}
			}
			cs.e2eDeclared[e.pkg] = tests
			if valid {
				e2eLines = append(e2eLines, pkgNames{pkg: e.pkg, names: e.names})
			}
		}
	}
	if len(errs) > 0 {
		return nil, errs
	}

	mergeUnit(cs, unitLines, unitTestsOf)
	mergeE2E(cs, e2eLines)

	if cs.unitAll {
		hooks, err := l.hookTests()
		if err != nil {
			return nil, []string{fmt.Sprintf("%s: %v", file, err)}
		}
		cs.testenvPkgs = append([]string(nil), hooks.packages...)
		cs.testenvNames = append([]string(nil), hooks.names...)
		sort.Strings(cs.testenvPkgs)
		sort.Strings(cs.testenvNames)
	}
	return cs, nil
}

// mergeUnit turns validated unit entries into the unit and testenv round sets.
// A whole-package entry absorbs named entries of the same package.
func mergeUnit(cs *checkedScope, lines []pkgNames, testsOf func(string) (unitTestNames, bool)) {
	whole := map[string]bool{}
	named := map[string]map[string]bool{}
	pkgs := map[string]bool{}
	for _, l := range lines {
		if l.pkg == "./..." {
			continue
		}
		pkgs[l.pkg] = true
		if len(l.names) == 0 {
			whole[l.pkg] = true
			continue
		}
		if named[l.pkg] == nil {
			named[l.pkg] = map[string]bool{}
		}
		for _, n := range l.names {
			named[l.pkg][n] = true
		}
	}
	for pkg := range whole {
		cs.unitWhole = append(cs.unitWhole, pkg)
	}
	sort.Strings(cs.unitWhole)
	for pkg := range pkgs {
		tests, _ := testsOf(pkg)
		cs.unitPlain[pkg] = tests.plain
		if whole[pkg] {
			cs.unitWholeHasPlain[pkg] = len(tests.plain) > 0 || len(tests.tagged) == 0
			continue
		}
		for name := range named[pkg] {
			if tests.plain[name] {
				cs.unitNamed[pkg] = append(cs.unitNamed[pkg], name)
			} else {
				cs.testenvNamed[pkg] = append(cs.testenvNamed[pkg], name)
			}
		}
		sort.Strings(cs.unitNamed[pkg])
		sort.Strings(cs.testenvNamed[pkg])
	}
	testenvPkgs := map[string]bool{}
	testenvNames := map[string]bool{}
	for pkg := range pkgs {
		tests, _ := testsOf(pkg)
		if len(tests.tagged) == 0 {
			continue
		}
		testenvPkgs[pkg] = true
		for name := range tests.tagged {
			testenvNames[name] = true
		}
	}
	for pkg := range testenvPkgs {
		cs.testenvPkgs = append(cs.testenvPkgs, pkg)
	}
	for name := range testenvNames {
		cs.testenvNames = append(cs.testenvNames, name)
	}
	sort.Strings(cs.testenvPkgs)
	sort.Strings(cs.testenvNames)
}

// mergeE2E turns validated e2e entries into the e2e round sets. A named entry
// of a package that also has a whole-package entry stays in e2eNamed: the
// whole-package invocation's -skip leaves the named full-tier tests out, so the
// expectation that they ran belongs to that invocation. Planning omits a
// separate invocation for a package it already runs whole.
func mergeE2E(cs *checkedScope, lines []pkgNames) {
	whole := map[string]bool{}
	named := map[string]map[string]bool{}
	for _, l := range lines {
		if len(l.names) == 0 {
			whole[l.pkg] = true
			continue
		}
		if named[l.pkg] == nil {
			named[l.pkg] = map[string]bool{}
		}
		for _, n := range l.names {
			named[l.pkg][n] = true
		}
	}
	for pkg := range whole {
		cs.e2eWhole = append(cs.e2eWhole, pkg)
	}
	sort.Strings(cs.e2eWhole)
	for pkg, names := range named {
		for n := range names {
			cs.e2eNamed[pkg] = append(cs.e2eNamed[pkg], n)
		}
		sort.Strings(cs.e2eNamed[pkg])
	}
}

func toSet(items []string) map[string]bool {
	set := make(map[string]bool, len(items))
	for _, item := range items {
		set[item] = true
	}
	return set
}
