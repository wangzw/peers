package main

import (
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// runRegexBudget bounds one named invocation's -run regex. Several packages
// under one regex may run a same-named test of another package; the invocation
// line reports it, so the budget only keeps the argument short.
const runRegexBudget = 64 << 10

// expectation is one test a planned invocation must run: a named top-level
// test, or a whole package (test empty) that must run at least one.
type expectation struct {
	pkg  string
	test string
}

// Invocation is one go test command a round runs.
type Invocation struct {
	Round        Round
	Args         []string // the arguments after "go test"
	Packages     []string
	Named        int    // tests the -run regex selects by name
	SameNameNote string // same-name tests of other packages this invocation also runs
	Expectations []expectation
	Tempdir      bool // run under scripts/tempdir-run (the testenv round)
}

// roundPlan is one round's ordered invocations.
type roundPlan struct {
	invocations []Invocation
	// minOne is set by unit ./...: the round must run at least one test.
	minOne bool
}

// planOptions are the caller's job counts, e2e timeout and tier.
type planOptions struct {
	UnitJobs   int
	E2EJobs    int
	E2ETimeout string
	Tier       string   // "full" or "gate"
	FullTier   []string // full-tier test names, for a whole-package e2e -skip
}

// buildPlan turns a checked scope into the invocations of each round.
func buildPlan(cs *checkedScope, opts planOptions) (unit, testenv, e2e roundPlan) {
	unit = planUnit(cs, opts)
	testenv = planTestenv(cs, opts)
	e2e = planE2E(cs, opts)
	return unit, testenv, e2e
}

func planUnit(cs *checkedScope, opts planOptions) roundPlan {
	var p roundPlan
	if cs.unitAll {
		p.minOne = true
		p.invocations = append(p.invocations, Invocation{
			Round:    RoundUnit,
			Args:     unitArgs(opts.UnitJobs, "", []string{"./..."}),
			Packages: []string{"./..."},
		})
		return p
	}
	if len(cs.unitWhole) > 0 {
		inv := Invocation{
			Round:    RoundUnit,
			Args:     unitArgs(opts.UnitJobs, "", cs.unitWhole),
			Packages: cs.unitWhole,
		}
		for _, pkg := range cs.unitWhole {
			if cs.unitWholeHasPlain[pkg] {
				inv.Expectations = append(inv.Expectations, expectation{pkg: cs.importPath(pkg)})
			}
		}
		sortExpectations(inv.Expectations)
		p.invocations = append(p.invocations, inv)
	}
	for _, chunk := range chunkNamed(sortedPairs(cs.unitNamed)) {
		p.invocations = append(p.invocations, namedInvocation(RoundUnit, chunk, cs, opts))
	}
	return p
}

func planTestenv(cs *checkedScope, opts planOptions) roundPlan {
	var p roundPlan
	if len(cs.testenvPkgs) == 0 {
		return p
	}
	named := 0
	for _, names := range cs.testenvNamed {
		named += len(names)
	}
	inv := Invocation{
		Round:    RoundTestenv,
		Packages: cs.testenvPkgs,
		Named:    named,
		Tempdir:  true,
		Args:     testenvArgs(opts.UnitJobs, runRegex(cs.testenvNames), cs.testenvPkgs),
	}
	for _, pkg := range cs.unitWhole {
		if !cs.unitWholeHasPlain[pkg] {
			inv.Expectations = append(inv.Expectations, expectation{pkg: cs.importPath(pkg)})
		}
	}
	for pkg, names := range cs.testenvNamed {
		for _, name := range names {
			inv.Expectations = append(inv.Expectations, expectation{pkg: cs.importPath(pkg), test: name})
		}
	}
	sortExpectations(inv.Expectations)
	p.invocations = append(p.invocations, inv)
	return p
}

func planE2E(cs *checkedScope, opts planOptions) roundPlan {
	var p roundPlan
	if len(cs.e2eWhole) == 0 && len(cs.e2eNamed) == 0 {
		return p
	}
	wholeSet := map[string]bool{}
	for _, pkg := range cs.e2eWhole {
		wholeSet[pkg] = true
	}
	if len(cs.e2eWhole) > 0 {
		skip := ""
		if opts.Tier == "gate" {
			skip = runRegex(fullTierMinus(opts.FullTier, allE2ENamed(cs)))
		}
		inv := Invocation{
			Round:    RoundE2E,
			Packages: cs.e2eWhole,
			Named:    e2eWholeNamedCount(cs),
			Args:     e2eArgs(opts.E2EJobs, opts.E2ETimeout, "", skip, cs.e2eWhole),
		}
		for _, pkg := range cs.e2eWhole {
			inv.Expectations = append(inv.Expectations, expectation{pkg: cs.importPath(pkg)})
			for _, name := range cs.e2eNamed[pkg] {
				inv.Expectations = append(inv.Expectations, expectation{pkg: cs.importPath(pkg), test: name})
			}
		}
		sortExpectations(inv.Expectations)
		p.invocations = append(p.invocations, inv)
	}
	for _, chunk := range chunkNamed(sortedPairs(namedOutsideWhole(cs.e2eNamed, wholeSet))) {
		p.invocations = append(p.invocations, namedInvocation(RoundE2E, chunk, cs, opts))
	}
	return p
}

// namedOutsideWhole drops the named pairs of packages already run whole, whose
// expectations belong to that package's whole-package invocation.
func namedOutsideWhole(named map[string][]string, whole map[string]bool) map[string][]string {
	out := map[string][]string{}
	for pkg, names := range named {
		if whole[pkg] {
			continue
		}
		out[pkg] = names
	}
	return out
}

// namedPair is one named test of one package.
type namedPair struct {
	pkg  string
	name string
}

func sortedPairs(m map[string][]string) []namedPair {
	var pairs []namedPair
	for pkg, names := range m {
		for _, name := range names {
			pairs = append(pairs, namedPair{pkg: pkg, name: name})
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].pkg != pairs[j].pkg {
			return pairs[i].pkg < pairs[j].pkg
		}
		return pairs[i].name < pairs[j].name
	})
	return pairs
}

// regexFrame is the fixed part of runRegex's output: "^(" plus ")$".
const regexFrame = len("^(") + len(")$")

// chunkNamed splits named pairs into invocations whose -run regex stays within
// runRegexBudget. Names are added in sorted order and the size grows by the
// quoted name and its separator, on top of regexFrame.
func chunkNamed(pairs []namedPair) [][]namedPair {
	var chunks [][]namedPair
	var cur []namedPair
	seen := map[string]bool{}
	size := regexFrame
	for _, p := range pairs {
		growth := 0
		if !seen[p.name] {
			growth = len(regexp.QuoteMeta(p.name))
			if len(seen) > 0 {
				growth++
			}
		}
		if len(cur) > 0 && size+growth > runRegexBudget {
			chunks = append(chunks, cur)
			cur = nil
			seen = map[string]bool{}
			size = regexFrame
			if !seen[p.name] {
				growth = len(regexp.QuoteMeta(p.name))
			}
		}
		cur = append(cur, p)
		if !seen[p.name] {
			seen[p.name] = true
			size += growth
		}
	}
	if len(cur) > 0 {
		chunks = append(chunks, cur)
	}
	return chunks
}

func namedInvocation(round Round, chunk []namedPair, cs *checkedScope, opts planOptions) Invocation {
	pkgsSet := map[string]bool{}
	namesSet := map[string]bool{}
	inv := Invocation{Round: round, Named: len(chunk)}
	for _, p := range chunk {
		pkgsSet[p.pkg] = true
		namesSet[p.name] = true
		inv.Expectations = append(inv.Expectations, expectation{pkg: cs.importPath(p.pkg), test: p.name})
	}
	sortExpectations(inv.Expectations)
	inv.Packages = sortedKeys(pkgsSet)
	re := runRegex(sortedKeys(namesSet))
	inv.SameNameNote = sameNameNote(round, chunk, cs)
	switch round {
	case RoundTestenv:
		inv.Tempdir = true
		inv.Args = testenvArgs(opts.UnitJobs, re, inv.Packages)
	case RoundE2E:
		inv.Args = e2eArgs(opts.E2EJobs, opts.E2ETimeout, re, "", inv.Packages)
	default:
		inv.Args = unitArgs(opts.UnitJobs, re, inv.Packages)
	}
	return inv
}

// sameNameNote lists the same-named tests of other packages in the invocation
// that its -run regex also selects.
func sameNameNote(round Round, chunk []namedPair, cs *checkedScope) string {
	required := map[string]map[string]bool{}
	for _, p := range chunk {
		if required[p.pkg] == nil {
			required[p.pkg] = map[string]bool{}
		}
		required[p.pkg][p.name] = true
	}
	declared := cs.unitPlain
	if round == RoundE2E {
		declared = cs.e2eDeclared
	}
	extras := map[string]bool{}
	for _, p := range chunk {
		for pkg := range required {
			if pkg == p.pkg || required[pkg][p.name] {
				continue
			}
			if declared[pkg][p.name] {
				extras[pkg+" "+p.name] = true
			}
		}
	}
	if len(extras) == 0 {
		return ""
	}
	return "same name also runs " + strings.Join(sortedKeys(extras), ", ")
}

func unitArgs(jobs int, run string, pkgs []string) []string {
	args := []string{"-race", "-count=1", "-json", "-p", strconv.Itoa(jobs), "-parallel", strconv.Itoa(jobs)}
	if run != "" {
		args = append(args, "-run", run)
	}
	return append(args, pkgs...)
}

func testenvArgs(jobs int, run string, pkgs []string) []string {
	args := []string{"-race", "-count=1", "-json", "-tags", "peers_testenv", "-p", strconv.Itoa(jobs), "-parallel", strconv.Itoa(jobs)}
	if run != "" {
		args = append(args, "-run", run)
	}
	return append(args, pkgs...)
}

func e2eArgs(jobs int, timeout, run, skip string, pkgs []string) []string {
	args := []string{"-tags", "e2e", "-count=1", "-timeout", timeout, "-json", "-p", strconv.Itoa(jobs), "-parallel", strconv.Itoa(jobs)}
	if run != "" {
		args = append(args, "-run", run)
	}
	if skip != "" {
		args = append(args, "-skip", skip)
	}
	return append(args, pkgs...)
}

// runRegex returns an anchored regexp selecting exactly names, or "" when there
// are none (go test then runs every test).
func runRegex(names []string) string {
	seen := map[string]bool{}
	var unique []string
	for _, n := range names {
		if n == "" || seen[n] {
			continue
		}
		seen[n] = true
		unique = append(unique, n)
	}
	if len(unique) == 0 {
		return ""
	}
	sort.Strings(unique)
	quoted := make([]string, len(unique))
	for i, n := range unique {
		quoted[i] = regexp.QuoteMeta(n)
	}
	return "^(" + strings.Join(quoted, "|") + ")$"
}

func allE2ENamed(cs *checkedScope) []string {
	set := map[string]bool{}
	for _, names := range cs.e2eNamed {
		for _, name := range names {
			set[name] = true
		}
	}
	return sortedKeys(set)
}

// fullTierMinus returns the full-tier names not in exclude, sorted.
func fullTierMinus(all, exclude []string) []string {
	skip := map[string]bool{}
	for _, name := range all {
		skip[name] = true
	}
	for _, name := range exclude {
		delete(skip, name)
	}
	return sortedKeys(skip)
}

func sortExpectations(expects []expectation) {
	sort.Slice(expects, func(i, j int) bool {
		if expects[i].pkg != expects[j].pkg {
			return expects[i].pkg < expects[j].pkg
		}
		return expects[i].test < expects[j].test
	})
}

// e2eWholeNamedCount counts the named e2e tests of the whole-package packages,
// which that invocation carries as expectations. Named tests of packages not run
// whole belong to their own invocation, so they are not counted here.
func e2eWholeNamedCount(cs *checkedScope) int {
	n := 0
	for _, pkg := range cs.e2eWhole {
		n += len(cs.e2eNamed[pkg])
	}
	return n
}
