// Command e2e-shards reads the shard table and prints one shard's packages or
// -run regex, checks that the table covers every package and test exactly
// once, predicts each shard's time from the measured duration record, or runs
// every shard with a command. It also reads the full-tier list whose names the
// gate tier skips. The table is described in e2e-shards.txt, the list in
// e2e-full-tier.txt and the record in e2e-durations.txt.
package main

import (
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"unicode"
	"unicode/utf8"
)

//go:embed e2e-shards.txt
var tableText string

//go:embed e2e-full-tier.txt
var fullTierText string

//go:embed e2e-durations.txt
var durationsText string

// The flag names of the run-every-shard mode.
const (
	flagExec     = "exec"
	flagJobs     = "jobs"
	flagCoverDir = "cover-dir"
)

// The balance model. The record is measured at the parallelism CI runs with:
// make e2e passes E2E_JOBS to both -p and -parallel, and CI sets E2E_JOBS to
// the runner's core count, 4.
const (
	balanceParallel = 4.0
	balanceRatio    = 1.25
	balanceBudget   = 15 * 60.0
)

type shard struct {
	name     string
	packages []string
	tests    []string
}

// testKey names one top-level test in one package.
type testKey struct {
	pkg  string
	test string
}

// durationRecord is the measured cost of the end-to-end tests: every test's
// duration, every shard's fixed cost, and the tests that call no t.Parallel,
// which run serially within their package.
type durationRecord struct {
	tests  map[testKey]float64
	fixed  map[string]float64
	serial map[testKey]bool
}

// fullTierEntry is one line of the full-tier list: a package spelled as in the
// shard table and a top-level test of it.
type fullTierEntry struct {
	pkg  string
	test string
}

func main() {
	name := flag.String("shard", "", "shard name")
	print := flag.String("print", "", "print the shard's packages or -run regex, or the gate -skip regex")
	list := flag.Bool("list", false, "print the shard names, one per line")
	check := flag.Bool("check", false, "check that the table covers every package and test exactly once, that the full-tier list is valid, and that the CI matrix names the shards")
	balanceShards := flag.Bool("balance", false, "report each shard's time predicted from the duration record, and fail when the slowest exceeds balanceRatio times the mean or a shard exceeds balanceBudget")
	execEvery := flag.Bool(flagExec, false, "run every shard with the command after --")
	jobs := flag.Int(flagJobs, 0, "number of shards to run at once with -exec")
	coverDir := flag.String(flagCoverDir, "", "parent of each shard's COVER_DIR with -exec")
	flag.Parse()

	shards, err := parseTable(tableText)
	if err != nil {
		fail(err)
	}

	switch {
	case *list:
		for _, shardName := range shardNames(shards) {
			_, _ = fmt.Println(shardName)
		}
	case *check:
		if err := runCheck(shards); err != nil {
			fail(err)
		}
	case *print == "skip":
		entries, err := parseFullTier(fullTierText)
		if err != nil {
			fail(err)
		}
		_, _ = fmt.Println(fullTierRegex(entries))
	case *balanceShards:
		if err := runBalance(shards); err != nil {
			fail(err)
		}
	case *execEvery:
		if err := validateExec(*jobs, *coverDir, flag.Args()); err != nil {
			failUsage(err)
		}
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
		os.Exit(runShards(execOptions{
			names:    shardNames(shards),
			jobs:     *jobs,
			coverDir: *coverDir,
			command:  flag.Args(),
			out:      os.Stdout,
			stop:     stop,
		}))
	case *print != "":
		s, err := findShard(shards, *name)
		if err != nil {
			fail(err)
		}
		switch *print {
		case "packages":
			_, _ = fmt.Println(strings.Join(s.packages, " "))
		case "run":
			l := realLister{}
			expanded, err := expandShards(shards, l.packages)
			if err != nil {
				fail(err)
			}
			s, err := findShard(expanded, *name)
			if err != nil {
				fail(err)
			}
			names, err := runNamesFor(s, packageOwners(expanded), l.tests)
			if err != nil {
				fail(err)
			}
			_, _ = fmt.Println(runRegex(names))
		default:
			fail(fmt.Errorf("-print must be packages, run or skip, not %q", *print))
		}
	default:
		fail(fmt.Errorf("one of -check, -exec or -print is required"))
	}
}

func fail(err error) {
	for _, line := range strings.Split(err.Error(), "\n") {
		_, _ = fmt.Fprintln(os.Stderr, "e2e-shards: "+line)
	}
	os.Exit(1)
}

// failUsage reports a bad flag value and exits 2, before anything starts.
func failUsage(err error) {
	for _, line := range strings.Split(err.Error(), "\n") {
		_, _ = fmt.Fprintln(os.Stderr, "e2e-shards: "+line)
	}
	os.Exit(2)
}

// parseTable parses the shard table. Each non-comment line is
// "shard <name> <package>... [-- <test>...]".
func parseTable(text string) ([]shard, error) {
	var shards []shard
	seenShard := map[string]bool{}
	seenTest := map[string]string{}
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[0] != "shard" {
			return nil, fmt.Errorf("line %d: want \"shard <name> <package>... [-- <test>...]\", got %q", i+1, line)
		}
		name := fields[1]
		if seenShard[name] {
			return nil, fmt.Errorf("line %d: shard %s is defined twice", i+1, name)
		}
		seenShard[name] = true

		rest := fields[2:]
		dash := -1
		for j, f := range rest {
			if f == "--" {
				dash = j
				break
			}
		}
		var packages, tests []string
		if dash >= 0 {
			packages, tests = rest[:dash], rest[dash+1:]
		} else {
			packages = rest
		}
		if len(packages) == 0 {
			return nil, fmt.Errorf("line %d: shard %s has no packages", i+1, name)
		}
		inLine := map[string]bool{}
		for _, p := range packages {
			if inLine[p] {
				return nil, fmt.Errorf("line %d: package %s is listed twice in shard %s", i+1, p, name)
			}
			inLine[p] = true
		}
		for _, t := range tests {
			if prev, ok := seenTest[t]; ok {
				return nil, fmt.Errorf("line %d: test %s is assigned to both %s and %s", i+1, t, prev, name)
			}
			seenTest[t] = name
		}
		shards = append(shards, shard{name: name, packages: packages, tests: tests})
	}
	if len(shards) == 0 {
		return nil, fmt.Errorf("the shard table is empty")
	}
	return shards, nil
}

// parseFullTier parses the full-tier list. Each non-comment line is
// "<package> <test>".
func parseFullTier(text string) ([]fullTierEntry, error) {
	var entries []fullTierEntry
	seen := map[fullTierEntry]bool{}
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		switch {
		case len(fields) == 1:
			return nil, fmt.Errorf("line %d: test %s has no package", i+1, fields[0])
		case len(fields) != 2:
			return nil, fmt.Errorf("line %d: want \"<package> <test>\", got %q", i+1, line)
		}
		e := fullTierEntry{pkg: fields[0], test: fields[1]}
		if seen[e] {
			return nil, fmt.Errorf("line %d: %s %s is listed twice", i+1, e.pkg, e.test)
		}
		seen[e] = true
		entries = append(entries, e)
	}
	return entries, nil
}

// parseDurations parses the measured duration record. Each non-comment line is
// "<package> <test> <seconds>", "fixed <shard> <seconds>" for a shard's fixed
// cost, or "serial <package> <test>" for a test that calls no t.Parallel and so
// runs serially within its package.
func parseDurations(text string) (durationRecord, error) {
	rec := durationRecord{
		tests:  map[testKey]float64{},
		fixed:  map[string]float64{},
		serial: map[testKey]bool{},
	}
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return durationRecord{}, fmt.Errorf("line %d: want \"<package> <test> <seconds>\", \"fixed <shard> <seconds>\" or \"serial <package> <test>\", got %q", i+1, line)
		}
		switch fields[0] {
		case "fixed":
			shard := fields[1]
			if _, ok := rec.fixed[shard]; ok {
				return durationRecord{}, fmt.Errorf("line %d: shard %s has a fixed cost twice", i+1, shard)
			}
			secs, err := parseSeconds(fields[2])
			if err != nil {
				return durationRecord{}, fmt.Errorf("line %d: fixed %s: %w", i+1, shard, err)
			}
			rec.fixed[shard] = secs
		case "serial":
			k := testKey{pkg: fields[1], test: fields[2]}
			if rec.serial[k] {
				return durationRecord{}, fmt.Errorf("line %d: %s %s is listed as serial twice", i+1, k.pkg, k.test)
			}
			rec.serial[k] = true
		default:
			k := testKey{pkg: fields[0], test: fields[1]}
			if _, ok := rec.tests[k]; ok {
				return durationRecord{}, fmt.Errorf("line %d: %s %s has a duration twice", i+1, k.pkg, k.test)
			}
			secs, err := parseSeconds(fields[2])
			if err != nil {
				return durationRecord{}, fmt.Errorf("line %d: %s %s: %w", i+1, k.pkg, k.test, err)
			}
			rec.tests[k] = secs
		}
	}
	var unmeasured []string
	for k := range rec.serial {
		if _, ok := rec.tests[k]; !ok {
			unmeasured = append(unmeasured, fmt.Sprintf("%s %s is listed as serial but has no duration", k.pkg, k.test))
		}
	}
	if len(unmeasured) > 0 {
		sort.Strings(unmeasured)
		return durationRecord{}, fmt.Errorf("%s", strings.Join(unmeasured, "\n"))
	}
	return rec, nil
}

// parseSeconds parses a non-negative finite number of seconds.
func parseSeconds(s string) (float64, error) {
	secs, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, fmt.Errorf("%q is not a number of seconds", s)
	}
	if math.IsNaN(secs) || math.IsInf(secs, 0) {
		return 0, fmt.Errorf("%q is not a finite number of seconds", s)
	}
	if secs < 0 {
		return 0, fmt.Errorf("%q is a negative duration", s)
	}
	return secs, nil
}

// shardTests returns, for each package a shard runs, the tests it selects
// there. A package the shard lists alone runs all its tests; a package noted
// as split by packageOwners runs only the tests the shard's line names, and a
// named test that belongs to none of the shard's packages is an error.
func shardTests(s shard, owners map[string][]string, testsOf func(string) ([]string, error)) (map[string][]string, error) {
	named := map[string]bool{}
	for _, t := range s.tests {
		named[t] = true
	}
	found := map[string]bool{}
	selected := map[string][]string{}
	for _, p := range s.packages {
		ts, err := testsOf(p)
		if err != nil {
			return nil, err
		}
		if len(owners[p]) == 1 {
			selected[p] = ts
			for _, t := range ts {
				if named[t] {
					found[t] = true
				}
			}
			continue
		}
		var split []string
		for _, t := range ts {
			if named[t] {
				split = append(split, t)
				found[t] = true
			}
		}
		selected[p] = split
	}
	for _, t := range s.tests {
		if !found[t] {
			return nil, fmt.Errorf("shard %s declares %s, which is not a test of a package it includes", s.name, t)
		}
	}
	return selected, nil
}

// shardTime is one shard's predicted time. gate leaves out the full-tier tests
// make check skips; full includes them, because CI runs every test.
type shardTime struct {
	name string
	gate float64
	full float64
}

// balance predicts each shard's time from the record: its fixed cost, plus
// every serial test's duration in full, plus every parallel test's duration
// divided by the effective parallelism, the smaller of the runner's -parallel
// and the number of parallel tests the shard runs, because a shard with one or
// two parallel tests gets no more concurrency than it has tests. A test a shard
// selects with no measured duration is an error, so the record cannot silently
// lag the table.
func balance(shards []shard, rec durationRecord, testsOf func(string) ([]string, error), fullTier map[testKey]bool, parallel float64) ([]shardTime, error) {
	if parallel <= 0 {
		return nil, fmt.Errorf("parallelism must be positive, got %g", parallel)
	}
	owners := packageOwners(shards)
	times := make([]shardTime, 0, len(shards))
	var errs []string
	for _, s := range shards {
		selected, err := shardTests(s, owners, testsOf)
		if err != nil {
			return nil, err
		}
		fixed, ok := rec.fixed[s.name]
		if !ok {
			errs = append(errs, fmt.Sprintf("shard %s has no fixed cost in the duration record", s.name))
		}
		var serialAll, parallelAll, serialGate, parallelGate float64
		parallelTests, gateParallelTests := 0, 0
		pkgs := make([]string, 0, len(selected))
		for p := range selected {
			pkgs = append(pkgs, p)
		}
		sort.Strings(pkgs)
		for _, p := range pkgs {
			for _, t := range selected[p] {
				k := testKey{pkg: p, test: t}
				d, ok := rec.tests[k]
				if !ok {
					errs = append(errs, fmt.Sprintf("%s %s has no measured duration", p, t))
					continue
				}
				if rec.serial[k] {
					serialAll += d
					if !fullTier[k] {
						serialGate += d
					}
					continue
				}
				parallelAll += d
				parallelTests++
				if !fullTier[k] {
					parallelGate += d
					gateParallelTests++
				}
			}
		}
		times = append(times, shardTime{
			name: s.name,
			gate: fixed + serialGate + parallelGate/effectiveParallelism(gateParallelTests, parallel),
			full: fixed + serialAll + parallelAll/effectiveParallelism(parallelTests, parallel),
		})
	}
	if len(errs) > 0 {
		sort.Strings(errs)
		return nil, fmt.Errorf("%s", strings.Join(errs, "\n"))
	}
	return times, nil
}

// effectiveParallelism is the concurrency a shard's parallel tests share: the
// runner's -parallel at most, and no more than the number of parallel tests it
// runs, since a shard with fewer tests than slots gets no more concurrency than
// it has tests.
func effectiveParallelism(tests int, limit float64) float64 {
	if tests <= 0 {
		return 1
	}
	if float64(tests) < limit {
		return float64(tests)
	}
	return limit
}

// summarize returns the slowest shard, its time and the mean over gate or full.
func summarize(times []shardTime, gate bool) (name string, slowest, mean float64) {
	if len(times) == 0 {
		return "", 0, 0
	}
	total := 0.0
	for _, t := range times {
		v := t.full
		if gate {
			v = t.gate
		}
		total += v
		if v > slowest {
			name, slowest = t.name, v
		}
	}
	return name, slowest, total / float64(len(times))
}

// fullTierKeys resolves the full-tier list to the package and test keys the
// balance counts separately.
func fullTierKeys(entries []fullTierEntry, testsByPkg map[string][]string, importsOf func(...string) ([]string, error)) (map[testKey]bool, error) {
	out := map[testKey]bool{}
	for _, e := range entries {
		ps, err := importsOf(e.pkg)
		if err != nil {
			return nil, err
		}
		found := false
		for _, p := range ps {
			for _, t := range testsByPkg[p] {
				if t == e.test {
					out[testKey{pkg: p, test: t}] = true
					found = true
				}
			}
		}
		if !found {
			return nil, fmt.Errorf("%s %s: %s is not a top-level test of %s", e.pkg, e.test, e.test, e.pkg)
		}
	}
	return out, nil
}

// runBalance reports every shard's predicted time and fails when the slowest
// shard's full-tier time is over balanceRatio times the mean, or a shard is
// over balanceBudget with the full tier. The ratio is on the full tier because
// the CI shards run every test; the gate tier is printed for make check.
func runBalance(shards []shard) error {
	rec, err := parseDurations(durationsText)
	if err != nil {
		return err
	}
	l := realLister{}
	expanded, err := expandShards(shards, l.packages)
	if err != nil {
		return err
	}
	testsByPkg := map[string][]string{}
	for _, s := range expanded {
		for _, p := range s.packages {
			if _, ok := testsByPkg[p]; ok {
				continue
			}
			ts, err := l.tests(p)
			if err != nil {
				return err
			}
			sort.Strings(ts)
			testsByPkg[p] = ts
		}
	}
	entries, err := parseFullTier(fullTierText)
	if err != nil {
		return err
	}
	fullTier, err := fullTierKeys(entries, testsByPkg, l.packages)
	if err != nil {
		return err
	}
	times, err := balance(expanded, rec, func(pkg string) ([]string, error) {
		return testsByPkg[pkg], nil
	}, fullTier, balanceParallel)
	if err != nil {
		return err
	}
	var over []string
	for _, t := range times {
		_, _ = fmt.Printf("e2e-shards: %-12s gate %6.1fs full %6.1fs\n", t.name, t.gate, t.full)
		if t.full > balanceBudget {
			over = append(over, fmt.Sprintf("shard %s takes %.1fs with the full tier, over the %.0fs budget", t.name, t.full, balanceBudget))
		}
	}
	slowest, max, mean := summarize(times, false)
	gateSlowest, gateMax, gateMean := summarize(times, true)
	_, _ = fmt.Printf("e2e-shards: full slowest %s %.1fs, mean %.1fs, ratio %.2f (limit %.2f); gate slowest %s %.1fs, mean %.1fs\n",
		slowest, max, mean, max/mean, balanceRatio, gateSlowest, gateMax, gateMean)
	if max > balanceRatio*mean {
		return fmt.Errorf("slowest shard %s takes %.1fs, over %.2f times the mean %.1fs", slowest, max, balanceRatio, mean)
	}
	if len(over) > 0 {
		return fmt.Errorf("%s", strings.Join(over, "\n"))
	}
	return nil
}

func findShard(shards []shard, name string) (shard, error) {
	for _, s := range shards {
		if s.name == name {
			return s, nil
		}
	}
	return shard{}, fmt.Errorf("no shard named %q in the table", name)
}

// topPackage returns the import path of the top-level test/e2e package in
// pkgs, or "" when pkgs has none.
func topPackage(pkgs []string) string {
	for _, p := range pkgs {
		if strings.HasSuffix(p, "/test/e2e") {
			return p
		}
	}
	return ""
}

// expandShards replaces each shard's package patterns with the import paths
// they name.
func expandShards(shards []shard, packages func(...string) ([]string, error)) ([]shard, error) {
	out := make([]shard, len(shards))
	for i, s := range shards {
		ps, err := packages(s.packages...)
		if err != nil {
			return nil, err
		}
		sort.Strings(ps)
		out[i] = shard{name: s.name, packages: ps, tests: s.tests}
	}
	return out, nil
}

// packageOwners maps each package an expanded shard lists to the shards that
// list it. A package listed by one shard runs all its tests; one listed by
// several is split by test name.
func packageOwners(shards []shard) map[string][]string {
	owners := map[string][]string{}
	for _, s := range shards {
		for _, p := range s.packages {
			owners[p] = append(owners[p], s.name)
		}
	}
	return owners
}

// runNamesFor returns the top-level tests a shard's -run regex must select. A
// package the shard lists alone runs all its tests, so they are all named. A
// package listed by several shards is split, so the shard runs only the tests
// its table line names. Every named test must belong to one of the shard's
// packages: a name that belongs to none would select nothing and silently drop
// a test, so it is an error.
func runNamesFor(s shard, owners map[string][]string, testsOf func(string) ([]string, error)) ([]string, error) {
	declared := map[string]bool{}
	for _, t := range s.tests {
		declared[t] = true
	}
	found := map[string]bool{}
	names := append([]string(nil), s.tests...)
	for _, p := range s.packages {
		ts, err := testsOf(p)
		if err != nil {
			return nil, err
		}
		for _, t := range ts {
			if declared[t] {
				found[t] = true
			}
		}
		if len(owners[p]) == 1 {
			names = append(names, ts...)
		}
	}
	for _, t := range s.tests {
		if !found[t] {
			return nil, fmt.Errorf("shard %s declares %s, which is not a test of a package it includes", s.name, t)
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("shard %s selects no tests: every package it lists is split and its test list is empty", s.name)
	}
	return names, nil
}

// runRegex returns an anchored regexp selecting exactly names, or "" when
// there are no names (go test then runs every test).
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

// fullTierRegex returns the -skip regexp for the full-tier list: the anchored
// regexp of its test names, or "" when the list is empty.
func fullTierRegex(entries []fullTierEntry) string {
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.test
	}
	return runRegex(names)
}

func compile(names []string) *regexp.Regexp {
	expr := runRegex(names)
	if expr == "" {
		return nil
	}
	return regexp.MustCompile(expr)
}

func runCheck(shards []shard) error {
	workflowPath, err := findCIWorkflow()
	if err != nil {
		return err
	}
	if err := verifyWorkflowMatrix(shards, workflowPath); err != nil {
		return err
	}
	l := realLister{}
	all, err := l.packages("./test/e2e/...")
	if err != nil {
		return err
	}
	sort.Strings(all)

	expanded, err := expandShards(shards, l.packages)
	if err != nil {
		return err
	}

	testsByPkg := map[string][]string{}
	for _, p := range all {
		ts, err := l.tests(p)
		if err != nil {
			return err
		}
		sort.Strings(ts)
		testsByPkg[p] = ts
	}

	top := topPackage(all)
	_, _ = fmt.Println("e2e-shards: packages:")
	for _, p := range all {
		_, _ = fmt.Println("e2e-shards:   " + p)
	}
	_, _ = fmt.Println("e2e-shards: top-level tests:")
	for _, t := range testsByPkg[top] {
		_, _ = fmt.Println("e2e-shards:   " + t)
	}

	if err := verify(expanded, all, testsByPkg); err != nil {
		return err
	}

	entries, err := parseFullTier(fullTierText)
	if err != nil {
		return err
	}
	imports := map[string][]string{}
	importsOf := func(pattern string) ([]string, error) {
		if ps, ok := imports[pattern]; ok {
			return ps, nil
		}
		ps, err := l.packages(pattern)
		if err != nil {
			return nil, err
		}
		sort.Strings(ps)
		imports[pattern] = ps
		return ps, nil
	}
	if err := verifyFullTier(entries, expanded, all, testsByPkg, importsOf); err != nil {
		return err
	}

	// The record must cover every shard's fixed cost and every test the table
	// assigns, so a new assignment cannot land without a measurement and leave
	// -balance the first to notice. balance's remaining inputs only shape the
	// times it returns, which the check does not use.
	rec, err := parseDurations(durationsText)
	if err != nil {
		return err
	}
	if _, err := balance(expanded, rec, func(pkg string) ([]string, error) {
		return testsByPkg[pkg], nil
	}, nil, balanceParallel); err != nil {
		return err
	}

	total := 0
	for _, p := range all {
		total += len(testsByPkg[p])
	}
	_, _ = fmt.Printf("e2e-shards: ok: %d packages and %d top-level tests are assigned exactly once across %d shards, %d of them full-tier\n",
		len(all), total, len(expanded), len(entries))
	return nil
}

// findCIWorkflow returns the path of the CI workflow above the working
// directory, so -check finds it whether run from the repository root or its
// scripts directory.
func findCIWorkflow() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		path := filepath.Join(dir, ".github", "workflows", "ci.yml")
		if info, err := os.Stat(path); err == nil && !info.IsDir() {
			return path, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("no .github/workflows/ci.yml above %s", dir)
		}
		dir = parent
	}
}

// workflowShardNames returns the shard names the e2e job matrix in workflow
// lists.
func workflowShardNames(workflow string) ([]string, error) {
	re := regexp.MustCompile(`(?m)^\s*shard:\s*\[([^\]]*)\]\s*(?:#.*)?$`)
	matches := re.FindAllStringSubmatch(workflow, -1)
	if len(matches) != 1 {
		return nil, fmt.Errorf("the CI workflow has %d e2e matrix shard lines, want 1", len(matches))
	}
	var names []string
	for _, field := range strings.Split(matches[0][1], ",") {
		name := strings.TrimSpace(field)
		if name == "" {
			return nil, fmt.Errorf("the CI workflow's e2e matrix shard list has an empty name")
		}
		names = append(names, name)
	}
	return names, nil
}

// compareShardNames reports how the workflow's matrix names differ from the
// shard table's names.
func compareShardNames(want, got []string) error {
	wantSet := map[string]bool{}
	for _, name := range want {
		wantSet[name] = true
	}
	gotSet := map[string]bool{}
	for _, name := range got {
		if gotSet[name] {
			return fmt.Errorf("the CI workflow's e2e matrix names shard %s twice", name)
		}
		gotSet[name] = true
	}
	var missing, unexpected []string
	for _, name := range want {
		if !gotSet[name] {
			missing = append(missing, name)
		}
	}
	for _, name := range got {
		if !wantSet[name] {
			unexpected = append(unexpected, name)
		}
	}
	if len(missing) == 0 && len(unexpected) == 0 {
		return nil
	}
	sort.Strings(missing)
	sort.Strings(unexpected)
	return fmt.Errorf("the CI workflow's e2e matrix differs from e2e-shards -list: missing %v, unexpected %v", missing, unexpected)
}

// verifyWorkflowMatrix fails when the CI workflow's e2e job matrix does not
// name exactly the shards of the table.
func verifyWorkflowMatrix(shards []shard, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading the CI workflow: %w", err)
	}
	got, err := workflowShardNames(string(data))
	if err != nil {
		return err
	}
	return compareShardNames(shardNames(shards), got)
}

// verify checks that every package is listed by at least one shard and that
// every test in the full set is selected by exactly one shard. testsByPkg holds
// every test of every package. A package listed by one shard runs all its
// tests; a package listed by several is split by test name, so leaving one of
// its tests out of every shard's test list makes the check fail rather than
// silently dropping the test from the gate.
func verify(shards []shard, all []string, testsByPkg map[string][]string) error {
	inAll := map[string]bool{}
	for _, p := range all {
		inAll[p] = true
	}
	owners := packageOwners(shards)

	var packageErrs []string
	for _, s := range shards {
		for _, p := range s.packages {
			if !inAll[p] {
				packageErrs = append(packageErrs, fmt.Sprintf("package %s in shard %s is not under ./test/e2e/...", p, s.name))
			}
		}
	}
	for _, p := range all {
		if len(owners[p]) == 0 {
			packageErrs = append(packageErrs, fmt.Sprintf("package %s is assigned to no shard", p))
		}
	}
	if len(packageErrs) > 0 {
		return fmt.Errorf("%s", strings.Join(packageErrs, "\n"))
	}

	type testKey struct{ pkg, test string }
	runs := map[testKey][]string{}
	for _, s := range shards {
		names, err := runNamesFor(s, owners, func(pkg string) ([]string, error) {
			return testsByPkg[pkg], nil
		})
		if err != nil {
			return err
		}
		re := compile(names)
		for _, p := range s.packages {
			for _, t := range testsByPkg[p] {
				if re == nil || re.MatchString(t) {
					k := testKey{p, t}
					runs[k] = append(runs[k], s.name)
				}
			}
		}
	}

	var testErrs []string
	for _, p := range all {
		for _, t := range testsByPkg[p] {
			k := testKey{p, t}
			switch len(runs[k]) {
			case 0:
				testErrs = append(testErrs, fmt.Sprintf("%s %s is assigned to no shard", p, t))
			case 1:
			default:
				testErrs = append(testErrs, fmt.Sprintf("%s %s is assigned to %s", p, t, strings.Join(runs[k], ", ")))
			}
		}
	}
	if len(testErrs) > 0 {
		return fmt.Errorf("%s", strings.Join(testErrs, "\n"))
	}
	return nil
}

// verifyFullTier checks the full-tier list against the shard table and the
// tests the go tool reports. importsOf expands a package spelling used in the
// shard table and the list, such as ./test/e2e, to the import paths it names.
// A listed name must be a top-level test of the package it is listed for, must
// not also be a top-level test of another package (go test -skip matches a name
// in every package the command runs), and must leave every shard some test to
// run in every package it lists.
func verifyFullTier(entries []fullTierEntry, shards []shard, all []string, testsByPkg map[string][]string, importsOf func(string) ([]string, error)) error {
	inAll := map[string]bool{}
	for _, p := range all {
		inAll[p] = true
	}
	type testKey struct{ pkg, test string }
	type resolved struct {
		pkg  string
		test string
		pkgs map[string]bool
	}
	listed := map[testKey]bool{}
	var verified []resolved

	var errs []string
	for _, e := range entries {
		if e.pkg != "./test/e2e" && !strings.HasPrefix(e.pkg, "./test/e2e/") {
			errs = append(errs, fmt.Sprintf("%s %s: package %s is not under ./test/e2e/...", e.pkg, e.test, e.pkg))
			continue
		}
		imports, err := importsOf(e.pkg)
		if err != nil {
			return err
		}
		if len(imports) == 0 {
			errs = append(errs, fmt.Sprintf("%s %s: package %s names no package under ./test/e2e/...", e.pkg, e.test, e.pkg))
			continue
		}
		r := resolved{pkg: e.pkg, test: e.test, pkgs: map[string]bool{}}
		found := false
		for _, p := range imports {
			if !inAll[p] {
				errs = append(errs, fmt.Sprintf("%s %s: package %s is not under ./test/e2e/...", e.pkg, e.test, p))
				continue
			}
			r.pkgs[p] = true
			for _, t := range testsByPkg[p] {
				if t == e.test {
					found = true
					listed[testKey{p, e.test}] = true
				}
			}
		}
		if !found {
			errs = append(errs, fmt.Sprintf("%s %s: %s is not a top-level test of %s", e.pkg, e.test, e.test, e.pkg))
		}
		verified = append(verified, r)
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "\n"))
	}

	for _, r := range verified {
		for _, p := range all {
			if r.pkgs[p] {
				continue
			}
			for _, t := range testsByPkg[p] {
				if t == r.test {
					errs = append(errs, fmt.Sprintf("%s %s: %s is also a top-level test of %s", r.pkg, r.test, r.test, p))
				}
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "\n"))
	}

	owners := packageOwners(shards)
	for _, s := range shards {
		names, err := runNamesFor(s, owners, func(pkg string) ([]string, error) {
			return testsByPkg[pkg], nil
		})
		if err != nil {
			return err
		}
		re := compile(names)
		for _, p := range s.packages {
			selected, full := 0, true
			for _, t := range testsByPkg[p] {
				if re != nil && !re.MatchString(t) {
					continue
				}
				selected++
				if !listed[testKey{p, t}] {
					full = false
				}
			}
			if selected > 0 && full {
				errs = append(errs, fmt.Sprintf("shard %s would run no test in package %s: every test it selects is full-tier", s.name, p))
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "\n"))
	}
	return nil
}

// listGOOS is the GOOS the go tool enumerates the end-to-end packages and
// tests for. The end-to-end tests run only on Linux, and the shard table names
// tests that exist only under a linux build constraint, so the check must see
// the Linux test set whatever host it runs on; otherwise -check fails on macOS
// before it can verify the table or the duration record.
const listGOOS = "linux"

// goCmd builds a go command that enumerates for listGOOS, replacing any GOOS
// the caller's environment carries.
func goCmd(args ...string) *exec.Cmd {
	cmd := exec.Command("go", args...)
	env := make([]string, 0, len(os.Environ())+1)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GOOS=") {
			continue
		}
		env = append(env, kv)
	}
	cmd.Env = append(env, "GOOS="+listGOOS)
	return cmd
}

type realLister struct{}

func (realLister) packages(patterns ...string) ([]string, error) {
	args := append([]string{"list", "-tags", "e2e"}, patterns...)
	out, err := goCmd(args...).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go list %s: %w: %s", strings.Join(patterns, " "), err, strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, fmt.Errorf("go list %s: %w", strings.Join(patterns, " "), err)
	}
	return strings.Fields(string(out)), nil
}

// goListPackage is the part of one package's go list -json output the lister
// reads: where the package is and which files hold its tests.
type goListPackage struct {
	Dir          string
	TestGoFiles  []string
	XTestGoFiles []string
}

// isTestName reports whether name is a top-level test function the go tool
// registers: "Test", or "Test" followed by a rune that is not lower case.
func isTestName(name string) bool {
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	if name == "Test" {
		return true
	}
	r, _ := utf8.DecodeRuneInString(name[len("Test"):])
	return !unicode.IsLower(r)
}

// tests returns the top-level tests of pkg by reading the declarations from
// the test files go list reports for listGOOS. Reading the files avoids
// building or running a test binary, which a cross-GOOS go test -list could
// not do.
func (realLister) tests(pkg string) ([]string, error) {
	out, err := goCmd("list", "-e", "-json", "-tags", "e2e", pkg).Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go list %s: %w: %s", pkg, err, strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, fmt.Errorf("go list %s: %w", pkg, err)
	}
	var p goListPackage
	if err := json.Unmarshal(out, &p); err != nil {
		return nil, fmt.Errorf("go list %s: %w", pkg, err)
	}
	names := map[string]bool{}
	fset := token.NewFileSet()
	for _, name := range append(append([]string(nil), p.TestGoFiles...), p.XTestGoFiles...) {
		path := filepath.Join(p.Dir, name)
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", path, err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Name.Name == "TestMain" || !isTestName(fn.Name.Name) {
				continue
			}
			names[fn.Name.Name] = true
		}
	}
	tests := make([]string, 0, len(names))
	for name := range names {
		tests = append(tests, name)
	}
	sort.Strings(tests)
	return tests, nil
}
