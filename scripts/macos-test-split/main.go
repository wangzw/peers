// Command macos-test-split prints one part's packages for the two macOS
// unit-test jobs, lists the parts, or checks that the part table covers every
// package of the module exactly once. The table is described in
// macos-test-split.txt.
package main

import (
	_ "embed"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
)

//go:embed macos-test-split.txt
var tableText string

// part is one part of the package partition.
type part struct {
	name     string
	packages []string
}

func main() {
	name := flag.String("part", "", "part to print, 1 or 2")
	check := flag.Bool("check", false, "check that the table covers every package exactly once")
	list := flag.Bool("list", false, "list every part and its packages")
	flag.Parse()

	parts, err := parseTable(tableText)
	if err != nil {
		fail(err)
	}

	modes := 0
	for _, set := range []bool{*check, *list, *name != ""} {
		if set {
			modes++
		}
	}
	if modes != 1 {
		fail(fmt.Errorf("exactly one of -part, -check or -list is required"))
	}
	if flag.NArg() != 0 {
		fail(fmt.Errorf("unexpected argument %q", flag.Arg(0)))
	}

	switch {
	case *check:
		packages, err := goPackages("")
		if err != nil {
			fail(err)
		}
		if err := verify(parts, packages); err != nil {
			fail(err)
		}
		hooks, err := hookPackages("")
		if err != nil {
			fail(err)
		}
		if err := verifyHookPackages(parts, hooks); err != nil {
			fail(err)
		}
		_, _ = fmt.Printf("macos-test-split: ok: %d packages are assigned exactly once across %d parts, and %d of them have peers_testenv tests\n", len(packages), len(parts), len(hooks))
	case *list:
		for _, p := range parts {
			for _, pkg := range p.packages {
				_, _ = fmt.Printf("part %s %s\n", p.name, pkg)
			}
		}
	default:
		p, err := findPart(parts, *name)
		if err != nil {
			fail(err)
		}
		_, _ = fmt.Println(strings.Join(p.packages, " "))
	}
}

func fail(err error) {
	for _, line := range strings.Split(err.Error(), "\n") {
		_, _ = fmt.Fprintln(os.Stderr, "macos-test-split: "+line)
	}
	os.Exit(1)
}

// parseTable parses the part table. Each non-comment line is
// "part <name> <package>...", where the name is 1 or 2; a line may end in a
// # comment. A package may be listed once across the whole table.
func parseTable(text string) ([]part, error) {
	var parts []part
	index := map[string]int{}
	owner := map[string]string{}
	for i, line := range strings.Split(text, "\n") {
		if j := strings.IndexByte(line, '#'); j >= 0 {
			line = line[:j]
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[0] != "part" {
			return nil, fmt.Errorf("line %d: want \"part <name> <package>...\", got %q", i+1, line)
		}
		name := fields[1]
		if name != "1" && name != "2" {
			return nil, fmt.Errorf("line %d: part name %q must be 1 or 2", i+1, name)
		}
		at, ok := index[name]
		if !ok {
			parts = append(parts, part{name: name})
			at = len(parts) - 1
			index[name] = at
		}
		for _, pkg := range fields[2:] {
			if prev, ok := owner[pkg]; ok {
				return nil, fmt.Errorf("line %d: package %s is assigned to parts %s and %s", i+1, pkg, prev, name)
			}
			owner[pkg] = name
			parts[at].packages = append(parts[at].packages, pkg)
		}
	}
	if len(parts) != 2 {
		return nil, fmt.Errorf("the table must define parts 1 and 2, found %d part(s)", len(parts))
	}
	sort.Slice(parts, func(i, j int) bool { return parts[i].name < parts[j].name })
	for _, p := range parts {
		if len(p.packages) == 0 {
			return nil, fmt.Errorf("part %s lists no packages", p.name)
		}
	}
	return parts, nil
}

// findPart returns the named part of the table.
func findPart(parts []part, name string) (part, error) {
	for _, p := range parts {
		if p.name == name {
			return p, nil
		}
	}
	return part{}, fmt.Errorf("part %q is not in the table", name)
}

// verify checks the table against the packages go list reports: every package
// the module has is assigned to exactly one part, and every package the table
// lists exists.
func verify(parts []part, all []string) error {
	inAll := map[string]bool{}
	for _, pkg := range all {
		inAll[pkg] = true
	}
	owners := map[string][]string{}
	for _, p := range parts {
		for _, pkg := range p.packages {
			owners[pkg] = append(owners[pkg], p.name)
		}
	}
	var errs []string
	for _, pkg := range all {
		switch len(owners[pkg]) {
		case 0:
			errs = append(errs, fmt.Sprintf("package %s is assigned to no part", pkg))
		case 1:
		default:
			errs = append(errs, fmt.Sprintf("package %s is assigned to parts %s", pkg, strings.Join(owners[pkg], " and ")))
		}
	}
	for _, p := range parts {
		for _, pkg := range p.packages {
			if !inAll[pkg] {
				errs = append(errs, fmt.Sprintf("part %s lists package %s, which go list ./... does not report", p.name, pkg))
			}
		}
	}
	if len(errs) > 0 {
		sort.Strings(errs)
		return fmt.Errorf("%s", strings.Join(errs, "\n"))
	}
	return nil
}

// goPackages returns the import paths go list reports for ./... run at dir, or
// at the current directory when dir is empty.
func goPackages(dir string) ([]string, error) {
	cmd := exec.Command("go", "list", "./...")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return nil, fmt.Errorf("go list ./...: %w: %s", err, strings.TrimSpace(string(ee.Stderr)))
		}
		return nil, fmt.Errorf("go list ./...: %w", err)
	}
	return strings.Fields(string(out)), nil
}

// hookPackages returns the packages the peers_testenv round of make test runs:
// the packages whose files or tests differ under the tag, discovered the way
// the Makefile does.
func hookPackages(dir string) ([]string, error) {
	plain, err := goListFiles(dir, "")
	if err != nil {
		return nil, err
	}
	tagged, err := goListFiles(dir, "peers_testenv")
	if err != nil {
		return nil, err
	}
	return changedPackages(plain, tagged), nil
}

// goListFiles returns go list's output for ./... at dir, one line per package,
// as "<import path>|<Go files>|<test files>", optionally under tag.
func goListFiles(dir, tag string) (string, error) {
	args := []string{"list", "-e", "-f", `{{.ImportPath}}|{{join .GoFiles " "}}|{{join .TestGoFiles " "}}`}
	if tag != "" {
		args = append(args, "-tags", tag)
	}
	args = append(args, "./...")
	cmd := exec.Command("go", args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			return "", fmt.Errorf("go list ./...: %w: %s", err, strings.TrimSpace(string(ee.Stderr)))
		}
		return "", fmt.Errorf("go list ./...: %w", err)
	}
	return string(out), nil
}

// changedPackages returns the import paths whose listing differs between the
// plain and the tagged go list output, sorted.
func changedPackages(plain, tagged string) []string {
	parse := func(listing string) map[string]string {
		m := map[string]string{}
		for _, line := range strings.Split(listing, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			pkg, _, _ := strings.Cut(line, "|")
			m[pkg] = line
		}
		return m
	}
	before, after := parse(plain), parse(tagged)
	changed := map[string]bool{}
	for pkg, line := range before {
		if after[pkg] != line {
			changed[pkg] = true
		}
	}
	for pkg, line := range after {
		if before[pkg] != line {
			changed[pkg] = true
		}
	}
	out := make([]string, 0, len(changed))
	for pkg := range changed {
		out = append(out, pkg)
	}
	sort.Strings(out)
	return out
}

// verifyHookPackages checks that every package with peers_testenv files or
// tests belongs to exactly one part. Each part's testenv round runs only the
// hook packages TEST_PKGS selects, so a hook package in both parts would run
// twice and one in no part would not run at all.
func verifyHookPackages(parts []part, hooks []string) error {
	owners := map[string][]string{}
	for _, p := range parts {
		for _, pkg := range p.packages {
			owners[pkg] = append(owners[pkg], p.name)
		}
	}
	var errs []string
	for _, pkg := range hooks {
		switch len(owners[pkg]) {
		case 0:
			errs = append(errs, fmt.Sprintf("package %s has peers_testenv files or tests and is assigned to no part", pkg))
		case 1:
		default:
			errs = append(errs, fmt.Sprintf("package %s has peers_testenv files or tests and is assigned to parts %s", pkg, strings.Join(owners[pkg], " and ")))
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "\n"))
	}
	return nil
}
