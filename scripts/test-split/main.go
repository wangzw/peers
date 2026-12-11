// Command test-split prints one part's packages for a platform's unit-test
// jobs, lists the parts, or checks that the part table covers every package of
// the module exactly once on each platform. The table is described in
// test-split.txt.
package main

import (
	_ "embed"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
)

//go:embed test-split.txt
var tableText string

// platforms lists the platforms the table partitions, in report order.
var platforms = []string{"linux", "macos"}

// part is one part of a platform's package partition.
type part struct {
	name     string
	packages []string
}

// table maps a platform to its parts.
type table map[string][]part

func main() {
	name := flag.String("part", "", "part to print, numbered from 1")
	platform := flag.String("platform", "", "platform whose part to print: linux or macos")
	check := flag.Bool("check", false, "check that the table covers every package exactly once on each platform")
	list := flag.Bool("list", false, "list every platform's parts and their packages")
	flag.Parse()

	t, err := parseTable(tableText)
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
		fail(fmt.Errorf("exactly one of -platform with -part, -check or -list is required"))
	}
	if flag.NArg() != 0 {
		fail(fmt.Errorf("unexpected argument %q", flag.Arg(0)))
	}
	if (*name == "") != (*platform == "") {
		fail(fmt.Errorf("-platform and -part must be given together"))
	}

	switch {
	case *check:
		packages, err := goPackages("")
		if err != nil {
			fail(err)
		}
		if err := verify(t, packages); err != nil {
			fail(err)
		}
		hooks, err := hookPackages("")
		if err != nil {
			fail(err)
		}
		if err := verifyHookPackages(t, hooks); err != nil {
			fail(err)
		}
		_, _ = fmt.Printf("test-split: ok: %d packages are assigned exactly once in each of the %s parts, and %d of them have peers_testenv tests\n", len(packages), strings.Join(platforms, " and "), len(hooks))
	case *list:
		for _, p := range platforms {
			for _, part := range t[p] {
				for _, pkg := range part.packages {
					_, _ = fmt.Printf("part %s %s %s\n", p, part.name, pkg)
				}
			}
		}
	default:
		p, err := findPart(t, *platform, *name)
		if err != nil {
			fail(err)
		}
		_, _ = fmt.Println(strings.Join(p.packages, " "))
	}
}

func fail(err error) {
	for _, line := range strings.Split(err.Error(), "\n") {
		_, _ = fmt.Fprintln(os.Stderr, "test-split: "+line)
	}
	os.Exit(1)
}

// parseTable parses the part table. Each non-comment line is
// "part <platform> <name> <package>...", where the platform is linux or macos
// and the name is a positive integer; a line may end in a # comment. A
// platform's parts must be numbered 1 to N without a gap, and a platform must
// have at least two parts. A package may be listed once per platform, but it
// may sit in different parts on the two platforms.
func parseTable(text string) (table, error) {
	t := table{}
	owner := map[string]map[string]string{}
	known := map[string]bool{}
	for _, p := range platforms {
		known[p] = true
		owner[p] = map[string]string{}
	}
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
			return nil, fmt.Errorf("line %d: want \"part <platform> <name> <package>...\", got %q", i+1, line)
		}
		platform, name := fields[1], fields[2]
		if !known[platform] {
			return nil, fmt.Errorf("line %d: platform %q must be one of %s", i+1, platform, strings.Join(platforms, ", "))
		}
		if n, err := strconv.Atoi(name); err != nil || n < 1 || strconv.Itoa(n) != name {
			return nil, fmt.Errorf("line %d: part name %q must be a positive integer", i+1, name)
		}
		at := -1
		for j, p := range t[platform] {
			if p.name == name {
				at = j
				break
			}
		}
		if at < 0 {
			t[platform] = append(t[platform], part{name: name})
			at = len(t[platform]) - 1
		}
		for _, pkg := range fields[3:] {
			if prev, ok := owner[platform][pkg]; ok {
				return nil, fmt.Errorf("line %d: package %s is assigned to parts %s and %s of platform %s", i+1, pkg, prev, name, platform)
			}
			owner[platform][pkg] = name
			t[platform][at].packages = append(t[platform][at].packages, pkg)
		}
	}
	for _, p := range platforms {
		parts := t[p]
		if len(parts) < 2 {
			return nil, fmt.Errorf("platform %s must define at least 2 parts, found %d", p, len(parts))
		}
		sort.Slice(parts, func(i, j int) bool {
			a, _ := strconv.Atoi(parts[i].name)
			b, _ := strconv.Atoi(parts[j].name)
			return a < b
		})
		for i, part := range parts {
			if want := strconv.Itoa(i + 1); part.name != want {
				return nil, fmt.Errorf("the parts of platform %s must be numbered 1 to %d without a gap, found %s", p, len(parts), part.name)
			}
			if len(part.packages) == 0 {
				return nil, fmt.Errorf("part %s of platform %s lists no packages", part.name, p)
			}
		}
	}
	return t, nil
}

// findPart returns the named part of one platform's table.
func findPart(t table, platform, name string) (part, error) {
	parts, ok := t[platform]
	if !ok {
		return part{}, fmt.Errorf("platform %q is not in the table", platform)
	}
	for _, p := range parts {
		if p.name == name {
			return p, nil
		}
	}
	return part{}, fmt.Errorf("part %q of platform %s is not in the table", name, platform)
}

// verify checks each platform's part of the table against the packages go list
// reports: every package the module has is assigned to exactly one part of
// every platform, and every package the table lists exists.
func verify(t table, all []string) error {
	inAll := map[string]bool{}
	for _, pkg := range all {
		inAll[pkg] = true
	}
	var errs []string
	for _, platform := range platforms {
		owners := map[string][]string{}
		for _, p := range t[platform] {
			for _, pkg := range p.packages {
				owners[pkg] = append(owners[pkg], p.name)
			}
		}
		for _, pkg := range all {
			switch len(owners[pkg]) {
			case 0:
				errs = append(errs, fmt.Sprintf("package %s is assigned to no part of platform %s", pkg, platform))
			case 1:
			default:
				errs = append(errs, fmt.Sprintf("package %s is assigned to parts %s of platform %s", pkg, strings.Join(owners[pkg], " and "), platform))
			}
		}
		for _, p := range t[platform] {
			for _, pkg := range p.packages {
				if !inAll[pkg] {
					errs = append(errs, fmt.Sprintf("part %s of platform %s lists package %s, which go list ./... does not report", p.name, platform, pkg))
				}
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
// tests belongs to exactly one part on each platform. Each part's testenv
// round runs only the hook packages TEST_PKGS selects, so a hook package in
// both parts would run twice and one in no part would not run at all.
func verifyHookPackages(t table, hooks []string) error {
	var errs []string
	for _, platform := range platforms {
		owners := map[string][]string{}
		for _, p := range t[platform] {
			for _, pkg := range p.packages {
				owners[pkg] = append(owners[pkg], p.name)
			}
		}
		for _, pkg := range hooks {
			switch len(owners[pkg]) {
			case 0:
				errs = append(errs, fmt.Sprintf("package %s has peers_testenv files or tests and is assigned to no part of platform %s", pkg, platform))
			case 1:
			default:
				errs = append(errs, fmt.Sprintf("package %s has peers_testenv files or tests and is assigned to parts %s of platform %s", pkg, strings.Join(owners[pkg], " and "), platform))
			}
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "\n"))
	}
	return nil
}
