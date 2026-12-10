// Command scope-suggest suggests the mechanical floor of a merge-train
// segment's test scope from its diff.
//
// It writes an I1 scope file for the changes in git diff base..head of the
// repository it runs in, reading the tree at head. The file is the header line,
// then unit and e2e entries each with the reason it was suggested, then comment
// lines. A change that forces no full and reaches no test is the header, a none
// line and the comment lines. A changed package that no rule maps gets a comment
// for the engineer's judgement; a path no rule covers gets "no rule maps
// <path>". Every changed path ends in a reason or a comment.
//
// The rules:
//
//   - Forced-full paths. A change to one of the paths in the table printed by
//     -list-full makes the output the header and a single full line, since the
//     segment runs the full suite.
//   - Unit test closure. A changed package is a package whose directory holds a
//     changed .go file that builds in the unit round, or a changed non-Go file
//     directly in it or under its testdata. Its unit entry is the whole package
//     whose test binary's dependency closure holds a changed package
//     (go list -e -test -deps), plus the package of every changed _test.go file
//     that neither build tag e2e nor e2e_darwin excludes.
//   - End-to-end test index. The _test.go files under test/e2e are indexed by
//     package, build round, top-level tests, imports of this module and
//     harness.Topo* references, together with the compose file each harness
//     topology names.
//   - Changed end-to-end files. A changed e2e test file gives its tests, a
//     helper file the tests of its package that reach it, a TestMain file the
//     whole package, a changed test-support package the tests of the scenarios
//     that import it, and a changed compose topology file the tests that use its
//     topologies.
//   - Requirement chain. A changed package under internal/, cmd/ or pkg/ maps
//     to its module's design document; the requirement ids that document cites
//     contribute the tests their E2E test lines cite and the scenario tests
//     named TestREQ<Feature><nnn>.
//   - Document readers. A changed reference page, requirements file, run-relay
//     guide or install script contributes the tests that read it.
//
// The tree at head is exported with git archive into a temporary directory,
// which is removed on every exit path. The forced-full decision is made before
// any go list, so a forced-full change is reported even when the module cache
// cannot satisfy it; otherwise the tool runs local git and go list with
// GOPROXY=off, so a missing module is an error, never a download. It changes
// nothing in the repository.
//
// Exit status is 0 when a scope or a full line was written, and 2 on a usage,
// git or go list error, with one line on standard error.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run parses args, writes the scope file to stdout or the -o file, and returns
// the process exit status.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("scope-suggest", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	base := fs.String("base", "", "base revision of the diff")
	head := fs.String("head", "", "head revision of the diff, whose tree is read")
	out := fs.String("o", "", "write the scope file here instead of standard output")
	listFull := fs.Bool("list-full", false, "print the forced-full path table")
	if err := fs.Parse(args); err != nil {
		report(stderr, "scope-suggest: %v\n", err)
		return 2
	}
	if fs.NArg() > 0 {
		report(stderr, "scope-suggest: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *listFull {
		if *base != "" || *head != "" || *out != "" {
			report(stderr, "scope-suggest: -list-full takes no other flag\n")
			return 2
		}
		report(stdout, "%s", listFullTable())
		return 0
	}
	if *base == "" || *head == "" {
		report(stderr, "scope-suggest: both -base and -head are required\n")
		return 2
	}
	repo, err := os.Getwd()
	if err != nil {
		report(stderr, "scope-suggest: %v\n", err)
		return 2
	}
	text, err := suggest(repo, *base, *head)
	if err != nil {
		report(stderr, "scope-suggest: %v\n", err)
		return 2
	}
	if *out != "" {
		if err := os.WriteFile(*out, []byte(text), 0o644); err != nil {
			report(stderr, "scope-suggest: write %s: %v\n", *out, err)
			return 2
		}
		return 0
	}
	if _, err := io.WriteString(stdout, text); err != nil {
		report(stderr, "scope-suggest: %v\n", err)
		return 2
	}
	return 0
}

// report writes one line to w and ignores its error, so a closed stream is not
// a second failure.
func report(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}
