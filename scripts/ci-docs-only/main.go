// Command ci-docs-only decides whether a pull request changes documentation
// only.
//
// It reads the diff between -base and -head in the repository, as
// git diff --no-renames --name-only base...head, and prints one line,
// docs_only=true or docs_only=false, to standard output. A changed path is
// documentation when it is under docs/ and is not a document a test reads (a
// reference page under docs/site/content/{en,zh}/docs/reference/, a
// requirement file under docs/prd/features/, or docs/design/architecture.md),
// or when it is one of the documentation files outside docs/ that the
// classifier lists: README.md, CLAUDE.md, CHANGELOG.md,
// sdk/typescript/README.md, test/realagent/README.md, scripts/demo/README.md,
// and Markdown files under .claude/skills/. The diff is documentation-only
// when every changed path is documentation. It prints one line to standard
// error naming the decision and the paths behind it. A git failure prints the
// reason and exits 1, which the caller treats as a whole run.
//
// A rename is read with --no-renames, so both its old and its new path are
// listed: a rename into documentation or out of it is never documentation-only.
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

// run parses args, classifies the diff between base and head, and returns the
// process exit status.
func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("ci-docs-only", flag.ContinueOnError)
	fs.SetOutput(stderr)
	repo := fs.String("repo", ".", "repository to read the diff from")
	base := fs.String("base", "", "base revision of the diff")
	head := fs.String("head", "", "head revision of the diff")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "ci-docs-only: unexpected argument %q\n", fs.Arg(0))
		return 2
	}
	if *base == "" || *head == "" {
		_, _ = fmt.Fprintln(stderr, "ci-docs-only: both -base and -head are required")
		return 2
	}
	paths, err := changedPaths(*repo, *base, *head)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "ci-docs-only: %v; running the whole workflow\n", err)
		return 1
	}
	docsOnly, line := classify(paths)
	_, _ = fmt.Fprintf(stderr, "docs_only=%t: %s\n", docsOnly, line)
	if docsOnly {
		_, _ = fmt.Fprintln(stdout, "docs_only=true")
	} else {
		_, _ = fmt.Fprintln(stdout, "docs_only=false")
	}
	return 0
}
