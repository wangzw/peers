// Command sdk-version writes a release version into every SDK version file of
// the shared table. It accepts only the form vX.Y.Z and replaces each file's
// placeholder with the version without its v; when any file cannot be read or
// does not hold its placeholder exactly once, it changes no file.
package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/wangzw/peers/scripts/internal/sdkversion"
)

// versionRE is the accepted version form. Each component is a decimal number
// without a leading zero.
var versionRE = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)

func main() {
	os.Exit(run(os.Args[1:], os.Stderr))
}

// run is the testable entry point. It returns 0 when every version file was
// written, 1 when a file cannot be read or does not hold its placeholder
// exactly once or cannot be written, and 2 for a missing or unknown flag, a
// positional argument, or a version not of the form vX.Y.Z. Every version file
// is read and checked before any is written.
func run(args []string, stderr io.Writer) int {
	return runWith(args, sdkversion.Table, stderr)
}

// runWith is run over table. The tests pass a table of their own.
func runWith(args []string, table []sdkversion.Entry, stderr io.Writer) int {
	fs := flag.NewFlagSet("sdk-version", flag.ContinueOnError)
	fs.SetOutput(stderr)
	version := fs.String("version", "", "release version to write, in the form vX.Y.Z")
	repo := fs.String("repo", ".", "repository whose SDK version files are written")
	if err := fs.Parse(args); err != nil {
		// flag has already written the error and usage to stderr.
		return 2
	}
	if fs.NArg() > 0 {
		writef(stderr, "sdk-version: unexpected positional arguments: %s\n", strings.Join(fs.Args(), " "))
		return 2
	}
	if *version == "" {
		writef(stderr, "sdk-version: -version is required\n")
		return 2
	}
	m := versionRE.FindStringSubmatch(*version)
	if m == nil {
		writef(stderr, "sdk-version: version %q is not of the form vX.Y.Z\n", *version)
		return 2
	}
	plain := strings.Join(m[1:], ".")

	type pending struct {
		path string
		data []byte
	}
	var writes []pending
	var problems []string
	for _, entry := range table {
		data, err := entry.Replace(*repo, plain)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		writes = append(writes, pending{path: entry.Path(*repo), data: data})
	}
	if len(problems) > 0 {
		for _, problem := range problems {
			writef(stderr, "sdk-version: %s\n", problem)
		}
		return 1
	}
	for _, w := range writes {
		if err := os.WriteFile(w.path, w.data, 0o644); err != nil {
			writef(stderr, "sdk-version: writing %s: %s\n", filepath.Clean(w.path), err)
			return 1
		}
	}
	return 0
}

// writef writes a diagnostic. A failed write leaves nothing better to report it
// to, so the error is deliberately dropped; the exit code still reports the
// failure that produced the diagnostic.
func writef(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}
