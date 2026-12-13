// Package sdkversion is the table of SDK version files. scripts/sdk-version
// writes a release version into every file of the table, and scripts/release-check
// requires every file to keep its placeholder, so an SDK's version file is
// recorded in one place.
package sdkversion

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

// Entry is one SDK's version file.
type Entry struct {
	// File is the version file's path relative to the repository root, with
	// forward slashes.
	File string
	// Placeholder is the version the source tree holds and that a release
	// replaces with the release's version. It must occur exactly once in the
	// file.
	Placeholder string
	// Pattern finds the version value in the file's contents; its first
	// submatch is the value. It must be non-nil.
	Pattern *regexp.Regexp
}

// Table lists the version file of every SDK the release publishes.
var Table = []Entry{
	{
		File:        "sdk/python/src/peers/_version.py",
		Placeholder: "0.0.0.dev0",
		Pattern:     regexp.MustCompile(`(?m)^__version__ = "([^"]*)"$`),
	},
	{
		File:        "sdk/typescript/package.json",
		Placeholder: "0.0.0-dev",
		Pattern:     regexp.MustCompile(`(?m)^  "version": "([^"]*)"`),
	},
}

// Path returns the absolute path of e's file under root.
func (e Entry) Path(root string) string {
	return filepath.Join(root, filepath.FromSlash(e.File))
}

// Version returns the version value the file contents declare, and whether the
// pattern matches them at all.
func (e Entry) Version(contents []byte) (string, bool) {
	m := e.Pattern.FindSubmatch(contents)
	if m == nil {
		return "", false
	}
	return string(m[1]), true
}

// Replace returns the contents of e's file under root with the placeholder
// replaced by version. It reports an error when the file cannot be read or does
// not hold the placeholder exactly once; it writes nothing.
func (e Entry) Replace(root, version string) ([]byte, error) {
	data, err := os.ReadFile(e.Path(root))
	if err != nil {
		return nil, err
	}
	if n := strings.Count(string(data), e.Placeholder); n != 1 {
		return nil, fmt.Errorf("%s holds the placeholder %q %d times; it must hold it exactly once", e.File, e.Placeholder, n)
	}
	return []byte(strings.Replace(string(data), e.Placeholder, version, 1)), nil
}
