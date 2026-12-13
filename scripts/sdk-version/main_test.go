package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/scripts/internal/sdkversion"
)

// pythonVersionFile is the Python SDK's version file path relative to a
// repository root.
const pythonVersionFile = "sdk/python/src/peers/_version.py"

func pythonVersionText(version string) string {
	return "\"\"\"The Python SDK's version.\"\"\"\n\n__version__ = \"" + version + "\"\n"
}

// typeScriptVersionFile is the TypeScript SDK's version file path relative to a
// repository root, and typeScriptVersionText returns a package.json holding
// version in its top-level version field, with the bytes a release must leave
// alone.
const typeScriptVersionFile = "sdk/typescript/package.json"

func typeScriptVersionText(version string) string {
	return `{
  "name": "@wangzw85/peers",
  "version": "` + version + `",
  "private": true,
  "scripts": {
    "build": "tsc"
  }
}
`
}

// writeFile writes content at the root-relative path in dir and returns the
// absolute path.
func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating the directory for %s: %v", name, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", name, err)
	}
	return path
}

// readText returns the text of path.
func readText(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return string(data)
}

// TestRunWritesVersion checks that a tag version is written into the Python
// version file and the TypeScript package, without its v, and that every other
// byte stays.
func TestRunWritesVersion(t *testing.T) {
	tests := []struct {
		version string
		want    string
	}{
		{version: "v1.2.3", want: "1.2.3"},
		{version: "v0.0.0", want: "0.0.0"},
		{version: "v10.20.30", want: "10.20.30"},
	}
	for _, tt := range tests {
		t.Run(tt.version, func(t *testing.T) {
			dir := t.TempDir()
			python := writeFile(t, dir, pythonVersionFile, pythonVersionText("0.0.0.dev0"))
			typeScript := writeFile(t, dir, typeScriptVersionFile, typeScriptVersionText("0.0.0-dev"))

			var stderr bytes.Buffer
			if exit := runWith([]string{"-version", tt.version, "-repo", dir}, sdkversion.Table, &stderr); exit != 0 {
				t.Fatalf("run() = %d, want 0 (stderr: %s)", exit, stderr.String())
			}
			if got, want := readText(t, python), pythonVersionText(tt.want); got != want {
				t.Errorf("the Python version file holds %q, want %q", got, want)
			}
			if got, want := readText(t, typeScript), typeScriptVersionText(tt.want); got != want {
				t.Errorf("the TypeScript package holds %q, want %q", got, want)
			}
		})
	}
}

// TestRunRefusesVersionForms checks that a version not of the form vX.Y.Z exits
// 2 and leaves the version file unchanged.
func TestRunRefusesVersionForms(t *testing.T) {
	for _, version := range []string{"v1.2", "1.2.3", "v1.2.3-rc.1", "v01.2.3", "v1.2.3.4", "v", "v1.2.03"} {
		t.Run(version, func(t *testing.T) {
			dir := t.TempDir()
			python := writeFile(t, dir, pythonVersionFile, pythonVersionText("0.0.0.dev0"))
			typeScript := writeFile(t, dir, typeScriptVersionFile, typeScriptVersionText("0.0.0-dev"))

			var stderr bytes.Buffer
			if exit := runWith([]string{"-version", version, "-repo", dir}, sdkversion.Table, &stderr); exit != 2 {
				t.Fatalf("run() = %d, want 2 (stderr: %s)", exit, stderr.String())
			}
			if got, want := readText(t, python), pythonVersionText("0.0.0.dev0"); got != want {
				t.Errorf("the Python version file changed to %q", got)
			}
			if got, want := readText(t, typeScript), typeScriptVersionText("0.0.0-dev"); got != want {
				t.Errorf("the TypeScript package changed to %q", got)
			}
		})
	}
}

// TestRunRefusesPlaceholderProblems checks that a version file holding its
// placeholder twice, or not at all, exits 1 and is left unchanged.
func TestRunRefusesPlaceholderProblems(t *testing.T) {
	tests := []struct {
		name     string
		contents string
	}{
		{name: "twice", contents: "__version__ = \"0.0.0.dev0\"\nother = \"0.0.0.dev0\"\n"},
		{name: "not at all", contents: "__version__ = \"1.2.3\"\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			python := writeFile(t, dir, pythonVersionFile, tt.contents)
			typeScript := writeFile(t, dir, typeScriptVersionFile, typeScriptVersionText("0.0.0-dev"))

			var stderr bytes.Buffer
			if exit := runWith([]string{"-version", "v1.2.3", "-repo", dir}, sdkversion.Table, &stderr); exit != 1 {
				t.Fatalf("run() = %d, want 1 (stderr: %s)", exit, stderr.String())
			}
			if got := readText(t, python); got != tt.contents {
				t.Errorf("the Python version file changed to %q", got)
			}
			if got, want := readText(t, typeScript), typeScriptVersionText("0.0.0-dev"); got != want {
				t.Errorf("the TypeScript package changed to %q", got)
			}
		})
	}
}

// TestRunChangesNoFileWhenOneRowFails checks that a failure on a later row
// leaves an earlier row's file unchanged.
func TestRunChangesNoFileWhenOneRowFails(t *testing.T) {
	dir := t.TempDir()
	first := writeFile(t, dir, "a/_version.py", pythonVersionText("0.0.0.dev0"))
	second := writeFile(t, dir, "b/_version.py", "__version__ = \"1.2.3\"\n")
	table := []sdkversion.Entry{
		{File: "a/_version.py", Placeholder: "0.0.0.dev0", Pattern: sdkversion.Table[0].Pattern},
		{File: "b/_version.py", Placeholder: "0.0.0.dev0", Pattern: sdkversion.Table[0].Pattern},
	}

	var stderr bytes.Buffer
	if exit := runWith([]string{"-version", "v1.2.3", "-repo", dir}, table, &stderr); exit != 1 {
		t.Fatalf("run() = %d, want 1 (stderr: %s)", exit, stderr.String())
	}
	if got, want := readText(t, first), pythonVersionText("0.0.0.dev0"); got != want {
		t.Errorf("the first version file changed to %q", got)
	}
	if got, want := readText(t, second), "__version__ = \"1.2.3\"\n"; got != want {
		t.Errorf("the second version file changed to %q", got)
	}
}

// TestRunReportsUnreadableVersionFile checks that a version file that cannot be
// read exits 1 with a diagnostic naming it.
func TestRunReportsUnreadableVersionFile(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, dir, typeScriptVersionFile, typeScriptVersionText("0.0.0-dev"))

	var stderr bytes.Buffer
	if exit := runWith([]string{"-version", "v1.2.3", "-repo", dir}, sdkversion.Table, &stderr); exit != 1 {
		t.Fatalf("run() = %d, want 1 (stderr: %s)", exit, stderr.String())
	}
	if !strings.Contains(stderr.String(), pythonVersionFile) {
		t.Errorf("stderr %q does not name %s", stderr.String(), pythonVersionFile)
	}
}

// TestRunBadFlags checks that a missing version, an unknown flag and a
// positional argument exit 2.
func TestRunBadFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "missing version", args: nil},
		{name: "unknown flag", args: []string{"-bogus"}},
		{name: "missing flag value", args: []string{"-version"}},
		{name: "positional argument", args: []string{"-version", "v1.2.3", "extra"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr bytes.Buffer
			if exit := run(tt.args, &stderr); exit != 2 {
				t.Fatalf("run(%q) = %d, want 2 (stderr: %s)", tt.args, exit, stderr.String())
			}
			if stderr.Len() == 0 {
				t.Errorf("run(%q) wrote no diagnostic to stderr, want one", tt.args)
			}
		})
	}
}
