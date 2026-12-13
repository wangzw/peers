package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/testkit/systemtmp"
)

// fixture is a temporary repository prepared for one test.
type fixture struct {
	dir   string
	first string // the commit before the release preparation
	head  string // the release preparation commit
}

// pythonVersionFile is the Python SDK's version file, and pythonPlaceholder is
// the version the source tree must hold.
const (
	pythonVersionFile = "sdk/python/src/peers/_version.py"
	pythonPlaceholder = "0.0.0.dev0"
)

// pythonVersionText returns a Python version file that holds version.
func pythonVersionText(version string) string {
	return "\"\"\"The Python SDK's version.\"\"\"\n\n__version__ = \"" + version + "\"\n"
}

// typeScriptVersionFile is the TypeScript SDK's version file, and
// typeScriptPlaceholder is the version the source tree must hold.
const (
	typeScriptVersionFile = "sdk/typescript/package.json"
	typeScriptPlaceholder = "0.0.0-dev"
)

// typeScriptVersionText returns a package.json that holds version.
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

// isolateGit keeps git away from the developer's configuration and fixes the
// commit identity, so the fixtures behave the same on every machine.
func isolateGit(t *testing.T) {
	t.Helper()
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_AUTHOR_NAME", "release-check")
	t.Setenv("GIT_AUTHOR_EMAIL", "release-check@example.com")
	t.Setenv("GIT_COMMITTER_NAME", "release-check")
	t.Setenv("GIT_COMMITTER_EMAIL", "release-check@example.com")
	t.Setenv("GIT_TERMINAL_PROMPT", "0")
}

// runGit runs one git command in dir and returns its trimmed output.
func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// newFixture creates an empty repository on main.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	isolateGit(t)
	dir := t.TempDir()
	runGit(t, dir, "init", "--quiet", "--initial-branch=main")
	return &fixture{dir: dir}
}

// write writes one file in the repository.
func (f *fixture) write(t *testing.T, name, content string) {
	t.Helper()
	path := filepath.Join(f.dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating the directory for %s: %v", name, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", name, err)
	}
}

// commit stages everything and commits it, returning the new commit.
func (f *fixture) commit(t *testing.T, message string) string {
	t.Helper()
	runGit(t, f.dir, "add", "-A")
	runGit(t, f.dir, "commit", "--quiet", "-m", message)
	return runGit(t, f.dir, "rev-parse", "HEAD")
}

// setOriginMain points the fake origin/main ref at commit.
func (f *fixture) setOriginMain(t *testing.T, commit string) {
	t.Helper()
	runGit(t, f.dir, "update-ref", "refs/remotes/origin/main", commit)
}

// prepareWith builds a repository prepared for release v0.6.2: the first commit
// holds the previous state with a v0.6.0 tag, the second writes makefile as the
// release Makefile, and origin/main points at the second commit.
func prepareWith(t *testing.T, makefile string) *fixture {
	t.Helper()
	return prepareFiles(t, makefile, "## [0.6.2] - 2026-12-01\n\nNext release.\n")
}

// prepareFiles is prepareWith with the CHANGELOG.md written by the second commit.
func prepareFiles(t *testing.T, makefile, changelog string) *fixture {
	t.Helper()
	f := newFixture(t)
	f.write(t, "Makefile", "RELEASE_NOTES_VERSION ?= v0.6.1\n")
	f.write(t, "CHANGELOG.md", "## [0.6.1] - 2026-11-01\n\nPrevious release.\n")
	f.write(t, ".gitignore", "dist/\n")
	f.write(t, pythonVersionFile, pythonVersionText(pythonPlaceholder))
	f.write(t, typeScriptVersionFile, typeScriptVersionText(typeScriptPlaceholder))
	f.first = f.commit(t, "the previous release")
	runGit(t, f.dir, "tag", "-a", "v0.6.0", "-m", "previous release", f.first)
	f.write(t, "Makefile", withTSSwitch(makefile))
	f.write(t, "CHANGELOG.md", changelog)
	f.head = f.commit(t, "prepare v0.6.2")
	f.setOriginMain(t, f.head)
	return f
}

// withTSSwitch appends the default TypeScript release switch to a fixture
// Makefile that does not set it, so a test names the switch only when it checks
// it.
func withTSSwitch(makefile string) string {
	if strings.Contains(makefile, "TS_SDK_RELEASE") {
		return makefile
	}
	return makefile + "TS_SDK_RELEASE = off\n"
}

// prepare builds the passing fixture.
func prepare(t *testing.T) *fixture {
	t.Helper()
	return prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.2\n")
}

// breakGitSubcommand puts a git wrapper first on PATH that fails when subcommand
// is invoked, leaving every other subcommand to the real git.
func breakGitSubcommand(t *testing.T, subcommand string) {
	t.Helper()
	real, err := exec.LookPath("git")
	if err != nil {
		t.Fatalf("looking up git: %v", err)
	}
	script := "#!/bin/sh\n" +
		"for arg in \"$@\"; do\n" +
		"\tif [ \"$arg\" = '" + subcommand + "' ]; then\n" +
		"\t\techo 'simulated failure' >&2\n" +
		"\t\texit 1\n" +
		"\tfi\n" +
		"done\n" +
		"exec '" + real + "' \"$@\"\n"
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0o755); err != nil {
		t.Fatalf("writing the git wrapper: %v", err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// TestRun checks the exit code and the reported problems for a passing release
// and for each precondition failing on its own.
func TestRun(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(t *testing.T) *fixture
		version    string
		wantExit   int
		wantCount  int
		wantPhrase []string
	}{
		{
			name:     "passes",
			setup:    prepare,
			version:  "v0.6.2",
			wantExit: 0,
		},
		{
			name: "passes with an annotated tag at HEAD",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "tag", "-a", "v0.6.2", "-m", "release", f.head)
				return f
			},
			version:  "v0.6.2",
			wantExit: 0,
		},
		{
			name: "passes with a lightweight tag at HEAD",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "tag", "v0.6.2", f.head)
				return f
			},
			version:  "v0.6.2",
			wantExit: 0,
		},
		{
			name: "ignores tags of another form",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "tag", "-a", "v0.7", "-m", "other form", f.first)
				runGit(t, f.dir, "tag", "-a", "nightly", "-m", "other form", f.first)
				return f
			},
			version:  "v0.6.2",
			wantExit: 0,
		},
		{
			name:       "refuses a version without v",
			setup:      prepare,
			version:    "0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"not of the form vX.Y.Z"},
		},
		{
			name:       "refuses a prerelease version",
			setup:      prepare,
			version:    "v0.6.2-rc.1",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"not of the form vX.Y.Z"},
		},
		{
			name:       "refuses a leading zero",
			setup:      prepare,
			version:    "v0.6.02",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"not of the form vX.Y.Z"},
		},
		{
			name: "refuses a tag equal to the version that is not at HEAD",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "tag", "-a", "v0.6.2", "-m", "old release", f.first)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"tag v0.6.2 already exists and does not point at HEAD"},
		},
		{
			name: "reports a tag that does not peel to a commit",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				tree := runGit(t, f.dir, "rev-parse", "HEAD^{tree}")
				runGit(t, f.dir, "tag", "v0.6.2", tree)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot resolve tag v0.6.2"},
		},
		{
			name: "refuses a version lower than an existing tag",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "tag", "-a", "v0.7.0", "-m", "newer release", f.first)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"not higher than existing tag v0.7.0"},
		},
		{
			name: "reads the tag list despite a column configuration",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "config", "column.ui", "always")
				runGit(t, f.dir, "tag", "-a", "v0.7.0", "-m", "newer release", f.first)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"not higher than existing tag v0.7.0"},
		},
		{
			name: "refuses a HEAD outside origin/main",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.setOriginMain(t, f.first)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"HEAD is not an ancestor of refs/remotes/origin/main"},
		},
		{
			name: "refuses a missing origin/main",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "update-ref", "-d", "refs/remotes/origin/main")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"refs/remotes/origin/main does not exist"},
		},
		{
			name:       "refuses a Makefile left at the previous version",
			setup:      func(t *testing.T) *fixture { return prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.1\n") },
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{`sets RELEASE_NOTES_VERSION to "v0.6.1", not "v0.6.2"`},
		},
		{
			name:       "refuses a Makefile without the assignment",
			setup:      func(t *testing.T) *fixture { return prepareWith(t, "VERSION ?= v0.6.2\n") },
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"has no RELEASE_NOTES_VERSION assignment"},
		},
		{
			name: "refuses a repeated RELEASE_NOTES_VERSION assignment",
			setup: func(t *testing.T) *fixture {
				return prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.2\nRELEASE_NOTES_VERSION := v0.6.1\n")
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"assigns RELEASE_NOTES_VERSION on 2 lines"},
		},
		{
			name: "passes with TS_SDK_RELEASE on",
			setup: func(t *testing.T) *fixture {
				return prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.2\nTS_SDK_RELEASE = on\n")
			},
			version:  "v0.6.2",
			wantExit: 0,
		},
		{
			name: "passes with TS_SDK_RELEASE off",
			setup: func(t *testing.T) *fixture {
				return prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.2\nTS_SDK_RELEASE = off\n")
			},
			version:  "v0.6.2",
			wantExit: 0,
		},
		{
			name: "refuses a TS_SDK_RELEASE value other than on or off",
			setup: func(t *testing.T) *fixture {
				return prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.2\nTS_SDK_RELEASE = yes\n")
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{`sets TS_SDK_RELEASE to "yes", not "on" or "off"`},
		},
		{
			name: "refuses a TS_SDK_RELEASE value with a trailing space",
			setup: func(t *testing.T) *fixture {
				return prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.2\nTS_SDK_RELEASE = off \n")
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{`sets TS_SDK_RELEASE to "off "`},
		},
		{
			name: "reports a Makefile that cannot be read",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "rm", "--quiet", "Makefile")
				head := f.commit(t, "drop the Makefile")
				f.setOriginMain(t, head)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot read", "Makefile"},
		},
		{
			name: "reports a CHANGELOG.md that cannot be read",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "rm", "--quiet", "CHANGELOG.md")
				head := f.commit(t, "drop the changelog")
				f.setOriginMain(t, head)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot read", "CHANGELOG.md"},
		},
		{
			name: "refuses a changelog date of TBD",
			setup: func(t *testing.T) *fixture {
				return prepareFiles(t, "RELEASE_NOTES_VERSION ?= v0.6.2\n", "## [0.6.2] - TBD\n\nNext release.\n")
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"not a YYYY-MM-DD calendar date", "TBD"},
		},
		{
			name: "refuses an impossible changelog date",
			setup: func(t *testing.T) *fixture {
				return prepareFiles(t, "RELEASE_NOTES_VERSION ?= v0.6.2\n", "## [0.6.2] - 2026-13-01\n\nNext release.\n")
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"not a YYYY-MM-DD calendar date", "2026-13-01"},
		},
		{
			name: "refuses a changelog without the version section",
			setup: func(t *testing.T) *fixture {
				return prepareFiles(t, "RELEASE_NOTES_VERSION ?= v0.6.2\n", "## [0.6.1] - 2026-11-01\n\nPrevious release.\n")
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"has no section for version 0.6.2"},
		},
		{
			name: "refuses a changed SDK version",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, pythonVersionFile, pythonVersionText("1.2.3"))
				head := f.commit(t, "change the SDK version")
				f.setOriginMain(t, head)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{pythonVersionFile, "1.2.3", pythonPlaceholder},
		},
		{
			name: "refuses a changed TypeScript SDK version",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, typeScriptVersionFile, typeScriptVersionText("1.2.3"))
				head := f.commit(t, "change the TypeScript SDK version")
				f.setOriginMain(t, head)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{typeScriptVersionFile, "1.2.3", typeScriptPlaceholder},
		},
		{
			name: "refuses a repeated SDK placeholder",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, pythonVersionFile, "__version__ = \"0.0.0.dev0\"\nother = \"0.0.0.dev0\"\n")
				head := f.commit(t, "repeat the SDK placeholder")
				f.setOriginMain(t, head)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{pythonVersionFile, "2 times"},
		},
		{
			name: "refuses an SDK version file without a version",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, pythonVersionFile, "# no version here\n")
				head := f.commit(t, "drop the SDK version line")
				f.setOriginMain(t, head)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"declares no version", pythonPlaceholder},
		},
		{
			name: "refuses a missing SDK version file",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "rm", "--quiet", pythonVersionFile)
				head := f.commit(t, "drop the SDK version file")
				f.setOriginMain(t, head)
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot read", pythonVersionFile},
		},
		{
			name: "refuses a modified tracked file",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, ".gitignore", "dist/\ncoverage/\n")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"the working tree is dirty"},
		},
		{
			name: "refuses an untracked file",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, "notes.txt", "untracked\n")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"the working tree is dirty", "notes.txt"},
		},
		{
			name: "refuses a staged new file",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, "notes.txt", "staged\n")
				runGit(t, f.dir, "add", "notes.txt")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"the working tree is dirty", "notes.txt"},
		},
		{
			name: "refuses a self-ignoring untracked .gitignore",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, "extra/.gitignore", "*\n")
				f.write(t, "extra/f", "untracked\n")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"the working tree is dirty", "extra/.gitignore"},
		},
		{
			name: "refuses a modified skip-worktree file",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "update-index", "--skip-worktree", ".gitignore")
				f.write(t, ".gitignore", "dist/\ncoverage/\n")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"the working tree is dirty", ".gitignore"},
		},
		{
			name: "refuses a modified assume-unchanged file",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				runGit(t, f.dir, "update-index", "--assume-unchanged", ".gitignore")
				f.write(t, ".gitignore", "dist/\ncoverage/\n")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"the working tree is dirty", ".gitignore"},
		},
		{
			name: "refuses a file hidden by core.excludesFile",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				excludes := filepath.Join(t.TempDir(), "ignore")
				if err := os.WriteFile(excludes, []byte("notes.txt\n"), 0o644); err != nil {
					t.Fatalf("writing the global excludes file: %v", err)
				}
				runGit(t, f.dir, "config", "core.excludesFile", excludes)
				f.write(t, "notes.txt", "untracked\n")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"the working tree is dirty", "notes.txt"},
		},
		{
			name: "reports a repository without HEAD",
			setup: func(t *testing.T) *fixture {
				isolateGit(t)
				return &fixture{dir: systemtmp.Dir(t)}
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot resolve HEAD"},
		},
		{
			name: "reports a failed tag list",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				breakGitSubcommand(t, "for-each-ref")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot list tags"},
		},
		{
			name: "reports a failed working tree status",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				breakGitSubcommand(t, "status")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot read the working tree status"},
		},
		{
			name: "reports a failed untracked file list",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				breakGitSubcommand(t, "ls-files")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  1,
			wantPhrase: []string{"cannot list untracked files"},
		},
		{
			name: "accepts an ignored file",
			setup: func(t *testing.T) *fixture {
				f := prepare(t)
				f.write(t, "dist/output.txt", "ignored\n")
				return f
			},
			version:  "v0.6.2",
			wantExit: 0,
		},
		{
			name: "reports every failed precondition",
			setup: func(t *testing.T) *fixture {
				f := prepareWith(t, "RELEASE_NOTES_VERSION ?= v0.6.1\n")
				f.write(t, "notes.txt", "untracked\n")
				return f
			},
			version:    "v0.6.2",
			wantExit:   1,
			wantCount:  2,
			wantPhrase: []string{"sets RELEASE_NOTES_VERSION", "the working tree is dirty"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := tt.setup(t)
			var stderr bytes.Buffer
			exit := run([]string{"-version", tt.version, "-repo", f.dir}, &stderr)
			if exit != tt.wantExit {
				t.Fatalf("run() = %d, want %d (stderr: %s)", exit, tt.wantExit, stderr.String())
			}

			lines := nonEmptyLines(stderr.String())
			if len(lines) != tt.wantCount {
				t.Fatalf("run() reported %d lines, want %d: %q", len(lines), tt.wantCount, stderr.String())
			}
			for _, line := range lines {
				if !strings.HasPrefix(line, "release-check: ") {
					t.Errorf("line %q does not start with %q", line, "release-check: ")
				}
			}
			for _, phrase := range tt.wantPhrase {
				if !strings.Contains(stderr.String(), phrase) {
					t.Errorf("stderr %q does not contain %q", stderr.String(), phrase)
				}
			}
		})
	}
}

// TestRunBadFlags checks that a missing or unknown flag and a positional
// argument exit 2.
func TestRunBadFlags(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{name: "missing version", args: nil},
		{name: "unknown flag", args: []string{"-bogus"}},
		{name: "missing flag value", args: []string{"-version"}},
		{name: "positional argument", args: []string{"-version", "v0.6.2", "extra"}},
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

// TestReleaseNotesVersion checks that each assignment form is read, that a
// comment is stripped, that every assignment line is counted, and that a recipe
// line or a missing assignment is not.
func TestReleaseNotesVersion(t *testing.T) {
	tests := []struct {
		name  string
		text  string
		want  string
		count int
	}{
		{name: "equals", text: "RELEASE_NOTES_VERSION = v0.6.2\n", want: "v0.6.2", count: 1},
		{name: "colon equals", text: "RELEASE_NOTES_VERSION := v0.6.2\n", want: "v0.6.2", count: 1},
		{name: "question equals", text: "RELEASE_NOTES_VERSION ?= v0.6.2\n", want: "v0.6.2", count: 1},
		{name: "plus equals", text: "RELEASE_NOTES_VERSION += x\n", want: "x", count: 1},
		{name: "override", text: "override RELEASE_NOTES_VERSION := v0.6.2\n", want: "v0.6.2", count: 1},
		{name: "export", text: "export RELEASE_NOTES_VERSION ?= v0.6.2\n", want: "v0.6.2", count: 1},
		{name: "override export", text: "override export RELEASE_NOTES_VERSION = v0.6.2\n", want: "v0.6.2", count: 1},
		{name: "trailing comment", text: "RELEASE_NOTES_VERSION ?= v0.6.2 # bump\n", want: "v0.6.2", count: 1},
		{name: "trailing spaces", text: "RELEASE_NOTES_VERSION ?= v0.6.2   \n", want: "v0.6.2", count: 1},
		{name: "empty value", text: "RELEASE_NOTES_VERSION ?=\n", want: "", count: 1},
		{name: "repeated", text: "RELEASE_NOTES_VERSION ?= v0.6.2\nRELEASE_NOTES_VERSION := v0.6.1\n", want: "v0.6.2", count: 2},
		{name: "recipe line", text: "target:\n\tgo run ./scripts/release-notes -version $(RELEASE_NOTES_VERSION)\n", count: 0},
		{name: "missing", text: "VERSION ?= v0.6.2\n", count: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, count := releaseNotesVersion(tt.text)
			if count != tt.count {
				t.Fatalf("releaseNotesVersion() count = %d, want %d", count, tt.count)
			}
			if got != tt.want {
				t.Errorf("releaseNotesVersion() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestTSDKReleaseValue checks that each assignment form is read, that the value
// is not trimmed, that a comment is stripped the way make strips it, and that a
// recipe line or a missing assignment is not an assignment.
func TestTSDKReleaseValue(t *testing.T) {
	tests := []struct {
		name  string
		text  string
		want  string
		count int
	}{
		{name: "equals", text: "TS_SDK_RELEASE = on\n", want: "on", count: 1},
		{name: "colon equals", text: "TS_SDK_RELEASE := off\n", want: "off", count: 1},
		{name: "question equals", text: "TS_SDK_RELEASE ?= off\n", want: "off", count: 1},
		{name: "override export", text: "override export TS_SDK_RELEASE = on\n", want: "on", count: 1},
		{name: "trailing space kept", text: "TS_SDK_RELEASE = off \n", want: "off ", count: 1},
		{name: "trailing comment leaves the space", text: "TS_SDK_RELEASE = off # switch\n", want: "off ", count: 1},
		{name: "carriage return", text: "TS_SDK_RELEASE = off\r\n", want: "off", count: 1},
		{name: "empty value", text: "TS_SDK_RELEASE =\n", want: "", count: 1},
		{name: "repeated", text: "TS_SDK_RELEASE = on\nTS_SDK_RELEASE := off\n", want: "on", count: 2},
		{name: "recipe line", text: "target:\n\t@printf '%s\\n' '$(TS_SDK_RELEASE)'\n", count: 0},
		{name: "missing", text: "VERSION ?= v0.6.2\n", count: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, count := tsSDKReleaseValue(tt.text)
			if count != tt.count {
				t.Fatalf("tsSDKReleaseValue() count = %d, want %d", count, tt.count)
			}
			if got != tt.want {
				t.Errorf("tsSDKReleaseValue() = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestParseVersion checks the accepted and refused version forms.
func TestParseVersion(t *testing.T) {
	tests := []struct {
		version string
		wantOK  bool
	}{
		{version: "v0.6.2", wantOK: true},
		{version: "v0.0.0", wantOK: true},
		{version: "v10.20.30", wantOK: true},
		{version: "v18446744073709551616.0.0", wantOK: true},
		{version: "0.6.2"},
		{version: "v0.6"},
		{version: "v0.6.2.1"},
		{version: "v0.6.2-rc.1"},
		{version: "v0.6.02"},
		{version: "v00.6.2"},
		{version: "v"},
	}

	for _, tt := range tests {
		t.Run(tt.version, func(t *testing.T) {
			_, ok := parseVersion(tt.version)
			if ok != tt.wantOK {
				t.Errorf("parseVersion(%q) ok = %t, want %t", tt.version, ok, tt.wantOK)
			}
		})
	}
}

// TestCompareReleaseVersions checks semantic ordering, including components
// longer than any fixed-width integer.
func TestCompareReleaseVersions(t *testing.T) {
	tests := []struct {
		a, b string
		want int
	}{
		{a: "v0.6.2", b: "v0.6.1", want: 1},
		{a: "v0.6.2", b: "v0.6.2", want: 0},
		{a: "v0.6.2", b: "v0.7.0", want: -1},
		{a: "v0.10.0", b: "v0.9.9", want: 1},
		{a: "v1.0.0", b: "v0.99.99", want: 1},
		{a: "v18446744073709551616.0.0", b: "v18446744073709551615.0.0", want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.a+"_"+tt.b, func(t *testing.T) {
			a, ok := parseVersion(tt.a)
			if !ok {
				t.Fatalf("parseVersion(%q) refused a valid version", tt.a)
			}
			b, ok := parseVersion(tt.b)
			if !ok {
				t.Fatalf("parseVersion(%q) refused a valid version", tt.b)
			}
			if got := a.compare(b); got != tt.want {
				t.Errorf("%s compared with %s = %d, want %d", tt.a, tt.b, got, tt.want)
			}
		})
	}
}

// nonEmptyLines splits text into lines without their line endings, dropping
// blank lines.
func nonEmptyLines(text string) []string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// TestReleaseCheckRunsEveryReferencePageTest checks that make release-check
// runs the TestReferencePage tests of every package that defines one. The
// required packages come from the module's test files, not from the Makefile,
// and the packages release-check runs come from make's own dry run, so a
// package left out of the target fails here instead of letting a release ship
// a reference page out of line with the code.
func TestReleaseCheckRunsEveryReferencePageTest(t *testing.T) {
	root := moduleRoot(t)
	packages := modulePackages(t, root)
	importOf := make(map[string]string, len(packages))
	for importPath, dir := range packages {
		importOf[dir] = importPath
	}

	required := make(map[string]bool)
	for _, dir := range packages {
		if definesReferencePageTest(t, dir) {
			required[dir] = true
		}
	}
	if len(required) == 0 {
		t.Fatal("no package defines a TestReferencePage test, so this check verifies nothing")
	}

	run := releaseCheckPackages(t, root, packages)
	for dir := range required {
		if !run[dir] {
			t.Errorf("make release-check does not run %s, which defines a TestReferencePage test", importOf[dir])
		}
	}

	if t.Failed() {
		names := make([]string, 0, len(run))
		for dir := range run {
			names = append(names, importOf[dir])
		}
		sort.Strings(names)
		t.Logf("make -n release-check runs: %s", strings.Join(names, ", "))
	}
}

// moduleRoot walks up from the test's working directory, which go test sets to
// the package directory, to the directory holding go.mod.
func moduleRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get current directory: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod above %s", dir)
		}
		dir = parent
	}
}

// modulePackages maps each package of the module to its directory.
func modulePackages(t *testing.T, root string) map[string]string {
	t.Helper()
	cmd := exec.Command("go", "list", "-f", "{{.ImportPath}} {{.Dir}}", "./...")
	cmd.Dir = root
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	packages := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		importPath, dir, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		packages[importPath] = dir
	}
	return packages
}

// definesReferencePageTest reports whether a package directory holds a test
// function whose name starts with TestReferencePage.
func definesReferencePageTest(t *testing.T, dir string) bool {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*_test.go"))
	if err != nil {
		t.Fatalf("glob %s: %v", dir, err)
	}
	for _, path := range matches {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		for _, line := range strings.Split(string(src), "\n") {
			if strings.HasPrefix(line, "func TestReferencePage") {
				return true
			}
		}
	}
	return false
}

// releaseCheckPackages runs make release-check in dry-run mode and returns the
// directories of the module's packages its TestReferencePage test command
// names. A name may be an import path or a path relative to the module root.
func releaseCheckPackages(t *testing.T, root string, known map[string]string) map[string]bool {
	t.Helper()
	cmd := exec.Command("make", "-n", "release-check", "VERSION=v9.9.9")
	cmd.Dir = root
	gateRoot := t.TempDir()
	tmp := filepath.Join(gateRoot, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		t.Fatalf("creating the gate's temporary directory: %v", err)
	}
	cmd.Env = append(withoutMakeflags(os.Environ(), makefileVariables(t, root)),
		"GATE_TMP_ROOT="+gateRoot, "TMPDIR="+tmp)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n release-check: %v\n%s", err, out)
	}
	dirs := make(map[string]bool, len(known))
	for _, dir := range known {
		dirs[dir] = true
	}
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.Contains(line, "TestReferencePage") {
			continue
		}
		run := make(map[string]bool)
		for _, field := range strings.Fields(line) {
			switch {
			case known[field] != "":
				run[known[field]] = true
			case dirs[field]:
				run[field] = true
			case strings.HasPrefix(field, "./"):
				if dir := filepath.Join(root, field); dirs[dir] {
					run[dir] = true
				}
			}
		}
		return run
	}
	t.Fatalf("make -n release-check printed no command running TestReferencePage:\n%s", out)
	return nil
}

// makefileVariables returns the names of the variables the Makefile in dir
// assigns at the top level. A calling make exports its command-line overrides of
// these into every recipe, and a nested make reads them again, so a test that
// starts a nested make must drop them. An assignment is a name with =, :=, ::=,
// ?=, += or !=, optionally after leading spaces and the export, private or
// override word, or a define of a name. A line that starts with a tab is a
// recipe line and is skipped.
func makefileVariables(t *testing.T, dir string) map[string]bool {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "Makefile"))
	if err != nil {
		t.Fatalf("reading the Makefile: %v", err)
	}
	assign := regexp.MustCompile(`^ *(?:(?:export|private|override) +)*([A-Za-z_][A-Za-z0-9_]*) *(?:!=|\?=|\+=|::=|:=|=)`)
	define := regexp.MustCompile(`^ *(?:(?:export|private|override) +)*define +([A-Za-z_][A-Za-z0-9_]*)`)
	vars := make(map[string]bool)
	inDefine := false
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSuffix(line, "\r")
		if inDefine {
			if strings.TrimSpace(line) == "endef" {
				inDefine = false
			}
			continue
		}
		if strings.HasPrefix(line, "\t") {
			continue
		}
		if m := define.FindStringSubmatch(line); m != nil {
			vars[m[1]] = true
			inDefine = true
			continue
		}
		if m := assign.FindStringSubmatch(line); m != nil {
			vars[m[1]] = true
		}
	}
	return vars
}

// withoutMakeflags drops the variables that would carry this make run's flags
// and jobserver into the nested make, which cannot use them, and every variable
// the root Makefile assigns, which a calling make exports from its command line.
func withoutMakeflags(env []string, makeVars map[string]bool) []string {
	kept := make([]string, 0, len(env))
	for _, entry := range env {
		name, _, _ := strings.Cut(entry, "=")
		if name == "MAKEFLAGS" || name == "MFLAGS" || name == "MAKELEVEL" || name == "TMPDIR" || makeVars[name] {
			continue
		}
		kept = append(kept, entry)
	}
	return kept
}
