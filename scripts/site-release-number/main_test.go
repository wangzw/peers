package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// newRepository creates a repository in a temporary directory with the given
// tags and returns its root.
func newRepository(t *testing.T, tags ...string) string {
	t.Helper()
	dir := t.TempDir()
	gitCommand(t, dir, "init")
	gitCommand(t, dir,
		"-c", "user.name=test",
		"-c", "user.email=test@example.com",
		"-c", "commit.gpgsign=false",
		"commit", "--allow-empty", "-m", "init")
	for _, tag := range tags {
		gitCommand(t, dir, "tag", tag)
	}
	return dir
}

// gitCommand runs one git command in dir and fails the test if it does not
// exit 0.
func gitCommand(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

// newContent creates a content root in a temporary directory and writes the
// given files into it.
func newContent(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, body := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("create directory for %s: %v", rel, err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
	}
	return root
}

// runTool runs the command over the given trees and returns the exit code and
// everything it wrote to stderr. Extra arguments follow the two tree flags.
func runTool(t *testing.T, contentDir, repoDir string, extra ...string) (int, string) {
	t.Helper()
	args := append([]string{"-content", contentDir, "-repo", repoDir}, extra...)
	var stderr strings.Builder
	code := run(args, &stderr)
	return code, stderr.String()
}

// siteReleaseNumberArgs returns the arguments the site-check recipe passes to
// site-release-number when SITE_AS_RELEASE names a release. It reads them from
// make's dry run of _site-check, the recipe gate-site-check runs for
// site-check, so the test follows the recipe rather than restating it.
func siteReleaseNumberArgs(t *testing.T, release string) []string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	root := filepath.Dir(filepath.Dir(wd))
	cmd := exec.Command("make", "-C", root, "-n", "--no-print-directory", "_site-check", "SITE_AS_RELEASE="+release)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("make -n _site-check: %v\n%s", err, out)
	}
	lines := strings.Split(string(out), "\n")
	for i := 0; i < len(lines); i++ {
		if !strings.Contains(lines[i], "site-release-number") {
			continue
		}
		// make -n prints a recipe's line continuations, so join the rest.
		var step strings.Builder
		for ; i < len(lines); i++ {
			part := strings.TrimRight(lines[i], " \t")
			if strings.HasSuffix(part, "\\") {
				step.WriteString(strings.TrimSuffix(part, "\\"))
				step.WriteString(" ")
				continue
			}
			step.WriteString(part)
			break
		}
		fields := strings.Fields(step.String())
		for j, field := range fields {
			if strings.HasSuffix(field, "site-release-number") {
				return fields[j+1:]
			}
		}
	}
	t.Fatalf("make -n _site-check printed no site-release-number step:\n%s", out)
	return nil
}

// withTree returns args with the values of -content and -repo replaced by the
// given trees.
func withTree(t *testing.T, args []string, contentDir, repoDir string) []string {
	t.Helper()
	out := append([]string(nil), args...)
	replaced := 0
	for i := 0; i < len(out)-1; i++ {
		switch out[i] {
		case "-content":
			out[i+1] = contentDir
			replaced++
		case "-repo":
			out[i+1] = repoDir
			replaced++
		}
	}
	if replaced != 2 {
		t.Fatalf("recipe step has %d of -content and -repo, want 2: %v", replaced, args)
	}
	return out
}

// TestRecipeCountsReleaseAsTag runs the site-release-number step as the
// site-check recipe composes it for SITE_AS_RELEASE, against a page that writes
// the bare number and a repository without a tag for it. The step must reject
// the page, so the release counts as a tag before it is pushed.
func TestRecipeCountsReleaseAsTag(t *testing.T) {
	const release = "v0.9.9"
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/docs/reference/cli-broker.md": `"available_version":"0.9.9"` + "\n",
		"zh/docs/reference/cli-broker.md": `"available_version":"0.9.9"` + "\n",
	})

	args := withTree(t, siteReleaseNumberArgs(t, release), content, repo)
	var stderr strings.Builder
	code := run(args, &stderr)
	if code != 1 {
		t.Fatalf("run(%v) = %d, want 1; stderr: %s", args, code, stderr.String())
	}
	want := "en/docs/reference/cli-broker.md:1: 0.9.9\n" +
		"zh/docs/reference/cli-broker.md:1: 0.9.9\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

// TestBareTagNumberInBothLanguages checks that a bare tag number in either
// language is reported with its path and line.
func TestBareTagNumberInBothLanguages(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/docs/guides/install.md": "# Install\n\nVERSION=0.6.1\n",
		"zh/docs/guides/update.md":  "命令打印 `peers 0.6.1 is up to date`。\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 1 {
		t.Fatalf("run = %d, want 1; stderr: %s", code, stderr)
	}
	want := "en/docs/guides/install.md:3: 0.6.1\n" +
		"zh/docs/guides/update.md:1: 0.6.1\n"
	if stderr != want {
		t.Fatalf("stderr = %q, want %q", stderr, want)
	}
}

// TestFrontMatterIsScanned checks that a number in front matter is reported.
func TestFrontMatterIsScanned(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/page.md": "---\ntitle: Install\nrelease: 0.6.1\n---\n",
		"zh/page.md": "---\ntitle: 安装\n---\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 1 {
		t.Fatalf("run = %d, want 1; stderr: %s", code, stderr)
	}
	want := "en/page.md:3: 0.6.1\n"
	if stderr != want {
		t.Fatalf("stderr = %q, want %q", stderr, want)
	}
}

// TestVPrefixedNumberPasses checks that a number written as history with its v
// prefix is not reported.
func TestVPrefixedNumberPasses(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/page.md": "Requires v0.6.1 or newer.\n",
		"zh/page.md": "要求 v0.6.1 或更新版本。\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
}

// TestNumberEqualToOneTagOnly checks that a number equal to no tag passes and
// that a prerelease tag does not put its number in the tag set.
func TestNumberEqualToOneTagOnly(t *testing.T) {
	repo := newRepository(t, "v0.6.1", "v0.7.0-rc.1")
	content := newContent(t, map[string]string{
		"en/page.md": "Version 0.6.2 and 0.7.0 are unrelated numbers.\n",
		"zh/page.md": "版本 0.6.2 和 0.7.0 与标签无关。\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
}

// TestNumberInsideLongerRunIsNotAHit checks that a number inside a longer run
// of digits and dots is not reported.
func TestNumberInsideLongerRunIsNotAHit(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/page.md": "10.6.1\n0.6.1.2\n1.0.6.1\n0.6.10\n",
		"zh/page.md": "10.6.1\n0.6.1.2\n1.0.6.1\n0.6.10\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
}

// TestSentenceEndingPeriodIsAHit checks that a full stop after the number does
// not stop it being reported.
func TestSentenceEndingPeriodIsAHit(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/page.md": "The installed version is 0.6.1.\n",
		"zh/page.md": "安装的版本是 0.6.1。\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 1 {
		t.Fatalf("run = %d, want 1; stderr: %s", code, stderr)
	}
	want := "en/page.md:1: 0.6.1\nzh/page.md:1: 0.6.1\n"
	if stderr != want {
		t.Fatalf("stderr = %q, want %q", stderr, want)
	}
}

// TestSortedOutputAcrossFilesAndNumbers checks that hits are sorted by path,
// line and number, and that every number on a line is reported.
func TestSortedOutputAcrossFilesAndNumbers(t *testing.T) {
	repo := newRepository(t, "v0.5.0", "v0.6.1")
	content := newContent(t, map[string]string{
		"en/a/b.md": "0.6.1\n",
		"en/a.md":   "see 0.6.2, 0.6.1 and 0.5.0\n",
		"zh/p.md":   "x\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 1 {
		t.Fatalf("run = %d, want 1; stderr: %s", code, stderr)
	}
	want := "en/a.md:1: 0.5.0\n" +
		"en/a.md:1: 0.6.1\n" +
		"en/a/b.md:1: 0.6.1\n"
	if stderr != want {
		t.Fatalf("stderr = %q, want %q", stderr, want)
	}
}

// TestNonMarkdownFileIsScanned checks that every regular file under the content
// tree is read, not only Markdown pages.
func TestNonMarkdownFileIsScanned(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/data/release.yaml": "release: 0.6.1\n",
		"zh/p.md":              "x\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 1 {
		t.Fatalf("run = %d, want 1; stderr: %s", code, stderr)
	}
	want := "en/data/release.yaml:1: 0.6.1\n"
	if stderr != want {
		t.Fatalf("stderr = %q, want %q", stderr, want)
	}
}

// TestAsReleaseCountsAsATag checks that -as-release adds its version to the tag
// set, so a repository without tags still has one to compare pages with.
func TestAsReleaseCountsAsATag(t *testing.T) {
	repo := newRepository(t)
	content := newContent(t, map[string]string{
		"en/page.md": "available_version 0.9.9\n",
		"zh/page.md": "x\n",
	})

	code, stderr := runTool(t, content, repo, "-as-release", "v0.9.9")
	if code != 1 {
		t.Fatalf("run = %d, want 1; stderr: %s", code, stderr)
	}
	if want := "en/page.md:1: 0.9.9\n"; stderr != want {
		t.Fatalf("stderr = %q, want %q", stderr, want)
	}
}

// TestAsReleaseMalformedIsUsageError checks that a value not of the form
// vX.Y.Z is a usage error, exit 2.
func TestAsReleaseMalformedIsUsageError(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/page.md": "x\n",
		"zh/page.md": "x\n",
	})
	for _, value := range []string{"", "0.9.9", "v0.9", "v0.9.9.1", "vX.Y.Z", "v0.9.9-rc.1"} {
		t.Run(value, func(t *testing.T) {
			code, stderr := runTool(t, content, repo, "-as-release", value)
			if code != 2 {
				t.Fatalf("run(-as-release %q) = %d, want 2; stderr: %s", value, code, stderr)
			}
			if !strings.Contains(stderr, "-as-release") {
				t.Fatalf("stderr = %q, want it to name -as-release", stderr)
			}
		})
	}
}

// TestAsReleaseAbsentIsUnchanged checks that without the flag a number equal to
// no tag still passes.
func TestAsReleaseAbsentIsUnchanged(t *testing.T) {
	repo := newRepository(t, "v0.6.1")
	content := newContent(t, map[string]string{
		"en/page.md": "available_version 0.9.9\n",
		"zh/page.md": "x\n",
	})

	code, stderr := runTool(t, content, repo)
	if code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr)
	}
	if stderr != "" {
		t.Fatalf("stderr = %q, want empty", stderr)
	}
}

// TestExitTwoOnInvalidInput checks that bad flags and unreadable input exit 2.
func TestExitTwoOnInvalidInput(t *testing.T) {
	content := newContent(t, map[string]string{
		"en/page.md": "VERSION=0.6.1\n",
		"zh/page.md": "VERSION=0.6.1\n",
	})
	repo := newRepository(t, "v0.6.1")
	noTags := newRepository(t)
	prereleaseOnly := newRepository(t, "v0.7.0-rc.1")
	missingLanguage := newContent(t, map[string]string{
		"en/page.md": "VERSION=0.6.1\n",
	})
	notARepository := t.TempDir()

	tests := []struct {
		name     string
		args     []string
		contains string
	}{
		{"missing content flag", []string{"-repo", repo}, "-content and -repo are required"},
		{"missing repo flag", []string{"-content", content}, "-content and -repo are required"},
		{"unexpected positional argument", []string{"-content", "c", "-repo", "r", "extra"}, "unexpected argument"},
		{"flag without value", []string{"-content", content, "-repo"}, ""},
		{"repository without release tags", []string{"-content", content, "-repo", noTags}, ""},
		{"prerelease tag only", []string{"-content", content, "-repo", prereleaseOnly}, ""},
		{"not a repository", []string{"-content", content, "-repo", notARepository}, ""},
		{"missing language directory", []string{"-content", missingLanguage, "-repo", repo}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stderr strings.Builder
			if code := run(tt.args, &stderr); code != 2 {
				t.Fatalf("run(%v) = %d, want 2; stderr: %s", tt.args, code, stderr.String())
			}
			if tt.contains != "" && !strings.Contains(stderr.String(), tt.contains) {
				t.Fatalf("run(%v) stderr = %q, want it to contain %q", tt.args, stderr.String(), tt.contains)
			}
		})
	}
}
