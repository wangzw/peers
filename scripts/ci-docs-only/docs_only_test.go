package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestClassify(t *testing.T) {
	tests := []struct {
		name  string
		paths []string
		want  bool
	}{
		{
			name:  "only a guide page",
			paths: []string{"docs/site/content/en/docs/guides/install.md"},
			want:  true,
		},
		{
			name: "only guide pages in both languages",
			paths: []string{
				"docs/site/content/en/docs/guides/install.md",
				"docs/site/content/zh/docs/guides/install.md",
			},
			want: true,
		},
		{
			name:  "a reference page",
			paths: []string{"docs/site/content/en/docs/reference/cli.md"},
			want:  false,
		},
		{
			name:  "a translated reference page",
			paths: []string{"docs/site/content/zh/docs/reference/mcp-tools.md"},
			want:  false,
		},
		{
			name:  "a requirement file",
			paths: []string{"docs/prd/features/prd-broker-config.md"},
			want:  false,
		},
		{
			name:  "the architecture document",
			paths: []string{"docs/design/architecture.md"},
			want:  false,
		},
		{
			name:  "a guide page plus the architecture document",
			paths: []string{"docs/site/content/en/docs/guides/install.md", "docs/design/architecture.md"},
			want:  false,
		},
		{
			name:  "a documentation file plus a Go file",
			paths: []string{"docs/glossary.md", "internal/broker/broker.go"},
			want:  false,
		},
		{
			name:  "a workflow file",
			paths: []string{".github/workflows/ci.yml"},
			want:  false,
		},
		{
			name:  "the Makefile",
			paths: []string{"Makefile"},
			want:  false,
		},
		{
			name:  "an empty diff",
			paths: nil,
			want:  true,
		},
		{
			name:  "a rename into docs/",
			paths: []string{"docs/guide.md", "notes/guide.md"},
			want:  false,
		},
		{
			name:  "a rename out of docs/",
			paths: []string{"docs/guide.md", "handbook/guide.md"},
			want:  false,
		},
		{
			name:  "another document under docs/ that no test reads",
			paths: []string{"docs/prd/overview.md"},
			want:  true,
		},
		{
			name:  "a non-markdown file under docs/",
			paths: []string{"docs/site/static/logo.png"},
			want:  true,
		},
		{
			name:  "the root README",
			paths: []string{"README.md"},
			want:  true,
		},
		{
			name:  "CLAUDE.md",
			paths: []string{"CLAUDE.md"},
			want:  true,
		},
		{
			name:  "the changelog",
			paths: []string{"CHANGELOG.md"},
			want:  true,
		},
		{
			name:  "the TypeScript SDK README",
			paths: []string{"sdk/typescript/README.md"},
			want:  true,
		},
		{
			name:  "the real-agent README",
			paths: []string{"test/realagent/README.md"},
			want:  true,
		},
		{
			name:  "the demo README",
			paths: []string{"scripts/demo/README.md"},
			want:  true,
		},
		{
			name:  "a skill's Markdown",
			paths: []string{".claude/skills/release/SKILL.md"},
			want:  true,
		},
		{
			name:  "a documentation file outside docs/ plus a page under docs/",
			paths: []string{"CHANGELOG.md", "docs/site/content/en/docs/guides/install.md"},
			want:  true,
		},
		{
			name:  "a documentation file outside docs/ plus the architecture document",
			paths: []string{"CHANGELOG.md", "docs/design/architecture.md"},
			want:  false,
		},
		{
			name:  "the Python SDK README, which its tests read",
			paths: []string{"sdk/python/README.md"},
			want:  false,
		},
		{
			name:  "the archive README, which the archive checks read",
			paths: []string{"scripts/archive-README.md"},
			want:  false,
		},
		{
			name:  "a license file",
			paths: []string{"LICENSE"},
			want:  false,
		},
		{
			name:  "a third-party license",
			paths: []string{"THIRD_PARTY_LICENSES/github.com/example/LICENSE"},
			want:  false,
		},
		{
			name:  "a README in testdata",
			paths: []string{"internal/broker/testdata/README.md"},
			want:  false,
		},
		{
			name:  "the dependencies in the Python project's metadata",
			paths: []string{"sdk/python/pyproject.toml"},
			want:  false,
		},
		{
			name:  "the dependencies in the TypeScript package's metadata",
			paths: []string{"sdk/typescript/package.json"},
			want:  false,
		},
		{
			name:  "a Markdown file outside docs/ that is not on the list",
			paths: []string{"notes/guide.md"},
			want:  false,
		},
		{
			name:  "a script a skill ships",
			paths: []string{".claude/skills/release/tool.py"},
			want:  false,
		},
		{
			name:  "a rename into the documentation set",
			paths: []string{"README.md", "notes/guide.md"},
			want:  false,
		},
		{
			name:  "a rename out of the documentation set",
			paths: []string{"README.md", "handbook/guide.md"},
			want:  false,
		},
		{
			name:  "a rename between two documentation files outside docs/",
			paths: []string{"README.md", "CHANGELOG.md"},
			want:  true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, line := classify(tt.paths)
			if got != tt.want {
				t.Errorf("classify = %v, want %v (line %q)", got, tt.want, line)
			}
			if line == "" {
				t.Error("classify returned an empty log line")
			}
		})
	}
}

// TestDocumentationFilesOutsideDocsAreDocumentation checks that every file the
// classifier lists outside docs/ is documentation on its own and beside a page
// under docs/. Reading the list keeps a future entry covered here.
func TestDocumentationFilesOutsideDocsAreDocumentation(t *testing.T) {
	files := append([]string{}, documentationFilesOutsideDocs...)
	files = append(files, ".claude/skills/release/SKILL.md")
	for _, file := range files {
		for _, paths := range [][]string{{file}, {file, "docs/glossary.md"}} {
			got, line := classify(paths)
			if !got {
				t.Errorf("classify(%v) = false, want true (line %q)", paths, line)
			}
		}
	}
}

func TestClassifyNamesTheDecidingPaths(t *testing.T) {
	_, line := classify([]string{"docs/glossary.md", "internal/broker/broker.go"})
	if !strings.Contains(line, "internal/broker/broker.go") {
		t.Errorf("line = %q, want it to name the path outside docs/", line)
	}
	if strings.Contains(line, "docs/glossary.md") {
		t.Errorf("line = %q, want it not to name the documentation file that did not decide", line)
	}

	_, line = classify([]string{"docs/glossary.md", "docs/design/architecture.md"})
	if !strings.Contains(line, "docs/design/architecture.md") {
		t.Errorf("line = %q, want it to name the document a test reads", line)
	}
}

func TestChangedPathsShowsBothSidesOfARename(t *testing.T) {
	tests := []struct {
		name string
		from string
		to   string
	}{
		{name: "rename into docs/", from: "notes/guide.md", to: "docs/guide.md"},
		{name: "rename out of docs/", from: "docs/guide.md", to: "notes/guide.md"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			repo := initRepo(t)
			writeTestFile(t, filepath.Join(repo, filepath.FromSlash(tt.from)), "a guide\n")
			base := commitAll(t, repo, "add the guide")
			if err := os.MkdirAll(filepath.Join(repo, filepath.Dir(tt.to)), 0o755); err != nil {
				t.Fatal(err)
			}
			gitTest(t, repo, "mv", tt.from, tt.to)
			head := commitAll(t, repo, "move the guide")

			paths, err := changedPaths(repo, base, head)
			if err != nil {
				t.Fatalf("changedPaths: %v", err)
			}
			for _, want := range []string{tt.from, tt.to} {
				if !containsPath(paths, want) {
					t.Errorf("changedPaths = %v, want it to hold %q", paths, want)
				}
			}
			if docsOnly, line := classify(paths); docsOnly {
				t.Errorf("classify = true, want false for a rename across docs/ (paths %v, line %q)", paths, line)
			}
		})
	}
}

func TestRunPrintsTheDecision(t *testing.T) {
	repo := initRepo(t)
	guide := filepath.Join(repo, "docs", "site", "content", "en", "docs", "guides", "install.md")
	writeTestFile(t, guide, "install\n")
	base := commitAll(t, repo, "add the guide")
	writeTestFile(t, guide, "install the program\n")
	head := commitAll(t, repo, "update the guide")

	var stdout, stderr bytes.Buffer
	if code := run([]string{"-repo", repo, "-base", base, "-head", head}, &stdout, &stderr); code != 0 {
		t.Fatalf("run = %d, want 0; stderr: %s", code, stderr.String())
	}
	if got := strings.TrimSpace(stdout.String()); got != "docs_only=true" {
		t.Errorf("stdout = %q, want docs_only=true", got)
	}
	if !strings.Contains(stderr.String(), "every changed path is documentation") {
		t.Errorf("stderr = %q, want it to state the classification", stderr.String())
	}
}

func TestRunRequiresBaseAndHead(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-base", "HEAD"}, &stdout, &stderr); code != 2 {
		t.Errorf("run = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "both -base and -head are required") {
		t.Errorf("stderr = %q, want the missing-flag message", stderr.String())
	}
}

func TestRunTreatsAGitErrorAsAWholeRun(t *testing.T) {
	repo := initRepo(t)
	writeTestFile(t, filepath.Join(repo, "README.md"), "readme\n")
	head := commitAll(t, repo, "add a file")

	var stdout, stderr bytes.Buffer
	if code := run([]string{"-repo", repo, "-base", "does-not-exist", "-head", head}, &stdout, &stderr); code != 1 {
		t.Errorf("run = %d, want 1", code)
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want no decision on a git error", stdout.String())
	}
	if !strings.Contains(stderr.String(), "running the whole workflow") {
		t.Errorf("stderr = %q, want the whole-run message", stderr.String())
	}
}

// initRepo creates an empty git repository in a temporary directory with a
// test identity and signing disabled.
func initRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	gitTest(t, repo, "init", "-q")
	gitTest(t, repo, "config", "user.email", "ci-docs-only@example.test")
	gitTest(t, repo, "config", "user.name", "ci-docs-only test")
	gitTest(t, repo, "config", "commit.gpgsign", "false")
	return repo
}

// gitTest runs git in repo and fails the test on a non-zero exit.
func gitTest(t *testing.T, repo string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", repo}, args...)...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// writeTestFile writes content at path, creating its directory.
func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// commitAll stages every change in repo, commits it and returns the new commit
// id.
func commitAll(t *testing.T, repo, message string) string {
	t.Helper()
	gitTest(t, repo, "add", "-A")
	gitTest(t, repo, "commit", "-q", "-m", message)
	return strings.TrimSpace(gitTest(t, repo, "rev-parse", "HEAD"))
}

// containsPath reports whether paths holds want.
func containsPath(paths []string, want string) bool {
	for _, path := range paths {
		if path == want {
			return true
		}
	}
	return false
}
