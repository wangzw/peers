package main

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"sort"
	"strings"
	"time"
)

// commandTimeout bounds the git diff, so a hung command is an error with one
// line rather than a hung tool.
var commandTimeout = 2 * time.Minute

// commandWaitDelay bounds how long the command's output pipes stay open after
// it ends, so a descendant that inherited them cannot keep the call waiting.
var commandWaitDelay = 10 * time.Second

// changedPaths returns the paths of the diff between base and head in repo.
// Renames are listed as both their old and their new path, and the result is
// sorted.
func changedPaths(repo, base, head string) ([]string, error) {
	args := []string{"-C", repo, "diff", "--no-renames", "--name-only", base + "..." + head}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.WaitDelay = commandWaitDelay
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() == context.DeadlineExceeded {
			return nil, fmt.Errorf("git diff: timed out after %s", commandTimeout)
		}
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		return nil, fmt.Errorf("git diff: %s", msg)
	}
	var paths []string
	for _, line := range strings.Split(string(out), "\n") {
		if line != "" {
			paths = append(paths, line)
		}
	}
	sort.Strings(paths)
	return paths, nil
}

// classify reports whether a diff of paths changes documentation only and
// returns the line to log about the decision. Every changed path must be under
// docs/, and none may be a document a test reads. An empty diff is
// documentation-only by that rule.
func classify(paths []string) (bool, string) {
	if len(paths) == 0 {
		return true, "the diff is empty, so no changed path falls outside the rule"
	}
	var outside, read []string
	for _, path := range paths {
		if !strings.HasPrefix(path, "docs/") {
			outside = append(outside, path)
			continue
		}
		if testReads(path) {
			read = append(read, path)
		}
	}
	if len(outside) > 0 {
		return false, fmt.Sprintf("not under docs/: %s", pathList(outside))
	}
	if len(read) > 0 {
		return false, fmt.Sprintf("documents a test reads: %s", pathList(read))
	}
	return true, fmt.Sprintf("every changed path is under docs/ and no test reads them: %s", pathList(paths))
}

// testReads reports whether a path under docs/ is a document a test reads: a
// reference page, a requirement file, or the architecture document.
func testReads(path string) bool {
	switch {
	case path == "docs/design/architecture.md":
		return true
	case strings.HasPrefix(path, "docs/prd/features/"):
		return true
	case strings.HasPrefix(path, "docs/site/content/en/docs/reference/"),
		strings.HasPrefix(path, "docs/site/content/zh/docs/reference/"):
		return true
	}
	return false
}

// pathList names paths for a log line, capped so that a large diff does not
// fill the log.
func pathList(paths []string) string {
	const limit = 20
	if len(paths) > limit {
		return fmt.Sprintf("%s and %d more", strings.Join(paths[:limit], ", "), len(paths)-limit)
	}
	return strings.Join(paths, ", ")
}
