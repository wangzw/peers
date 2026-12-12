package driver

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestContextImageTag checks that the tag names the content of the Dockerfile
// and of every file in the context: it stays when nothing changes and changes
// when a context file's content or name or the Dockerfile changes.
func TestContextImageTag(t *testing.T) {
	root := t.TempDir()
	dockerfile := filepath.Join(root, "conformance.Dockerfile")
	contextDir := filepath.Join(root, "context")
	if err := os.MkdirAll(contextDir, 0o755); err != nil {
		t.Fatalf("creating the context directory: %v", err)
	}
	lock := filepath.Join(contextDir, "requirements.lock")
	writeFile(t, dockerfile, "FROM debian:bookworm-slim\n")
	writeFile(t, lock, "peers-sdk==0.0.0\n")

	base, err := contextImageTag(dockerfile, contextDir, "peers-conformance")
	if err != nil {
		t.Fatalf("tagging the context: %v", err)
	}
	if !strings.HasPrefix(base, "peers-conformance:") {
		t.Errorf("tag %q does not name the repository", base)
	}
	if got := len(strings.TrimPrefix(base, "peers-conformance:")); got != 12 {
		t.Errorf("tag %q carries %d hex characters, want 12", base, got)
	}

	same, err := contextImageTag(dockerfile, contextDir, "peers-conformance")
	if err != nil {
		t.Fatalf("tagging the unchanged context: %v", err)
	}
	if same != base {
		t.Errorf("the tag changed from %q to %q although nothing changed", base, same)
	}

	writeFile(t, lock, "peers-sdk==0.0.1\n")
	changedContent, err := contextImageTag(dockerfile, contextDir, "peers-conformance")
	if err != nil {
		t.Fatalf("tagging the changed content: %v", err)
	}
	if changedContent == base {
		t.Errorf("the tag stayed %q although a context file's content changed", base)
	}

	renamed := filepath.Join(contextDir, "requirements-dev.lock")
	if err := os.Rename(lock, renamed); err != nil {
		t.Fatalf("renaming a context file: %v", err)
	}
	changedName, err := contextImageTag(dockerfile, contextDir, "peers-conformance")
	if err != nil {
		t.Fatalf("tagging the renamed context: %v", err)
	}
	if changedName == changedContent {
		t.Errorf("the tag stayed %q although a context file's name changed", changedContent)
	}

	writeFile(t, dockerfile, "FROM debian:bookworm-slim\nUSER conformance\n")
	changedDockerfile, err := contextImageTag(dockerfile, contextDir, "peers-conformance")
	if err != nil {
		t.Fatalf("tagging the changed Dockerfile: %v", err)
	}
	if changedDockerfile == changedName {
		t.Errorf("the tag stayed %q although the Dockerfile changed", changedName)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("writing %s: %v", path, err)
	}
}
