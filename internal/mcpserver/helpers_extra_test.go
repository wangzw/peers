package mcpserver

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/wangzw/peers/internal/broker/localpb"
)

// TestNormalizeRemoteParseError reports an unparsable remote as no topic.
func TestNormalizeRemoteParseError(t *testing.T) {
	if got, ok := normalizeRemote("http://[::1"); ok || got != "" {
		t.Fatalf("normalizeRemote(invalid URL) = (%q, %v), want (\"\", false)", got, ok)
	}
}

// TestOpeningPhraseForUpdate prefixes an update failure with its own phrase.
func TestOpeningPhraseForUpdate(t *testing.T) {
	if got := openingPhrase("update_broker", callUpdate); got != textUpdateFailed {
		t.Fatalf("openingPhrase(update) = %q, want %q", got, textUpdateFailed)
	}
}

// writeFakeGit replaces PATH with a directory that contains only the fake git.
func writeFakeGit(t *testing.T, body string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "git")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("writing the fake git: %v", err)
	}
	t.Setenv("PATH", dir)
}

// TestGitOriginFailsWithoutStderr returns the git exit status and the directory
// when git prints nothing on standard error.
func TestGitOriginFailsWithoutStderr(t *testing.T) {
	dir := t.TempDir()
	writeFakeGit(t, "exit 1\n")
	_, err := gitOrigin(context.Background(), dir)
	if err == nil {
		t.Fatal("gitOrigin succeeded although git failed")
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
		t.Fatalf("gitOrigin error = %v, want an exec exit status of 1", err)
	}
	if !strings.Contains(err.Error(), dir) {
		t.Fatalf("gitOrigin error = %v, want it to name %s", err, dir)
	}
	if !strings.HasSuffix(err.Error(), ": exit status 1") {
		t.Fatalf("gitOrigin error = %v, want the bare exit status without stderr text", err)
	}
}

// TestGitOriginRejectsEmptyURL reports an empty remote.origin.url.
func TestGitOriginRejectsEmptyURL(t *testing.T) {
	writeFakeGit(t, "exit 0\n")
	_, err := gitOrigin(context.Background(), t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "empty remote.origin.url") {
		t.Fatalf("gitOrigin error = %v, want the empty URL failure", err)
	}
}

// TestLookupDefaultTopicsNilLogger checks a default topic from a usable origin and
// a settled empty result without one, with the default logger.
func TestLookupDefaultTopicsNilLogger(t *testing.T) {
	dir := t.TempDir()
	got := lookupDefaultTopics(context.Background(), dir,
		func(context.Context, string) (string, error) {
			return "https://github.com/acme/repo.git", nil
		}, nil)
	if !got.settled || len(got.topics) != 1 || got.topics[0] != "github.com/acme/repo" || got.projectAutoJoinOff {
		t.Fatalf("lookupDefaultTopics(origin) = %+v, want the topic github.com/acme/repo", got)
	}

	got = lookupDefaultTopics(context.Background(), dir,
		func(context.Context, string) (string, error) { return "", errors.New("no origin") }, nil)
	if !got.settled || len(got.topics) != 0 || got.projectAutoJoinOff {
		t.Fatalf("lookupDefaultTopics(no origin) = %+v, want a settled empty result", got)
	}
}

// TestProjectOwnerUIDMissingFile reports fs.ErrNotExist for a missing file and
// this account for a file it owns.
func TestProjectOwnerUIDMissingFile(t *testing.T) {
	if _, err := projectOwnerUID(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("projectOwnerUID(missing) = %v, want fs.ErrNotExist", err)
	}
	path := filepath.Join(t.TempDir(), "present")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("writing the file: %v", err)
	}
	uid, err := projectOwnerUID(path)
	if err != nil {
		t.Fatalf("projectOwnerUID(present) = %v, want nil", err)
	}
	if uid != uint32(os.Geteuid()) {
		t.Fatalf("projectOwnerUID(present) = %d, want %d", uid, os.Geteuid())
	}
}

// TestCheckProjectConfigOwnerMissingFile reports the owner lookup failure for a
// missing file.
func TestCheckProjectConfigOwnerMissingFile(t *testing.T) {
	err := checkProjectConfigOwner(filepath.Join(t.TempDir(), "missing.yaml"))
	if err == nil || !strings.Contains(err.Error(), "cannot determine the owner") {
		t.Fatalf("checkProjectConfigOwner error = %v, want the owner lookup failure", err)
	}
}

// TestCheckProjectConfigOwnerDirectoryError reports the directory owner lookup
// failure after the file passes.
func TestCheckProjectConfigOwnerDirectoryError(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, ".peers.yaml")
	if err := os.WriteFile(file, []byte("topics: []\n"), 0o600); err != nil {
		t.Fatalf("writing the project file: %v", err)
	}

	old := projectOwnerUID
	projectOwnerUID = func(path string) (uint32, error) {
		if path == file {
			return uint32(os.Geteuid()), nil
		}
		return 0, errors.New("stat failed")
	}
	t.Cleanup(func() { projectOwnerUID = old })

	err := checkProjectConfigOwner(file)
	if err == nil || !strings.Contains(err.Error(), "cannot determine the owner of") {
		t.Fatalf("checkProjectConfigOwner error = %v, want the directory owner lookup failure", err)
	}
}

// TestAgentStatusNameNames names each agent status in words.
func TestAgentStatusNameNames(t *testing.T) {
	tests := []struct {
		name string
		in   localpb.AgentStatus
		want string
	}{
		{"idle", localpb.AgentStatus_AGENT_STATUS_IDLE, "idle"},
		{"busy", localpb.AgentStatus_AGENT_STATUS_BUSY, "busy"},
		{"waiting", localpb.AgentStatus_AGENT_STATUS_WAITING, "waiting"},
		{"shell", localpb.AgentStatus_AGENT_STATUS_SHELL, "shell"},
		{"unspecified", localpb.AgentStatus_AGENT_STATUS_UNSPECIFIED, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := agentStatusName(tt.in); got != tt.want {
				t.Fatalf("agentStatusName(%v) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}
