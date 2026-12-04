package harness

import (
	"slices"
	"testing"
)

// TestLocalSessionOnReleaseBeforeAgentType checks that a session on the v0.6.3
// release starts the mcp subcommand without --agent-type, which that release
// does not know, while a session on the working tree keeps the flag. The release
// is named directly, so the test needs no release tag and runs in a shallow
// checkout.
func TestLocalSessionOnReleaseBeforeAgentType(t *testing.T) {
	old := NewLocalHost(t, LocalOptions{Name: "release-063", Release: "v0.6.3"})
	oldSession := old.StartSession(t, SessionSpec{Name: "old"})
	if got, want := sessionMCPArgs(t, oldSession), []string{"mcp"}; !slices.Equal(got, want) {
		t.Fatalf("the v0.6.3 session starts mcp with %q, want %q", got, want)
	}

	tried, err := old.TryStartSession(SessionSpec{Name: "old-try"})
	if err != nil {
		t.Fatalf("starting the v0.6.3 session through TryStartSession: %v", err)
	}
	if got, want := sessionMCPArgs(t, tried), []string{"mcp"}; !slices.Equal(got, want) {
		t.Fatalf("the v0.6.3 session started through TryStartSession uses %q, want %q", got, want)
	}

	current := NewLocalHost(t, LocalOptions{Name: "release-current"})
	currentSession := current.StartSession(t, SessionSpec{Name: "current"})
	if got, want := sessionMCPArgs(t, currentSession), []string{"mcp", "--agent-type", "claude-code"}; !slices.Equal(got, want) {
		t.Fatalf("the working tree session starts mcp with %q, want %q", got, want)
	}
}

// sessionMCPArgs returns the arguments the session passes to the MCP server.
func sessionMCPArgs(t *testing.T, s *Session) []string {
	t.Helper()
	local, ok := s.impl.(*localSession)
	if !ok {
		t.Fatalf("the session is backed by %T, want a local session", s.impl)
	}
	return local.session.MCPArgs()
}
