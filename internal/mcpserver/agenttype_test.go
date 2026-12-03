package mcpserver

import (
	"slices"
	"testing"
)

// TestSupportedAgentTypes checks that the only value is claude-code and that a
// caller's change to the returned slice does not reach the next call.
func TestSupportedAgentTypes(t *testing.T) {
	got := SupportedAgentTypes()
	if want := []string{"claude-code"}; !slices.Equal(got, want) {
		t.Fatalf("SupportedAgentTypes() = %q, want %q", got, want)
	}

	got[0] = "changed"
	if again := SupportedAgentTypes(); again[0] != AgentTypeClaudeCode {
		t.Fatalf("a caller's change reached the next call: %q", again)
	}
}
