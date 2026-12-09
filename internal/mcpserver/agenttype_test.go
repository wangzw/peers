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

// TestAgentTypeForClaudeCode checks that claude-code is found and names itself.
func TestAgentTypeForClaudeCode(t *testing.T) {
	spec, ok := agentTypeFor(AgentTypeClaudeCode)
	if !ok {
		t.Fatalf("agentTypeFor(%q) did not find a spec", AgentTypeClaudeCode)
	}
	if spec.name != AgentTypeClaudeCode {
		t.Fatalf("spec name = %q, want %q", spec.name, AgentTypeClaudeCode)
	}
}

// TestAgentTypeForUnknown checks that an unknown value is not found.
func TestAgentTypeForUnknown(t *testing.T) {
	if spec, ok := agentTypeFor("gemini"); ok {
		t.Fatalf("agentTypeFor(\"gemini\") found spec %q", spec.name)
	}
}

// TestAgentTypeSpecsMatchTiming checks that each spec carries the hooks its
// registration timing needs, and that a type registering on a call carries the
// call hooks.
func TestAgentTypeSpecsMatchTiming(t *testing.T) {
	for _, spec := range agentTypeSpecs {
		checkSpecHooks(t, spec)
	}
	// The per-call hooks are checked on a synthetic spec until such a type joins
	// the table.
	perCall := agentTypeSpec{
		name:   "per-call",
		timing: registerOnFirstToolCall,
		identityFromCall: func(map[string]any, typeEnv) (identity, bool) {
			return identity{name: "from-call"}, true
		},
		noCallIdentityText: "no identity in this call",
	}
	checkSpecHooks(t, perCall)
	id, ok := perCall.identityFromCall(nil, typeEnv{})
	if !ok || id.name != "from-call" {
		t.Fatalf("identityFromCall = (%+v, %v), want a found identity", id, ok)
	}
}

func checkSpecHooks(t *testing.T, spec agentTypeSpec) {
	t.Helper()
	switch spec.timing {
	case registerAtStart:
		if spec.start == nil {
			t.Errorf("%s: a registerAtStart spec has no start", spec.name)
		}
		if spec.identityFromCall != nil {
			t.Errorf("%s: a registerAtStart spec has identityFromCall", spec.name)
		}
	case registerOnFirstToolCall:
		if spec.start != nil {
			t.Errorf("%s: a registerOnFirstToolCall spec has start", spec.name)
		}
		if spec.identityFromCall == nil {
			t.Errorf("%s: a registerOnFirstToolCall spec has no identityFromCall", spec.name)
		}
		if spec.noCallIdentityText == "" {
			t.Errorf("%s: a registerOnFirstToolCall spec has no noCallIdentityText", spec.name)
		}
	default:
		t.Errorf("%s: unknown registration timing %v", spec.name, spec.timing)
	}
}
