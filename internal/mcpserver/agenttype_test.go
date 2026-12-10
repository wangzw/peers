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

// TestAgentTypeScopeClaudeCode checks that a Claude Code session keeps one
// registration for the process.
func TestAgentTypeScopeClaudeCode(t *testing.T) {
	spec, ok := agentTypeFor(AgentTypeClaudeCode)
	if !ok {
		t.Fatalf("agentTypeFor(%q) did not find a spec", AgentTypeClaudeCode)
	}
	if spec.sessionScope != oneSessionPerProcess {
		t.Fatalf("claude-code scope = %v, want oneSessionPerProcess", spec.sessionScope)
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
		name:         "per-call",
		timing:       registerOnFirstToolCall,
		sessionScope: sessionPerIdentity,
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

// TestAgentTypeSpecsDeliverToAWriter checks that every agent type builds a
// writer for a registered identity. A spec without one would register an agent
// whose deliveries dereference a nil writer.
func TestAgentTypeSpecsDeliverToAWriter(t *testing.T) {
	specs := append([]agentTypeSpec(nil), agentTypeSpecs...)
	specs = append(specs, codexSpec)
	for _, spec := range specs {
		if spec.newWriter == nil {
			t.Errorf("%s: no newWriter, so a delivery would dereference a nil writer", spec.name)
		}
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
		if spec.sessionScope != sessionPerIdentity {
			t.Errorf("%s: a registerOnFirstToolCall spec has scope %v, want sessionPerIdentity",
				spec.name, spec.sessionScope)
		}
	default:
		t.Errorf("%s: unknown registration timing %v", spec.name, spec.timing)
	}
}
