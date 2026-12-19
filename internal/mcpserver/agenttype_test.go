package mcpserver

import (
	"slices"
	"testing"
	"time"
)

// TestIdentitySessionReportNormalizesContinuedFrom checks that a continued-from
// id equal to the session id is cleared in the report and a different one is
// kept.
func TestIdentitySessionReportNormalizesContinuedFrom(t *testing.T) {
	started := time.UnixMilli(1)
	same := identity{pid: 7, sessionID: "S", startedAt: started, continuedFrom: "S"}.sessionReport()
	if same.SessionID != "S" || same.ContinuedFrom != "" || same.PID != 7 || !same.StartedAt.Equal(started) {
		t.Fatalf("report with continuedFrom equal to session id = %+v, want session S and no continuedFrom", same)
	}
	other := identity{pid: 7, sessionID: "S", startedAt: started, continuedFrom: "earlier"}.sessionReport()
	if other.SessionID != "S" || other.ContinuedFrom != "earlier" {
		t.Fatalf("report with a different continuedFrom = %+v, want continuedFrom earlier", other)
	}
}

// TestSupportedAgentTypes checks that the values are claude-code, codex and
// opencode, in that order, and that a caller's change to the returned slice
// does not reach the next call.
func TestSupportedAgentTypes(t *testing.T) {
	got := SupportedAgentTypes()
	if want := []string{AgentTypeClaudeCode, AgentTypeCodex, opencodeAgentType}; !slices.Equal(got, want) {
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

// TestAgentTypeForCodex checks that codex is found, names itself and holds one
// registration per identity.
func TestAgentTypeForCodex(t *testing.T) {
	spec, ok := agentTypeFor(AgentTypeCodex)
	if !ok {
		t.Fatalf("agentTypeFor(%q) did not find a spec", AgentTypeCodex)
	}
	if spec.name != AgentTypeCodex {
		t.Fatalf("spec name = %q, want %q", spec.name, AgentTypeCodex)
	}
	if spec.sessionScope != sessionPerIdentity {
		t.Fatalf("codex scope = %v, want sessionPerIdentity", spec.sessionScope)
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
// registration timing needs.
func TestAgentTypeSpecsMatchTiming(t *testing.T) {
	for _, spec := range agentTypeSpecs {
		checkSpecHooks(t, spec)
	}
}

// TestAgentTypeSpecsDeliverToAWriter checks that every agent type builds a
// writer for a registered identity. A spec without one would register an agent
// whose deliveries dereference a nil writer.
func TestAgentTypeSpecsDeliverToAWriter(t *testing.T) {
	for _, spec := range agentTypeSpecs {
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
