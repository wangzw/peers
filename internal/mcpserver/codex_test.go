package mcpserver

import (
	"slices"
	"strings"
	"testing"
)

const testCodexThreadID = "01a25b4f-00d0-7233-a5e2-79aed70adc77"

// TestCodexSpec checks that the Codex spec registers on the first tool call and
// carries the hooks that timing needs.
func TestCodexSpec(t *testing.T) {
	if codexSpec.name != AgentTypeCodex {
		t.Fatalf("spec name = %q, want %q", codexSpec.name, AgentTypeCodex)
	}
	if codexSpec.timing != registerOnFirstToolCall {
		t.Fatalf("spec timing = %v, want registerOnFirstToolCall", codexSpec.timing)
	}
	checkSpecHooks(t, codexSpec)
	if slices.Contains(SupportedAgentTypes(), AgentTypeCodex) {
		t.Fatalf("SupportedAgentTypes() offers %q before the agent type is accepted", AgentTypeCodex)
	}
}

// TestCodexIdentityFromCall checks a canonical thread id becomes the stable
// identifier string.
func TestCodexIdentityFromCall(t *testing.T) {
	id, ok := codexSpec.identityFromCall(map[string]any{"threadId": testCodexThreadID}, typeEnv{})
	if !ok {
		t.Fatalf("identityFromCall(%q) did not find an identity", testCodexThreadID)
	}
	if want := "codex:" + testCodexThreadID; id.stableID != want {
		t.Fatalf("stableID = %q, want %q", id.stableID, want)
	}
	if id.name != AgentTypeCodex {
		t.Fatalf("name = %q, want %q", id.name, AgentTypeCodex)
	}
	if id.inboxSocketPath != "" {
		t.Fatalf("inboxSocketPath = %q, want empty", id.inboxSocketPath)
	}
	if id.status != nil {
		t.Fatalf("status = %v, want nil", id.status)
	}
}

// TestCodexIdentityFromCallUppercase checks an uppercase thread id is
// normalized to lowercase in the stable identifier string.
func TestCodexIdentityFromCallUppercase(t *testing.T) {
	upper := strings.ToUpper(testCodexThreadID)
	id, ok := codexSpec.identityFromCall(map[string]any{"threadId": upper}, typeEnv{})
	if !ok {
		t.Fatalf("identityFromCall(%q) did not find an identity", upper)
	}
	if want := "codex:" + testCodexThreadID; id.stableID != want {
		t.Fatalf("stableID = %q, want %q", id.stableID, want)
	}
}

// TestCodexIdentityFromCallMissing checks every value the spec must refuse.
func TestCodexIdentityFromCallMissing(t *testing.T) {
	cases := []struct {
		name string
		meta map[string]any
	}{
		{"no key", map[string]any{}},
		{"non-string", map[string]any{"threadId": 42}},
		{"session name", map[string]any{"threadId": "my-work-thread"}},
		{"empty string", map[string]any{"threadId": ""}},
		{"bad hyphen", map[string]any{"threadId": "01a25b4f00d0-7233-a5e2-79aed70adc77"}},
		{"non-hex", map[string]any{"threadId": "01a25b4f-00d0-7233-a5e2-79aed70adc7g"}},
		{"too short", map[string]any{"threadId": "01a25b4f-00d0-7233-a5e2-79aed70adc7"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if id, ok := codexSpec.identityFromCall(c.meta, typeEnv{}); ok {
				t.Fatalf("identityFromCall(%v) found %+v, want missing", c.meta, id)
			}
		})
	}
}
