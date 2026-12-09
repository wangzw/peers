package mcpserver

import (
	"strings"
	"testing"
)

// TestInstructionsWithoutEmbeddedBroker checks that a session without an
// embedded Broker receives the base instructions unchanged.
func TestInstructionsWithoutEmbeddedBroker(t *testing.T) {
	if got := instructionsFor(claudeCodeSpec, false); got != instructions {
		t.Fatalf("instructionsFor(claudeCodeSpec, false) differs from the base instructions")
	}
	cs := connectTestClientWith(t, &stubToolSet{}, instructionsFor(claudeCodeSpec, false))
	info := cs.InitializeResult()
	if info == nil {
		t.Fatal("no initialize result")
	}
	if info.Instructions != instructions {
		t.Fatalf("instructions = %q, want the base instructions", info.Instructions)
	}
	if strings.Contains(info.Instructions, "claude -p") {
		t.Fatalf("base instructions carry the single-prompt item: %q", info.Instructions)
	}
}

// TestInstructionsEmbeddedAddsSinglePromptItem checks that a session with an
// embedded Broker receives the base items followed by the single-prompt item.
func TestInstructionsEmbeddedAddsSinglePromptItem(t *testing.T) {
	cs := connectTestClientWith(t, &stubToolSet{}, instructionsFor(claudeCodeSpec, true))
	info := cs.InitializeResult()
	if info == nil {
		t.Fatal("no initialize result")
	}
	if !strings.HasPrefix(info.Instructions, instructions) {
		t.Fatalf("embedded instructions do not start with the base instructions")
	}
	rest := strings.TrimPrefix(info.Instructions, instructions)
	if !strings.HasPrefix(rest, "\n- ") || strings.Count(rest, "\n- ") != 1 {
		t.Fatalf("new item does not follow the base items as one item: %q", rest)
	}
	for _, want := range []string{"claude -p", "next tool result", "blocking command such as `sleep`", "Not sent"} {
		if !strings.Contains(rest, want) {
			t.Fatalf("single-prompt item = %q, want it to name %q", rest, want)
		}
	}
}
