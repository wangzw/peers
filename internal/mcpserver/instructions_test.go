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

// TestInstructionsCommonPoints checks that the points the two types share are
// the same whole lines in both texts, so an edit to one text cannot change a
// shared point in one and not the other. Only the points that need Claude
// Code's built-in session tools or the single-prompt session, and the two that
// name them, may differ.
func TestInstructionsCommonPoints(t *testing.T) {
	claude := strings.Split(instructionsFor(claudeCodeSpec, false), "\n")
	codex := strings.Split(instructionsFor(codexSpec, false), "\n")
	// differs holds the opening of every line the two texts do not share.
	differs := []string{
		"This server connects",
		`- A sender name that contains`,
		"- To start a conversation",
		"- When Claude Code's built-in session tools report",
		"- When the user asks to message every agent",
		"- If the user asks to message every agent",
		"- If this session has no built-in session tools",
		"- Pairing keys and connect prompts",
	}
	shared := func(line string, lines []string) bool {
		for _, other := range lines {
			if other == line {
				return true
			}
		}
		return false
	}
	check := func(name string, own, other []string) {
		for _, line := range own {
			if shared(line, other) {
				continue
			}
			allowed := false
			for _, prefix := range differs {
				if strings.HasPrefix(line, prefix) {
					allowed = true
					break
				}
			}
			if !allowed {
				t.Errorf("%s instructions line is not a whole line of the other type's text: %q", name, line)
			}
		}
	}
	check("claude-code", claude, codex)
	check("codex", codex, claude)
}

// TestInstructionsForCodex checks that the codex text addresses this session,
// omits every point that needs Claude Code's built-in session tools or the
// claude -p session, and states the broadcast rule of
// REQ-agent-messaging-044 on its own.
func TestInstructionsForCodex(t *testing.T) {
	got := instructionsFor(codexSpec, false)
	if !strings.HasPrefix(got, "This server connects this session to other agents through peers.") {
		t.Fatalf("codex instructions do not open by addressing this session: %q", got)
	}
	if strings.Contains(got, "even when a session with the same name appears") {
		t.Fatalf("codex instructions keep the from-name point's session-list clause: %q", got)
	}
	for _, unwanted := range []string{"built-in", "Claude Code's", "claude -p"} {
		if strings.Contains(got, unwanted) {
			t.Errorf("codex instructions contain %q", unwanted)
		}
	}
	for _, want := range []string{
		"do not send it through peers on their behalf",
		"tell the user that a local broadcast cannot be done",
		"peers can also notify agents on other hosts",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("codex instructions do not state the broadcast rule, missing %q", want)
		}
	}
	if embedded := instructionsFor(codexSpec, true); embedded != got {
		t.Fatalf("codex instructions change with an embedded Broker")
	}
}
