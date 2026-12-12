package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeControl(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "control.json")
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatalf("writing the control file: %v", err)
	}
	return path
}

func TestLoadControlDefaultsWhenMissing(t *testing.T) {
	for _, path := range []string{"", filepath.Join(t.TempDir(), "absent.json")} {
		c, err := LoadControl(path)
		if err != nil {
			t.Fatalf("LoadControl(%q): %v", path, err)
		}
		if c.DefaultText != DefaultText || c.AfterToolText != DefaultAfterToolText {
			t.Fatalf("LoadControl(%q) = %+v, want the defaults", path, c)
		}
	}
}

func TestLoadControlParsesRules(t *testing.T) {
	path := writeControl(t, `{
		"default_text": "fallback",
		"after_tool_text": "after",
		"hold_ms": 250,
		"rules": [
			{"when": "CALL_RECORD", "tool": {"match_name": "record", "arguments": {"note": "x"}, "call_id": "call_9"}},
			{"when": "SAY_HELLO", "text": "hello"}
		]
	}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	if c.DefaultText != "fallback" || c.AfterToolText != "after" || c.HoldMS != 250 {
		t.Fatalf("control = %+v, want the file's values", c)
	}
	if len(c.Rules) != 2 {
		t.Fatalf("rules = %d, want 2", len(c.Rules))
	}
	if got := c.Rules[0].Tool; got == nil || got.MatchName != "record" || got.CallID != "call_9" {
		t.Fatalf("first tool rule = %+v", got)
	}
	if string(c.Rules[0].Tool.Arguments) != `{"note": "x"}` {
		t.Fatalf("arguments = %s", c.Rules[0].Tool.Arguments)
	}
	if c.Rules[1].Text != "hello" {
		t.Fatalf("second rule text = %q", c.Rules[1].Text)
	}
}

func TestLoadControlRejectsBadFiles(t *testing.T) {
	cases := map[string]string{
		"invalid json":       `{`,
		"negative hold":      `{"hold_ms": -1}`,
		"rule without name":  `{"rules": [{"when": "X", "tool": {"arguments": {}}}]}`,
		"rule text and tool": `{"rules": [{"when": "X", "text": "hi", "tool": {"match_name": "record"}}]}`,
		"rule text and exec": `{"rules": [{"when": "X", "text": "hi", "exec": "return 1"}]}`,
		"rule tool and exec": `{"rules": [{"when": "X", "exec": "return 1", "tool": {"match_name": "record"}}]}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadControl(writeControl(t, body)); err == nil {
				t.Fatal("LoadControl accepted an invalid control file")
			}
		})
	}
}

func responsesRequest(t *testing.T, userText string, tools []any) *Request {
	t.Helper()
	input, err := json.Marshal([]any{map[string]any{
		"type": "message", "role": "user",
		"content": []any{map[string]any{"type": "input_text", "text": userText}},
	}})
	if err != nil {
		t.Fatalf("encoding the input: %v", err)
	}
	return &Request{Model: "stub-model", Input: input, Tools: tools}
}

func namespacedTools(server, tool string) []any {
	return []any{map[string]any{
		"type": "namespace", "name": server,
		"tools": []any{map[string]any{
			"type": "function", "name": tool,
			"parameters": map[string]any{"type": "object"},
		}},
	}}
}

func TestDecideScriptedToolCall(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "CALL_RECORD", "tool": {
		"match_name": "record", "arguments": {"note": "x"}, "call_id": "call_9"}}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(responsesRequest(t, "please CALL_RECORD now", namespacedTools("recorder", "record")))
	if !d.Tool {
		t.Fatalf("decision = %+v, want a tool call", d)
	}
	if d.Namespace != "recorder" || d.Name != "record" || d.CallID != "call_9" {
		t.Fatalf("decision = %+v", d)
	}
	if d.Arguments != `{"note": "x"}` {
		t.Fatalf("arguments = %q", d.Arguments)
	}
}

// TestDecidePrefersExactToolName checks that a rule naming send_message picks
// the offered send_message over an earlier offered tool whose longer name
// contains it, such as an agent program's send_message_to_thread.
func TestDecidePrefersExactToolName(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "CALL_SEND", "tool": {"match_name": "send_message"}}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	tools := []any{
		map[string]any{"type": "namespace", "name": "agent", "tools": []any{
			map[string]any{"type": "function", "name": "send_message_to_thread"},
		}},
		map[string]any{"type": "namespace", "name": "peers", "tools": []any{
			map[string]any{"type": "function", "name": "send_message"},
		}},
	}
	d := c.Decide(responsesRequest(t, "please CALL_SEND now", tools))
	if !d.Tool || d.Namespace != "peers" || d.Name != "send_message" {
		t.Fatalf("decision = %+v, want the peers send_message", d)
	}
}

// TestLoadControlParsesExecRule checks that a rule's exec program survives
// parsing (I22), so a scenario can script a Code Mode call.
func TestLoadControlParsesExecRule(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "CALL_PEER", "exec": "return await tools.peer.get_config({})"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	if len(c.Rules) != 1 || c.Rules[0].Exec != "return await tools.peer.get_config({})" {
		t.Fatalf("rules = %+v, want the exec program", c.Rules)
	}
}

// TestDecideExecProgram checks that an exec rule answers with opencode's Code
// Mode tool ("execute") whose code argument is the program, without needing the
// request to offer the tool.
func TestDecideExecProgram(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "CALL_PEER", "exec": "return await tools.peer.get_config({})"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(responsesRequest(t, "please CALL_PEER now", nil))
	if !d.Tool || d.Name != codeModeTool || d.CallID != "call_stub_1" {
		t.Fatalf("decision = %+v, want an execute tool call", d)
	}
	if d.Arguments != `{"code":"return await tools.peer.get_config({})"}` {
		t.Fatalf("arguments = %q", d.Arguments)
	}
}

func TestDecideToolNotOffered(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "CALL_RECORD", "tool": {"match_name": "record"}}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(responsesRequest(t, "please CALL_RECORD", nil))
	if d.Tool {
		t.Fatalf("decision = %+v, want text when the tool is not offered", d)
	}
	if !strings.Contains(d.Text, "record") {
		t.Fatalf("text = %q, want it to name the missing tool", d.Text)
	}
}

func TestDecideAfterToolOutputCannotLoop(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "CALL_RECORD", "tool": {"match_name": "record"}}],
		"after_tool_text": "DONE"}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	input, err := json.Marshal([]any{
		map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "please CALL_RECORD"}}},
		map[string]any{"type": "function_call_output", "call_id": "call_1", "output": "ok"},
	})
	if err != nil {
		t.Fatalf("encoding the input: %v", err)
	}
	d := c.Decide(&Request{Input: input, Tools: namespacedTools("recorder", "record")})
	if d.Tool {
		t.Fatalf("decision = %+v, want text after a tool result", d)
	}
	if d.Text != "DONE" {
		t.Fatalf("text = %q, want the after-tool text", d.Text)
	}

	// Anthropic carries a tool's result as a tool_result block in a user
	// message, so the guard must read that shape too.
	messages := []any{
		map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "please CALL_RECORD"}}},
		map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "tool_use", "id": "toolu_1", "name": "record", "input": map[string]any{}}}},
		map[string]any{"role": "user", "content": []any{map[string]any{"type": "tool_result", "tool_use_id": "toolu_1", "content": "ok"}}},
	}
	d = c.Decide(&Request{Messages: messages, Tools: anthropicTools("record")})
	if d.Tool {
		t.Fatalf("decision = %+v, want text after an Anthropic tool result", d)
	}
	if d.Text != "DONE" {
		t.Fatalf("text = %q, want the after-tool text for Anthropic", d.Text)
	}
}

// TestDecideAnthropicUserText checks that the newest user text is read from an
// Anthropic content array of text blocks.
func TestDecideAnthropicUserText(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SAY_HELLO", "text": "hello"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	messages := []any{
		map[string]any{"role": "user", "content": []any{
			map[string]any{"type": "text", "text": "please SAY_HELLO"},
		}},
	}
	d := c.Decide(&Request{Messages: messages})
	if d.Tool || d.Text != "hello" {
		t.Fatalf("decision = %+v, want the rule's text", d)
	}
}

func TestDecideDefaultTextAndHold(t *testing.T) {
	path := writeControl(t, `{"default_text": "FALLBACK", "hold_ms": 100}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(responsesRequest(t, "nothing matches", nil))
	if d.Tool || d.Text != "FALLBACK" || d.HoldMS != 100 {
		t.Fatalf("decision = %+v", d)
	}
}

func TestDecideRuleOverridesHold(t *testing.T) {
	path := writeControl(t, `{"hold_ms": 10, "rules": [{"when": "SLOW", "text": "late", "hold_ms": 250}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(responsesRequest(t, "SLOW turn", nil))
	if d.HoldMS != 250 || d.Text != "late" {
		t.Fatalf("decision = %+v, want the rule's hold and text", d)
	}
}
