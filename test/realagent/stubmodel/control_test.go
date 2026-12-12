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
		"value pattern invalid": `{"rules": [{"when": "X", "text": "{{k}}",
			"values": {"k": "("}}]}`,
		"value pattern without group": `{"rules": [{"when": "X", "text": "{{k}}",
			"values": {"k": "[a-z]+"}}]}`,
		"placeholder without pattern": `{"rules": [{"when": "X", "text": "{{k}}", "values": {}}]}`,
		"values without text":         `{"rules": [{"when": "X", "values": {"k": "(.)"}}]}`,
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

// requestWithToolResult builds a request whose newest user text is userText
// and whose newest tool result carries result, in one of the request shapes the
// stub serves: OpenAI Responses, chat completions and Anthropic Messages.
func requestWithToolResult(t *testing.T, shape, result, userText string) *Request {
	t.Helper()
	switch shape {
	case "responses":
		input, err := json.Marshal([]any{
			map[string]any{"type": "message", "role": "user", "content": []any{
				map[string]any{"type": "input_text", "text": "call the tool"},
			}},
			map[string]any{"type": "function_call_output", "call_id": "call_1", "output": result},
			map[string]any{"type": "message", "role": "user", "content": []any{
				map[string]any{"type": "input_text", "text": userText},
			}},
		})
		if err != nil {
			t.Fatalf("encoding the input: %v", err)
		}
		return &Request{Input: input}
	case "chat":
		return &Request{Messages: []any{
			map[string]any{"role": "user", "content": "call the tool"},
			map[string]any{"role": "assistant", "content": "calling"},
			map[string]any{"role": "tool", "content": result},
			map[string]any{"role": "user", "content": userText},
		}}
	case "anthropic":
		return &Request{Messages: []any{
			map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "call the tool"}}},
			map[string]any{"role": "assistant", "content": []any{map[string]any{
				"type": "tool_use", "id": "toolu_1", "name": "record", "input": map[string]any{},
			}}},
			map[string]any{"role": "user", "content": []any{map[string]any{
				"type": "tool_result", "tool_use_id": "toolu_1", "content": result,
			}}},
			map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": userText}}},
		}}
	}
	t.Fatalf("unknown request shape %q", shape)
	return nil
}

// requestWithoutToolResult builds a request that carries no tool result.
func requestWithoutToolResult(t *testing.T, shape, userText string) *Request {
	t.Helper()
	switch shape {
	case "responses":
		input, err := json.Marshal([]any{map[string]any{
			"type": "message", "role": "user",
			"content": []any{map[string]any{"type": "input_text", "text": userText}},
		}})
		if err != nil {
			t.Fatalf("encoding the input: %v", err)
		}
		return &Request{Input: input}
	case "chat":
		return &Request{Messages: []any{map[string]any{"role": "user", "content": userText}}}
	case "anthropic":
		return &Request{Messages: []any{map[string]any{
			"role": "user", "content": []any{map[string]any{"type": "text", "text": userText}},
		}}}
	}
	t.Fatalf("unknown request shape %q", shape)
	return nil
}

// substitutionShapes lists the request shapes the substitution cases run over.
var substitutionShapes = []string{"responses", "chat", "anthropic"}

func TestDecideSubstitutesOneValue(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SAY_KEY", "text": "The pairing key is {{key}}.",
		"values": {"key": "pairing key: ([A-Za-z0-9-]+)"}}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape, func(t *testing.T) {
			d := c.Decide(requestWithToolResult(t, shape, "pairing key: 4F2A-9C1B", "now SAY_KEY"))
			if d.Err != nil {
				t.Fatalf("Decide: %v", d.Err)
			}
			if d.Text != "The pairing key is 4F2A-9C1B." {
				t.Fatalf("text = %q, want the value from the tool result", d.Text)
			}
		})
	}
}

func TestDecideSubstitutesSeveralValues(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SAY_CONFIG", "text": "broker {{addr}} at {{time}}",
		"values": {"addr": "address ([0-9.:]+)", "time": "at ([0-9:]+)"}}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape, func(t *testing.T) {
			d := c.Decide(requestWithToolResult(t, shape, "address 10.0.0.5:7000 at 14:30", "now SAY_CONFIG"))
			if d.Err != nil {
				t.Fatalf("Decide: %v", d.Err)
			}
			if d.Text != "broker 10.0.0.5:7000 at 14:30" {
				t.Fatalf("text = %q, want both values from the tool result", d.Text)
			}
		})
	}
}

func TestDecideMissingValueIsReported(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SAY_KEY", "text": "The pairing key is {{key}}.",
		"values": {"key": "pairing key: ([A-Za-z0-9-]+)"}}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape+"/no match", func(t *testing.T) {
			d := c.Decide(requestWithToolResult(t, shape, "no key here", "now SAY_KEY"))
			if d.Err == nil {
				t.Fatalf("decision = %+v, want an error for a missing value", d)
			}
			if !strings.Contains(d.Err.Error(), "key") {
				t.Fatalf("error = %q, want it to name the placeholder", d.Err)
			}
		})
		t.Run(shape+"/no tool result", func(t *testing.T) {
			d := c.Decide(requestWithoutToolResult(t, shape, "now SAY_KEY"))
			if d.Err == nil {
				t.Fatalf("decision = %+v, want an error when the request has no tool result", d)
			}
		})
	}
}

// TestDecideEmptyCapturedValueIsReported checks that a pattern which matches
// but captures no value is reported, not substituted with an empty string.
func TestDecideEmptyCapturedValueIsReported(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SAY_KEY", "text": "The pairing key is {{key}}.",
		"values": {"key": "pairing key: *([A-Za-z0-9-]*)"}}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape, func(t *testing.T) {
			d := c.Decide(requestWithToolResult(t, shape, "pairing key: ", "now SAY_KEY"))
			if d.Err == nil {
				t.Fatalf("decision = %+v, want an error for an empty captured value", d)
			}
		})
	}
}

// TestDecidePlainTextUnchanged checks that a rule without placeholders answers
// exactly its text, even though the request carries a tool result.
func TestDecidePlainTextUnchanged(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SAY_HELLO", "text": "hello there"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape, func(t *testing.T) {
			d := c.Decide(requestWithToolResult(t, shape, "pairing key: 4F2A", "please SAY_HELLO"))
			if d.Err != nil || d.Text != "hello there" {
				t.Fatalf("decision = %+v, want the rule's text unchanged", d)
			}
		})
	}
}

// requestEndingInToolResult builds a request whose newest item is the tool
// result itself, which is the shape a client sends right after a tool call.
func requestEndingInToolResult(t *testing.T, shape, result string) *Request {
	t.Helper()
	switch shape {
	case "responses":
		input, err := json.Marshal([]any{
			map[string]any{"type": "message", "role": "user", "content": []any{
				map[string]any{"type": "input_text", "text": "call the tool"},
			}},
			map[string]any{"type": "function_call_output", "call_id": "call_1", "output": result},
		})
		if err != nil {
			t.Fatalf("encoding the input: %v", err)
		}
		return &Request{Input: input}
	case "chat":
		return &Request{Messages: []any{
			map[string]any{"role": "user", "content": "call the tool"},
			map[string]any{"role": "assistant", "content": "calling"},
			map[string]any{"role": "tool", "content": result},
		}}
	case "anthropic":
		return &Request{Messages: []any{
			map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "call the tool"}}},
			map[string]any{"role": "assistant", "content": []any{map[string]any{
				"type": "tool_use", "id": "toolu_1", "name": "record", "input": map[string]any{},
			}}},
			map[string]any{"role": "user", "content": []any{map[string]any{
				"type": "tool_result", "tool_use_id": "toolu_1", "content": result,
			}}},
		}}
	}
	t.Fatalf("unknown request shape %q", shape)
	return nil
}

// TestDecideSubstitutesAfterToolValue checks that after_tool_text can quote a
// value from the newest tool result, which is how the demo's replay repeats the
// pairing key the run itself generated.
func TestDecideSubstitutesAfterToolValue(t *testing.T) {
	path := writeControl(t, `{"after_tool_text": "The key is {{key}}.",
		"after_tool_values": {"key": "key: ([A-Z0-9-]+)"}}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape, func(t *testing.T) {
			d := c.Decide(requestEndingInToolResult(t, shape, "key: 4F2A-9C1B"))
			if d.Err != nil {
				t.Fatalf("Decide: %v", d.Err)
			}
			if d.Text != "The key is 4F2A-9C1B." {
				t.Fatalf("text = %q, want the value from the tool result", d.Text)
			}
		})
	}
}

func TestDecideAfterToolMissingValueIsReported(t *testing.T) {
	path := writeControl(t, `{"after_tool_text": "The key is {{key}}.",
		"after_tool_values": {"key": "key: ([A-Z0-9-]+)"}}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape, func(t *testing.T) {
			d := c.Decide(requestEndingInToolResult(t, shape, "no key here"))
			if d.Err == nil || !strings.Contains(d.Err.Error(), "key") {
				t.Fatalf("decision = %+v, want an error naming the placeholder", d)
			}
		})
	}
}

func TestDecideAfterToolPlainTextUnchanged(t *testing.T) {
	path := writeControl(t, `{"after_tool_text": "plain answer"}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	for _, shape := range substitutionShapes {
		t.Run(shape, func(t *testing.T) {
			d := c.Decide(requestEndingInToolResult(t, shape, "key: 4F2A"))
			if d.Err != nil || d.Text != "plain answer" {
				t.Fatalf("decision = %+v, want the text unchanged", d)
			}
		})
	}
}

func TestLoadControlRejectsBadAfterToolValues(t *testing.T) {
	cases := map[string]string{
		"invalid pattern": `{"after_tool_text": "{{k}}", "after_tool_values": {"k": "("}}`,
		"pattern without group": `{"after_tool_text": "{{k}}",
			"after_tool_values": {"k": "[a-z]+"}}`,
		"placeholder without pattern": `{"after_tool_text": "{{k}}", "after_tool_values": {}}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadControl(writeControl(t, body)); err == nil {
				t.Fatalf("LoadControl(%s) = nil error, want a rejection", body)
			}
		})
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

// anthropicTurn builds an Anthropic request whose newest user text is prompt,
// followed by the given assistant tool_use names and their results.
func anthropicTurn(t *testing.T, prompt string, calls []string, tools []any) *Request {
	t.Helper()
	messages := []any{map[string]any{"role": "user", "content": []any{
		map[string]any{"type": "text", "text": prompt},
	}}}
	for i, call := range calls {
		id := "toolu_" + string(rune('a'+i))
		messages = append(messages,
			map[string]any{"role": "assistant", "content": []any{map[string]any{
				"type": "tool_use", "id": id, "name": call, "input": map[string]any{},
			}}},
			map[string]any{"role": "user", "content": []any{map[string]any{
				"type": "tool_result", "tool_use_id": id, "content": "ok",
			}}},
		)
	}
	return &Request{Messages: messages, Tools: tools}
}

// TestDecideSequenceOfToolCalls checks that a rule's sequence issues one call
// per request and then answers the final text once every call has run.
func TestDecideSequenceOfToolCalls(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SURVEY", "sequence": [
		{"match_name": "Bash", "arguments": {"command": "one"}},
		{"match_name": "Bash", "arguments": {"command": "two"}}
	], "after_tool_text": "SURVEY DONE"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	tools := anthropicTools("Bash")

	d := c.Decide(anthropicTurn(t, "please SURVEY", nil, tools))
	if !d.Tool || d.Arguments != `{"command": "one"}` {
		t.Fatalf("first decision = %+v, want the first step", d)
	}
	d = c.Decide(anthropicTurn(t, "please SURVEY", []string{"Bash"}, tools))
	if !d.Tool || d.Arguments != `{"command": "two"}` {
		t.Fatalf("second decision = %+v, want the second step", d)
	}
	d = c.Decide(anthropicTurn(t, "please SURVEY", []string{"Bash", "Bash"}, tools))
	if d.Tool || d.Text != "SURVEY DONE" {
		t.Fatalf("third decision = %+v, want the rule's after-tool text", d)
	}
}

// TestDecideSequenceStepText checks that a step's text is emitted before its
// call in the same decision, which is how a turn explains itself before asking
// the other agent.
func TestDecideSequenceStepText(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "ASK", "sequence": [
		{"match_name": "Bash", "arguments": {"command": "ls"}},
		{"match_name": "send_message", "arguments": {"to": "bob@api-server"},
		 "text": "Found the cause. Sending it now."}
	], "after_tool_text": "SENT"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	tools := append(anthropicTools("Bash"), anthropicTools("send_message")...)
	d := c.Decide(anthropicTurn(t, "please ASK", []string{"Bash"}, tools))
	if !d.Tool || d.Name != "send_message" {
		t.Fatalf("decision = %+v, want the step's call", d)
	}
	if d.Text != "Found the cause. Sending it now." {
		t.Fatalf("text = %q, want the step's text", d.Text)
	}
}

// TestDecideRuleAfterToolTextOverridesControl checks that a rule's own
// after-tool text answers its turn, not the control's.
func TestDecideRuleAfterToolTextOverridesControl(t *testing.T) {
	path := writeControl(t, `{"after_tool_text": "CONTROL",
		"rules": [{"when": "ASK", "tool": {"match_name": "Bash"},
			"after_tool_text": "RULE"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(anthropicTurn(t, "please ASK", []string{"Bash"}, anthropicTools("Bash")))
	if d.Text != "RULE" {
		t.Fatalf("text = %q, want the rule's after-tool text", d.Text)
	}
}

// TestDecideAfterToolErrorNamesFields checks that a failed placeholder names
// the control field a reader has to fix.
func TestDecideAfterToolErrorNamesFields(t *testing.T) {
	path := writeControl(t, `{"after_tool_text": "{{key}}", "after_tool_values": {"key": "key: ([A-Z]+)"}}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(anthropicTurn(t, "ASK", []string{"Bash"}, anthropicTools("Bash")))
	if d.Err == nil {
		t.Fatalf("decision = %+v, want an error for the missing value", d)
	}
	if !strings.Contains(d.Err.Error(), "after_tool_text") || !strings.Contains(d.Err.Error(), "key") {
		t.Fatalf("error = %q, want it to name after_tool_text and the placeholder", d.Err)
	}
}

// TestDecideSystemMessageDuringTurnKeepsSequence checks that a system message an
// agent program appends between tool results does not restart the sequence,
// which would replay the first call forever.
func TestDecideSystemMessageDuringTurnKeepsSequence(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SURVEY", "sequence": [
		{"match_name": "Bash", "arguments": {"command": "one"}},
		{"match_name": "Bash", "arguments": {"command": "two"}}
	], "after_tool_text": "DONE"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	messages := []any{
		map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "please SURVEY"}}},
		map[string]any{"role": "assistant", "content": []any{map[string]any{
			"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": map[string]any{}}}},
		map[string]any{"role": "user", "content": []any{map[string]any{
			"type": "tool_result", "tool_use_id": "toolu_1", "content": "ok"}}},
		map[string]any{"role": "system", "content": "The user hasn't heard from you in a while."},
	}
	d := c.Decide(&Request{Messages: messages, Tools: anthropicTools("Bash")})
	if !d.Tool || d.Arguments != `{"command": "two"}` {
		t.Fatalf("decision = %+v, want the sequence's second step", d)
	}
}

// TestLoadControlRejectsSequenceWithoutName checks that a sequence step must
// name the tool it calls.
func TestLoadControlRejectsSequenceWithoutName(t *testing.T) {
	body := `{"rules": [{"when": "X", "sequence": [{"arguments": {"command": "x"}}]}]}`
	if _, err := LoadControl(writeControl(t, body)); err == nil {
		t.Fatal("LoadControl accepted a sequence step without match_name")
	}
}

// TestDecideStreamMS checks that a rule's stream_ms reaches the decision, so the
// Messages route can stream the text over that time.
func TestDecideStreamMS(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "STREAM", "text": "hello", "stream_ms": 400}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	d := c.Decide(responsesRequest(t, "please STREAM now", nil))
	if d.StreamMS != 400 || d.Text != "hello" {
		t.Fatalf("decision = %+v, want stream_ms 400 with the rule's text", d)
	}
}

// TestLoadControlRejectsNegativeStreamMS checks that a negative stream_ms is a
// control-file error.
func TestLoadControlRejectsNegativeStreamMS(t *testing.T) {
	if _, err := LoadControl(writeControl(t, `{"rules": [{"when": "X", "text": "hi", "stream_ms": -1}]}`)); err == nil {
		t.Fatal("LoadControl accepted a negative stream_ms")
	}
}

// TestDecideStepAndAfterToolHolds checks that a step's own hold_ms delays that
// step, and after_tool_hold_ms delays only the turn's final answer, which is how
// the demo holds a turn's last text for the seconds its footer shows.
func TestDecideStepAndAfterToolHolds(t *testing.T) {
	path := writeControl(t, `{"rules": [{"when": "SURVEY", "hold_ms": 10, "after_tool_hold_ms": 900,
		"sequence": [
			{"match_name": "Bash", "arguments": {"command": "one"}, "hold_ms": 250},
			{"match_name": "Bash", "arguments": {"command": "two"}}
		], "after_tool_text": "DONE"}]}`)
	c, err := LoadControl(path)
	if err != nil {
		t.Fatalf("LoadControl: %v", err)
	}
	tools := anthropicTools("Bash")
	if d := c.Decide(anthropicTurn(t, "please SURVEY", nil, tools)); d.HoldMS != 250 {
		t.Fatalf("first step hold = %d, want its own 250", d.HoldMS)
	}
	if d := c.Decide(anthropicTurn(t, "please SURVEY", []string{"Bash"}, tools)); d.HoldMS != 10 {
		t.Fatalf("second step hold = %d, want the rule's 10", d.HoldMS)
	}
	if d := c.Decide(anthropicTurn(t, "please SURVEY", []string{"Bash", "Bash"}, tools)); d.HoldMS != 900 {
		t.Fatalf("after-tool hold = %d, want 900", d.HoldMS)
	}
}

// TestLoadControlRejectsNegativeStepAndAfterToolHolds checks that both new hold
// fields reject a negative value.
func TestLoadControlRejectsNegativeStepAndAfterToolHolds(t *testing.T) {
	cases := map[string]string{
		"step hold":       `{"rules": [{"when": "X", "sequence": [{"match_name": "Bash", "hold_ms": -1}]}]}`,
		"after tool hold": `{"rules": [{"when": "X", "text": "hi", "after_tool_hold_ms": -1}]}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := LoadControl(writeControl(t, body)); err == nil {
				t.Fatal("LoadControl accepted a negative hold")
			}
		})
	}
}
