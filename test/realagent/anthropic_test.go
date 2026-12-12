package realagent

// This file holds the readers the Claude Code scenarios use on Anthropic
// Messages request bodies, and a test of them that starts no container. It
// carries no build tag so the test runs in make test and under the realagent
// tag alike; the scenario files are compiled only with the tag and read the
// same names.

import (
	"encoding/json"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// contentText joins a message content value into text. Anthropic content is a
// string, a list of blocks, or one block.
func contentText(v any) string {
	switch c := v.(type) {
	case string:
		return c
	case []any:
		var b strings.Builder
		for _, part := range c {
			b.WriteString(contentText(part))
		}
		return b.String()
	case map[string]any:
		text, _ := c["text"].(string)
		return text
	}
	return ""
}

// requestBody returns a logged request entry's body object.
func requestBody(entry map[string]any) map[string]any {
	body, _ := entry["body"].(map[string]any)
	return body
}

// lastUserMessage returns the last role "user" message in an Anthropic request
// body, or nil. A delivered message is that message even when a system message
// follows it.
func lastUserMessage(body map[string]any) map[string]any {
	messages, _ := body["messages"].([]any)
	for i := len(messages) - 1; i >= 0; i-- {
		message, ok := messages[i].(map[string]any)
		if ok && message["role"] == "user" {
			return message
		}
	}
	return nil
}

// messagePositions returns the index of the last role "system" message whose
// text carries marker, and the index of the first message with a tool_result
// block. Either is -1 when absent.
func messagePositions(body map[string]any, marker string) (markerIndex, toolResultIndex int) {
	markerIndex, toolResultIndex = -1, -1
	messages, _ := body["messages"].([]any)
	for i, raw := range messages {
		message, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if role, _ := message["role"].(string); role == "system" && strings.Contains(contentText(message["content"]), marker) {
			markerIndex = i
		}
		if toolResultIndex < 0 && messageHasToolResult(message) {
			toolResultIndex = i
		}
	}
	return markerIndex, toolResultIndex
}

// messageHasToolResult reports whether one message carries a tool_result block.
func messageHasToolResult(message map[string]any) bool {
	content, _ := message["content"].([]any)
	for _, part := range content {
		if block, ok := part.(map[string]any); ok && block["type"] == "tool_result" {
			return true
		}
	}
	return false
}

// requestHasToolResult reports whether an Anthropic Messages request body
// carries a tool_result content block in any message.
func requestHasToolResult(body map[string]any) bool {
	messages, _ := body["messages"].([]any)
	for _, raw := range messages {
		message, ok := raw.(map[string]any)
		if ok && messageHasToolResult(message) {
			return true
		}
	}
	return false
}

// messageAt returns the message at index in an Anthropic request body.
func messageAt(body map[string]any, index int) any {
	messages, _ := body["messages"].([]any)
	if index < 0 || index >= len(messages) {
		return nil
	}
	return messages[index]
}

// messageCarrying returns the role, text and index of the first message in body
// whose text carries marker. The index is -1 when no message carries it.
func messageCarrying(body map[string]any, marker string) (role, text string, index int) {
	messages, _ := body["messages"].([]any)
	for i, raw := range messages {
		message, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if text := contentText(message["content"]); strings.Contains(text, marker) {
			role, _ = message["role"].(string)
			return role, text, i
		}
	}
	return "", "", -1
}

// summarizeAnthropicRequest reduces one Anthropic Messages request to the fields
// probe #757 reports.
func summarizeAnthropicRequest(entry map[string]any) map[string]any {
	body := requestBody(entry)
	system, _ := json.Marshal(body["system"])
	stream, hasStream := body["stream"].(bool)
	var messageKinds []string
	messages, _ := body["messages"].([]any)
	for _, raw := range messages {
		message, _ := raw.(map[string]any)
		role, _ := message["role"].(string)
		var kinds []string
		if content, ok := message["content"].([]any); ok {
			for _, part := range content {
				if block, ok := part.(map[string]any); ok {
					if kind, _ := block["type"].(string); kind != "" {
						kinds = append(kinds, kind)
					}
				}
			}
		} else if _, ok := message["content"].(string); ok {
			kinds = append(kinds, "string")
		}
		messageKinds = append(messageKinds, role+"["+strings.Join(kinds, ",")+"]")
	}
	return map[string]any{
		"ts":           entry["ts"],
		"method":       entry["method"],
		"path":         entry["path"],
		"query":        entry["query"],
		"status":       entry["status"],
		"body_bytes":   entry["body_bytes"],
		"model":        body["model"],
		"stream":       stream,
		"has_stream":   hasStream,
		"system_bytes": len(system),
		"tools":        requestToolNames(body),
		"messages":     messageKinds,
	}
}

// requestToolNames returns the names of the tools an Anthropic request offers.
func requestToolNames(body map[string]any) []string {
	tools, _ := body["tools"].([]any)
	var names []string
	for _, raw := range tools {
		model, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if name, _ := model["name"].(string); name != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// envelopeName returns the value of the cross-session envelope's from-name
// attribute in text. The envelope writes the value as a Go-quoted string.
func envelopeName(text string) (string, bool) {
	const prefix = "<cross-session-message from-name="
	i := strings.Index(text, prefix)
	if i < 0 {
		return "", false
	}
	rest := text[i+len(prefix):]
	if rest == "" || rest[0] != '"' {
		return "", false
	}
	escaped := false
	for j := 1; j < len(rest); j++ {
		switch {
		case escaped:
			escaped = false
		case rest[j] == '\\':
			escaped = true
		case rest[j] == '"':
			value, err := strconv.Unquote(rest[:j+1])
			if err != nil {
				return "", false
			}
			return value, true
		}
	}
	return "", false
}

// decodeAnthropicBody parses one request body fixture.
func decodeAnthropicBody(t *testing.T, raw string) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal([]byte(raw), &body); err != nil {
		t.Fatalf("parsing the request body fixture: %v\n%s", err, raw)
	}
	return body
}

// TestClaudeRequestReaders checks the readers against the request shapes probe
// #757 recorded: Q2's two requests of one turn, and Q7's idle and held-call
// deliveries. It starts no container, so it runs in make test.
func TestClaudeRequestReaders(t *testing.T) {
	t.Run("Q2 first request of a turn", func(t *testing.T) {
		body := decodeAnthropicBody(t, `{
			"model": "claude-opus-5-5",
			"stream": true,
			"system": [{"type": "text", "text": "You are Claude Code."}],
			"tools": [{"name": "Read"}, {"name": "Bash", "description": "run a command"}],
			"messages": [
				{"role": "user", "content": [
					{"type": "text", "text": "<attribution system-reminder>"},
					{"type": "text", "text": "hello probe"}
				]},
				{"role": "system", "content": [{"type": "text", "text": "<system text>"}]}
			]
		}`)
		summary := summarizeAnthropicRequest(map[string]any{
			"kind": "request", "method": "POST", "path": "/v1/messages", "status": float64(200), "body": body,
		})
		// The recorded first request of a turn (turn_request[0]) has the user's
		// text blocks followed by a system message whose content is a list of
		// text blocks, so summarizeAnthropicRequest reports system[text].
		if got := summary["messages"].([]string); !slices.Equal(got, []string{"user[text,text]", "system[text]"}) {
			t.Fatalf("message kinds = %v, want the recorded user[text,text], system[text]", got)
		}
		if got := summary["tools"].([]string); !slices.Equal(got, []string{"Bash", "Read"}) {
			t.Fatalf("tool names = %v, want sorted Bash, Read", got)
		}
		user := lastUserMessage(body)
		if user == nil || !strings.Contains(contentText(user["content"]), "hello probe") {
			t.Fatalf("lastUserMessage = %v, want the user message carrying hello probe", user)
		}
		if requestHasToolResult(body) {
			t.Fatal("the first request carries a tool_result; it has none")
		}
	})

	t.Run("Q2 second request of a turn", func(t *testing.T) {
		body := decodeAnthropicBody(t, `{
			"messages": [
				{"role": "user", "content": [
					{"type": "text", "text": "<attribution system-reminder>"},
					{"type": "text", "text": "CALL_BASH please"}
				]},
				{"role": "system", "content": "system string"},
				{"role": "assistant", "content": [
					{"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"command": "echo probe-tool-ok"}}
				]},
				{"role": "user", "content": [
					{"type": "tool_result", "tool_use_id": "toolu_1", "content": [{"type": "text", "text": "probe-tool-ok"}]}
				]}
			]
		}`)
		summary := summarizeAnthropicRequest(map[string]any{
			"kind": "request", "method": "POST", "path": "/v1/messages", "status": float64(200), "body": body,
		})
		want := []string{"user[text,text]", "system[string]", "assistant[tool_use]", "user[tool_result]"}
		if got := summary["messages"].([]string); !slices.Equal(got, want) {
			t.Fatalf("message kinds = %v, want the recorded %v", got, want)
		}
		if !requestHasToolResult(body) {
			t.Fatal("the second request carries no tool_result")
		}
		markerIndex, toolResultIndex := messagePositions(body, "probe-tool-ok")
		if markerIndex != -1 || toolResultIndex != 3 {
			t.Fatalf("messagePositions = (%d, %d), want (-1, 3): the output is in the tool_result message, not a system message", markerIndex, toolResultIndex)
		}
	})

	t.Run("Q7 idle delivery", func(t *testing.T) {
		body := decodeAnthropicBody(t, `{
			"messages": [
				{"role": "user", "content": [
					{"type": "text", "text": "<attribution system-reminder>"},
					{"type": "text", "text": "Another Claude session sent a message:\n<cross-session-message from-name=\"probe-sender@host.1001#b19c79a2c3d4\">\nPEER-IDLE-MARKER\n</cross-session-message>\n\nThis came from another Claude session."}
				]},
				{"role": "system", "content": [{"type": "text", "text": "<system text>"}]}
			]
		}`)
		summary := summarizeAnthropicRequest(map[string]any{
			"kind": "request", "method": "POST", "path": "/v1/messages", "status": float64(200), "body": body,
		})
		// The recorded idle delivery request (idle_delivery_request) has the
		// delivered user message followed by a system message of text blocks.
		if got := summary["messages"].([]string); !slices.Equal(got, []string{"user[text,text]", "system[text]"}) {
			t.Fatalf("message kinds = %v, want the recorded user[text,text], system[text]", got)
		}
		user := lastUserMessage(body)
		if user == nil || !strings.Contains(contentText(user["content"]), "PEER-IDLE-MARKER") {
			t.Fatalf("lastUserMessage = %v, want the message carrying PEER-IDLE-MARKER", user)
		}
		text := contentText(user["content"])
		if !strings.Contains(text, "<cross-session-message from-name=") {
			t.Fatalf("the idle message carries no cross-session envelope; text:\n%s", text)
		}
		if name, ok := envelopeName(text); !ok || name != "probe-sender@host.1001#b19c79a2c3d4" {
			t.Fatalf("envelopeName = (%q, %t), want probe-sender@host.1001#b19c79a2c3d4", name, ok)
		}
		if role, _, index := messageCarrying(body, "PEER-IDLE-MARKER"); role != "user" || index != 0 {
			t.Fatalf("messageCarrying = (%q, %d), want the user message at index 0", role, index)
		}
		if markerIndex, toolResultIndex := messagePositions(body, "PEER-IDLE-MARKER"); markerIndex != -1 || toolResultIndex != -1 {
			t.Fatalf("messagePositions = (%d, %d), want (-1, -1): the idle message is a user message", markerIndex, toolResultIndex)
		}
	})

	t.Run("Q7 held-call delivery", func(t *testing.T) {
		body := decodeAnthropicBody(t, `{
			"messages": [
				{"role": "user", "content": [
					{"type": "text", "text": "<attribution system-reminder>"},
					{"type": "text", "text": "CALL_SLOW please"}
				]},
				{"role": "system", "content": "<system text>"},
				{"role": "assistant", "content": [{"type": "text", "text": "running the sleep"}]},
				{"role": "user", "content": "tool progress note"},
				{"role": "system", "content": "<system text>"},
				{"role": "assistant", "content": [
					{"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"command": "sleep 8"}}
				]},
				{"role": "user", "content": [
					{"type": "tool_result", "tool_use_id": "toolu_1", "content": [{"type": "text", "text": "done"}]}
				]},
				{"role": "system", "content": [
					{"type": "text", "cache_control": {"type": "ephemeral"}, "text": "Another Claude session sent a message while you were working:\n<cross-session-message from-name=\"probe-sender@host.1001#b19c79a2c3d4\">\nPEER-MIDTURN-MARKER\n</cross-session-message>\n\nThis came from another Claude session."}
				]}
			]
		}`)
		summary := summarizeAnthropicRequest(map[string]any{
			"kind": "request", "method": "POST", "path": "/v1/messages", "status": float64(200), "body": body,
		})
		// The recorded tool-result request (midturn_tool_result_request) has this
		// message sequence, with the delivered envelope as the last system
		// message after the tool_result message.
		wantKinds := []string{"user[text,text]", "system[string]", "assistant[text]", "user[string]", "system[string]", "assistant[tool_use]", "user[tool_result]", "system[text]"}
		if got := summary["messages"].([]string); !slices.Equal(got, wantKinds) {
			t.Fatalf("message kinds = %v, want the recorded %v", got, wantKinds)
		}
		markerIndex, toolResultIndex := messagePositions(body, "PEER-MIDTURN-MARKER")
		if markerIndex != 7 || toolResultIndex != 6 || markerIndex <= toolResultIndex {
			t.Fatalf("messagePositions = (%d, %d), want the marker system message (7) after the tool_result message (6)", markerIndex, toolResultIndex)
		}
		markerMessage, _ := messageAt(body, markerIndex).(map[string]any)
		if text := contentText(markerMessage["content"]); !strings.Contains(text, "while you were working") {
			t.Fatalf("the marker message does not begin as the recorded held-call notice; text:\n%s", text)
		}
		if name, ok := envelopeName(contentText(markerMessage["content"])); !ok || name != "probe-sender@host.1001#b19c79a2c3d4" {
			t.Fatalf("envelopeName = (%q, %t), want probe-sender@host.1001#b19c79a2c3d4", name, ok)
		}
		if role, _, index := messageCarrying(body, "PEER-MIDTURN-MARKER"); role != "system" || index != 7 {
			t.Fatalf("messageCarrying = (%q, %d), want the system message at index 7", role, index)
		}
	})

	t.Run("Q7 sender-field from-names", func(t *testing.T) {
		// A name the receiver's cleaning changes carries the disambiguator;
		// a name that does not fit is shortened with the full disambiguator.
		for _, sig := range []string{
			"ab [b19c79]@host.1001#b19c79a2c3d4",
			strings.Repeat("n", 40) + " [b19c79]@host.1001#b19c79a2c3d4",
		} {
			frame := "<cross-session-message from-name=" + strconv.Quote(sig) + ">\nPROBE-SENDER-MARKER\n</cross-session-message>"
			if got, ok := envelopeName(frame); !ok || got != sig {
				t.Fatalf("envelopeName(%q) = (%q, %t), want %q", frame, got, ok, sig)
			}
		}
		if _, ok := envelopeName("no envelope here"); ok {
			t.Fatal("envelopeFromName found a from-name in text without an envelope")
		}
	})
}
