package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

// DefaultText answers a request no rule matches.
const DefaultText = "STUB-REPLY-OK"

// DefaultAfterToolText answers a request whose newest input item is a tool
// result, so a scripted tool call cannot repeat forever.
const DefaultAfterToolText = "STUB-REPLY-AFTER-TOOL"

// codeModeTool is the name opencode gives its Code Mode tool, which runs a
// JavaScript program that reaches MCP servers as `tools.<server>.<tool>`.
const codeModeTool = "execute"

// Control is the stub's script, re-read before every model request.
type Control struct {
	// DefaultText answers a request no rule matches.
	DefaultText string `json:"default_text"`
	// AfterToolText answers a request whose newest input item is a tool result.
	AfterToolText string `json:"after_tool_text"`
	// HoldMS delays every answer by this many milliseconds.
	HoldMS int `json:"hold_ms"`
	// Rules are tried in order; the first one that matches answers.
	Rules []Rule `json:"rules"`
}

// Rule answers a request whose newest user text contains When; an empty When
// matches every user text. A rule sets at most one of Text, Tool and Exec.
type Rule struct {
	When string `json:"when"`
	Text string `json:"text"`
	// HoldMS overrides Control.HoldMS when set.
	HoldMS *int `json:"hold_ms,omitempty"`
	// Tool turns the answer into a tool call to an offered tool.
	Tool *ToolRule `json:"tool,omitempty"`
	// Exec turns the answer into a call to opencode's Code Mode tool, named
	// "execute", whose single argument is this JavaScript program under "code".
	// It scripts `tools.<server>.<tool>` calls, as the probe's CALL_EXEC did.
	Exec string `json:"exec,omitempty"`
}

// ToolRule names the tool to call. MatchName is a substring of a tool name the
// request offers, so the control file does not depend on how Codex namespaces
// an MCP server's tools.
type ToolRule struct {
	MatchName string          `json:"match_name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
}

// LoadControl reads a control file; an empty path or a missing file gives the
// defaults. A malformed file is an error.
func LoadControl(path string) (*Control, error) {
	c := &Control{DefaultText: DefaultText, AfterToolText: DefaultAfterToolText}
	if path == "" {
		return c, nil
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return c, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("parsing control file %s: %w", path, err)
	}
	if c.DefaultText == "" {
		c.DefaultText = DefaultText
	}
	if c.AfterToolText == "" {
		c.AfterToolText = DefaultAfterToolText
	}
	if c.HoldMS < 0 {
		return nil, fmt.Errorf("control file %s: hold_ms is negative", path)
	}
	for i, rule := range c.Rules {
		answers := 0
		if rule.Text != "" {
			answers++
		}
		if rule.Tool != nil {
			answers++
		}
		if rule.Exec != "" {
			answers++
		}
		if answers > 1 {
			return nil, fmt.Errorf("control file %s: rules[%d] sets more than one of text, tool and exec; set at most one", path, i)
		}
		if rule.Tool != nil && rule.Tool.MatchName == "" {
			return nil, fmt.Errorf("control file %s: rules[%d].tool.match_name is empty", path, i)
		}
		if rule.HoldMS != nil && *rule.HoldMS < 0 {
			return nil, fmt.Errorf("control file %s: rules[%d].hold_ms is negative", path, i)
		}
	}
	return c, nil
}

// Request is the part of a model request the stub reads.
type Request struct {
	Model    string          `json:"model"`
	Input    json.RawMessage `json:"input"`
	Messages []any           `json:"messages"`
	Tools    []any           `json:"tools"`
	Stream   *bool           `json:"stream"`
}

// Decision is one answer: text, or a tool call the request offers.
type Decision struct {
	Text          string
	Tool          bool
	Namespace     string
	Name          string
	Arguments     string
	CallID        string
	HoldMS        int
	MatchedRule   int
	UnmatchedTool string
}

// Decide picks the answer for a request.
func (c *Control) Decide(req *Request) Decision {
	items := requestItems(req)
	hold := c.HoldMS
	if isToolOutput(newestItem(items)) {
		return Decision{Text: c.AfterToolText, HoldMS: hold, MatchedRule: -1}
	}
	text := newestUserText(items)
	for i, rule := range c.Rules {
		if rule.When != "" && !strings.Contains(text, rule.When) {
			continue
		}
		d := Decision{Text: rule.Text, HoldMS: hold, MatchedRule: i}
		if rule.HoldMS != nil {
			d.HoldMS = *rule.HoldMS
		}
		if d.Text == "" {
			d.Text = c.DefaultText
		}
		if rule.Exec != "" {
			args, err := json.Marshal(map[string]string{"code": rule.Exec})
			if err != nil {
				// A string always marshals; keep the answer well formed anyway.
				args = []byte(`{"code":""}`)
			}
			d.Tool = true
			d.Name = codeModeTool
			d.CallID = "call_stub_1"
			d.Arguments = string(args)
			return d
		}
		if rule.Tool == nil {
			return d
		}
		namespace, name, ok := findTool(rule.Tool.MatchName, req.Tools)
		if !ok {
			d.UnmatchedTool = rule.Tool.MatchName
			d.Text = "STUB: no offered tool matches " + rule.Tool.MatchName
			return d
		}
		d.Tool = true
		d.Namespace = namespace
		d.Name = name
		d.CallID = rule.Tool.CallID
		if d.CallID == "" {
			d.CallID = "call_stub_1"
		}
		d.Arguments = "{}"
		if len(rule.Tool.Arguments) > 0 {
			d.Arguments = string(rule.Tool.Arguments)
		}
		return d
	}
	return Decision{Text: c.DefaultText, HoldMS: hold, MatchedRule: -1}
}

// requestItems returns the request's input items in order, from the Responses
// API input field or, for a chat request, its messages.
func requestItems(req *Request) []any {
	if len(req.Input) > 0 {
		var list []any
		if err := json.Unmarshal(req.Input, &list); err == nil {
			return list
		}
		var text string
		if err := json.Unmarshal(req.Input, &text); err == nil {
			return []any{map[string]any{"role": "user", "content": text}}
		}
	}
	return req.Messages
}

// newestItem returns the last input item, which tells a fresh user message
// from a tool result.
func newestItem(items []any) any {
	if len(items) == 0 {
		return nil
	}
	return items[len(items)-1]
}

// isToolOutput reports whether an input item carries a tool's result.
func isToolOutput(item any) bool {
	m, ok := item.(map[string]any)
	if !ok {
		return false
	}
	switch m["type"] {
	case "function_call_output", "custom_tool_call_output", "tool_search_output", "mcp_tool_call_output":
		return true
	}
	if m["role"] == "tool" {
		return true
	}
	// Anthropic carries a tool's result as a tool_result block in a user
	// message.
	if role, _ := m["role"].(string); role == "user" {
		return hasToolResult(m["content"])
	}
	return false
}

// hasToolResult reports whether a message content value holds a tool_result
// block.
func hasToolResult(v any) bool {
	switch c := v.(type) {
	case []any:
		for _, part := range c {
			if hasToolResult(part) {
				return true
			}
		}
	case map[string]any:
		if kind, _ := c["type"].(string); kind == "tool_result" {
			return true
		}
	}
	return false
}

// newestUserText returns the text of the last user message.
func newestUserText(items []any) string {
	for i := len(items) - 1; i >= 0; i-- {
		m, ok := items[i].(map[string]any)
		if !ok {
			continue
		}
		if role, _ := m["role"].(string); role != "user" {
			continue
		}
		if text := contentText(m["content"]); text != "" {
			return text
		}
	}
	return ""
}

// contentText reads a message content value, which may be a string, a list of
// content parts, or a single part.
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
		if text, ok := c["text"].(string); ok {
			return text
		}
	}
	return ""
}

// findTool searches the request's offered tools for a name containing match and
// returns the name and its namespace, when the tool is nested in a namespace
// object. An offered name equal to match wins over a longer name containing it,
// so a rule naming send_message picks send_message rather than an agent
// program's send_message_to_thread.
func findTool(match string, tools []any) (namespace, name string, ok bool) {
	if namespace, name, ok := findToolExact(match, tools, ""); ok {
		return namespace, name, true
	}
	return findToolIn(match, tools, "")
}

// findToolExact returns the offered tool whose name equals match.
func findToolExact(match string, tools []any, namespace string) (string, string, bool) {
	for _, tool := range tools {
		m, ok := tool.(map[string]any)
		if !ok {
			continue
		}
		if kind, _ := m["type"].(string); kind == "namespace" {
			ns, _ := m["name"].(string)
			if nested, ok := m["tools"].([]any); ok {
				if gotNS, gotName, found := findToolExact(match, nested, ns); found {
					return gotNS, gotName, true
				}
			}
			continue
		}
		name, _ := m["name"].(string)
		if name == "" {
			if fn, ok := m["function"].(map[string]any); ok {
				name, _ = fn["name"].(string)
			}
		}
		if name == match {
			return namespace, name, true
		}
	}
	return "", "", false
}

func findToolIn(match string, tools []any, namespace string) (string, string, bool) {
	for _, tool := range tools {
		m, ok := tool.(map[string]any)
		if !ok {
			continue
		}
		// A namespace object nests the server's tools.
		if kind, _ := m["type"].(string); kind == "namespace" {
			ns, _ := m["name"].(string)
			if nested, ok := m["tools"].([]any); ok {
				if gotNS, gotName, found := findToolIn(match, nested, ns); found {
					return gotNS, gotName, true
				}
				continue
			}
		}
		name, _ := m["name"].(string)
		if name == "" {
			if fn, ok := m["function"].(map[string]any); ok {
				name, _ = fn["name"].(string)
			}
		}
		if name != "" && strings.Contains(name, match) {
			return namespace, name, true
		}
		// Some tool shapes nest the whole function object.
		if fn, ok := m["function"].(map[string]any); ok {
			if nested, ok := fn["tools"].([]any); ok {
				if gotNS, gotName, found := findToolIn(match, nested, namespace); found {
					return gotNS, gotName, true
				}
			}
		}
	}
	return "", "", false
}
