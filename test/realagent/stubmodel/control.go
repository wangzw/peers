package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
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
	// It may contain {{name}} placeholders, each filled from that tool result by
	// AfterToolValues.
	AfterToolText string `json:"after_tool_text"`
	// AfterToolValues maps a placeholder name used in AfterToolText to a regular
	// expression whose first capture group is taken from the newest tool result.
	// A pattern that does not match makes the request a reply error.
	AfterToolValues map[string]string `json:"after_tool_values,omitempty"`
	// HoldMS delays every answer by this many milliseconds.
	HoldMS int `json:"hold_ms"`
	// Rules are tried in order; the first one that matches answers.
	Rules []Rule `json:"rules"`

	// afterToolPatterns holds AfterToolValues compiled by LoadControl.
	afterToolPatterns map[string]*regexp.Regexp
}

// Rule answers a request whose newest user text contains When; an empty When
// matches every user text. A rule sets at most one of Text, Tool, Sequence and
// Exec.
type Rule struct {
	When string `json:"when"`
	// Text answers the request. It may contain {{name}} placeholders, each
	// filled from the newest tool result in the request by Values.
	Text string `json:"text"`
	// Values maps a placeholder name used in Text to a regular expression whose
	// first capture group is taken from the newest tool result. A pattern that
	// does not match makes the request a reply error.
	Values map[string]string `json:"values,omitempty"`
	// HoldMS overrides Control.HoldMS when set.
	HoldMS *int `json:"hold_ms,omitempty"`
	// AfterToolHoldMS overrides HoldMS for the answer given once a Sequence or
	// a single Tool has run. The demo uses it to hold only a turn's final text
	// for the seconds its footer shows, so intermediate calls stay instant.
	AfterToolHoldMS *int `json:"after_tool_hold_ms,omitempty"`
	// StreamMS, when positive, streams a text answer in chunks over that many
	// milliseconds instead of emitting it as one delta, so a recording shows the
	// text arriving gradually as a real model's does. It applies to the
	// Anthropic Messages stream, which is the route Claude Code speaks.
	StreamMS *int `json:"stream_ms,omitempty"`
	// Tool turns the answer into a tool call to an offered tool.
	Tool *ToolRule `json:"tool,omitempty"`
	// Sequence turns the answer into a series of tool calls: the first answers
	// the user text, and each later one answers the previous call's result.
	// AfterToolText answers once the last call's result arrives. A step may
	// carry Text, which the same assistant message emits before the call.
	Sequence []SequenceStep `json:"sequence,omitempty"`
	// AfterToolText answers a request that ends in a tool result once a
	// Sequence or a single Tool has run. It may contain {{name}} placeholders
	// filled from the newest tool result by AfterToolValues. When empty, the
	// control's AfterToolText answers instead.
	AfterToolText string `json:"after_tool_text,omitempty"`
	// AfterToolValues maps a placeholder name used in AfterToolText to a
	// regular expression whose first capture group is taken from the newest
	// tool result.
	AfterToolValues map[string]string `json:"after_tool_values,omitempty"`
	// Exec turns the answer into a call to opencode's Code Mode tool, named
	// "execute", whose single argument is this JavaScript program under "code".
	// It scripts `tools.<server>.<tool>` calls, as the probe's CALL_EXEC did.
	Exec string `json:"exec,omitempty"`

	// valuePatterns holds Values compiled by LoadControl.
	valuePatterns map[string]*regexp.Regexp
	// afterToolPatterns holds AfterToolValues compiled by LoadControl.
	afterToolPatterns map[string]*regexp.Regexp
}

// SequenceStep is one tool call of a rule's sequence. Text, when set, is
// emitted before the call in the same assistant message. HoldMS, when set,
// delays this step's answer instead of the rule's HoldMS.
type SequenceStep struct {
	MatchName string          `json:"match_name"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	CallID    string          `json:"call_id,omitempty"`
	Text      string          `json:"text,omitempty"`
	HoldMS    *int            `json:"hold_ms,omitempty"`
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
		if len(rule.Sequence) > 0 {
			answers++
		}
		if rule.Exec != "" {
			answers++
		}
		if answers > 1 {
			return nil, fmt.Errorf("control file %s: rules[%d] sets more than one of text, tool, sequence and exec; set at most one", path, i)
		}
		if rule.Tool != nil && rule.Tool.MatchName == "" {
			return nil, fmt.Errorf("control file %s: rules[%d].tool.match_name is empty", path, i)
		}
		for j, step := range rule.Sequence {
			if step.MatchName == "" {
				return nil, fmt.Errorf("control file %s: rules[%d].sequence[%d].match_name is empty", path, i, j)
			}
			if step.HoldMS != nil && *step.HoldMS < 0 {
				return nil, fmt.Errorf("control file %s: rules[%d].sequence[%d].hold_ms is negative", path, i, j)
			}
		}
		if rule.HoldMS != nil && *rule.HoldMS < 0 {
			return nil, fmt.Errorf("control file %s: rules[%d].hold_ms is negative", path, i)
		}
		if rule.AfterToolHoldMS != nil && *rule.AfterToolHoldMS < 0 {
			return nil, fmt.Errorf("control file %s: rules[%d].after_tool_hold_ms is negative", path, i)
		}
		if rule.StreamMS != nil && *rule.StreamMS < 0 {
			return nil, fmt.Errorf("control file %s: rules[%d].stream_ms is negative", path, i)
		}
		patterns, err := compileValues(path, fmt.Sprintf("rules[%d].", i), "text", "values", rule.Text, rule.Values)
		if err != nil {
			return nil, err
		}
		if len(patterns) > 0 {
			c.Rules[i].valuePatterns = patterns
		}
		afterPatterns, err := compileValues(path, fmt.Sprintf("rules[%d].", i), "after_tool_text", "after_tool_values", rule.AfterToolText, rule.AfterToolValues)
		if err != nil {
			return nil, err
		}
		if len(afterPatterns) > 0 {
			c.Rules[i].afterToolPatterns = afterPatterns
		}
	}
	patterns, err := compileValues(path, "", "after_tool_text", "after_tool_values", c.AfterToolText, c.AfterToolValues)
	if err != nil {
		return nil, err
	}
	c.afterToolPatterns = patterns
	return c, nil
}

// compileValues compiles a placeholder-to-pattern map and checks that it and
// text agree: every placeholder is named, and a pattern names at least one
// capture group. prefix names the enclosing field in error messages, and
// textField and valuesField are the two JSON keys the check relates.
func compileValues(path, prefix, textField, valuesField, text string, values map[string]string) (map[string]*regexp.Regexp, error) {
	if len(values) == 0 && len(placeholderNames(text)) == 0 {
		return nil, nil
	}
	patterns := make(map[string]*regexp.Regexp, len(values))
	for name, pattern := range values {
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, fmt.Errorf("control file %s: %s%s[%q]: %v", path, prefix, valuesField, name, err)
		}
		if re.NumSubexp() < 1 {
			return nil, fmt.Errorf("control file %s: %s%s[%q] has no capture group", path, prefix, valuesField, name)
		}
		patterns[name] = re
	}
	if text == "" {
		return nil, fmt.Errorf("control file %s: %s%s needs a non-empty %s", path, prefix, valuesField, textField)
	}
	for _, name := range placeholderNames(text) {
		if _, ok := patterns[name]; !ok {
			return nil, fmt.Errorf("control file %s: %s%s uses placeholder %q, which %s does not name", path, prefix, textField, name, valuesField)
		}
	}
	return patterns, nil
}

// placeholderPattern finds a {{name}} placeholder in a rule's text.
var placeholderPattern = regexp.MustCompile(`\{\{([A-Za-z0-9_]+)\}\}`)

// placeholderNames returns the placeholder names text uses, in order.
func placeholderNames(text string) []string {
	matches := placeholderPattern.FindAllStringSubmatch(text, -1)
	names := make([]string, 0, len(matches))
	for _, match := range matches {
		names = append(names, match[1])
	}
	return names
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
	Text      string
	Tool      bool
	Namespace string
	Name      string
	Arguments string
	CallID    string
	HoldMS    int
	// StreamMS, when positive, streams the text over that many milliseconds on
	// the Anthropic Messages route.
	StreamMS      int
	MatchedRule   int
	UnmatchedTool string
	// Err reports that a placeholder in the matched rule's text could not be
	// filled; the server logs it and answers with an error status.
	Err error
}

// Decide picks the answer for a request.
func (c *Control) Decide(req *Request) Decision {
	items := requestItems(req)
	hold := c.HoldMS
	if isToolOutput(newestTurnItem(items)) {
		rule, ruleIndex := c.governingRule(items)
		afterHold := hold
		if rule != nil {
			if rule.HoldMS != nil {
				hold = *rule.HoldMS
			}
			afterHold = hold
			if rule.AfterToolHoldMS != nil {
				afterHold = *rule.AfterToolHoldMS
			}
		}
		issued := toolCallCountAfterUserText(items)
		if rule != nil && len(rule.Sequence) > 0 {
			if issued < len(rule.Sequence) {
				step := rule.Sequence[issued]
				stepHold := hold
				if step.HoldMS != nil {
					stepHold = *step.HoldMS
				}
				return c.stepDecision(step, stepHold, ruleIndex, req)
			}
			return c.afterToolDecision(rule, items, afterHold, ruleIndex)
		}
		if rule != nil {
			return c.afterToolDecision(rule, items, afterHold, ruleIndex)
		}
		return c.afterToolDecision(nil, items, afterHold, -1)
	}
	text := newestUserText(items)
	for i := range c.Rules {
		rule := &c.Rules[i]
		if rule.When != "" && !strings.Contains(text, rule.When) {
			continue
		}
		if rule.HoldMS != nil {
			hold = *rule.HoldMS
		}
		if len(rule.Sequence) > 0 {
			step := rule.Sequence[0]
			if step.HoldMS != nil {
				hold = *step.HoldMS
			}
			return c.stepDecision(step, hold, i, req)
		}
		d := Decision{Text: rule.Text, HoldMS: hold, MatchedRule: i, StreamMS: streamMS(rule)}
		if d.Text == "" {
			d.Text = c.DefaultText
		}
		if len(rule.Values) > 0 {
			filled, err := substituteValues(d.Text, rule.valuePatterns, items, fmt.Sprintf("rules[%d].text", i))
			if err != nil {
				d.Err = err
				return d
			}
			d.Text = filled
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
		return c.toolDecision(rule.Tool.MatchName, rule.Tool.Arguments, rule.Tool.CallID, "", req, d)
	}
	return Decision{Text: c.DefaultText, HoldMS: hold, MatchedRule: -1}
}

// governingRule returns the rule that answered the newest user text before the
// request's tool results, which governs the rest of that turn.
func (c *Control) governingRule(items []any) (*Rule, int) {
	for idx := len(items) - 1; idx >= 0; idx-- {
		text, ok := userTextItem(items[idx])
		if !ok {
			continue
		}
		for i := range c.Rules {
			if c.Rules[i].When == "" || strings.Contains(text, c.Rules[i].When) {
				return &c.Rules[i], i
			}
		}
		return nil, -1
	}
	return nil, -1
}

// toolCallCountAfterUserText counts the tool calls the assistant has issued
// since the newest user text, which is the index of the next sequence step.
func toolCallCountAfterUserText(items []any) int {
	start := 0
	for idx := len(items) - 1; idx >= 0; idx-- {
		if _, ok := userTextItem(items[idx]); ok {
			start = idx + 1
			break
		}
	}
	count := 0
	for _, item := range items[start:] {
		count += toolCallCount(item)
	}
	return count
}

// userTextItem returns the text of an item that is a user message carrying
// text, which is not a tool result.
func userTextItem(item any) (string, bool) {
	if isToolOutput(item) {
		return "", false
	}
	m, ok := item.(map[string]any)
	if !ok {
		return "", false
	}
	role, _ := m["role"].(string)
	if role != "user" {
		return "", false
	}
	text := contentText(m["content"])
	return text, text != ""
}

// toolCallCount returns the number of tool calls one input item records.
func toolCallCount(item any) int {
	m, ok := item.(map[string]any)
	if !ok {
		return 0
	}
	if kind, _ := m["type"].(string); kind == "function_call" || kind == "custom_tool_call" || kind == "mcp_tool_call" {
		return 1
	}
	count := 0
	switch content := m["content"].(type) {
	case []any:
		for _, part := range content {
			if p, ok := part.(map[string]any); ok {
				if kind, _ := p["type"].(string); kind == "tool_use" {
					count++
				}
			}
		}
	}
	if calls, ok := m["tool_calls"].([]any); ok {
		count += len(calls)
	}
	return count
}

// stepDecision answers with one sequence step, optionally with text before it.
func (c *Control) stepDecision(step SequenceStep, hold, ruleIndex int, req *Request) Decision {
	d := Decision{Text: step.Text, HoldMS: hold, MatchedRule: ruleIndex}
	return c.toolDecision(step.MatchName, step.Arguments, step.CallID, step.Text, req, d)
}

// toolDecision turns d into a tool call to an offered tool.
func (c *Control) toolDecision(matchName string, arguments json.RawMessage, callID, text string, req *Request, d Decision) Decision {
	var tools []any
	if req != nil {
		tools = req.Tools
	}
	namespace, name, ok := findTool(matchName, tools)
	if !ok {
		d.Tool = false
		d.UnmatchedTool = matchName
		d.Text = "STUB: no offered tool matches " + matchName
		return d
	}
	d.Tool = true
	d.Text = text
	d.Namespace = namespace
	d.Name = name
	d.CallID = callID
	if d.CallID == "" {
		d.CallID = "call_stub_1"
	}
	d.Arguments = "{}"
	if len(arguments) > 0 {
		d.Arguments = string(arguments)
	}
	return d
}

// streamMS returns a rule's stream duration, or zero when it sets none.
func streamMS(rule *Rule) int {
	if rule != nil && rule.StreamMS != nil {
		return *rule.StreamMS
	}
	return 0
}

// afterToolDecision answers once a turn's tool calls are done, from the rule's
// after_tool_text when it has one and the control's otherwise.
func (c *Control) afterToolDecision(rule *Rule, items []any, hold, ruleIndex int) Decision {
	text := c.AfterToolText
	patterns := c.afterToolPatterns
	where := "after_tool_text"
	if rule != nil && rule.AfterToolText != "" {
		text = rule.AfterToolText
		patterns = rule.afterToolPatterns
		where = fmt.Sprintf("rules[%d].after_tool_text", ruleIndex)
	}
	d := Decision{Text: text, HoldMS: hold, MatchedRule: ruleIndex}
	if rule != nil {
		d.StreamMS = streamMS(rule)
	}
	if len(patterns) > 0 {
		filled, err := substituteValues(d.Text, patterns, items, where)
		if err != nil {
			d.Err = err
			return d
		}
		d.Text = filled
	}
	return d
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

// newestTurnItem returns the newest item that is a tool result or a user
// message carrying text. An agent program may append a system message mid-turn
// (a reminder to keep the user updated), and that message must not turn the
// rest of the turn back into a fresh user message.
func newestTurnItem(items []any) any {
	for i := len(items) - 1; i >= 0; i-- {
		if isToolOutput(items[i]) {
			return items[i]
		}
		if _, ok := userTextItem(items[i]); ok {
			return items[i]
		}
	}
	return nil
}

// isToolOutput reports whether an input item carries a tool's result.
func isToolOutput(item any) bool {
	_, ok := toolResultText(item)
	return ok
}

// toolResultText returns the text of an input item that carries a tool's
// result, from any of the request shapes the stub serves.
func toolResultText(item any) (string, bool) {
	m, ok := item.(map[string]any)
	if !ok {
		return "", false
	}
	switch m["type"] {
	case "function_call_output", "custom_tool_call_output", "tool_search_output", "mcp_tool_call_output":
		return contentText(m["output"]), true
	}
	if m["role"] == "tool" {
		return contentText(m["content"]), true
	}
	// Anthropic carries a tool's result as a tool_result block in a user
	// message.
	if role, _ := m["role"].(string); role == "user" {
		return lastToolResultText(m["content"])
	}
	return "", false
}

// lastToolResultText returns the text of the last tool_result block in a
// message content value.
func lastToolResultText(v any) (string, bool) {
	switch c := v.(type) {
	case []any:
		for i := len(c) - 1; i >= 0; i-- {
			if text, ok := lastToolResultText(c[i]); ok {
				return text, true
			}
		}
	case map[string]any:
		if kind, _ := c["type"].(string); kind == "tool_result" {
			return contentText(c["content"]), true
		}
	}
	return "", false
}

// newestToolResultText returns the text of the newest tool result in the
// request.
func newestToolResultText(items []any) (string, bool) {
	for i := len(items) - 1; i >= 0; i-- {
		if text, ok := toolResultText(items[i]); ok {
			return text, true
		}
	}
	return "", false
}

// substituteValues fills each {{name}} placeholder in text with the first
// capture group of its pattern, run over the newest tool result in the request.
// where names the field whose values and text these are, so an error says
// which control-file field to fix.
func substituteValues(text string, patterns map[string]*regexp.Regexp, items []any, where string) (string, error) {
	toolText, hasTool := newestToolResultText(items)
	var firstErr error
	out := placeholderPattern.ReplaceAllStringFunc(text, func(match string) string {
		if firstErr != nil {
			return match
		}
		name := placeholderPattern.FindStringSubmatch(match)[1]
		re := patterns[name]
		if re == nil {
			firstErr = fmt.Errorf("%s: placeholder %q has no pattern", where, name)
			return match
		}
		if !hasTool {
			firstErr = fmt.Errorf("%s: placeholder %q: the request carries no tool result", where, name)
			return match
		}
		group := re.FindStringSubmatch(toolText)
		if len(group) < 2 {
			firstErr = fmt.Errorf("%s: placeholder %q: pattern %q has no match in the newest tool result", where, name, re.String())
			return match
		}
		if group[1] == "" {
			firstErr = fmt.Errorf("%s: placeholder %q: pattern %q captured an empty value from the newest tool result", where, name, re.String())
			return match
		}
		return group[1]
	})
	return out, firstErr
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
