//go:build realagent

package realagent

import (
	"encoding/json"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/realagent/driver"
)

// TestClaudeReachesPromptOffline answers probe #757's start-up questions about
// reaching the prompt and the first-run configuration. It starts a real Claude
// Code with no network, the account that runs the test, and a placeholder
// token, pointed at the stub over plain http://, and reports the time to the
// prompt, the screen, the ready marker the harness waits for, and whether any
// first-run dialog or startup request appeared.
func TestClaudeReachesPromptOffline(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{})
	elapsed := h.StartClaude("one")
	screen := h.Screen("one")

	t.Logf("PROBE claude_ready = {\"after_ms\":%d,\"ready_marker\":%q}", elapsed.Milliseconds(), claudeReadyMarker)
	t.Logf("PROBE claude_ready_screen = %s", strings.TrimSpace(screen))

	if !strings.Contains(screen, claudeReadyMarker) {
		t.Fatalf("the session is not at its prompt; screen:\n%s", screen)
	}
	// Every first-run dialog the probe met, or that a different authentication
	// variable opens, must be absent from the configuration the harness writes.
	for _, dialog := range []string{
		"Choose the text style",
		"Press Enter to continue",
		"Quick safety check",
		"Do you want to use this API key?",
	} {
		if strings.Contains(screen, dialog) {
			t.Errorf("first-run dialog %q is on screen at ready; screen:\n%s", dialog, screen)
		}
	}
	// Every request the stub logs counts, so a startup GET /v1/models or a
	// request outside /v1 is seen, not only a model call.
	startup := len(h.stubRequests())
	if startup != 0 {
		t.Fatalf("%d requests reached the stub before any prompt; Claude Code is expected to send none at startup; log:\n%s", startup, h.stubLog())
	}
	t.Logf("PROBE startup_model_requests = %d", startup)

	// One plain prompt must arrive at the stub over plain http:// and draw the
	// stub's text answer. TestClaudeTurnRequests records the full set of a turn
	// that calls a tool.
	h.Send("one", "hello probe")
	driver.WaitFor(t, 60*time.Second, "a POST /v1/messages request at the stub", func() (bool, error) {
		return h.requestCount("/v1/messages") > 0, nil
	})
	h.WaitScreen("one", stubDefaultText, 60*time.Second)
	arrived := h.requestCount("/v1/messages") > 0
	t.Logf("PROBE plain_http_base_url = {\"url\":\"http://127.0.0.1:%d\",\"requests_arrive\":%t}", h.stubPort, arrived)
	if !arrived {
		t.Fatal("the prompt arrived at no POST /v1/messages on the stub")
	}
	t.Logf("PROBE turn_screen = %s", strings.TrimSpace(h.Screen("one")))
	t.Logf("PROBE turn_model_requests = %d", h.requestCount("/v1/messages"))
}

// TestClaudePeerMCP answers probe #757's questions about the peer MCP server:
// whether it starts under the session without an approval prompt, the names of
// the messaging socket and token variables in its environment, the session
// record's socket path, and whether the session registers as a peers agent.
// With tool search off, it also asserts that the first model request after the
// prompt offers every tool the peers MCP server lists.
func TestClaudePeerMCP(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{"probe-topic"},
		// Tool search defers MCP tool definitions; with it off the first
		// request lists the peer tools (see TestClaudeToolSearchDefault).
		env: map[string]string{"ENABLE_TOOL_SEARCH": "false"},
	})
	h.StartClaude("one")

	// The peers MCP server process starts under the session. It must not need
	// an approval prompt, and the screen at this point shows none.
	var pids []string
	driver.WaitFor(t, 30*time.Second, "the peers MCP server process", func() (bool, error) {
		pids = h.peersMCPProcesses()
		return len(pids) > 0, nil
	})
	screen := h.Screen("one")
	t.Logf("PROBE peer_mcp_screen = %s", strings.TrimSpace(screen))
	for _, prompt := range []string{"New MCP server found", "Do you want to enable", "Approval required"} {
		if strings.Contains(screen, prompt) {
			t.Errorf("the peer MCP server opened an approval prompt %q; screen:\n%s", prompt, screen)
		}
	}

	line := h.processLine(pids[0])
	parent := h.parentLine(pids[0])
	t.Logf("PROBE peer_mcp_process = %s", line)
	t.Logf("PROBE peer_mcp_parent = %s", parent)
	if !strings.Contains(parent, "claude") {
		t.Errorf("the peers MCP server (pid %s) does not run under the session; process %q, parent %q", pids[0], line, parent)
	}
	t.Logf("PROBE peer_mcp_env_names = %s", mustJSON(h.processEnvNames(pids[0])))
	t.Logf("PROBE peer_mcp_env_messaging = %s", mustJSON(namesWithPrefix(h.processEnvNames(pids[0]), "CLAUDE_CODE_MESSAGING_")))

	// The session registry record carries the inbox socket path the Broker's
	// adapter writes messages to.
	var records []claudeSessionRecord
	driver.WaitFor(t, 30*time.Second, "the session registry record", func() (bool, error) {
		records = h.sessionRecords()
		return len(records) > 0, nil
	})
	record := records[0]
	t.Logf("PROBE session_record = %s", mustJSON(map[string]any{
		"pid":                   record.PID,
		"session_id":            record.SessionID,
		"name":                  record.Name,
		"status":                record.Status,
		"messaging_socket_path": record.MessagingSocketPath,
	}))

	// The Broker lists the session as an agent. A second, fake Claude Code
	// sender on the same Broker carries the list_agents call and joins the
	// project topic the session's adapter joined at registration.
	list, s := h.startAgentLister("probe-topic")
	t.Logf("PROBE first_agent_list = %s", mustJSON(list()))
	var agent any
	driver.WaitFor(t, 60*time.Second, "the session to register with the Broker", func() (bool, error) {
		for _, candidate := range list().Agents {
			if strings.HasPrefix(candidate.Address, record.Name+"@") || strings.HasPrefix(candidate.Address, record.Name+" [") {
				agent = candidate
				return true, nil
			}
		}
		return false, nil
	})
	t.Logf("PROBE registered_agent = %s", mustJSON(agent))

	// Tool search is off, so the peer tools are defined up front. The expected
	// names come from the MCP server's own tools/list, so a tool added or
	// renamed in internal/mcpserver changes this list with the server.
	wantPeerTools := h.peerToolNames(s)
	if len(wantPeerTools) == 0 {
		t.Fatal("the peers MCP server lists no tools")
	}
	t.Logf("PROBE peer_mcp_tools = %s", mustJSON(wantPeerTools))
	before := len(h.stubRequests())
	h.Send("one", "hello peer tools")
	first := h.waitModelRequestAfter(before, 90*time.Second)
	t.Logf("PROBE first_request = %s", mustJSON(summarizeAnthropicRequest(first)))
	if peerTools := namesWithPrefix(requestToolNames(requestBody(first)), "mcp__peer__"); !slices.Equal(peerTools, wantPeerTools) {
		t.Fatalf("the first request offers peer tools %v, want the server's %v", peerTools, wantPeerTools)
	}
	t.Logf("PROBE first_request_screen = %s", strings.TrimSpace(h.Screen("one")))
}

// TestClaudeToolSearchDefault records what the first model request offers when
// the peer MCP server is on and ENABLE_TOOL_SEARCH is unset: each tool's name
// and its defer_loading field. The findings' tool lists come from this PROBE.
func TestClaudeToolSearchDefault(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{"probe-topic"},
	})
	h.StartClaude("one")

	// Wait for the peers MCP server and the session's registration before the
	// prompt, so the first request cannot race MCP startup.
	var pids []string
	driver.WaitFor(t, 30*time.Second, "the peers MCP server process", func() (bool, error) {
		pids = h.peersMCPProcesses()
		return len(pids) > 0, nil
	})
	var records []claudeSessionRecord
	driver.WaitFor(t, 30*time.Second, "the session registry record", func() (bool, error) {
		records = h.sessionRecords()
		return len(records) > 0, nil
	})
	_, s := h.startAgentLister("probe-topic")
	waitAgentVisible(t, s, records[0].Name)

	before := len(h.stubRequests())
	h.Send("one", "hello default tool search")
	first := h.waitModelRequestAfter(before, 90*time.Second)
	t.Logf("PROBE default_tool_search_request = %s", mustJSON(summarizeAnthropicRequest(first)))

	tools, _ := requestBody(first)["tools"].([]any)
	descriptions := make([]map[string]any, 0, len(tools))
	mentionsPeerTool := false
	for _, raw := range tools {
		tool, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if name, _ := tool["name"].(string); strings.HasPrefix(name, "mcp__peer__") {
			mentionsPeerTool = true
		}
		description := map[string]any{"name": tool["name"]}
		if deferred, ok := tool["defer_loading"]; ok {
			description["defer_loading"] = deferred
		}
		descriptions = append(descriptions, description)
	}
	sort.Slice(descriptions, func(i, j int) bool {
		return descriptions[i]["name"].(string) < descriptions[j]["name"].(string)
	})
	t.Logf("PROBE default_tool_search_mentions_peer_tool = %t", mentionsPeerTool)
	t.Logf("PROBE default_tool_search_tools = %s", mustJSON(descriptions))
	t.Logf("PROBE default_tool_search_screen = %s", strings.TrimSpace(h.Screen("one")))
	if mentionsPeerTool {
		t.Fatalf("the first request with default tool search names a peer tool; the README records that it does not")
	}
}

// turnProbeControl scripts one Bash call whose result ends the turn, so a full
// turn's request set can be recorded.
const turnProbeControl = `{
  "default_text": "STUB-TURN-REPLY",
  "after_tool_text": "STUB-AFTER-TOOL",
  "rules": [
    {"when": "CALL_BASH", "tool": {"match_name": "Bash", "arguments": {"command": "echo probe-tool-ok"}}}
  ]
}`

// TestClaudeTurnRequests answers the completion of probe #757's Q2: the full
// request set from start through the end of one successful turn, including any
// title, count or background request. Each request is reported as method, path,
// query, status, model, stream, system size and tool names.
func TestClaudeTurnRequests(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{})
	h.StartClaude("one")
	h.SetControl(turnProbeControl)
	before := len(h.stubRequests())
	h.Send("one", "CALL_BASH please")

	toolResult := h.waitModelRequestWithToolResultAfter(before, 120*time.Second)
	containsOutput := strings.Contains(mustJSON(toolResult), "probe-tool-ok")
	t.Logf("PROBE turn_tool_result_contains_output = %t", containsOutput)
	if !containsOutput {
		t.Fatalf("the request after the tool call does not carry the command's output; body:\n%s", mustJSON(toolResult))
	}
	// The turn has ended only when the TUI shows the stub's after-tool answer.
	h.WaitScreen("one", "STUB-AFTER-TOOL", 60*time.Second)
	settled := len(h.stubRequests())
	// A quiet window after the end: a title, count or background request would
	// appear here.
	time.Sleep(8 * time.Second)

	requests := h.stubRequests()
	t.Logf("PROBE turn_request_count = %d", len(requests)-before)
	models := 0
	for i := before; i < len(requests); i++ {
		t.Logf("PROBE turn_request[%d] = %s", i-before, mustJSON(summarizeLogEntry(requests[i])))
		if isModelRequest(requests[i]) {
			models++
		}
	}
	t.Logf("PROBE turn_screen = %s", strings.TrimSpace(h.Screen("one")))
	if models < 2 {
		t.Fatalf("one successful turn sent %d model requests, want at least the prompt's and the tool result's", models)
	}
	if late := len(requests) - settled; late != 0 {
		t.Fatalf("%d requests arrived in the 8 s after the turn ended; want none", late)
	}
}

// deliveryProbeControl scripts one Bash call that sleeps long enough to send a
// peer message while the tool runs, and ends the turn at the tool result.
const deliveryProbeControl = `{
  "default_text": "STUB-DELIVERY-REPLY",
  "after_tool_text": "STUB-AFTER-TOOL",
  "rules": [
    {"when": "CALL_SLOW", "tool": {"match_name": "Bash", "arguments": {"command": "sleep 8"}}}
  ]
}`

// TestClaudeDelivery answers probe #757's Q7: a peer message sent while the
// session is idle, and one sent while a tool call is held. It asserts the idle
// message is the first new request's user message with the cross-session
// envelope, and that the held-call message is a system message after the tool
// result in the same request, sent after the tool call started and before the
// tool-result request arrived.
func TestClaudeDelivery(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{"probe-topic"},
		env:     map[string]string{"ENABLE_TOOL_SEARCH": "false"},
	})
	h.StartClaude("one")

	var records []claudeSessionRecord
	driver.WaitFor(t, 30*time.Second, "the session registry record", func() (bool, error) {
		records = h.sessionRecords()
		return len(records) > 0, nil
	})
	record := records[0]

	s := h.startPeerSender("probe-topic")
	agent := waitAgentVisible(t, s, record.Name)
	t.Logf("PROBE delivery_agent = %s", mustJSON(agent))

	// Idle delivery: the FIRST /v1/messages after the send carries the message
	// in its last user message, with the cross-session envelope.
	idleBefore := len(h.stubRequests())
	if text, isError, _ := s.send(agent.UniqueAddress, "PEER-IDLE-MARKER"); isError {
		t.Fatalf("the send to the idle session failed: %s", text)
	}
	idleEntry := h.waitModelRequestAfter(idleBefore, 90*time.Second)
	idleBody := requestBody(idleEntry)
	idle := lastUserMessage(idleBody)
	if idle == nil {
		t.Fatalf("the first /v1/messages after the send has no user message; body:\n%s", mustJSON(idleBody))
	}
	if !strings.Contains(mustJSON(idle), "PEER-IDLE-MARKER") {
		t.Fatalf("the first /v1/messages after the send does not carry PEER-IDLE-MARKER in its last user message; message:\n%s", mustJSON(idle))
	}
	if text := contentText(idle["content"]); !strings.Contains(text, "<cross-session-message from-name=") {
		t.Fatalf("the idle message carries no cross-session envelope; text:\n%s", text)
	}
	t.Logf("PROBE idle_delivery_request = %s", mustJSON(summarizeAnthropicRequest(idleEntry)))
	t.Logf("PROBE idle_delivery_content = %s", mustJSON(idle))
	t.Logf("PROBE idle_delivery_screen = %s", strings.TrimSpace(h.Screen("one")))
	h.WaitScreen("one", stubDefaultText, 60*time.Second)

	// Held tool call: the scripted Bash call sleeps 8 s. The send must start
	// after the tool call's request and finish before the tool-result request.
	h.SetControl(deliveryProbeControl)
	callBefore := len(h.stubRequests())
	h.Send("one", "CALL_SLOW please")
	callEntry := h.waitModelRequestAfterContaining(callBefore, "CALL_SLOW", 90*time.Second)
	callTS := logTime(t, callEntry)
	// Wait until the scripted sleep process runs in the container, so the send
	// happens while the tool executes, not before it starts.
	h.WaitScreen("one", "sleep 8", 60*time.Second)
	sleepPIDs, err := h.c.Exec(nil, "pgrep", "-x", "sleep")
	if err != nil {
		t.Fatalf("pgrep -x sleep: %v", err)
	}
	t.Logf("PROBE midturn_sleep_pids = %s", strings.TrimSpace(sleepPIDs))
	if strings.TrimSpace(sleepPIDs) == "" {
		t.Fatal("the scripted sleep is not running before the send")
	}

	sendStart := time.Now()
	text, isError, elapsed := s.send(agent.UniqueAddress, "PEER-MIDTURN-MARKER")
	sendEnd := time.Now()
	if isError {
		t.Fatalf("the send during the held tool call failed: %s", text)
	}
	midturnScreen := h.Screen("one")
	screenTS := time.Now()

	toolEntry := h.waitModelRequestWithToolResultAfter(callBefore, 120*time.Second)
	toolTS := logTime(t, toolEntry)
	if !callTS.Before(sendStart) {
		t.Fatalf("the send started at %s, not after the CALL_SLOW request's ts %s", sendStart.Format(time.RFC3339Nano), callTS.Format(time.RFC3339Nano))
	}
	if !sendEnd.Before(toolTS) {
		t.Fatalf("the send finished at %s, not before the tool-result request's ts %s", sendEnd.Format(time.RFC3339Nano), toolTS.Format(time.RFC3339Nano))
	}
	if !screenTS.Before(toolTS) {
		t.Fatalf("the mid-turn screen at %s was not captured before the tool-result request at %s", screenTS.Format(time.RFC3339Nano), toolTS.Format(time.RFC3339Nano))
	}
	if !strings.Contains(midturnScreen, "PEER-MIDTURN-MARKER") {
		t.Fatalf("the screen captured after the send does not show PEER-MIDTURN-MARKER:\n%s", midturnScreen)
	}

	markerIndex, toolResultIndex := messagePositions(requestBody(toolEntry), "PEER-MIDTURN-MARKER")
	if toolResultIndex < 0 {
		t.Fatalf("the tool-result request carries no tool_result message; body:\n%s", mustJSON(requestBody(toolEntry)))
	}
	if markerIndex < 0 {
		t.Fatalf("the tool-result request carries no role system message with PEER-MIDTURN-MARKER; body:\n%s", mustJSON(requestBody(toolEntry)))
	}
	if markerIndex < toolResultIndex {
		t.Fatalf("the marker message at index %d is not after the tool_result message at index %d", markerIndex, toolResultIndex)
	}

	t.Logf("PROBE midturn_call_request_ts = %s", callTS.Format(time.RFC3339Nano))
	t.Logf("PROBE midturn_send_start = %s", sendStart.UTC().Format(time.RFC3339Nano))
	t.Logf("PROBE midturn_send_end = %s", sendEnd.UTC().Format(time.RFC3339Nano))
	t.Logf("PROBE midturn_send_elapsed_ms = %d", elapsed.Milliseconds())
	t.Logf("PROBE midturn_screen_captured = %s", screenTS.UTC().Format(time.RFC3339Nano))
	t.Logf("PROBE midturn_screen = %s", strings.TrimSpace(midturnScreen))
	t.Logf("PROBE midturn_tool_result_request = %s", mustJSON(summarizeAnthropicRequest(toolEntry)))
	t.Logf("PROBE midturn_delivery_content = %s", mustJSON(messageAt(requestBody(toolEntry), markerIndex)))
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

// messageAt returns the message at index in an Anthropic request body.
func messageAt(body map[string]any, index int) any {
	messages, _ := body["messages"].([]any)
	if index < 0 || index >= len(messages) {
		return nil
	}
	return messages[index]
}

// logTime parses a request log entry's RFC3339Nano timestamp.
func logTime(t *testing.T, entry map[string]any) time.Time {
	t.Helper()
	text, _ := entry["ts"].(string)
	ts, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatalf("the log entry has no RFC3339Nano ts: %v", entry["ts"])
	}
	return ts
}

// summarizeLogEntry reduces one logged request to the fields probe #757
// reports, whether it is a /v1/messages call or another logged request.
func summarizeLogEntry(entry map[string]any) map[string]any {
	if isModelRequest(entry) {
		return summarizeAnthropicRequest(entry)
	}
	return map[string]any{
		"ts":         entry["ts"],
		"kind":       entry["kind"],
		"method":     entry["method"],
		"path":       entry["path"],
		"query":      entry["query"],
		"status":     entry["status"],
		"body_bytes": entry["body_bytes"],
	}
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
