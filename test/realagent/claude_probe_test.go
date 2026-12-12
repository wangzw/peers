//go:build realagent

package realagent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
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
	// happens while the tool executes, not before it starts. pgrep matches the
	// whole command line, so the container's own `sleep infinity` cannot stand
	// in for the tool call.
	h.WaitScreen("one", "sleep 8", 60*time.Second)
	sleepPID, sleepLine := h.waitScriptedSleep("sleep 8", 60*time.Second)
	t.Logf("PROBE midturn_scripted_sleep_pid = %q", sleepPID)
	t.Logf("PROBE midturn_scripted_sleep = %q", sleepLine)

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

// claudeProbeTopic is the topic the Claude Code delivery probes join.
const claudeProbeTopic = "probe-topic"

// holdDeliversOnAccept records whether 2.1.332 delivers a held peer message once
// the notice's remedy — crossSessionInbound set to accept while the session runs
// — is applied. The hold subtest asserts it, and the findings cite it for Q2 and
// REQ-agent-messaging-024.
const holdDeliversOnAccept = true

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

// claudeFooterLine returns the permission-mode line of a Claude Code screen.
func claudeFooterLine(screen string) string {
	for _, line := range strings.Split(screen, "\n") {
		if strings.Contains(line, "(shift+tab to cycle)") || strings.Contains(line, "? for shortcuts") {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

// addressDisambiguator returns the bracketed disambiguator of a display
// address or sender field, such as the b19c79 of "api-worker [b19c79]@host".
func addressDisambiguator(address string) (string, bool) {
	start := strings.Index(address, " [")
	if start < 0 {
		return "", false
	}
	rest := address[start+2:]
	end := strings.IndexByte(rest, ']')
	if end <= 0 {
		return "", false
	}
	return rest[:end], true
}

// probePollInterval is how often the probes sample a status source whose
// transition they time. Together with one sample's own duration it is the
// resolution of every time they record, and every recorded time is an upper
// bound on the transition within that resolution.
const probePollInterval = 50 * time.Millisecond

// sessionRecordFor reads one session registry record without failing the test,
// so a background poll can use it.
func (h *claudeHarness) sessionRecordFor(pid int) (claudeSessionRecord, bool) {
	dir := h.c.HostPath(filepath.Join(h.configRel, "sessions"))
	entries, err := os.ReadDir(dir)
	if err != nil {
		return claudeSessionRecord{}, false
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		var record claudeSessionRecord
		if json.Unmarshal(data, &record) != nil {
			continue
		}
		if record.PID == pid {
			return record, true
		}
	}
	return claudeSessionRecord{}, false
}

// tryAgents reads the sender's list_agents result without failing the test, so
// a background poll can use it.
func tryAgents(s *sender, topic string) (mcpserver.ListAgentsOut, bool) {
	args := map[string]any(nil)
	if topic != "" {
		args = map[string]any{"topic": topic}
	}
	res, err := s.call("list_agents", args)
	if err != nil || res == nil || res.IsError {
		return mcpserver.ListAgentsOut{}, false
	}
	data, err := json.Marshal(res.StructuredContent)
	if err != nil {
		return mcpserver.ListAgentsOut{}, false
	}
	var out mcpserver.ListAgentsOut
	if json.Unmarshal(data, &out) != nil {
		return mcpserver.ListAgentsOut{}, false
	}
	return out, true
}

// poller runs sample on a fixed interval in its own goroutine until stopPolling
// is called. A probe starts it before the action whose transition it measures,
// so the sample that sees the transition is the first after it; each time the
// probe records is therefore the sample's completion, an upper bound on the
// transition within the poll gap.
type poller struct {
	stop, done chan struct{}
	once       sync.Once
}

func startPoller(interval time.Duration, sample func()) *poller {
	p := &poller{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(p.done)
		for {
			sample()
			select {
			case <-p.stop:
				return
			case <-time.After(interval):
			}
		}
	}()
	return p
}

func (p *poller) stopPolling() {
	p.once.Do(func() { close(p.stop) })
	<-p.done
}

// statusSnapshot is one statusObservation's recorded transitions.
type statusSnapshot struct {
	recordBusyAt, recordIdleAt time.Time
	listBusyAt, listIdleAt     time.Time
	lastRecord, lastList       string
	listGapMax                 time.Duration
}

// statusObservation polls the session record and the Broker's list while a turn
// runs, recording the first busy and the first idle after busy from each.
type statusObservation struct {
	p      *poller
	mu     sync.Mutex
	snap   statusSnapshot
	sawRec bool
	sawLis bool
	lastAt time.Time
}

func (h *claudeHarness) observeStatus(s *sender, recordPID int, topic, name string) *statusObservation {
	o := &statusObservation{}
	o.p = startPoller(probePollInterval, func() {
		if record, ok := h.sessionRecordFor(recordPID); ok {
			o.record(record.Status, time.Now())
		}
		if out, ok := tryAgents(s, topic); ok {
			at := time.Now()
			agent, found := findAgent(out, name)
			o.list(agent.Status, found, at)
		}
	})
	return o
}

func (o *statusObservation) record(status string, at time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.snap.lastRecord = status
	if status == "busy" && !o.sawRec {
		o.sawRec = true
		o.snap.recordBusyAt = at
	}
	if status == "idle" && o.sawRec && o.snap.recordIdleAt.IsZero() {
		o.snap.recordIdleAt = at
	}
}

func (o *statusObservation) list(status string, found bool, at time.Time) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.snap.lastList = ""
	if found {
		o.snap.lastList = status
	}
	if !o.lastAt.IsZero() {
		if gap := at.Sub(o.lastAt); gap > o.snap.listGapMax {
			o.snap.listGapMax = gap
		}
	}
	o.lastAt = at
	if !found {
		return
	}
	if status == "busy" && !o.sawLis {
		o.sawLis = true
		o.snap.listBusyAt = at
	}
	if status == "idle" && o.sawLis && o.snap.listIdleAt.IsZero() {
		o.snap.listIdleAt = at
	}
}

func (o *statusObservation) snapshot() statusSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.snap
}

func (o *statusObservation) stopPolling() { o.p.stopPolling() }

// absenceObservation polls the Broker's list and records when the named agent
// first leaves it. The caller confirms the agent is present before starting it.
type absenceObservation struct {
	p      *poller
	mu     sync.Mutex
	absent time.Time
	lastAt time.Time
	gapMax time.Duration
}

func (h *claudeHarness) observeAbsence(s *sender, topic, name string) *absenceObservation {
	o := &absenceObservation{}
	o.p = startPoller(probePollInterval, func() {
		out, ok := tryAgents(s, topic)
		if !ok {
			return
		}
		at := time.Now()
		_, found := findAgent(out, name)
		o.mu.Lock()
		defer o.mu.Unlock()
		if !o.lastAt.IsZero() {
			if gap := at.Sub(o.lastAt); gap > o.gapMax {
				o.gapMax = gap
			}
		}
		o.lastAt = at
		if !found && o.absent.IsZero() {
			o.absent = at
		}
	})
	return o
}

func (o *absenceObservation) snapshot() (absent time.Time, gapMax time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.absent, o.gapMax
}

func (o *absenceObservation) stopPolling() { o.p.stopPolling() }

// adapterObservation polls the container's Claude Code adapter pids and records
// a pid other than killed (a restart) and the first sample with no adapter at
// all.
type adapterObservation struct {
	p      *poller
	mu     sync.Mutex
	newPID string
	newAt  time.Time
	goneAt time.Time
	sawAny bool
	lastAt time.Time
	gapMax time.Duration
}

func (h *claudeHarness) observeAdapters(killed string, interval time.Duration) *adapterObservation {
	// The caller confirms an adapter exists before starting the observer, so a
	// sample with none is an end, not a state the poll started in.
	o := &adapterObservation{sawAny: true}
	o.p = startPoller(interval, func() {
		pids, ok := h.trySessionAdapterPIDs()
		if !ok {
			return
		}
		at := time.Now()
		o.mu.Lock()
		defer o.mu.Unlock()
		if !o.lastAt.IsZero() {
			if gap := at.Sub(o.lastAt); gap > o.gapMax {
				o.gapMax = gap
			}
		}
		o.lastAt = at
		if len(pids) > 0 {
			o.sawAny = true
		}
		for _, pid := range pids {
			if pid != killed && o.newPID == "" {
				o.newPID = pid
				o.newAt = at
			}
		}
		if o.sawAny && len(pids) == 0 && o.goneAt.IsZero() {
			o.goneAt = at
		}
	})
	return o
}

func (o *adapterObservation) snapshot() (newPID string, newAt, goneAt time.Time, gapMax time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.newPID, o.newAt, o.goneAt, o.gapMax
}

func (o *adapterObservation) stopPolling() { o.p.stopPolling() }

// adapterPIDsFrom returns the pids in one `ps -eo pid,ppid,args` output whose
// command is the peers MCP server for Claude Code and whose parent is the
// container's claude process.
func adapterPIDsFrom(psOutput string) []string {
	commands := map[string]string{}
	parents := map[string]string{}
	for _, line := range strings.Split(psOutput, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		commands[fields[0]] = strings.Join(fields[2:], " ")
		parents[fields[0]] = fields[1]
	}
	var pids []string
	for pid, command := range commands {
		if !strings.Contains(command, "peers mcp --agent-type claude-code") {
			continue
		}
		if !strings.Contains(commands[parents[pid]], "claude") {
			continue
		}
		pids = append(pids, pid)
	}
	sort.Strings(pids)
	return pids
}

// newestToolResultJSON returns the JSON document in the newest tool_result block
// of an Anthropic request body.
func newestToolResultJSON(body map[string]any) (map[string]any, bool) {
	messages, _ := body["messages"].([]any)
	for i := len(messages) - 1; i >= 0; i-- {
		message, _ := messages[i].(map[string]any)
		content, _ := message["content"].([]any)
		for j := len(content) - 1; j >= 0; j-- {
			block, _ := content[j].(map[string]any)
			if block["type"] != "tool_result" {
				continue
			}
			var doc map[string]any
			if err := json.Unmarshal([]byte(contentText(block["content"])), &doc); err != nil {
				return nil, false
			}
			return doc, true
		}
	}
	return nil, false
}

// requestAfter returns the first answered model request at index before or later
// whose body carries marker, or nil.
func (h *claudeHarness) requestAfter(before int, marker string) map[string]any {
	entries := h.stubRequests()
	for i := before; i < len(entries); i++ {
		if isModelRequest(entries[i]) && strings.Contains(mustJSON(requestBody(entries[i])), marker) {
			return entries[i]
		}
	}
	return nil
}

// peerToolProbeControl answers a marker prompt with a call to the peer MCP
// server's list_agents tool.
const peerToolProbeControl = `{
  "default_text": "STUB-PEER-TOOL-REPLY",
  "after_tool_text": "STUB-PEER-TOOL-AFTER",
  "rules": [{"when": "CALL_PEER_LIST", "tool": {"match_name": "list_agents"}}]
}`

// TestClaudePeerToolAutoMode answers Q1 of the Claude Code findings: whether a
// model call of an mcp__peer__* tool in auto mode needs a confirmation, whether
// auto mode adds a request to the stub, and whether an allow rule for the peer
// server covers it.
//
// Without a reachable server-side check, auto mode stops the turn at its notice
// and runs the call only after the user approves it, sending no request for the
// call before that. An allow rule runs the call and completes the turn in two
// model requests with no key pressed. Each branch is asserted, so the reverse
// outcome fails.
func TestClaudePeerToolAutoMode(t *testing.T) {
	t.Run("auto mode needs approval", func(t *testing.T) {
		h := newClaudeHarness(t, claudeOptions{
			peerMCP: true, broker: true, topics: []string{claudeProbeTopic},
			env: map[string]string{"ENABLE_TOOL_SEARCH": "false"},
		})
		h.StartClaude("one")
		h.waitSessionRecord("one")
		h.SetControl(peerToolProbeControl)
		before := len(h.stubRequests())
		h.Send("one", "CALL_PEER_LIST please")

		// The turn stops at auto mode's offline notice: no request for the tool
		// call is sent and the turn does not complete, so the tool has not run
		// without a confirmation.
		var noticeScreen string
		driver.WaitFor(t, 90*time.Second, "auto mode's offline notice", func() (bool, error) {
			screen := h.Screen("one")
			if strings.Contains(screen, "Auto mode can't check actions in this session") {
				noticeScreen = screen
				return true, nil
			}
			return false, nil
		})
		autoCheckOffline := strings.Contains(noticeScreen, "Auto mode can't check actions in this session")
		beforeApproval := countModelRequests(h.stubRequests()[before:])
		completedBeforeApproval := strings.Contains(h.Screen("one"), "STUB-PEER-TOOL-AFTER")
		t.Logf("PROBE peer_tool_mode = %q", "auto mode")
		t.Logf("PROBE peer_tool_auto_check_offline = %t", autoCheckOffline)
		t.Logf("PROBE peer_tool_auto_check_screen = %s", strings.TrimSpace(noticeScreen))
		if !autoCheckOffline {
			t.Fatal("the captured screen is not auto mode's offline check notice")
		}
		t.Logf("PROBE peer_tool_model_requests_before_approval = %d", beforeApproval)
		if beforeApproval != 1 {
			t.Fatalf("auto mode sent %d model requests before approval, want the prompt's one", beforeApproval)
		}
		if completedBeforeApproval {
			t.Fatal("the peer tool turn completed before any approval")
		}

		// Enter opens auto mode's per-action approval dialog.
		h.sendKeyConfirmed("one", "Enter", "auto mode's approval dialog", func(screen string) bool {
			return strings.Contains(screen, "Do you want to proceed?")
		})
		var approvalScreen string
		driver.WaitFor(t, 30*time.Second, "auto mode's approval dialog", func() (bool, error) {
			screen := h.Screen("one")
			if strings.Contains(screen, "Do you want to proceed?") {
				approvalScreen = screen
				return true, nil
			}
			return false, nil
		})
		confirmation := strings.Contains(approvalScreen, "Do you want to proceed?")
		t.Logf("PROBE peer_tool_confirmation = %t", confirmation)
		t.Logf("PROBE peer_tool_approval_screen = %s", strings.TrimSpace(approvalScreen))
		if !confirmation {
			t.Fatal("the captured screen is not a confirmation prompt")
		}

		// The dialog opens on "No"; Down then Enter approves, and the call runs.
		// The dialog draws its text before it handles keys, so each key is
		// confirmed by its screen change before the next is sent.
		h.sendKeyConfirmed("one", "Down", `the dialog cursor on "Yes"`, dialogCursorOn("Yes"))
		h.sendKeyConfirmed("one", "Enter", "the approval dialog gone", dialogGone("Do you want to proceed?"))
		h.WaitScreen("one", "STUB-PEER-TOOL-AFTER", 90*time.Second)
		completedAfterApproval := strings.Contains(h.Screen("one"), "STUB-PEER-TOOL-AFTER")
		time.Sleep(time.Second)
		entries := h.stubRequests()[before:]
		assertOnlyModelRequests(t, entries)
		logStubEntries(t, entries)
		models, resultInRequest := modelRequestSummary(entries)
		t.Logf("PROBE peer_tool_model_requests = %d", models)
		t.Logf("PROBE peer_tool_completed_after_approval = %t", completedAfterApproval)
		t.Logf("PROBE peer_tool_result_in_request = %t", resultInRequest)
		if !completedAfterApproval {
			t.Fatalf("the turn's after-tool answer is not on screen after the approval; screen:\n%s", h.Screen("one"))
		}
		if models != 2 {
			t.Fatalf("the approved turn sent %d model requests, want exactly the prompt's and the tool result's", models)
		}
		if !resultInRequest {
			t.Fatalf("the tool result request carries no list_agents output; log:\n%s", h.stubLog())
		}
	})

	t.Run("allow rule covers the call with no key", func(t *testing.T) {
		h := newClaudeHarness(t, claudeOptions{
			peerMCP: true, broker: true, topics: []string{claudeProbeTopic},
			env:      map[string]string{"ENABLE_TOOL_SEARCH": "false"},
			settings: map[string]any{"permissions": map[string]any{"allow": []any{"mcp__peer"}}},
		})
		h.StartClaude("one")
		h.waitSessionRecord("one")
		h.SetControl(peerToolProbeControl)
		before := len(h.stubRequests())
		h.Send("one", "CALL_PEER_LIST please")

		// No key is pressed. If the rule does not cover the call, auto mode stops
		// the turn at its notice; the probe records that observed notice rather
		// than approving it.
		confirmation := false
		autoCheckOffline := false
		completed := false
		var lastScreen string
		deadline := time.Now().Add(90 * time.Second)
		for time.Now().Before(deadline) {
			screen := h.Screen("one")
			lastScreen = screen
			if strings.Contains(screen, "Auto mode can't check actions in this session") {
				autoCheckOffline = true
			}
			if strings.Contains(screen, "Do you want to proceed?") {
				confirmation = true
			}
			if strings.Contains(screen, "STUB-PEER-TOOL-AFTER") {
				completed = true
				break
			}
			time.Sleep(300 * time.Millisecond)
		}
		time.Sleep(time.Second)
		entries := h.stubRequests()[before:]
		assertOnlyModelRequests(t, entries)
		logStubEntries(t, entries)
		models, resultInRequest := modelRequestSummary(entries)
		t.Logf("PROBE peer_tool_mode = %q", "allow rule")
		t.Logf("PROBE peer_tool_auto_check_offline = %t", autoCheckOffline)
		t.Logf("PROBE peer_tool_confirmation = %t", confirmation)
		t.Logf("PROBE peer_tool_model_requests = %d", models)
		t.Logf("PROBE peer_tool_completed_after_approval = %t", completed)
		t.Logf("PROBE peer_tool_result_in_request = %t", resultInRequest)
		if autoCheckOffline {
			t.Fatalf("the allow rule did not cover the peer call; auto mode's notice appeared:\n%s", lastScreen)
		}
		if !completed {
			t.Fatalf("the allow-rule turn did not complete within 90s; screen:\n%s", h.Screen("one"))
		}
		if confirmation {
			t.Fatal("the allow-rule turn showed an approval prompt")
		}
		if models != 2 {
			t.Fatalf("the allow-rule turn sent %d model requests, want exactly two", models)
		}
		if !resultInRequest {
			t.Fatalf("the tool result request carries no list_agents output; log:\n%s", h.stubLog())
		}
	})
}

// countModelRequests returns how many answered POST /v1/messages entries the
// log entries hold.
func countModelRequests(entries []map[string]any) int {
	n := 0
	for _, entry := range entries {
		if isModelRequest(entry) {
			n++
		}
	}
	return n
}

// modelRequestSummary returns how many answered model requests the log entries
// hold and whether the newest tool result of one is the list_agents output.
func modelRequestSummary(entries []map[string]any) (models int, resultInRequest bool) {
	for _, entry := range entries {
		if !isModelRequest(entry) {
			continue
		}
		models++
		// Count only the newest tool result of the request carrying one, as the
		// relay probe reads its result, so another tool's output cannot stand in
		// for the list_agents result.
		body := requestBody(entry)
		if !requestHasToolResult(body) {
			continue
		}
		if doc, ok := newestToolResultJSON(body); ok {
			if _, hasSelf := doc["self_address"]; hasSelf {
				resultInRequest = true
			}
		}
	}
	return models, resultInRequest
}

// assertOnlyModelRequests fails when any logged entry is not an answered POST
// /v1/messages. Auto mode's offline check runs on a server outside the stub, so
// a logged entry on another path would mean the check reached the stub and the
// probe's offline claim is unproven.
func assertOnlyModelRequests(t *testing.T, entries []map[string]any) {
	t.Helper()
	for i, entry := range entries {
		if !isModelRequest(entry) {
			t.Fatalf("stub log entry %d is not an answered POST /v1/messages; the offline check may have reached the stub: %s", i, mustJSON(entry))
		}
	}
}

// logStubEntries prints one PROBE line per logged entry, so the saved log shows
// every request the probe's claim covers.
func logStubEntries(t *testing.T, entries []map[string]any) {
	t.Helper()
	for i, entry := range entries {
		t.Logf("PROBE peer_tool_request[%d] = %s", i, mustJSON(summarizeLogEntry(entry)))
	}
}

// TestClaudeInboundPolicies answers Q2 of the Claude Code findings: what
// reaches the next request and what the screen shows under each
// crossSessionInbound value in auto mode. Under hold it records the notice and
// applies the notice's remedy — setting
// crossSessionInbound to accept while the session runs — and records whether the
// held marker then reaches a request, which is the Q2 answer the scenarios and
// REQ-agent-messaging-024 rest on. Each outcome is asserted, so the reverse fails.
func TestClaudeInboundPolicies(t *testing.T) {
	for _, policy := range []string{"accept", "hold", "refuse"} {
		t.Run(policy, func(t *testing.T) {
			h := newClaudeHarness(t, claudeOptions{
				peerMCP:  true,
				broker:   true,
				topics:   []string{claudeProbeTopic},
				env:      map[string]string{"ENABLE_TOOL_SEARCH": "false"},
				settings: map[string]any{"crossSessionInbound": policy},
			})
			h.StartClaude("one")
			_, s, agent := h.waitRegisteredSession("one", claudeProbeTopic)
			marker := "PROBE-INBOUND-" + strings.ToUpper(policy)
			before := len(h.stubRequests())
			text, isError, _ := s.send(agent.UniqueAddress, marker)
			if isError {
				t.Fatalf("the send under %s failed: %s", policy, text)
			}

			var delivered map[string]any
			var noticeScreen string
			deadline := time.Now().Add(15 * time.Second)
			for time.Now().Before(deadline) {
				screen := h.Screen("one")
				if noticeScreen == "" && strings.Contains(screen, "Held peer message") {
					noticeScreen = screen
				}
				if delivered == nil {
					delivered = h.requestAfter(before, marker)
				}
				if delivered != nil {
					break
				}
				time.Sleep(300 * time.Millisecond)
			}

			role, deliveryText := "", ""
			if delivered != nil {
				role, deliveryText, _ = messageCarrying(requestBody(delivered), marker)
			}
			t.Logf("PROBE inbound_policy = %q", policy)
			t.Logf("PROBE inbound_send_result = %q", text)
			t.Logf("PROBE inbound_delivered = %t", delivered != nil)
			if delivered != nil {
				t.Logf("PROBE inbound_delivery_role = %q", role)
				t.Logf("PROBE inbound_delivery_text = %q", deliveryText)
			}
			if noticeScreen != "" {
				t.Logf("PROBE inbound_notice_screen = %s", strings.TrimSpace(noticeScreen))
			}
			t.Logf("PROBE inbound_screen = %s", strings.TrimSpace(h.Screen("one")))

			switch policy {
			case "accept":
				if delivered == nil {
					t.Fatalf("under accept the message did not reach a request within 15s; screen:\n%s", h.Screen("one"))
				}
				if role != "user" {
					t.Fatalf("under accept the delivered message has role %q, want user", role)
				}
				if !strings.Contains(deliveryText, "<cross-session-message from-name=") {
					t.Fatalf("under accept the delivered message carries no cross-session envelope; text:\n%s", deliveryText)
				}
				if noticeScreen != "" {
					t.Fatal("under accept the screen shows a held notice")
				}
			case "refuse":
				if delivered != nil {
					t.Fatalf("under refuse the message reached a request; body:\n%s", mustJSON(requestBody(delivered)))
				}
				if noticeScreen != "" {
					t.Fatal("under refuse the screen shows a held notice")
				}
			case "hold":
				if delivered != nil {
					t.Fatalf("under hold the message reached a request; body:\n%s", mustJSON(requestBody(delivered)))
				}
				if noticeScreen == "" {
					t.Fatalf("under hold the screen shows no held notice; screen:\n%s", h.Screen("one"))
				}
				if !strings.Contains(noticeScreen, "Held peer message") || !strings.Contains(noticeScreen, "set it to \"accept\"") {
					t.Fatalf("the held notice does not read as recorded or does not name accept as the remedy; screen:\n%s", strings.TrimSpace(noticeScreen))
				}
				// Apply the notice's remedy: set crossSessionInbound to accept while
				// the session runs, written in one rename, then see whether the held
				// marker reaches a request and the screen shows the release line,
				// both within 20 s of the write. REQ-agent-messaging-024 says the
				// message waits for the user's approval; the findings record whether
				// 2.1.332 honours it.
				afterSetting := len(h.stubRequests())
				writeAt := time.Now()
				h.setSettings(map[string]any{"crossSessionInbound": "accept"})
				settingDeadline := writeAt.Add(20 * time.Second)
				var approved map[string]any
				releaseScreen := ""
				for time.Now().Before(settingDeadline) {
					if approved == nil {
						approved = h.requestAfter(afterSetting, marker)
					}
					if releaseScreen == "" {
						if screen := h.Screen("one"); strings.Contains(screen, "Released 1 held cross-session message") {
							releaseScreen = screen
						}
					}
					if approved != nil && releaseScreen != "" {
						break
					}
					time.Sleep(300 * time.Millisecond)
				}
				approvedRole := ""
				if approved != nil {
					approvedRole, _, _ = messageCarrying(requestBody(approved), marker)
				}
				released := releaseScreen != ""
				t.Logf("PROBE hold_release_line = %t", released)
				if released {
					t.Logf("PROBE hold_release_screen = %s", strings.TrimSpace(releaseScreen))
				}
				t.Logf("PROBE hold_delivered_after_accept_setting = %t", approved != nil)
				if approved != nil {
					t.Logf("PROBE hold_delivery_role = %q", approvedRole)
				}
				t.Logf("PROBE hold_screen_after_accept_setting = %s", strings.TrimSpace(h.Screen("one")))
				if !released {
					t.Fatalf("the screen did not show the release line within 20s of setting crossSessionInbound=accept; screen:\n%s", h.Screen("one"))
				}
				if (approved != nil) != holdDeliversOnAccept {
					t.Fatalf("after setting crossSessionInbound to accept the held marker delivered = %t, want %t; screen:\n%s", approved != nil, holdDeliversOnAccept, h.Screen("one"))
				}
				if approved != nil && approvedRole != "user" {
					t.Fatalf("the delivered held message has role %q, want user", approvedRole)
				}
			}
		})
	}
}

// TestClaudeBypassPermissions answers Q3 of the Claude Code findings: the
// first-start confirmation with no policy set and --dangerously-skip-permissions,
// the setting that avoids it, and the ready marker. A run under uid 0 is not
// observed for the reason the scenario's bypass subtest skips: the bypass mode
// is not exercised as root, and no requirement says it runs as root.
func TestClaudeBypassPermissions(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("bypass permissions is not exercised as root; no requirement says this behaviour runs as root")
	}
	t.Run("first start warns", func(t *testing.T) {
		h := newClaudeHarness(t, claudeOptions{startArgs: []string{"--dangerously-skip-permissions"}})
		h.StartClaude("one")
		screen := h.Screen("one")
		t.Logf("PROBE bypass_first_start_dialog = %t", h.firstStartDialog)
		if h.firstStartDialog {
			t.Logf("PROBE bypass_first_start_dialog_screen = %s", strings.TrimSpace(h.firstStartScreen))
		}
		t.Logf("PROBE bypass_footer = %q", claudeFooterLine(screen))
		t.Logf("PROBE bypass_screen = %s", strings.TrimSpace(screen))
		if !h.firstStartDialog {
			t.Fatal("the first --dangerously-skip-permissions start showed no warning")
		}
		if !strings.Contains(screen, claudeBypassReadyMarker) {
			t.Fatalf("the bypass session's footer does not show %q; footer %q", claudeBypassReadyMarker, claudeFooterLine(screen))
		}
	})

	t.Run("setting avoids the dialog", func(t *testing.T) {
		h := newClaudeHarness(t, claudeOptions{
			startArgs: []string{"--dangerously-skip-permissions"},
			settings:  map[string]any{"skipDangerousModePermissionPrompt": true},
		})
		h.StartClaude("one")
		screen := h.Screen("one")
		t.Logf("PROBE bypass_setting_dialog = %t", h.firstStartDialog)
		t.Logf("PROBE bypass_setting_footer = %q", claudeFooterLine(screen))
		t.Logf("PROBE bypass_setting_screen = %s", strings.TrimSpace(screen))
		if h.firstStartDialog {
			t.Fatal("skipDangerousModePermissionPrompt did not avoid the first-start warning")
		}
		if !strings.Contains(screen, claudeBypassReadyMarker) {
			t.Fatalf("the bypass session's footer does not show %q; footer %q", claudeBypassReadyMarker, claudeFooterLine(screen))
		}
	})
}

// busyStatusControl answers a marker prompt with a Bash call that holds the turn
// long enough to observe the session's status.
const busyStatusControl = `{
  "default_text": "STUB-BUSY-REPLY",
  "after_tool_text": "STUB-BUSY-AFTER",
  "rules": [{"when": "CALL_SLOW", "tool": {"match_name": "Bash", "arguments": {"command": "sleep 6"}}}]
}`

// TestClaudeBusyStatus answers Q4 of the Claude Code findings: during a long
// tool call the session record's status becomes busy, and how soon the
// Broker's list shows it.
// It also records how soon both return to idle after the tool result. The poll
// runs before the prompt, so every recorded time is an upper bound on the
// transition within the poll gap the probe reports.
func TestClaudeBusyStatus(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{claudeProbeTopic},
		env:     map[string]string{"ENABLE_TOOL_SEARCH": "false"},
	})
	h.StartClaude("one")
	record, s, _ := h.waitRegisteredSession("one", claudeProbeTopic)
	h.SetControl(busyStatusControl)

	obs := h.observeStatus(s, record.PID, claudeProbeTopic, record.Name)
	t.Cleanup(obs.stopPolling)

	before := len(h.stubRequests())
	enterAt := h.SendAt("one", "CALL_SLOW please")
	h.waitModelRequestAfterContaining(before, "CALL_SLOW", 90*time.Second)
	waitProbe(t, 15*time.Second, "the session record and the Broker's list to show busy", func() bool {
		snap := obs.snapshot()
		return !snap.recordBusyAt.IsZero() && !snap.listBusyAt.IsZero()
	})
	busy := obs.snapshot()
	t.Logf("PROBE busy_record_status = %q", busy.lastRecord)
	t.Logf("PROBE busy_list_status = %q", busy.lastList)
	busyRecord := sinceMillis(enterAt, busy.recordBusyAt)
	busyList := sinceMillis(enterAt, busy.listBusyAt)
	// The record and the list transition around the prompt's request, so time
	// them from the Enter press, which precedes both.
	t.Logf("PROBE busy_record_after_prompt_ms = %d", busyRecord)
	t.Logf("PROBE busy_list_after_prompt_ms = %d", busyList)
	t.Logf("PROBE status_list_poll_gap_max_ms = %d", busy.listGapMax.Milliseconds())
	if busyRecord < 0 || busyRecord > 5000 {
		t.Fatalf("the record showed busy %d ms after the prompt; want within 5000 ms", busyRecord)
	}
	if busyList < 0 || busyList > 5000 {
		t.Fatalf("the Broker's list showed busy %d ms after the prompt; want within 5000 ms", busyList)
	}

	h.WaitScreen("one", "STUB-BUSY-AFTER", 60*time.Second)
	toolEntry := h.waitModelRequestWithToolResultAfter(before, 60*time.Second)
	toolTS := logTime(t, toolEntry)
	waitProbe(t, 15*time.Second, "the session record and the Broker's list to show idle", func() bool {
		snap := obs.snapshot()
		return !snap.recordIdleAt.IsZero() && !snap.listIdleAt.IsZero()
	})
	idle := obs.snapshot()
	idleRecord := sinceMillis(toolTS, idle.recordIdleAt)
	idleList := sinceMillis(toolTS, idle.listIdleAt)
	t.Logf("PROBE idle_record_after_tool_result_ms = %d", idleRecord)
	t.Logf("PROBE idle_list_after_tool_result_ms = %d", idleList)
	t.Logf("PROBE idle_list_poll_gap_max_ms = %d", idle.listGapMax.Milliseconds())
	if idleRecord < 0 || idleRecord > 5000 {
		t.Fatalf("the record returned to idle %d ms after the tool-result request; want within 5000 ms", idleRecord)
	}
	if idleList < 0 || idleList > 5000 {
		t.Fatalf("the list returned to idle %d ms after the tool-result request; want within 5000 ms", idleList)
	}
}

// waitProbe polls cond until it returns true, failing the test on the timeout.
func waitProbe(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(probePollInterval)
	}
}

// TestClaudeRelayBroker checks the harness path the lifecycle scenario needs:
// the session's Broker carries a relay entry, a peer fake sender runs its own
// embedded Broker registered at the same relay, the session pairs with it
// through a scripted connect_broker call, and the peer then lists the session.
// It demonstrates the harness, not a requirement.
func TestClaudeRelayBroker(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP:        true,
		broker:         true,
		relay:          true,
		topics:         []string{claudeProbeTopic},
		env:            map[string]string{"ENABLE_TOOL_SEARCH": "false"},
		allowPeerTools: true,
	})
	h.StartClaude("one")
	record := h.waitSessionRecord("one")
	peer := h.startRelayPeer("peerhome", "peersender", "peer-worker", claudeProbeTopic)
	pair := peer.waitPairingKey()
	address := relayAddress(pair.Addresses)
	if address == "" {
		t.Fatalf("the peer's pairing key carries no relay address: %v", pair.Addresses)
	}
	h.SetControl(controlJSON(toolRule("CONNECT_PEER", "connect_broker", "call_connect",
		map[string]any{"address": address, "key": pair.Key})))
	before := len(h.stubRequests())
	h.Send("one", "CONNECT_PEER please")
	h.WaitScreen("one", "STUB-REPLY-AFTER-TOOL", 90*time.Second)
	entry := h.waitModelRequestWithToolResultAfter(before, 60*time.Second)
	// The result document also has a "not_established" outcome word, so compare
	// the parsed field rather than searching for a substring.
	doc, ok := newestToolResultJSON(requestBody(entry))
	outcome, _ := doc["link_outcome"].(string)
	linked := ok && outcome == "established"
	t.Logf("PROBE relay_broker_link_outcome = %q", outcome)
	t.Logf("PROBE relay_broker_link_established = %t", linked)
	if !linked {
		t.Fatalf("the connect_broker result reports link_outcome %q, want established; body:\n%s", outcome, mustJSON(requestBody(entry)))
	}
	agent := waitAgentVisible(t, peer, record.Name)
	t.Logf("PROBE relay_broker_peer_sees_session = %s", mustJSON(agent))
}

// sinceMillis reports how long after from the event at to happened, or -1 when
// to is zero.
func sinceMillis(from, to time.Time) int64 {
	if to.IsZero() {
		return -1
	}
	return to.Sub(from).Milliseconds()
}

// TestClaudeAdapterRestart answers Q5 of the Claude Code findings: after the
// session's adapter is killed, whether Claude Code restarts it and how soon the
// agent leaves the local Broker list; and after /exit, how soon the adapter
// ends and the agent
// leaves. The probes poll the list and the adapter pids before the action, so
// every recorded time is an upper bound within the poll gap they report. The
// peer Broker's list is not probed here; the lifecycle scenario exercises it.
func TestClaudeAdapterRestart(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{claudeProbeTopic},
		env:     map[string]string{"ENABLE_TOOL_SEARCH": "false"},
	})
	h.StartClaudeNamed("one", "lifecycle-one")
	record, s, agent := h.waitRegisteredSession("one", claudeProbeTopic)
	t.Logf("PROBE lifecycle_agent = %s", mustJSON(agent))

	pids := h.sessionAdapterPIDs()
	if len(pids) != 1 {
		t.Fatalf("the session runs %d adapters, want one; processes:\n%s", len(pids), h.processListForProbe())
	}
	killed := pids[0]
	t.Logf("PROBE lifecycle_killed_pid = %q", killed)

	absence := h.observeAbsence(s, claudeProbeTopic, record.Name)
	restarts := h.observeAdapters(killed, 250*time.Millisecond)
	t.Cleanup(absence.stopPolling)
	t.Cleanup(restarts.stopPolling)

	killIssuedAt := time.Now()
	h.killProcess(killed)
	waitProbe(t, 10*time.Second, "the agent to leave the local Broker list", func() bool {
		absent, _ := absence.snapshot()
		return !absent.IsZero()
	})
	leftAt, absenceGap := absence.snapshot()
	absence.stopPolling()
	killToAbsent := sinceMillis(killIssuedAt, leftAt)
	t.Logf("PROBE lifecycle_kill_to_list_absent_ms = %d", killToAbsent)
	t.Logf("PROBE lifecycle_list_poll_gap_max_ms = %d", absenceGap.Milliseconds())
	if killToAbsent < 0 || killToAbsent > 5000 {
		t.Fatalf("the agent left the local list %d ms after the kill; want within 5000 ms", killToAbsent)
	}

	// No idle restart: watch the adapter pids for 45 s, then a model turn to see
	// whether the request still offers the peer tools and reconnects on demand.
	restartDeadline := killIssuedAt.Add(45 * time.Second)
	for time.Now().Before(restartDeadline) {
		if pid, _, _, _ := restarts.snapshot(); pid != "" {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	restartPID, restartAt, _, restartGap := restarts.snapshot()
	t.Logf("PROBE lifecycle_kill_to_restart_ms = %d", sinceMillis(killIssuedAt, restartAt))
	t.Logf("PROBE lifecycle_restarted_pid = %q", restartPID)
	t.Logf("PROBE lifecycle_adapter_poll_gap_max_ms = %d", restartGap.Milliseconds())
	if restartPID != "" {
		t.Fatalf("Claude Code restarted the killed adapter as pid %s; the probe recorded no restart", restartPID)
	}

	h.SetControl(peerToolProbeControl)
	callBefore := len(h.stubRequests())
	h.Send("one", "CALL_PEER_LIST after the kill")
	request := h.waitModelRequestAfter(callBefore, 90*time.Second)
	peerTools := namesWithPrefix(requestToolNames(requestBody(request)), "mcp__peer__")
	time.Sleep(2 * time.Second)
	t.Logf("PROBE lifecycle_after_kill_peer_tools = %s", mustJSON(peerTools))
	t.Logf("PROBE lifecycle_after_kill_screen = %s", strings.TrimSpace(h.Screen("one")))
	if len(peerTools) != 0 {
		t.Fatalf("after the kill the model request offers peer tools %v; the killed adapter produced none", peerTools)
	}
	postTurnDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(postTurnDeadline) {
		if pid, _, _, _ := restarts.snapshot(); pid != "" {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	restartPID, restartAt, _, _ = restarts.snapshot()
	t.Logf("PROBE lifecycle_restart_after_turn = %t", restartPID != "")
	t.Logf("PROBE lifecycle_turn_to_restart_ms = %d", sinceMillis(killIssuedAt, restartAt))
	restarts.stopPolling()
	if restartPID != "" {
		t.Fatalf("Claude Code restarted the killed adapter as pid %s after the turn", restartPID)
	}

	// A fresh session in the same container starts a new adapter; /exit on it
	// times how soon the adapter ends and the agent leaves from the Enter press.
	h.StartClaudeNamed("two", "lifecycle-two")
	record2 := h.waitSessionRecord("two")
	agent2 := waitAgentVisible(t, s, record2.Name)
	t.Logf("PROBE lifecycle_exit_agent = %s", mustJSON(agent2))

	exitPIDs := h.sessionAdapterPIDs()
	if len(exitPIDs) != 1 {
		t.Fatalf("the second session runs %d adapters, want one; processes:\n%s", len(exitPIDs), h.processListForProbe())
	}
	exitAbsence := h.observeAbsence(s, claudeProbeTopic, record2.Name)
	exitAdapters := h.observeAdapters(exitPIDs[0], 250*time.Millisecond)
	t.Cleanup(exitAbsence.stopPolling)
	t.Cleanup(exitAdapters.stopPolling)

	enterAt, tmuxEnd, tmuxGap := h.QuitClaude("two")
	waitProbe(t, 20*time.Second, "the adapter and the agent to end after /exit", func() bool {
		_, _, goneAt, _ := exitAdapters.snapshot()
		absent, _ := exitAbsence.snapshot()
		return !goneAt.IsZero() && !absent.IsZero()
	})
	_, _, adapterGone, adapterGap := exitAdapters.snapshot()
	agentGone, exitListGap := exitAbsence.snapshot()
	exitAbsence.stopPolling()
	exitAdapters.stopPolling()
	tmuxMS := tmuxEnd.Sub(enterAt).Milliseconds()
	adapterMS := sinceMillis(enterAt, adapterGone)
	listMS := sinceMillis(enterAt, agentGone)
	t.Logf("PROBE lifecycle_exit_tmux_end_ms = %d", tmuxMS)
	t.Logf("PROBE lifecycle_exit_tmux_end_poll_gap_ms = %d", tmuxGap.Milliseconds())
	t.Logf("PROBE lifecycle_exit_to_adapter_gone_ms = %d", adapterMS)
	t.Logf("PROBE lifecycle_exit_to_list_absent_ms = %d", listMS)
	t.Logf("PROBE lifecycle_exit_adapter_poll_gap_max_ms = %d", adapterGap.Milliseconds())
	t.Logf("PROBE lifecycle_exit_list_poll_gap_max_ms = %d", exitListGap.Milliseconds())
	if tmuxMS < 0 || tmuxMS > 10000 {
		t.Fatalf("tmux ended %d ms after the /exit Enter; want within 10000 ms", tmuxMS)
	}
	if adapterMS < 0 || adapterMS > 10000 {
		t.Fatalf("the adapter ended %d ms after the /exit Enter; want within 10000 ms", adapterMS)
	}
	if listMS < 0 || listMS > 10000 {
		t.Fatalf("the agent left the list %d ms after the /exit Enter; want within 10000 ms", listMS)
	}
}

// processListForProbe returns the container's process table for a failure
// message.
func (h *claudeHarness) processListForProbe() string {
	out, _ := h.c.Exec(nil, "ps", "-eo", "pid,ppid,args")
	return out
}

// sessionAdapterPIDs returns the pids of the peers MCP servers whose parent is
// the container's claude process, that is, the session's own adapters.
func (h *claudeHarness) sessionAdapterPIDs() []string {
	pids, ok := h.trySessionAdapterPIDs()
	if !ok {
		h.t.Fatalf("listing the container's processes; screen:\n%s", h.Screen("one"))
	}
	return pids
}

// trySessionAdapterPIDs returns the session's adapter pids without failing the
// test, so a background poll can use it.
func (h *claudeHarness) trySessionAdapterPIDs() ([]string, bool) {
	out, err := h.c.Exec(nil, "ps", "-eo", "pid,ppid,args")
	if err != nil {
		return nil, false
	}
	return adapterPIDsFrom(out), true
}

// TestClaudeAgentName answers Q6 of the Claude Code findings: how the
// session's agent name is formed, whether a start after the previous one ends
// gets a different automatic name in the same directory, and whether the
// harness can set it, which the Broker lists under the set name.
//
// The automatic name in this directory is the workspace base name "work" plus
// two lowercase hexadecimal digits, so two starts collide by chance about once
// in 256 runs. The probe starts three sessions in turn and fails only when all
// three record the same name, a chance collision of about 1 in 65536, and
// checks each name against that form.
func TestClaudeAgentName(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{})
	form := regexp.MustCompile(`^work-[0-9a-f]{2}$`)
	var names []string
	for _, session := range []string{"one", "two", "three"} {
		h.StartClaude(session)
		names = append(names, h.waitSessionRecord(session).Name)
		h.QuitClaude(session)
	}
	t.Logf("PROBE agent_name_auto_first = %q", names[0])
	t.Logf("PROBE agent_name_auto_second = %q", names[1])
	t.Logf("PROBE agent_name_auto_third = %q", names[2])
	t.Logf("PROBE agent_name_auto_all_same = %t", names[0] == names[1] && names[1] == names[2])
	for i, name := range names {
		if name == "" {
			t.Fatalf("start %d recorded an empty automatic name", i+1)
		}
		if !form.MatchString(name) {
			t.Fatalf("start %d recorded %q, not the observed form work- plus two lowercase hexadecimal digits", i+1, name)
		}
	}
	if names[0] == names[1] && names[1] == names[2] {
		t.Fatalf("three sequential starts in one directory recorded the same automatic name %q", names[0])
	}

	named := newClaudeHarness(t, claudeOptions{
		agentName: "claude-probe-name",
		peerMCP:   true,
		broker:    true,
		topics:    []string{claudeProbeTopic},
	})
	named.StartClaude("named")
	record, _, agent := named.waitRegisteredSession("named", claudeProbeTopic)
	t.Logf("PROBE agent_name_set = %q", record.Name)
	t.Logf("PROBE agent_name_listed = %s", mustJSON(agent))
	if record.Name != "claude-probe-name" {
		t.Fatalf("the session started with -n claude-probe-name recorded %q", record.Name)
	}
	if !strings.HasPrefix(agent.Address, "claude-probe-name@") && !strings.HasPrefix(agent.Address, "claude-probe-name [") {
		t.Fatalf("the Broker lists the session as %q, not under the -n name", agent.Address)
	}
}

// TestClaudeSenderFieldsProbe answers Q7 of the Claude Code findings: how the
// received from-name looks for a sender named a<b and for a 70-character name.
// The receiver cleans the first name and shortens the second to at most 64 code
// points, keeping the disambiguator in both; the two from-names differ.
func TestClaudeSenderFieldsProbe(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{claudeProbeTopic},
		env:     map[string]string{"ENABLE_TOOL_SEARCH": "false"},
	})
	h.StartClaude("one")
	record := h.waitSessionRecord("one")
	cleaned := h.startSenderNamed("senderA", "senderA", "a<b", claudeProbeTopic, nil, nil)
	long := h.startSenderNamed("senderB", "senderB", strings.Repeat("n", 70), claudeProbeTopic, nil, nil)
	agent := waitAgentVisible(t, cleaned, record.Name)

	var fromNames []string
	for _, tc := range []struct {
		name        string
		sessionName string
		sender      *sender
		marker      string
	}{
		{name: "cleaned name", sessionName: "a<b", sender: cleaned, marker: "PROBE-FROM-CLEANED"},
		{name: "long name", sessionName: strings.Repeat("n", 70), sender: long, marker: "PROBE-FROM-LONG"},
	} {
		display, unique := tc.sender.selfAddresses()
		before := len(h.stubRequests())
		if text, isError, _ := tc.sender.send(agent.UniqueAddress, tc.marker); isError {
			t.Fatalf("the send from the %s failed: %s", tc.name, text)
		}
		entry := h.waitModelRequestAfterContaining(before, tc.marker, 90*time.Second)
		_, bodyText, _ := messageCarrying(requestBody(entry), tc.marker)
		fromName, ok := envelopeName(bodyText)
		if !ok {
			t.Fatalf("the request carrying %s has no envelope; body:\n%s", tc.marker, bodyText)
		}
		fromNames = append(fromNames, fromName)
		t.Logf("PROBE sender_fields_%s = %s", strings.ReplaceAll(tc.name, " ", "_"), mustJSON(map[string]any{
			"session_name":    tc.sessionName,
			"display":         display,
			"unique":          unique,
			"from_name":       fromName,
			"from_name_runes": len([]rune(fromName)),
			"from_name_bytes": len(fromName),
		}))
		switch tc.name {
		case "cleaned name":
			if strings.Contains(fromName, "<") {
				t.Fatalf("the from-name for %q kept the '<': %q", tc.sessionName, fromName)
			}
			if !strings.Contains(fromName, " [") || !strings.Contains(fromName, "@") || !strings.Contains(fromName, "#") {
				t.Fatalf("the from-name for %q lacks the disambiguator or address: %q", tc.sessionName, fromName)
			}
			if strings.Contains(display, "<") {
				t.Fatalf("the sender's display address kept the '<' for %q: %q", tc.sessionName, display)
			}
			displayRef, hasDisplayRef := addressDisambiguator(display)
			fromRef, hasFromRef := addressDisambiguator(fromName)
			if !hasDisplayRef || !hasFromRef || displayRef != fromRef {
				t.Fatalf("the display address and the from-name do not share the disambiguator for %q: display %q (%q), from-name %q (%q)", tc.sessionName, display, displayRef, fromName, fromRef)
			}
			if !strings.Contains(unique, "a<b") {
				t.Fatalf("the sender's unique address does not keep the raw name a<b: %q", unique)
			}
		case "long name":
			if runes := len([]rune(fromName)); runes > 64 {
				t.Fatalf("the from-name for the 70-character sender is %d runes, want at most 64: %q", runes, fromName)
			}
			displayRef, hasDisplayRef := addressDisambiguator(display)
			fromRef, hasFromRef := addressDisambiguator(fromName)
			if !hasDisplayRef || !hasFromRef || displayRef != fromRef {
				t.Fatalf("the shortened from-name does not keep the display address's complete disambiguator: display %q (%q), from-name %q (%q)", display, displayRef, fromName, fromRef)
			}
			if strings.Contains(display, strings.Repeat("n", 70)) {
				t.Fatalf("the display address was not shortened for the 70-character sender: %q", display)
			}
			if !strings.Contains(unique, strings.Repeat("n", 70)) {
				t.Fatalf("the sender's unique address does not keep all 70 n's: %q", unique)
			}
		}
	}
	if len(fromNames) == 2 && fromNames[0] == fromNames[1] {
		t.Fatalf("the two senders have the same from-name %q", fromNames[0])
	}
}

// TestClaudeTranscriptDelivery answers Q8 of the Claude Code findings:
// whether the transcript's delivery record carries the writing process's pid,
// and where the transcript is.
func TestClaudeTranscriptDelivery(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{claudeProbeTopic},
		env:     map[string]string{"ENABLE_TOOL_SEARCH": "false"},
	})
	h.StartClaude("one")
	_, s, agent := h.waitRegisteredSession("one", claudeProbeTopic)
	before := len(h.stubRequests())
	if text, isError, _ := s.send(agent.UniqueAddress, "TRANSCRIPT-MARKER"); isError {
		t.Fatalf("the send failed: %s", text)
	}
	h.waitModelRequestAfterContaining(before, "TRANSCRIPT-MARKER", 90*time.Second)
	path, delivery := h.waitDeliveryRecord("TRANSCRIPT-MARKER", 60*time.Second)
	origin := peerOrigin(delivery)
	rel, err := filepath.Rel(h.c.HostPath(h.configRel), path)
	if err != nil {
		rel = path
	}
	pids := h.sessionAdapterPIDs()
	verifiedPID := ""
	if origin != nil {
		if pid, ok := origin["verifiedPeerPid"].(float64); ok {
			verifiedPID = fmt.Sprintf("%.0f", pid)
		}
	}
	matches := slices.Contains(pids, verifiedPID)
	t.Logf("PROBE transcript_path = %q", rel)
	t.Logf("PROBE transcript_container_path = %q", h.c.Path(filepath.Join(h.configRel, rel)))
	t.Logf("PROBE delivery_record = %s", mustJSON(delivery))
	t.Logf("PROBE delivery_origin = %s", mustJSON(origin))
	t.Logf("PROBE delivery_adapter_pids = %s", mustJSON(pids))
	t.Logf("PROBE delivery_verified_pid = %q", verifiedPID)
	t.Logf("PROBE delivery_pid_is_adapter = %t", matches)
	if origin == nil {
		t.Fatalf("the delivered record carries no peer origin; record:\n%s", mustJSON(delivery))
	}
	if !matches {
		t.Fatalf("the delivery record's verified peer pid %q is not the session's adapter pid %v; record:\n%s", verifiedPID, pids, mustJSON(delivery))
	}
}
