//go:build realagent

package realagent

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/realagent/driver"
)

// TestClaudeReachesPromptOffline answers probe #757's start-up questions about
// reaching the prompt and the first-run configuration. It starts a real Claude
// Code with no network, a non-root account and a placeholder token, pointed at
// the stub over plain http://, and reports the time to the prompt, the screen,
// the ready marker the harness waits for, and whether any first-run dialog or
// startup model request appeared.
func TestClaudeReachesPromptOffline(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{})
	elapsed := h.StartClaude("one")
	screen := h.Screen("one")

	t.Logf("PROBE claude_ready = {\"after_ms\":%d,\"ready_marker\":%q}", elapsed.Milliseconds(), claudeReadyMarker)
	t.Logf("PROBE claude_ready_screen = %s", strings.TrimSpace(screen))
	t.Logf("PROBE plain_http_base_url = {\"url\":\"http://127.0.0.1:%d\",\"requests_arrive\":true}", h.stubPort)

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
	// Nothing is sent to the model before the first prompt.
	if n := len(h.stubRequests()); n != 0 {
		t.Errorf("%d model requests reached the stub before any prompt; Claude Code is expected to send none at startup", n)
	}
	t.Logf("PROBE startup_model_requests = 0")

	// One prompt. Without unit #756 the stub serves no POST /v1/messages and
	// logs no such request, so the request bodies and the end of a successful
	// turn are recorded as blocked below rather than asserted.
	h.Send("one", "hello probe")
	time.Sleep(5 * time.Second)
	t.Logf("PROBE turn_screen = %s", strings.TrimSpace(h.Screen("one")))
	if n := len(h.stubRequests()); n > 0 {
		t.Logf("PROBE turn_model_requests = %d", n)
	} else {
		t.Logf("PROBE turn_requests_blocked = %q", "POST /v1/messages is neither served nor logged before #756")
	}
}

// TestClaudePeerMCP answers probe #757's questions about the peer MCP server:
// whether it starts under the session without an approval prompt, the names of
// the messaging socket and token variables in its environment, the session
// record's socket path, and whether the session registers as a peers agent.
// Whether its tools reach the model in the first request is recorded as blocked
// on unit #756, whose handler logs the request bodies.
func TestClaudePeerMCP(t *testing.T) {
	h := newClaudeHarness(t, claudeOptions{
		peerMCP: true,
		broker:  true,
		topics:  []string{"probe-topic"},
		// Tool search defers MCP tool definitions; with it off the first
		// request lists every `mcp__peer__*` tool (see the probe findings).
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
	list := h.startAgentLister("probe-topic")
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
	t.Logf("PROBE mcp_tools_in_first_request_blocked = %q", "the stub neither serves nor logs POST /v1/messages before #756")
}
