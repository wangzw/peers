//go:build realagent

package realagent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relay/relayusers"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/test/realagent/driver"
)

func (h *harness) buildPeers() {
	h.t.Helper()
	driver.BuildProgram(h.t, "./cmd/peers", h.c.HostPath("bin/peers"))
	// The install script creates the program-name links beside the binary; the
	// Broker and the relay start under them.
	for _, prog := range []string{"peers-broker", "peers-relay"} {
		if err := os.Symlink("peers", h.c.HostPath(filepath.Join("bin", prog))); err != nil && !os.IsExist(err) {
			h.t.Fatalf("creating the %s link: %v", prog, err)
		}
	}
}

// startBroker runs the account's Broker in the container and waits for its
// local socket. The scenarios that register agents need it.
func (h *harness) startBroker() {
	h.t.Helper()
	h.buildPeers()
	env := []string{"HOME=" + h.c.Path("home")}
	if err := h.c.StartDaemon(env, "broker.log", h.c.Path("bin/peers-broker"), "run"); err != nil {
		h.t.Fatalf("starting the Broker: %v", err)
	}
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	driver.WaitFor(h.t, 30*time.Second, "the Broker's local socket", func() (bool, error) {
		_, err := h.c.Exec(nil, "test", "-S", socket)
		return err == nil, nil
	})
	if data, err := os.ReadFile(h.c.HostPath("broker.log")); err == nil && strings.Contains(string(data), "startup_failed") {
		h.t.Fatalf("the Broker failed to start:\n%s", data)
	}
}

// startCodexHomeOnly writes a Codex home that starts no MCP server, for a
// scenario that needs a daemon on a home the session does not use.
func (h *harness) startCodexHomeOnly(homeRel string) {
	h.t.Helper()
	home := h.c.HostPath(homeRel)
	if err := os.MkdirAll(home, 0o755); err != nil {
		h.t.Fatalf("creating %s: %v", homeRel, err)
	}
	config := fmt.Sprintf("model = \"stub-model\"\nmodel_provider = \"stub\"\n\n[projects.\"/ra/work\"]\ntrust_level = \"trusted\"\n\n[model_providers.stub]\nname = \"Stub\"\nbase_url = \"http://127.0.0.1:%d/v1\"\nwire_api = \"responses\"\nrequires_openai_auth = false\n", h.stubPort)
	if err := os.WriteFile(filepath.Join(home, "config.toml"), []byte(config), 0o644); err != nil {
		h.t.Fatalf("writing the auxiliary Codex home: %v", err)
	}
}

// controlJSON builds a control file body from rule objects.
func controlJSON(rules ...string) string {
	return `{"default_text":"STUB-REPLY-OK","after_tool_text":"STUB-REPLY-AFTER-TOOL","rules":[` + strings.Join(rules, ",") + `]}`
}

// toolRule builds one rule that answers the marker prompt with a tool call.
func toolRule(when, match, callID string, args map[string]any) string {
	rule := map[string]any{
		"when": when,
		"tool": map[string]any{"match_name": match, "call_id": callID},
	}
	if args != nil {
		rule["tool"].(map[string]any)["arguments"] = args
	}
	data, err := json.Marshal(rule)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// holdToolRule builds one rule that answers the marker prompt with a tool call
// after holdMS milliseconds, so a scenario can hold a turn and still make the
// same turn send another request when the call's result returns.
func holdToolRule(when, match, callID string, holdMS int) string {
	var rule map[string]any
	if err := json.Unmarshal([]byte(toolRule(when, match, callID, nil)), &rule); err != nil {
		panic(err)
	}
	rule["hold_ms"] = holdMS
	data, err := json.Marshal(rule)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// requestEntry is one logged model request.
type requestEntry struct {
	body     map[string]any
	threadID string
	turnID   string
}

// logStatusOK reports whether a request log entry is an answered request: the
// stub writes status 200 for an answered model call, and a scenario's "the
// model received the text" claim holds only for it. An entry with no status is
// treated as answered.
func logStatusOK(entry map[string]any) bool {
	status, ok := entry["status"].(float64)
	return !ok || status == http.StatusOK
}

// requests returns every logged model request that the stub answered.
func (h *harness) requests() []requestEntry {
	h.t.Helper()
	var out []requestEntry
	for _, entry := range h.readJSONLines(h.stubLogPath) {
		if entry["kind"] != "request" || !logStatusOK(entry) {
			continue
		}
		body, ok := entry["body"].(map[string]any)
		if !ok {
			continue
		}
		var threadID, turnID string
		if meta, ok := body["client_metadata"].(map[string]any); ok {
			threadID, _ = meta["thread_id"].(string)
			turnID, _ = meta["turn_id"].(string)
		}
		out = append(out, requestEntry{body: body, threadID: threadID, turnID: turnID})
	}
	return out
}

func (h *harness) requestsForThread(threadID string) []requestEntry {
	var out []requestEntry
	for _, entry := range h.requests() {
		if entry.threadID == threadID {
			out = append(out, entry)
		}
	}
	return out
}

// toolOutput returns the output string of the function call with callID, and
// the thread the request naming it belongs to. The stub's scripted tool call
// carries the call id a scenario picks, so a scenario finds its own answer.
func (h *harness) toolOutput(callID string) (output, threadID string, ok bool) {
	h.t.Helper()
	for _, entry := range h.requests() {
		items, _ := entry.body["input"].([]any)
		for _, item := range items {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			kind, _ := m["type"].(string)
			if kind != "function_call_output" && kind != "mcp_tool_call_output" && kind != "custom_tool_call_output" {
				continue
			}
			if got, _ := m["call_id"].(string); got != callID {
				continue
			}
			text, _ := m["output"].(string)
			return text, entry.threadID, true
		}
	}
	return "", "", false
}

// waitToolOutput waits for the tool call's output and returns it with the
// thread id of the request that carried it.
func (h *harness) waitToolOutput(callID string, timeout time.Duration) (output, threadID string) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if output, threadID, ok := h.toolOutput(callID); ok {
			return output, threadID
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("the tool call %q produced no output within %s; stub log:\n%s", callID, timeout, h.stubTail())
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// requestWithToolOutput returns the request whose input carries the output of
// the tool call callID.
func (h *harness) requestWithToolOutput(callID string) (requestEntry, bool) {
	for _, entry := range h.requests() {
		items, _ := entry.body["input"].([]any)
		for _, item := range items {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			switch m["type"] {
			case "function_call_output", "mcp_tool_call_output", "custom_tool_call_output":
				if got, _ := m["call_id"].(string); got == callID {
					return entry, true
				}
			}
		}
	}
	return requestEntry{}, false
}

// waitToolOutputRequest waits until a request carries the output of the tool
// call callID.
func (h *harness) waitToolOutputRequest(callID string, timeout time.Duration) requestEntry {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if entry, ok := h.requestWithToolOutput(callID); ok {
			return entry
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no request carried the output of tool call %q within %s; stub log:\n%s", callID, timeout, h.stubTail())
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// requestTurnID returns the turn id a model request carries, failing the test
// when the request carries none.
func requestTurnID(t *testing.T, entry requestEntry) string {
	t.Helper()
	if entry.turnID == "" {
		t.Fatalf("the model request carries no turn id; client metadata: %v", entry.body["client_metadata"])
	}
	return entry.turnID
}

// requestHasText reports whether a model request's body contains text.
func requestHasText(entry requestEntry, text string) bool {
	return strings.Contains(fmtRequest(entry), text)
}

// waitControlSocket fails unless the Codex home has an app-server control
// socket, so a scenario that names a foreign home proves the home is usable and
// the failure is about the thread rather than the socket.
func (h *harness) waitControlSocket(home string) {
	h.t.Helper()
	socket := home + "/app-server-control/app-server-control.sock"
	driver.WaitFor(h.t, 30*time.Second, "the control socket "+socket, func() (bool, error) {
		_, err := h.c.Exec(nil, "test", "-S", socket)
		return err == nil, nil
	})
}

// toolOutputJSON returns the JSON object the tool printed, skipping Codex's
// "Wall time" line before it.
func toolOutputJSON(t *testing.T, output string) json.RawMessage {
	t.Helper()
	start := strings.IndexByte(output, '{')
	if start < 0 {
		t.Fatalf("the tool output carries no JSON object: %.200q", output)
	}
	return json.RawMessage(output[start:])
}

// stubTail returns the last request-log lines, for a failure message.
func (h *harness) stubTail() string {
	data, err := os.ReadFile(h.stubLogPath)
	if err != nil {
		return err.Error()
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) > 6 {
		lines = lines[len(lines)-6:]
	}
	return strings.Join(lines, "\n")
}

// findScreenLine returns the index of the first line containing text, or -1.
func findScreenLine(screen, text string) int {
	for i, line := range strings.Split(screen, "\n") {
		if strings.Contains(line, text) {
			return i
		}
	}
	return -1
}

// waitScreenAfter waits until the screen shows first and then second on a later
// line. It reports the last screen when it does not.
func (h *harness) waitScreenAfter(session, first, second string, timeout time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	var screen string
	for {
		screen = h.Screen(session)
		i := findScreenLine(screen, first)
		if i >= 0 {
			for _, line := range strings.Split(screen, "\n")[i+1:] {
				if strings.Contains(line, second) {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("the screen of %s did not show %q followed by %q within %s; last screen:\n%s", session, first, second, timeout, screen)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// processList returns the container's process table.
func (h *harness) processList() string {
	out, _ := h.c.Exec(nil, "ps", "-eo", "pid,args")
	return out
}

// peersMCPProcesses returns the pids of the container's peers MCP servers.
func (h *harness) peersMCPProcesses() []string {
	var pids []string
	for _, line := range strings.Split(h.processList(), "\n") {
		if !strings.Contains(line, "mcp --agent-type codex") {
			continue
		}
		if fields := strings.Fields(line); len(fields) > 0 {
			pids = append(pids, fields[0])
		}
	}
	return pids
}

// appServerProcesses returns the container's app-server daemon processes.
func (h *harness) appServerProcesses() []string {
	var pids []string
	for _, line := range strings.Split(h.processList(), "\n") {
		if !strings.Contains(line, "app-server --listen") {
			continue
		}
		if fields := strings.Fields(line); len(fields) > 0 {
			pids = append(pids, fields[0])
		}
	}
	return pids
}

// sender is a Claude Code session served by a real peers MCP server: a fake
// session registry record and inbox socket, and an MCP client speaking stdio.
type sender struct {
	t       *testing.T
	fake    *fakesession.Fake
	cmd     *exec.Cmd
	session *mcp.ClientSession
	ctx     context.Context
}

// startSender starts a Claude Code agent named name on the harness's Broker.
func (h *harness) startSender(name string) *sender {
	return h.startSenderOn("home", "sender", name)
}

// startSenderOn starts a Claude Code agent named name on the Broker that the
// given home runs, with its session files under configRel.
func (h *harness) startSenderOn(homeRel, configRel, name string) *sender {
	return h.startSenderProcess(homeRel, configRel, name, nil, nil)
}

// startPeerSender starts a Claude Code agent whose MCP server runs an embedded
// Broker registered at the scenario's relay. That Broker is thus a peer of the
// Codex session's Broker, reachable through the relay.
func (h *harness) startPeerSender(homeRel, configRel, name, relayKey string) *sender {
	return h.startSenderProcess(homeRel, configRel, name,
		[]string{"--embedded-broker", "--relay", "r=" + relayListen + ",register=true,trust_self_signed=true"},
		map[string]string{"PEERS_RELAY_API_KEY_R": relayKey},
	)
}

// startSenderProcess starts a Claude Code agent's MCP server with extra
// arguments after the agent type and extra environment variables.
func (h *harness) startSenderProcess(homeRel, configRel, name string, extraArgs []string, extraEnv map[string]string) *sender {
	h.t.Helper()
	h.buildPeers()
	return startSenderIn(h.t, h.c, homeRel, configRel, name, extraArgs, extraEnv)
}

// startSenderIn starts a sender on container c: a fake Claude Code session
// record and inbox, and a peers MCP server speaking stdio.
func startSenderIn(t *testing.T, c *driver.Container, homeRel, configRel, name string, extraArgs []string, extraEnv map[string]string) *sender {
	t.Helper()
	if err := os.MkdirAll(c.HostPath(homeRel), 0o755); err != nil {
		t.Fatalf("creating the sender home: %v", err)
	}
	dir := c.HostPath(configRel)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("creating the sender directory: %v", err)
	}
	socketPath := filepath.Join(dir, "inbox.sock")
	if len(socketPath) > socktest.MaxPath {
		t.Fatalf("the inbox socket path %q is %d bytes, over the %d-byte limit; scenarioSocketRel must cover it", socketPath, len(socketPath), socktest.MaxPath)
	}
	fake := fakesession.New(t, fakesession.Options{
		ConfigDir:  dir,
		Name:       name,
		SocketPath: socketPath,
		Extra:      map[string]any{"messagingSocketPath": c.Path(configRel + "/inbox.sock")},
	})

	logFile, err := os.Create(filepath.Join(dir, "mcp.log"))
	if err != nil {
		t.Fatalf("creating the sender log: %v", err)
	}
	dockerArgs := []string{"exec", "-i",
		"-u", strconv.Itoa(os.Getuid()) + ":" + strconv.Itoa(os.Getgid()),
		"-e", "HOME=" + c.Path(homeRel),
		"-e", "CLAUDE_CONFIG_DIR=" + c.Path(configRel),
		"-e", "CLAUDE_CODE_MESSAGING_SOCKET=" + c.Path(configRel+"/inbox.sock"),
	}
	for key, value := range extraEnv {
		dockerArgs = append(dockerArgs, "-e", key+"="+value)
	}
	dockerArgs = append(dockerArgs, "-w", c.Path("work"), c.Name,
		c.Path("bin/peers"), "mcp", "--agent-type", "claude-code")
	dockerArgs = append(dockerArgs, extraArgs...)
	cmd := exec.Command("docker", dockerArgs...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("the sender's stdin: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("the sender's stdout: %v", err)
	}
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the sender's MCP server: %v", err)
	}
	s := &sender{t: t, fake: fake, cmd: cmd, ctx: context.Background()}
	t.Cleanup(func() {
		if s.session != nil {
			_ = s.session.Close()
		}
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = logFile.Close()
	})
	client := mcp.NewClient(&mcp.Implementation{Name: "realagent", Version: "0"}, nil)
	session, err := client.Connect(s.ctx, &mcp.IOTransport{Reader: stdout, Writer: stdin}, nil)
	if err != nil {
		t.Fatalf("connecting to the sender's MCP server: %v", err)
	}
	s.session = session
	return s
}

// call runs one tool and returns its result.
func (s *sender) call(tool string, args map[string]any) (*mcp.CallToolResult, error) {
	ctx, cancel := context.WithTimeout(s.ctx, 60*time.Second)
	defer cancel()
	return s.session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
}

// callOK runs one tool and fails the test when it reports an error.
func (s *sender) callOK(tool string, args map[string]any) *mcp.CallToolResult {
	s.t.Helper()
	res, err := s.call(tool, args)
	if err != nil {
		s.t.Fatalf("%s: %v", tool, err)
	}
	if res.IsError {
		s.t.Fatalf("%s returned an error: %s", tool, resultText(res))
	}
	return res
}

// structured decodes a tool's structured content into v.
func (s *sender) structured(res *mcp.CallToolResult, v any) {
	s.t.Helper()
	data, err := json.Marshal(res.StructuredContent)
	if err != nil {
		s.t.Fatalf("encoding the tool result: %v", err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		s.t.Fatalf("decoding the tool result %s: %v", data, err)
	}
}

// waitRegistered waits until the sender is registered, and returns its own
// addresses.
func (s *sender) waitRegistered(timeout time.Duration) mcpserver.ListAgentsOut {
	s.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		res, err := s.call("list_agents", nil)
		if err == nil && !res.IsError {
			var out mcpserver.ListAgentsOut
			s.structured(res, &out)
			if out.Self != "" {
				return out
			}
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("the sender did not register within %s", timeout)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// send calls send_message and returns its text, whether it was an error, and
// how long it took.
func (s *sender) send(to, message string) (text string, isError bool, elapsed time.Duration) {
	s.t.Helper()
	start := time.Now()
	res, err := s.call("send_message", map[string]any{"to": to, "message": message})
	elapsed = time.Since(start)
	if err != nil {
		s.t.Fatalf("send_message: %v", err)
	}
	return resultText(res), res.IsError, elapsed
}

// resultText joins a tool result's text content.
func resultText(res *mcp.CallToolResult) string {
	var texts []string
	for _, content := range res.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			texts = append(texts, text.Text)
		}
	}
	return strings.Join(texts, "\n")
}

// senderAgents returns the sender's list_agents result in topic.
func senderAgents(t *testing.T, s *sender, topic string) mcpserver.ListAgentsOut {
	t.Helper()
	args := map[string]any(nil)
	if topic != "" {
		args = map[string]any{"topic": topic}
	}
	res, err := s.call("list_agents", args)
	if err != nil {
		t.Fatalf("list_agents: %v", err)
	}
	if res.IsError {
		t.Fatalf("list_agents returned an error: %s", resultText(res))
	}
	var out mcpserver.ListAgentsOut
	s.structured(res, &out)
	return out
}

// selfAddresses returns the sender's own display and unique addresses.
func (s *sender) selfAddresses() (display, unique string) {
	s.t.Helper()
	out := senderAgents(s.t, s, "")
	return out.Self, out.SelfUniqueAddress
}

// relayListen is the address the scenario's own relay listens on inside the
// container, whose network namespace is its own.
const relayListen = "127.0.0.1:17444"

// startRelay runs a self-signed user-level relay and creates one relay user
// with a key. It returns the API key both Brokers' entries use.
func (h *harness) startRelay() string {
	h.t.Helper()
	h.buildPeers()
	return startRelayIn(h.t, h.c)
}

// startRelayIn runs the scenario's relay in container c and returns a relay API
// key.
func startRelayIn(t *testing.T, c *driver.Container) string {
	t.Helper()
	dir := c.HostPath("relayhome/.peers")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating the relay home: %v", err)
	}
	config := "relay:\n  address: \"" + relayListen + "\"\n  tls: self_signed\n  listen: \"" + relayListen + "\"\n"
	if err := os.WriteFile(filepath.Join(dir, "relay.yaml"), []byte(config), 0o600); err != nil {
		t.Fatalf("writing the relay configuration: %v", err)
	}
	// The relay reads its users file at startup and refuses a missing one, as
	// peers-relay install writes the template.
	if err := os.WriteFile(filepath.Join(dir, "relay-users.yaml"), relayusers.Template(), 0o600); err != nil {
		t.Fatalf("writing the relay users file: %v", err)
	}
	if err := c.StartDaemon([]string{"HOME=" + c.Path("relayhome")}, "relay.log", c.Path("bin/peers-relay"), "run"); err != nil {
		t.Fatalf("starting the relay: %v", err)
	}
	status := fmt.Sprintf("/tmp/peers-%d/relay-status.json", os.Getuid())
	driver.WaitFor(t, 60*time.Second, "the relay's status file", func() (bool, error) {
		_, err := c.Exec(nil, "test", "-e", status)
		return err == nil, nil
	})
	if data, err := os.ReadFile(c.HostPath("relay.log")); err == nil && strings.Contains(string(data), "startup_failed") {
		t.Fatalf("the relay failed to start:\n%s", data)
	}
	out, err := c.Exec([]string{"HOME=" + c.Path("relayhome")}, c.Path("bin/peers-relay"), "user", "add", "alice", "--issue-key")
	if err != nil {
		t.Fatalf("creating the relay user: %v\n%s", err, out)
	}
	for _, line := range strings.Split(out, "\n") {
		if key := strings.TrimSpace(line); strings.HasPrefix(key, "prk_") {
			return key
		}
	}
	t.Fatalf("the relay user command printed no API key:\n%s", out)
	return ""
}

// relaysFile renders a relays.yaml with one self-signed entry named r at the
// scenario's relay, registering there or only dialing through it.
func relaysFile(key string, register bool) string {
	return "relays:\n  r:\n    address: \"" + relayListen + "\"\n    api_key: \"" + key + "\"\n    register: " + strconv.FormatBool(register) + "\n    trust_self_signed: true\n"
}

// startStandaloneBroker runs a Broker in its own home with the given
// relays.yaml and waits for its local socket.
func (h *harness) startStandaloneBroker(homeRel, relaysYAML string) {
	h.t.Helper()
	h.buildPeers()
	startStandaloneBrokerIn(h.t, h.c, homeRel, relaysYAML)
}

// startStandaloneBrokerIn runs a Broker in container c, in its own home, with
// the given relays.yaml.
func startStandaloneBrokerIn(t *testing.T, c *driver.Container, homeRel, relaysYAML string) {
	t.Helper()
	peers := c.HostPath(homeRel + "/.peers")
	if err := os.MkdirAll(peers, 0o700); err != nil {
		t.Fatalf("creating %s: %v", homeRel, err)
	}
	if err := os.WriteFile(filepath.Join(peers, "relays.yaml"), []byte(relaysYAML), 0o600); err != nil {
		t.Fatalf("writing %s/relays.yaml: %v", homeRel, err)
	}
	// The pairing tools write the Broker's configuration file, so it exists and
	// is writable before the Broker starts.
	if err := os.WriteFile(filepath.Join(peers, "config.yaml"), nil, 0o600); err != nil {
		t.Fatalf("writing %s/config.yaml: %v", homeRel, err)
	}
	logName := "broker-" + strings.ReplaceAll(homeRel, "/", "-") + ".log"
	if err := c.StartDaemon([]string{"HOME=" + c.Path(homeRel)}, logName, c.Path("bin/peers-broker"), "run"); err != nil {
		t.Fatalf("starting the Broker in %s: %v", homeRel, err)
	}
	socket := fmt.Sprintf("/tmp/peers-%d/broker.sock", os.Getuid())
	driver.WaitFor(t, 30*time.Second, "the "+homeRel+" Broker's local socket", func() (bool, error) {
		_, err := c.Exec(nil, "test", "-S", socket)
		return err == nil, nil
	})
	if data, err := os.ReadFile(c.HostPath(logName)); err == nil && strings.Contains(string(data), "startup_failed") {
		t.Fatalf("the Broker in %s failed to start:\n%s", homeRel, data)
	}
}

// findAgent returns the agent named name from a list_agents result.
func findAgent(out mcpserver.ListAgentsOut, name string) (mcpserver.AgentOut, bool) {
	for _, agent := range out.Agents {
		if strings.HasPrefix(agent.Address, name+"@") || strings.HasPrefix(agent.Address, name+" [") {
			return agent, true
		}
	}
	return mcpserver.AgentOut{}, false
}

// pairingKeyOutcome is what one create_pairing_key attempt means to the wait.
type pairingKeyOutcome int

const (
	// pairingKeyReady means the key carries a relay address.
	pairingKeyReady pairingKeyOutcome = iota
	// pairingKeyWait means the attempt came too early and the wait retries it.
	pairingKeyWait
	// pairingKeyFatal means the attempt failed for a reason the wait cannot fix.
	pairingKeyFatal
)

// decidePairingKey classifies one create_pairing_key attempt. A key whose
// addresses carry a relay address is ready. The embedded Broker's refusal to
// issue a key before it has registered at the relay means the attempt came too
// early, so the caller retries. Any other error is fatal. detail describes the
// attempt, ending up in the deadline failure.
func decidePairingKey(err error, res *mcp.CallToolResult) (out mcpserver.CreatePairingKeyOut, outcome pairingKeyOutcome, detail string) {
	if err != nil {
		return out, pairingKeyFatal, err.Error()
	}
	if res == nil {
		return out, pairingKeyFatal, "the tool returned no result"
	}
	if res.IsError {
		text := resultText(res)
		if isNoRelayRegistration(text) {
			return out, pairingKeyWait, text
		}
		return out, pairingKeyFatal, text
	}
	data, err := json.Marshal(res.StructuredContent)
	if err != nil {
		return out, pairingKeyFatal, "encoding the result: " + err.Error()
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return out, pairingKeyFatal, "decoding the result: " + err.Error()
	}
	if relayAddress(out.Addresses) == "" {
		return out, pairingKeyWait, "the key's addresses were " + strings.Join(out.Addresses, ", ")
	}
	return out, pairingKeyReady, ""
}

// isNoRelayRegistration reports whether text is the embedded Broker's refusal
// to issue a pairing key before it has registered at the relay. The wait
// retries that state, which clears once registration finishes.
func isNoRelayRegistration(text string) bool {
	return strings.Contains(text, "holds no relay registration") &&
		strings.Contains(text, "(code: invalid_argument")
}

// waitPairingKey creates a pairing key on s until the key's addresses carry a
// relay address, which appears once s's Broker has registered at the relay. The
// Codex and Claude Code scenarios share this wait so they read one decision.
func (s *sender) waitPairingKey() mcpserver.CreatePairingKeyOut {
	s.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	var last string
	for {
		res, err := s.call("create_pairing_key", nil)
		pair, outcome, detail := decidePairingKey(err, res)
		switch outcome {
		case pairingKeyReady:
			return pair
		case pairingKeyFatal:
			s.t.Fatalf("the pairing key request failed: %s", detail)
		}
		last = detail
		if time.Now().After(deadline) {
			s.t.Fatalf("no pairing key with a relay address within 60s: %s", last)
		}
		time.Sleep(time.Second)
	}
}

// relayAddress returns the first address carrying a relay:// address, or "". A
// Broker may show it inside the hostname(...) wrapper.
func relayAddress(addresses []string) string {
	for _, address := range addresses {
		if strings.Contains(address, "relay://") {
			return address
		}
	}
	return ""
}

// artifactDirEnv names the directory a failing scenario copies its diagnostics
// into, so a CI run can upload them. Unset means no copy.
const artifactDirEnv = "REALAGENT_ARTIFACTS"

// copyFailureArtifacts copies a failing scenario's stub request log, stub output
// and each tmux screen into the directory REALAGENT_ARTIFACTS names, so a CI run
// can upload them. A scenario registers it as a cleanup, which must run before
// the container and the scenario directory are removed.
func copyFailureArtifacts(t *testing.T, c *driver.Container, stubLogPath string) {
	dir := os.Getenv(artifactDirEnv)
	if dir == "" || !t.Failed() {
		return
	}
	out := filepath.Join(dir, strings.NewReplacer("/", "_", " ", "_").Replace(t.Name()))
	if err := os.MkdirAll(out, 0o755); err != nil {
		t.Logf("writing artifacts: %v", err)
		return
	}
	files := map[string]string{
		"requests.jsonl":  stubLogPath,
		"stub-stdout.log": c.HostPath("stub/stdout.log"),
	}
	for name, path := range files {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if err := os.WriteFile(filepath.Join(out, name), data, 0o644); err != nil {
			t.Logf("writing artifact %s: %v", name, err)
		}
	}
	sessions, err := c.Sessions()
	if err != nil {
		t.Logf("listing tmux sessions for artifacts: %v", err)
		return
	}
	for _, session := range sessions {
		screen, err := c.Capture(session)
		if err != nil {
			continue
		}
		if err := os.WriteFile(filepath.Join(out, session+".screen"), []byte(screen), 0o644); err != nil {
			t.Logf("writing the screen of %s: %v", session, err)
		}
	}
}
