//go:build realagent

package realagent

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/realagent/driver"
)

// waitPeerMCP waits until the background service runs the project's peers MCP
// server, so a Code Mode call finds its tools.
func (h *opencodeHarness) waitPeerMCP(timeout time.Duration) {
	driver.WaitFor(h.t, timeout, "the peers MCP server process", func() (bool, error) {
		out, _ := h.c.Exec(nil, "ps", "-eo", "args")
		return strings.Contains(out, "mcp --agent-type opencode"), nil
	})
	time.Sleep(time.Second)
}

// opencodeDefaultTopic is the default topic the harness project's origin
// names; a registered session joins it automatically.
const opencodeDefaultTopic = "github.com/org/repo"

// opencodeAgentName is the name of an opencode session started in /ra/work:
// the base name of its working directory.
const opencodeAgentName = "work"

// opencodeTimeout bounds one delivery's visible effect, which includes starting
// a service process and a model turn.
const opencodeTimeout = 120 * time.Second

// controlWithDefault builds a control file with explicit default answers.
func controlWithDefault(defaultText, afterTool string, rules ...string) string {
	return `{"default_text":` + strconv.Quote(defaultText) +
		`,"after_tool_text":` + strconv.Quote(afterTool) +
		`,"rules":[` + strings.Join(rules, ",") + `]}`
}

// holdTextRule builds one rule that answers the marker prompt with text after
// holdMS milliseconds.
func holdTextRule(when string, holdMS int, text string) string {
	rule := map[string]any{"when": when, "hold_ms": holdMS, "text": text}
	data, err := json.Marshal(rule)
	if err != nil {
		panic(err)
	}
	return string(data)
}

// listAgentsProgram returns a Code Mode program that lists the agents.
func listAgentsProgram() string {
	return `return await tools.peer.list_agents({})`
}

// joinTopicProgram returns a Code Mode program that joins a topic.
func joinTopicProgram(topic string) string {
	return fmt.Sprintf(`return await tools.peer.join_topic({name: %s})`, strconv.Quote(topic))
}

// connectBrokerProgram returns a Code Mode program that pairs with a Broker.
func connectBrokerProgram(address, key string) string {
	return fmt.Sprintf(`return await tools.peer.connect_broker({address: %s, key: %s})`,
		strconv.Quote(address), strconv.Quote(key))
}

// sendMessageProgram returns a Code Mode program that sends a message.
func sendMessageProgram(to, message string) string {
	return fmt.Sprintf(`return await tools.peer.send_message({to: %s, message: %s})`,
		strconv.Quote(to), strconv.Quote(message))
}

// chatRequests returns the bodies of the logged chat-completions requests.
func (h *opencodeHarness) chatRequests() []map[string]any {
	var out []map[string]any
	for _, entry := range readJSONLines(h.t, h.stubLogPath) {
		if entry["kind"] != "request" {
			continue
		}
		if path, _ := entry["path"].(string); path != "/v1/chat/completions" {
			continue
		}
		if body, ok := entry["body"].(map[string]any); ok {
			out = append(out, body)
		}
	}
	return out
}

// requestContains reports whether a chat request's body contains text.
func requestContains(body map[string]any, text string) bool {
	data, err := json.Marshal(body)
	return err == nil && strings.Contains(string(data), text)
}

// chatNewestUserText returns the text of the newest user message in a chat
// request.
func chatNewestUserText(body map[string]any) string {
	messages, _ := body["messages"].([]any)
	for i := len(messages) - 1; i >= 0; i-- {
		message, ok := messages[i].(map[string]any)
		if !ok {
			continue
		}
		if role, _ := message["role"].(string); role != "user" {
			continue
		}
		if text := contentText(message["content"]); text != "" {
			return text
		}
	}
	return ""
}

// chatHasUserText reports whether a chat request carries a user message whose
// text contains want. The text is read from the message content, not from the
// encoded request, so envelope tags and quotes match as they appear.
func chatHasUserText(body map[string]any, want string) bool {
	messages, _ := body["messages"].([]any)
	for _, raw := range messages {
		message, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if role, _ := message["role"].(string); role != "user" {
			continue
		}
		if strings.Contains(contentText(message["content"]), want) {
			return true
		}
	}
	return false
}

// chatHasAssistant reports whether a chat request carries an assistant
// message.
func chatHasAssistant(body map[string]any) bool {
	messages, _ := body["messages"].([]any)
	for _, raw := range messages {
		message, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if role, _ := message["role"].(string); role == "assistant" {
			return true
		}
	}
	return false
}

// chatNewestRole returns the role of a chat request's last message.
func chatNewestRole(body map[string]any) string {
	messages, _ := body["messages"].([]any)
	if len(messages) == 0 {
		return ""
	}
	last, _ := messages[len(messages)-1].(map[string]any)
	role, _ := last["role"].(string)
	return role
}

// chatHasToolResult reports whether a chat request carries the result of the
// tool call callID.
func chatHasToolResult(body map[string]any, callID string) bool {
	messages, _ := body["messages"].([]any)
	for _, raw := range messages {
		message, ok := raw.(map[string]any)
		if !ok || message["role"] != "tool" {
			continue
		}
		if id, _ := message["tool_call_id"].(string); id == callID {
			return true
		}
	}
	return false
}

// waitChat waits for a chat request that pred accepts, and reports the stub log
// tail when none arrives.
func (h *opencodeHarness) waitChat(what string, timeout time.Duration, pred func(map[string]any) bool) map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, body := range h.chatRequests() {
			if pred(body) {
				return body
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("%s within %s; stub log tail:\n%s", what, timeout, h.stubTail())
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// waitChatAfter waits for a chat request logged after index that pred accepts,
// and returns it.
func (h *opencodeHarness) waitChatAfter(index int, what string, timeout time.Duration, pred func(map[string]any) bool) map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		requests := h.chatRequests()
		for i := index + 1; i < len(requests); i++ {
			if pred(requests[i]) {
				return requests[i]
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("%s (after index %d) did not arrive within %s; stub log tail:\n%s", what, index, timeout, h.stubTail())
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// sendUntilChat types text into a session and waits for a model request logged
// after the typing that pred accepts. A terminal occasionally drops a
// submitted prompt, so it types the text again while the deadline allows.
func (h *opencodeHarness) sendUntilChat(session, text string, timeout time.Duration, pred func(map[string]any) bool) map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		before := len(h.chatRequests())
		h.Send(session, text)
		attemptDeadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(attemptDeadline) {
			for _, body := range h.chatRequests()[before:] {
				if pred(body) {
					return body
				}
			}
			time.Sleep(300 * time.Millisecond)
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("the prompt %q reached no model request within %s; screen:\n%s", text, timeout, h.Screen(session))
		}
	}
}

// jsonObjectWith finds the JSON object in text that contains marker. It tries
// every opening brace, so a nested object does not shadow the outer one, and
// unquotes a JSON string wrapper first.
func jsonObjectWith(text, marker string) json.RawMessage {
	if strings.Contains(text, marker) {
		for i := 0; i < len(text); i++ {
			if text[i] != '{' {
				continue
			}
			var raw json.RawMessage
			if err := json.NewDecoder(strings.NewReader(text[i:])).Decode(&raw); err == nil && strings.Contains(string(raw), marker) {
				return raw
			}
		}
	}
	var inner string
	if err := json.Unmarshal([]byte(text), &inner); err == nil && inner != text {
		return jsonObjectWith(inner, marker)
	}
	return nil
}

// chatNewestToolText returns the content of a chat request's newest tool-result
// message. opencode resends the whole conversation, so an earlier result must
// not stand in for the latest one.
func chatNewestToolText(body map[string]any) string {
	messages, _ := body["messages"].([]any)
	for i := len(messages) - 1; i >= 0; i-- {
		message, ok := messages[i].(map[string]any)
		if !ok || message["role"] != "tool" {
			continue
		}
		if text := contentText(message["content"]); text != "" {
			return text
		}
	}
	return ""
}

// decodeListAgents decodes the list_agents answer in a chat request's newest
// tool-result message. opencode resends every earlier message, so only the
// newest result answers the session's current call.
func decodeListAgents(t *testing.T, body map[string]any) mcpserver.ListAgentsOut {
	t.Helper()
	text := chatNewestToolText(body)
	if raw := jsonObjectWith(text, `"self_unique_address"`); raw != nil {
		var out mcpserver.ListAgentsOut
		if err := json.Unmarshal(raw, &out); err == nil && out.SelfUniqueAddress != "" {
			return out
		}
	}
	t.Fatalf("the newest tool result carried no list_agents answer: %.2000q", text)
	return mcpserver.ListAgentsOut{}
}

// TestOpencodeDecodeListAgentsNewestResult covers a conversation opencode
// resends: a model request carries an earlier list_agents result and a later
// one, and the later result answers the session's current call.
func TestOpencodeDecodeListAgentsNewestResult(t *testing.T) {
	body := map[string]any{"messages": []any{
		map[string]any{"role": "user", "content": "LIST-ONE"},
		map[string]any{"role": "tool", "content": `{"self_unique_address":"work@hostA#aaaaaaaaaaaa"}`},
		map[string]any{"role": "tool", "content": `{"self_unique_address":"work@hostA#bbbbbbbbbbbb"}`},
	}}
	out := decodeListAgents(t, body)
	if out.SelfUniqueAddress != "work@hostA#bbbbbbbbbbbb" {
		t.Fatalf("decodeListAgents returned %q, want the newest result", out.SelfUniqueAddress)
	}

	// The register retry reads the newest tool result only, so the earlier
	// attempt's "Unknown tool" does not keep the retry failing.
	retried := map[string]any{"messages": []any{
		map[string]any{"role": "tool", "content": "Unknown tool: peer"},
		map[string]any{"role": "tool", "content": `{"self_unique_address":"work@hostA#bbbbbbbbbbbb"}`},
	}}
	if newest := chatNewestToolText(retried); strings.Contains(newest, "Unknown tool") {
		t.Fatalf("the newest tool result reads %q, want the later answer", newest)
	}
}

// sendToolResult types marker into a session and returns the model request
// whose newest message is the tool result. It retries while the peers MCP
// server is still connecting, which the session reports as an unknown tool.
func (h *opencodeHarness) sendToolResult(session, marker string) map[string]any {
	h.t.Helper()
	deadline := time.Now().Add(opencodeTimeout)
	for {
		body := h.sendUntilChat(session, marker, opencodeTimeout, func(body map[string]any) bool {
			return requestContains(body, marker) && chatNewestRole(body) == "tool"
		})
		// Only the newest tool result answers this call: the conversation
		// opencode resends still carries the previous attempt's "Unknown tool".
		newest := chatNewestToolText(body)
		if strings.Contains(newest, "Unknown tool") {
			if time.Now().After(deadline) {
				h.t.Fatalf("the peers MCP server never answered the %s call; newest tool result: %.2000q", marker, newest)
			}
			time.Sleep(2 * time.Second)
			continue
		}
		return body
	}
}

// register sends a marker prompt whose scripted Code Mode call lists the
// agents, and returns the session's own list_agents result.
func (h *opencodeHarness) register(session, marker string) mcpserver.ListAgentsOut {
	h.t.Helper()
	h.waitPeerMCP(60 * time.Second)
	return decodeListAgents(h.t, h.sendToolResult(session, marker))
}

// listAgentsInTopic lists the agents a sender sees in a topic.
func listAgentsInTopic(t *testing.T, s *sender, topic string) mcpserver.ListAgentsOut {
	t.Helper()
	res, err := s.call("list_agents", map[string]any{"topic": topic})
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

// agentsNamed returns the agents a list_agents result reports under name.
func agentsNamed(out mcpserver.ListAgentsOut, name string) []mcpserver.AgentOut {
	var found []mcpserver.AgentOut
	for _, agent := range out.Agents {
		if strings.HasPrefix(agent.Address, name+"@") || strings.HasPrefix(agent.Address, name+" [") {
			found = append(found, agent)
		}
	}
	return found
}

// waitAgentCount waits until a sender sees want agents named name in topic.
func waitAgentCount(t *testing.T, s *sender, topic, name string, want int, timeout time.Duration) []mcpserver.AgentOut {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		out := listAgentsInTopic(t, s, topic)
		if agents := agentsNamed(out, name); len(agents) == want {
			return agents
		}
		if time.Now().After(deadline) {
			t.Fatalf("the sender did not see %d agents named %q in topic %q within %s; last list: %+v", want, name, topic, timeout, out.Agents)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// joinOnSender joins a topic from a sender.
func joinOnSender(t *testing.T, s *sender, topic string) {
	t.Helper()
	s.callOK("join_topic", map[string]any{"name": topic})
}

// startOpencodeSender starts a Claude Code sender on the harness's Broker.
func (h *opencodeHarness) startOpencodeSender(name string) *sender {
	h.t.Helper()
	return startSenderIn(h.t, h.c, "home", "sender", name, nil, nil)
}

// brokerAlias returns the Broker's alias through a sender's get_config.
func brokerAlias(t *testing.T, s *sender) string {
	t.Helper()
	res := s.callOK("get_config", map[string]any{"key": "broker.alias"})
	var out mcpserver.GetConfigOut
	s.structured(res, &out)
	for _, entry := range out.Entries {
		if entry.Key == "broker.alias" {
			return entry.Value
		}
	}
	t.Fatalf("get_config returned no broker.alias: %+v", out.Entries)
	return ""
}

// senderFieldPattern matches a sender field of the form name@alias#fingerprint,
// the form REQ-agent-messaging-022 defines and a delivered message's from-name
// carries.
func senderFieldPattern(name, alias string) *regexp.Regexp {
	return regexp.MustCompile(`^` + regexp.QuoteMeta(name) + `@` + regexp.QuoteMeta(alias) + `#[0-9a-f]{12}$`)
}

// TestOpencodeSenderFieldPattern covers the assertion the envelope and label
// scenarios share: a value with only the name and alias does not satisfy the
// required sender field, and one with the fingerprint does.
func TestOpencodeSenderFieldPattern(t *testing.T) {
	want := senderFieldPattern("api-worker", "hostA")
	if want.MatchString("api-worker@hostA") {
		t.Fatal("the pattern accepted a sender field without its fingerprint")
	}
	if !want.MatchString("api-worker@hostA#1a2b3c4d5e6f") {
		t.Fatal("the pattern rejected a sender field with its fingerprint")
	}
}

// startResumedTUI starts opencode on an existing session. The prompt line of a
// new session is replaced by that session's history, so this waits for the
// model in the footer instead.
func (h *opencodeHarness) startResumedTUI(session, sessionID string) {
	h.t.Helper()
	if err := h.c.NewSession(session, h.c.Path("work"), h.env(), opencodeBin, "--session", sessionID); err != nil {
		h.t.Fatalf("starting the resumed opencode session: %v", err)
	}
	h.WaitScreen(session, opencodeModelMarker, 120*time.Second)
	time.Sleep(2 * time.Second)
}

// TestOpencodeIdentityAcrossServiceRestart covers REQ-agent-messaging-124: the
// identity comes from the opencode session id, so the session continued after
// `opencode service restart` registers as the same agent, and a second session
// in the same directory registers a different one.
func TestOpencodeIdentityAcrossServiceRestart(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("LIST-ONE", listAgentsProgram()),
		execRule("LIST-RESUMED", listAgentsProgram()),
		execRule("LIST-SECOND", listAgentsProgram()),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	first := h.register("one", "LIST-ONE")
	sessionID := h.waitSingleSession(t, 60*time.Second)

	if out, err := h.Run("service", "restart"); err != nil {
		t.Fatalf("opencode service restart: %v\n%s", err, out)
	}

	h.startResumedTUI("resumed", sessionID)
	resumed := h.register("resumed", "LIST-RESUMED")
	if resumed.SelfUniqueAddress != first.SelfUniqueAddress {
		t.Fatalf("the continued session registered %q, want the first session's %q", resumed.SelfUniqueAddress, first.SelfUniqueAddress)
	}

	h.StartTUI("second")
	second := h.register("second", "LIST-SECOND")
	if second.SelfUniqueAddress == first.SelfUniqueAddress {
		t.Fatalf("a second session in the same directory registered as %q, the first session's address", second.SelfUniqueAddress)
	}
}

// TestOpencodeTwoSessionsOneDirectory covers REQ-agent-messaging-125: two
// sessions in one directory on the background service hold different agents, a
// third agent sharing their default topic lists both, and a message to each
// reaches only that session's model.
func TestOpencodeTwoSessionsOneDirectory(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("LIST-ONE", listAgentsProgram()),
		execRule("LIST-TWO", listAgentsProgram()),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	first := h.register("one", "LIST-ONE")
	h.waitSingleSession(t, 60*time.Second)

	h.StartTUI("two")
	second := h.register("two", "LIST-TWO")
	if second.SelfUniqueAddress == first.SelfUniqueAddress {
		t.Fatalf("both sessions registered the identity %q", first.SelfUniqueAddress)
	}

	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	agents := waitAgentCount(t, s, opencodeDefaultTopic, opencodeAgentName, 2, 60*time.Second)
	for _, agent := range agents {
		if agent.UniqueAddress != first.SelfUniqueAddress && agent.UniqueAddress != second.SelfUniqueAddress {
			t.Fatalf("the sender lists an agent %q that neither session registered", agent.UniqueAddress)
		}
	}

	// Each message names its target so the request that carries it says which
	// session it was meant for; each session's request history carries its own
	// registration marker.
	if text, isError, _ := s.send(first.SelfUniqueAddress, "MSG-ONE to "+first.SelfUniqueAddress); isError {
		t.Fatalf("the send to the first session failed: %s", text)
	}
	if text, isError, _ := s.send(second.SelfUniqueAddress, "MSG-TWO to "+second.SelfUniqueAddress); isError {
		t.Fatalf("the send to the second session failed: %s", text)
	}
	h.waitChat("the first session's delivery", opencodeTimeout, func(body map[string]any) bool {
		return requestContains(body, "MSG-ONE to "+first.SelfUniqueAddress)
	})
	h.waitChat("the second session's delivery", opencodeTimeout, func(body map[string]any) bool {
		return requestContains(body, "MSG-TWO to "+second.SelfUniqueAddress)
	})
	// Every request that carries a message carries only its own conversation's
	// registration marker, not just the first one.
	seenOne, seenTwo := false, false
	for i, body := range h.chatRequests() {
		switch {
		case requestContains(body, "MSG-ONE to "+first.SelfUniqueAddress):
			seenOne = true
			if !requestContains(body, "LIST-ONE") || requestContains(body, "LIST-TWO") {
				t.Fatalf("request %d carries the first session's message without its own conversation", i)
			}
		case requestContains(body, "MSG-TWO to "+second.SelfUniqueAddress):
			seenTwo = true
			if !requestContains(body, "LIST-TWO") || requestContains(body, "LIST-ONE") {
				t.Fatalf("request %d carries the second session's message without its own conversation", i)
			}
		}
	}
	if !seenOne || !seenTwo {
		t.Fatalf("the chat log carries the first message %t and the second %t", seenOne, seenTwo)
	}
}

// TestOpencodeStandaloneNotRegistered covers REQ-agent-messaging-127: a session
// served by a private server registers nothing, its tool call names the three
// start modes that make a server private, and a send to the name it would
// register under is not found.
func TestOpencodeStandaloneNotRegistered(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("STANDALONE-LIST", listAgentsProgram()),
		execRule("PRIVATE-LIST", listAgentsProgram()),
	))
	// A normal session brings the account's background service up and leaves its
	// record in place. It calls no peers tool, so it registers nothing.
	h.StartTUI("bg")
	h.WaitServiceRecord(60 * time.Second)

	options := []string{"--standalone", "opencode serve without --service", "--server"}
	checkAnswer := func(t *testing.T, answer, mode string) {
		t.Helper()
		for _, option := range options {
			if !strings.Contains(answer, option) {
				t.Fatalf("the %s session's tool call answered %.500q, want an error naming %q", mode, answer, option)
			}
		}
	}

	t.Run("--standalone", func(t *testing.T) {
		hs := h.withT(t)
		hs.StartTUI("sa", "--standalone")
		checkAnswer(t, chatNewestToolText(hs.sendToolResult("sa", "STANDALONE-LIST")), "standalone")
	})

	t.Run("a private server reached through --server", func(t *testing.T) {
		hs := h.withT(t)
		url, password := hs.startPrivateServer()
		hs.StartTUIEnv("private", []string{"OPENCODE_PASSWORD=" + password}, "--server", url)
		checkAnswer(t, chatNewestToolText(hs.sendToolResult("private", "PRIVATE-LIST")), "private-server")
	})

	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	if agents := agentsNamed(listAgentsInTopic(t, s, opencodeDefaultTopic), opencodeAgentName); len(agents) != 0 {
		t.Fatalf("the sender lists %d agents of the private sessions", len(agents))
	}
	address := opencodeAgentName + "@" + brokerAlias(t, s)
	res, err := s.call("send_message", map[string]any{"to": address, "message": "x"})
	if err != nil {
		t.Fatalf("send_message: %v", err)
	}
	if !res.IsError || !strings.Contains(resultText(res), "not_found") {
		t.Fatalf("the send to %q returned %.300q, want a not_found error", address, resultText(res))
	}
}

// TestOpencodeIdleDelivery covers REQ-agent-messaging-129: a message delivered
// to an idle session reaches the model as a new turn and the answer shows on
// the terminal.
func TestOpencodeIdleDelivery(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("REGISTER-ONE", listAgentsProgram()),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	h.register("one", "REGISTER-ONE")

	h.SetControl(controlWithDefault("IDLE-ANSWER", "IDLE-AFTER-TOOL"))
	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	agent := waitAgentCount(t, s, opencodeDefaultTopic, opencodeAgentName, 1, 60*time.Second)[0]

	if text, isError, _ := s.send(agent.UniqueAddress, "IDLE-MARKER hello"); isError {
		t.Fatalf("the send to the idle session failed: %s", text)
	}
	delivered := h.waitChat("the delivered message", opencodeTimeout, func(body map[string]any) bool {
		return strings.Contains(chatNewestUserText(body), "IDLE-MARKER")
	})
	if !strings.HasPrefix(chatNewestUserText(delivered), `<cross-session-message from-name="`) {
		t.Fatalf("the delivered turn's user message is %.300q, want the envelope", chatNewestUserText(delivered))
	}
	h.WaitScreen("one", "IDLE-ANSWER", opencodeTimeout)
}

// TestOpencodeRunningTurnDelivery covers REQ-agent-messaging-130: a message
// sent while a model request is held returns first and arrives in the next
// request, and a message sent during an 8-second tool call arrives in the
// request that carries the tool's result.
func TestOpencodeRunningTurnDelivery(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("REGISTER-ONE", listAgentsProgram()),
		holdTextRule("HOLD-TURN", 8000, "HELD-ANSWER"),
		toolRule("TOOL-HOLD", "shell", "call_tool_hold", map[string]any{"command": "sleep 8"}),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	h.register("one", "REGISTER-ONE")

	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	agent := waitAgentCount(t, s, opencodeDefaultTopic, opencodeAgentName, 1, 60*time.Second)[0]

	t.Run("the held model request", func(t *testing.T) {
		hs := h.withT(t)
		ss := *s
		ss.t = t
		const heldPrompt = "HOLD-TURN please"
		held := hs.sendUntilChat("one", heldPrompt, opencodeTimeout, func(body map[string]any) bool {
			return requestContains(body, "HOLD-TURN")
		})
		// The held request is the one whose newest user message is the typed
		// prompt; a generated title's request carries a different prompt.
		heldIndex := -1
		for i, body := range hs.chatRequests() {
			if chatNewestUserText(body) == heldPrompt {
				heldIndex = i
			}
		}
		if heldIndex < 0 {
			t.Fatal("the held request is not in the chat log")
		}
		start := time.Now()
		if text, isError, elapsed := ss.send(agent.UniqueAddress, "HELD-MESSAGE"); isError {
			t.Fatalf("the send during the held turn failed: %s", text)
		} else if elapsed > 6*time.Second {
			t.Fatalf("the send returned after %s, past the 8-second held request", elapsed)
		}
		t.Logf("the send during the held request returned after %s", time.Since(start))
		if requestContains(held, "HELD-MESSAGE") {
			t.Fatal("the held request already carried the message")
		}
		// The session's next own request carries the held turn in its history;
		// a title-generation request the service issues meanwhile does not. A
		// title request holds a system prompt and the conversation's first
		// message, so requiring an assistant message picks the session's own
		// request whatever text a title request happens to carry.
		next := hs.waitChatAfter(heldIndex, "the request after the held one", opencodeTimeout, func(body map[string]any) bool {
			return requestContains(body, "HOLD-TURN") && chatHasAssistant(body)
		})
		if !requestContains(next, "HELD-MESSAGE") {
			t.Fatalf("the request after the held one did not carry the message; body: %.600q", next)
		}
	})

	t.Run("the 8-second tool call", func(t *testing.T) {
		hs := h.withT(t)
		ss := *s
		ss.t = t
		hs.sendUntilChat("one", "TOOL-HOLD please", opencodeTimeout, func(body map[string]any) bool {
			return requestContains(body, "TOOL-HOLD")
		})
		time.Sleep(2 * time.Second)
		if text, isError, elapsed := ss.send(agent.UniqueAddress, "TOOL-STEER"); isError {
			t.Fatalf("the send during the tool call failed: %s", text)
		} else if elapsed > 6*time.Second {
			t.Fatalf("the send returned after %s, past the 8-second tool call", elapsed)
		}
		result := hs.waitChat("the request carrying the tool's result", opencodeTimeout, func(body map[string]any) bool {
			return chatHasToolResult(body, "call_tool_hold")
		})
		if !requestContains(result, "TOOL-STEER") {
			t.Fatalf("the request carrying the tool result did not hold the message; body: %.600q", result)
		}
	})
}

// TestOpencodeLabelWithoutBody covers REQ-agent-messaging-131: the terminal
// shows a label naming the sender and not the body, and the model request holds
// the body.
func TestOpencodeLabelWithoutBody(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("REGISTER-ONE", listAgentsProgram()),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	h.register("one", "REGISTER-ONE")

	h.SetControl(controlWithDefault("LABEL-ANSWER", "LABEL-AFTER-TOOL"))
	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	agent := waitAgentCount(t, s, opencodeDefaultTopic, opencodeAgentName, 1, 60*time.Second)[0]

	if text, isError, _ := s.send(agent.UniqueAddress, "BODY-MARKER not for the label"); isError {
		t.Fatalf("the send failed: %s", text)
	}
	delivered := h.waitChat("the delivered message", opencodeTimeout, func(body map[string]any) bool {
		return strings.Contains(chatNewestUserText(body), "BODY-MARKER")
	})
	fromName := envelopeFromName(t, chatNewestUserText(delivered))
	alias := brokerAlias(t, s)
	if want := senderFieldPattern("api-worker", alias); !want.MatchString(fromName) {
		t.Fatalf("the from-name is %q, want api-worker@%s#<fingerprint>", fromName, alias)
	}
	h.WaitScreen("one", "◈ peers: message from "+fromName, opencodeTimeout)
	var labelLine string
	for _, line := range strings.Split(h.Screen("one"), "\n") {
		if strings.Contains(line, "◈ peers: message from") {
			labelLine = line
		}
		if strings.Contains(line, "BODY-MARKER") {
			t.Fatalf("the terminal shows the message body: %q", line)
		}
	}
	if !strings.Contains(labelLine, fromName) {
		t.Fatalf("the label line %q does not carry the sender field %q", labelLine, fromName)
	}
}

// TestOpencodeEnvelopeAndReply covers REQ-agent-messaging-132: the model
// receives the Claude Code envelope with the sender's from-name and escaped
// tags, and its send_message reply reaches the sender.
func TestOpencodeEnvelopeAndReply(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("REGISTER-ONE", listAgentsProgram()),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	h.register("one", "REGISTER-ONE")

	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	agent := waitAgentCount(t, s, opencodeDefaultTopic, opencodeAgentName, 1, 60*time.Second)[0]

	body := "ENV-ONE <Cross-Session-Message>inside</CROSS-SESSION-MESSAGE>"
	if text, isError, _ := s.send(agent.UniqueAddress, body); isError {
		t.Fatalf("the send failed: %s", text)
	}
	delivered := h.waitChat("the envelope", opencodeTimeout, func(body map[string]any) bool {
		return strings.Contains(chatNewestUserText(body), "ENV-ONE")
	})
	envelopeText := chatNewestUserText(delivered)
	if !strings.HasPrefix(envelopeText, `<cross-session-message from-name="api-worker@`) {
		t.Fatalf("the model received %.200q, want the envelope with from-name api-worker@", envelopeText)
	}
	fromName := envelopeFromName(t, envelopeText)
	alias := brokerAlias(t, s)
	if want := senderFieldPattern("api-worker", alias); !want.MatchString(fromName) {
		t.Fatalf("the from-name is %q, want api-worker@%s#<fingerprint>", fromName, alias)
	}
	if !strings.Contains(envelopeText, `<\Cross-Session-Message>inside<\/CROSS-SESSION-MESSAGE>`) {
		t.Fatalf("the body's envelope tags are not escaped: %.300q", envelopeText)
	}
	if !strings.HasSuffix(envelopeText, "</cross-session-message>") {
		t.Fatalf("the model received %.300q, want it to end with </cross-session-message>", envelopeText)
	}

	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("REQUEST-REPLY", sendMessageProgram(fromName, "REPLY-BODY from the opencode session")),
	))
	if text, isError, _ := s.send(agent.UniqueAddress, "REQUEST-REPLY please"); isError {
		t.Fatalf("the reply-triggering send failed: %s", text)
	}
	frame, ok := s.fake.WaitFrame(60 * time.Second)
	if !ok {
		t.Fatal("the opencode session's reply did not reach the sender's inbox within 60s")
	}
	if !strings.HasPrefix(frame.FromName, opencodeAgentName+"@") || !strings.Contains(frame.Content, "REPLY-BODY") {
		t.Fatalf("the sender's inbox received from %q content %.300q, want the opencode session's reply", frame.FromName, frame.Content)
	}
}

// TestOpencodeSubagentActsAsRoot covers REQ-agent-messaging-142: a subagent of a
// main session that has called nothing acts as the main session's agent, its
// call opens that agent for other agents, and a message to the agent reaches
// the main session's model.
func TestOpencodeSubagentActsAsRoot(t *testing.T) {
	h := newOpencodeHarness(t)
	h.startBroker()
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		toolRule("SUBAGENT-MAIN", "subagent", "call_subagent", map[string]any{
			"agent":       "general",
			"description": "SUBAGENT-MAIN probe",
			"prompt":      "SUBAGENT-CHILD list the agents",
		}),
		execRule("SUBAGENT-CHILD", listAgentsProgram()),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	h.waitPeerMCP(60 * time.Second)

	// The main session calls no peers tool itself, so only its subagent's call
	// opens a registration, and that registration is the main session's. The
	// subagent's call is the first peers call, so it retries like sendToolResult
	// while the MCP server is still connecting, and the prompt is typed through
	// sendUntilChat so a dropped prompt is typed again.
	const childMarker = "You are a subagent spawned by another session"
	deadline := time.Now().Add(opencodeTimeout)
	var child mcpserver.ListAgentsOut
	for {
		body := h.sendUntilChat("one", "SUBAGENT-MAIN please", opencodeTimeout, func(body map[string]any) bool {
			return requestContains(body, childMarker) && chatNewestRole(body) == "tool"
		})
		if newest := chatNewestToolText(body); strings.Contains(newest, "Unknown tool") {
			if time.Now().After(deadline) {
				h.t.Fatalf("the peers MCP server never answered the subagent's list_agents call; newest tool result: %.2000q", newest)
			}
			time.Sleep(2 * time.Second)
			continue
		}
		child = decodeListAgents(t, body)
		break
	}

	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	agents := waitAgentCount(t, s, opencodeDefaultTopic, opencodeAgentName, 1, 60*time.Second)
	if agents[0].UniqueAddress != child.SelfUniqueAddress {
		t.Fatalf("the subagent acted as %q, the sender lists %q", child.SelfUniqueAddress, agents[0].UniqueAddress)
	}

	// A message to the agent reaches the main session's model, not the
	// subagent's. The delivery can join a turn that already carries the
	// subagent's background result, so the envelope is not always the newest
	// user message; the main session's request must carry it, and the
	// subagent's must not.
	h.SetControl(controlWithDefault("SUBAGENT-ANSWER", "SUBAGENT-AFTER-TOOL"))
	if text, isError, _ := s.send(child.SelfUniqueAddress, "SUBAGENT-DELIVERY hello"); isError {
		t.Fatalf("the send to the subagent's agent failed: %s", text)
	}
	h.waitChat("the main session's delivery", opencodeTimeout, func(body map[string]any) bool {
		return chatHasUserText(body, `<cross-session-message from-name="api-worker@`) &&
			chatHasUserText(body, "SUBAGENT-DELIVERY hello") && !requestContains(body, childMarker)
	})
	h.WaitScreen("one", "◈ peers: message from api-worker@", opencodeTimeout)
	h.WaitScreen("one", "SUBAGENT-ANSWER", opencodeTimeout)
}

// TestOpencodeServiceStopRemovesAgents covers REQ-agent-messaging-137: two
// sessions' agents stay listed after one terminal exits, a message sent then
// starts a turn the model answers, reopening the session shows it, and
// `opencode service stop` removes both agents from both lists.
func TestOpencodeServiceStopRemovesAgents(t *testing.T) {
	h := newOpencodeHarness(t)
	key := startRelayIn(t, h.c)
	h.startBrokerWithRelays(relaysFile(key, false))

	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("REGISTER-ONE", listAgentsProgram()),
		execRule("REGISTER-TWO", listAgentsProgram()),
		execRule("JOIN-ONE", joinTopicProgram(testTopic)),
		execRule("JOIN-TWO", joinTopicProgram(testTopic)),
	))
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	first := h.register("one", "REGISTER-ONE")
	firstID := h.waitSingleSession(t, 60*time.Second)
	h.sendUntilChat("one", "JOIN-ONE", opencodeTimeout, func(body map[string]any) bool {
		return chatNewestRole(body) == "tool"
	})
	h.StartTUI("two")
	second := h.register("two", "REGISTER-TWO")
	if second.SelfUniqueAddress == first.SelfUniqueAddress {
		t.Fatalf("the two sessions registered the identity %q", first.SelfUniqueAddress)
	}
	h.sendUntilChat("two", "JOIN-TWO", opencodeTimeout, func(body map[string]any) bool {
		return chatNewestRole(body) == "tool"
	})

	local := h.startOpencodeSender("api-worker")
	local.waitRegistered(30 * time.Second)
	joinOnSender(t, local, testTopic)
	peer := startSenderIn(t, h.c, "peerhome", "senderpeer", "peer-worker",
		[]string{"--embedded-broker", "--relay", "r=" + relayListen + ",register=true,trust_self_signed=true"},
		map[string]string{"PEERS_RELAY_API_KEY_R": key})
	peer.waitRegistered(30 * time.Second)
	joinOnSender(t, peer, testTopic)

	pair := peer.waitPairingKey()
	address := relayAddress(pair.Addresses)
	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("CONNECT-ONE", connectBrokerProgram(address, pair.Key)),
	))
	h.sendUntilChat("one", "CONNECT-ONE", opencodeTimeout, func(body map[string]any) bool {
		return chatNewestRole(body) == "tool"
	})
	waitAgentCount(t, local, testTopic, opencodeAgentName, 2, 60*time.Second)
	waitAgentCount(t, peer, testTopic, opencodeAgentName, 2, 60*time.Second)

	// Ending the first terminal leaves both agents listed while the background
	// service's MCP process lives.
	if err := h.c.EndSession("one"); err != nil {
		t.Fatalf("ending the first terminal: %v", err)
	}
	time.Sleep(5 * time.Second)
	waitAgentCount(t, local, testTopic, opencodeAgentName, 2, 30*time.Second)
	waitAgentCount(t, peer, testTopic, opencodeAgentName, 2, 30*time.Second)

	// A message sent to the exited session starts a turn in the background
	// service, which the model answers.
	h.SetControl(controlWithDefault("REOPENED-ANSWER", "REOPENED-AFTER-TOOL"))
	if text, isError, _ := local.send(first.SelfUniqueAddress, "GONE-MESSAGE hello"); isError {
		t.Fatalf("the send to the exited session failed: %s", text)
	}
	h.waitChat("the exited session's delivered message", opencodeTimeout, func(body map[string]any) bool {
		return strings.Contains(chatNewestUserText(body), "GONE-MESSAGE")
	})

	h.startResumedTUI("reopened", firstID)
	h.WaitScreen("reopened", "REOPENED-ANSWER", opencodeTimeout)
	h.WaitScreen("reopened", "◈ peers: message from api-worker@", opencodeTimeout)

	if out, err := h.Run("service", "stop"); err != nil {
		t.Fatalf("opencode service stop: %v\n%s", err, out)
	}
	waitAgentCount(t, local, testTopic, opencodeAgentName, 0, opencodeTimeout)
	waitAgentCount(t, peer, testTopic, opencodeAgentName, 0, opencodeTimeout)
}

// TestOpencodeEmbeddedBroker covers REQ-embedded-broker-025: an opencode
// session whose peer server runs an embedded Broker pairs through the relay
// with a Broker in another process, and an agent there sends to the session's
// agent.
func TestOpencodeEmbeddedBroker(t *testing.T) {
	h := newOpencodeHarnessWith(t, opencodeOptions{
		mcpArgs: []string{"--embedded-broker", "--relay", "r=" + relayListen + ",register=false,trust_self_signed=true"},
		mcpEnv:  map[string]string{"PEERS_RELAY_API_KEY_R": "placeholder"},
	})
	key := startRelayIn(t, h.c)
	h.opts.mcpEnv["PEERS_RELAY_API_KEY_R"] = key
	h.writeConfig()
	startStandaloneBrokerIn(t, h.c, "homeB", relaysFile(key, true))

	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("REGISTER-ONE", listAgentsProgram()),
		execRule("JOIN-ONE", joinTopicProgram(testTopic)),
	))
	h.StartTUI("one")
	h.register("one", "REGISTER-ONE")
	h.sendUntilChat("one", "JOIN-ONE", opencodeTimeout, func(body map[string]any) bool {
		return chatNewestRole(body) == "tool"
	})

	s := startSenderIn(t, h.c, "homeB", "senderB", "api-worker", nil, nil)
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, testTopic)
	pair := s.waitPairingKey()
	address := relayAddress(pair.Addresses)

	h.SetControl(controlWithDefault(stubDefaultText, stubDefaultText,
		execRule("CONNECT-ONE", connectBrokerProgram(address, pair.Key)),
	))
	connectedBody := h.sendUntilChat("one", "CONNECT-ONE", opencodeTimeout, func(body map[string]any) bool {
		return chatNewestRole(body) == "tool"
	})
	if answer := chatNewestToolText(connectedBody); !strings.Contains(answer, `"link_path":"relayed"`) {
		t.Fatalf("the pairing's tool result %.600q does not report a relayed link", answer)
	}

	agent := waitAgentCount(t, s, testTopic, opencodeAgentName, 1, 60*time.Second)[0]
	if text, isError, _ := s.send(agent.UniqueAddress, "EMBEDDED-OPENCODE hello"); isError {
		t.Fatalf("the peer's send failed: %s", text)
	}
	h.waitChat("the embedded Broker's delivery", opencodeTimeout, func(body map[string]any) bool {
		return strings.Contains(chatNewestUserText(body), "EMBEDDED-OPENCODE")
	})
}

const (
	refusalRegisterOne = "REFUSAL-REGISTER-ONE"
	refusalSendLimit   = 10 * time.Second
	// refusalSettle outlasts a retry fifteen seconds after the refusal.
	refusalSettle = 20 * time.Second
)

// TestOpencodeRefusalsNeverReachTheModel checks REQ-agent-messaging-135 against
// a running opencode service: each refusal returns Not sent within the send
// time limit, and no model request ever carries the refused message.
func TestOpencodeRefusalsNeverReachTheModel(t *testing.T) {
	h := newOpencodeHarness(t)
	h.redirectServiceRecord()
	h.setSendTimeLimit(refusalSendLimit)
	h.buildRefusalProxy()
	registrationControl := func(extra ...string) string {
		rules := []string{execRule(refusalRegisterOne, listAgentsProgram())}
		return controlWithDefault(stubDefaultText, stubDefaultText, append(rules, extra...)...)
	}
	h.SetControl(registrationControl())
	h.startBroker()
	h.StartTUI("one")
	h.WaitServiceRecord(60 * time.Second)
	h.register("one", refusalRegisterOne)
	sessionID := h.waitSingleSession(t, 60*time.Second)

	rec, err := h.readServiceRecord()
	if err != nil {
		t.Fatalf("reading the service record: %v", err)
	}

	s := h.startOpencodeSender("api-worker")
	s.waitRegistered(30 * time.Second)
	joinOnSender(t, s, opencodeDefaultTopic)
	agent := waitAgentCount(t, s, opencodeDefaultTopic, opencodeAgentName, 1, 60*time.Second)[0]

	token := func(label string) string {
		return label + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	}

	// sendRefused sends marker to to and checks that the refusal arrives as Not
	// sent within the send time limit.
	sendRefused := func(t *testing.T, to, marker string) {
		t.Helper()
		start := time.Now()
		res, err := s.call("send_message", map[string]any{"to": to, "message": marker})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("send_message: %v", err)
		}
		if text := resultText(res); !res.IsError || !strings.HasPrefix(text, "Not sent") {
			t.Fatalf("the refused send returned %q after %s, want an error starting with Not sent", text, elapsed)
		}
		if elapsed >= refusalSendLimit {
			t.Fatalf("the refused send returned after %s, want within the %s send time limit", elapsed, refusalSendLimit)
		}
	}

	// proveAbsent waits refusalSettle after the refusal, has the model answer an
	// ordinary prompt, and checks that no model request carries marker.
	proveAbsent := func(t *testing.T, hs *opencodeHarness, primary, marker string) {
		t.Helper()
		time.Sleep(refusalSettle)
		ordinary := token("ORDINARY")
		answer := token("ANSWER")
		hs.SetControl(registrationControl(holdTextRule(ordinary, 0, answer)))
		hs.sendUntilChat(primary, ordinary, opencodeTimeout, func(body map[string]any) bool {
			return strings.Contains(chatNewestUserText(body), ordinary)
		})
		hs.WaitScreen(primary, answer, opencodeTimeout)
		if hs.stubCarries(marker) {
			t.Fatalf("the refused message %q reached the stub model", marker)
		}
	}

	t.Run("no service record", func(t *testing.T) {
		hs := h.withT(t)
		t.Cleanup(func() { h.retargetServiceRecord("state") })
		if err := os.MkdirAll(hs.c.HostPath("no-record"), 0o755); err != nil {
			t.Fatalf("creating the empty state directory: %v", err)
		}
		hs.retargetServiceRecord("no-record")
		if _, err := os.Stat(hs.c.HostPath("no-record/opencode/service.json")); !os.IsNotExist(err) {
			t.Fatalf("the empty state directory holds a service record: %v", err)
		}
		m := token("REFUSED-NORECORD")
		sendRefused(t, agent.UniqueAddress, m)
		// The service is reachable again, so a delivery the product queued and
		// retried after the refusal would arrive.
		hs.retargetServiceRecord("state")
		proveAbsent(t, hs, "one", m)
	})

	t.Run("a port nothing listens on", func(t *testing.T) {
		hs := h.withT(t)
		t.Cleanup(func() { h.retargetServiceRecord("state") })
		const port = 59987
		url := fmt.Sprintf("http://127.0.0.1:%d", port)
		if out, err := hs.c.Exec(nil, "curl", "-sS", "--max-time", "1", url+"/"); err == nil {
			t.Fatalf("port %d answered %q; the case needs a port nothing listens on", port, out)
		}
		hs.writeServiceRecord("no-listener", url, "any", rec.PID)
		hs.retargetServiceRecord("no-listener")
		before := hs.tcpAttemptFails(t)
		m := token("REFUSED-NOLISTEN")
		sendRefused(t, agent.UniqueAddress, m)
		if after := hs.tcpAttemptFails(t); after <= before {
			t.Fatalf("the kernel counted no failed connection attempts (%d -> %d); the product did not try the port", before, after)
		}
		hs.retargetServiceRecord("state")
		proveAbsent(t, hs, "one", m)
	})

	t.Run("409 a message id held by another session", func(t *testing.T) {
		hs := h.withT(t)
		t.Cleanup(func() { h.retargetServiceRecord("state") })
		other := hs.createServiceSession(t, rec.URL, rec.Password)
		proxy := hs.startRefusalProxy(t, "409", "-mode", "real409",
			"-real", rec.URL, "-real-password", rec.Password, "-other-session", other)
		hs.writeServiceRecord("held", fmt.Sprintf("http://127.0.0.1:%d", proxy), "any", rec.PID)
		hs.retargetServiceRecord("held")
		m := token("REFUSED-CONFLICT")
		sendRefused(t, agent.UniqueAddress, m)
		if log := readScenarioFile(t, hs.c.HostPath("proxy-409/stdout.log")); !strings.Contains(log, "409 (forwarded)") {
			t.Fatalf("the proxy did not get 409 from the real service; log:\n%s", log)
		}
		hs.deleteServiceSession(t, rec.URL, rec.Password, other)
		hs.retargetServiceRecord("state")
		proveAbsent(t, hs, "one", m)
	})

	t.Run("401 refused credentials", func(t *testing.T) {
		hs := h.withT(t)
		t.Cleanup(func() { h.retargetServiceRecord("state") })
		if status := hs.serviceSyntheticStatus(t, rec.URL, "wrong-password", sessionID); status != http.StatusUnauthorized {
			t.Fatalf("the service answered %d to a wrong password, want %d", status, http.StatusUnauthorized)
		}
		proxy := hs.startRefusalProxy(t, "401", "-mode", "forward", "-real", rec.URL)
		hs.writeServiceRecord("wrong-password", fmt.Sprintf("http://127.0.0.1:%d", proxy), "wrong-password", rec.PID)
		hs.retargetServiceRecord("wrong-password")
		m := token("REFUSED-UNAUTHORIZED")
		sendRefused(t, agent.UniqueAddress, m)
		if log := readScenarioFile(t, hs.c.HostPath("proxy-401/stdout.log")); !strings.Contains(log, "-> 401 (forwarded)") {
			t.Fatalf("the real service did not answer the product's request with 401; log:\n%s", log)
		}
		hs.retargetServiceRecord("state")
		proveAbsent(t, hs, "one", m)
	})

	t.Run("a refusal after an uncertain attempt is unknown", func(t *testing.T) {
		hs := h.withT(t)
		t.Cleanup(func() { h.retargetServiceRecord("state") })
		proxy := hs.startRefusalProxy(t, "uncertain", "-mode", "close401")
		hs.writeServiceRecord("uncertain", fmt.Sprintf("http://127.0.0.1:%d", proxy), "any", rec.PID)
		hs.retargetServiceRecord("uncertain")
		m := token("REFUSED-UNCERTAIN")
		start := time.Now()
		res, err := s.call("send_message", map[string]any{"to": agent.UniqueAddress, "message": m})
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("send_message: %v", err)
		}
		if text := resultText(res); !res.IsError || !strings.HasPrefix(text, "Delivery unknown") {
			t.Fatalf("the send returned %q after %s, want Delivery unknown", text, elapsed)
		}
		if log := readScenarioFile(t, hs.c.HostPath("proxy-uncertain/stdout.log")); !strings.Contains(log, "close without answer") || !strings.Contains(log, "-> 401") {
			t.Fatalf("the proxy did not close the first request and refuse the retry; log:\n%s", log)
		}
		hs.retargetServiceRecord("state")
		proveAbsent(t, hs, "one", m)
	})

	t.Run("404 a session the service does not know", func(t *testing.T) {
		hs := h.withT(t)
		t.Cleanup(func() { h.retargetServiceRecord("state") })
		// A private service with its own data directories does not know the
		// background service's session and answers a real 404. The record keeps
		// the background service's pid, which the MCP server checks.
		refuse := func(t *testing.T, name string) {
			t.Helper()
			url, password := hs.startIsolatedServer(t, name)
			if status := hs.serviceSyntheticStatus(t, url, password, sessionID); status != http.StatusNotFound {
				t.Fatalf("the private service answered %d for the background service's session, want %d", status, http.StatusNotFound)
			}
			hs.writeServiceRecord(name+"-record", url, password, rec.PID)
			hs.retargetServiceRecord(name + "-record")
			m := token("REFUSED-NOTFOUND")
			sendRefused(t, agent.UniqueAddress, m)
			hs.retargetServiceRecord("state")
			proveAbsent(t, hs, "one", m)
		}
		refuse(t, "private-1")
		// A freshly started private service still does not know the session.
		refuse(t, "private-2")
	})
}
