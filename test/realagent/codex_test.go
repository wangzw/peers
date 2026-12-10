//go:build realagent

package realagent

import (
	"encoding/json"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
)

// testTopic is the topic every receiver and sender of these scenarios joins, so
// the Broker makes one visible to the other.
const testTopic = "realagent"

// deliveryTimeout bounds one message's delivery to a Codex session.
const deliveryTimeout = 90 * time.Second

// codexAgentName is the name of a Codex session started in /ra/work: the base
// name of its working directory.
const codexAgentName = "work"

// scenarioControl scripts a receiver that joins the shared topic and lists the
// agents, one call id each so a scenario finds its own output.
func scenarioControl(rules ...string) string {
	return controlJSON(append([]string{
		toolRule("JOIN_CODEX", "join_topic", "call_join", map[string]any{"name": testTopic}),
		toolRule("LIST_CODEX", "list_agents", "call_list", nil),
	}, rules...)...)
}

// decodeListAgent decodes a list_agents tool output.
func decodeListAgent(t *testing.T, output string) mcpserver.ListAgentsOut {
	t.Helper()
	var out mcpserver.ListAgentsOut
	if err := json.Unmarshal(toolOutputJSON(t, output), &out); err != nil {
		t.Fatalf("decoding the list_agents output %q: %v", output, err)
	}
	return out
}

// newestUserText returns the text of the newest user message in a request.
func newestUserText(entry requestEntry) string {
	items, _ := entry.body["input"].([]any)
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

// contentText joins a message content value into text.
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

// waitThreadRequestContains waits until a request of threadID carries text, and
// returns it.
func (h *harness) waitThreadRequestContains(threadID, text string, timeout time.Duration) requestEntry {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, entry := range h.requestsForThread(threadID) {
			if strings.Contains(fmtRequest(entry), text) {
				return entry
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no request of thread %s carried %q within %s; stub log:\n%s", threadID, text, timeout, h.stubTail())
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// fmtRequest renders a request for a substring search.
func fmtRequest(entry requestEntry) string {
	data, err := json.Marshal(entry.body)
	if err != nil {
		return ""
	}
	return string(data)
}

// prepareCodexSession registers a Codex session and joins the shared topic. It
// returns the session's own list_agents result and its thread id.
func (h *harness) prepareCodexSession(session string) (mcpserver.ListAgentsOut, string) {
	h.t.Helper()
	h.tuiToolCall(session, "JOIN_CODEX", "call_join", deliveryTimeout)
	output, threadID := h.tuiToolCall(session, "LIST_CODEX", "call_list", deliveryTimeout)
	return decodeListAgent(h.t, output), threadID
}

// tuiToolCall sends a marker prompt and waits for the scripted tool call's
// output.
func (h *harness) tuiToolCall(session, marker, callID string, timeout time.Duration) (string, string) {
	h.t.Helper()
	h.Send(session, marker)
	return h.waitToolOutput(callID, timeout)
}

// waitVisible waits until the sender sees the Codex agent in the shared topic.
func waitVisible(t *testing.T, s *sender) mcpserver.AgentOut {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for {
		res, err := s.call("list_agents", map[string]any{"topic": testTopic})
		if err == nil && !res.IsError {
			var out mcpserver.ListAgentsOut
			s.structured(res, &out)
			if agent, ok := findAgent(out, codexAgentName); ok {
				return agent
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the sender did not see %q in topic %q within 60s", codexAgentName, testTopic)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// TestCodexThreadIdentity covers REQ-agent-messaging-111: the identity comes
// from the thread id, so `codex resume` registers the same agent and a second
// session registers a different one.
func TestCodexThreadIdentity(t *testing.T) {
	h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true})
	h.startBroker()
	h.SetControl(scenarioControl(
		toolRule("LIST_RESUMED", "list_agents", "call_list_resumed", nil),
		toolRule("LIST_SECOND", "list_agents", "call_list_second", nil),
	))

	h.StartTUI("one")
	h.tuiToolCall("one", "JOIN_CODEX", "call_join", deliveryTimeout)
	output, threadID := h.tuiToolCall("one", "LIST_CODEX", "call_list", deliveryTimeout)
	first := decodeListAgent(t, output)
	if first.SelfUniqueAddress == "" {
		t.Fatal("the first session reported no self_unique_address")
	}
	h.QuitTUI("one")

	h.StartTUIWith("resumed", tuiOptions{args: []string{"resume", threadID}})
	output, resumedThread := h.tuiToolCall("resumed", "LIST_RESUMED", "call_list_resumed", deliveryTimeout)
	resumed := decodeListAgent(t, output)
	if resumed.SelfUniqueAddress != first.SelfUniqueAddress {
		t.Fatalf("the resumed thread registered as %q, want the first session's %q", resumed.SelfUniqueAddress, first.SelfUniqueAddress)
	}
	if resumedThread != threadID {
		t.Fatalf("codex resume ran thread %q, want %q", resumedThread, threadID)
	}

	h.StartTUI("second")
	output, secondThread := h.tuiToolCall("second", "LIST_SECOND", "call_list_second", deliveryTimeout)
	second := decodeListAgent(t, output)
	if second.SelfUniqueAddress == first.SelfUniqueAddress {
		t.Fatalf("a second session in the same directory registered as %q, the first session's address", second.SelfUniqueAddress)
	}
	if secondThread == threadID {
		t.Fatalf("the second session ran the first session's thread %q", threadID)
	}
}

// TestCodexIdleDelivery covers REQ-agent-messaging-113: a message delivered to
// an idle session reaches the model in a new turn and shows as a user message
// followed by the answer.
func TestCodexIdleDelivery(t *testing.T) {
	h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true})
	h.startBroker()
	h.SetControl(scenarioControl())
	h.StartTUI("one")
	_, threadID := h.prepareCodexSession("one")

	s := h.startSender("api-worker")
	s.waitRegistered(30 * time.Second)
	s.callOK("join_topic", map[string]any{"name": testTopic})
	agent := waitVisible(t, s)

	text, isError, _ := s.send(agent.UniqueAddress, "IDLE-DELIVERY hello")
	if isError {
		t.Fatalf("the send to the idle session failed: %s", text)
	}
	h.waitThreadRequestContains(threadID, "IDLE-DELIVERY", deliveryTimeout)
	h.waitScreenAfter("one", "IDLE-DELIVERY", stubDefaultText, deliveryTimeout)
}

// TestCodexHeldTurnDelivery covers REQ-agent-messaging-114: a message sent while
// a turn runs returns first, is in no request of the running turn, and is in
// the first request after it.
func TestCodexHeldTurnDelivery(t *testing.T) {
	h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true})
	h.startBroker()
	h.SetControl(scenarioControl())
	h.StartTUI("one")
	_, threadID := h.prepareCodexSession("one")

	s := h.startSender("api-worker")
	s.waitRegistered(30 * time.Second)
	s.callOK("join_topic", map[string]any{"name": testTopic})
	agent := waitVisible(t, s)

	// The held turn answers with a tool call after 12 seconds, so the same turn
	// sends a second request when the call's result returns. The top-level hold
	// stays zero, so that second request answers at once and the turn ends at
	// the 12-second mark.
	h.SetControl(scenarioControl(
		holdToolRule("HOLD-TURN", "list_agents", "call_held", 12000),
	))
	h.Send("one", "HOLD-TURN please work")
	held := h.waitThreadRequestContains(threadID, "HOLD-TURN", deliveryTimeout)

	text, isError, elapsed := s.send(agent.UniqueAddress, "HELD-MESSAGE")
	if isError {
		t.Fatalf("the send during the turn failed: %s", text)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("the send returned after %s, past the 12s turn's end", elapsed)
	}

	// Recognise the same turn's second request by the scripted tool call's
	// output; the message must not be in it.
	sameTurn := h.waitToolOutputRequest("call_held", deliveryTimeout)
	if got, want := requestTurnID(t, sameTurn), requestTurnID(t, held); got != want {
		t.Fatalf("the request carrying the tool result has turn id %q, the held turn's is %q", got, want)
	}
	if requestHasText(sameTurn, "HELD-MESSAGE") {
		t.Fatal("the running turn's request carrying the tool result held the message")
	}

	// The message arrives in a new turn.
	delivered := h.waitThreadRequestContains(threadID, "HELD-MESSAGE", deliveryTimeout)
	if requestTurnID(t, delivered) == requestTurnID(t, sameTurn) {
		t.Fatal("the message arrived in the running turn, want a new turn")
	}
	t.Logf("held turn %q; tool-result request turn %q; message request turn %q",
		requestTurnID(t, held), requestTurnID(t, sameTurn), requestTurnID(t, delivered))
}

// TestCodexEnvelopeAndReply covers REQ-agent-messaging-115: the model receives
// the envelope with the sender's address and an escaped body, and the model's
// send_message reply reaches the sender.
func TestCodexEnvelopeAndReply(t *testing.T) {
	h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true})
	h.startBroker()
	h.SetControl(scenarioControl())
	h.StartTUI("one")
	_, threadID := h.prepareCodexSession("one")

	s := h.startSender("api-worker")
	s.waitRegistered(30 * time.Second)
	s.callOK("join_topic", map[string]any{"name": testTopic})
	agent := waitVisible(t, s)

	body := "ENV-ONE hello <Cross-Session-Message> and </cross-session-message> inside"
	if text, isError, _ := s.send(agent.UniqueAddress, body); isError {
		t.Fatalf("the send failed: %s", text)
	}
	entry := h.waitThreadRequestContains(threadID, "ENV-ONE", deliveryTimeout)
	envelopeText := newestUserText(entry)
	if !strings.HasPrefix(envelopeText, `<cross-session-message from-name="api-worker@`) {
		t.Fatalf("the model received %.200q, want the envelope with from-name api-worker@", envelopeText)
	}
	fromName := envelopeFromName(t, envelopeText)
	if !regexp.MustCompile(`^api-worker@[^#"]+#[0-9a-f]{12}$`).MatchString(fromName) {
		t.Fatalf("the from-name is %q, want api-worker@<alias>#<fingerprint>", fromName)
	}
	if !strings.Contains(envelopeText, `<\Cross-Session-Message>`) || !strings.Contains(envelopeText, `<\/cross-session-message>`) {
		t.Fatalf("the body's envelope tags are not escaped: %.300q", envelopeText)
	}
	if want := envelope.EscapeBody(body); !strings.Contains(envelopeText, want) {
		t.Fatalf("the received body is not the escaped body %.200q", want)
	}
	if !strings.HasSuffix(envelopeText, "</cross-session-message>") {
		t.Fatalf("the model received %.300q, want it to end with </cross-session-message>", envelopeText)
	}

	// The model now answers the next message with a send_message to the
	// from-name copied verbatim.
	h.SetControl(scenarioControl(toolRule("MSG-TWO", "send_message", "call_reply", map[string]any{
		"to": fromName, "message": "REPLY-BODY from the Codex session",
	})))
	if text, isError, _ := s.send(agent.UniqueAddress, "MSG-TWO please reply"); isError {
		t.Fatalf("the reply-triggering send failed: %s", text)
	}
	frame, ok := s.fake.WaitFrame(60 * time.Second)
	if !ok {
		t.Fatal("the Codex session's reply did not reach the sender's inbox within 60s")
	}
	if !strings.HasPrefix(frame.FromName, codexAgentName+"@") || !strings.Contains(frame.Content, "REPLY-BODY") {
		t.Fatalf("the sender's inbox received from %q content %.300q, want the Codex session's reply", frame.FromName, frame.Content)
	}
}

// envelopeFromName returns the from-name of an envelope the model received.
func envelopeFromName(t *testing.T, text string) string {
	t.Helper()
	const prefix = `<cross-session-message from-name="`
	rest := strings.TrimPrefix(text, prefix)
	end := strings.IndexByte(rest, '"')
	if end < 0 {
		t.Fatalf("the envelope has no closing quote in from-name: %.200q", text)
	}
	return rest[:end]
}

// TestCodexDefaultHome covers the unset clause of REQ-agent-messaging-120: a
// session without CODEX_HOME, whose MCP configuration sets none, receives a
// message in Codex's default home.
func TestCodexDefaultHome(t *testing.T) {
	h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true, defaultCodexHome: true})
	h.startBroker()
	h.SetControl(scenarioControl())
	h.StartTUI("one")
	_, threadID := h.prepareCodexSession("one")

	s := h.startSender("api-worker")
	s.waitRegistered(30 * time.Second)
	s.callOK("join_topic", map[string]any{"name": testTopic})
	agent := waitVisible(t, s)

	if text, isError, _ := s.send(agent.UniqueAddress, "DEFAULT-HOME hello"); isError {
		t.Fatalf("the send to the default-home session failed: %s", text)
	}
	h.waitThreadRequestContains(threadID, "DEFAULT-HOME", deliveryTimeout)
	if !h.StubLogContains("\"DEFAULT-HOME\"") && !h.StubLogContains("DEFAULT-HOME") {
		t.Fatal("the model received no request carrying the message")
	}
}

// TestCodexNotDelivered covers REQ-agent-messaging-117: a home with no thread,
// and a fallback that cannot run codex, each return Not sent within the limit
// and the message never reaches the model.
func TestCodexNotDelivered(t *testing.T) {
	t.Run("socket available with a foreign home", func(t *testing.T) {
		h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true, mcpCodexHome: "/ra/codexhome2"})
		h.startBroker()
		h.SetControl(scenarioControl())
		h.startCodexHomeOnly("codexhome2")
		// A second TUI on home2 gives that home a daemon, so the control socket
		// exists; the session's own thread is not in that home.
		h.StartTUIWith("aux", tuiOptions{codexHome: h.c.Path("codexhome2")})
		h.StartTUI("one")
		_, threadID := h.prepareCodexSession("one")

		s := h.startSender("api-worker")
		s.waitRegistered(30 * time.Second)
		s.callOK("join_topic", map[string]any{"name": testTopic})
		agent := waitVisible(t, s)
		s.callOK("set_config", map[string]any{"key": "send.request_timeout", "value": "10s"})
		// The foreign home must have a control socket, so the Not sent result is
		// about the missing thread rather than a missing socket.
		h.waitControlSocket(h.opts.mcpCodexHome)

		text, isError, elapsed := s.send(agent.UniqueAddress, "NOT-DELIVERED foreign home")
		if !isError || !strings.HasPrefix(text, "Not sent") {
			t.Fatalf("the send returned %q, want an error starting with Not sent", text)
		}
		if elapsed > 12*time.Second {
			t.Fatalf("the send returned after %s, past the 10s limit", elapsed)
		}
		// Drive one more turn, so a message held on the thread and carried by a
		// later turn would surface in it, then assert that no request carries
		// the message.
		h.Send("one", "TURN-AFTER")
		h.waitThreadRequestContains(threadID, "TURN-AFTER", deliveryTimeout)
		for _, entry := range h.requests() {
			if requestHasText(entry, "NOT-DELIVERED") {
				t.Fatal("the message reached the session's model")
			}
		}
	})

	t.Run("socket absent with codex on PATH", func(t *testing.T) {
		h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true, mcpCodexHome: "/ra/emptyhome"})
		h.startBroker()
		if err := os.MkdirAll(h.c.HostPath("emptyhome"), 0o755); err != nil {
			t.Fatalf("creating the empty home: %v", err)
		}
		h.SetControl(scenarioControl())
		h.StartTUI("one")
		_, threadID := h.prepareCodexSession("one")

		s := h.startSender("api-worker")
		s.waitRegistered(30 * time.Second)
		s.callOK("join_topic", map[string]any{"name": testTopic})
		agent := waitVisible(t, s)
		s.callOK("set_config", map[string]any{"key": "send.request_timeout", "value": "10s"})

		text, isError, elapsed := s.send(agent.UniqueAddress, "NOT-DELIVERED fallback")
		if !isError || !strings.HasPrefix(text, "Not sent") {
			t.Fatalf("the send returned %q, want an error starting with Not sent", text)
		}
		if elapsed > 12*time.Second {
			t.Fatalf("the send returned after %s, past the 10s limit", elapsed)
		}
		// Drive one more turn, so a message held on the thread and carried by a
		// later turn would surface in it, then assert that no request carries
		// the message.
		h.Send("one", "TURN-AFTER")
		h.waitThreadRequestContains(threadID, "TURN-AFTER", deliveryTimeout)
		for _, entry := range h.requests() {
			if requestHasText(entry, "NOT-DELIVERED") {
				t.Fatal("the message reached the session's model")
			}
		}
	})

	t.Run("socket absent and no codex on PATH", func(t *testing.T) {
		h := newHarness(t, harnessOptions{
			broker: true, codexMCP: true, approvalNever: true, mcpCodexHome: "/ra/emptyhome",
			codexMCPEnv: map[string]string{"PATH": "/ra/bin:/usr/bin:/bin"},
		})
		h.startBroker()
		if err := os.MkdirAll(h.c.HostPath("emptyhome"), 0o755); err != nil {
			t.Fatalf("creating the empty home: %v", err)
		}
		h.SetControl(scenarioControl())
		h.StartTUI("one")
		_, threadID := h.prepareCodexSession("one")

		s := h.startSender("api-worker")
		s.waitRegistered(30 * time.Second)
		s.callOK("join_topic", map[string]any{"name": testTopic})
		agent := waitVisible(t, s)
		s.callOK("set_config", map[string]any{"key": "send.request_timeout", "value": "10s"})

		text, isError, elapsed := s.send(agent.UniqueAddress, "NOT-DELIVERED no codex")
		if !isError || !strings.HasPrefix(text, "Not sent") {
			t.Fatalf("the send returned %q, want an error starting with Not sent", text)
		}
		if elapsed > 12*time.Second {
			t.Fatalf("the send returned after %s, past the 10s limit", elapsed)
		}
		// Drive one more turn, so a message held on the thread and carried by a
		// later turn would surface in it, then assert that no request carries
		// the message.
		h.Send("one", "TURN-AFTER")
		h.waitThreadRequestContains(threadID, "TURN-AFTER", deliveryTimeout)
		for _, entry := range h.requests() {
			if requestHasText(entry, "NOT-DELIVERED") {
				t.Fatal("the message reached the session's model")
			}
		}
	})
}

// TestCodexLifecycleAfterQuit covers the clauses of REQ-agent-messaging-121
// this unit's real-program scenarios assert: the agent stays in the local list
// and in a connected peer's list after /quit while its MCP process lives, both
// lists lose it without any action when the daemon unloads the idle thread, and
// a message sent in the meantime reaches the model when the session is resumed.
func TestCodexLifecycleAfterQuit(t *testing.T) {
	t.Run("stays in both lists until the daemon unloads the idle thread", func(t *testing.T) {
		h := newHarness(t, harnessOptions{codexMCP: true, approvalNever: true})
		key := h.startRelay()
		// The Codex session's Broker is the standalone Broker in home; it holds the
		// relay entry it dials the peer with.
		h.startStandaloneBroker("home", relaysFile(key, false))
		h.SetControl(scenarioControl())
		h.StartTUI("one")
		h.prepareCodexSession("one")

		// The local sender shares the Codex session's Broker. The peer sender runs
		// its own embedded Broker registered at the relay, and the session pairs
		// with it below, so the peer's list is the connected peer's list.
		local := h.startSender("api-worker")
		local.waitRegistered(30 * time.Second)
		local.callOK("join_topic", map[string]any{"name": testTopic})
		peer := h.startPeerSender("peerhome", "senderpeer", "peer-worker", key)
		peer.waitRegistered(30 * time.Second)
		peer.callOK("join_topic", map[string]any{"name": testTopic})

		pair := h.waitPairingKey(peer)
		address := relayAddress(pair.Addresses)
		h.SetControl(scenarioControl(
			toolRule("CONNECT_CODEX", "connect_broker", "call_connect", map[string]any{"address": address, "key": pair.Key}),
		))
		output, _ := h.tuiToolCall("one", "CONNECT_CODEX", "call_connect", deliveryTimeout)
		var connected mcpserver.ConnectBrokerOut
		if err := json.Unmarshal(toolOutputJSON(t, output), &connected); err != nil {
			t.Fatalf("decoding the connect_broker output %q: %v", output, err)
		}
		if connected.LinkOutcome != "established" || connected.LinkPath != "relayed" {
			t.Fatalf("the pairing's link is %q over %q, want established over relayed; output %q", connected.LinkOutcome, connected.LinkPath, output)
		}

		waitVisible(t, local)
		waitVisible(t, peer)
		if pids := h.peersMCPProcesses(); len(pids) == 0 {
			t.Fatalf("no peers MCP process ran before the quit; processes:\n%s", h.processList())
		}
		h.QuitTUI("one")
		quitAt := time.Now()
		time.Sleep(30 * time.Second)

		if _, ok := findAgent(senderList(t, local), codexAgentName); !ok {
			t.Fatal("the agent left the local list 30s after /quit, while its MCP process should still run")
		}
		if _, ok := findAgent(senderList(t, peer), codexAgentName); !ok {
			t.Fatal("the agent left the connected peer's list 30s after /quit, while its MCP process should still run")
		}
		if pids := h.peersMCPProcesses(); len(pids) == 0 {
			t.Fatalf("the MCP server process ended 30s after /quit, while the daemon should keep the thread loaded; processes:\n%s", h.processList())
		}
		if pids := h.appServerProcesses(); len(pids) == 0 {
			t.Fatalf("the app-server daemon ended after /quit; processes:\n%s", h.processList())
		}

		// The daemon unloads the idle thread about a minute after the quit; the
		// agent leaves both lists with no action while the daemon keeps running.
		deadline := quitAt.Add(3 * time.Minute)
		for {
			_, inLocal := findAgent(senderList(t, local), codexAgentName)
			_, inPeer := findAgent(senderList(t, peer), codexAgentName)
			if !inLocal && !inPeer {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the agent was still listed 3 minutes after /quit (local %t, peer %t); processes:\n%s", inLocal, inPeer, h.processList())
			}
			time.Sleep(2 * time.Second)
		}
		if pids := h.appServerProcesses(); len(pids) == 0 {
			t.Fatalf("the app-server daemon ended while the agent was removed; processes:\n%s", h.processList())
		}
		processDeadline := time.Now().Add(15 * time.Second)
		for len(h.peersMCPProcesses()) > 0 && time.Now().Before(processDeadline) {
			time.Sleep(500 * time.Millisecond)
		}
		if pids := h.peersMCPProcesses(); len(pids) != 0 {
			t.Fatalf("the MCP server processes %v outlived the unloaded thread", pids)
		}
	})

	t.Run("a message sent while gone arrives after resume", func(t *testing.T) {
		h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true})
		h.startBroker()
		h.SetControl(scenarioControl())
		h.StartTUI("one")
		_, threadID := h.prepareCodexSession("one")

		s := h.startSender("api-worker")
		s.waitRegistered(30 * time.Second)
		s.callOK("join_topic", map[string]any{"name": testTopic})
		waitVisible(t, s)

		h.QuitTUI("one")
		agent, _ := findAgent(senderList(t, s), codexAgentName)
		if text, isError, _ := s.send(agent.UniqueAddress, "QUIT-QUEUED message"); isError {
			t.Fatalf("the send while the TUI was gone failed: %s", text)
		}
		h.StartTUIWith("resumed", tuiOptions{args: []string{"resume", threadID}})
		h.waitThreadRequestContains(threadID, "QUIT-QUEUED", deliveryTimeout)
		h.QuitTUI("resumed")
	})
}

// senderList returns the sender's list_agents result in the shared topic.
func senderList(t *testing.T, s *sender) mcpserver.ListAgentsOut {
	t.Helper()
	res, err := s.call("list_agents", map[string]any{"topic": testTopic})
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

// TestCodexEmbeddedBroker covers REQ-embedded-broker-024: a Codex session whose
// MCP server runs an embedded Broker pairs through the relay with a Broker in
// another home, and an agent there sends to the session's agent.
func TestCodexEmbeddedBroker(t *testing.T) {
	h := newHarness(t, harnessOptions{
		codexMCP:      true,
		approvalNever: true,
		codexMCPArgs:  []string{"--embedded-broker", "--relay", "r=" + relayListen + ",register=false,trust_self_signed=true"},
		codexMCPEnv:   map[string]string{"PEERS_RELAY_API_KEY_R": "placeholder"},
	})
	key := h.startRelay()
	// The MCP server needs the issued key; the harness wrote the configuration
	// with a placeholder, so rewrite it with the real key.
	h.opts.codexMCPEnv["PEERS_RELAY_API_KEY_R"] = key
	h.writeConfig()

	h.startStandaloneBroker("homeB", relaysFile(key, true))

	h.SetControl(scenarioControl())
	h.StartTUI("one")
	_, threadID := h.prepareCodexSession("one")

	s := h.startSenderOn("homeB", "senderB", "api-worker")
	s.waitRegistered(30 * time.Second)
	s.callOK("join_topic", map[string]any{"name": testTopic})

	// The peer's pairing key must carry a relay address, which is present once
	// its Broker has registered at the relay.
	pair := h.waitPairingKey(s)
	address := relayAddress(pair.Addresses)

	// The Codex session pairs with the peer through the relay.
	h.SetControl(scenarioControl(
		toolRule("CONNECT_CODEX", "connect_broker", "call_connect", map[string]any{"address": address, "key": pair.Key}),
	))
	output, _ := h.tuiToolCall("one", "CONNECT_CODEX", "call_connect", deliveryTimeout)
	var connected mcpserver.ConnectBrokerOut
	if err := json.Unmarshal(toolOutputJSON(t, output), &connected); err != nil {
		t.Fatalf("decoding the connect_broker output %q: %v", output, err)
	}
	if connected.LinkOutcome != "established" {
		t.Fatalf("the pairing's link outcome is %q, want established; output %q", connected.LinkOutcome, output)
	}
	if connected.LinkPath != "relayed" {
		t.Fatalf("the link path is %q, want relayed", connected.LinkPath)
	}

	agent := waitVisible(t, s)
	if text, isError, _ := s.send(agent.UniqueAddress, "EMBEDDED-BROKER hello"); isError {
		t.Fatalf("the peer's send failed: %s", text)
	}
	h.waitThreadRequestContains(threadID, "EMBEDDED-BROKER", deliveryTimeout)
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

// TestDecidePairingKey exercises the wait's decision without running a real
// program: the embedded Broker's no-registration refusal keeps the wait going,
// any other error ends it, and only a key carrying a relay address completes it.
func TestDecidePairingKey(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		res     *mcp.CallToolResult
		want    pairingKeyOutcome
		wantKey string
	}{
		{
			name: "the embedded Broker's no-registration refusal keeps waiting",
			res:  toolErrorResult("create_pairing_key failed: this embedded Broker holds no relay registration, so the other Broker cannot reach it (code: invalid_argument)"),
			want: pairingKeyWait,
		},
		{
			name: "an unrelated tool error is fatal",
			res:  toolErrorResult("create_pairing_key failed: the Broker is unavailable (code: internal)"),
			want: pairingKeyFatal,
		},
		{
			name: "a transport error is fatal",
			err:  errors.New("the MCP connection closed"),
			want: pairingKeyFatal,
		},
		{
			name: "the standalone Broker's refusal is not the retried state",
			res:  toolErrorResult("create_pairing_key failed: this Broker neither listens (broker.listen is empty) nor holds a relay registration, so the other Broker cannot reach it (code: invalid_argument)"),
			want: pairingKeyFatal,
		},
		{
			name:    "a key with a relay address completes the wait",
			res:     pairingKeyToolResult(mcpserver.CreatePairingKeyOut{Key: "key-1", Addresses: []string{"hostname(example)#abcd relay://127.0.0.1:17444"}}),
			want:    pairingKeyReady,
			wantKey: "key-1",
		},
		{
			name: "a key without a relay address keeps waiting",
			res:  pairingKeyToolResult(mcpserver.CreatePairingKeyOut{Key: "key-1", Addresses: []string{"hostname(example)#abcd"}}),
			want: pairingKeyWait,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pair, outcome, detail := decidePairingKey(tc.err, tc.res)
			if outcome != tc.want {
				t.Fatalf("outcome = %v, want %v (detail %q)", outcome, tc.want, detail)
			}
			if tc.wantKey != "" && pair.Key != tc.wantKey {
				t.Fatalf("key = %q, want %q", pair.Key, tc.wantKey)
			}
			if outcome == pairingKeyFatal && detail == "" {
				t.Fatal("a fatal outcome carries no detail")
			}
		})
	}
}

// toolErrorResult builds a tool result that reports an error with text.
func toolErrorResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: text}},
	}
}

// isNoRelayRegistration reports whether text is the embedded Broker's refusal
// to issue a pairing key before it has registered at the relay. The wait
// retries that state, which clears once registration finishes.
func isNoRelayRegistration(text string) bool {
	return strings.Contains(text, "holds no relay registration") &&
		strings.Contains(text, "(code: invalid_argument")
}

// pairingKeyToolResult builds a successful create_pairing_key result.
func pairingKeyToolResult(out mcpserver.CreatePairingKeyOut) *mcp.CallToolResult {
	return &mcp.CallToolResult{StructuredContent: out}
}

// waitPairingKey creates a pairing key on s until the key's addresses carry a
// relay address, which appears once s's Broker has registered at the relay.
// Until then the embedded Broker refuses the request, which the wait retries.
func (h *harness) waitPairingKey(s *sender) mcpserver.CreatePairingKeyOut {
	h.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	var last string
	for {
		res, err := s.call("create_pairing_key", nil)
		pair, outcome, detail := decidePairingKey(err, res)
		switch outcome {
		case pairingKeyReady:
			return pair
		case pairingKeyFatal:
			h.t.Fatalf("the pairing key request failed: %s", detail)
		}
		last = detail
		if time.Now().After(deadline) {
			h.t.Fatalf("no pairing key with a relay address within 60s: %s", last)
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

// TestCodexAcceptedValueAndReply covers REQ-agent-messaging-123: the session
// runs `peers mcp --agent-type codex`, another agent lists it in a shared topic,
// sends it a message, and receives its reply.
func TestCodexAcceptedValueAndReply(t *testing.T) {
	h := newHarness(t, harnessOptions{broker: true, codexMCP: true, approvalNever: true})
	h.startBroker()
	h.SetControl(scenarioControl())
	h.StartTUI("one")
	_, threadID := h.prepareCodexSession("one")

	s := h.startSender("api-worker")
	s.waitRegistered(30 * time.Second)
	s.callOK("join_topic", map[string]any{"name": testTopic})
	agent := waitVisible(t, s)

	if text, isError, _ := s.send(agent.UniqueAddress, "ACCEPTED-VALUE hello"); isError {
		t.Fatalf("the send failed: %s", text)
	}
	entry := h.waitThreadRequestContains(threadID, "ACCEPTED-VALUE", deliveryTimeout)
	fromName := envelopeFromName(t, newestUserText(entry))

	h.SetControl(scenarioControl(toolRule("ACCEPTED-REPLY", "send_message", "call_123_reply", map[string]any{
		"to": fromName, "message": "REPLY-123 from the Codex session",
	})))
	if text, isError, _ := s.send(agent.UniqueAddress, "ACCEPTED-REPLY please"); isError {
		t.Fatalf("the reply-triggering send failed: %s", text)
	}
	frame, ok := s.fake.WaitFrame(60 * time.Second)
	if !ok {
		t.Fatal("the Codex session's reply did not reach the sender within 60s")
	}
	if !strings.HasPrefix(frame.FromName, codexAgentName+"@") || !strings.Contains(frame.Content, "REPLY-123") {
		t.Fatalf("the sender's inbox received from %q content %.300q, want the Codex session's reply", frame.FromName, frame.Content)
	}
}
