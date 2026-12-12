//go:build realagent

package realagent

import (
	"strings"
	"testing"
	"time"
)

// TestClaudeLifecycle covers REQ-agent-messaging-012 and 089 with a session
// whose Broker pairs with a peer through a relay: both lists show the session;
// killing the adapter by its recorded pid removes the agent from the local list
// within 5 s and from the peer's within 30 s; a send to it then returns Not sent
// within the send timeout; the session keeps running with its claude process
// alive, and the message does not appear in it, for the next 15 s; and /exit on
// a fresh session ends its adapter and removes it from both lists within 10 s.
func TestClaudeLifecycle(t *testing.T) {
	const name = "claude-lifecycle-one"
	h := newClaudeHarness(t, claudeOptions{
		peerMCP:        true,
		broker:         true,
		relay:          true,
		topics:         []string{claudeScenarioTopic},
		env:            map[string]string{"ENABLE_TOOL_SEARCH": "false"},
		allowPeerTools: true,
		agentName:      name,
	})
	h.StartClaude("one")
	record := h.waitSessionRecord("one")

	// The local sender shares the session's Broker; the peer sender runs an
	// embedded Broker registered at the relay.
	local := h.startPeerSender(claudeScenarioTopic)
	localAgent := waitAgentVisible(t, local, record.Name)
	peer := h.startRelayPeer("peerhome", "peersender", "peer-worker", claudeScenarioTopic)
	pair := peer.waitPairingKey()
	address := relayAddress(pair.Addresses)
	if address == "" {
		t.Fatalf("the peer's pairing key carries no relay address: %v", pair.Addresses)
	}
	h.SetControl(claudeControl(stubDefaultText, "STUB-REPLY-AFTER-TOOL",
		toolRule("CLAUDE-CONNECT-PEER", "connect_broker", "call_connect",
			map[string]any{"address": address, "key": pair.Key})))
	before := len(h.stubRequests())
	h.Send("one", "CLAUDE-CONNECT-PEER please")
	connectEntry := h.waitModelRequestWithToolResultForAfter(before, "mcp__peer__connect_broker", 90*time.Second)
	doc, ok := newestToolResultJSON(requestBody(connectEntry))
	if !ok {
		t.Fatalf("the connect_broker result is not a JSON object; body:\n%s", mustJSON(requestBody(connectEntry)))
	}
	if outcome, _ := doc["link_outcome"].(string); outcome != "established" {
		t.Fatalf("the connect_broker result reports link_outcome %q, want established; body:\n%s", outcome, mustJSON(requestBody(connectEntry)))
	}
	waitAgentVisible(t, peer, record.Name)
	if _, ok := findAgent(senderAgents(t, local, claudeScenarioTopic), record.Name); !ok {
		t.Fatal("the local list does not show the session")
	}
	peerAgent, ok := findAgent(senderAgents(t, peer, claudeScenarioTopic), record.Name)
	if !ok {
		t.Fatal("the peer's list does not show the session")
	}
	t.Logf("PROBE lifecycle_local_agent = %s", mustJSON(localAgent))
	t.Logf("PROBE lifecycle_peer_agent = %s", mustJSON(peerAgent))

	pids := h.sessionAdapterPIDs()
	if len(pids) != 1 {
		t.Fatalf("the session runs %d adapters, want one; processes:\n%s", len(pids), h.processListForProbe())
	}
	killed := pids[0]
	localAbsence := h.observeAbsence(local, claudeScenarioTopic, record.Name)
	peerAbsence := h.observeAbsence(peer, claudeScenarioTopic, record.Name)
	t.Cleanup(localAbsence.stopPolling)
	t.Cleanup(peerAbsence.stopPolling)

	killAt := time.Now()
	h.killProcess(killed)
	waitProbe(t, 10*time.Second, "the local list to lose the session", func() bool {
		absent, _ := localAbsence.snapshot()
		return !absent.IsZero()
	})
	localLeft, localGap := localAbsence.snapshot()
	localMS := sinceMillis(killAt, localLeft)
	if localMS < 0 || localMS > 5000 {
		t.Fatalf("the agent left the local list %d ms after the kill; want within 5000 ms", localMS)
	}
	waitProbe(t, 40*time.Second, "the peer's list to lose the session", func() bool {
		absent, _ := peerAbsence.snapshot()
		return !absent.IsZero()
	})
	peerLeft, peerGap := peerAbsence.snapshot()
	peerMS := sinceMillis(killAt, peerLeft)
	if peerMS < 0 || peerMS > 30000 {
		t.Fatalf("the agent left the peer's list %d ms after the kill; want within 30000 ms", peerMS)
	}
	localAbsence.stopPolling()
	peerAbsence.stopPolling()
	t.Logf("PROBE lifecycle_killed_pid = %q", killed)
	t.Logf("PROBE lifecycle_local_absent_ms = %d", localMS)
	t.Logf("PROBE lifecycle_local_list_poll_gap_max_ms = %d", localGap.Milliseconds())
	t.Logf("PROBE lifecycle_peer_absent_ms = %d", peerMS)
	t.Logf("PROBE lifecycle_peer_list_poll_gap_max_ms = %d", peerGap.Milliseconds())

	// The session keeps running: the sent message must not end it, so its tmux
	// session and claude process are both alive before the next send.
	h.requireClaudeSessionAlive("one", record.PID, "before the send after the kill")

	// A send to the gone agent returns Not sent within the send timeout, and the
	// message never reaches the running session (REQ-agent-messaging-089).
	const afterKillMarker = "CLAUDE-LIFECYCLE-AFTER-KILL"
	sendBefore := len(h.stubRequests())
	local.callOK("set_config", map[string]any{"key": "send.request_timeout", "value": "10s"})
	text, isError, elapsed := local.send(localAgent.UniqueAddress, afterKillMarker)
	if !isError || !strings.HasPrefix(text, "Not sent") {
		t.Fatalf("the send to the gone agent returned %q (error %t), want Not sent", text, isError)
	}
	if elapsed > 12*time.Second {
		t.Fatalf("the send returned after %s, past the 10s send timeout", elapsed)
	}
	t.Logf("PROBE lifecycle_send_after_kill = %q (took %s)", text, elapsed)

	// The session keeps running, the agent does not reappear and no adapter
	// restarts for the next 15 s.
	reappearDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(reappearDeadline) {
		h.requireClaudeSessionAlive("one", record.PID, "during the 15 s after the kill")
		if _, ok := findAgent(senderAgents(t, local, claudeScenarioTopic), record.Name); ok {
			t.Fatal("the agent reappeared in the local list after the kill")
		}
		if _, ok := findAgent(senderAgents(t, peer, claudeScenarioTopic), record.Name); ok {
			t.Fatal("the agent reappeared in the peer's list after the kill")
		}
		if pids := h.sessionAdapterPIDs(); len(pids) != 0 {
			t.Fatalf("Claude Code restarted the killed adapter: %v", pids)
		}
		time.Sleep(500 * time.Millisecond)
	}
	h.requireClaudeSessionAlive("one", record.PID, "at the end of the 15 s after the kill")
	// The sent message appears in no request and on no screen: the session still
	// runs, but without its adapter it must not receive it.
	if entry := h.requestAfter(sendBefore, afterKillMarker); entry != nil {
		t.Fatalf("the message sent after the kill reached a model request; body:\n%s", mustJSON(requestBody(entry)))
	}
	if screen := h.Screen("one"); strings.Contains(screen, afterKillMarker) {
		t.Fatalf("the message sent after the kill appears in the running session:\n%s", screen)
	}

	// /exit on a fresh session ends its adapter and removes it from both lists.
	const secondName = "claude-lifecycle-two"
	h.StartClaudeNamed("two", secondName)
	record2 := h.waitSessionRecord("two")
	if record2.Name != secondName {
		t.Fatalf("the second session recorded %q, want %q", record2.Name, secondName)
	}
	waitAgentVisible(t, local, record2.Name)
	waitAgentVisible(t, peer, record2.Name)
	secondPIDs := h.sessionAdapterPIDs()
	if len(secondPIDs) != 1 {
		t.Fatalf("the second session runs %d adapters, want one; processes:\n%s", len(secondPIDs), h.processListForProbe())
	}
	secondLocal := h.observeAbsence(local, claudeScenarioTopic, record2.Name)
	secondPeer := h.observeAbsence(peer, claudeScenarioTopic, record2.Name)
	t.Cleanup(secondLocal.stopPolling)
	t.Cleanup(secondPeer.stopPolling)

	enterAt, tmuxEnd, tmuxGap := h.QuitClaude("two")
	waitProbe(t, 10*time.Second, "the second session's adapter to end", func() bool {
		return len(h.sessionAdapterPIDs()) == 0
	})
	adapterGoneAt := time.Now()
	waitProbe(t, 10*time.Second, "both lists to lose the second session", func() bool {
		l, _ := secondLocal.snapshot()
		p, _ := secondPeer.snapshot()
		return !l.IsZero() && !p.IsZero()
	})
	secondLocal.stopPolling()
	secondPeer.stopPolling()
	localLeft2, _ := secondLocal.snapshot()
	peerLeft2, _ := secondPeer.snapshot()

	tmuxMS := tmuxEnd.Sub(enterAt).Milliseconds()
	adapterMS := sinceMillis(enterAt, adapterGoneAt)
	localMS2 := sinceMillis(enterAt, localLeft2)
	peerMS2 := sinceMillis(enterAt, peerLeft2)
	t.Logf("PROBE lifecycle_exit_tmux_end_ms = %d", tmuxMS)
	t.Logf("PROBE lifecycle_exit_tmux_end_poll_gap_ms = %d", tmuxGap.Milliseconds())
	t.Logf("PROBE lifecycle_exit_to_adapter_gone_ms = %d", adapterMS)
	t.Logf("PROBE lifecycle_exit_local_absent_ms = %d", localMS2)
	t.Logf("PROBE lifecycle_exit_peer_absent_ms = %d", peerMS2)
	if tmuxMS < 0 || tmuxMS > 10000 {
		t.Fatalf("tmux ended %d ms after the /exit Enter; want within 10000 ms", tmuxMS)
	}
	if adapterMS < 0 || adapterMS > 10000 {
		t.Fatalf("the adapter ended %d ms after the /exit Enter; want within 10000 ms", adapterMS)
	}
	if localMS2 < 0 || localMS2 > 10000 {
		t.Fatalf("the agent left the local list %d ms after the /exit Enter; want within 10000 ms", localMS2)
	}
	if peerMS2 < 0 || peerMS2 > 10000 {
		t.Fatalf("the agent left the peer's list %d ms after the /exit Enter; want within 10000 ms", peerMS2)
	}
}
