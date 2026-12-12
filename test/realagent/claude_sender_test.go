//go:build realagent

package realagent

import (
	"regexp"
	"strings"
	"testing"
	"time"
)

// TestClaudeSenderFields covers REQ-agent-messaging-022, 029 and 037 with a
// real receiving session: senders named a<b, ab and a 70-character name, each
// on the session's own Broker, so the same-Broker case of 029 and 037 is what
// the senders exercise. Every from-name is exactly the sender's display
// address, "#" and the fingerprint prefix its unique address ends with; the
// cleaned name's display address and from-name carry the same disambiguator, so
// the from-name differs from ab's; the long name's from-name keeps the name's
// prefix, the complete 12-character disambiguator and the @alias#fingerprint
// suffix within 64 code points and 200 bytes; and a scripted reply to each
// received from-name reaches that sender's inbox, from the session's own exact
// sender field, and no other's.
func TestClaudeSenderFields(t *testing.T) {
	const sessionName = "claude-sender-fields"
	h := newClaudeHarness(t, claudeOptions{
		peerMCP:        true,
		broker:         true,
		topics:         []string{claudeScenarioTopic},
		env:            map[string]string{"ENABLE_TOOL_SEARCH": "false"},
		allowPeerTools: true,
		agentName:      sessionName,
	})
	h.StartClaude("one")
	_, _, agent := h.waitRegisteredSession("one", claudeScenarioTopic)

	type fieldCase struct {
		key     string
		name    string
		marker  string
		answer  string
		trigger string
		reply   string
		done    string
	}
	cases := []fieldCase{
		{key: "senderA", name: "a<b", marker: "CLAUDE-FROM-CLEANED", answer: "CLAUDE-ANSWER-CLEANED",
			trigger: "CLAUDE-TRIGGER-CLEANED", reply: "CLAUDE-REPLY-CLEANED", done: "CLAUDE-DONE-CLEANED"},
		{key: "senderB", name: "ab", marker: "CLAUDE-FROM-PLAIN", answer: "CLAUDE-ANSWER-PLAIN",
			trigger: "CLAUDE-TRIGGER-PLAIN", reply: "CLAUDE-REPLY-PLAIN", done: "CLAUDE-DONE-PLAIN"},
		{key: "senderC", name: strings.Repeat("n", 70), marker: "CLAUDE-FROM-LONG", answer: "CLAUDE-ANSWER-LONG",
			trigger: "CLAUDE-TRIGGER-LONG", reply: "CLAUDE-REPLY-LONG", done: "CLAUDE-DONE-LONG"},
	}

	type captured struct {
		name     string
		sender   *sender
		fromName string
		display  string
		unique   string
	}
	var got []captured
	for _, tc := range cases {
		s := h.startSenderNamed(tc.key, tc.key, tc.name, claudeScenarioTopic, nil, nil)
		display, unique := s.selfAddresses()
		// The answer is unique to the sender, so waiting for it proves this
		// delivery's turn ended before the next send.
		h.SetControl(claudeControl(tc.answer, tc.answer))
		before := len(h.stubRequests())
		if text, isError, _ := s.send(agent.UniqueAddress, tc.marker); isError {
			t.Fatalf("the send from %q failed: %s", tc.name, text)
		}
		entry := h.waitModelRequestAfterContaining(before, tc.marker, 90*time.Second)
		_, text, _ := messageCarrying(requestBody(entry), tc.marker)
		fromName, ok := envelopeName(text)
		if !ok {
			t.Fatalf("the request carrying %s has no envelope; text:\n%s", tc.marker, text)
		}
		h.WaitScreen("one", tc.answer, 60*time.Second)
		got = append(got, captured{name: tc.name, sender: s, fromName: fromName, display: display, unique: unique})
		t.Logf("PROBE sender_fields_%s = %s", tc.key, mustJSON(map[string]any{
			"session_name":    tc.name,
			"display":         display,
			"unique":          unique,
			"from_name":       fromName,
			"from_name_runes": len([]rune(fromName)),
		}))
	}

	cleaned, plain, long := got[0], got[1], got[2]
	fullLongName := strings.Repeat("n", 70)
	for _, c := range got {
		want := senderFieldFromList(c.display, c.unique)
		if c.fromName != want {
			t.Fatalf("the from-name for session %q is %q, want the sender's display address and fingerprint %q", c.name, c.fromName, want)
		}
		if !regexp.MustCompile(`#[0-9a-f]{12}$`).MatchString(c.fromName) {
			t.Fatalf("the from-name for session %q is %q, want a 12-character fingerprint suffix", c.name, c.fromName)
		}
	}
	// The cleaned name's display address and from-name carry the same
	// six-character disambiguator (REQ-agent-messaging-029).
	cleanedDisplayRef, ok := addressDisambiguator(cleaned.display)
	if !ok || !regexp.MustCompile(`^[0-9a-f]{6}$`).MatchString(cleanedDisplayRef) {
		t.Fatalf("the a<b sender's display address %q carries no six-character disambiguator", cleaned.display)
	}
	cleanedFromRef, ok := addressDisambiguator(cleaned.fromName)
	if !ok || cleanedFromRef != cleanedDisplayRef {
		t.Fatalf("the a<b sender's display address %q (%q) and from-name %q (%q) do not share the disambiguator", cleaned.display, cleanedDisplayRef, cleaned.fromName, cleanedFromRef)
	}
	if strings.Contains(cleaned.fromName, "<") || strings.Contains(cleaned.display, "<") {
		t.Fatalf("the a<b sender's addresses keep the '<': display %q, from-name %q", cleaned.display, cleaned.fromName)
	}
	if cleaned.fromName == plain.fromName {
		t.Fatalf("a<b and ab have the same from-name %q; the cleaning's disambiguator does not separate them", cleaned.fromName)
	}
	if !strings.Contains(cleaned.unique, "a<b") {
		t.Fatalf("the a<b sender's unique address does not keep the raw name: %q", cleaned.unique)
	}
	// The long name's from-name is at most 64 code points and 200 bytes, its
	// name part is the start of the 70-character name, and it ends with the
	// display address's alias and the fingerprint prefix (REQ-agent-messaging-037).
	if runes := len([]rune(long.fromName)); runes > 64 {
		t.Fatalf("the from-name for the 70-character sender is %d runes, want at most 64: %q", runes, long.fromName)
	}
	if len(long.fromName) > 200 {
		t.Fatalf("the from-name for the 70-character sender is %d bytes, want at most 200: %q", len(long.fromName), long.fromName)
	}
	longRef, ok := addressDisambiguator(long.fromName)
	if !ok || !regexp.MustCompile(`^[0-9a-f]{12}$`).MatchString(longRef) {
		t.Fatalf("the long sender's from-name %q does not keep a 12-character disambiguator", long.fromName)
	}
	displayRef, ok := addressDisambiguator(long.display)
	if !ok || displayRef != longRef {
		t.Fatalf("the long sender's display address %q (%q) and from-name %q (%q) do not share the complete disambiguator", long.display, displayRef, long.fromName, longRef)
	}
	nameEnd := strings.LastIndex(long.fromName, " [")
	if nameEnd <= 0 || !strings.HasPrefix(fullLongName, long.fromName[:nameEnd]) {
		t.Fatalf("the long sender's from-name %q does not start with a prefix of the 70-character name", long.fromName)
	}
	alias := long.display[strings.LastIndexByte(long.display, '@')+1:]
	fingerprint := long.unique[strings.LastIndexByte(long.unique, '@')+1:]
	if !strings.HasSuffix(long.fromName, "@"+alias+"#"+fingerprint) {
		t.Fatalf("the long sender's from-name %q does not end with @%s#%s", long.fromName, alias, fingerprint)
	}
	if strings.Contains(long.display, fullLongName) {
		t.Fatalf("the long sender's display address was not shortened: %q", long.display)
	}
	if !strings.Contains(long.unique, fullLongName) {
		t.Fatalf("the long sender's unique address does not keep all 70 n's: %q", long.unique)
	}

	// A scripted send_message to each received from-name reaches that sender,
	// and the frame carries the session's own exact sender field.
	wantReplyFrom := senderFieldFromList(agent.Address, agent.UniqueAddress)
	for i, tc := range cases {
		c := got[i]
		h.SetControl(claudeControl(tc.done, tc.done,
			toolRule(tc.trigger, "send_message", "call_"+tc.key, map[string]any{
				"to": c.fromName, "message": tc.reply,
			})))
		before := len(h.stubRequests())
		if text, isError, _ := c.sender.send(agent.UniqueAddress, tc.trigger); isError {
			t.Fatalf("the reply-triggering send from %q failed: %s", tc.name, text)
		}
		h.waitModelRequestWithToolResultForAfter(before, "mcp__peer__send_message", 90*time.Second)
		h.WaitScreen("one", tc.done, 60*time.Second)
		frame, ok := c.sender.fake.WaitFrame(60 * time.Second)
		if !ok {
			t.Fatalf("the reply to %q did not reach that sender's inbox within 60s", tc.key)
		}
		if !strings.Contains(frame.Content, tc.reply) {
			t.Fatalf("the sender %q received content %.300q, want the reply %q", tc.key, frame.Content, tc.reply)
		}
		if frame.FromName != wantReplyFrom {
			t.Fatalf("the reply to %q came from %q, want the session's sender field %q", tc.key, frame.FromName, wantReplyFrom)
		}
		if !regexp.MustCompile(`#[0-9a-f]{12}$`).MatchString(frame.FromName) {
			t.Fatalf("the reply to %q came from %q, want a 12-character fingerprint suffix", tc.key, frame.FromName)
		}
	}

	// No sender received another sender's reply.
	for i, c := range got {
		for _, frame := range c.sender.fake.Frames() {
			for j, tc := range cases {
				if i == j {
					continue
				}
				if strings.Contains(frame.Content, tc.reply) {
					t.Fatalf("sender %q received the reply meant for %q: %.300q", cases[i].key, tc.key, frame.Content)
				}
			}
		}
	}
}
