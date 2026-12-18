//go:build conformance

package conformance

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/conformance/lineproto"
)

// TestConformanceMessaging runs the send, topic, listing, status, rename and
// removal scenarios.
func TestConformanceMessaging(t *testing.T) {
	forEachLanguage(t, "send-results", testSendResults)
	forEachLanguage(t, "send-errors", testSendErrors)
	forEachLanguage(t, "handler-outcomes", testHandlerOutcomes)
	forEachLanguage(t, "topic-send", testTopicSend)
	forEachLanguage(t, "listings", testListings)
	forEachLanguage(t, "sender-field", testSenderField)
	forEachLanguage(t, "status-and-rename", testStatusAndRename)
	forEachLanguage(t, "close-removes-agent", testAgentRemoval)
}

// testSendResults sends one message through each handler mode and checks the
// sender's result, the handler's message event and, where the handler answers
// late, that the dispatcher still works.
func testSendResults(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	tests := []struct {
		handler   string
		handlerMS int
		// within bounds how long the result may take, for the outcomes a
		// receiver that never reports would also produce as delivery_unknown.
		within   time.Duration
		ok       bool
		sentinel string
	}{
		{"accept", 0, 0, true, ""},
		{"refuse", 0, 0, false, "inbox_unwritable"},
		{"uncertain", 0, 4 * time.Second, false, "delivery_unknown"},
		{"slow", 2000, 0, true, ""},
		{"late", 0, 0, false, "delivery_unknown"},
		{"raise", 0, 4 * time.Second, false, "delivery_unknown"},
	}

	sender := startAgent(t, s, lang, "sender", "accept", []string{"msgs"})
	for _, tt := range tests {
		receiver := startAgentMS(t, s, lang, "receiver-"+tt.handler, tt.handler, []string{"msgs"}, tt.handlerMS)
		address := receiver.Do(lineproto.Command{Cmd: "state", ID: tt.handler + "-state"}).Address
		if address == "" {
			t.Fatalf("the %s receiver has no address", tt.handler)
		}
		text := "hi-" + tt.handler
		start := time.Now()
		result := sender.Do(lineproto.Command{Cmd: "send", ID: "send-" + tt.handler, To: address, Text: text, TimeoutMS: 20000})
		elapsed := time.Since(start)
		if result.OK != tt.ok || result.Sentinel != tt.sentinel {
			t.Errorf("a send to the %s handler = %+v, want ok %v with sentinel %q", tt.handler, result, tt.ok, tt.sentinel)
		}
		if !result.OK && !strings.HasPrefix(result.Error, tt.sentinel+": ") {
			t.Errorf("a send to the %s handler = %q, want the Broker's %s code form", tt.handler, result.Error, tt.sentinel)
		}
		receiver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == text }, 15*time.Second)
		if tt.within > 0 && elapsed > tt.within {
			t.Errorf("a send to the %s handler returned after %s, want under %s: a receiver that never reported would also answer delivery_unknown", tt.handler, elapsed, tt.within)
		}
		if tt.handler == "slow" && elapsed < 1500*time.Millisecond {
			t.Errorf("the slow handler's send returned after %s, before its handler could have run", elapsed)
		}
		if tt.handler == "late" || tt.handler == "raise" {
			// The dispatcher must still take deliveries after an answer that
			// came late or ended in a panic.
			again := "again-" + tt.handler
			sender.Do(lineproto.Command{Cmd: "send", ID: "again-" + tt.handler, To: address, Text: again, TimeoutMS: 20000})
			receiver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == again }, 10*time.Second)
		}
		receiver.Exit()
	}
	sender.Exit()
}

// testSendErrors checks that a send to a missing agent and a send to an agent
// sharing no topic are told apart.
func testSendErrors(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	alpha := startAgent(t, s, lang, "alpha", "accept", []string{"errors"})
	alphaAddress := alpha.Do(lineproto.Command{Cmd: "state", ID: "alpha-state"}).Address
	at := strings.LastIndexByte(alphaAddress, '@')
	if at < 0 {
		t.Fatalf("alpha's address %q has no Broker part", alphaAddress)
	}
	broker := alphaAddress[at+1:]

	missing := alpha.Do(lineproto.Command{Cmd: "send", ID: "send-missing", To: "nobody@" + broker, Text: "hi", TimeoutMS: 10000})
	if missing.OK || missing.Sentinel != "not_found" || !strings.HasPrefix(missing.Error, "not_found: ") {
		t.Errorf("a send to a missing agent = %+v, want not_found", missing)
	}

	invisible := startAgent(t, s, lang, "invisible", "accept", []string{"other"})
	invisibleAddress := invisible.Do(lineproto.Command{Cmd: "state", ID: "invisible-state"}).Address
	hidden := alpha.Do(lineproto.Command{Cmd: "send", ID: "send-hidden", To: invisibleAddress, Text: "hi", TimeoutMS: 10000})
	if hidden.OK || hidden.Sentinel != "not_visible" || !strings.HasPrefix(hidden.Error, "not_visible: ") {
		t.Errorf("a send to an agent sharing no topic = %+v, want not_visible", hidden)
	}
	alpha.Exit()
	invisible.Exit()
}

// testHandlerOutcomes is the Worked Example's scenario: a Go driver as the
// sender and three receivers of the tested language.
func testHandlerOutcomes(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	acc := startAgent(t, s, lang, "acc", "accept", []string{"outcomes"})
	ref := startAgent(t, s, lang, "ref", "refuse", []string{"outcomes"})
	late := startAgent(t, s, lang, "late", "late", []string{"outcomes"})

	goLang := findLanguage(registeredLanguages, "go")
	sender := s.StartDriver(goLang, driverOptions{Socket: s.mode == modeHost})
	sender.Do(lineproto.Command{Cmd: "register", ID: "sender-register", Name: "sender", StableID: "sender-1", Topics: []string{"outcomes"}, Handler: "accept"})
	sender.Do(lineproto.Command{Cmd: "wait_registered", ID: "sender-wait", TimeoutMS: 15000})
	// The registration's topic restore runs asynchronously; join explicitly so
	// the sender is a member before the first send.
	sender.Do(lineproto.Command{Cmd: "join", ID: "sender-join", Topic: "outcomes", TimeoutMS: 10000})

	for _, receiver := range []struct {
		driver   *driverHandle
		key      string
		ok       bool
		sentinel string
	}{
		{acc, "acc", true, ""},
		{ref, "ref", false, "inbox_unwritable"},
		{late, "late", false, "delivery_unknown"},
	} {
		address := receiver.driver.Do(lineproto.Command{Cmd: "state", ID: receiver.key + "-state"}).Address
		text := "hi-" + receiver.key
		result := sender.Do(lineproto.Command{Cmd: "send", ID: "send-" + receiver.key, To: address, Text: text, TimeoutMS: 20000})
		if result.OK != receiver.ok || result.Sentinel != receiver.sentinel {
			t.Errorf("the sender's result for %s = %+v, want ok %v with sentinel %q", receiver.key, result, receiver.ok, receiver.sentinel)
		}
		receiver.driver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == text }, 15*time.Second)
	}
	sender.Exit()
	acc.Exit()
	ref.Exit()
	late.Exit()
}

// testTopicSend sends to every member of a topic and checks the per-recipient
// results and that each receiver got exactly one copy.
func testTopicSend(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	sender := startAgent(t, s, lang, "sender", "accept", []string{"topic"})
	first := startAgent(t, s, lang, "first", "accept", []string{"topic"})
	second := startAgent(t, s, lang, "second", "accept", []string{"topic"})
	senderAddress := sender.Do(lineproto.Command{Cmd: "state", ID: "sender-state"}).Address
	firstUnique := first.Do(lineproto.Command{Cmd: "state", ID: "first-state"}).UniqueAddress
	secondUnique := second.Do(lineproto.Command{Cmd: "state", ID: "second-state"}).UniqueAddress

	text := "hi-topic"
	result := sender.Do(lineproto.Command{Cmd: "send_topic", ID: "send-topic", Topic: "topic", Text: text, TimeoutMS: 20000})
	if !result.OK || len(result.Results) != 2 {
		t.Fatalf("send_topic result = %+v, want ok with two recipients", result)
	}
	named := map[string]bool{}
	for _, entry := range result.Results {
		if !entry.OK || entry.Sentinel != "" {
			t.Errorf("the recipient's result = %+v, want ok", entry)
		}
		named[entry.To] = true
	}
	if !named[firstUnique] || !named[secondUnique] {
		t.Errorf("send_topic named %v, want %q and %q", result.Results, firstUnique, secondUnique)
	}
	for _, receiver := range []*driverHandle{first, second} {
		message := receiver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == text }, 15*time.Second)
		if !fromMatches(message.From, senderAddress) {
			t.Errorf("the received message came from %q, want %q with its Broker prefix", message.From, senderAddress)
		}
	}
	// One copy each: wait briefly so a duplicate delivery would show up.
	time.Sleep(500 * time.Millisecond)
	for _, receiver := range []*driverHandle{first, second} {
		if count := countMessages(receiver, text); count != 1 {
			t.Errorf("a receiver got %d copies of the message, want one", count)
		}
	}
	sender.Exit()
	first.Exit()
	second.Exit()
}

// testListings checks the agent and topic listings of two agents sharing a
// topic.
func testListings(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	alpha := startAgent(t, s, lang, "alpha", "accept", []string{"msgs"})
	beta := startAgent(t, s, lang, "beta", "accept", []string{"msgs"})
	alphaState := alpha.Do(lineproto.Command{Cmd: "state", ID: "alpha-state"})
	betaState := beta.Do(lineproto.Command{Cmd: "state", ID: "beta-state"})

	agents := alpha.Do(lineproto.Command{Cmd: "list_agents", ID: "list-agents", Topic: "msgs", TimeoutMS: 10000})
	if !agents.OK {
		t.Fatalf("list_agents = %+v, want ok", agents)
	}
	if agents.Self != alphaState.Address || agents.SelfUnique != alphaState.UniqueAddress {
		t.Errorf("list_agents reports self %q %q, want %q %q", agents.Self, agents.SelfUnique, alphaState.Address, alphaState.UniqueAddress)
	}
	found := false
	for _, entry := range agents.Agents {
		if entry.Address != betaState.Address {
			continue
		}
		found = true
		if entry.UniqueAddress != betaState.UniqueAddress {
			t.Errorf("beta's listed unique address = %q, want %q", entry.UniqueAddress, betaState.UniqueAddress)
		}
		if !contains(entry.SharedTopics, "msgs") {
			t.Errorf("beta's shared topics = %v, want msgs", entry.SharedTopics)
		}
		if entry.Account != s.accountName() {
			t.Errorf("beta's account = %q, want %q", entry.Account, s.accountName())
		}
		if entry.Status != "idle" {
			t.Errorf("the default agent's status = %q, want idle", entry.Status)
		}
	}
	if !found {
		t.Errorf("list_agents does not list %q: %+v", betaState.Address, agents.Agents)
	}

	topics := alpha.Do(lineproto.Command{Cmd: "list_topics", ID: "list-topics", TimeoutMS: 10000})
	if !topics.OK {
		t.Fatalf("list_topics = %+v, want ok", topics)
	}
	if !contains(topics.Joined, "msgs") {
		t.Errorf("list_topics joined = %v, want msgs", topics.Joined)
	}
	if len(topics.Public) != 0 {
		t.Errorf("list_topics public = %v, want none", topics.Public)
	}
	alpha.Exit()
	beta.Exit()
}

// testSenderField checks that the sender field the SDK reports in its state and
// agent listing is the sender a recipient receives, before and after a rename.
func testSenderField(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})

	sender := startAgent(t, s, lang, "sender", "accept", []string{"sender-field"})
	receiver := startAgent(t, s, lang, "receiver", "accept", []string{"sender-field"})
	state := sender.Do(lineproto.Command{Cmd: "state", ID: "sender-state"})
	if !state.OK || state.SenderField == "" {
		t.Fatalf("the sender's state = %+v, want a non-empty sender_field", state)
	}
	listing := sender.Do(lineproto.Command{Cmd: "list_agents", ID: "sender-list", Topic: "sender-field", TimeoutMS: 10000})
	if !listing.OK || listing.SelfSender != state.SenderField {
		t.Errorf("list_agents self_sender = %q, want the state's sender_field %q", listing.SelfSender, state.SenderField)
	}
	receiverAddress := receiver.Do(lineproto.Command{Cmd: "state", ID: "receiver-state"}).Address
	if receiverAddress == "" {
		t.Fatalf("the receiver has no address")
	}

	before := "before-rename"
	result := sender.Do(lineproto.Command{Cmd: "send", ID: "send-before", To: receiverAddress, Text: before, TimeoutMS: 20000})
	if !result.OK {
		t.Fatalf("send before rename = %+v, want ok", result)
	}
	message := receiver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == before }, 15*time.Second)
	if message.From != state.SenderField {
		t.Errorf("the received message came from %q, want the sender_field %q", message.From, state.SenderField)
	}

	if result := sender.Do(lineproto.Command{Cmd: "rename", ID: "rename", Name: "renamed"}); !result.OK {
		t.Fatalf("rename = %+v, want ok", result)
	}
	deadline := time.Now().Add(15 * time.Second)
	var renamed lineproto.Event
	for {
		renamed = sender.Do(lineproto.Command{Cmd: "state", ID: sender.nextID("renamed-state")})
		if renamed.OK && renamed.SenderField != "" && renamed.SenderField != state.SenderField {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after rename the state = %+v, want a sender_field different from %q", renamed, state.SenderField)
		}
		time.Sleep(200 * time.Millisecond)
	}

	after := "after-rename"
	result = sender.Do(lineproto.Command{Cmd: "send", ID: "send-after", To: receiverAddress, Text: after, TimeoutMS: 20000})
	if !result.OK {
		t.Fatalf("send after rename = %+v, want ok", result)
	}
	message = receiver.Expect(func(ev lineproto.Event) bool { return ev.Event == "message" && ev.Text == after }, 15*time.Second)
	if message.From != renamed.SenderField {
		t.Errorf("the received message after rename came from %q, want the sender_field %q", message.From, renamed.SenderField)
	}
	sender.Exit()
	receiver.Exit()
}

// testStatusAndRename checks that a status reaches another agent's listing and
// that a rename changes the agent's address.
func testStatusAndRename(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	alpha := startAgent(t, s, lang, "alpha", "accept", []string{"msgs"})
	beta := startAgent(t, s, lang, "beta", "accept", []string{"msgs"})
	alphaAddress := alpha.Do(lineproto.Command{Cmd: "state", ID: "alpha-state"}).Address

	if result := alpha.Do(lineproto.Command{Cmd: "set_status", ID: "set-status", Status: "busy"}); !result.OK {
		t.Fatalf("set_status = %+v, want ok", result)
	}
	pollAgent(t, beta, func(entry agentListing) bool { return entry.address == alphaAddress && entry.status == "busy" }, 15*time.Second)

	if result := alpha.Do(lineproto.Command{Cmd: "rename", ID: "rename", Name: "gamma"}); !result.OK {
		t.Fatalf("rename = %+v, want ok", result)
	}
	gamma := pollAgent(t, beta, func(entry agentListing) bool { return strings.HasPrefix(entry.address, "gamma@") }, 15*time.Second)
	if gamma.previous != "alpha" {
		t.Errorf("the renamed agent's previous name = %q, want alpha", gamma.previous)
	}
	alpha.Exit()
	beta.Exit()
}

// testAgentRemoval checks that closing an agent and ending its program both
// remove it from another agent's listing.
func testAgentRemoval(t *testing.T, lang *language) {
	s := newScenario(t, lang)
	s.StartBroker(brokerOptions{})
	alpha := startAgent(t, s, lang, "alpha", "accept", []string{"msgs"})
	beta := startAgent(t, s, lang, "beta", "accept", []string{"msgs"})
	alphaAddress := alpha.Do(lineproto.Command{Cmd: "state", ID: "alpha-state"}).Address
	pollAgent(t, beta, func(entry agentListing) bool { return entry.address == alphaAddress }, 15*time.Second)

	if result := alpha.Do(lineproto.Command{Cmd: "close", ID: "close"}); !result.OK {
		t.Fatalf("close = %+v, want ok", result)
	}
	pollGone(t, beta, alphaAddress, 15*time.Second)

	// A program that ends without closing its agent removes it too.
	gamma := startAgent(t, s, lang, "gamma", "accept", []string{"msgs"})
	gammaAddress := gamma.Do(lineproto.Command{Cmd: "state", ID: "gamma-state"}).Address
	pollAgent(t, beta, func(entry agentListing) bool { return entry.address == gammaAddress }, 15*time.Second)
	gamma.Exit()
	pollGone(t, beta, gammaAddress, 15*time.Second)
	alpha.Exit()
	beta.Exit()
}

// pollGone waits until the agent at address is no longer listed.
func pollGone(t *testing.T, d *driverHandle, address string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		listed := false
		for _, entry := range listAgents(t, d, "") {
			if entry.address == address {
				listed = true
			}
		}
		if !listed {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the agent at %q is still listed", address)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// countMessages returns how many message events carry text.
func countMessages(d *driverHandle, text string) int {
	count := 0
	for _, ev := range d.Events() {
		if ev.Event == "message" && ev.Text == text {
			count++
		}
	}
	return count
}

// fromMatches reports whether a message's sender field is address, optionally
// followed by the sender Broker's fingerprint.
func fromMatches(from, address string) bool {
	return from == address || strings.HasPrefix(from, address+"#")
}

// agentListing is the part of a listed agent a scenario compares.
type agentListing struct {
	address  string
	previous string
	status   string
}

// pollAgent lists the agents in msgs until pred holds and returns the entry, or
// fails the scenario at the timeout.
func pollAgent(t *testing.T, d *driverHandle, pred func(agentListing) bool, timeout time.Duration) agentListing {
	t.Helper()
	return pollAgentIn(t, d, "msgs", pred, timeout)
}

// pollAgentIn is pollAgent over one topic.
func pollAgentIn(t *testing.T, d *driverHandle, topic string, pred func(agentListing) bool, timeout time.Duration) agentListing {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		for _, entry := range listAgentsIn(t, d, topic, "") {
			if pred(entry) {
				return entry
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the expected listed agent did not appear within %s", timeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// listAgents returns the agents the driver lists in the msgs topic.
func listAgents(t *testing.T, d *driverHandle, filter string) []agentListing {
	t.Helper()
	return listAgentsIn(t, d, "msgs", filter)
}

// listAgentsIn returns the agents the driver lists in one topic.
func listAgentsIn(t *testing.T, d *driverHandle, topic, filter string) []agentListing {
	t.Helper()
	cmd := lineproto.Command{Cmd: "list_agents", ID: d.nextID("list-agents"), Topic: topic, FilterName: filter, TimeoutMS: 10000}
	result := d.Do(cmd)
	if !result.OK {
		t.Fatalf("list_agents = %+v, want ok", result)
	}
	out := make([]agentListing, 0, len(result.Agents))
	for _, entry := range result.Agents {
		out = append(out, agentListing{address: entry.Address, previous: entry.PreviousName, status: entry.Status})
	}
	return out
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
