//go:build e2e

package e2e

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/testkit/systemtmp"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// TestAdapterRegistration checks the agents a test adapter registers on one
// Broker and the identities the Broker gives them.
func TestAdapterRegistration(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "adapter-registration"})
	registrationStartBroker(t, host, harness.ConfigYAML("broker:\n  listen: "+yamlString(host.FreeAddr(t))))

	t.Run("REQ-agent-messaging-054 register and join", func(t *testing.T) {
		observer := registrationSession(t, host, "reg-observer", arPlain(t))
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "reg-observer")
		registrationJoin(t, observer, "t1")

		adapter := arStartAdapter(t, host)
		bot, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "reg-bot", StableID: "reg-bot-054"})
		arJoin(t, bot, "t1")

		entry := arWaitAgent(t, observer, "reg-bot")
		if !registrationSameSet(entry.SharedTopics, []string{"t1"}) {
			t.Fatalf("the shared topics are %v, want t1", entry.SharedTopics)
		}

		marker := arMark("register-")
		r := observer.Call(t, "send_message", map[string]any{"to": entry.Address, "message": marker})
		r.MustOK(t)
		deliveries := bot.WaitDeliveries(t, 1, harness.EventTimeout)
		if got := deliveries[0].Text; got != marker {
			t.Fatalf("the test adapter received %q, want %q", got, marker)
		}
	})

	t.Run("REQ-agent-messaging-057 several registrations", func(t *testing.T) {
		observer := registrationSession(t, host, "multi-observer", arPlain(t))
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "multi-observer")
		registrationJoin(t, observer, "t-multi")

		adapter := arStartAdapter(t, host)
		first, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "multi-a", StableID: "multi-a-057"})
		second, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "multi-b", StableID: "multi-b-057"})
		arJoin(t, first, "t-multi")
		arJoin(t, second, "t-multi")

		firstEntry := arWaitAgent(t, observer, "multi-a")
		arWaitAgent(t, observer, "multi-b")

		marker := arMark("first-")
		r := observer.Call(t, "send_message", map[string]any{"to": firstEntry.Address, "message": marker})
		r.MustOK(t)
		deliveries := first.WaitDeliveries(t, 1, harness.EventTimeout)
		if got := deliveries[0].Text; got != marker {
			t.Fatalf("multi-a received %q, want %q", got, marker)
		}
		harness.Consistently(t, time.Second, "the registration of multi-b receives nothing", func() (bool, string) {
			if got := second.Deliveries(t); len(got) != 0 {
				return false, fmt.Sprintf("multi-b recorded %d deliveries", len(got))
			}
			return true, ""
		})
	})

	t.Run("REQ-agent-messaging-060 listing and signatures", func(t *testing.T) {
		workdir := arPlain(t)
		observer := registrationSession(t, host, "form-observer", workdir)
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "form-observer")
		registrationJoin(t, observer, "t-form")

		// The session states idle so that its list entry and the adapter's,
		// whose registration states no status and is listed idle, carry the
		// same value.
		human := host.StartSession(t, harness.SessionSpec{Name: "form-human", StartMCP: true, Workdir: workdir, Status: "idle"})
		defer human.End(t)
		registrationWaitRegistered(t, human, "form-human")
		registrationJoin(t, human, "t-form")

		adapter := arStartAdapter(t, host)
		bot, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "form-bot", StableID: "form-bot-060"})
		arJoin(t, bot, "t-form")

		humanEntry := arWaitAgent(t, observer, "form-human")
		botEntry := arWaitAgent(t, observer, "form-bot")

		humanFields, botFields := humanEntry, botEntry
		humanFields.Address, botFields.Address = "", ""
		humanFields.UniqueAddress, botFields.UniqueAddress = "", ""
		if !reflect.DeepEqual(humanFields, botFields) {
			t.Fatalf("the two list entries differ beyond the address: human %+v, adapter %+v", humanFields, botFields)
		}
		humanKeys := arJSONKeys(t, humanEntry)
		botKeys := arJSONKeys(t, botEntry)
		if !reflect.DeepEqual(humanKeys, botKeys) {
			t.Fatalf("the two list entries carry different fields: human %v, adapter %v", humanKeys, botKeys)
		}
		for key := range humanKeys {
			lower := strings.ToLower(key)
			if strings.Contains(lower, "type") || strings.Contains(lower, "person") {
				t.Fatalf("a list entry carries the field %q, which names an agent type or a person", key)
			}
		}

		humanName, humanRef, humanAlias := slSplitAddress(humanEntry.Address)
		botName, botRef, botAlias := slSplitAddress(botEntry.Address)
		if humanName == "" || botName == "" {
			t.Fatalf("an address carries no name: %q, %q", humanEntry.Address, botEntry.Address)
		}
		if humanRef != "" || botRef != "" {
			t.Fatalf("unique names carry a disambiguator: %q, %q", humanEntry.Address, botEntry.Address)
		}
		if humanAlias != botAlias {
			t.Fatalf("the two addresses end with different aliases: %q, %q", humanEntry.Address, botEntry.Address)
		}

		marker := arMark("from-session-")
		r := human.Call(t, "send_message", map[string]any{"to": botEntry.Address, "message": marker})
		r.MustOK(t)
		deliveries := bot.WaitDeliveries(t, 1, harness.EventTimeout)
		sessionSender := arBeforeFingerprint(deliveries[0].Sender)
		fromSession, sessionRef, sessionAlias := slSplitAddress(sessionSender)
		if sessionSender != arBeforeFingerprint(humanEntry.Address) {
			t.Fatalf("the delivery is signed %q, want the session's address %q", deliveries[0].Sender, humanEntry.Address)
		}
		if fromSession == "" || sessionRef != "" || sessionAlias != humanAlias {
			t.Fatalf("the session's signature %q does not have the form of %q", deliveries[0].Sender, botEntry.Address)
		}

		reply := arMark("from-adapter-")
		arMustOK(t, bot.Send(t, humanEntry.Address, reply), "sending to the session")
		frame := human.WaitFrame(t, harness.EventTimeout)
		adapterSender := arBeforeFingerprint(frame.FromName)
		fromAdapter, adapterRef, adapterAlias := slSplitAddress(adapterSender)
		if adapterSender != arBeforeFingerprint(botEntry.Address) {
			t.Fatalf("the session received a message signed %q, want the adapter's address %q", frame.FromName, botEntry.Address)
		}
		if fromAdapter == "" || adapterRef != "" || adapterAlias != humanAlias {
			t.Fatalf("the adapter's signature %q does not have the form of %q", frame.FromName, humanEntry.Address)
		}
	})

	t.Run("REQ-agent-messaging-069 refused names", func(t *testing.T) {
		observer := registrationSession(t, host, "name-observer", arPlain(t))
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "name-observer")
		registrationJoin(t, observer, "t-names")

		adapter := arStartAdapter(t, host)
		refused := []string{
			"Bot",
			"bot one",
			"bot\x01x",
			"bot\u200bx",
			"a@b",
			"a*b",
			strings.Repeat("a", envelope.MaxNameBytes+1),
		}
		for i, name := range refused {
			handle := adapter.Open(t, harness.AdapterAgentSpec{Name: name, StableID: fmt.Sprintf("refused-%d", i)})
			state := handle.WaitState(t, harness.AdapterStateMatch{Phase: "refused", RefusalCode: "invalid_argument"}, harness.EventTimeout)
			want := envelope.CheckName(name).Error()
			if state.RefusalMessage != want {
				t.Fatalf("the refusal of %q says %q, want %q", name, state.RefusalMessage, want)
			}
			if strings.Contains(state.RefusalMessage, name) {
				t.Fatalf("the refusal of %q echoes the name: %q", name, state.RefusalMessage)
			}
			if state.AgentID != "" {
				t.Fatalf("the refused name %q produced the agent %q", name, state.AgentID)
			}
			// The refused handle never joins a topic, so a topic list cannot
			// show it; read the Broker's own agent table instead.
			status, detail := host.Oracle().Status(t)
			if detail != nil {
				t.Fatalf("reading the Broker's status after refusing %q: %s", name, detail.GetMessage())
			}
			if len(status.Agents) != 1 {
				t.Fatalf("the Broker lists %d agents after refusing %q, want only the observer", len(status.Agents), name)
			}
			if listed := status.Agents[0].GetAddress(); !strings.HasPrefix(listed, "name-observer@") {
				t.Fatalf("the Broker lists %q after refusing %q, want only name-observer", listed, name)
			}
		}

		bot, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "bot", StableID: "names-bot"})
		arJoin(t, bot, "t-names")
		botEntry := arWaitAgent(t, observer, "bot")
		if gotName, ref, _ := slSplitAddress(botEntry.Address); gotName != "bot" || ref != "" {
			t.Fatalf("bot is listed as %q, want the name bot with no disambiguator", botEntry.Address)
		}

		longName := strings.Repeat("a", envelope.MaxNameBytes)
		long, longState := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: longName, StableID: "names-long"})
		arJoin(t, long, "t-names")
		var longEntry mcpserver.AgentOut
		registrationEventually(t, harness.ListAgentsWaitBound, "the 128-byte name is listed under exactly that name", func(deadline time.Time) (bool, string) {
			out, errState := registrationListAgentsInWait(t, observer, deadline, map[string]any{"name": longName})
			if errState != "" {
				return false, errState
			}
			if len(out.Agents) != 1 {
				return false, fmt.Sprintf("the exact-name filter lists %d agents", len(out.Agents))
			}
			longEntry = out.Agents[0]
			return true, ""
		})
		displayed, ref, _ := slSplitAddress(longEntry.Address)
		if !strings.HasPrefix(longName, displayed) || displayed == "" {
			t.Fatalf("the 128-byte name is listed as %q, which is not a shortened form of it", longEntry.Address)
		}
		if len(ref) != 12 || !arLowerHex(ref) {
			t.Fatalf("the shortened address %q carries %q, want the full 12-character disambiguator", longEntry.Address, ref)
		}
		if ref != longState.AgentID[:12] {
			t.Fatalf("the disambiguator %q is not the first 12 characters of the agent ID %q", ref, longState.AgentID)
		}
		if longEntry.Address != longState.Address {
			t.Fatalf("the list shows %q, the adapter states %q", longEntry.Address, longState.Address)
		}
	})

	t.Run("REQ-agent-messaging-070 stable identity keeps its ref", func(t *testing.T) {
		workdir := arPlain(t)
		observer := registrationSession(t, host, "stable-observer", workdir)
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "stable-observer")
		registrationJoin(t, observer, "t-stable")

		holder := registrationSession(t, host, "bot", workdir)
		defer holder.End(t)
		registrationWaitRegistered(t, holder, "bot")
		registrationJoin(t, holder, "t-stable")

		adapter := arStartAdapter(t, host)
		first, firstState := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "bot", StableID: "stable-bot-070"})
		arJoin(t, first, "t-stable")
		_, ref, _ := slSplitAddress(firstState.Address)
		if ref == "" {
			t.Fatalf("the adapter's address %q carries no disambiguator while the session holds the name", firstState.Address)
		}
		firstEntry := arWaitAgentAt(t, observer, "bot", firstState.Address)
		if !strings.HasPrefix(firstEntry.UniqueAddress, "bot ["+ref+"]@") {
			t.Fatalf("the adapter's unique address is %q, want it to start with %q", firstEntry.UniqueAddress, "bot ["+ref+"]@")
		}

		adapter.Stop(t)

		restarted := arStartAdapter(t, host)
		second, secondState := arOpenRegistered(t, restarted, harness.AdapterAgentSpec{Name: "bot", StableID: "stable-bot-070"})
		arJoin(t, second, "t-stable")
		if secondState.AgentID != firstState.AgentID {
			t.Fatalf("the same stable identifier gives the agent IDs %q and %q", firstState.AgentID, secondState.AgentID)
		}
		if secondState.Address != firstState.Address {
			t.Fatalf("the same stable identifier gives the addresses %q and %q", firstState.Address, secondState.Address)
		}
		relisted := arWaitUniqueAddress(t, observer, firstEntry.UniqueAddress)
		if relisted.Address != firstState.Address {
			t.Fatalf("after the restart the agent is listed as %q, want the same display address %q", relisted.Address, firstState.Address)
		}
	})

	t.Run("REQ-agent-messaging-071 disambiguator format", func(t *testing.T) {
		session := registrationSession(t, host, "worker", arPlain(t))
		defer session.End(t)
		registrationWaitRegistered(t, session, "worker")

		adapter := arStartAdapter(t, host)
		_, state := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "worker", StableID: "worker-071"})
		_, adapterRef, _ := slSplitAddress(state.Address)
		if adapterRef == "" {
			t.Fatalf("the adapter's address %q carries no disambiguator", state.Address)
		}

		var sessionRef string
		registrationEventually(t, harness.ListAgentsWaitBound, "both worker addresses carry a disambiguator", func(deadline time.Time) (bool, string) {
			out, errState := registrationListAgentsInWait(t, session, deadline, nil)
			if errState != "" {
				return false, errState
			}
			name, ref, _ := slSplitAddress(out.Self)
			if name != "worker" {
				return false, fmt.Sprintf("self_address is %q, want the name worker", out.Self)
			}
			if ref == "" {
				return false, "self_address carries no disambiguator"
			}
			sessionRef = ref
			return true, ""
		})
		if len(sessionRef) != len(adapterRef) {
			t.Fatalf("the disambiguators have different lengths: session %q, adapter %q", sessionRef, adapterRef)
		}
		if !arLowerHex(sessionRef) || !arLowerHex(adapterRef) {
			t.Fatalf("the disambiguators are not both lowercase hexadecimal: session %q, adapter %q", sessionRef, adapterRef)
		}
	})

	t.Run("REQ-agent-messaging-072 reported status", func(t *testing.T) {
		observer := registrationSession(t, host, "status-observer", arPlain(t))
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "status-observer")
		registrationJoin(t, observer, "t-status")

		adapter := arStartAdapter(t, host)
		bot, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "status-bot", StableID: "status-bot-072"})
		arJoin(t, bot, "t-status")
		arWaitAgent(t, observer, "status-bot")

		bot.ReportStatus(t, "busy")
		arWaitAgentStatus(t, observer, "status-bot", "busy")

		bot.ReportStatus(t, "idle")
		arWaitAgentStatus(t, observer, "status-bot", "idle")
	})

	t.Run("REQ-agent-messaging-073 absent status is idle", func(t *testing.T) {
		observer := registrationSession(t, host, "idle-observer", arPlain(t))
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "idle-observer")
		registrationJoin(t, observer, "t-idle")

		adapter := arStartAdapter(t, host)
		bot, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "idle-bot", StableID: "idle-bot-073"})
		arJoin(t, bot, "t-idle")

		arWaitAgentStatus(t, observer, "idle-bot", "idle")
	})

	t.Run("REQ-agent-messaging-087 stable identifiers differ", func(t *testing.T) {
		observer := registrationSession(t, host, "two-observer", arPlain(t))
		defer observer.End(t)
		registrationWaitRegistered(t, observer, "two-observer")
		registrationJoin(t, observer, "t-two")

		adapter := arStartAdapter(t, host)
		first, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "two-bot", StableID: "two-bot-s1"})
		second, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "two-bot", StableID: "two-bot-s2"})
		arJoin(t, first, "t-two")
		arJoin(t, second, "t-two")

		var firstState, secondState harness.AdapterState
		harness.Eventually(t, harness.EventTimeout, "both registrations carry different disambiguators", func() (bool, string) {
			firstState = first.State(t)
			secondState = second.State(t)
			_, firstRef, _ := slSplitAddress(firstState.Address)
			_, secondRef, _ := slSplitAddress(secondState.Address)
			if firstRef == "" || secondRef == "" {
				return false, fmt.Sprintf("addresses %q and %q must both carry a disambiguator", firstState.Address, secondState.Address)
			}
			if firstRef == secondRef {
				return false, fmt.Sprintf("both addresses carry the disambiguator %q", firstRef)
			}
			return true, ""
		})
		firstEntry := arWaitAgentAt(t, observer, "two-bot", firstState.Address)
		secondEntry := arWaitAgentAt(t, observer, "two-bot", secondState.Address)
		if firstEntry.UniqueAddress == secondEntry.UniqueAddress {
			t.Fatalf("both registrations have the unique address %q", firstEntry.UniqueAddress)
		}

		firstMark := arMark("s1-")
		r := observer.Call(t, "send_message", map[string]any{"to": firstEntry.UniqueAddress, "message": firstMark})
		r.MustOK(t)
		firstDeliveries := first.WaitDeliveries(t, 1, harness.EventTimeout)
		if got := firstDeliveries[0].Text; got != firstMark {
			t.Fatalf("the first registration received %q, want %q", got, firstMark)
		}
		if got := second.Deliveries(t); len(got) != 0 {
			t.Fatalf("the second registration received %d messages sent to the first", len(got))
		}

		secondMark := arMark("s2-")
		r = observer.Call(t, "send_message", map[string]any{"to": secondEntry.UniqueAddress, "message": secondMark})
		r.MustOK(t)
		secondDeliveries := second.WaitDeliveries(t, 1, harness.EventTimeout)
		if got := secondDeliveries[0].Text; got != secondMark {
			t.Fatalf("the second registration received %q, want %q", got, secondMark)
		}
		if got := first.Deliveries(t); len(got) != 1 {
			t.Fatalf("the first registration now holds %d deliveries, want only the first message", len(got))
		}
	})

	t.Run("REQ-topics-033 no default topic", func(t *testing.T) {
		adapter := arStartAdapter(t, host)
		bot, state := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "topicless-bot", StableID: "topicless-033"})
		if !state.AutoJoin {
			t.Fatalf("the Broker's automatic joining is off, want it on")
		}

		topics := bot.ListTopics(t)
		arMustOK(t, topics, "listing the joined topics")
		if len(topics.Topics) != 0 {
			t.Fatalf("an adapter without a working directory joined %v, want no topic", topics.Topics)
		}

		r := bot.Join(t, "")
		if r.Code != "invalid_argument" {
			t.Fatalf("joining without a name returned code %q, want invalid_argument", r.Code)
		}
		if want := "this agent has no default topic; pass a topic name"; r.Message != want {
			t.Fatalf("joining without a name says %q, want %q", r.Message, want)
		}
	})
}

// TestAdapterTopicsAfterBrokerRestart checks that a test adapter keeps running
// across a Broker restart and restores its topic membership after registering
// again.
func TestAdapterTopicsAfterBrokerRestart(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "adapter-restart"})
	listen := host.FreeAddr(t)
	config := harness.ConfigYAML("broker:\n  listen: " + yamlString(listen))
	registrationStartBroker(t, host, config)

	adapter := arStartAdapter(t, host)
	bot, _ := arOpenRegistered(t, adapter, harness.AdapterAgentSpec{Name: "restart-bot", StableID: "restart-bot-034"})
	arJoin(t, bot, "t1")
	arJoin(t, bot, "t2")
	arWaitTopics(t, bot, "t1", "t2")

	host.StopBroker(t, syscall.SIGTERM)
	harness.Eventually(t, harness.EventTimeout, "the adapter loses its registration", func() (bool, string) {
		state := bot.State(t)
		return state.Phase != "registered", fmt.Sprintf("the phase is still %s", state.Phase)
	})

	registrationStartBroker(t, host, config)
	bot.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, harness.EventTimeout)
	arWaitTopics(t, bot, "t1", "t2")
}

// arStartAdapter starts a test adapter and stops it when the test ends.
func arStartAdapter(t *testing.T, host *harness.Node) *harness.TestAdapter {
	t.Helper()
	adapter := host.StartTestAdapter(t)
	t.Cleanup(func() { adapter.Stop(t) })
	return adapter
}

// arOpenRegistered opens a handle and waits until the Broker registers it.
func arOpenRegistered(t *testing.T, adapter *harness.TestAdapter, spec harness.AdapterAgentSpec) (*harness.AdapterAgent, harness.AdapterState) {
	t.Helper()
	handle := adapter.Open(t, spec)
	state := handle.WaitState(t, harness.AdapterStateMatch{Phase: "registered"}, harness.EventTimeout)
	return handle, state
}

// arJoin joins a topic through a handle and fails the test on a refusal.
func arJoin(t *testing.T, handle *harness.AdapterAgent, topic string) {
	t.Helper()
	arMustOK(t, handle.Join(t, topic), "joining "+topic)
}

func arMustOK(t *testing.T, result harness.AdapterCallResult, what string) {
	t.Helper()
	if result.Code != "" {
		t.Fatalf("%s failed: %s: %s", what, result.Code, result.Message)
	}
}

// arWaitAgent waits until the observer lists an agent with the name and
// returns its entry.
func arWaitAgent(t *testing.T, observer *harness.Session, name string) mcpserver.AgentOut {
	t.Helper()
	var entry mcpserver.AgentOut
	registrationEventually(t, harness.ListAgentsWaitBound, "the agent "+name+" is listed", func(deadline time.Time) (bool, string) {
		out, state := registrationListAgentsInWait(t, observer, deadline, nil)
		if state != "" {
			return false, state
		}
		found, ok := registrationFindAgent(out, name)
		if !ok {
			return false, name + " is not listed"
		}
		entry = found
		return true, ""
	})
	return entry
}

// arWaitAgentAt waits until the observer lists the display address and returns
// its entry, which proves a re-registration returned the identity an earlier
// one had.
func arWaitAgentAt(t *testing.T, observer *harness.Session, name, address string) mcpserver.AgentOut {
	t.Helper()
	var entry mcpserver.AgentOut
	registrationEventually(t, harness.ListAgentsWaitBound, "the agent "+name+" is listed as "+address, func(deadline time.Time) (bool, string) {
		out, state := registrationListAgentsInWait(t, observer, deadline, nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.Address == address {
				entry = agent
				return true, ""
			}
		}
		return false, address + " is not listed"
	})
	return entry
}

// arWaitUniqueAddress waits until the observer lists the unique address, which
// proves a re-registration returned the identity an earlier one had, and returns
// the entry it found.
func arWaitUniqueAddress(t *testing.T, observer *harness.Session, address string) mcpserver.AgentOut {
	t.Helper()
	var entry mcpserver.AgentOut
	registrationEventually(t, harness.ListAgentsWaitBound, "the agent is listed as "+address, func(deadline time.Time) (bool, string) {
		out, state := registrationListAgentsInWait(t, observer, deadline, nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.UniqueAddress == address {
				entry = agent
				return true, ""
			}
		}
		return false, address + " is not listed"
	})
	return entry
}

// arWaitAgentStatus waits until the observer lists the agent with the status.
func arWaitAgentStatus(t *testing.T, observer *harness.Session, name, want string) {
	t.Helper()
	registrationEventually(t, harness.ListAgentsWaitBound, "the agent "+name+" is listed as "+want, func(deadline time.Time) (bool, string) {
		out, state := registrationListAgentsInWait(t, observer, deadline, nil)
		if state != "" {
			return false, state
		}
		entry, ok := registrationFindAgent(out, name)
		if !ok {
			return false, name + " is not listed"
		}
		if entry.Status != want {
			return false, fmt.Sprintf("the status is %q, want %q", entry.Status, want)
		}
		return true, ""
	})
}

// arWaitTopics waits until the handle's registration reports exactly want.
func arWaitTopics(t *testing.T, handle *harness.AdapterAgent, want ...string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the joined topics are "+strings.Join(want, ", "), func() (bool, string) {
		result := handle.ListTopics(t)
		if result.Code != "" {
			return false, result.Code + ": " + result.Message
		}
		return registrationSameSet(result.Topics, want), fmt.Sprintf("the joined topics are %v, want %v", result.Topics, want)
	})
}

// arPlain creates a working directory outside a repository, so a session in it
// joins no default topic.
func arPlain(t *testing.T) string {
	t.Helper()
	dir, err := node.PlainWorkspace(systemtmp.Dir(t))
	if err != nil {
		t.Fatalf("creating the plain workspace: %v", err)
	}
	return dir
}

// arBeforeFingerprint returns the part of a sender field before any
// "#<fingerprint>" suffix, the form a comparison of the sender's identity
// keeps when the target Broker runs a later release.
func arBeforeFingerprint(sender string) string {
	base, _, _ := strings.Cut(sender, "#")
	return base
}

// arLowerHex reports whether s is non-empty and made only of lowercase
// hexadecimal digits, the character set of a disambiguator.
func arLowerHex(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// arMark returns a unique marker with the prefix, so a test never mistakes a
// stale delivery for the one it waits for.
func arMark(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("adapter_registration_test: reading random bytes: %v", err))
	}
	return prefix + hex.EncodeToString(b[:])
}

// arJSONKeys returns the JSON field names of v.
func arJSONKeys(t *testing.T, v any) map[string]bool {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encoding %T: %v", v, err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatalf("decoding %T: %v", v, err)
	}
	keys := make(map[string]bool, len(fields))
	for key := range fields {
		keys[key] = true
	}
	return keys
}
