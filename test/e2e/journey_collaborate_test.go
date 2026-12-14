//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

const collabTopic = "github.com/org/repo"

// TestJourneyCollaborateInTopic covers two paired hosts whose workspaces name
// the same repository in two spellings, sessions visible through the automatic
// topic, and a message and its reply signed with the sender's address, whose
// alias is the sending Broker's self-reported alias.
func TestJourneyCollaborateInTopic(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoNAT)
	hostA := c.Node("hostA")
	hostB := c.Node("hostB")
	collabStartBroker(t, hostA)
	collabStartBroker(t, hostB)

	operatorA := collabOperator(t, hostA, hostA.Workspace(t, "plain", "", ""))
	defer operatorA.End(t)
	operatorB := collabOperator(t, hostB, hostB.Workspace(t, "plain", "", ""))
	defer operatorB.End(t)
	key := collabCreateKey(t, operatorA)
	collabConnect(t, operatorB, key.Addresses[0], key.Key)
	collabWaitPeer(t, hostA, "hostB.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, harness.EventTimeout)
	collabWaitPeer(t, hostB, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER, harness.EventTimeout)

	wsA := hostA.Workspace(t, "git", "git@github.com:org/repo.git", "")
	wsB := hostB.Workspace(t, "git", "https://github.com/org/repo", "")
	api := collabSession(t, hostA, "api-worker", wsA)
	defer api.End(t)
	frontend := collabSession(t, hostB, "frontend", wsB)
	defer frontend.End(t)
	collabWaitRegistered(t, api, "api-worker")
	collabWaitRegistered(t, frontend, "frontend")

	collabWaitVisible(t, api, "frontend", "hostB.peer", "api-worker sees frontend in the shared default topic")
	// The receiver checks the sender against the roster it holds for the
	// sender's Broker, which arrives independently of the roster the sender
	// needed to resolve the receiver.
	collabWaitVisible(t, frontend, "api-worker", "hostA.peer", "frontend sees api-worker in the shared default topic")

	const request = "API /v2/users changed"
	r := api.Call(t, "send_message", map[string]any{"to": "frontend@hostB.peer", "message": request})
	r.MustOK(t)
	frame := frontend.WaitFrame(t, harness.EventTimeout)
	if !senderFieldHas(t, frame.FromName, "api-worker@hostA.peer") {
		t.Fatalf("the message is signed %q, want api-worker@hostA.peer and a fingerprint", frame.FromName)
	}
	if frame.Auth {
		t.Fatal("the delivered frame carries an authentication line")
	}
	if body := collabEnvelopeBody(t, frame.Content); body != request {
		t.Fatalf("the delivered body is %q, want %q", body, request)
	}

	const replyText = "thanks, the frontend is updated"
	r = frontend.Call(t, "send_message", map[string]any{"to": frame.FromName, "message": replyText})
	r.MustOK(t)
	reply := api.WaitFrame(t, harness.EventTimeout)
	if !senderFieldHas(t, reply.FromName, "frontend@hostB.peer") {
		t.Fatalf("the reply is signed %q, want frontend@hostB.peer and a fingerprint", reply.FromName)
	}
	if body := collabEnvelopeBody(t, reply.Content); body != replyText {
		t.Fatalf("the reply body is %q, want %q", body, replyText)
	}

	t.Run("busy target", func(t *testing.T) {
		frontend.Fake().SetBusy(true)
		frontend.Fake().SetBusyDelay(time.Second)
		r := api.Call(t, "send_message", map[string]any{"to": "frontend@hostB.peer", "message": "while busy"})
		r.MustOK(t)
		if r.Elapsed < 900*time.Millisecond {
			t.Fatalf("the send returned after %s, want the one-second busy delay to elapse first", r.Elapsed)
		}
		frame := frontend.WaitFrame(t, harness.EventTimeout)
		if !senderFieldHas(t, frame.FromName, "api-worker@hostA.peer") {
			t.Fatalf("the busy-target message is signed %q, want api-worker@hostA.peer and a fingerprint", frame.FromName)
		}
		if body := collabEnvelopeBody(t, frame.Content); body != "while busy" {
			t.Fatalf("the busy-target body is %q", body)
		}
	})

	t.Run("different origins then join", func(t *testing.T) {
		wsOther := hostB.Workspace(t, "git", "https://github.com/org/other", "")
		frontend2 := collabSession(t, hostB, "frontend2", wsOther)
		defer frontend2.End(t)
		collabWaitRegistered(t, frontend2, "frontend2")

		// The directory is already synchronised, so one second without an entry
		// is the intended negative result.
		harness.ConsistentlyPoll(t, 1*time.Second, harness.ListAgentsPollBound, "api-worker does not see frontend2 before it joins", nil, func(deadline time.Time) harness.Observation {
			out, state := collabListAgentsPoll(t, deadline, api)
			if state != "" {
				return harness.Unobservable(state)
			}
			if _, ok := collabFindAgent(out, "frontend2"); ok {
				return harness.Observed(false, "frontend2 is listed")
			}
			return harness.Observed(true, "")
		})

		collabJoin(t, frontend2, collabTopic)
		collabWaitVisible(t, api, "frontend2", "hostB.peer", "frontend2 appears after joining the repository topic")
		collabWaitVisible(t, frontend2, "api-worker", "hostA.peer", "frontend2 sees api-worker in the shared default topic")

		const joined = "after joining the topic"
		r := api.Call(t, "send_message", map[string]any{"to": "frontend2@hostB.peer", "message": joined})
		r.MustOK(t)
		frame := frontend2.WaitFrame(t, harness.EventTimeout)
		if !senderFieldHas(t, frame.FromName, "api-worker@hostA.peer") {
			t.Fatalf("the joined-topic message is signed %q, want api-worker@hostA.peer and a fingerprint", frame.FromName)
		}
		if body := collabEnvelopeBody(t, frame.Content); body != joined {
			t.Fatalf("the joined-topic body is %q, want %q", body, joined)
		}
	})
}

func collabStartBroker(t *testing.T, node *harness.Node) {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func collabSession(t *testing.T, node *harness.Node, name, workdir string) *harness.Session {
	t.Helper()
	return node.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true, Workdir: workdir})
}

func collabOperator(t *testing.T, node *harness.Node, workdir string) *harness.Session {
	t.Helper()
	s := node.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true, Workdir: workdir})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func collabCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func collabConnect(t *testing.T, session *harness.Session, address, key string) mcpserver.ConnectBrokerOut {
	t.Helper()
	r := session.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ConnectBrokerOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding connect_broker: %v", err)
	}
	return out
}

func collabWaitRegistered(t *testing.T, session *harness.Session, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+name+" is registered", func(deadline time.Time) (bool, string) {
		out, state := collabListAgentsPoll(t, deadline, session)
		if state != "" {
			return false, state
		}
		if !strings.HasPrefix(out.Self, name+"@") {
			return false, "self_address is " + out.Self
		}
		return true, ""
	})
}

// collabWaitVisible waits until observer lists the agent name at alias in the
// shared default topic. Cross-Broker roster changes arrive asynchronously after
// join_topic returns, so a send issued before the receiving Broker has applied
// the sender's roster is refused not_visible.
func collabWaitVisible(t *testing.T, observer *harness.Session, name, alias, what string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, what, func(deadline time.Time) (bool, string) {
		out, state := collabListAgentsPoll(t, deadline, observer)
		if state != "" {
			return false, state
		}
		entry, ok := collabFindAgent(out, name)
		if !ok {
			return false, name + " is not listed"
		}
		gotName, gotAlias := collabSplitAddress(entry.Address)
		if gotName != name || gotAlias != alias {
			return false, fmt.Sprintf("%s's address is %q, want %s@%s", name, entry.Address, name, alias)
		}
		if !collabSameSet(entry.SharedTopics, []string{collabTopic}) {
			return false, fmt.Sprintf("shared topics are %v, want [%s]", entry.SharedTopics, collabTopic)
		}
		return true, ""
	})
}

func collabListAgentsPoll(t *testing.T, deadline time.Time, session *harness.Session) (mcpserver.ListAgentsOut, string) {
	t.Helper()
	return pollDecode[mcpserver.ListAgentsOut](t, deadline, session, "list_agents", nil)
}

func collabFindAgent(out mcpserver.ListAgentsOut, name string) (mcpserver.AgentOut, bool) {
	for _, agent := range out.Agents {
		got, _ := collabSplitAddress(agent.Address)
		if got == name {
			return agent, true
		}
	}
	return mcpserver.AgentOut{}, false
}

func collabSplitAddress(address string) (name, alias string) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return address, ""
	}
	return address[:at], address[at+1:]
}

func collabSameSet(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[string]bool, len(got))
	for _, value := range got {
		seen[value] = true
	}
	for _, value := range want {
		if !seen[value] {
			return false
		}
	}
	return true
}

func collabJoin(t *testing.T, session *harness.Session, topic string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.TopicCallWaitBound, "join_topic "+topic, func(deadline time.Time) (bool, string) {
		r, err := session.PollCallWithin(t, deadline, harness.TopicCallPollBound, "join_topic", map[string]any{"name": topic})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		return true, ""
	})
}

func collabEnvelopeBody(t *testing.T, content string) string {
	t.Helper()
	openEnd := strings.Index(content, ">\n")
	if openEnd < 0 {
		t.Fatalf("the delivered content has no envelope opening line: %q", content)
	}
	body := content[openEnd+2:]
	const closing = "\n</cross-session-message>"
	if !strings.HasSuffix(body, closing) {
		t.Fatalf("the delivered content has no envelope closing tag: %q", content)
	}
	return strings.TrimSuffix(body, closing)
}

func collabWaitPeer(t *testing.T, node *harness.Node, alias string, role localpb.PeerRole, bound time.Duration) {
	t.Helper()
	harness.Eventually(t, bound, "the local interface reports "+alias+" connected", func() (bool, string) {
		resp, detail := node.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() != alias {
				continue
			}
			if broker.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return false, "status is not CONNECTED"
			}
			if broker.GetRole() != role {
				return false, fmt.Sprintf("role is %v, want %v", broker.GetRole(), role)
			}
			return true, ""
		}
		return false, "the peer is not listed"
	})
}
