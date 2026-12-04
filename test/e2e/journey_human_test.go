//go:build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

// humanTopic is the topic the person and the worker share in the journey.
const humanTopic = "t1"

// humanPersonsAddress is the address the chat session of the person on hostA
// registers under; the Broker's default user alias is <hostname>.<account>.
const humanPersonsAddress = "alice@hostA.peer"

// TestJourneyMessageAgentsAsHuman covers the journey "Message agents as a
// human": a person runs a chat session on host A, joins the topic the worker
// session on host B shares, lists the worker, sends it a message and sees the
// reply. The subtests cover the alternate paths: the person ends the program
// before the reply, the person resumes the session after the exchange, and the
// worker lives on the person's own host. The worker is a simulated session, so
// a real user's approval of a held message is not part of this test.
func TestJourneyMessageAgentsAsHuman(t *testing.T) {
	t.Parallel()

	t.Run("two hosts", func(t *testing.T) {
		hostA, hostB := humanPairedHosts(t)
		worker, workerAddr := humanWorkerSession(t, hostB)
		fpA := chatHostFingerprint(t, hostA)
		fpB := chatHostFingerprint(t, hostB)

		chat, session := humanNewChat(t, hostA)
		if addr := humanWaitRegistered(t, chat); addr != humanPersonsAddress {
			t.Fatalf("the chat session registered as %q, want %q", addr, humanPersonsAddress)
		}
		humanJoin(t, chat, "j1")
		humanWaitSharesTopic(t, chat, workerAddr)
		unique := humanSeesUnique(t, worker, humanPersonsAddress)

		request := "can you take the release notes?"
		humanSend(t, chat, "s1", workerAddr, request)
		frame := worker.WaitFrame(t, harness.EventTimeout)
		if !senderFieldHas(t, frame.FromName, humanPersonsAddress) || senderFingerprint(t, frame.FromName) != fpA[:12] {
			t.Fatalf("the message is signed %q, want %s with A's fingerprint %s", frame.FromName, humanPersonsAddress, fpA[:12])
		}
		if frame.Auth {
			t.Fatal("the delivered frame carries an authentication line")
		}
		if body := collabEnvelopeBody(t, frame.Content); body != request {
			t.Fatalf("the worker received %q, want %q", body, request)
		}

		reply := "done, the notes are updated"
		worker.Call(t, "send_message", map[string]any{"to": frame.FromName, "message": reply}).MustOK(t)

		message := humanWaitMessage(t, chat)
		if !senderFieldHas(t, message.From, workerAddr) || senderFingerprint(t, message.From) != fpB[:12] {
			t.Fatalf("the reply is shown from %q, want %s with B's fingerprint %s", message.From, workerAddr, fpB[:12])
		}
		if message.Text != reply {
			t.Fatalf("the reply text is %q, want %q", message.Text, reply)
		}
		humanCheckTime(t, message.At)

		humanQuit(t, chat)

		resumed := humanResumeChat(t, hostA, session)
		humanWaitReplay(t, resumed, workerAddr, workerAddr+"#"+fpB[:12], request, reply)
		if addr := humanWaitRegistered(t, resumed); addr != humanPersonsAddress {
			t.Fatalf("the resumed session registered as %q, want %q", addr, humanPersonsAddress)
		}
		if got := humanSeesUnique(t, worker, humanPersonsAddress); got != unique {
			t.Fatalf("the resumed session's unique address is %q, want the earlier %q", got, unique)
		}
		humanWaitJoined(t, resumed, humanTopic)
		humanQuit(t, resumed)
	})

	t.Run("chat ended before the reply", func(t *testing.T) {
		hostA, hostB := humanPairedHosts(t)
		worker, workerAddr := humanWorkerSession(t, hostB)

		chat, _ := humanNewChat(t, hostA)
		if addr := humanWaitRegistered(t, chat); addr != humanPersonsAddress {
			t.Fatalf("the chat session registered as %q, want %q", addr, humanPersonsAddress)
		}
		humanJoin(t, chat, "j1")
		humanWaitSharesTopic(t, chat, workerAddr)

		request := "are you there?"
		humanSend(t, chat, "s1", workerAddr, request)
		frame := worker.WaitFrame(t, harness.EventTimeout)
		if body := collabEnvelopeBody(t, frame.Content); body != request {
			t.Fatalf("the worker received %q, want %q", body, request)
		}

		humanQuit(t, chat)

		r := worker.Call(t, "send_message", map[string]any{"to": humanPersonsAddress, "message": "too late"})
		if !r.IsError {
			t.Fatal("the reply to the ended session succeeded, want a not delivered error")
		}
		r.MustCode(t, "not_found")
		if !r.HasPrefix("Not sent") {
			t.Fatalf("the reply's error is %q, want it to start with Not sent", r.Text)
		}
	})

	t.Run("worker on host A", func(t *testing.T) {
		c := harness.Up(t, harness.TopoSingle)
		host := c.Node("hostA")
		pairStartBroker(t, host, "")
		fpA := chatHostFingerprint(t, host)

		worker, workerAddr := humanWorkerSession(t, host)
		if workerAddr != "worker@hostA.peer" {
			t.Fatalf("the worker's own address is %q, want worker@hostA.peer", workerAddr)
		}

		chat, _ := humanNewChat(t, host)
		if addr := humanWaitRegistered(t, chat); addr != humanPersonsAddress {
			t.Fatalf("the chat session registered as %q, want %q", addr, humanPersonsAddress)
		}
		humanJoin(t, chat, "j1")
		humanWaitSharesTopic(t, chat, workerAddr)

		request := "same host this time"
		humanSend(t, chat, "s1", workerAddr, request)
		frame := worker.WaitFrame(t, harness.EventTimeout)
		if !senderFieldHas(t, frame.FromName, humanPersonsAddress) || senderFingerprint(t, frame.FromName) != fpA[:12] {
			t.Fatalf("the message is signed %q, want %s with A's fingerprint %s", frame.FromName, humanPersonsAddress, fpA[:12])
		}
		if body := collabEnvelopeBody(t, frame.Content); body != request {
			t.Fatalf("the worker received %q, want %q", body, request)
		}

		reply := "same host, same reply"
		worker.Call(t, "send_message", map[string]any{"to": frame.FromName, "message": reply}).MustOK(t)
		message := humanWaitMessage(t, chat)
		if !senderFieldHas(t, message.From, workerAddr) || senderFingerprint(t, message.From) != fpA[:12] || message.Text != reply {
			t.Fatalf("the reply is shown as %+v, want from %s with A's fingerprint %s and text %q", message, workerAddr, fpA[:12], reply)
		}
		humanQuit(t, chat)
	})
}

// humanPairedHosts starts two Brokers on the NAT topology and pairs hostB to
// hostA, so hostA reaches hostB as hostB.peer and hostB reaches hostA as
// hostA.peer.
func humanPairedHosts(t *testing.T) (*harness.Node, *harness.Node) {
	t.Helper()
	c := harness.Up(t, harness.TopoNAT)
	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	pairStartBroker(t, hostA, "")
	pairStartBroker(t, hostB, "")

	opA := pairOperator(t, hostA, hostA.Workspace(t, "plain", "", ""))
	defer opA.End(t)
	opB := pairOperator(t, hostB, hostB.Workspace(t, "plain", "", ""))
	defer opB.End(t)
	key := pairCreateKey(t, opA)
	pairConnect(t, opB, key.Addresses[0], key.Key)
	pairWaitOraclePeer(t, hostA, "hostB.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR, harness.EventTimeout)
	pairWaitOraclePeer(t, hostB, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER, harness.EventTimeout)
	return hostA, hostB
}

// humanWorkerSession starts the simulated worker session on node, joins the
// journey topic and returns the session and the address it registered under.
func humanWorkerSession(t *testing.T, node *harness.Node) (*harness.Session, string) {
	t.Helper()
	ws := node.Workspace(t, "plain", "", "")
	worker := node.StartSession(t, harness.SessionSpec{Name: "worker", StartMCP: true, Workdir: ws})
	collabWaitRegistered(t, worker, "worker")
	collabJoin(t, worker, humanTopic)

	r := worker.Call(t, "list_agents", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding the worker's list_agents: %v", err)
	}
	if out.Self == "" {
		t.Fatal("the worker's list_agents carries no self_address")
	}
	return worker, out.Self
}

// humanNewChat starts "peers chat new alice" on node and checks the first line
// is the session record.
func humanNewChat(t *testing.T, node *harness.Node) (*harness.Chat, humanLine) {
	t.Helper()
	ws := node.Workspace(t, "plain", "", "")
	chat := node.StartChat(t, harness.ChatSpec{Args: []string{"new", "alice"}, Workdir: ws})
	session := humanWaitLine(t, chat, "session", func(l humanLine) bool { return l.Type == "session" })
	if lines := chat.Lines(); len(lines) == 0 {
		t.Fatal("the run wrote no lines")
	} else {
		var first humanLine
		if err := json.Unmarshal([]byte(lines[0]), &first); err != nil || first.Type != "session" {
			t.Fatalf("the first line of the run is %q, want the session record", lines[0])
		}
	}
	if session.Name != "alice" || !session.Created || session.ID == "" || session.Format != 1 {
		t.Fatalf("session record = %+v, want a created alice with format 1 and an identifier", session)
	}
	return chat, session
}

// humanResumeChat starts "peers chat resume alice" on node and checks the
// session record names the same session without creating it.
func humanResumeChat(t *testing.T, node *harness.Node, first humanLine) *harness.Chat {
	t.Helper()
	ws := node.Workspace(t, "plain", "", "")
	chat := node.StartChat(t, harness.ChatSpec{Args: []string{"resume", "alice"}, Workdir: ws})
	session := humanWaitLine(t, chat, "session", func(l humanLine) bool { return l.Type == "session" })
	if session.Created {
		t.Fatal("the resumed run reports the session as created")
	}
	if session.Name != first.Name || session.ID != first.ID {
		t.Fatalf("the resumed session is %q (%s), want %q (%s)", session.Name, session.ID, first.Name, first.ID)
	}
	return chat
}

// humanWaitRegistered waits for the registration state and returns the address.
func humanWaitRegistered(t *testing.T, chat *harness.Chat) string {
	t.Helper()
	line := humanWaitLine(t, chat, "registered state", func(l humanLine) bool {
		return l.Type == "state" && l.Registered
	})
	if line.Address == "" {
		t.Fatal("the registered state carries no address")
	}
	return line.Address
}

// humanWaitMessage waits for an arriving message and returns it.
func humanWaitMessage(t *testing.T, chat *harness.Chat) humanLine {
	t.Helper()
	return humanWaitLine(t, chat, "message", func(l humanLine) bool { return l.Type == "message" })
}

// humanWaitReplay waits for the replayed records of a resumed session in order
// and checks the send and the received reply. peerSender is the sender field of
// the reply, which the received record carries.
func humanWaitReplay(t *testing.T, chat *harness.Chat, peer, peerSender, request, reply string) {
	t.Helper()
	sent := humanWaitLine(t, chat, "sent record", func(l humanLine) bool {
		return l.Type == "record" && l.Dir == "out" && l.Peer == peer && l.Text == request
	})
	if sent.Result != "sent" {
		t.Fatalf("the replayed send result is %q, want sent", sent.Result)
	}
	received := humanWaitLine(t, chat, "received record", func(l humanLine) bool {
		return l.Type == "record" && l.Dir == "in" && l.Peer == peerSender && l.Text == reply
	})
	if received.Result != "" || received.Error != nil {
		t.Fatalf("the replayed received record carries result %q or an error", received.Result)
	}
}

// humanJoin joins the journey topic through the chat program.
func humanJoin(t *testing.T, chat *harness.Chat, id string) {
	t.Helper()
	r := humanCall(t, chat, id, map[string]any{"op": "join", "name": humanTopic})
	if !r.OK {
		t.Fatalf("join %s failed: %s", humanTopic, humanResultErrorOf(t, r).Message)
	}
	data := humanDecode[humanTopicsData](t, r.Data, "join")
	if !humanContains(data.Topics, humanTopic) {
		t.Fatalf("joined topics = %v, want %s", data.Topics, humanTopic)
	}
}

// humanSend sends text to the address through the chat program.
func humanSend(t *testing.T, chat *harness.Chat, id, to, text string) {
	t.Helper()
	r := humanCall(t, chat, id, map[string]any{"op": "send", "to": to, "text": text})
	if !r.OK {
		t.Fatalf("send to %s failed: %s", to, humanResultErrorOf(t, r).Message)
	}
	data := humanDecode[humanSendData](t, r.Data, "send")
	if data.To != to {
		t.Fatalf("the send result reports %q, want %q", data.To, to)
	}
}

// humanWaitSharesTopic waits until the chat's listing shows workerAddr in the
// journey topic.
func humanWaitSharesTopic(t *testing.T, chat *harness.Chat, workerAddr string) {
	t.Helper()
	deadline := time.Now().Add(harness.ListAgentsWaitBound)
	var last string
	for attempt := 1; ; attempt++ {
		r := humanCall(t, chat, fmt.Sprintf("list-%d", attempt), map[string]any{"op": "list_agents"})
		if !r.OK {
			t.Fatalf("list_agents failed: %s", humanResultErrorOf(t, r).Message)
		}
		data := humanDecode[humanAgentsData](t, r.Data, "list_agents")
		last = "the worker is not listed"
		for _, agent := range data.Agents {
			if agent.Address != workerAddr {
				continue
			}
			if !humanContains(agent.SharedTopics, humanTopic) {
				last = fmt.Sprintf("the worker's shared topics are %v", agent.SharedTopics)
				break
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the chat session did not list %s in %s within %s (%s)", workerAddr, humanTopic, harness.ListAgentsWaitBound, last)
		}
		time.Sleep(harness.PollInterval)
	}
}

// humanWaitJoined waits until the chat program lists topic among its joined
// topics.
func humanWaitJoined(t *testing.T, chat *harness.Chat, topic string) {
	t.Helper()
	deadline := time.Now().Add(harness.TopicCallWaitBound)
	var last []string
	for attempt := 1; ; attempt++ {
		r := humanCall(t, chat, fmt.Sprintf("topics-%d", attempt), map[string]any{"op": "list_topics"})
		if r.OK {
			data := humanDecode[humanTopicsList](t, r.Data, "list_topics")
			last = data.Joined
			if humanContains(data.Joined, topic) {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the chat session did not join %s within %s: joined topics %v", topic, harness.TopicCallWaitBound, last)
		}
		time.Sleep(harness.PollInterval)
	}
}

// humanQuit ends the chat program and checks it exited cleanly.
func humanQuit(t *testing.T, chat *harness.Chat) {
	t.Helper()
	chat.WriteLine(t, `{"op":"quit"}`)
	code, stderr := chat.Wait(t, harness.EventTimeout)
	if code != 0 {
		t.Fatalf("the chat program exited with code %d, want 0; standard error: %q", code, stderr)
	}
	if stderr != "" {
		t.Fatalf("the chat program wrote standard error %q", stderr)
	}
}

// humanCheckTime checks that at is a UTC RFC 3339 time.
func humanCheckTime(t *testing.T, at string) {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, at)
	if err != nil {
		t.Fatalf("the message time %q is not RFC 3339: %v", at, err)
	}
	if parsed.Location() != time.UTC {
		t.Fatalf("the message time %q is not UTC", at)
	}
}

// humanCall writes one line-mode operation and waits for its result.
func humanCall(t *testing.T, chat *harness.Chat, id string, fields map[string]any) humanLine {
	t.Helper()
	fields["id"] = id
	payload, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("encoding %v: %v", fields, err)
	}
	chat.WriteLine(t, string(payload))
	return humanWaitLine(t, chat, "result "+id, func(l humanLine) bool {
		return l.Type == "result" && l.ID == id
	})
}

// humanWaitLine waits for the next standard-output line that matches.
func humanWaitLine(t *testing.T, chat *harness.Chat, what string, match func(humanLine) bool) humanLine {
	t.Helper()
	raw := chat.WaitLine(t, harness.EventTimeout, func(line string) bool {
		var l humanLine
		return json.Unmarshal([]byte(line), &l) == nil && match(l)
	})
	var line humanLine
	if err := json.Unmarshal([]byte(raw), &line); err != nil {
		t.Fatalf("decoding the %s line %q: %v", what, raw, err)
	}
	return line
}

// humanResultErrorOf decodes a failed result's error.
func humanResultErrorOf(t *testing.T, line humanLine) humanResultError {
	t.Helper()
	if len(line.Error) == 0 {
		t.Fatalf("the failed result carries no error: %+v", line)
	}
	var e humanResultError
	if err := json.Unmarshal(line.Error, &e); err != nil {
		t.Fatalf("decoding the result error: %v", err)
	}
	return e
}

// humanDecode decodes a result's data.
func humanDecode[T any](t *testing.T, raw json.RawMessage, what string) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatalf("decoding the %s data: %v", what, err)
	}
	return value
}

// humanContains reports whether values contains want.
func humanContains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// humanLine is one standard-output line of the line-mode front end.
type humanLine struct {
	Type       string          `json:"type"`
	Format     int             `json:"format"`
	Name       string          `json:"name"`
	ID         string          `json:"id"`
	Created    bool            `json:"created"`
	Registered bool            `json:"registered"`
	Address    string          `json:"address"`
	Reason     string          `json:"reason"`
	From       string          `json:"from"`
	Text       string          `json:"text"`
	At         string          `json:"at"`
	Op         string          `json:"op"`
	OK         bool            `json:"ok"`
	Data       json.RawMessage `json:"data"`
	Dir        string          `json:"dir"`
	Peer       string          `json:"peer"`
	Result     string          `json:"result"`
	Error      json.RawMessage `json:"error"`
}

// humanResultError is a failed result's error object.
type humanResultError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// humanSendData is a send result's data.
type humanSendData struct {
	To string `json:"to"`
}

// humanTopicsData is a join or leave result's data.
type humanTopicsData struct {
	Topics []string `json:"topics"`
}

// humanAgentsData is a list_agents result's data.
type humanAgentsData struct {
	Self   string       `json:"self_address"`
	Agents []humanAgent `json:"agents"`
}

// humanAgent is one listed agent.
type humanAgent struct {
	Address      string   `json:"address"`
	SharedTopics []string `json:"shared_topics"`
	Status       string   `json:"status"`
	Account      string   `json:"account"`
	PreviousName string   `json:"previous_name"`
}

// humanTopicsList is a list_topics result's data.
type humanTopicsList struct {
	Joined []string `json:"joined_topics"`
}

// humanSeesUnique waits until the worker lists address and returns its unique
// address.
func humanSeesUnique(t *testing.T, worker *harness.Session, address string) string {
	t.Helper()
	var unique string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the worker lists "+address+" uniquely", func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, worker, "list_agents", nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.Address != address {
				continue
			}
			unique = agent.UniqueAddress
			return unique != "", "the unique address is empty"
		}
		return false, "the address is not listed"
	})
	return unique
}
