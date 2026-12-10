//go:build e2e

package e2e

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// peer chat processes in these tests write the line-mode records of
// design-chat "Line Mode"; the bounds below cover one operation and one
// program's exit on an idle local Broker.
const (
	// chatResultBound covers one operation: a send waits at most 30 seconds and
	// every other operation at most 10, so 30 seconds plus margin covers either.
	chatResultBound = 40 * time.Second

	// chatExitBound covers a line-mode program ending after its input closes.
	chatExitBound = 30 * time.Second

	// chatStableWindow is a deliberate negative observation: one second is long
	// enough for a wrong re-registration or delivery to surface.
	chatStableWindow = 1 * time.Second
)

// chatEvent is one line-mode output record. The fields of every record type
// share one struct because the value types do not collide: id is a string in
// both session and result, and error is left raw because it is an object in a
// result and a string in a message record.
type chatEvent struct {
	Type          string          `json:"type"`
	Format        int             `json:"format"`
	Name          string          `json:"name"`
	ID            string          `json:"id"`
	Created       bool            `json:"created"`
	Registered    bool            `json:"registered"`
	Address       string          `json:"address"`
	Reason        string          `json:"reason"`
	DefaultTopics []string        `json:"default_topics"`
	Message       string          `json:"message"`
	Op            string          `json:"op"`
	OK            bool            `json:"ok"`
	From          string          `json:"from"`
	Text          string          `json:"text"`
	At            string          `json:"at"`
	Dir           string          `json:"dir"`
	Peer          string          `json:"peer"`
	Result        string          `json:"result"`
	Error         json.RawMessage `json:"error"`
	Data          json.RawMessage `json:"data"`
}

// chatError is the error object of a failed result.
type chatError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type chatAgentData struct {
	Address       string   `json:"address"`
	UniqueAddress string   `json:"unique_address"`
	SharedTopics  []string `json:"shared_topics"`
	Status        string   `json:"status"`
	Account       string   `json:"account"`
	PreviousName  string   `json:"previous_name"`
}

type chatListAgentsData struct {
	SelfAddress       string          `json:"self_address"`
	SelfUniqueAddress string          `json:"self_unique_address"`
	Agents            []chatAgentData `json:"agents"`
}

type chatTopicData struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

type chatListTopicsData struct {
	JoinedTopics []string        `json:"joined_topics"`
	PublicTopics []chatTopicData `json:"public_topics"`
}

// chatChangeTopicsData is the data of a join or leave result: the joined
// topics after the change.
type chatChangeTopicsData struct {
	Topics []string `json:"topics"`
}

type chatListRow struct {
	Name    string
	ID      string
	Running string
	Created string
}

// chatListDocument is the document of peers chat list --json.
type chatListDocument struct {
	Format   int             `json:"format"`
	Sessions []chatListEntry `json:"sessions"`
}

// chatListEntry is one session of the peers chat list --json document.
type chatListEntry struct {
	Name      string `json:"name"`
	ID        string `json:"id"`
	Running   bool   `json:"running"`
	CreatedAt string `json:"created_at"`
}

var chatOpSeq atomic.Uint64

func chatParse(line string) (chatEvent, bool) {
	var ev chatEvent
	if err := json.Unmarshal([]byte(line), &ev); err != nil {
		return chatEvent{}, false
	}
	return ev, true
}

// chatAwait waits up to bound for the first output line that matches and
// returns the parsed record. It searches every line the process has written,
// not a cursor, so a caller may wait for a later record after an earlier one.
func chatAwait(t *testing.T, c *harness.Chat, bound time.Duration, what string, match func(chatEvent) bool) chatEvent {
	t.Helper()
	var found chatEvent
	harness.Eventually(t, bound, what, func() (bool, string) {
		for _, line := range c.Lines() {
			ev, ok := chatParse(line)
			if !ok || !match(ev) {
				continue
			}
			found = ev
			return true, ""
		}
		return false, fmt.Sprintf("no matching record; lines so far: %q", c.Lines())
	})
	return found
}

// chatAwaitFrom is chatAwait over the lines written after mark, so a test can
// wait for a record that follows an event such as a Broker restart.
func chatAwaitFrom(t *testing.T, c *harness.Chat, mark int, bound time.Duration, what string, match func(chatEvent) bool) chatEvent {
	t.Helper()
	var found chatEvent
	harness.Eventually(t, bound, what, func() (bool, string) {
		lines := c.Lines()
		if len(lines) < mark {
			return false, "the process rewrote its output"
		}
		for _, line := range lines[mark:] {
			ev, ok := chatParse(line)
			if !ok || !match(ev) {
				continue
			}
			found = ev
			return true, ""
		}
		return false, fmt.Sprintf("no matching record after line %d; lines so far: %q", mark, lines)
	})
	return found
}

// chatTypeCount returns the number of output records of one type.
func chatTypeCount(c *harness.Chat, typ string) int {
	return chatTypeCountFrom(c, 0, typ)
}

// chatTypeCountFrom returns the number of output records of one type after
// line mark.
func chatTypeCountFrom(c *harness.Chat, mark int, typ string) int {
	lines := c.Lines()
	if mark < 0 || mark > len(lines) {
		mark = len(lines)
	}
	count := 0
	for _, line := range lines[mark:] {
		if ev, ok := chatParse(line); ok && ev.Type == typ {
			count++
		}
	}
	return count
}

func chatAwaitRegistered(t *testing.T, c *harness.Chat) chatEvent {
	t.Helper()
	return chatAwait(t, c, harness.EventTimeout, "the session registers with the Broker", func(ev chatEvent) bool {
		return ev.Type == "state" && ev.Registered
	})
}

// chatOp writes one input operation and returns its result record.
func chatOp(t *testing.T, c *harness.Chat, op map[string]any) chatEvent {
	t.Helper()
	id := fmt.Sprintf("op-%d", chatOpSeq.Add(1))
	op["id"] = id
	data, err := json.Marshal(op)
	if err != nil {
		t.Fatalf("encoding the %v operation: %v", op["op"], err)
	}
	c.WriteLine(t, string(data))
	return chatAwait(t, c, chatResultBound, "the result of operation "+id, func(ev chatEvent) bool {
		return ev.Type == "result" && ev.ID == id
	})
}

func chatData[T any](t *testing.T, ev chatEvent) T {
	t.Helper()
	var value T
	if len(ev.Data) == 0 {
		t.Fatalf("the %q result carries no data", ev.Op)
	}
	if err := json.Unmarshal(ev.Data, &value); err != nil {
		t.Fatalf("decoding the %q result data: %v", ev.Op, err)
	}
	return value
}

// chatErrorOf returns the error object of a failed result.
func chatErrorOf(t *testing.T, ev chatEvent) chatError {
	t.Helper()
	if len(ev.Error) == 0 {
		t.Fatalf("the %q result failed without an error object: %+v", ev.Op, ev)
	}
	var value chatError
	if err := json.Unmarshal(ev.Error, &value); err != nil {
		t.Fatalf("decoding the %q error: %v", ev.Op, err)
	}
	return value
}

// chatMustOK fails the test when an operation result is an error.
func chatMustOK(t *testing.T, ev chatEvent) chatEvent {
	t.Helper()
	if !ev.OK {
		t.Fatalf("operation %q failed: %s (code %s)", ev.Op, chatErrorOf(t, ev).Message, chatErrorOf(t, ev).Code)
	}
	return ev
}

func chatJoin(t *testing.T, c *harness.Chat, topic string) []string {
	t.Helper()
	ev := chatMustOK(t, chatOp(t, c, map[string]any{"op": "join", "name": topic}))
	return chatData[chatChangeTopicsData](t, ev).Topics
}

func chatLeave(t *testing.T, c *harness.Chat, topic string) []string {
	t.Helper()
	ev := chatMustOK(t, chatOp(t, c, map[string]any{"op": "leave", "name": topic}))
	return chatData[chatChangeTopicsData](t, ev).Topics
}

func chatJoinDefault(t *testing.T, c *harness.Chat) chatEvent {
	t.Helper()
	return chatOp(t, c, map[string]any{"op": "join"})
}

func chatLeaveDefault(t *testing.T, c *harness.Chat) chatEvent {
	t.Helper()
	return chatOp(t, c, map[string]any{"op": "leave"})
}

func chatSelf(t *testing.T, c *harness.Chat) chatListAgentsData {
	t.Helper()
	ev := chatMustOK(t, chatOp(t, c, map[string]any{"op": "list_agents"}))
	return chatData[chatListAgentsData](t, ev)
}

func chatTopics(t *testing.T, c *harness.Chat) chatListTopicsData {
	t.Helper()
	ev := chatMustOK(t, chatOp(t, c, map[string]any{"op": "list_topics"}))
	return chatData[chatListTopicsData](t, ev)
}

// chatWaitTopics waits until a list_topics operation reports exactly want.
func chatWaitTopics(t *testing.T, c *harness.Chat, want ...string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the joined topics are "+fmt.Sprint(want), func() (bool, string) {
		got := chatTopics(t, c)
		return chatSameSet(got.JoinedTopics, want), fmt.Sprintf("joined topics are %v", got.JoinedTopics)
	})
}

// chatStayTopics checks over a window that list_topics keeps reporting want.
func chatStayTopics(t *testing.T, c *harness.Chat, want ...string) {
	t.Helper()
	harness.Consistently(t, chatStableWindow, "the joined topics stay "+fmt.Sprint(want), func() (bool, string) {
		got := chatTopics(t, c)
		if !chatSameSet(got.JoinedTopics, want) {
			return false, fmt.Sprintf("joined topics are %v", got.JoinedTopics)
		}
		return true, ""
	})
}

func chatSameSet(got, want []string) bool {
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

// chatStartNew starts "peers chat new" in workdir and waits for its session
// record and first registration.
func chatStartNew(t *testing.T, host *harness.Node, name, workdir string) (*harness.Chat, chatEvent) {
	t.Helper()
	c := host.StartChat(t, harness.ChatSpec{Args: []string{"new", name}, Workdir: workdir})
	session := chatAwait(t, c, harness.EventTimeout, "the session record of "+name, func(ev chatEvent) bool {
		return ev.Type == "session"
	})
	chatAwaitRegistered(t, c)
	return c, session
}

// chatStartNewWithTopics starts "peers chat new" with the topics named by
// --topic, then waits for its session record and first registration.
func chatStartNewWithTopics(t *testing.T, host *harness.Node, name, workdir string, topics ...string) (*harness.Chat, chatEvent) {
	t.Helper()
	args := []string{"new", name}
	for _, topic := range topics {
		args = append(args, "--topic", topic)
	}
	c := host.StartChat(t, harness.ChatSpec{Args: args, Workdir: workdir})
	session := chatAwait(t, c, harness.EventTimeout, "the session record of "+name, func(ev chatEvent) bool {
		return ev.Type == "session"
	})
	chatAwaitRegistered(t, c)
	return c, session
}

// chatStartResume starts "peers chat resume" and waits for its session record
// and first registration.
func chatStartResume(t *testing.T, host *harness.Node, nameOrID, workdir string) (*harness.Chat, chatEvent) {
	t.Helper()
	c := host.StartChat(t, harness.ChatSpec{Args: []string{"resume", nameOrID}, Workdir: workdir})
	session := chatAwait(t, c, harness.EventTimeout, "the session record of "+nameOrID, func(ev chatEvent) bool {
		return ev.Type == "session"
	})
	chatAwaitRegistered(t, c)
	return c, session
}

// chatStop closes standard input and requires a clean exit.
func chatStop(t *testing.T, c *harness.Chat) {
	t.Helper()
	c.CloseInput(t)
	code, stderr := c.Wait(t, chatExitBound)
	if code != 0 {
		t.Fatalf("chat exit code = %d, want 0; standard error: %q", code, stderr)
	}
}

// chatRun runs one command of the peers binary to completion on the node.
func chatRun(t *testing.T, host *harness.Node, args ...string) harness.ExecResult {
	t.Helper()
	bin := harness.BuildBinary(t, runtime.GOOS, runtime.GOARCH, "peers_testenv")
	return host.Exec(t, append([]string{bin}, args...), nil)
}

func chatList(t *testing.T, host *harness.Node) []chatListRow {
	t.Helper()
	res := chatRun(t, host, "chat", "list")
	if res.ExitCode != 0 {
		t.Fatalf("peers chat list exit code = %d; standard error: %q", res.ExitCode, res.Stderr)
	}
	var rows []chatListRow
	for _, line := range strings.Split(res.Stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[0] == "NAME" {
			continue
		}
		rows = append(rows, chatListRow{Name: fields[0], ID: fields[1], Running: fields[2], Created: fields[3]})
	}
	return rows
}

// chatListJSON runs peers chat list --json to completion, requires exit 0 and
// one compact JSON value on one line, and returns the document and the raw
// standard output.
func chatListJSON(t *testing.T, host *harness.Node) (chatListDocument, string) {
	t.Helper()
	res := chatRun(t, host, "chat", "list", "--json")
	if res.ExitCode != 0 {
		t.Fatalf("peers chat list --json exit code = %d; standard error: %q", res.ExitCode, res.Stderr)
	}
	dec := json.NewDecoder(strings.NewReader(res.Stdout))
	var doc chatListDocument
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("decoding the chat list document: %v; standard output: %q", err, res.Stdout)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		t.Fatalf("the chat list output holds more than one value: %q (decoding the second: %v)", res.Stdout, err)
	}
	if !strings.HasPrefix(res.Stdout, `{"format":1,`) || !strings.HasSuffix(res.Stdout, "\n") || strings.Count(res.Stdout, "\n") != 1 {
		t.Fatalf("the chat list output is not one line beginning with format 1: %q", res.Stdout)
	}
	return doc, res.Stdout
}

func chatFindRow(rows []chatListRow, name string) (chatListRow, bool) {
	for _, row := range rows {
		if row.Name == name {
			return row, true
		}
	}
	return chatListRow{}, false
}

func chatConfig(alias, listen string) string {
	return harness.ConfigYAML(
		harness.FastTimers,
		"broker:\n  alias: "+yamlString(alias)+"\n  listen: "+yamlString(listen),
	)
}

// chatBroker starts a Broker with an explicit alias and listen address and
// returns its handle and the address it actually used.
func chatBroker(t *testing.T, host *harness.Node, alias string, extra ...string) (harness.BrokerStart, string) {
	t.Helper()
	listen := host.FreeAddr(t)
	parts := append([]string{chatConfig(alias, listen)}, extra...)
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: harness.ConfigYAML(parts...)})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start, start.Address(listen)
}

func chatOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func chatPairKey(t *testing.T, op *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := op.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func chatConnect(t *testing.T, op *harness.Session, address, key string) {
	t.Helper()
	r := op.Call(t, "connect_broker", map[string]any{"address": address, "key": key})
	r.MustOK(t)
}

func chatWaitPeer(t *testing.T, host *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" is connected", func() (bool, string) {
		resp, detail := host.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == alias && broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return true, ""
			}
		}
		return false, "the peer is not connected"
	})
}

// chatPairedHosts starts two local hosts, pairs their Brokers and ends the
// operator sessions, returning the nodes and brokers with only the link and
// each Broker's local socket left.
func chatPairedHosts(t *testing.T) (a, b *harness.Node, startA, startB harness.BrokerStart) {
	t.Helper()
	a = harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-a"})
	b = harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-b"})
	startA, _ = chatBroker(t, a, "hostA")
	startB, listenB := chatBroker(t, b, "hostB")

	opA := chatOperator(t, a)
	opB := chatOperator(t, b)
	key := chatPairKey(t, opB)
	chatConnect(t, opA, listenB, key.Key)
	chatWaitPeer(t, a, "hostB")
	chatWaitPeer(t, b, "hostA")
	opA.End(t)
	opB.End(t)
	return a, b, startA, startB
}

func chatWorker(t *testing.T, host *harness.Node, name, workdir string) (*harness.Session, mcpserver.ListAgentsOut) {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true, Workdir: workdir})
	return s, chatWaitRegistered(t, s, name)
}

func chatWaitRegistered(t *testing.T, s *harness.Session, name string) mcpserver.ListAgentsOut {
	t.Helper()
	var out mcpserver.ListAgentsOut
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the session "+name+" is registered", func(deadline time.Time) (bool, string) {
		var state string
		out, state = pollDecode[mcpserver.ListAgentsOut](t, deadline, s, "list_agents", nil)
		if state != "" {
			return false, state
		}
		if got, _, _ := chatSplitAddress(out.Self); got != name {
			return false, "self_address is " + out.Self
		}
		return true, ""
	})
	return out
}

func chatJoinTopic(t *testing.T, s *harness.Session, topic string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.TopicCallWaitBound, "join_topic "+topic, func(deadline time.Time) (bool, string) {
		r, err := s.PollCallWithin(t, deadline, harness.TopicCallPollBound, "join_topic", map[string]any{"name": topic})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		return true, ""
	})
}

// chatWaitVisible waits until observer lists an agent with the given name and
// returns its address.
func chatWaitVisible(t *testing.T, observer *harness.Session, name string) string {
	t.Helper()
	var address string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the agent "+name+" is visible", func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, observer, "list_agents", nil)
		if state != "" {
			return false, state
		}
		agent, ok := chatFindAgent(out, name)
		if !ok {
			return false, name + " is not listed"
		}
		address = agent.Address
		return true, ""
	})
	return address
}

// chatStayInvisible checks over a window that observer does not list name.
func chatStayInvisible(t *testing.T, observer *harness.Session, name string) {
	t.Helper()
	harness.ConsistentlyPoll(t, chatStableWindow, harness.ListAgentsPollBound, "the agent "+name+" stays invisible", nil, func(deadline time.Time) harness.Observation {
		out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, observer, "list_agents", nil)
		if state != "" {
			return harness.Unobservable(state)
		}
		if _, ok := chatFindAgent(out, name); ok {
			return harness.Observed(false, name+" is listed")
		}
		return harness.Observed(true, "")
	})
}

// chatFindDataAgent finds an agent in a line-mode list_agents result.
func chatFindDataAgent(agents []chatAgentData, name string) (chatAgentData, bool) {
	for _, agent := range agents {
		if got, _, _ := chatSplitAddress(agent.Address); got == name {
			return agent, true
		}
	}
	return chatAgentData{}, false
}

func chatFindAgent(out mcpserver.ListAgentsOut, name string) (mcpserver.AgentOut, bool) {
	for _, agent := range out.Agents {
		if got, _, _ := chatSplitAddress(agent.Address); got == name {
			return agent, true
		}
	}
	return mcpserver.AgentOut{}, false
}

func chatSplitAddress(address string) (name, ref, alias string) {
	if hash := strings.LastIndexByte(address, '#'); hash >= 0 {
		address = address[:hash]
	}
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return strings.TrimSpace(address), "", ""
	}
	name, alias = address[:at], address[at+1:]
	if open := strings.LastIndexByte(name, '['); open >= 0 && strings.HasSuffix(name, "]") {
		ref = name[open+1 : len(name)-1]
		name = name[:open]
	}
	return strings.TrimSpace(name), strings.TrimSpace(ref), strings.TrimSpace(alias)
}

func chatEnvelopeBody(t *testing.T, content string) string {
	t.Helper()
	openEnd := strings.Index(content, ">\n")
	if openEnd < 0 {
		t.Fatalf("the delivered content has no envelope opening line: %.80q", content)
	}
	body := content[openEnd+2:]
	const closing = "\n</cross-session-message>"
	if !strings.HasSuffix(body, closing) {
		t.Fatalf("the delivered content has no envelope closing tag: %.80q", content)
	}
	return strings.TrimSuffix(body, closing)
}

func chatMark(prefix string) string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("chat_test: reading random bytes: %v", err))
	}
	return prefix + hex.EncodeToString(b[:])
}

// chatHomeSnapshot hashes every regular file under dir, recursively.
func chatHomeSnapshot(t *testing.T, dir string) map[string][sha256.Size]byte {
	t.Helper()
	files := make(map[string][sha256.Size]byte)
	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[path] = sha256.Sum256(data)
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotting %s: %v", dir, err)
	}
	return files
}

// chatCheckNoNewSecrets checks that no file under dir that is new or changed
// since before holds a private key or a certificate.
func chatCheckNoNewSecrets(t *testing.T, dir string, before map[string][sha256.Size]byte) {
	t.Helper()
	for path, sum := range chatHomeSnapshot(t, dir) {
		if old, ok := before[path]; ok && old == sum {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		if bytes.Contains(data, []byte("PRIVATE KEY")) {
			t.Fatalf("the chat run wrote a private key to %s", path)
		}
		if bytes.Contains(data, []byte("BEGIN CERTIFICATE")) {
			t.Fatalf("the chat run wrote a certificate to %s", path)
		}
	}
}

// chatExpectMessage waits for an arriving message record with text and returns
// it.
func chatExpectMessage(t *testing.T, c *harness.Chat, text string) chatEvent {
	t.Helper()
	return chatAwait(t, c, harness.EventTimeout, "the arriving message "+text, func(ev chatEvent) bool {
		return ev.Type == "message" && ev.Text == text
	})
}

// chatSendFromWorker sends one message from a simulated session to address and
// requires success.
func chatSendFromWorker(t *testing.T, worker *harness.Session, address, text string) {
	t.Helper()
	r := worker.Call(t, "send_message", map[string]any{"to": address, "message": text})
	if r.IsError {
		t.Fatalf("the send to %s failed: %s (code %s)", address, r.Text, r.Code())
	}
}

// chatExpectFrame waits for a frame delivered to worker and checks its body and
// that the sender field carries the sending Broker's fingerprint.
func chatExpectFrame(t *testing.T, worker *harness.Session, from, text string) {
	t.Helper()
	frame := worker.WaitFrame(t, harness.EventTimeout)
	if !strings.HasPrefix(frame.FromName, from+"#") || !chatSenderFingerprint(frame.FromName) {
		t.Fatalf("the delivered message is signed %q, want %q and a 12-digit fingerprint", frame.FromName, from)
	}
	if body := chatEnvelopeBody(t, frame.Content); body != text {
		t.Fatalf("the delivered body is %q, want %q", body, text)
	}
}

// chatExpectSender is chatExpectFrame with the exact fingerprint prefix.
func chatExpectSender(t *testing.T, worker *harness.Session, from, fingerprint, text string) {
	t.Helper()
	frame := worker.WaitFrame(t, harness.EventTimeout)
	want := from + "#" + fingerprint[:12]
	if frame.FromName != want {
		t.Fatalf("the delivered message is signed %q, want %q", frame.FromName, want)
	}
	if body := chatEnvelopeBody(t, frame.Content); body != text {
		t.Fatalf("the delivered body is %q, want %q", body, text)
	}
}

// chatSenderFingerprint reports whether field ends in "#" and 12 lowercase hex
// digits.
func chatSenderFingerprint(field string) bool {
	hash := strings.LastIndexByte(field, '#')
	if hash < 0 || len(field)-hash-1 != 12 {
		return false
	}
	for i := hash + 1; i < len(field); i++ {
		c := field[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// chatHostFingerprint returns the Broker's own fingerprint from its status.
func chatHostFingerprint(t *testing.T, node *harness.Node) string {
	t.Helper()
	resp, detail := node.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("status: %v", detail)
	}
	return hex.EncodeToString(resp.GetFingerprint())
}

// chatProcSocketInodes returns the inodes of every socket a process holds.
func chatProcSocketInodes(t *testing.T, pid int) []uint64 {
	t.Helper()
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	var inodes []uint64
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		if !strings.HasPrefix(target, "socket:[") {
			continue
		}
		inode, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(target, "socket:["), "]"), 10, 64)
		if err != nil {
			t.Fatalf("parsing socket inode from %q: %v", target, err)
		}
		inodes = append(inodes, inode)
	}
	return inodes
}

// chatProcFilePaths returns every regular file a process has open.
func chatProcFilePaths(t *testing.T, pid int) []string {
	t.Helper()
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	var paths []string
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		if strings.HasPrefix(target, "/") {
			paths = append(paths, target)
		}
	}
	return paths
}

type chatUnixSocket struct {
	State uint64
	Type  uint64
	Path  string
}

// chatUnixSockets reads the kernel's Unix socket table keyed by inode.
func chatUnixSockets(t *testing.T) map[uint64]chatUnixSocket {
	t.Helper()
	data, err := os.ReadFile("/proc/net/unix")
	if err != nil {
		t.Fatalf("reading /proc/net/unix: %v", err)
	}
	sockets := make(map[uint64]chatUnixSocket)
	for index, line := range strings.Split(string(data), "\n") {
		if index == 0 || strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 7 {
			continue
		}
		inode, err := strconv.ParseUint(fields[6], 10, 64)
		if err != nil {
			continue
		}
		state, _ := strconv.ParseUint(fields[5], 16, 64)
		typ, _ := strconv.ParseUint(fields[4], 16, 64)
		path := ""
		if len(fields) >= 8 {
			path = fields[7]
		}
		sockets[inode] = chatUnixSocket{State: state, Type: typ, Path: path}
	}
	return sockets
}

// chatTCPInodes returns the inodes of every TCP socket in the network
// namespace, IPv4 and IPv6.
func chatTCPInodes(t *testing.T) map[uint64]bool {
	t.Helper()
	inodes := make(map[uint64]bool)
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		for index, line := range strings.Split(string(data), "\n") {
			if index == 0 || strings.TrimSpace(line) == "" {
				continue
			}
			fields := strings.Fields(line)
			if len(fields) < 10 {
				continue
			}
			inode, err := strconv.ParseUint(fields[9], 10, 64)
			if err != nil {
				continue
			}
			inodes[inode] = true
		}
	}
	return inodes
}

// chatConnectedUnix returns the connected Unix sockets a process holds.
func chatConnectedUnix(t *testing.T, pid int) map[uint64]chatUnixSocket {
	t.Helper()
	table := chatUnixSockets(t)
	connected := make(map[uint64]chatUnixSocket)
	for _, inode := range chatProcSocketInodes(t, pid) {
		socket, ok := table[inode]
		if ok && socket.State == 3 {
			connected[inode] = socket
		}
	}
	return connected
}

// chatCheckLocalOnly checks that every socket the client process holds is a
// Unix stream socket connected to nothing but the local Broker, and that it
// opened no identity key material. It returns the client's socket inodes.
func chatCheckLocalOnly(t *testing.T, pid int) map[uint64]chatUnixSocket {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("reading /proc is available on Linux only")
	}
	table := chatUnixSockets(t)
	tcp := chatTCPInodes(t)
	client := make(map[uint64]chatUnixSocket)
	for _, inode := range chatProcSocketInodes(t, pid) {
		if tcp[inode] {
			t.Fatalf("the client holds TCP socket %d, want only the local Broker's Unix socket", inode)
		}
		socket, ok := table[inode]
		if !ok {
			t.Fatalf("the client holds socket %d, which is not a Unix socket", inode)
		}
		if socket.State != 3 {
			t.Fatalf("the client's Unix socket %d is in state %d, want connected (3)", inode, socket.State)
		}
		if socket.Type != 1 {
			t.Fatalf("the client's Unix socket %d has type %d, want a stream socket (1)", inode, socket.Type)
		}
		if socket.Path != "" {
			t.Fatalf("the client's Unix socket %d is bound to %q, want an unbound connected endpoint", inode, socket.Path)
		}
		client[inode] = socket
	}
	if len(client) == 0 {
		t.Fatal("the client holds no socket while it exchanges messages")
	}
	for _, path := range chatProcFilePaths(t, pid) {
		if strings.HasSuffix(path, "identity.key") || strings.HasSuffix(path, "identity.crt") {
			t.Fatalf("the client has the identity file %s open", path)
		}
	}
	return client
}

func TestChatCommandTree(t *testing.T) {
	t.Parallel()
	t.Run("REQ-human-channel-001 help and command tree", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-help"})
		help := chatRun(t, host, "chat", "--help")
		if help.ExitCode != 0 {
			t.Fatalf("peers chat --help exit code = %d; standard error: %q", help.ExitCode, help.Stderr)
		}
		if !strings.Contains(help.Stdout, "chat runs a chat session") {
			t.Fatalf("peers chat --help does not describe the client: %q", help.Stdout)
		}
		for _, sub := range []string{"new", "resume", "list", "rename", "delete"} {
			if !strings.Contains(help.Stdout, "\n  "+sub+" ") {
				t.Fatalf("peers chat --help does not list %q: %q", sub, help.Stdout)
			}
		}
		root := chatRun(t, host, "-h")
		if root.ExitCode != 0 {
			t.Fatalf("peers -h exit code = %d", root.ExitCode)
		}
		if !strings.Contains(root.Stdout, "Messaging:") || !strings.Contains(root.Stdout, "chat") {
			t.Fatalf("peers -h does not list the Messaging group: %q", root.Stdout)
		}
	})

	t.Run("REQ-human-channel-034 session cycle", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-cycle"})
		chatBroker(t, host, "cycle")
		ws := host.Workspace(t, "plain", "", "")

		chat, session := chatStartNew(t, host, "alice", ws)
		id := session.ID
		chatStop(t, chat)

		rows := chatList(t, host)
		row, ok := chatFindRow(rows, "alice")
		if !ok || row.ID != id {
			t.Fatalf("peers chat list = %+v, want alice with id %s", rows, id)
		}

		resumed, record := chatStartResume(t, host, "alice", ws)
		if record.Created || record.ID != id {
			t.Fatalf("resume alice reports created=%v id=%q, want created=false id=%q", record.Created, record.ID, id)
		}
		chatStop(t, resumed)

		if res := chatRun(t, host, "chat", "rename", "alice", "carol"); res.ExitCode != 0 {
			t.Fatalf("peers chat rename exit code = %d; standard error: %q", res.ExitCode, res.Stderr)
		}
		rows = chatList(t, host)
		if _, ok := chatFindRow(rows, "alice"); ok {
			t.Fatalf("after the rename the list still shows alice: %+v", rows)
		}
		row, ok = chatFindRow(rows, "carol")
		if !ok || row.ID != id {
			t.Fatalf("after the rename the list = %+v, want carol with id %s", rows, id)
		}

		if res := chatRun(t, host, "chat", "delete", "carol"); res.ExitCode != 0 {
			t.Fatalf("peers chat delete exit code = %d; standard error: %q", res.ExitCode, res.Stderr)
		}
		if rows := chatList(t, host); len(rows) != 0 {
			t.Fatalf("after the delete the list = %+v, want none", rows)
		}
	})
}

func TestChatMessagingSameHost(t *testing.T) {
	t.Parallel()
	t.Run("REQ-human-channel-002 registers under its name", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-register"})
		chatBroker(t, host, "local")
		ws := host.Workspace(t, "plain", "", "")

		worker, _ := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		chat, _ := chatStartNew(t, host, "alice", ws)
		defer chatStop(t, chat)
		selfOut := chatSelf(t, chat)
		self := selfOut.SelfAddress
		if name, _, _ := chatSplitAddress(self); name != "alice" {
			t.Fatalf("the chat session's address is %q, want alice", self)
		}
		fp := chatHostFingerprint(t, host)
		if !strings.HasSuffix(selfOut.SelfUniqueAddress, "@"+fp[:12]) {
			t.Fatalf("the chat session's unique address is %q, want it to end with %q", selfOut.SelfUniqueAddress, fp[:12])
		}
		chatJoin(t, chat, "t1")

		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "worker lists alice", func(deadline time.Time) (bool, string) {
			out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, worker, "list_agents", nil)
			if state != "" {
				return false, state
			}
			var seen []string
			for _, agent := range out.Agents {
				if name, _, _ := chatSplitAddress(agent.Address); name == "alice" {
					seen = append(seen, agent.Address)
					if agent.Address != self {
						return false, fmt.Sprintf("worker lists alice as %q, want %q", agent.Address, self)
					}
					if agent.UniqueAddress != selfOut.SelfUniqueAddress {
						return false, fmt.Sprintf("worker lists alice uniquely as %q, want %q", agent.UniqueAddress, selfOut.SelfUniqueAddress)
					}
					if !strings.HasSuffix(agent.UniqueAddress, "@"+fp[:12]) {
						return false, fmt.Sprintf("worker lists alice uniquely as %q, want the host fingerprint %q", agent.UniqueAddress, fp[:12])
					}
				}
			}
			if len(seen) != 1 || seen[0] != self {
				return false, fmt.Sprintf("worker lists %v, want exactly %s", seen, self)
			}
			return true, ""
		})
	})

	t.Run("REQ-human-channel-003 join and leave", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-join-leave"})
		chatBroker(t, host, "local")
		ws := host.Workspace(t, "plain", "", "")

		worker, _ := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		chat, _ := chatStartNew(t, host, "alice", ws)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		if got := chatWaitVisible(t, worker, "alice"); got != self {
			t.Fatalf("worker lists alice as %q, want %q", got, self)
		}

		chatLeave(t, chat, "t1")
		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "worker no longer lists alice", func(deadline time.Time) (bool, string) {
			out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, worker, "list_agents", nil)
			if state != "" {
				return false, state
			}
			if _, ok := chatFindAgent(out, "alice"); ok {
				return false, "alice is still listed"
			}
			return true, ""
		})
	})

	t.Run("REQ-human-channel-005 send", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-send"})
		chatBroker(t, host, "local")
		ws := host.Workspace(t, "plain", "", "")

		worker, workerOut := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")
		other, otherOut := chatWorker(t, host, "other", ws)
		defer other.End(t)
		chatJoinTopic(t, other, "t2")

		chat, _ := chatStartNew(t, host, "alice", ws)
		defer chatStop(t, chat)
		chatJoin(t, chat, "t1")
		fp := chatHostFingerprint(t, host)
		chatSelfOut := chatSelf(t, chat)

		text := chatMark("visible-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": workerOut.Self, "text": text}))
		chatExpectSender(t, worker, chatSelfOut.SelfAddress, fp, text)

		uniqueText := chatMark("visible-unique-")
		if workerOut.SelfUniqueAddress == "" {
			t.Fatal("the worker's unique address is empty")
		}
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": workerOut.SelfUniqueAddress, "text": uniqueText}))
		chatExpectSender(t, worker, chatSelfOut.SelfAddress, fp, uniqueText)

		invisible := chatOp(t, chat, map[string]any{"op": "send", "to": otherOut.Self, "text": "no shared topic"})
		if invisible.OK {
			t.Fatal("the send to an agent sharing no topic succeeded")
		}
		if code := chatErrorOf(t, invisible).Code; code != "not_visible" {
			t.Fatalf("the send failed with code %q, want not_visible", code)
		}
		if msg := chatErrorOf(t, invisible).Message; !strings.HasPrefix(msg, "Not sent") {
			t.Fatalf("the failure text is %q, want it to begin with Not sent", msg)
		}
		harness.Consistently(t, chatStableWindow, "the invisible target receives nothing", func() (bool, string) {
			if n := len(other.Fake().Frames()); n != 0 {
				return false, fmt.Sprintf("the target has %d frames", n)
			}
			return true, ""
		})
	})

	t.Run("REQ-human-channel-007 agent exists only while running", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-lifetime"})
		chatBroker(t, host, "local")
		ws := host.Workspace(t, "plain", "", "")

		worker, _ := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		chat, _ := chatStartNew(t, host, "alice", ws)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, worker, "alice")
		chatStop(t, chat)

		harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the agent is removed", func(deadline time.Time) (bool, string) {
			out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, worker, "list_agents", nil)
			if state != "" {
				return false, state
			}
			if _, ok := chatFindAgent(out, "alice"); ok {
				return false, "alice is still listed"
			}
			return true, ""
		})

		gap := chatMark("while-away-")
		r := worker.Call(t, "send_message", map[string]any{"to": self, "message": gap})
		if !r.IsError || !strings.HasPrefix(r.Text, "Not sent") {
			t.Fatalf("the send to the stopped session returned is_error=%v text=%q, want an error beginning Not sent", r.IsError, r.Text)
		}

		resumed, _ := chatStartResume(t, host, "alice", ws)
		defer chatStop(t, resumed)
		harness.Consistently(t, chatStableWindow, "the message sent while away is not shown", func() (bool, string) {
			for _, line := range resumed.Lines() {
				ev, ok := chatParse(line)
				if ok && ev.Type == "message" && ev.Text == gap {
					return false, "the message sent while away was shown"
				}
			}
			return true, ""
		})
	})
}

func TestChatSessionManagement(t *testing.T) {
	t.Parallel()
	t.Run("REQ-human-channel-013 compliant names", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-names"})
		chatBroker(t, host, "names")
		ws := host.Workspace(t, "plain", "", "")

		chat, _ := chatStartNew(t, host, "alice", ws)
		chatStop(t, chat)

		for _, name := range []string{"Alice", "a@b"} {
			res := chatRun(t, host, "chat", "new", name)
			if res.ExitCode != 1 {
				t.Fatalf("peers chat new %s exit code = %d, want 1", name, res.ExitCode)
			}
			if !strings.Contains(res.Stderr, "the name ") {
				t.Fatalf("peers chat new %s does not state the broken rule: %q", name, res.Stderr)
			}
		}
		rows := chatList(t, host)
		if _, ok := chatFindRow(rows, "Alice"); ok {
			t.Fatalf("the list contains Alice: %+v", rows)
		}
		if _, ok := chatFindRow(rows, "a@b"); ok {
			t.Fatalf("the list contains a@b: %+v", rows)
		}
		if _, ok := chatFindRow(rows, "alice"); !ok {
			t.Fatalf("the list does not contain alice: %+v", rows)
		}
	})

	t.Run("REQ-human-channel-015 resume by name and identifier", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-resume"})
		chatBroker(t, host, "resume")
		ws := host.Workspace(t, "plain", "", "")

		chat, session := chatStartNew(t, host, "alice", ws)
		address := chatSelf(t, chat).SelfAddress
		chatStop(t, chat)

		byName, _ := chatStartResume(t, host, "alice", ws)
		if got := chatSelf(t, byName).SelfAddress; got != address {
			t.Fatalf("resume alice registers %q, want %q", got, address)
		}
		chatStop(t, byName)

		byID, _ := chatStartResume(t, host, session.ID, ws)
		if got := chatSelf(t, byID).SelfAddress; got != address {
			t.Fatalf("resume by identifier registers %q, want %q", got, address)
		}
		chatStop(t, byID)
	})

	t.Run("REQ-human-channel-017 rename", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-rename"})
		chatBroker(t, host, "rename")
		ws := host.Workspace(t, "plain", "", "")

		chat, session := chatStartNew(t, host, "alice", ws)
		chatStop(t, chat)

		if res := chatRun(t, host, "chat", "rename", "alice", "carol"); res.ExitCode != 0 {
			t.Fatalf("peers chat rename exit code = %d; standard error: %q", res.ExitCode, res.Stderr)
		}
		rows := chatList(t, host)
		if _, ok := chatFindRow(rows, "alice"); ok {
			t.Fatalf("the list still shows alice: %+v", rows)
		}
		row, ok := chatFindRow(rows, "carol")
		if !ok || row.ID != session.ID {
			t.Fatalf("the list = %+v, want carol with identifier %s", rows, session.ID)
		}

		resumed, record := chatStartResume(t, host, "carol", ws)
		defer chatStop(t, resumed)
		if record.Name != "carol" || record.ID != session.ID {
			t.Fatalf("resume carol reports name %q id %q, want carol and %s", record.Name, record.ID, session.ID)
		}
		if name, _, _ := chatSplitAddress(chatSelf(t, resumed).SelfAddress); name != "carol" {
			t.Fatalf("the resumed session registers under %q, want carol", name)
		}
	})

	t.Run("REQ-human-channel-018 delete", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-delete"})
		chatBroker(t, host, "delete")
		ws := host.Workspace(t, "plain", "", "")

		worker, workerOut := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		chat, session := chatStartNew(t, host, "alice", ws)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		sent := chatMark("sent-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": workerOut.Self, "text": sent}))
		received := chatMark("received-")
		chatSendFromWorker(t, worker, self, received)
		chatExpectMessage(t, chat, received)
		chatStop(t, chat)

		if res := chatRun(t, host, "chat", "delete", "alice"); res.ExitCode != 0 {
			t.Fatalf("peers chat delete exit code = %d; standard error: %q", res.ExitCode, res.Stderr)
		}
		if rows := chatList(t, host); len(rows) != 0 {
			t.Fatalf("after the delete the list = %+v, want none", rows)
		}

		fresh, freshSession := chatStartNew(t, host, "alice", ws)
		if freshSession.ID == session.ID {
			t.Fatalf("the new alice reused the identifier %s", session.ID)
		}
		chatStop(t, fresh)

		replayed, _ := chatStartResume(t, host, "alice", ws)
		for _, line := range replayed.Lines() {
			ev, ok := chatParse(line)
			if ok && ev.Type == "record" {
				t.Fatalf("the new session replays an earlier record: %s", line)
			}
		}
		chatStop(t, replayed)

		if res := chatRun(t, host, "chat", "delete", freshSession.ID); res.ExitCode != 0 {
			t.Fatalf("peers chat delete by identifier exit code = %d; standard error: %q", res.ExitCode, res.Stderr)
		}
		if rows := chatList(t, host); len(rows) != 0 {
			t.Fatalf("after the delete by identifier the list = %+v, want none", rows)
		}
	})

	t.Run("REQ-human-channel-019 rename and delete while running", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-running"})
		chatBroker(t, host, "running")
		ws := host.Workspace(t, "plain", "", "")

		worker, _ := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		chat, session := chatStartNew(t, host, "alice", ws)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, worker, "alice")

		row, ok := chatFindRow(chatList(t, host), "alice")
		if !ok || row.ID != session.ID || row.Running != "yes" {
			t.Fatalf("the list = %+v, want alice with id %s running", row, session.ID)
		}

		for _, args := range [][]string{{"rename", "alice", "carol"}, {"delete", "alice"}} {
			res := chatRun(t, host, append([]string{"chat"}, args...)...)
			if res.ExitCode != 1 {
				t.Fatalf("peers chat %v exit code = %d, want 1", args, res.ExitCode)
			}
			if !strings.Contains(res.Stderr, "is running in another process") {
				t.Fatalf("peers chat %v does not state that the session is running: %q", args, res.Stderr)
			}
		}
		row, ok = chatFindRow(chatList(t, host), "alice")
		if !ok || row.ID != session.ID || row.Running != "yes" {
			t.Fatalf("after the refused commands the list = %+v, want alice with id %s running", row, session.ID)
		}
		if _, ok := chatFindRow(chatList(t, host), "carol"); ok {
			t.Fatal("the refused rename created carol")
		}

		text := chatMark("still-running-")
		chatSendFromWorker(t, worker, self, text)
		chatExpectMessage(t, chat, text)
	})

	t.Run("REQ-human-channel-020 second process while running", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-second"})
		chatBroker(t, host, "second")
		ws := host.Workspace(t, "plain", "", "")

		worker, _ := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		chat, session := chatStartNew(t, host, "alice", ws)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, worker, "alice")

		for _, arg := range []string{"alice", session.ID} {
			res := chatRun(t, host, "chat", "resume", arg)
			if res.ExitCode != 1 {
				t.Fatalf("peers chat resume %s exit code = %d, want 1", arg, res.ExitCode)
			}
			if !strings.Contains(res.Stderr, "is running in another process") {
				t.Fatalf("peers chat resume %s does not state that the session is running: %q", arg, res.Stderr)
			}
		}

		text := chatMark("first-still-running-")
		chatSendFromWorker(t, worker, self, text)
		chatExpectMessage(t, chat, text)
	})

	t.Run("REQ-human-channel-030 duplicate names", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-duplicate"})
		chatBroker(t, host, "duplicate")
		ws := host.Workspace(t, "plain", "", "")

		alice, aliceSession := chatStartNew(t, host, "alice", ws)
		chatStop(t, alice)
		bob, bobSession := chatStartNew(t, host, "bob", ws)
		chatStop(t, bob)

		res := chatRun(t, host, "chat", "new", "alice")
		if res.ExitCode != 1 || !strings.Contains(res.Stderr, `this account already has a chat session named "alice"`) {
			t.Fatalf("peers chat new alice exit code = %d, stderr %q, want the duplicate-name failure", res.ExitCode, res.Stderr)
		}
		res = chatRun(t, host, "chat", "rename", "bob", "alice")
		if res.ExitCode != 1 || !strings.Contains(res.Stderr, `this account already has a chat session named "alice"`) {
			t.Fatalf("peers chat rename bob alice exit code = %d, stderr %q, want the duplicate-name failure", res.ExitCode, res.Stderr)
		}

		rows := chatList(t, host)
		if len(rows) != 2 {
			t.Fatalf("the list = %+v, want one alice and one bob", rows)
		}
		row, ok := chatFindRow(rows, "alice")
		if !ok || row.ID != aliceSession.ID {
			t.Fatalf("the list = %+v, want alice with the earlier identifier %s", rows, aliceSession.ID)
		}
		row, ok = chatFindRow(rows, "bob")
		if !ok || row.ID != bobSession.ID {
			t.Fatalf("the list = %+v, want bob with the earlier identifier %s", rows, bobSession.ID)
		}
	})

	t.Run("REQ-human-channel-035 unknown session", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-unknown"})
		chatBroker(t, host, "unknown")
		ws := host.Workspace(t, "plain", "", "")

		chat, session := chatStartNew(t, host, "alice", ws)
		chatJoin(t, chat, "t1")
		chatStop(t, chat)

		worker, _ := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		missing := "00000000-0000-4000-8000-000000000000"
		for _, arg := range []string{"bob", missing} {
			res := chatRun(t, host, "chat", "resume", arg)
			if res.ExitCode != 1 {
				t.Fatalf("peers chat resume %s exit code = %d, want 1", arg, res.ExitCode)
			}
			want := fmt.Sprintf(`this account has no chat session named or identified %q`, arg)
			if !strings.Contains(res.Stderr, want) {
				t.Fatalf("peers chat resume %s stderr = %q, want it to state %q", arg, res.Stderr, want)
			}
		}
		chatStayInvisible(t, worker, "alice")

		rows := chatList(t, host)
		if len(rows) != 1 || rows[0].ID != session.ID {
			t.Fatalf("the list = %+v, want only alice with identifier %s", rows, session.ID)
		}
	})

	t.Run("REQ-human-channel-038 list --json", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-list-json"})
		chatBroker(t, host, "list-json")
		ws := host.Workspace(t, "plain", "", "")

		empty, raw := chatListJSON(t, host)
		if empty.Format != 1 {
			t.Fatalf("the empty document format = %d, want 1", empty.Format)
		}
		if empty.Sessions == nil || len(empty.Sessions) != 0 {
			t.Fatalf("an account with no session gives sessions %v, want []", empty.Sessions)
		}
		if raw != "{\"format\":1,\"sessions\":[]}\n" {
			t.Fatalf("the empty document = %q, want {\"format\":1,\"sessions\":[]} and a newline", raw)
		}

		bob, bobSession := chatStartNew(t, host, "bob", ws)
		chatStop(t, bob)
		alice, aliceSession := chatStartNew(t, host, "alice", ws)

		doc, _ := chatListJSON(t, host)
		if doc.Format != 1 {
			t.Fatalf("the document format = %d, want 1", doc.Format)
		}
		if len(doc.Sessions) != 2 || doc.Sessions[0].Name != "alice" || doc.Sessions[1].Name != "bob" {
			t.Fatalf("the sessions = %+v, want alice then bob", doc.Sessions)
		}
		rows := chatList(t, host)
		for i, want := range []struct {
			name    string
			id      string
			running string
		}{
			{"alice", aliceSession.ID, "yes"},
			{"bob", bobSession.ID, "no"},
		} {
			entry := doc.Sessions[i]
			if entry.ID != want.id || entry.Running != (want.running == "yes") {
				t.Fatalf("the entry %+v, want identifier %s and running %s", entry, want.id, want.running)
			}
			row, ok := chatFindRow(rows, want.name)
			if !ok || row.ID != entry.ID || row.Created != entry.CreatedAt || row.Running != want.running {
				t.Fatalf("the table row for %s = %+v, want identifier %s, created %s and running %s", want.name, row, entry.ID, entry.CreatedAt, want.running)
			}
			if at, err := time.Parse(time.RFC3339, entry.CreatedAt); err != nil || at.Location() != time.UTC {
				t.Fatalf("the entry for %s has created_at %q, want an RFC 3339 UTC time", want.name, entry.CreatedAt)
			}
		}

		chatStop(t, alice)

		doc, _ = chatListJSON(t, host)
		if len(doc.Sessions) != 2 || doc.Sessions[0].Running || doc.Sessions[1].Running {
			t.Fatalf("after both ended the sessions = %+v, want alice and bob stopped", doc.Sessions)
		}
		rows = chatList(t, host)
		if len(rows) != 2 || rows[0].Running != "no" || rows[1].Running != "no" {
			t.Fatalf("the table after both ended = %+v, want two stopped sessions", rows)
		}
	})
}

func TestChatTopicsAndLineMode(t *testing.T) {
	t.Parallel()
	t.Run("REQ-human-channel-023 membership restored", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-membership"})
		chatBroker(t, host, "membership")
		first := host.Workspace(t, "git", "https://github.com/org/repo", "")
		other := host.Workspace(t, "git", "https://github.com/org/other", "")

		alice, _ := chatStartNew(t, host, "alice", first)
		chatWaitTopics(t, alice, "github.com/org/repo")
		chatJoin(t, alice, "t2")
		left := chatMustOK(t, chatLeaveDefault(t, alice))
		if topics := chatData[chatChangeTopicsData](t, left).Topics; !chatSameSet(topics, []string{"t2"}) {
			t.Fatalf("the leave without a name left %v, want [t2]", topics)
		}
		chatStop(t, alice)

		resumed, _ := chatStartResume(t, host, "alice", other)
		chatWaitTopics(t, resumed, "t2")
		chatStop(t, resumed)

		bob, _ := chatStartNew(t, host, "bob", first)
		chatWaitTopics(t, bob, "github.com/org/repo")
		chatStop(t, bob)

		carol, _ := chatStartNew(t, host, "carol", first)
		chatWaitTopics(t, carol, "github.com/org/repo")
		chatLeaveDefault(t, carol)
		chatStop(t, carol)
		carolAgain, _ := chatStartResume(t, host, "carol", first)
		chatStayTopics(t, carolAgain)
		chatStop(t, carolAgain)
	})

	t.Run("REQ-human-channel-024 terminal json", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("line mode on a terminal needs a pseudo-terminal, which this test opens on Linux only")
		}
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-terminal"})
		chatBroker(t, host, "terminal")
		ws := host.Workspace(t, "plain", "", "")

		worker, workerOut := chatWorker(t, host, "worker", ws)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		pipeChat, _ := chatStartNew(t, host, "alice", ws)
		chatJoin(t, pipeChat, "t1")
		address := chatSelf(t, pipeChat).SelfAddress
		pipeText := chatMark("pipe-")
		chatMustOK(t, chatOp(t, pipeChat, map[string]any{"op": "send", "to": workerOut.Self, "text": pipeText}))
		chatStop(t, pipeChat)
		chatExpectFrame(t, worker, address, pipeText)

		terminalChat := host.StartChat(t, harness.ChatSpec{Args: []string{"resume", "alice", "--json"}, Workdir: ws, Terminal: true})
		chatAwait(t, terminalChat, harness.EventTimeout, "the session record", func(ev chatEvent) bool {
			return ev.Type == "session"
		})
		chatAwaitRegistered(t, terminalChat)
		terminalText := chatMark("terminal-")
		chatMustOK(t, chatOp(t, terminalChat, map[string]any{"op": "send", "to": workerOut.Self, "text": terminalText}))
		terminalChat.CloseInput(t)
		code, stderr := terminalChat.Wait(t, chatExitBound)
		if code != 0 {
			t.Fatalf("the terminal program exited with %d; standard error: %q", code, stderr)
		}
		chatExpectFrame(t, worker, address, terminalText)
	})

	t.Run("REQ-human-channel-027 default topic wherever resumed", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-default-topic"})
		chatBroker(t, host, "default-topic")
		first := host.Workspace(t, "git", "https://github.com/org/repo", "")
		other := host.Workspace(t, "git", "https://github.com/org/other", "")

		chat, _ := chatStartNew(t, host, "alice", first)
		chatWaitTopics(t, chat, "github.com/org/repo")
		chatLeaveDefault(t, chat)
		chatStop(t, chat)

		resumed, _ := chatStartResume(t, host, "alice", other)
		defer chatStop(t, resumed)
		joined := chatJoinDefault(t, resumed)
		chatMustOK(t, joined)
		topics := chatData[chatChangeTopicsData](t, joined).Topics
		if !chatSameSet(topics, []string{"github.com/org/repo"}) {
			t.Fatalf("the join without a name joined %v, want the stored default topic github.com/org/repo", topics)
		}
		left := chatLeaveDefault(t, resumed)
		chatMustOK(t, left)
		if topics := chatData[chatChangeTopicsData](t, left).Topics; len(topics) != 0 {
			t.Fatalf("the leave without a name left %v, want none", topics)
		}
	})

	t.Run("REQ-human-channel-028 no default topic", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-no-default"})
		chatBroker(t, host, "no-default")
		plain := host.Workspace(t, "plain", "", "")
		repo := host.Workspace(t, "git", "https://github.com/org/repo", "")

		chat, _ := chatStartNew(t, host, "alice", plain)
		ev := chatJoinDefault(t, chat)
		if ev.OK {
			t.Fatal("the join without a name succeeded in a directory with no default topic")
		}
		if code := chatErrorOf(t, ev).Code; code != "invalid_argument" {
			t.Fatalf("the join failed with code %q, want invalid_argument", code)
		}
		if msg := chatErrorOf(t, ev).Message; !strings.Contains(msg, "this agent has no default topic; pass a topic name") {
			t.Fatalf("the join failure is %q, want the no-default-topic text", msg)
		}
		chatStop(t, chat)

		resumed, _ := chatStartResume(t, host, "alice", repo)
		defer chatStop(t, resumed)
		for _, op := range []map[string]any{{"op": "join"}, {"op": "leave"}} {
			failed := chatOp(t, resumed, op)
			if failed.OK {
				t.Fatalf("the %v without a name succeeded after resuming in a repository", op["op"])
			}
			if msg := chatErrorOf(t, failed).Message; !strings.Contains(msg, "this agent has no default topic; pass a topic name") {
				t.Fatalf("the %v failure is %q, want the no-default-topic text", op["op"], msg)
			}
		}
		chatStayTopics(t, resumed)
	})

	t.Run("REQ-topics-032 default topic at creation", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-topic-creation"})
		chatBroker(t, host, "topic-creation")
		repo := host.Workspace(t, "git", "https://github.com/org/repo", "")
		project := host.Workspace(t, "project", "https://github.com/org/repo", "topics: [t1, t2]\n")
		projectOff := host.Workspace(t, "project", "https://github.com/org/repo", "topics: [t1, t2]\nauto_join: false\n")

		origin, _ := chatStartNew(t, host, "origin", repo)
		chatWaitTopics(t, origin, "github.com/org/repo")
		chatStop(t, origin)

		declared, _ := chatStartNew(t, host, "declared", project)
		chatWaitTopics(t, declared, "t1", "t2")
		chatStop(t, declared)

		off, _ := chatStartNew(t, host, "off", projectOff)
		chatStayTopics(t, off)
		chatStop(t, off)

		disabled := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-autojoin-off"})
		chatBroker(t, disabled, "autojoin-off", "topics:\n  auto_join: false")
		repoOff := disabled.Workspace(t, "git", "https://github.com/org/repo", "")
		brokerOff, _ := chatStartNew(t, disabled, "brokeroff", repoOff)
		chatStayTopics(t, brokerOff)
		chatStop(t, brokerOff)
	})

	t.Run("REQ-human-channel-036 topics at creation", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-topics-at-creation"})
		chatBroker(t, host, "topics-at-creation")
		plain := host.Workspace(t, "plain", "", "")

		alice, _ := chatStartNewWithTopics(t, host, "alice", plain, "t1", "t2")
		chatWaitTopics(t, alice, "t1", "t2")
		bob, _ := chatStartNewWithTopics(t, host, "bob", plain, "t1")
		chatWaitTopics(t, bob, "t1")

		aliceSelf := chatSelf(t, alice)
		bobSelf := chatSelf(t, bob)
		harness.Eventually(t, harness.EventTimeout, "each session lists the other", func() (bool, string) {
			aliceSeesBob := false
			for _, agent := range chatSelf(t, alice).Agents {
				if agent.Address == bobSelf.SelfAddress {
					aliceSeesBob = true
				}
			}
			bobSeesAlice := false
			for _, agent := range chatSelf(t, bob).Agents {
				if agent.Address == aliceSelf.SelfAddress {
					bobSeesAlice = true
				}
			}
			if !aliceSeesBob || !bobSeesAlice {
				return false, fmt.Sprintf("alice sees bob: %v, bob sees alice: %v", aliceSeesBob, bobSeesAlice)
			}
			return true, ""
		})
		chatStop(t, bob)
		chatStop(t, alice)

		resumed, _ := chatStartResume(t, host, "alice", plain)
		chatWaitTopics(t, resumed, "t1", "t2")
		chatStop(t, resumed)

		projectOff := host.Workspace(t, "project", "https://github.com/org/repo", "topics: [t3]\nauto_join: false\n")
		carol, _ := chatStartNewWithTopics(t, host, "carol", projectOff, "t1")
		chatWaitTopics(t, carol, "t1")
		chatStayTopics(t, carol, "t1")
		joined := chatJoinDefault(t, carol)
		chatMustOK(t, joined)
		if topics := chatData[chatChangeTopicsData](t, joined).Topics; !chatSameSet(topics, []string{"t1", "t3"}) {
			t.Fatalf("the join without a name left %v, want t1 and t3", topics)
		}
		chatStop(t, carol)

		res := chatRun(t, host, "chat", "new", "dave", "--topic", "")
		if res.ExitCode != 1 {
			t.Fatalf("peers chat new with an empty topic exit code = %d, want 1; standard error: %q", res.ExitCode, res.Stderr)
		}
		wantErr := `cannot create chat session "dave": topic name "" must be 1 to 256 bytes of UTF-8 without control characters; nothing was created`
		if !strings.Contains(res.Stderr, wantErr) {
			t.Fatalf("standard error = %q, want it to state %q", res.Stderr, wantErr)
		}
		if _, ok := chatFindRow(chatList(t, host), "dave"); ok {
			t.Fatal("the list contains the chat session dave after a refused creation")
		}
	})

	t.Run("REQ-human-channel-037 no topic notice", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-no-topic-notice"})
		chatBroker(t, host, "no-topic-notice")
		plain := host.Workspace(t, "plain", "", "")

		chat, _ := chatStartNew(t, host, "alice", plain)
		notice := chatAwait(t, chat, harness.EventTimeout, "the no-topic notice after the first registration", func(ev chatEvent) bool {
			return ev.Type == "no_topic"
		})
		if want := "In no topic: no other agent can see this session; join one with the join operation and a topic name"; notice.Message != want {
			t.Fatalf("the no-topic notice message = %q, want %q", notice.Message, want)
		}
		if len(notice.DefaultTopics) != 0 {
			t.Fatalf("the no-topic notice default_topics = %v, want none", notice.DefaultTopics)
		}
		lines := chat.Lines()
		registered, noticed := -1, -1
		for i, line := range lines {
			ev, ok := chatParse(line)
			if !ok {
				continue
			}
			if ev.Type == "state" && ev.Registered {
				registered = i
			}
			if ev.Type == "no_topic" {
				noticed = i
			}
		}
		if registered < 0 || noticed < registered {
			t.Fatalf("the no-topic record at line %d does not follow the registered state at line %d", noticed, registered)
		}
		harness.Consistently(t, chatStableWindow, "one no-topic record after the first registration", func() (bool, string) {
			if n := chatTypeCount(chat, "no_topic"); n != 1 {
				return false, fmt.Sprintf("%d no-topic records are present, want 1", n)
			}
			return true, ""
		})

		mark := len(chat.Lines())
		chatJoin(t, chat, "t1")
		harness.Consistently(t, chatStableWindow, "no no-topic notice follows a join", func() (bool, string) {
			if n := chatTypeCountFrom(chat, mark, "no_topic"); n != 0 {
				return false, fmt.Sprintf("%d no-topic records followed the join", n)
			}
			return true, ""
		})

		mark = len(chat.Lines())
		left := chatMustOK(t, chatOp(t, chat, map[string]any{"op": "leave", "name": "t1"}))
		chatAwaitFrom(t, chat, mark, harness.EventTimeout, "the no-topic notice after the leave", func(ev chatEvent) bool {
			return ev.Type == "no_topic"
		})
		result, afterLeave := -1, -1
		for i, line := range chat.Lines()[mark:] {
			ev, ok := chatParse(line)
			if !ok {
				continue
			}
			if ev.Type == "result" && ev.ID == left.ID {
				result = mark + i
			}
			if ev.Type == "no_topic" && afterLeave < 0 {
				afterLeave = mark + i
			}
		}
		if result < 0 || afterLeave < result {
			t.Fatalf("the no-topic record at line %d does not follow the leave result at line %d", afterLeave, result)
		}
		chatStop(t, chat)

		resumed, _ := chatStartResume(t, host, "alice", plain)
		again := chatAwait(t, resumed, harness.EventTimeout, "the no-topic notice after resuming", func(ev chatEvent) bool {
			return ev.Type == "no_topic"
		})
		if again.Message != notice.Message || len(again.DefaultTopics) != 0 {
			t.Fatalf("the resumed no-topic notice = %+v, want the same statement", again)
		}
		registered, noticed = -1, -1
		for i, line := range resumed.Lines() {
			ev, ok := chatParse(line)
			if !ok {
				continue
			}
			if ev.Type == "state" && ev.Registered {
				registered = i
			}
			if ev.Type == "no_topic" {
				noticed = i
			}
		}
		if registered < 0 || noticed < registered {
			t.Fatalf("the resumed no-topic record at line %d does not follow the registered state at line %d", noticed, registered)
		}
		harness.Consistently(t, chatStableWindow, "one no-topic record after resuming", func() (bool, string) {
			if n := chatTypeCount(resumed, "no_topic"); n != 1 {
				return false, fmt.Sprintf("%d no-topic records are present, want 1", n)
			}
			return true, ""
		})
		chatStop(t, resumed)

		repo := host.Workspace(t, "git", "https://github.com/org/repo", "")
		auto, _ := chatStartNew(t, host, "bob", repo)
		chatWaitTopics(t, auto, "github.com/org/repo")
		harness.Consistently(t, chatStableWindow, "no no-topic notice with a default topic", func() (bool, string) {
			if n := chatTypeCount(auto, "no_topic"); n != 0 {
				return false, fmt.Sprintf("%d no-topic records are present", n)
			}
			return true, ""
		})
		chatStop(t, auto)
	})

	t.Run("REQ-topics-034 broker restart", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-restart"})
		chatBroker(t, host, "restart")
		ws := host.Workspace(t, "git", "https://github.com/org/repo", "")

		chat, _ := chatStartNew(t, host, "alice", ws)
		defer chatStop(t, chat)
		chatWaitTopics(t, chat, "github.com/org/repo")
		chatJoin(t, chat, "t1")
		chatJoin(t, chat, "t2")
		chatLeaveDefault(t, chat)
		chatWaitTopics(t, chat, "t1", "t2")

		mark := len(chat.Lines())
		host.StopBroker(t, syscall.SIGTERM)
		chatBroker(t, host, "restart")
		chatAwaitFrom(t, chat, mark, harness.EventTimeout, "the session registers again after the restart", func(ev chatEvent) bool {
			return ev.Type == "state" && ev.Registered
		})
		chatWaitTopics(t, chat, "t1", "t2")
	})

	t.Run("REQ-human-channel-023 a dropped topic is shown with the Broker's text", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "chat-dropped-topic"})
		chatBroker(t, host, "dropped-topic")
		ws := host.Workspace(t, "plain", "", "")

		chat, session := chatStartNew(t, host, "alice", ws)
		chatJoin(t, chat, "t1")
		chatStop(t, chat)

		// readSessionFile does not validate topic names, and the Broker answers a
		// join of a name with a control character with invalid_argument.
		badName := "bad\x01name"
		sessionPath := filepath.Join(host.AccountHome(), ".peers", "chat", session.ID, "session.json")
		var stored map[string]any
		if err := json.Unmarshal(host.ReadFile(t, sessionPath), &stored); err != nil {
			t.Fatalf("decoding the session file: %v", err)
		}
		stored["topics"] = []map[string]any{{"name": badName, "public": false, "description": ""}}
		data, err := json.Marshal(stored)
		if err != nil {
			t.Fatalf("encoding the session file: %v", err)
		}
		if err := os.WriteFile(sessionPath, data, 0o600); err != nil {
			t.Fatalf("rewriting the session file: %v", err)
		}

		resumed := host.StartChat(t, harness.ChatSpec{Args: []string{"resume", "alice"}, Workdir: ws})
		chatAwait(t, resumed, harness.EventTimeout, "the session record", func(ev chatEvent) bool {
			return ev.Type == "session"
		})
		want := fmt.Sprintf(`chat session "alice" left topic %q because the Broker refused to rejoin it: topic name must be 1 to 256 bytes of UTF-8 without control characters (code: invalid_argument)`, badName)
		chatAwait(t, resumed, harness.EventTimeout, "the dropped-topic warning", func(ev chatEvent) bool {
			return ev.Type == "warning" && ev.Message == want
		})
		// The program rewrites the session file before it writes the no-topic
		// notice and writes nothing once the run ends, so the file alone does not
		// say the notice is out; wait for the notice before stopping the session.
		chatAwait(t, resumed, harness.EventTimeout, "the no-topic notice after the dropped topic", func(ev chatEvent) bool {
			return ev.Type == "no_topic"
		})

		harness.Eventually(t, harness.EventTimeout, "session.json no longer lists the refused topic", func() (bool, string) {
			var after struct {
				Topics []struct {
					Name string `json:"name"`
				} `json:"topics"`
			}
			if err := json.Unmarshal(host.ReadFile(t, sessionPath), &after); err != nil {
				return false, fmt.Sprintf("the session file does not parse: %v", err)
			}
			for _, topic := range after.Topics {
				if topic.Name == badName {
					return false, fmt.Sprintf("session.json still lists %q", badName)
				}
			}
			return true, ""
		})
		chatStop(t, resumed)

		lines := resumed.Lines()
		var warnings []chatEvent
		warningLine := -1
		noTopicLine := -1
		for i, line := range lines {
			ev, ok := chatParse(line)
			if !ok {
				continue
			}
			switch ev.Type {
			case "warning":
				warnings = append(warnings, ev)
				if warningLine < 0 {
					warningLine = i
				}
			case "no_topic":
				if noTopicLine < 0 {
					noTopicLine = i
				}
			}
		}
		if len(warnings) != 1 {
			t.Fatalf("warning records = %d, want exactly one; lines: %q", len(warnings), lines)
		}
		if warnings[0].Message != want {
			t.Fatalf("the warning at line %d reads %q, want %q; lines: %q", warningLine, warnings[0].Message, want, lines)
		}
		if noTopicLine < 0 {
			t.Fatalf("no no_topic record after the dropped-topic warning; lines: %q", lines)
		}
		if noTopicLine < warningLine {
			t.Fatalf("the no_topic record at line %d precedes the warning at line %d; lines: %q", noTopicLine, warningLine, lines)
		}
	})
}

func TestChatTwoHosts(t *testing.T) {
	t.Parallel()
	t.Run("REQ-human-channel-004 listings on a peer", func(t *testing.T) {
		a, b, _, _ := chatPairedHosts(t)
		wsB := b.Workspace(t, "plain", "", "")
		w1, w1Out := chatWorker(t, b, "w1", wsB)
		defer w1.End(t)
		chatJoinTopic(t, w1, "t1")
		w2, _ := chatWorker(t, b, "w2", wsB)
		defer w2.End(t)
		chatJoinTopic(t, w2, "t2")

		wsA := a.Workspace(t, "plain", "", "")
		chat, _ := chatStartNew(t, a, "alice", wsA)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")

		harness.Eventually(t, harness.EventTimeout, "the client lists its own address and w1 only", func() (bool, string) {
			data := chatSelf(t, chat)
			if data.SelfAddress != self {
				return false, "self_address is " + data.SelfAddress
			}
			var addresses []string
			for _, agent := range data.Agents {
				addresses = append(addresses, agent.Address)
			}
			w1Entry, ok := chatFindDataAgent(data.Agents, "w1")
			if !ok || w1Entry.Address != w1Out.Self {
				return false, fmt.Sprintf("w1 is not listed as %s: %v", w1Out.Self, addresses)
			}
			if !chatSameSet(w1Entry.SharedTopics, []string{"t1"}) {
				return false, fmt.Sprintf("w1's shared topics are %v, want [t1]", w1Entry.SharedTopics)
			}
			if _, ok := chatFindDataAgent(data.Agents, "w2"); ok {
				return false, "w2 is listed although it shares no topic: " + fmt.Sprint(addresses)
			}
			return true, ""
		})
		if topics := chatTopics(t, chat); !chatSameSet(topics.JoinedTopics, []string{"t1"}) {
			t.Fatalf("the client's topics are %v, want [t1]", topics.JoinedTopics)
		}
	})

	t.Run("REQ-human-channel-006 receives and replies", func(t *testing.T) {
		a, b, _, _ := chatPairedHosts(t)
		wsB := b.Workspace(t, "plain", "", "")
		worker, workerOut := chatWorker(t, b, "worker", wsB)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		wsA := a.Workspace(t, "plain", "", "")
		chat, _ := chatStartNew(t, a, "alice", wsA)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, worker, "alice")

		incoming := chatMark("incoming-")
		chatSendFromWorker(t, worker, self, incoming)
		message := chatExpectMessage(t, chat, incoming)
		fpB := chatHostFingerprint(t, b)
		if want := workerOut.Self + "#" + fpB[:12]; message.From != want {
			t.Fatalf("the message is from %q, want the sender field %q", message.From, want)
		}
		if _, _, alias := chatSplitAddress(message.From); alias != "hostB" {
			t.Fatalf("the message is from %q, want the peer alias hostB", message.From)
		}

		reply := chatMark("reply-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": message.From, "text": reply}))
		chatExpectSender(t, worker, self, chatHostFingerprint(t, a), reply)
	})

	t.Run("REQ-human-channel-008 no key material", func(t *testing.T) {
		a, b, _, _ := chatPairedHosts(t)
		wsB := b.Workspace(t, "plain", "", "")
		w1, w1Out := chatWorker(t, b, "w1", wsB)
		defer w1.End(t)
		chatJoinTopic(t, w1, "t1")

		peersDir := filepath.Join(a.AccountHome(), ".peers")
		keyBefore := a.ReadFile(t, filepath.Join(peersDir, "identity.key"))
		crtBefore := a.ReadFile(t, filepath.Join(peersDir, "identity.crt"))
		homeBefore := chatHomeSnapshot(t, a.AccountHome())

		wsA := a.Workspace(t, "plain", "", "")
		chat, _ := chatStartNew(t, a, "alice", wsA)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, w1, "alice")

		sent := chatMark("key-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": w1Out.Self, "text": sent}))
		chatExpectFrame(t, w1, self, sent)
		reply := chatMark("key-reply-")
		chatSendFromWorker(t, w1, self, reply)
		chatExpectMessage(t, chat, reply)

		if after := a.ReadFile(t, filepath.Join(peersDir, "identity.key")); !bytes.Equal(keyBefore, after) {
			t.Fatal("the client changed the Broker's identity key")
		}
		if after := a.ReadFile(t, filepath.Join(peersDir, "identity.crt")); !bytes.Equal(crtBefore, after) {
			t.Fatal("the client changed the Broker's identity certificate")
		}
		chatCheckNoNewSecrets(t, a.AccountHome(), homeBefore)
	})

	t.Run("REQ-human-channel-012 local interface only", func(t *testing.T) {
		a, b, startA, _ := chatPairedHosts(t)
		wsB := b.Workspace(t, "plain", "", "")
		w1, w1Out := chatWorker(t, b, "w1", wsB)
		defer w1.End(t)
		chatJoinTopic(t, w1, "t1")

		baseline := chatSettledConnections(t, startA.PID)

		wsA := a.Workspace(t, "plain", "", "")
		chat, _ := chatStartNew(t, a, "alice", wsA)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, w1, "alice")

		sent := chatMark("local-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": w1Out.Self, "text": sent}))
		chatExpectFrame(t, w1, self, sent)
		chatSendFromWorker(t, w1, self, chatMark("local-reply-"))

		client := chatCheckLocalOnly(t, chat.PID())
		after := len(chatConnectedUnix(t, startA.PID))
		if delta := after - baseline; delta != len(client) {
			t.Fatalf("the Broker gained %d local connections, want one per client socket (%d)", delta, len(client))
		}
	})

	t.Run("REQ-human-channel-016 same agent after resume", func(t *testing.T) {
		a, b, _, _ := chatPairedHosts(t)
		wsA := a.Workspace(t, "plain", "", "")
		wsB := b.Workspace(t, "plain", "", "")

		twin, _ := chatWorker(t, a, "alice", wsA)
		defer twin.End(t)
		chatJoinTopic(t, twin, "t1")
		w1, _ := chatWorker(t, b, "w1", wsB)
		defer w1.End(t)
		chatJoinTopic(t, w1, "t1")

		chat, _ := chatStartNew(t, a, "alice", wsA)
		selfOut := chatSelf(t, chat)
		self := selfOut.SelfAddress
		unique := selfOut.SelfUniqueAddress
		name, ref, _ := chatSplitAddress(self)
		if name != "alice" || ref == "" {
			t.Fatalf("the chat session's address is %q, want alice with a disambiguator", self)
		}
		fpA := chatHostFingerprint(t, a)
		if uname, _, _, ok := uniqueAddressParts(unique); !ok || uname != "alice" || !strings.HasSuffix(unique, "@"+fpA[:12]) {
			t.Fatalf("the chat session's unique address is %q, want alice [ref]@%s", unique, fpA[:12])
		}
		chatJoin(t, chat, "t1")
		chatWaitWorkerSeesBoth(t, w1, self, unique)
		chatStop(t, chat)

		resumed, _ := chatStartResume(t, a, "alice", wsA)
		defer chatStop(t, resumed)
		resumedOut := chatSelf(t, resumed)
		if resumedOut.SelfAddress != self || resumedOut.SelfUniqueAddress != unique {
			t.Fatalf("the resumed session registers %q / %q, want %q / %q",
				resumedOut.SelfAddress, resumedOut.SelfUniqueAddress, self, unique)
		}
		chatWaitWorkerSeesBoth(t, w1, self, unique)
		text := chatMark("same-agent-")
		chatSendFromWorker(t, w1, unique, text)
		chatExpectMessage(t, resumed, text)
	})

	t.Run("REQ-human-channel-021 record replayed on resume", func(t *testing.T) {
		a, b, _, _ := chatPairedHosts(t)
		wsB := b.Workspace(t, "plain", "", "")
		w1, w1Out := chatWorker(t, b, "w1", wsB)
		defer w1.End(t)
		chatJoinTopic(t, w1, "t1")

		wsA := a.Workspace(t, "plain", "", "")
		chat, _ := chatStartNew(t, a, "alice", wsA)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, w1, "alice")

		sent := chatMark("out-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": w1Out.Self, "text": sent}))
		chatExpectFrame(t, w1, self, sent)
		reply := chatMark("in-")
		chatSendFromWorker(t, w1, self, reply)
		chatExpectMessage(t, chat, reply)
		chatStop(t, chat)

		resumed, _ := chatStartResume(t, a, "alice", wsA)
		defer chatStop(t, resumed)
		out := chatAwait(t, resumed, harness.EventTimeout, "the replayed outgoing record", func(ev chatEvent) bool {
			return ev.Type == "record" && ev.Dir == "out" && ev.Text == sent
		})
		if out.Peer != w1Out.Self || out.Result != "sent" {
			t.Fatalf("the replayed outgoing record is peer %q result %q, want %q and sent", out.Peer, out.Result, w1Out.Self)
		}
		in := chatAwait(t, resumed, harness.EventTimeout, "the replayed incoming record", func(ev chatEvent) bool {
			return ev.Type == "record" && ev.Dir == "in" && ev.Text == reply
		})
		if want := w1Out.Self + "#" + chatHostFingerprint(t, b)[:12]; in.Peer != want {
			t.Fatalf("the replayed incoming record is from %q, want the sender field %q", in.Peer, want)
		}
	})

	t.Run("REQ-human-channel-025 line mode records", func(t *testing.T) {
		a, b, _, _ := chatPairedHosts(t)
		wsB := b.Workspace(t, "plain", "", "")
		worker, workerOut := chatWorker(t, b, "worker", wsB)
		defer worker.End(t)
		chatJoinTopic(t, worker, "t1")

		wsA := a.Workspace(t, "plain", "", "")
		chat, _ := chatStartNew(t, a, "alice", wsA)
		self := chatSelf(t, chat).SelfAddress
		if topics := chatJoin(t, chat, "t1"); !chatSameSet(topics, []string{"t1"}) {
			t.Fatalf("the join result topics are %v, want [t1]", topics)
		}
		agents := chatSelf(t, chat)
		if agents.SelfAddress != self {
			t.Fatalf("list_agents self_address = %q, want %q", agents.SelfAddress, self)
		}
		if _, ok := chatFindDataAgent(agents.Agents, "worker"); !ok {
			t.Fatalf("list_agents does not contain worker: %+v", agents.Agents)
		}
		sent := chatMark("outgoing-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": workerOut.Self, "text": sent}))
		chatExpectFrame(t, worker, self, sent)

		reply := chatMark("reply-")
		chatSendFromWorker(t, worker, self, reply)
		message := chatExpectMessage(t, chat, reply)
		if _, _, alias := chatSplitAddress(message.From); alias != "hostB" {
			t.Fatalf("the message is from %q, want the peer alias hostB", message.From)
		}
		chatStop(t, chat)

		lines := chat.Lines()
		var results, messages int
		for _, line := range lines {
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("standard output line %q is not one JSON object: %v", line, err)
			}
			if _, ok := record["type"].(string); !ok {
				t.Fatalf("standard output line %q has no type", line)
			}
			switch record["type"] {
			case "result":
				results++
			case "message":
				messages++
			}
		}
		if results < 3 {
			t.Fatalf("standard output carries %d results, want at least one per operation", results)
		}
		if messages != 1 {
			t.Fatalf("standard output carries %d arriving messages, want 1", messages)
		}
	})

	t.Run("REQ-human-channel-032 client not a peer", func(t *testing.T) {
		a, b, _, _ := chatPairedHosts(t)
		wsB := b.Workspace(t, "plain", "", "")
		w1, w1Out := chatWorker(t, b, "w1", wsB)
		defer w1.End(t)
		chatJoinTopic(t, w1, "t1")

		wsA := a.Workspace(t, "plain", "", "")
		chat, _ := chatStartNew(t, a, "alice", wsA)
		defer chatStop(t, chat)
		self := chatSelf(t, chat).SelfAddress
		chatJoin(t, chat, "t1")
		chatWaitVisible(t, w1, "alice")
		text := chatMark("not-a-peer-")
		chatMustOK(t, chatOp(t, chat, map[string]any{"op": "send", "to": w1Out.Self, "text": text}))
		chatExpectFrame(t, w1, self, text)

		for side, node := range map[string]*harness.Node{"hostA": a, "hostB": b} {
			resp, detail := node.Oracle().ListBrokers(t)
			if detail != nil {
				t.Fatalf("%s: listing the peers: %s", side, detail.GetMessage())
			}
			peers := resp.GetBrokers()
			if len(peers) != 1 {
				t.Fatalf("%s lists %d peers, want only the other Broker", side, len(peers))
			}
			want := "hostA"
			if side == "hostA" {
				want = "hostB"
			}
			alias := peers[0].GetAlias()
			if alias != want {
				t.Fatalf("%s lists the peer %q, want %q", side, alias, want)
			}
			if strings.Contains(alias, "alice") || alias == self {
				t.Fatalf("%s lists the client %q as a peer", side, alias)
			}
		}
	})
}

// chatSettledConnections waits until the Broker's set of connected Unix
// sockets stops changing, then returns its size. It bounds the wait so a
// connection churn cannot hang the test.
func chatSettledConnections(t *testing.T, pid int) int {
	t.Helper()
	last := -1
	stable := 0
	harness.Eventually(t, harness.EventTimeout, "the Broker's local connections settle", func() (bool, string) {
		n := len(chatConnectedUnix(t, pid))
		if n == last {
			stable++
		} else {
			stable, last = 0, n
		}
		return stable >= 3, fmt.Sprintf("the connection count is %d", n)
	})
	return last
}

// chatWaitWorkerSeesBoth waits until the worker's listing of address also
// carries unique.
func chatWaitWorkerSeesBoth(t *testing.T, worker *harness.Session, address, unique string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the worker lists "+address+" and its unique address", func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, worker, "list_agents", nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.Address != address {
				continue
			}
			if agent.UniqueAddress != unique {
				return false, "the unique address is " + agent.UniqueAddress
			}
			return true, ""
		}
		return false, "the address is not listed"
	})
}
