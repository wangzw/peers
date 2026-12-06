//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const (
	chatAccSystemConfig = "broker:\n  alias: sys\n"
	chatAccPairConfig   = "broker:\n  alias: sys\n  advertise: \"hostA:17443\"\n"
	chatAccPairListen   = ":17444"
	chatAccPairTopic    = "chat-accounts-022"

	chatAccPairingFile   = "chatacc-pairing"
	chatAccConnectedFile = "chatacc-connected"
	chatAccWorkerFile    = "chatacc-worker"
	chatAccDoneFile      = "chatacc-done"

	chatAccExitBound   = 30 * time.Second
	chatAccPairBound   = 90 * time.Second
	chatAccSearchBound = 120 * time.Second
)

// TestREQHumanChannel014_ListsSessionsOfTheAccount checks that peers chat list
// shows the running account's sessions with their names and identifiers, and
// no session of another account on the same host.
func TestREQHumanChannel014_ListsSessionsOfTheAccount(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, chatAccSystemConfig)

	alice := syscontainer.StartChat(t, "peer", "", "new", "alice", "--json")
	aliceRecord := chatAccWaitSession(t, alice, "alice")
	bob := syscontainer.StartChat(t, "peer", "", "new", "bob", "--json")
	bobRecord := chatAccWaitSession(t, bob, "bob")
	chatAccEnd(t, alice)
	chatAccEnd(t, bob)

	rows := chatAccList(t, "peer")
	chatAccRequireRow(t, rows, "alice", aliceRecord.ID, "no")
	chatAccRequireRow(t, rows, "bob", bobRecord.ID, "no")

	running := syscontainer.StartChat(t, "peer", "", "resume", "alice", "--json")
	chatAccWaitSession(t, running, "alice")
	rows = chatAccList(t, "peer")
	chatAccRequireRow(t, rows, "alice", aliceRecord.ID, "yes")
	chatAccRequireRow(t, rows, "bob", bobRecord.ID, "no")

	carol := syscontainer.StartChat(t, "other", "", "new", "carol", "--json")
	carolRecord := chatAccWaitSession(t, carol, "carol")
	chatAccEnd(t, carol)

	otherRows := chatAccList(t, "other")
	if len(otherRows) != 1 {
		t.Fatalf("other's list has %d sessions, want carol only: %+v", len(otherRows), otherRows)
	}
	chatAccRequireRow(t, otherRows, "carol", carolRecord.ID, "no")
	peerRows := chatAccList(t, "peer")
	if _, ok := chatAccFindRow(peerRows, "carol"); ok {
		t.Errorf("peer's list shows other's carol: %+v", peerRows)
	}

	chatAccEnd(t, running)
}

// TestREQHumanChannel022_RecordReadableOnlyByTheOwner checks that another
// account on the host cannot read the message text of a chat session that
// exchanges messages with an agent on a paired peer.
func TestREQHumanChannel022_RecordReadableOnlyByTheOwner(t *testing.T) {
	if !syscontainer.InContainer() {
		t.Parallel()
		syscontainer.RunPairTest(t, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsRoot("REQ-broker-config-118")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsUser("peer")))
		return
	}

	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		chatAccPairHostA(t)
	case syscontainer.RoleB:
		chatAccPairHostB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

// TestREQHumanChannel029_TouchesOnlyOwnSessions checks that another account on
// the host cannot resume, rename or delete a chat session by its name or
// identifier, and that the owner's session and record stay intact.
func TestREQHumanChannel029_TouchesOnlyOwnSessions(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, chatAccSystemConfig)

	alice := syscontainer.StartChat(t, "peer", "", "new", "alice", "--json")
	aliceRecord := chatAccWaitSession(t, alice, "alice")
	bob := syscontainer.StartChat(t, "peer", "", "new", "bob", "--json")
	chatAccWaitSession(t, bob, "bob")
	bobAddress := chatAccWaitRegistered(t, bob)
	chatAccWaitRegistered(t, alice)
	chatAccJoinTopic(t, bob, "chat-029")
	chatAccJoinTopic(t, alice, "chat-029")

	const sentText = "chat-029-message"
	chatAccWriteOperation(t, alice, map[string]any{"op": "send", "id": "sent", "to": bobAddress, "text": sentText})
	if result := chatAccWaitResult(t, alice, "sent"); !result.OK {
		t.Fatalf("alice's send failed: %s", chatAccResultErrorText(result))
	}
	chatAccEnd(t, alice)
	chatAccEnd(t, bob)

	for _, arg := range []string{"alice", aliceRecord.ID} {
		missing := fmt.Sprintf("this account has no chat session named or identified %q", arg)
		check := func(command string, result syscontainer.Result) {
			if result.ExitCode != 1 {
				t.Fatalf("%s by %q exited %d, want 1\nstdout: %s\nstderr: %s",
					command, arg, result.ExitCode, result.Stdout, result.Stderr)
			}
			if !strings.Contains(result.Stderr, missing) {
				t.Fatalf("%s by %q did not report the missing session: %s", command, arg, result.Stderr)
			}
		}
		check("resume", syscontainer.RunAs(t, "other", nil, "chat", "resume", arg, "--json"))
		check("rename", syscontainer.RunAs(t, "other", nil, "chat", "rename", arg, "carol"))
		check("delete", syscontainer.RunAs(t, "other", nil, "chat", "delete", arg))
	}

	rows := chatAccList(t, "peer")
	chatAccRequireRow(t, rows, "alice", aliceRecord.ID, "no")

	resumed := syscontainer.StartChat(t, "peer", "", "resume", "alice", "--json")
	resumedRecord := chatAccWaitSession(t, resumed, "alice")
	if resumedRecord.ID != aliceRecord.ID || resumedRecord.Created {
		t.Fatalf("resuming alice reported id %q created %v, want id %q and created=false",
			resumedRecord.ID, resumedRecord.Created, aliceRecord.ID)
	}
	chatAccWaitStoredRecord(t, resumed, func(record chatAccStoredRecord) bool {
		return record.Dir == "out" && record.Text == sentText && record.Result == "sent"
	})
	chatAccEnd(t, resumed)
}

// TestREQHumanChannel031_SameNameAcrossAccounts checks that two accounts on a
// host with a system Broker can each run a chat session named alice in the same
// topic, told apart by name ownership.
func TestREQHumanChannel031_SameNameAcrossAccounts(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	syscontainer.StartSystemBroker(t, chatAccSystemConfig)

	const topic = "t1"
	observer := syscontainer.NewSession(t, "root", "chat031-observer")
	e2eSysWaitRegistered(t, observer)
	e2eSysJoinTopic(t, observer, topic)

	first := syscontainer.StartChat(t, "peer", "", "new", "alice", "--json")
	chatAccWaitSession(t, first, "alice")
	firstAddress := chatAccWaitRegistered(t, first)
	chatAccJoinTopic(t, first, topic)

	second := syscontainer.StartChat(t, "other", "", "new", "alice", "--json")
	chatAccWaitSession(t, second, "alice")
	secondAddress := chatAccWaitRegistered(t, second)
	chatAccJoinTopic(t, second, topic)

	firstUnique := chatAccSelfUnique(t, first, "self-first")
	secondUnique := chatAccSelfUnique(t, second, "self-second")
	if _, _, suffix, ok := chatAccSplitUnique(firstUnique); !ok {
		t.Fatalf("the first account's unique address is %q, want alice [ref]@<fingerprint>", firstUnique)
	} else if _, _, otherSuffix, ok := chatAccSplitUnique(secondUnique); !ok || suffix != otherSuffix {
		t.Fatalf("the unique addresses %q and %q do not share a Broker fingerprint", firstUnique, secondUnique)
	}

	var entries []chatAccAgentEntry
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "two agents named alice are visible in t1", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[chatAccListOut](t, deadline, observer, "list_agents", map[string]any{"topic": topic})
		if state != "" {
			return false, state
		}
		entries = chatAccNamed(out.Agents, "alice")
		if len(entries) != 2 {
			return false, fmt.Sprintf("listed %d agents named alice", len(entries))
		}
		return true, ""
	})

	_, firstRef, _ := chatAccSplitAddress(firstAddress)
	if firstRef != "" {
		t.Fatalf("the first account's chat session carries the reference %q: %q", firstRef, firstAddress)
	}
	_, secondRef, _ := chatAccSplitAddress(secondAddress)
	if len(secondRef) != 12 || !chatAccHex(secondRef) {
		t.Fatalf("the second account's chat session carries reference %q, want twelve hexadecimal characters: %q",
			secondRef, secondAddress)
	}
	withRef := 0
	for _, entry := range entries {
		_, ref, _ := chatAccSplitAddress(entry.Address)
		if ref == secondRef {
			withRef++
		}
	}
	if withRef != 1 {
		t.Fatalf("%d listed addresses carry the second account's reference %q: %v",
			withRef, secondRef, chatAccAddresses(entries))
	}
	withoutRef := 0
	for _, entry := range entries {
		if _, ref, _ := chatAccSplitAddress(entry.Address); ref == "" {
			withoutRef++
		}
	}
	if withoutRef != 1 {
		t.Fatalf("%d listed addresses carry no reference, want the first account's: %v",
			withoutRef, chatAccAddresses(entries))
	}
	for _, entry := range entries {
		_, ref, _ := chatAccSplitAddress(entry.Address)
		want := firstUnique
		if ref == secondRef {
			want = secondUnique
		}
		if entry.UniqueAddress != want {
			t.Fatalf("the listed address %q carries the unique address %q, want %q", entry.Address, entry.UniqueAddress, want)
		}
	}

	chatAccEnd(t, first)
	chatAccEnd(t, second)
}

// chatAccPairHostA runs host A: it owns the system Broker, admits host B's
// pairing, runs the chat session alice against host B's agent, and checks that
// only alice's account can read the exchanged texts.
func chatAccPairHostA(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	syscontainer.StartSystemBroker(t, chatAccPairConfig)
	admin := syscontainer.NewSession(t, "root", "chat022-admin")
	e2eSysWaitRegistered(t, admin)
	chatAccPublishPairing(t, admin)
	syscontainer.PairAwait(t, chatAccConnectedFile, chatAccPairBound)
	workerAddress := strings.TrimSpace(string(syscontainer.PairAwait(t, chatAccWorkerFile, chatAccPairBound)))

	outText := "chat-022-out-" + chatAccToken(t)
	alice := syscontainer.StartChat(t, "peer", "", "new", "alice", "--json")
	chatAccWaitSession(t, alice, "alice")
	chatAccWaitRegistered(t, alice)
	chatAccJoinTopic(t, alice, chatAccPairTopic)
	chatAccWriteOperation(t, alice, map[string]any{"op": "send", "id": "sent", "to": workerAddress, "text": outText})
	if result := chatAccWaitResult(t, alice, "sent"); !result.OK {
		t.Fatalf("alice's send to the peer failed: %s", chatAccResultErrorText(result))
	}
	incoming := chatAccWaitPeerMessage(t, alice, "alice receives the peer's reply", func(message chatAccMessageRecord) bool {
		return strings.HasPrefix(message.Text, "chat-022-in-")
	})
	syscontainer.PairWrite(t, chatAccDoneFile, []byte("done\n"))

	ownerFiles := chatAccReadableFiles(t, "peer", outText, incoming.Text)
	if len(ownerFiles) == 0 {
		t.Fatalf("the owner's search of the files it can read found no message text; the search itself found nothing")
	}
	for _, path := range ownerFiles {
		if !strings.Contains(path, "/.peers/chat/") {
			t.Fatalf("the message text is readable by its owner outside the chat directory: %s", path)
		}
	}
	if found := chatAccReadableFiles(t, "other", outText, incoming.Text); len(found) != 0 {
		t.Fatalf("other can read the message text in these files:\n%s", strings.Join(found, "\n"))
	}
	chatAccEnd(t, alice)
}

// chatAccPairHostB runs host B: it runs a user Broker and an agent in the
// shared topic, pairs with host A, and replies to the chat session's message.
func chatAccPairHostB(t *testing.T) {
	defer syscontainer.PairGuard(t)()

	syscontainer.StartUserBroker(t, "peer", "--listen", chatAccPairListen)
	worker := syscontainer.NewSession(t, "peer", "chat022-worker")
	e2eSysWaitRegistered(t, worker)
	e2eSysJoinTopic(t, worker, chatAccPairTopic)
	self := e2eSysSelfAddress(t, worker)

	address, key := chatAccReadPairing(t, syscontainer.PairAwait(t, chatAccPairingFile, chatAccPairBound))
	if text, isError := worker.Call(t, "connect_broker", map[string]any{"address": address, "key": key}); isError {
		t.Fatalf("connect_broker on host B: %s", text)
	}
	syscontainer.PairWrite(t, chatAccConnectedFile, []byte("connected\n"))
	syscontainer.PairWrite(t, chatAccWorkerFile, []byte(self+"\n"))

	frame, ok := worker.Fake.WaitFrame(chatAccPairBound)
	if !ok {
		t.Fatalf("the worker did not receive alice's message within %s", chatAccPairBound)
	}
	if !strings.Contains(frame.Content, "chat-022-out-") {
		t.Fatalf("the worker received %q, want a message from the chat session", frame.Content)
	}
	inText := "chat-022-in-" + chatAccToken(t)
	if text, isError := worker.Call(t, "send_message", map[string]any{"to": frame.FromName, "message": inText}); isError {
		t.Fatalf("the worker's reply failed: %s", text)
	}
	syscontainer.PairAwait(t, chatAccDoneFile, chatAccPairBound)
}

func chatAccPublishPairing(t *testing.T, session *syscontainer.Session) {
	t.Helper()

	text, isError := session.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key on host A: %s", text)
	}
	var out struct {
		Key       string   `json:"key"`
		Addresses []string `json:"shown_addresses"`
	}
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatalf("decoding create_pairing_key %q: %v", text, err)
	}
	if out.Key == "" || len(out.Addresses) == 0 {
		t.Fatalf("create_pairing_key returned no key or address: %s", text)
	}
	address := out.Addresses[0]
	for _, shown := range out.Addresses {
		if strings.Contains(shown, "hostA:17443") {
			address = shown
			break
		}
	}
	syscontainer.PairWrite(t, chatAccPairingFile, []byte(address+"\n"+out.Key+"\n"))
}

func chatAccReadPairing(t *testing.T, data []byte) (address, key string) {
	t.Helper()

	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) != 2 || lines[0] == "" || lines[1] == "" {
		t.Fatalf("the shared pairing file is %q, want an address line and a key line", data)
	}
	return lines[0], lines[1]
}

// chatAccReadableFiles returns the regular files account can read that hold any
// of texts. Virtual filesystems and the harness mounts are left out; the chat
// directory and every product file are on the root filesystem.
func chatAccReadableFiles(t *testing.T, account string, texts ...string) []string {
	t.Helper()

	const script = `find / -xdev \( -path /proc -o -path /sys -o -path /dev -o -path /opt/peers-test -o -path /shared \) -prune -o -type f -readable -exec grep -lF -e "$1" -e "$2" -- {} + 2>/dev/null`
	args := append([]string{"-c", script, "sh"}, texts...)
	command := syscontainer.Command(account, nil, "sh", args...)

	ctx, cancel := context.WithTimeout(context.Background(), chatAccSearchBound)
	defer cancel()
	cmd := exec.CommandContext(ctx, command.Path, command.Args[1:]...)
	cmd.Env = command.Env
	cmd.Dir = command.Dir
	cmd.SysProcAttr = command.SysProcAttr
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if ctx.Err() == context.DeadlineExceeded {
		t.Fatalf("the search of the files %s can read did not finish within %s", account, chatAccSearchBound)
	}
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("searching the files %s can read: %v\n%s", account, err, strings.TrimSpace(stderr.String()))
		}
	}
	var found []string
	for _, line := range strings.Split(stdout.String(), "\n") {
		if path := strings.TrimSpace(line); path != "" {
			found = append(found, path)
		}
	}
	return found
}

func chatAccToken(t *testing.T) string {
	t.Helper()

	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("generating a message token: %v", err)
	}
	return hex.EncodeToString(raw[:])
}

type chatAccSessionRecord struct {
	Type    string `json:"type"`
	Format  int    `json:"format"`
	Name    string `json:"name"`
	ID      string `json:"id"`
	Created bool   `json:"created"`
}

type chatAccStateRecord struct {
	Type       string `json:"type"`
	Registered bool   `json:"registered"`
	Address    string `json:"address"`
	Reason     string `json:"reason"`
}

type chatAccResultError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type chatAccResultRecord struct {
	Type  string              `json:"type"`
	ID    string              `json:"id"`
	Op    string              `json:"op"`
	OK    bool                `json:"ok"`
	Data  json.RawMessage     `json:"data"`
	Error *chatAccResultError `json:"error"`
}

type chatAccMessageRecord struct {
	Type string `json:"type"`
	From string `json:"from"`
	Text string `json:"text"`
	At   string `json:"at"`
}

type chatAccStoredRecord struct {
	Type   string `json:"type"`
	At     string `json:"at"`
	Dir    string `json:"dir"`
	Peer   string `json:"peer"`
	Text   string `json:"text"`
	Result string `json:"result"`
	Error  string `json:"error"`
}

type chatAccTopicsData struct {
	Topics []string `json:"topics"`
}

type chatAccAgentEntry struct {
	Address       string `json:"address"`
	UniqueAddress string `json:"unique_address"`
	Account       string `json:"account"`
}

type chatAccListOut struct {
	Self              string              `json:"self_address"`
	SelfUniqueAddress string              `json:"self_unique_address"`
	Agents            []chatAccAgentEntry `json:"agents"`
}

type chatAccRow struct {
	Name    string
	ID      string
	Running string
	Created string
}

func chatAccWaitLine(t *testing.T, proc *node.ChatProc, what string, match func(string) bool) string {
	t.Helper()

	var found string
	harness.Eventually(t, harness.EventTimeout, what, func() (bool, string) {
		for _, line := range proc.Lines() {
			if match(line) {
				found = line
				return true, ""
			}
		}
		return false, chatAccLinesState(proc.Lines())
	})
	return found
}

func chatAccLinesState(lines []string) string {
	if len(lines) == 0 {
		return "no output yet"
	}
	return fmt.Sprintf("%d output lines; last %q", len(lines), lines[len(lines)-1])
}

func chatAccWaitSession(t *testing.T, proc *node.ChatProc, name string) chatAccSessionRecord {
	t.Helper()

	line := chatAccWaitLine(t, proc, "the session record of "+name, func(line string) bool {
		var record chatAccSessionRecord
		return json.Unmarshal([]byte(line), &record) == nil && record.Type == "session" && record.Name == name
	})
	var record chatAccSessionRecord
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("decoding the session record %q: %v", line, err)
	}
	if record.ID == "" {
		t.Fatalf("the session record carries no identifier: %q", line)
	}
	return record
}

func chatAccWaitRegistered(t *testing.T, proc *node.ChatProc) string {
	t.Helper()

	line := chatAccWaitLine(t, proc, "the chat session to register", func(line string) bool {
		var state chatAccStateRecord
		return json.Unmarshal([]byte(line), &state) == nil && state.Type == "state" && state.Registered
	})
	var state chatAccStateRecord
	if err := json.Unmarshal([]byte(line), &state); err != nil {
		t.Fatalf("decoding the state record %q: %v", line, err)
	}
	if state.Address == "" {
		t.Fatalf("the registered state carries no address: %q", line)
	}
	return state.Address
}

func chatAccWaitResult(t *testing.T, proc *node.ChatProc, id string) chatAccResultRecord {
	t.Helper()

	line := chatAccWaitLine(t, proc, "the result of operation "+id, func(line string) bool {
		var result chatAccResultRecord
		return json.Unmarshal([]byte(line), &result) == nil && result.Type == "result" && result.ID == id
	})
	var result chatAccResultRecord
	if err := json.Unmarshal([]byte(line), &result); err != nil {
		t.Fatalf("decoding the result record %q: %v", line, err)
	}
	return result
}

func chatAccResultErrorText(result chatAccResultRecord) string {
	if result.Error == nil {
		return "the result carries no error"
	}
	return result.Error.Code + ": " + result.Error.Message
}

func chatAccWaitPeerMessage(t *testing.T, proc *node.ChatProc, what string, match func(chatAccMessageRecord) bool) chatAccMessageRecord {
	t.Helper()

	var found chatAccMessageRecord
	harness.Eventually(t, chatAccPairBound, what, func() (bool, string) {
		for _, line := range proc.Lines() {
			var message chatAccMessageRecord
			if json.Unmarshal([]byte(line), &message) != nil || message.Type != "message" {
				continue
			}
			if match(message) {
				found = message
				return true, ""
			}
		}
		return false, chatAccLinesState(proc.Lines())
	})
	return found
}

func chatAccWaitStoredRecord(t *testing.T, proc *node.ChatProc, match func(chatAccStoredRecord) bool) chatAccStoredRecord {
	t.Helper()

	line := chatAccWaitLine(t, proc, "a replayed message record", func(line string) bool {
		var record chatAccStoredRecord
		return json.Unmarshal([]byte(line), &record) == nil && record.Type == "record" && match(record)
	})
	var record chatAccStoredRecord
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("decoding the stored record %q: %v", line, err)
	}
	return record
}

func chatAccWriteOperation(t *testing.T, proc *node.ChatProc, operation map[string]any) {
	t.Helper()

	data, err := json.Marshal(operation)
	if err != nil {
		t.Fatalf("encoding a chat operation: %v", err)
	}
	if err := proc.WriteLine(string(data)); err != nil {
		t.Fatalf("writing a chat operation: %v", err)
	}
}

func chatAccJoinTopic(t *testing.T, proc *node.ChatProc, topic string) {
	t.Helper()

	chatAccWriteOperation(t, proc, map[string]any{"op": "join", "id": "join", "name": topic})
	result := chatAccWaitResult(t, proc, "join")
	if !result.OK {
		t.Fatalf("joining %q failed: %s", topic, chatAccResultErrorText(result))
	}
	var data chatAccTopicsData
	if err := json.Unmarshal(result.Data, &data); err != nil {
		t.Fatalf("decoding the join result: %v", err)
	}
	for _, joined := range data.Topics {
		if joined == topic {
			return
		}
	}
	t.Fatalf("the join result does not list %q: %s", topic, result.Data)
}

func chatAccEnd(t *testing.T, proc *node.ChatProc) {
	t.Helper()

	if err := proc.CloseInput(); err != nil {
		t.Fatalf("closing the chat session's input: %v", err)
	}
	code, stderr, err := proc.Wait(chatAccExitBound)
	if err != nil {
		t.Fatalf("waiting for the chat session to exit: %v", err)
	}
	if code != 0 {
		t.Fatalf("the chat session exited %d, want 0\nstderr: %s", code, stderr)
	}
}

func chatAccList(t *testing.T, account string) []chatAccRow {
	t.Helper()

	result := syscontainer.RunAs(t, account, nil, "chat", "list")
	if result.ExitCode != 0 {
		t.Fatalf("peers chat list as %s exited %d\nstdout: %s\nstderr: %s",
			account, result.ExitCode, result.Stdout, result.Stderr)
	}
	var rows []chatAccRow
	for _, line := range strings.Split(result.Stdout, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 4 || fields[0] == "NAME" {
			continue
		}
		rows = append(rows, chatAccRow{Name: fields[0], ID: fields[1], Running: fields[2], Created: fields[3]})
	}
	return rows
}

func chatAccFindRow(rows []chatAccRow, name string) (chatAccRow, bool) {
	for _, row := range rows {
		if row.Name == name {
			return row, true
		}
	}
	return chatAccRow{}, false
}

func chatAccRequireRow(t *testing.T, rows []chatAccRow, name, id, running string) {
	t.Helper()

	row, ok := chatAccFindRow(rows, name)
	if !ok {
		t.Fatalf("the list has no session %q: %+v", name, rows)
	}
	if row.ID != id {
		t.Fatalf("the session %q has identifier %q, want %q: %+v", name, row.ID, id, rows)
	}
	if row.Running != running {
		t.Fatalf("the session %q is running=%q, want %q: %+v", name, row.Running, running, rows)
	}
}

func chatAccNamed(agents []chatAccAgentEntry, name string) []chatAccAgentEntry {
	var named []chatAccAgentEntry
	for _, agent := range agents {
		if got, _, _ := chatAccSplitAddress(agent.Address); got == name {
			named = append(named, agent)
		}
	}
	return named
}

func chatAccAddresses(entries []chatAccAgentEntry) []string {
	addresses := make([]string, 0, len(entries))
	for _, entry := range entries {
		addresses = append(addresses, entry.Address)
	}
	return addresses
}

func chatAccSplitAddress(address string) (name, ref, alias string) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return strings.TrimSpace(address), "", ""
	}
	name, alias = address[:at], address[at+1:]
	if open := strings.LastIndexByte(name, '['); open >= 0 && strings.HasSuffix(name, "]") {
		ref = strings.TrimSpace(name[open+1 : len(name)-1])
		name = name[:open]
	}
	return strings.TrimSpace(name), ref, strings.TrimSpace(alias)
}

func chatAccHex(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// chatAccSelfUnique asks a chat session for its own unique address.
func chatAccSelfUnique(t *testing.T, proc *node.ChatProc, id string) string {
	t.Helper()
	chatAccWriteOperation(t, proc, map[string]any{"op": "list_agents", "id": id})
	result := chatAccWaitResult(t, proc, id)
	if !result.OK {
		t.Fatalf("list_agents failed: %s", chatAccResultErrorText(result))
	}
	var data chatAccListOut
	if err := json.Unmarshal(result.Data, &data); err != nil {
		t.Fatalf("decoding the list_agents result: %v", err)
	}
	return data.SelfUniqueAddress
}

// chatAccSplitUnique splits name [ref]@fingerprint.
func chatAccSplitUnique(address string) (name, ref, fingerprint string, ok bool) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return "", "", "", false
	}
	fingerprint = address[at+1:]
	head := address[:at]
	open := strings.LastIndexByte(head, '[')
	if open < 0 || !strings.HasSuffix(head, "]") {
		return "", "", "", false
	}
	name = strings.TrimSpace(head[:open])
	ref = head[open+1 : len(head)-1]
	if name == "" || len(ref) < 6 || len(ref) > 12 || len(fingerprint) != 12 {
		return "", "", "", false
	}
	return name, ref, fingerprint, true
}
