//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// fileLimitsSysNoticeBound bounds waiting for one file-transfer notice in system tests.
const fileLimitsSysNoticeBound = 60 * time.Second

// fileLimitsSysParseNotice splits a system session's file notice into its fixed
// line and JSON object.
func fileLimitsSysParseNotice(t *testing.T, content string) (string, map[string]any) {
	t.Helper()
	body := content
	if i := strings.Index(body, ">\n"); i >= 0 {
		body = body[i+2:]
	}
	body = strings.TrimSuffix(body, "\n</cross-session-message>")
	i := strings.Index(body, "\n{")
	if i < 0 {
		t.Fatalf("a file-transfer notice has no JSON object: %.160q", body)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(body[i+1:]), &object); err != nil {
		t.Fatalf("decoding a file-transfer notice: %v; body %.200q", err, body)
	}
	return body[:i], object
}

// fileLimitsSysWaitEvent waits for the next notice whose event is want,
// skipping events in skip, and returns its fixed line and object.
func fileLimitsSysWaitEvent(t *testing.T, s *syscontainer.Session, want string, bound time.Duration, skip ...string) (string, map[string]any) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("session %s received no %q notice within %s", s.Account, want, bound)
		}
		frame, ok := s.Fake.WaitFrame(remaining)
		if !ok {
			t.Fatalf("session %s received no inbox frame within %s", s.Account, bound)
		}
		if frame.FromName != envelope.FileNoticeSender {
			t.Fatalf("session %s received a message from %q, want %q", s.Account, frame.FromName, envelope.FileNoticeSender)
		}
		fixed, object := fileLimitsSysParseNotice(t, frame.Content)
		event, _ := object["event"].(string)
		if event == want {
			return fixed, object
		}
		matched := false
		for _, allowed := range skip {
			if event == allowed {
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("session %s received a %q notice, want %q: %v", s.Account, event, want, object)
		}
	}
}

// fileLimitsSysNoFrame requires that session receives no frame within window.
func fileLimitsSysNoFrame(t *testing.T, s *syscontainer.Session, window time.Duration) {
	t.Helper()
	if frame, ok := s.Fake.WaitFrame(window); ok {
		t.Fatalf("session %s received a frame from %q: %.120q", s.Account, frame.FromName, frame.Content)
	}
}

// fileLimitsSysNoticeReason returns the reason member of a notice object.
func fileLimitsSysNoticeReason(object map[string]any) string {
	reason, _ := object["reason"].(string)
	return reason
}

// fileLimitsSysStatusLine returns the file-transfer line of a status output.
func fileLimitsSysStatusLine(out string) string {
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "file transfer: ") {
			return line
		}
	}
	return ""
}

// fileLimitsSysTextHasLine reports whether out holds line exactly.
func fileLimitsSysTextHasLine(out, line string) bool {
	for _, candidate := range strings.Split(out, "\n") {
		if candidate == line {
			return true
		}
	}
	return false
}

// TestREQFileTransfer015_SystemBrokerPolicy checks that an account without
// read permission on the system configuration file still enforces the Broker's
// never-send list and receive quota.
func TestREQFileTransfer015_SystemBrokerPolicy(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	// The configuration file is root-owned and unreadable by other; assert it.
	cmd := syscontainer.Command("other", nil, "test", "-r", permConfigPath)
	if err := cmd.Run(); err == nil {
		t.Fatalf("account other can read %s, the case needs an account without read permission", permConfigPath)
	}

	home := syscontainer.AccountHome(t, "other")
	secretDir := filepath.Join(home, "secret-dir")
	config := fmt.Sprintf("broker:\n  alias: sys\nfiles:\n  never_send: [%q]\n  receive_quota_mib: 1\n", secretDir)
	syscontainer.StartSystemBroker(t, config)

	const topic = "e2e/file-limits"
	sender := syscontainer.NewSession(t, "other", "alpha")
	receiver := syscontainer.NewSession(t, "other", "beta")
	e2eSysWaitRegistered(t, sender)
	e2eSysWaitRegistered(t, receiver)
	e2eSysJoinTopic(t, sender, topic)
	e2eSysJoinTopic(t, receiver, topic)
	senderSelf := e2eSysSelfAddress(t, sender)
	receiverSelf := e2eSysSelfAddress(t, receiver)
	e2eSysWaitVisible(t, sender, topic, receiverSelf)
	e2eSysWaitVisible(t, receiver, topic, senderSelf)

	fileSendShellAs(t, "other", `mkdir -p "$HOME/secret-dir" && printf 'secret\n' > "$HOME/secret-dir/secret.txt"`)
	secretPath := filepath.Join(secretDir, "secret.txt")
	if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverSelf, "path": secretPath}); !isError {
		t.Fatalf("the send under the never-send entry succeeded: %s", text)
	} else if !strings.Contains(text, secretDir) {
		t.Fatalf("the refusal %q does not name the entry %s", text, secretDir)
	}
	fileLimitsSysNoFrame(t, receiver, time.Second)

	fileSendShellAs(t, "other", `dd if=/dev/zero of="$HOME/big.bin" bs=1M count=2 status=none`)
	bigPath := filepath.Join(home, "big.bin")
	if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverSelf, "path": bigPath}); isError {
		t.Fatalf("the offer over the receive quota failed at send_file: %s", text)
	}
	_, receiverObject := fileLimitsSysWaitEvent(t, receiver, "declined", fileLimitsSysNoticeBound)
	if got := fileLimitsSysNoticeReason(receiverObject); got != "quota" {
		t.Fatalf("the receiver's decline reason is %q, want quota", got)
	}
	_, senderObject := fileLimitsSysWaitEvent(t, sender, "declined", fileLimitsSysNoticeBound, "offer_sent")
	if got := fileLimitsSysNoticeReason(senderObject); got != "quota" {
		t.Fatalf("the sender's decline reason is %q, want quota", got)
	}
}

// fileLimitsSysSecurityEvents starts a system Broker and records one file
// security event for alice and two for other.
func fileLimitsSysSecurityEvents(t *testing.T) (startedBefore, startedAfter time.Time) {
	t.Helper()
	startedBefore = time.Now()
	config := "broker:\n  alias: sys\nfiles:\n  never_send: [\"/home/alice/secret\", \"/home/other/secret\"]\n  no_write_dirs: [\"/home/other\"]\n"
	syscontainer.StartSystemBroker(t, config)
	startedAfter = time.Now()

	fileSendShellAs(t, "alice", `mkdir -p "$HOME/secret" && printf 'secret\n' > "$HOME/secret/a.txt" && printf 'ok\n' > "$HOME/ok.txt"`)
	fileSendShellAs(t, "other", `mkdir -p "$HOME/secret" && printf 'secret\n' > "$HOME/secret/b.txt"`)

	const topic = "e2e/file-limits"
	alice := syscontainer.NewSession(t, "alice", "alice-agent")
	bob := syscontainer.NewSession(t, "other", "bob-agent")
	e2eSysWaitRegistered(t, alice)
	e2eSysWaitRegistered(t, bob)
	e2eSysJoinTopic(t, alice, topic)
	e2eSysJoinTopic(t, bob, topic)
	aliceSelf := e2eSysSelfAddress(t, alice)
	bobSelf := e2eSysSelfAddress(t, bob)
	e2eSysWaitVisible(t, alice, topic, bobSelf)
	e2eSysWaitVisible(t, bob, topic, aliceSelf)

	// alice: one file_send_refused.
	if text, isError := alice.Call(t, "send_file", map[string]any{"to": bobSelf, "path": "/home/alice/secret/a.txt"}); !isError {
		t.Fatalf("alice's send under never_send succeeded: %s", text)
	} else if !strings.Contains(text, "/home/alice/secret") {
		t.Fatalf("alice's refusal %q does not name the never-send entry", text)
	}
	// other: one file_send_refused.
	if text, isError := bob.Call(t, "send_file", map[string]any{"to": aliceSelf, "path": "/home/other/secret/b.txt"}); !isError {
		t.Fatalf("other's send under never_send succeeded: %s", text)
	} else if !strings.Contains(text, "/home/other/secret") {
		t.Fatalf("other's refusal %q does not name the never-send entry", text)
	}
	// other: one file_write_refused, from an offer to its no-write directory.
	if text, isError := alice.Call(t, "send_file", map[string]any{"to": bobSelf, "path": "/home/alice/ok.txt"}); isError {
		t.Fatalf("alice's good offer failed at send_file: %s", text)
	}
	_, refused := fileLimitsSysWaitEvent(t, alice, "declined", fileLimitsSysNoticeBound, "offer_sent")
	if got := fileLimitsSysNoticeReason(refused); got != "write_refused" {
		t.Fatalf("the decline reason is %q, want write_refused", got)
	}
	fileLimitsSysWaitEvent(t, bob, "declined", fileLimitsSysNoticeBound)
	return startedBefore, startedAfter
}

// fileLimitsSysWaitStatus polls status as account until its file-transfer line
// equals want and returns the line and exit code.
func fileLimitsSysWaitStatus(t *testing.T, account, want string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "peers-broker status as "+account+" shows "+want, func() (bool, string) {
		res := syscontainer.RunAsProgram(t, account, nil, brokerProgram, "status")
		if res.ExitCode != 0 {
			return false, "exit " + fmt.Sprint(res.ExitCode) + ": " + res.Stderr
		}
		if line := fileLimitsSysStatusLine(res.Stdout); line != want {
			return false, "line is " + line
		}
		return true, ""
	})
}

// TestREQFileTransfer068_StatusFileSecurityCount checks the text status line
// for a reader with read permission and for an account without it.
func TestREQFileTransfer068_StatusFileSecurityCount(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	fileLimitsSysSecurityEvents(t)

	rootLine := "file transfer: 3 security events in the last 24 hours; see peers-broker audit"
	bobLine := "file transfer: 2 security events in the last 24 hours; ask the Broker's administrator for the audit records"
	fileLimitsSysWaitStatus(t, "root", rootLine)
	fileLimitsSysWaitStatus(t, "other", bobLine)
	root := syscontainer.RunAsProgram(t, "root", nil, brokerProgram, "status")
	if !strings.Contains(root.Stdout, "in the last 24 hours") {
		t.Fatalf("the status text does not keep \"in the last 24 hours\":\n%s", root.Stdout)
	}
	if !fileLimitsSysTextHasLine(root.Stdout, rootLine) {
		t.Fatalf("root's status has no %q line:\n%s", rootLine, root.Stdout)
	}
	other := syscontainer.RunAsProgram(t, "other", nil, brokerProgram, "status")
	if !fileLimitsSysTextHasLine(other.Stdout, bobLine) {
		t.Fatalf("other's status has no %q line:\n%s", bobLine, other.Stdout)
	}
}

// TestREQFileTransfer095_StatusJSONFileSecurityEvents checks the JSON
// file_security_events member for both callers and its since time.
func TestREQFileTransfer095_StatusJSONFileSecurityEvents(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	startedBefore, startedAfter := fileLimitsSysSecurityEvents(t)

	type fileEvents struct {
		Count uint64 `json:"count"`
		Since string `json:"since"`
	}
	read := func(account string) fileEvents {
		t.Helper()
		res := syscontainer.RunAsProgram(t, account, nil, brokerProgram, "status", "--json")
		doc := brokerStatusJSONDoc(t, res, 0)
		raw, ok := doc["file_security_events"]
		if !ok {
			t.Fatalf("status --json as %s carries no file_security_events", account)
		}
		var members map[string]json.RawMessage
		if err := json.Unmarshal(raw, &members); err != nil {
			t.Fatalf("decoding file_security_events members as %s: %v", account, err)
		}
		// design-broker.md specifies count and since for the status --json
		// object; all_accounts is the StatusResponse member that chooses the
		// terminal line's ending, which TestREQFileTransfer068 asserts.
		if _, ok := members["all_accounts"]; ok {
			t.Fatalf("status --json as %s carries all_accounts in file_security_events: %s", account, raw)
		}
		if len(members) != 2 {
			t.Fatalf("file_security_events as %s has %d members, want count and since: %s", account, len(members), raw)
		}
		var events fileEvents
		if err := json.Unmarshal(raw, &events); err != nil {
			t.Fatalf("decoding file_security_events as %s: %v", account, err)
		}
		return events
	}

	harness.Eventually(t, harness.EventTimeout, "status --json reports the counted events", func() (bool, string) {
		root := read("root")
		other := read("other")
		if root.Count != 3 || other.Count != 2 {
			return false, fmt.Sprintf("counts are root %d and other %d, want 3 and 2", root.Count, other.Count)
		}
		return true, ""
	})
	root := read("root")
	other := read("other")
	if root.Since == "" || root.Since != other.Since {
		t.Fatalf("since is root %q and other %q, want the same non-empty time", root.Since, other.Since)
	}
	since, err := time.Parse(time.RFC3339, root.Since)
	if err != nil {
		t.Fatalf("since %q is not RFC 3339: %v", root.Since, err)
	}
	if since.Before(startedBefore.Truncate(time.Second).Add(-time.Second)) || since.After(startedAfter.Add(time.Second)) {
		t.Fatalf("since %s is not the Broker's start between %s and %s", since, startedBefore, startedAfter)
	}
	if since.Before(time.Now().Add(-24*time.Hour + time.Hour)) {
		t.Fatalf("since %s is close to 24 hours ago, want the later Broker start", since)
	}
}

func TestREQFileTransfer037_ContentUnderEachAccount(t *testing.T) {
	if !syscontainer.InContainer() {
		t.Parallel()
		syscontainer.RunPairTest(t, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsRoot("REQ-broker-config-118")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsRoot("REQ-broker-config-118")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		defer syscontainer.PairGuard(t)()
		fileLimits037OnA(t)
	case syscontainer.RoleB:
		defer syscontainer.PairGuard(t)()
		fileLimits037OnB(t)
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

const (
	fileLimitsSys037Pairing   = "fileLimitsSys037-pairing"
	fileLimitsSys037Connected = "fileLimitsSys037-connected"
	fileLimitsSys037BobAddr   = "fileLimitsSys037-bob"
	fileLimitsSys037Topic     = "fileLimitsSys037"
	fileLimitsSys037SentPath  = "/home/alice/secret.bin"
	fileLimitsSys037RecvDir   = "/home/other/.peers-received"
	fileLimitsSys037FileSize  = 1 << 20
)

// fileLimitsSys037BrokerFDs returns the absolute targets of pid's open
// descriptors, failing the test when they cannot be inspected.
func fileLimitsSys037BrokerFDs(t *testing.T, pid int) []string {
	t.Helper()
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading the open descriptors of Broker process %d: %v", pid, err)
	}
	if len(entries) == 0 {
		t.Fatalf("Broker process %d holds no open descriptor to inspect", pid)
	}
	var targets []string
	read := 0
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join(dir, entry.Name()))
		if err != nil {
			continue
		}
		read++
		if strings.HasPrefix(target, "/") {
			targets = append(targets, target)
		}
	}
	if read == 0 {
		t.Fatalf("could not read any open descriptor target of Broker process %d", pid)
	}
	return targets
}

// fileLimitsSys037CheckFDs fails the test when pid holds a descriptor of the
// sent path, the receiving directory, a particular received file, or anything
// under the receiving directory.
func fileLimitsSys037CheckFDs(t *testing.T, pid int, where string, localPaths ...string) {
	t.Helper()
	for _, target := range fileLimitsSys037BrokerFDs(t, pid) {
		if target == fileLimitsSys037SentPath || target == fileLimitsSys037RecvDir ||
			strings.HasPrefix(target, fileLimitsSys037RecvDir+"/") {
			t.Fatalf("%s Broker process %d holds an open descriptor of the file: %s", where, pid, target)
		}
		for _, path := range localPaths {
			if path != "" && target == path {
				t.Fatalf("%s Broker process %d holds an open descriptor of the received file %s", where, pid, path)
			}
		}
	}
}

func fileLimits037OnA(t *testing.T) {
	broker := syscontainer.StartSystemBroker(t, "broker:\n  alias: sysA\n  advertise: \"hostA:17443\"\nfiles:\n  bandwidth: 131072\n")
	alice := syscontainer.NewSession(t, "alice", "alice-agent")
	e2eSysWaitRegistered(t, alice)
	e2eSysJoinTopic(t, alice, fileLimitsSys037Topic)
	aliceSelf := e2eSysSelfAddress(t, alice)
	fileSendShellAs(t, "alice", `head -c 1048576 /dev/zero > "$HOME/secret.bin" && chmod 0600 "$HOME/secret.bin"`)

	operator := syscontainer.NewSession(t, "root", "fileLimitsSys037-operator-a")
	e2eSysWaitRegistered(t, operator)
	text, isError := operator.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key: %s", text)
	}
	var key struct {
		Key       string   `json:"key"`
		Addresses []string `json:"shown_addresses"`
	}
	if err := json.Unmarshal([]byte(text), &key); err != nil {
		t.Fatalf("decoding create_pairing_key %q: %v", text, err)
	}
	address := ""
	for _, shown := range key.Addresses {
		if strings.Contains(shown, "hostA:17443") {
			address = shown
			break
		}
	}
	if address == "" {
		t.Fatalf("create_pairing_key returned no hostA address: %+v", key.Addresses)
	}
	syscontainer.PairWrite(t, fileLimitsSys037Pairing, []byte(address+"\n"+key.Key+"\n"))
	syscontainer.PairAwait(t, fileLimitsSys037Connected, 90*time.Second)
	bobAddr := strings.TrimSpace(string(syscontainer.PairAwait(t, fileLimitsSys037BobAddr, 90*time.Second)))
	e2eSysWaitVisible(t, alice, fileLimitsSys037Topic, bobAddr)

	if text, isError := alice.Call(t, "send_file", map[string]any{"to": bobAddr, "path": fileLimitsSys037SentPath}); isError {
		t.Fatalf("alice's send_file failed: %s", text)
	}
	polls := 0
	started := time.Now()
	harness.EventuallyPoll(t, harness.EventTimeout, "alice's outgoing transfer completes", func(deadline time.Time) (bool, string) {
		fileLimitsSys037CheckFDs(t, broker.PID, "A")
		polls++
		out, state := sysPollDecode[mcpserver.ListTransfersOut](t, deadline, alice, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		for _, transfer := range out.Outgoing {
			if transfer.State == "completed" {
				fileLimitsSys037CheckFDs(t, broker.PID, "A")
				return true, ""
			}
		}
		return false, "no outgoing transfer completed yet"
	})
	if polls < 5 || time.Since(started) < time.Second {
		t.Fatalf("the transfer completed too fast to have been polled: %d polls in %s", polls, time.Since(started))
	}
	_ = aliceSelf
}

func fileLimits037OnB(t *testing.T) {
	broker := syscontainer.StartSystemBroker(t, "broker:\n  alias: sysB\n  advertise: \"hostB:17443\"\nfiles:\n  bandwidth: 131072\n")
	bob := syscontainer.NewSession(t, "other", "bob-agent")
	e2eSysWaitRegistered(t, bob)
	e2eSysJoinTopic(t, bob, fileLimitsSys037Topic)
	bobSelf := e2eSysSelfAddress(t, bob)
	syscontainer.PairWrite(t, fileLimitsSys037BobAddr, []byte(bobSelf+"\n"))

	operator := syscontainer.NewSession(t, "root", "fileLimitsSys037-operator-b")
	e2eSysWaitRegistered(t, operator)
	pairing := strings.Split(strings.TrimSpace(string(syscontainer.PairAwait(t, fileLimitsSys037Pairing, 90*time.Second))), "\n")
	if len(pairing) != 2 {
		t.Fatalf("the pairing file is %q, want an address and a key", pairing)
	}
	if text, isError := operator.Call(t, "connect_broker", map[string]any{"address": pairing[0], "key": pairing[1]}); isError {
		t.Fatalf("connect_broker on host B: %s", text)
	}
	syscontainer.PairWrite(t, fileLimitsSys037Connected, []byte("connected\n"))

	deadline := time.Now().Add(harness.EventTimeout)
	var offerID string
	for offerID == "" {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatal("bob received no offer notice")
		}
		frame, ok := bob.Fake.WaitFrame(remaining)
		if !ok {
			t.Fatal("bob received no offer notice")
		}
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileLimitsSysParseNotice(t, frame.Content)
		if event, _ := object["event"].(string); event == "offered" {
			offerID, _ = object["offer_id"].(string)
		}
	}
	if text, isError := bob.Call(t, "accept_file", map[string]any{"offer_id": offerID}); isError {
		t.Fatalf("accept_file: %s", text)
	}
	polls := 0
	started := time.Now()
	var localPath string
	harness.EventuallyPoll(t, harness.EventTimeout, "bob's incoming transfer completes", func(deadline time.Time) (bool, string) {
		fileLimitsSys037CheckFDs(t, broker.PID, "B")
		polls++
		out, state := sysPollDecode[mcpserver.ListTransfersOut](t, deadline, bob, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		for _, transfer := range out.Incoming {
			if transfer.State == "completed" {
				localPath = transfer.LocalPath
				fileLimitsSys037CheckFDs(t, broker.PID, "B", localPath)
				return true, ""
			}
		}
		return false, "no incoming transfer completed yet"
	})
	if polls < 5 || time.Since(started) < time.Second {
		t.Fatalf("the transfer completed too fast to have been polled: %d polls in %s", polls, time.Since(started))
	}
	if localPath == "" {
		t.Fatal("the completed transfer names no local path")
	}
	info, err := os.Stat(localPath)
	if err != nil {
		t.Fatalf("stating the received file: %v", err)
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("the received file's stat type is %T", info.Sys())
	}
	if want := syscontainer.AccountUID(t, "other"); st.Uid != want {
		t.Fatalf("the received file is owned by uid %d, want bob's uid %d", st.Uid, want)
	}
	if info.Size() != fileLimitsSys037FileSize {
		t.Fatalf("the received file is %d bytes, want %d", info.Size(), fileLimitsSys037FileSize)
	}
}

// fileLimitsSysStageBinary builds a test program and stages it for a system test.
func fileLimitsSysStageBinary(t *testing.T, rel, pkg string, tags ...string) {
	t.Helper()
	bin := harness.BuildPackage(t, pkg, "linux", runtime.GOARCH, tags...)
	data, err := os.ReadFile(bin)
	if err != nil {
		t.Fatalf("reading the built %s binary: %v", pkg, err)
	}
	syscontainer.StageArtifact(t, rel, data, 0o755)
}

// fileLimitsSysFA drives an e2e-fileagent process inside a system test container.
type fileLimitsSysFA struct {
	t      *testing.T
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stderr bytes.Buffer

	mu     sync.Mutex
	events []map[string]any
	used   []bool
}

func fileLimitsSysStartFA(t *testing.T, account, rel string) *fileLimitsSysFA {
	t.Helper()
	cmd := syscontainer.Command(account, nil, syscontainer.ArtifactPath(rel))
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("opening e2e-fileagent stdin: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("opening e2e-fileagent stdout: %v", err)
	}
	fa := &fileLimitsSysFA{t: t, cmd: cmd, stdin: stdin}
	cmd.Stderr = &fa.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting e2e-fileagent as %s: %v", account, err)
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64<<10), 16<<20)
		for scanner.Scan() {
			var object map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &object); err != nil {
				continue
			}
			fa.mu.Lock()
			fa.events = append(fa.events, object)
			fa.used = append(fa.used, false)
			fa.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-done
		}
		if t.Failed() && fa.stderr.Len() > 0 {
			t.Logf("e2e-fileagent stderr:\n%s", fa.stderr.String())
		}
	})
	return fa
}

func (fa *fileLimitsSysFA) command(command map[string]any) {
	fa.t.Helper()
	data, err := json.Marshal(command)
	if err != nil {
		fa.t.Fatalf("encoding an e2e-fileagent command: %v", err)
	}
	if _, err := fa.stdin.Write(append(data, '\n')); err != nil {
		fa.t.Fatalf("writing an e2e-fileagent command: %v", err)
	}
}

func (fa *fileLimitsSysFA) waitWhere(what string, bound time.Duration, match func(map[string]any) bool) map[string]any {
	fa.t.Helper()
	deadline := time.Now().Add(bound)
	for {
		fa.mu.Lock()
		for i, object := range fa.events {
			if fa.used[i] || !match(object) {
				continue
			}
			fa.used[i] = true
			fa.mu.Unlock()
			return object
		}
		seen := make([]string, 0, len(fa.events))
		for _, object := range fa.events {
			ev, _ := object["event"].(string)
			seen = append(seen, ev)
		}
		fa.mu.Unlock()
		if !time.Now().Before(deadline) {
			fa.t.Fatalf("e2e-fileagent sent no %s within %s (events: %v; stderr: %s)", what, bound, seen, fa.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (fa *fileLimitsSysFA) register(agent, name string, topics ...string) map[string]any {
	fa.t.Helper()
	command := map[string]any{"cmd": "register", "agent": agent, "name": name}
	if len(topics) > 0 {
		command["topics"] = topics
	}
	fa.command(command)
	return fa.waitWhere("registered for "+agent, fileLimitsSysNoticeBound, func(object map[string]any) bool {
		gotEvent, _ := object["event"].(string)
		gotAgent, _ := object["agent"].(string)
		return gotEvent == "registered" && gotAgent == agent
	})
}

func (fa *fileLimitsSysFA) offer(agent string, fields map[string]any) map[string]any {
	fa.t.Helper()
	command := map[string]any{"cmd": "offer", "agent": agent}
	for key, value := range fields {
		command[key] = value
	}
	fa.command(command)
	return fa.waitWhere("offer_sent for "+agent, fileLimitsSysNoticeBound, func(object map[string]any) bool {
		gotEvent, _ := object["event"].(string)
		gotAgent, _ := object["agent"].(string)
		return gotEvent == "offer_sent" && gotAgent == agent
	})
}

func (fa *fileLimitsSysFA) offerBatch(agent string, fields map[string]any, count int) map[string]any {
	fa.t.Helper()
	command := map[string]any{"cmd": "offer_batch", "agent": agent, "count": count}
	for key, value := range fields {
		command[key] = value
	}
	fa.command(command)
	return fa.waitWhere("offers_sent for "+agent, fileLimitsSysNoticeBound, func(object map[string]any) bool {
		gotEvent, _ := object["event"].(string)
		gotAgent, _ := object["agent"].(string)
		return gotEvent == "offers_sent" && gotAgent == agent
	})
}

func (fa *fileLimitsSysFA) requestPolicy(agent string) map[string]any {
	fa.t.Helper()
	fa.command(map[string]any{"cmd": "request_policy", "agent": agent})
	return fa.waitWhere("file_policy for "+agent, fileLimitsSysNoticeBound, func(object map[string]any) bool {
		gotEvent, _ := object["event"].(string)
		gotAgent, _ := object["agent"].(string)
		return gotEvent == "file_policy" && gotAgent == agent
	})
}

// fileLimitsSysFP drives a fakepeer process inside a system test container.
type fileLimitsSysFP struct {
	t           *testing.T
	cmd         *exec.Cmd
	stdin       io.WriteCloser
	stderr      bytes.Buffer
	fingerprint string

	mu     sync.Mutex
	events []map[string]any
	used   []bool
}

func fileLimitsSysStartFP(t *testing.T, account, name, rel string) *fileLimitsSysFP {
	t.Helper()
	home := "/home/" + account + "/" + name + "-home"
	root := "/home/" + account + "/" + name + "-root"
	fileSendShellAs(t, account, fmt.Sprintf("mkdir -p %q %q", home, root))
	cmd := syscontainer.Command(account, []string{
		"PEERS_TEST_HOME=" + home,
		"PEERS_TEST_RUNTIME_ROOT=" + root,
	}, syscontainer.ArtifactPath(rel))
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("opening fakepeer stdin: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("opening fakepeer stdout: %v", err)
	}
	fp := &fileLimitsSysFP{t: t, cmd: cmd, stdin: stdin}
	cmd.Stderr = &fp.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting fakepeer as %s: %v", account, err)
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64<<10), 32<<20)
		for scanner.Scan() {
			var object map[string]any
			if err := json.Unmarshal(scanner.Bytes(), &object); err != nil {
				continue
			}
			fp.mu.Lock()
			fp.events = append(fp.events, object)
			fp.used = append(fp.used, false)
			fp.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = stdin.Close()
		done := make(chan struct{})
		go func() { _ = cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-done
		}
		if t.Failed() && fp.stderr.Len() > 0 {
			t.Logf("fakepeer stderr:\n%s", fp.stderr.String())
		}
	})
	ready := fp.waitWhere("ready", fileLimitsSysNoticeBound, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		return event == "ready"
	})
	fp.fingerprint, _ = ready["fingerprint"].(string)
	if fp.fingerprint == "" {
		t.Fatalf("the fake peer reported no fingerprint: %v", ready)
	}
	return fp
}

func (fp *fileLimitsSysFP) command(command map[string]any) {
	fp.t.Helper()
	data, err := json.Marshal(command)
	if err != nil {
		fp.t.Fatalf("encoding a fakepeer command: %v", err)
	}
	if _, err := fp.stdin.Write(append(data, '\n')); err != nil {
		fp.t.Fatalf("writing a fakepeer command: %v", err)
	}
}

func (fp *fileLimitsSysFP) waitWhere(what string, bound time.Duration, match func(map[string]any) bool) map[string]any {
	fp.t.Helper()
	deadline := time.Now().Add(bound)
	for {
		fp.mu.Lock()
		for i, object := range fp.events {
			if fp.used[i] || !match(object) {
				continue
			}
			fp.used[i] = true
			fp.mu.Unlock()
			return object
		}
		for _, object := range fp.events {
			if ev, _ := object["event"].(string); ev == "error" {
				message, _ := object["message"].(string)
				fp.mu.Unlock()
				fp.t.Fatalf("fakepeer reported an error while waiting for %s: %s", what, message)
			}
		}
		fp.mu.Unlock()
		if !time.Now().Before(deadline) {
			fp.t.Fatalf("fakepeer sent no %s within %s (stderr: %s)", what, bound, fp.stderr.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (fp *fileLimitsSysFP) pair(address, key string) string {
	fp.t.Helper()
	fp.command(map[string]any{"cmd": "pair", "address": address, "key": key})
	paired := fp.waitWhere("paired", fileLimitsSysNoticeBound, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		return event == "paired"
	})
	fp.waitWhere("linked", fileLimitsSysNoticeBound, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		return event == "linked"
	})
	fpValue, _ := paired["fingerprint"].(string)
	if fpValue == "" {
		fp.t.Fatalf("the fake peer reported no fingerprint: %v", paired)
	}
	return fpValue
}

func (fp *fileLimitsSysFP) publish(topic, name, ref string) {
	fp.t.Helper()
	fp.command(map[string]any{"cmd": "digests", "topics": []string{topic}})
	digests := fp.waitWhere("digests_sent", fileLimitsSysNoticeBound, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		return event == "digests_sent"
	})
	sent, _ := digests["sent"].([]any)
	if len(sent) != 1 {
		fp.t.Fatalf("the fake peer sent %d digests, want 1: %v", len(sent), digests)
	}
	digest, _ := sent[0].(string)
	fp.command(map[string]any{
		"cmd": "roster", "digest": digest,
		"members": []map[string]any{{"name": name, "ref": ref, "status": "idle"}},
	})
	fp.waitWhere("roster_sent", fileLimitsSysNoticeBound, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		return event == "roster_sent"
	})
}

func (fp *fileLimitsSysFP) sendFile(sender, senderRef, target, targetRef string, spec map[string]any) map[string]any {
	fp.t.Helper()
	fp.command(map[string]any{
		"cmd": "file_send", "sender": sender, "sender_ref": senderRef,
		"target": target, "target_ref": targetRef, "file": spec,
	})
	return fp.waitWhere("file_sent", fileLimitsSysNoticeBound, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		return event == "file_sent"
	})
}

func (fp *fileLimitsSysFP) waitFileMessage(kind, offerID string) map[string]any {
	fp.t.Helper()
	return fp.waitWhere("file_message "+kind, fileLimitsSysNoticeBound, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		gotKind, _ := object["kind"].(string)
		gotID, _ := object["offer_id"].(string)
		return event == "file_message" && gotKind == kind && (offerID == "" || gotID == offerID)
	})
}

var fileLimitsSys115Spec = map[string]any{
	"kind": "offer", "offer_id": "43000000-0000-4000-8000-000000000001",
	"path": "/home/other/" + "f.txt", "real_path": "/home/other/" + "f.txt",
	"name": "f.txt", "path_type": "file", "size": 1,
	"sha256": strings.Repeat("0", 64), "mode": 0o644,
	"owner":    map[string]any{"uid": 1000, "name": "other"},
	"modified": "2026-12-14T01:02:03Z", "delivery": "inline",
	"expires_in_ms": 1800000, "media_type": "text/plain",
}

// fileLimitsSysSplitAddress splits a unique address into its name, ref and
// fingerprint.
func fileLimitsSysSplitAddress(address string) (name, ref, fp string) {
	name = address
	if at := strings.LastIndexByte(name, '@'); at >= 0 {
		fp = name[at+1:]
		name = name[:at]
	}
	if open := strings.LastIndex(name, " ["); open >= 0 && strings.HasSuffix(name, "]") {
		ref = name[open+2 : len(name)-1]
		name = name[:open]
	}
	return name, ref, fp
}

func fileLimitsSysPairKeyFor(t *testing.T, operator *syscontainer.Session, want string) (string, string) {
	t.Helper()
	text, isError := operator.Call(t, "create_pairing_key", map[string]any{})
	if isError {
		t.Fatalf("create_pairing_key: %s", text)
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
	for _, shown := range out.Addresses {
		if want == "" || strings.Contains(shown, want) {
			return shown, out.Key
		}
	}
	t.Fatalf("create_pairing_key returned no address containing %q: %+v", want, out.Addresses)
	return "", ""
}

func fileLimitsSysPairKey(t *testing.T, operator *syscontainer.Session) (string, string) {
	t.Helper()
	return fileLimitsSysPairKeyFor(t, operator, "")
}

// TestREQFileTransfer115_SystemBrokerAcceptFrom checks that a system Broker
// enforces files.accept_from without giving its entries to an adapter.
func TestREQFileTransfer115_SystemBrokerAcceptFrom(t *testing.T) {
	if !syscontainer.InContainer() {
		fileLimitsSysStageBinary(t, "fl115/e2e-fileagent", "./test/e2e/cmd/e2e-fileagent", "peers_testenv")
		fileLimitsSysStageBinary(t, "fl115/fakepeer", "./test/e2e/fakepeer", "e2e", "peers_testenv")
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	cmd := syscontainer.Command("other", nil, "test", "-r", permConfigPath)
	if err := cmd.Run(); err == nil {
		t.Fatalf("account other can read %s, the case needs an account without read permission", permConfigPath)
	}
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n  advertise: \"127.0.0.1:17443\"\n")
	operator := syscontainer.NewSession(t, "root", "fl115-operator")
	e2eSysWaitRegistered(t, operator)

	const topic = "fl115"
	beta := syscontainer.NewSession(t, "other", "beta")
	e2eSysWaitRegistered(t, beta)
	e2eSysJoinTopic(t, beta, topic)
	betaUnique := fileSendUniqueAddress(t, beta)
	name, ref, _ := fileLimitsSysSplitAddress(betaUnique)
	if name != "beta" || ref == "" {
		t.Fatalf("beta's unique address is %q, want beta [ref]", betaUnique)
	}

	allowed := fileLimitsSysStartFP(t, "peer", "allowed", "fl115/fakepeer")
	allowedAddr, allowedKey := fileLimitsSysPairKey(t, operator)
	allowed.pair(allowedAddr, allowedKey)
	allowed.publish(topic, "allowed", "111111")
	allowedFP := allowed.fingerprint

	denied := fileLimitsSysStartFP(t, "other", "denied", "fl115/fakepeer")
	deniedAddr, deniedKey := fileLimitsSysPairKey(t, operator)
	denied.pair(deniedAddr, deniedKey)
	denied.publish(topic, "denied", "222222")
	deniedPeerFP := denied.fingerprint

	if text, isError := operator.Call(t, "set_config", map[string]any{
		"key": "files.accept_from", "value": "['*@" + allowedFP + "']",
	}); isError {
		t.Fatalf("set_config files.accept_from: %s", text)
	}

	// Wait until beta sees the denied peer's member in the topic.
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the denied peer's member becomes visible", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListAgentsOut](t, deadline, beta, "list_agents", nil)
		if state != "" {
			return false, state
		}
		var seen []string
		for _, agent := range out.Agents {
			seen = append(seen, agent.Address+" "+agent.UniqueAddress)
			gotName := fileSendAgentName(agent.Address)
			if gotName == "denied" {
				_, _, fp := fileLimitsSysSplitAddress(agent.UniqueAddress)
				if strings.HasPrefix(deniedPeerFP, fp) {
					return true, ""
				}
			}
		}
		return false, "denied is not visible with its fingerprint; agents: " + strings.Join(seen, "; ")
	})

	fa := fileLimitsSysStartFA(t, "other", "fl115/e2e-fileagent")
	fa.register("probe", "probe")
	policyEvent := fa.requestPolicy("probe")
	if ok, _ := policyEvent["ok"].(bool); !ok {
		t.Fatalf("request_policy failed: %v", policyEvent)
	}
	policy, _ := policyEvent["policy"].(map[string]any)
	if policy == nil {
		t.Fatalf("file_policy event carries no policy: %v", policyEvent)
	}
	if _, ok := policy["accept_from"]; ok {
		t.Fatalf("the file policy carries accept_from: %v", policy)
	}
	rawPolicy, _ := json.Marshal(policyEvent)
	if strings.Contains(string(rawPolicy), allowedFP) || strings.Contains(string(rawPolicy), "accept_from") {
		t.Fatalf("the file policy answer carries accept_from or its entries: %s", rawPolicy)
	}

	// An offer from the other, not allowed, peer is declined sender_not_allowed.
	sent := denied.sendFile("denied", "222222", name, ref, fileLimitsSys115Spec)
	if delivered, _ := sent["delivered"].(bool); !delivered {
		t.Fatalf("the denied peer's offer delivery = %v, want delivered for the policy answer: %v", sent["delivered"], sent)
	}
	decline := denied.waitFileMessage("peers.file.decline", "43000000-0000-4000-8000-000000000001")
	parts, _ := decline["parts"].([]any)
	if len(parts) == 0 {
		t.Fatalf("the decline message carries no parts: %v", decline)
	}
	part, _ := parts[0].(map[string]any)
	data, _ := part["data"].(map[string]any)
	if reason, _ := data["reason"].(string); reason != "sender_not_allowed" {
		t.Fatalf("the decline reason is %q, want sender_not_allowed: %v", reason, decline)
	}
	fileLimitsSysNoFrame(t, beta, time.Second)
}

// fileLimitsSysAccountCapHostA runs the peer half of the system account-cap scenario: an
// agent of a paired host sends one offer to the other account's agent after
// that account's limit was reached.
func fileLimitsSysAccountCapHostA(t *testing.T, prefix, topic string) {
	t.Helper()
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sysA\n  advertise: \"hostA:17443\"\n")
	alpha := syscontainer.NewSession(t, "peer", "alpha")
	e2eSysWaitRegistered(t, alpha)
	e2eSysJoinTopic(t, alpha, topic)
	operator := syscontainer.NewSession(t, "root", prefix+"-operator-a")
	e2eSysWaitRegistered(t, operator)
	address, key := fileLimitsSysPairKeyFor(t, operator, "hostA:17443")
	syscontainer.PairWrite(t, prefix+"-pairing", []byte(address+"\n"+key+"\n"))
	syscontainer.PairAwait(t, prefix+"-connected", 90*time.Second)
	alphaUnique := fileSendUniqueAddress(t, alpha)
	syscontainer.PairWrite(t, prefix+"-alpha", []byte(alphaUnique+"\n"))
	other := strings.TrimSpace(string(syscontainer.PairAwait(t, prefix+"-other", 90*time.Second)))
	e2eSysWaitVisible(t, alpha, topic, other)
	syscontainer.PairAwait(t, prefix+"-ready", 120*time.Second)
	fileSendShellAs(t, "peer", `printf 'peer\n' > "$HOME/peer.txt"`)
	if text, isError := alpha.Call(t, "send_file", map[string]any{"to": other, "path": "/home/peer/peer.txt"}); isError {
		t.Fatalf("the peer's offer to the other account failed: %s", text)
	}
	syscontainer.PairAwait(t, prefix+"-done", 120*time.Second)
}

// fileLimitsSysAccountCapHostB runs the system Broker half of the account-cap scenario:
// 32 agents of account peer make 256 offers, the next is refused busy, and
// account other still receives a peer's offer and makes its own.
func fileLimitsSysAccountCapHostB(t *testing.T, prefix, topic, artifact string) {
	t.Helper()
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sysB\n  advertise: \"hostB:17443\"\n")
	other := syscontainer.NewSession(t, "other", "other-beta")
	e2eSysWaitRegistered(t, other)
	e2eSysJoinTopic(t, other, topic)
	otherAddr := e2eSysSelfAddress(t, other)
	syscontainer.PairWrite(t, prefix+"-other", []byte(otherAddr+"\n"))

	operator := syscontainer.NewSession(t, "root", prefix+"-operator-b")
	e2eSysWaitRegistered(t, operator)
	pairing := strings.Split(strings.TrimSpace(string(syscontainer.PairAwait(t, prefix+"-pairing", 90*time.Second))), "\n")
	if len(pairing) != 2 {
		t.Fatalf("the pairing file is %q, want an address and a key", strings.Join(pairing, "|"))
	}
	if text, isError := operator.Call(t, "connect_broker", map[string]any{"address": pairing[0], "key": pairing[1]}); isError {
		t.Fatalf("connect_broker on host B: %s", text)
	}
	syscontainer.PairWrite(t, prefix+"-connected", []byte("connected\n"))

	fa := fileLimitsSysStartFA(t, "peer", artifact)
	addresses := make(map[string]string)
	for i := 0; i < 32; i++ {
		name := fmt.Sprintf("a%d", i)
		reg := fa.register(name, name, topic)
		address, _ := reg["address"].(string)
		if address == "" {
			address, _ = reg["unique_address"].(string)
		}
		if address == "" {
			t.Fatalf("registered event for %s carries no address: %v", name, reg)
		}
		addresses[name] = address
	}
	alphaUnique := strings.TrimSpace(string(syscontainer.PairAwait(t, prefix+"-alpha", 120*time.Second)))
	_ = alphaUnique

	// Wait until other-beta sees all 32 peer agents and the peer's alpha.
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "other-beta sees the peer account's agents and alpha", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListAgentsOut](t, deadline, other, "list_agents", map[string]any{"topic": topic})
		if state != "" {
			return false, state
		}
		seen := map[string]bool{}
		for _, agent := range out.Agents {
			seen[fileSendAgentName(agent.Address)] = true
		}
		if !seen["alpha"] {
			return false, "alpha is not visible yet"
		}
		for name := range addresses {
			if !seen[name] {
				return false, name + " is not visible yet"
			}
		}
		return true, ""
	})

	zeroSHA := strings.Repeat("0", 64)
	offerFields := func(to string) map[string]any {
		return map[string]any{
			"to": to, "file_name": "f.bin", "size": 1, "sha256": zeroSHA,
		}
	}
	for i := 0; i < 32; i++ {
		sender := fmt.Sprintf("a%d", i)
		target := otherAddr
		if i > 0 {
			target = addresses[fmt.Sprintf("a%d", i-1)]
		}
		event := fa.offerBatch(sender, offerFields(target), 8)
		if ok, _ := event["ok"].(bool); !ok {
			t.Fatalf("sender %s did not make its 8 offers: %v", sender, event)
		}
		if made, _ := event["made"].(float64); made != 8 {
			t.Fatalf("sender %s made %v offers, want 8: %v", sender, made, event)
		}
	}
	busy := fa.offer("a31", offerFields(otherAddr))
	if ok, _ := busy["ok"].(bool); ok {
		t.Fatalf("the 257th offer was sent: %v", busy)
	}
	if code, _ := busy["code"].(string); code != "busy" {
		t.Fatalf("the 257th offer failure code is %q, want busy: %v", code, busy)
	}
	syscontainer.PairWrite(t, prefix+"-ready", []byte("ready\n"))

	// Wait for the peer's offer to reach other-beta.
	deadline := time.Now().Add(90 * time.Second)
	foundPeerOffer := false
	for !foundPeerOffer {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatal("other-beta received no offer from the peer's alpha")
		}
		frame, ok := other.Fake.WaitFrame(remaining)
		if !ok {
			t.Fatal("other-beta received no frame from the peer's offer")
		}
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileLimitsSysParseNotice(t, frame.Content)
		if event, _ := object["event"].(string); event != "offered" {
			continue
		}
		peer, _ := object["peer"].(string)
		name, _, _ := fileLimitsSysSplitAddress(peer)
		if name == "alpha" {
			foundPeerOffer = true
		}
	}
	if !foundPeerOffer {
		t.Fatal("no offered notice from alpha")
	}

	// The other account makes its own offer and it reaches a31.
	fileSendShellAs(t, "other", `printf 'other\n' > "$HOME/own.txt"`)
	if text, isError := other.Call(t, "send_file", map[string]any{"to": addresses["a31"], "path": "/home/other/own.txt"}); isError {
		t.Fatalf("the other account's offer failed: %s", text)
	}
	fa.waitWhere("offer for a31", 90*time.Second, func(object map[string]any) bool {
		event, _ := object["event"].(string)
		agent, _ := object["agent"].(string)
		return event == "offer" && agent == "a31"
	})
	syscontainer.PairWrite(t, prefix+"-done", []byte("done\n"))
}

func fileLimitsSysAccountCap(t *testing.T, prefix string) {
	if !syscontainer.InContainer() {
		fileLimitsSysStageBinary(t, prefix+"/e2e-fileagent", "./test/e2e/cmd/e2e-fileagent", "peers_testenv")
		t.Parallel()
		syscontainer.RunPairTest(t, e2ePairOptions,
			syscontainer.RoleOptions(syscontainer.RoleA, syscontainer.AsRoot("REQ-broker-config-118")),
			syscontainer.RoleOptions(syscontainer.RoleB, syscontainer.AsRoot("REQ-broker-config-118")))
		return
	}
	switch syscontainer.PairRole() {
	case syscontainer.RoleA:
		defer syscontainer.PairGuard(t)()
		fileLimitsSysAccountCapHostA(t, prefix, prefix)
	case syscontainer.RoleB:
		defer syscontainer.PairGuard(t)()
		fileLimitsSysAccountCapHostB(t, prefix, prefix, prefix+"/e2e-fileagent")
	default:
		t.Fatalf("the pair test runs in a pair container as role A or B")
	}
}

// TestREQFileTransfer093_SystemAccountLimit checks on a system Broker that after
// one account reaches its open-offer limit, an agent of another account still
// receives an offer from a peer and still makes one.
func TestREQFileTransfer093_SystemAccountLimit(t *testing.T) {
	fileLimitsSysAccountCap(t, "fl093")
}

// TestREQFileTransfer113_SystemAccountCap checks the open-offer cap of one
// account on a system Broker and that the other account is unaffected.
func TestREQFileTransfer113_SystemAccountCap(t *testing.T) {
	fileLimitsSysAccountCap(t, "fl113")
}
