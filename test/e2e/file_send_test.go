//go:build e2e

package e2e

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// fileSendTopic is the topic the sending and receiving agents share.
const fileSendTopic = "files"

// fileSendOfferBound bounds waiting for one file-transfer notice. Hashing a
// small file and carrying the offer is quick on an idle local pair, and the
// bound also covers starting hashing for a large file before this unit's
// channel delivery is available.
const fileSendOfferBound = 60 * time.Second

// fileSendStableWindow is a deliberate negative observation: one second is long
// enough for an offer that should not be made to surface.
const fileSendStableWindow = time.Second

// fileSendPairNodes starts two host-local nodes without starting their Brokers.
func fileSendPairNodes(t *testing.T) (a, b *harness.Node) {
	t.Helper()
	a = harness.NewLocalHost(t, harness.LocalOptions{Name: "file-send-a"})
	b = harness.NewLocalHost(t, harness.LocalOptions{Name: "file-send-b"})
	return a, b
}

// fileSendPairBrokers starts both Brokers with the given configuration and
// environment, pairs them, and returns the nodes and both fingerprints.
func fileSendPairBrokers(t *testing.T, a, b *harness.Node, extraA, extraB string, envB map[string]string) (fpA, fpB string) {
	t.Helper()
	chatBroker(t, a, "fileA", extraA)
	listenB := b.FreeAddr(t)
	start := b.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: harness.ConfigYAML(chatConfig("fileB", listenB), extraB),
		Env:        envB,
	})
	if !start.Running {
		t.Fatalf("the Broker on B did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	listenB = start.Address(listenB)

	opA := chatOperator(t, a)
	opB := chatOperator(t, b)
	key := chatPairKey(t, opB)
	chatConnect(t, opA, listenB, key.Key)
	chatWaitPeer(t, a, "fileB")
	chatWaitPeer(t, b, "fileA")
	opA.End(t)
	opB.End(t)
	return chatHostFingerprint(t, a), chatHostFingerprint(t, b)
}

// fileSendPair starts two host-local nodes with the given extra configuration
// fragments, pairs their Brokers, and returns the nodes and both fingerprints.
func fileSendPair(t *testing.T, extraA, extraB string) (a, b *harness.Node, fpA, fpB string) {
	t.Helper()
	a, b = fileSendPairNodes(t)
	fpA, fpB = fileSendPairBrokers(t, a, b, extraA, extraB, nil)
	return a, b, fpA, fpB
}

// fileSendWorker starts a simulated session that is registered and has joined
// the shared topic, returning it and its listing.
func fileSendWorker(t *testing.T, host *harness.Node, name, workdir string, env map[string]string) (*harness.Session, mcpserver.ListAgentsOut) {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{
		Name:     name,
		StartMCP: true,
		Workdir:  workdir,
		Env:      env,
	})
	out := chatWaitRegistered(t, s, name)
	chatJoinTopic(t, s, fileSendTopic)
	return s, out
}

// fileSendWorkspace creates a plain workspace for a session's working
// directory.
func fileSendWorkspace(t *testing.T, host *harness.Node) string {
	t.Helper()
	return host.Workspace(t, "plain", "", "")
}

// fileSendWrite writes data at path with mode under the node's account.
func fileSendWrite(t *testing.T, host *harness.Node, path string, data []byte, mode uint32) {
	t.Helper()
	host.WriteFile(t, path, data, mode)
}

// fileSendNotice waits for the next frame from the fixed file-transfer sender
// and returns its fixed line and decoded JSON object.
func fileSendNotice(t *testing.T, s *harness.Session, bound time.Duration) (string, map[string]any) {
	t.Helper()
	frame := s.WaitFrame(t, bound)
	if frame.FromName != envelope.FileNoticeSender {
		t.Fatalf("session %s received a message from %q, want a file-transfer notice from %q", sName(s), frame.FromName, envelope.FileNoticeSender)
	}
	return fileSendParseNotice(t, frame.Content)
}

// fileSendParseNotice splits a wrapped notice into its fixed line and JSON
// object.
func fileSendParseNotice(t *testing.T, content string) (string, map[string]any) {
	t.Helper()
	body := chatEnvelopeBody(t, content)
	index := strings.Index(body, "\n{")
	if index < 0 {
		t.Fatalf("a file-transfer notice has no JSON object: %.160q", body)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(body[index+1:]), &object); err != nil {
		t.Fatalf("decoding a file-transfer notice: %v; body %.200q", err, body)
	}
	return body[:index], object
}

// fileSendNoNotice requires that the session receives no new frame within the
// stable window.
func fileSendNoNotice(t *testing.T, s *harness.Session) {
	t.Helper()
	before := len(s.Fake().Frames())
	harness.Consistently(t, fileSendStableWindow, "session "+sName(s)+" receives no file-transfer notice", func() (bool, string) {
		if frames := s.Fake().Frames(); len(frames) != before {
			return false, fmt.Sprintf("the session has %d frames, want the %d from before", len(frames), before)
		}
		return true, ""
	})
}

// sName names a session in a failure message; the harness Session exposes no
// name accessor, so this keeps messages readable without one.
func sName(*harness.Session) string { return "the session" }

// fileSendWaitVisible waits until observer lists an agent at address, either
// its display or its unique address. Cross-Broker topic membership arrives
// after join_topic returns, so a send issued before the peer's roster is
// applied is refused not_visible.
func fileSendWaitVisible(t *testing.T, observer *harness.Session, address string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the agent "+address+" is visible", func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, observer, "list_agents", nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.Address == address || agent.UniqueAddress == address {
				return true, ""
			}
		}
		return false, address + " is not listed"
	})
}

// fileSendWaitMutualVisible waits until sender and receiver list each other, so
// each Broker's topic record holds the other's membership before an offer is
// sent.
func fileSendWaitMutualVisible(t *testing.T, sender *harness.Session, senderOut mcpserver.ListAgentsOut, receiver *harness.Session, receiverOut mcpserver.ListAgentsOut) {
	t.Helper()
	fileSendWaitVisible(t, sender, receiverOut.SelfUniqueAddress)
	fileSendWaitVisible(t, receiver, senderOut.SelfUniqueAddress)
}

// fileSendSend calls send_file and returns the successful result.
func fileSendSend(t *testing.T, s *harness.Session, to, path, note string) mcpserver.SendFileOut {
	t.Helper()
	fileSendWaitVisible(t, s, to)
	args := map[string]any{"to": to, "path": path}
	if note != "" {
		args["note"] = note
	}
	r := s.Call(t, "send_file", args)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.SendFileOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding send_file: %v", err)
	}
	return out
}

// fileSendAccept calls accept_file and returns the successful result.
func fileSendAccept(t *testing.T, s *harness.Session, offerID string) mcpserver.AcceptFileOut {
	t.Helper()
	r := s.Call(t, "accept_file", map[string]any{"offer_id": offerID})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.AcceptFileOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding accept_file: %v", err)
	}
	return out
}

// fileSendDecline calls decline_file and requires success.
func fileSendDecline(t *testing.T, s *harness.Session, offerID, note string) {
	t.Helper()
	args := map[string]any{"offer_id": offerID}
	if note != "" {
		args["note"] = note
	}
	s.Call(t, "decline_file", args).MustOK(t)
}

// fileSendList calls list_transfers and returns the decoded result.
func fileSendList(t *testing.T, s *harness.Session) mcpserver.ListTransfersOut {
	t.Helper()
	r := s.Call(t, "list_transfers", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListTransfersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_transfers: %v", err)
	}
	return out
}

// fileSendFindTransfer returns the transfer with offerID from a listing.
func fileSendFindTransfer(out mcpserver.ListTransfersOut, offerID string) (mcpserver.TransferOut, bool) {
	for _, transfer := range out.Incoming {
		if transfer.OfferID == offerID {
			return transfer, true
		}
	}
	for _, transfer := range out.Outgoing {
		if transfer.OfferID == offerID {
			return transfer, true
		}
	}
	return mcpserver.TransferOut{}, false
}

// fileSendSHA256 returns the hexadecimal SHA-256 of data.
func fileSendSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// fileSendAccountName returns the name of the account running the tests, the
// owner every file the test writes carries.
func fileSendAccountName(t *testing.T) string {
	t.Helper()
	u, err := user.LookupId(strconv.Itoa(os.Getuid()))
	if err != nil {
		t.Fatalf("looking up the test account: %v", err)
	}
	return u.Username
}

// fileSendOfferNotice waits for an offer notice and returns its object.
func fileSendOfferNotice(t *testing.T, s *harness.Session) map[string]any {
	t.Helper()
	_, object := fileSendNotice(t, s, fileSendOfferBound)
	if event, _ := object["event"].(string); event != "offered" {
		t.Fatalf("the notice event is %q, want offered", event)
	}
	return object
}

// TestREQFileTransfer010_SendFileDescription checks that the registered
// send_file description states what goes to the receiver, that only a regular
// file is sent, and that the never-send list applies.
func TestREQFileTransfer010_SendFileDescription(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-send-description"})
	chatBroker(t, host, "desc")
	s, _ := fileSendWorker(t, host, "alpha", fileSendWorkspace(t, host), nil)

	var description string
	for _, tool := range s.Tools(t) {
		if tool.Name == "send_file" {
			description = tool.Description
		}
	}
	if description == "" {
		t.Fatal("send_file is not in the tools list, or has no description")
	}
	for _, want := range []string{
		"given and resolved paths, owner, permission bits, size and SHA-256 digest go to the receiver",
		"Only a regular file is sent",
		"never-send list applies",
	} {
		if !strings.Contains(description, want) {
			t.Fatalf("the send_file description does not state %q: %q", want, description)
		}
	}
}

// TestREQFileTransfer021_AcceptFromDefault checks that files.accept_from
// defaults to *, that reading it gives *, and that an offer from a visible agent
// reaches the receiving agent as an offer notice.
func TestREQFileTransfer021_AcceptFromDefault(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")
	if got := ctConfigGetValue(t, b, "files.accept_from"); got != `["*"]` {
		t.Fatalf("files.accept_from = %q, want [\"*\"]", got)
	}

	senderWorkspace := fileSendWorkspace(t, a)
	receiverWorkspace := fileSendWorkspace(t, b)
	sender, senderOut := fileSendWorker(t, a, "alpha", senderWorkspace, nil)
	receiver, receiverOut := fileSendWorker(t, b, "beta", receiverWorkspace, nil)
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	path := filepath.Join(senderWorkspace, "hello.txt")
	fileSendWrite(t, a, path, []byte("hello, receiver\n"), 0o644)
	offer := fileSendSend(t, sender, receiverOut.Self, path, "")
	if offer.State != "hashing" {
		t.Fatalf("send_file returned state %q, want hashing", offer.State)
	}
	object := fileSendOfferNotice(t, receiver)
	if got, _ := object["offer_id"].(string); got != offer.OfferID {
		t.Fatalf("the offer notice names offer %q, want %q", got, offer.OfferID)
	}
	fileSendDecline(t, receiver, offer.OfferID, "")
}

// fileSendSender starts a sending session in a fresh workspace of a and
// returns it with its listing and workspace.
func fileSendSender(t *testing.T, a *harness.Node, name string, env map[string]string) (*harness.Session, mcpserver.ListAgentsOut, string) {
	t.Helper()
	workdir := fileSendWorkspace(t, a)
	s, out := fileSendWorker(t, a, name, workdir, env)
	return s, out, workdir
}

// fileSendReceiver starts a receiving session in a fresh workspace of b and
// returns it with its listing and workspace.
func fileSendReceiver(t *testing.T, b *harness.Node, name string) (*harness.Session, mcpserver.ListAgentsOut, string) {
	t.Helper()
	workdir := fileSendWorkspace(t, b)
	s, out := fileSendWorker(t, b, name, workdir, nil)
	return s, out, workdir
}

// fileSendNoticeEvent waits for the next file-transfer notice and requires its
// event to equal event.
func fileSendNoticeEvent(t *testing.T, s *harness.Session, event string) map[string]any {
	t.Helper()
	_, object := fileSendNotice(t, s, fileSendOfferBound)
	if got, _ := object["event"].(string); got != event {
		t.Fatalf("the notice event is %q, want %q; object %v", got, event, object)
	}
	return object
}

// fileSendAwaitCompleted waits for the incoming transfer to finish and returns
// its listing entry, which names the written local path.
func fileSendAwaitCompleted(t *testing.T, s *harness.Session, offerID string) mcpserver.TransferOut {
	t.Helper()
	var found mcpserver.TransferOut
	harness.EventuallyPoll(t, harness.EventTimeout, "transfer "+offerID+" completes", func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListTransfersOut](t, deadline, s, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		transfer, ok := fileSendFindTransfer(out, offerID)
		if !ok {
			return false, "the transfer is not listed"
		}
		if transfer.State != "completed" {
			return false, "the transfer is " + transfer.State
		}
		found = transfer
		return true, ""
	})
	return found
}

// fileSendReceive accepts offerID, waits for the received notice and the
// completed listing entry, and returns the bytes written to the local path.
func fileSendReceive(t *testing.T, receiver *harness.Session, host *harness.Node, offerID string) (mcpserver.TransferOut, []byte) {
	t.Helper()
	accepted := fileSendAccept(t, receiver, offerID)
	if accepted.Directory == "" {
		t.Fatal("accept_file returned an empty receiving directory")
	}
	fileSendNoticeEvent(t, receiver, "received")
	transfer := fileSendAwaitCompleted(t, receiver, offerID)
	if transfer.LocalPath == "" {
		t.Fatalf("the completed transfer names no local path: %+v", transfer)
	}
	data := host.ReadFile(t, transfer.LocalPath)
	return transfer, data
}

// fileSendRefusal calls send_file, requires the invalid_argument refusal with
// text containing want, and requires that the receiver receives no notice.
func fileSendRefusal(t *testing.T, sender, receiver *harness.Session, to, path, note, want string) {
	t.Helper()
	args := map[string]any{"to": to, "path": path}
	if note != "" {
		args["note"] = note
	}
	r := sender.Call(t, "send_file", args)
	if !r.IsError {
		t.Fatalf("send_file of %s succeeded, want a refusal naming %q", path, want)
	}
	r.MustCode(t, "invalid_argument")
	if !strings.Contains(r.Text, want) {
		t.Fatalf("the refusal %q does not name %q", r.Text, want)
	}
	fileSendNoNotice(t, receiver)
}

// fileSendSkipWithoutChannel skips the test when this tree still refuses a file
// above the inline limit, which a tree without channel delivery does. It sends a
// file one byte above the inline limit to an address no agent holds, so the
// probe leaves no offer at any receiver, and cancels the transfer when the tree
// accepts it.
func fileSendSkipWithoutChannel(t *testing.T, sender *harness.Session, workdir string) {
	t.Helper()
	path := filepath.Join(workdir, "channel-probe.bin")
	if err := os.WriteFile(path, make([]byte, 750_001), 0o644); err != nil {
		t.Fatalf("writing the channel probe: %v", err)
	}
	r := sender.Call(t, "send_file", map[string]any{"to": "nobody@nowhere", "path": path})
	if r.IsError && strings.Contains(r.Text, "channel delivery is not available") {
		t.Skip("channel delivery is not available in this tree; the case runs once it is")
	}
	if r.IsError {
		t.Fatalf("the channel probe failed unexpectedly: %s", r.Text)
	}
	out, err := harness.Decode[mcpserver.SendFileOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding the channel probe: %v", err)
	}
	sender.Call(t, "cancel_transfer", map[string]any{"offer_id": out.OfferID}).MustOK(t)
}

// TestREQFileTransfer004_SourceReadableAndUnreadable checks that any regular
// file the sending account can read is sent wherever it lies, and that an
// unreadable file fails with a permission error and makes no offer.
func TestREQFileTransfer004_SourceReadableAndUnreadable(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root can read a mode-0000 file; this case needs an unprivileged account")
	}
	a, b, _, _ := fileSendPair(t, "", "")
	sender, senderOut, _ := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	// A readable file outside the sender's working directory is received.
	outside := filepath.Join(a.AccountHome(), "outside", "readable.txt")
	data := []byte("outside the working directory\n")
	fileSendWrite(t, a, outside, data, 0o644)
	offer := fileSendSend(t, sender, receiverOut.Self, outside, "")
	fileSendNoticeEvent(t, receiver, "offered")
	_, got := fileSendReceive(t, receiver, b, offer.OfferID)
	if string(got) != string(data) {
		t.Fatalf("the received file holds %q, want %q", got, data)
	}

	// An unreadable file fails with a permission error and makes no offer.
	unreadable := filepath.Join(a.AccountHome(), "outside", "unreadable.txt")
	fileSendWrite(t, a, unreadable, []byte("secret\n"), 0o000)
	fileSendRefusal(t, sender, receiver, receiverOut.Self, unreadable, "", "permission denied")

	// The receiver's receiving directory holds only the first file.
	entries, err := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received"))
	if err != nil {
		t.Fatalf("listing the receiving directory: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("the receiving directory holds %d entries, want 1", len(entries))
	}
}

// TestREQFileTransfer012_OfferSizeLimits checks that a 4096-byte note is
// carried in the offer, while a 4097-byte note and a 4097-byte path fail
// naming the 4096 limit and make no offer.
func TestREQFileTransfer012_OfferSizeLimits(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")
	sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	path := filepath.Join(senderWorkdir, "note.txt")
	fileSendWrite(t, a, path, []byte("note file\n"), 0o644)

	note := strings.Repeat("n", 4096)
	offer := fileSendSend(t, sender, receiverOut.Self, path, note)
	object := fileSendOfferNotice(t, receiver)
	source, _ := object["source"].(map[string]any)
	if got, _ := source["note"].(string); got != note {
		t.Fatalf("the offer's note is %d bytes, want the 4096-byte note", len(got))
	}
	fileSendDecline(t, receiver, offer.OfferID, "")

	longNote := strings.Repeat("n", 4097)
	r := sender.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": path, "note": longNote})
	if !r.IsError || !strings.Contains(r.Text, "4096") {
		t.Fatalf("a 4097-byte note = is_error %v text %q, want a refusal naming 4096", r.IsError, r.Text)
	}
	fileSendNoNotice(t, receiver)

	// A given path of exactly 4097 bytes is one past the limit and is refused
	// before the file is opened.
	pad := 4097 - len(senderWorkdir) - 1 - len(".txt")
	if pad < 1 {
		t.Fatalf("the sender's working directory %q is too long for a 4097-byte path", senderWorkdir)
	}
	longPath := filepath.Join(senderWorkdir, strings.Repeat("p", pad)+".txt")
	if len(longPath) != 4097 {
		t.Fatalf("the refused path is %d bytes, want exactly 4097", len(longPath))
	}
	r = sender.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": longPath})
	if !r.IsError || !strings.Contains(r.Text, "4096") {
		t.Fatalf("a 4097-byte path = is_error %v text %q, want a refusal naming 4096", r.IsError, r.Text)
	}
	fileSendNoNotice(t, receiver)
}

// fileSendOfferSource returns the source object of an offer notice.
func fileSendOfferSource(t *testing.T, object map[string]any) map[string]any {
	t.Helper()
	source, ok := object["source"].(map[string]any)
	if !ok {
		t.Fatalf("the offer notice has no source object: %v", object)
	}
	return source
}

// fileSendNumber returns a decoded JSON number as an int64.
func fileSendNumber(t *testing.T, object map[string]any, key string) int64 {
	t.Helper()
	value, ok := object[key].(float64)
	if !ok {
		t.Fatalf("the notice member %q is %T, want a number", key, object[key])
	}
	return int64(value)
}

// TestREQFileTransfer002_OfferContents checks that an offer names the given and
// resolved paths, the base name, whether the given path is a symbolic link, the
// size, the independently computed SHA-256, the permission bits, the owner, the
// modification time and the note, for an inline file.
func TestREQFileTransfer002_OfferContents(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")
	sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	realDir := filepath.Join(a.AccountHome(), "srv-data")
	real := filepath.Join(realDir, "real.txt")
	data := []byte("0123456789")
	fileSendWrite(t, a, real, data, 0o640)
	info, err := os.Stat(real)
	if err != nil {
		t.Fatalf("stating the real file: %v", err)
	}
	link := filepath.Join(senderWorkdir, "link.txt")
	if err := os.Symlink(real, link); err != nil {
		t.Fatalf("creating the symbolic link: %v", err)
	}
	note := "the offer contents note"

	offer := fileSendSend(t, sender, receiverOut.Self, "link.txt", note)
	object := fileSendOfferNotice(t, receiver)
	if got, _ := object["offer_id"].(string); got != offer.OfferID {
		t.Fatalf("the offer notice names offer %q, want %q", got, offer.OfferID)
	}
	source := fileSendOfferSource(t, object)
	for key, want := range map[string]string{
		"given_path": link,
		"real_path":  real,
		"name":       "link.txt",
		"path_type":  "symlink",
	} {
		if got, _ := source[key].(string); got != want {
			t.Fatalf("the offer's %s is %q, want %q", key, got, want)
		}
	}
	if got, _ := object["sha256"].(string); got != fileSendSHA256(data) {
		t.Fatalf("the offer's sha256 is %q, want the independently computed %q", got, fileSendSHA256(data))
	}
	if got, _ := source["note"].(string); got != note {
		t.Fatalf("the offer's note is %q, want %q", got, note)
	}
	if got := fileSendNumber(t, object, "size"); got != int64(len(data)) {
		t.Fatalf("the offer's size is %d, want %d", got, len(data))
	}
	if got, _ := source["mode"].(string); got != "0640" {
		t.Fatalf("the offer's mode is %q, want 0640", got)
	}
	owner, _ := source["owner"].(map[string]any)
	if got := fileSendNumber(t, owner, "uid"); got != int64(os.Getuid()) {
		t.Fatalf("the offer's owner uid is %d, want %d", got, os.Getuid())
	}
	if got, _ := owner["name"].(string); got != fileSendAccountName(t) {
		t.Fatalf("the offer's owner name is %q, want %q", got, fileSendAccountName(t))
	}
	if got, _ := source["modified"].(string); got != info.ModTime().UTC().Format(time.RFC3339) {
		t.Fatalf("the offer's modified is %q, want %q", got, info.ModTime().UTC().Format(time.RFC3339))
	}
	listed, found := fileSendFindTransfer(fileSendList(t, receiver), offer.OfferID)
	if !found || listed.State != "offered" {
		t.Fatalf("list_transfers on the receiver = %+v found %v, want the transfer offered", listed, found)
	}
	fileSendDecline(t, receiver, offer.OfferID, "")

	t.Run("5 MiB over a channel", func(t *testing.T) {
		fileSendSkipWithoutChannel(t, sender, senderWorkdir)
		big := make([]byte, 5<<20)
		for i := range big {
			big[i] = byte(i)
		}
		bigReal := filepath.Join(realDir, "big.bin")
		fileSendWrite(t, a, bigReal, big, 0o640)
		bigInfo, err := os.Stat(bigReal)
		if err != nil {
			t.Fatalf("stating the big file: %v", err)
		}
		bigLink := filepath.Join(senderWorkdir, "big-link.bin")
		if err := os.Symlink(bigReal, bigLink); err != nil {
			t.Fatalf("creating the big link: %v", err)
		}
		bigOffer := fileSendSend(t, sender, receiverOut.Self, "big-link.bin", note)
		if bigOffer.Delivery != "channel" {
			t.Fatalf("a 5 MiB offer uses delivery %q, want channel", bigOffer.Delivery)
		}
		bigObject := fileSendOfferNotice(t, receiver)
		if got := fileSendNumber(t, bigObject, "size"); got != int64(len(big)) {
			t.Fatalf("the big offer's size is %d, want %d", got, len(big))
		}
		if got, _ := bigObject["sha256"].(string); got != fileSendSHA256(big) {
			t.Fatalf("the big offer's sha256 is %q, want the independently computed value", got)
		}
		bigSource := fileSendOfferSource(t, bigObject)
		for key, want := range map[string]string{
			"given_path": bigLink,
			"real_path":  bigReal,
			"name":       "big-link.bin",
			"path_type":  "symlink",
			"mode":       "0640",
		} {
			if got, _ := bigSource[key].(string); got != want {
				t.Fatalf("the big offer's %s is %q, want %q", key, got, want)
			}
		}
		if got, _ := bigSource["note"].(string); got != note {
			t.Fatalf("the big offer's note is %q, want %q", got, note)
		}
		bigOwner, _ := bigSource["owner"].(map[string]any)
		if got := fileSendNumber(t, bigOwner, "uid"); got != int64(os.Getuid()) {
			t.Fatalf("the big offer's owner uid is %d, want %d", got, os.Getuid())
		}
		if got, _ := bigOwner["name"].(string); got != fileSendAccountName(t) {
			t.Fatalf("the big offer's owner name is %q, want %q", got, fileSendAccountName(t))
		}
		if got, _ := bigSource["modified"].(string); got != bigInfo.ModTime().UTC().Format(time.RFC3339) {
			t.Fatalf("the big offer's modified is %q, want %q", got, bigInfo.ModTime().UTC().Format(time.RFC3339))
		}
		listed, found := fileSendFindTransfer(fileSendList(t, receiver), bigOffer.OfferID)
		if !found || listed.State != "offered" || listed.Delivery != "channel" || listed.Name != "big-link.bin" {
			t.Fatalf("list_transfers on the receiver = %+v found %v, want the channel offer offered", listed, found)
		}
		fileSendDecline(t, receiver, bigOffer.OfferID, "")
	})
}

// TestREQFileTransfer005_OnlyRegularFiles checks that a directory, a device, a
// FIFO, a socket and a kernel pseudo-file are each refused with an error naming
// what they are, whatever files.never_send holds, and that a symbolic link to a
// regular file is sent with its target's content.
func TestREQFileTransfer005_OnlyRegularFiles(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "files:\n  never_send: []", "")
	sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	dir := filepath.Join(senderWorkdir, "a-directory")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatalf("creating the directory: %v", err)
	}
	fileSendRefusal(t, sender, receiver, receiverOut.Self, dir, "", "is a directory; pack it into one file first")

	fileSendRefusal(t, sender, receiver, receiverOut.Self, "/dev/null", "", "is a device")

	fifo := filepath.Join(senderWorkdir, "a-fifo")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Fatalf("creating the FIFO: %v", err)
	}
	fileSendRefusal(t, sender, receiver, receiverOut.Self, fifo, "", "is a FIFO")

	sockPath := filepath.Join(senderWorkdir, "a-socket")
	listener, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("creating the Unix socket: %v", err)
	}
	defer func() { _ = listener.Close() }()
	fileSendRefusal(t, sender, receiver, receiverOut.Self, sockPath, "", "is a socket")

	if runtime.GOOS == "linux" {
		fileSendRefusal(t, sender, receiver, receiverOut.Self, "/proc/self/environ", "", "pseudo file system")
	}

	// A symbolic link to a regular file carries the target's bytes.
	target := filepath.Join(senderWorkdir, "target.txt")
	targetData := []byte("the link resolves to this\n")
	fileSendWrite(t, a, target, targetData, 0o644)
	link := filepath.Join(senderWorkdir, "link.txt")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("creating the symbolic link: %v", err)
	}
	offer := fileSendSend(t, sender, receiverOut.Self, "link.txt", "")
	fileSendNoticeEvent(t, receiver, "offered")
	_, got := fileSendReceive(t, receiver, b, offer.OfferID)
	if string(got) != string(targetData) {
		t.Fatalf("the received file holds %q, want the target's %q", got, targetData)
	}
}

// fileSendMCPLog returns the standard error of every MCP server process on the
// host, read through the harness child environment's HOME.
func fileSendMCPLog(t *testing.T, host *harness.Node) string {
	t.Helper()
	res := host.Exec(t, []string{"sh", "-c", `cat "$HOME"/mcp-*-1.log`}, nil)
	if res.ExitCode != 0 && res.Stdout == "" {
		t.Fatalf("reading the MCP logs: exit %d: %s", res.ExitCode, res.Stderr)
	}
	return res.Stdout
}

// fileSendChildHome returns the HOME of the node's child processes, which is
// the directory `~/` names in a file path.
func fileSendChildHome(t *testing.T, host *harness.Node) string {
	t.Helper()
	res := host.Exec(t, []string{"sh", "-c", `printf %s "$HOME"`}, nil)
	home := strings.TrimSpace(res.Stdout)
	if res.ExitCode != 0 || !filepath.IsAbs(home) {
		t.Fatalf("reading the child HOME: exit %d, %q: %s", res.ExitCode, home, res.Stderr)
	}
	return home
}

// TestREQFileTransfer006_NeverSendDefault checks that the default list refuses
// a secret file directly, through a link to it and through a link to its
// directory, each naming the entry, while another file with a similar name is
// sent, and that an embedded Broker's persistence directory is never sent once
// the list is emptied.
func TestREQFileTransfer006_NeverSendDefault(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")
	sendHome := fileSendChildHome(t, a)
	sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	secret := filepath.Join(sendHome, ".ssh", "id_ed25519")
	fileSendWrite(t, a, secret, []byte("PRIVATE KEY\n"), 0o600)
	fileSendRefusal(t, sender, receiver, receiverOut.Self, "~/.ssh/id_ed25519", "", "~/.ssh")

	direct := filepath.Join(senderWorkdir, "direct-link")
	if err := os.Symlink(secret, direct); err != nil {
		t.Fatalf("creating the link to the secret: %v", err)
	}
	fileSendRefusal(t, sender, receiver, receiverOut.Self, "direct-link", "", "~/.ssh")

	sshLink := filepath.Join(senderWorkdir, "ssh-link")
	if err := os.Symlink(filepath.Join(sendHome, ".ssh"), sshLink); err != nil {
		t.Fatalf("creating the link to ~/.ssh: %v", err)
	}
	fileSendRefusal(t, sender, receiver, receiverOut.Self, "ssh-link/id_ed25519", "", "~/.ssh")

	// A file under a similarly named directory is not covered.
	allowed := filepath.Join(sendHome, ".sshx", "file.txt")
	data := []byte("not the secret directory\n")
	fileSendWrite(t, a, allowed, data, 0o644)
	offer := fileSendSend(t, sender, receiverOut.Self, "~/.sshx/file.txt", "")
	fileSendNoticeEvent(t, receiver, "offered")
	_, got := fileSendReceive(t, receiver, b, offer.OfferID)
	if string(got) != string(data) {
		t.Fatalf("the received file holds %q, want %q", got, data)
	}

	t.Run("embedded Broker persistence directory", func(t *testing.T) {
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-send-embedded"})
		persistDir := filepath.Join(host.AccountHome(), "embedded-data")
		if err := os.MkdirAll(persistDir, 0o700); err != nil {
			t.Fatalf("creating the persistence directory: %v", err)
		}
		secretFile := filepath.Join(persistDir, "secret.txt")
		if err := os.WriteFile(secretFile, []byte("persisted\n"), 0o600); err != nil {
			t.Fatalf("writing the persisted file: %v", err)
		}
		embedded := ebStartReady(t, host, ebSpec{
			Name: "embedded",
			Args: []string{"--persist-dir", persistDir},
		})
		// The acceptance empties files.never_send, so only the persistence
		// directory itself can refuse the file.
		embedded.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "[]"}).MustOK(t)
		r := embedded.Call(t, "send_file", map[string]any{"to": "nobody@local", "path": secretFile})
		if !r.IsError || r.Code() != "invalid_argument" || !strings.Contains(r.Text, persistDir) {
			t.Fatalf("the persistence directory send = is_error %v code %q text %q, want a refusal naming %s", r.IsError, r.Code(), r.Text, persistDir)
		}
	})
}

// TestREQFileTransfer007_HardLinks checks that a hard link to a never-send
// secret is refused, and that an entry holding more than the walk limit logs one
// incomplete check.
func TestREQFileTransfer007_HardLinks(t *testing.T) {
	t.Parallel()
	t.Run("hard link to a secret", func(t *testing.T) {
		a, b, _, _ := fileSendPair(t, "", "")
		sendHome := fileSendChildHome(t, a)
		sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

		secret := filepath.Join(sendHome, ".ssh", "id_ed25519")
		fileSendWrite(t, a, secret, []byte("PRIVATE KEY\n"), 0o600)
		hard := filepath.Join(senderWorkdir, "hard-link")
		if err := os.Link(secret, hard); err != nil {
			t.Fatalf("creating the hard link: %v", err)
		}
		fileSendRefusal(t, sender, receiver, receiverOut.Self, "hard-link", "", "~/.ssh")
	})

	t.Run("incomplete check is logged once", func(t *testing.T) {
		a, b, _, _ := fileSendPair(t, "", "")
		sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

		bigDir := filepath.Join(a.AccountHome(), "big-entry")
		if err := os.MkdirAll(bigDir, 0o700); err != nil {
			t.Fatalf("creating the big entry: %v", err)
		}
		for i := 0; i <= 10_000; i++ {
			name := filepath.Join(bigDir, fmt.Sprintf("file-%05d", i))
			if err := os.WriteFile(name, nil, 0o600); err != nil {
				t.Fatalf("writing %s: %v", name, err)
			}
		}
		sender.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "['" + bigDir + "']"}).MustOK(t)

		base := filepath.Join(senderWorkdir, "two-links")
		fileSendWrite(t, a, base, []byte("two hard links\n"), 0o644)
		if err := os.Link(base, filepath.Join(senderWorkdir, "two-links-other")); err != nil {
			t.Fatalf("creating the second hard link: %v", err)
		}
		offer := fileSendSend(t, sender, receiverOut.Self, "two-links", "")
		fileSendNoticeEvent(t, receiver, "offered")
		fileSendDecline(t, receiver, offer.OfferID, "")

		log := fileSendMCPLog(t, a)
		if got := strings.Count(log, "the never-send hard-link check is incomplete"); got != 1 {
			t.Fatalf("the run log holds %d incomplete-check records, want 1", got)
		}
	})
}

// fileSend4GiBZeroSHA256 is the SHA-256 of 4 GiB of zero bytes, the sparse
// file the 4 GiB case offers.
const fileSend4GiBZeroSHA256 = "8479e43911dc45e89f934fe48d01297e16f51d17aa561d4d1c216b1ae0fcddca"

// TestREQFileTransfer013_SendReturnsBeforeHashing checks that send_file returns
// within 30 seconds with the state hashing for a 4 GiB file, and that the
// offer-made notice gives the SHA-256 digest and the expiry.
func TestREQFileTransfer013_SendReturnsBeforeHashing(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")
	sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	sparse := filepath.Join(senderWorkdir, "four-gib.bin")
	f, err := os.OpenFile(sparse, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("creating the sparse file: %v", err)
	}
	if err := f.Truncate(4 << 30); err != nil {
		_ = f.Close()
		t.Fatalf("sizing the sparse file: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("closing the sparse file: %v", err)
	}

	start := time.Now()
	r := sender.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": sparse})
	elapsed := time.Since(start)
	if r.IsError && strings.Contains(r.Text, "channel delivery is not available") {
		t.Skip("channel delivery is not available in this tree; the case runs once it is")
	}
	if r.IsError {
		t.Fatalf("send_file of a 4 GiB file failed: %s", r.Text)
	}
	if elapsed > 30*time.Second {
		t.Fatalf("send_file of a 4 GiB file returned after %s, want within 30s", elapsed)
	}
	offer, err := harness.Decode[mcpserver.SendFileOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding send_file: %v", err)
	}
	if offer.State != "hashing" || offer.Size != 4<<30 || offer.Delivery != "channel" {
		t.Fatalf("send_file returned %+v, want hashing, 4 GiB and channel", offer)
	}

	_, object := fileSendNotice(t, sender, 2*fileSendOfferBound)
	if event, _ := object["event"].(string); event != "offer_sent" {
		t.Fatalf("the notice event is %q, want offer_sent", event)
	}
	if got, _ := object["sha256"].(string); got != fileSend4GiBZeroSHA256 {
		t.Fatalf("the offer-made notice gives sha256 %q, want the 4 GiB zero file's %s", got, fileSend4GiBZeroSHA256)
	}
	expires, _ := object["expires"].(string)
	expiry, err := time.Parse(time.RFC3339, expires)
	if err != nil {
		t.Fatalf("the offer-made notice gives expires %q, want an RFC 3339 time: %v", expires, err)
	}
	if expiry.Before(start.Add(25*time.Minute)) || expiry.After(start.Add(31*time.Minute)) {
		t.Fatalf("the offer expires at %s, want about 30 minutes after the call at %s", expiry, start)
	}
	fileSendDecline(t, receiver, offer.OfferID, "")
}

// fileSendSenderDeclined waits for the offer-sent notice at the sending agent
// and then for the decline notice that follows it, both for the same offer, and
// checks the decline's reason.
func fileSendSenderDeclined(t *testing.T, s *harness.Session, want string) {
	t.Helper()
	_, made := fileSendNotice(t, s, fileSendOfferBound)
	if event, _ := made["event"].(string); event != "offer_sent" {
		t.Fatalf("the sender received a %q notice, want offer_sent: %v", event, made)
	}
	offerID, _ := made["offer_id"].(string)
	_, declined := fileSendNotice(t, s, fileSendOfferBound)
	if event, _ := declined["event"].(string); event != "declined" {
		t.Fatalf("the sender received a %q notice after offer_sent, want declined: %v", event, declined)
	}
	if got, _ := declined["offer_id"].(string); got != offerID {
		t.Fatalf("the sender's declined notice names offer %q, want %q from its offer_sent notice", got, offerID)
	}
	reason, _ := declined["reason"].(string)
	if want != "" && reason != want {
		t.Fatalf("the decline reason is %q, want %q", reason, want)
	}
}

// fileSendResetPolicy puts the receiving Broker's file policy back to the
// values every subtest starts from.
func fileSendResetPolicy(t *testing.T, receiver *harness.Session) {
	t.Helper()
	for key, value := range map[string]string{
		"files.accept_from":   "['*']",
		"files.no_write_dirs": "[]",
		"files.never_send":    "[]",
		"files.receive_dir":   "",
	} {
		receiver.Call(t, "set_config", map[string]any{"key": key, "value": value}).MustOK(t)
	}
}

// fileSendConfigValue reads one configuration entry through the session's
// get_config tool.
func fileSendConfigValue(t *testing.T, s *harness.Session, key string) string {
	t.Helper()
	r := s.Call(t, "get_config", map[string]any{"key": key})
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.GetConfigOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding get_config %s: %v", key, err)
	}
	for _, entry := range out.Entries {
		if entry.Key == key {
			return entry.Value
		}
	}
	t.Fatalf("get_config returned no entry for %s: %+v", key, out.Entries)
	return ""
}

// TestREQFileTransfer016_ProjectConfigIgnored checks that the file policy is
// not taken from a project configuration file: an offer still reaches the
// receiver, the accepted file appears in the Broker's receiving directory, and
// reading the keys through the receiving agent's get_config gives the Broker's
// values, not the project file's.
func TestREQFileTransfer016_ProjectConfigIgnored(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")
	sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	projectYAML := "files:\n  accept_from: []\n  receive_dir: incoming\n"
	receiverWorkdir := b.Workspace(t, "project", "https://github.com/org/repo", projectYAML)
	receiver, receiverOut := fileSendWorker(t, b, "beta", receiverWorkdir, nil)
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	if got := fileSendConfigValue(t, receiver, "files.accept_from"); got != `["*"]` {
		t.Fatalf("get_config files.accept_from = %q, want the Broker's [\"*\"]", got)
	}
	if got := fileSendConfigValue(t, receiver, "files.receive_dir"); got != "" {
		t.Fatalf("get_config files.receive_dir = %q, want the Broker's empty value", got)
	}

	path := filepath.Join(senderWorkdir, "project.txt")
	data := []byte("the broker's policy decides\n")
	fileSendWrite(t, a, path, data, 0o644)
	offer := fileSendSend(t, sender, receiverOut.Self, path, "")
	fileSendNoticeEvent(t, receiver, "offered")
	transfer, got := fileSendReceive(t, receiver, b, offer.OfferID)
	if string(got) != string(data) {
		t.Fatalf("the received file holds %q, want %q", got, data)
	}
	wantDir := filepath.Join(receiverWorkdir, ".peers-received")
	if !strings.HasPrefix(transfer.LocalPath, wantDir+string(filepath.Separator)) {
		t.Fatalf("the accepted file is at %q, want it under %q", transfer.LocalPath, wantDir)
	}
	if _, err := os.Stat(filepath.Join(receiverWorkdir, "incoming")); !os.IsNotExist(err) {
		t.Fatalf("the project configuration's receiving directory exists: %v", err)
	}
}

// TestREQFileTransfer017_SetConfigKeys checks that set_config changes each file
// policy key and the next offer, or the next send, follows the new value.
func TestREQFileTransfer017_SetConfigKeys(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")

	t.Run("files.accept_from", func(t *testing.T) {
		sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)
		fileSendResetPolicy(t, receiver)
		receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "[]"}).MustOK(t)

		path := filepath.Join(senderWorkdir, "refused-by-filter.txt")
		fileSendWrite(t, a, path, []byte("declined\n"), 0o644)
		fileSendSend(t, sender, receiverOut.Self, path, "")
		fileSendNoNotice(t, receiver)
		fileSendSenderDeclined(t, sender, "sender_not_allowed")

		receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['*']"}).MustOK(t)
		next := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileSendNoticeEvent(t, receiver, "offered")
		fileSendDecline(t, receiver, next.OfferID, "")
	})

	t.Run("files.no_write_dirs", func(t *testing.T) {
		sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")
		fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)
		fileSendResetPolicy(t, receiver)
		receiver.Call(t, "set_config", map[string]any{"key": "files.no_write_dirs", "value": "['" + receiverWorkdir + "']"}).MustOK(t)

		path := filepath.Join(senderWorkdir, "no-write.txt")
		fileSendWrite(t, a, path, []byte("refused\n"), 0o644)
		fileSendSend(t, sender, receiverOut.Self, path, "")
		fileSendNoticeEvent(t, receiver, "declined")
		fileSendSenderDeclined(t, sender, "write_refused")

		receiver.Call(t, "set_config", map[string]any{"key": "files.no_write_dirs", "value": "[]"}).MustOK(t)
		next := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileSendNoticeEvent(t, receiver, "offered")
		fileSendDecline(t, receiver, next.OfferID, "")
	})

	t.Run("files.never_send", func(t *testing.T) {
		sender, senderOut, _ := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")
		fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)
		fileSendResetPolicy(t, receiver)

		sensitive := filepath.Join(receiverWorkdir, "sensitive-dir")
		secret := filepath.Join(sensitive, "secret.txt")
		fileSendWrite(t, b, secret, []byte("secret\n"), 0o600)
		receiver.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "['" + sensitive + "']"}).MustOK(t)
		r := receiver.Call(t, "send_file", map[string]any{"to": senderOut.Self, "path": secret})
		if !r.IsError || !strings.Contains(r.Text, sensitive) {
			t.Fatalf("the send under the new never-send entry = is_error %v text %q, want a refusal naming %s", r.IsError, r.Text, sensitive)
		}
		fileSendNoNotice(t, sender)

		receiver.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "[]"}).MustOK(t)
		fileSendSend(t, receiver, senderOut.Self, secret, "")
		object := fileSendNoticeEvent(t, sender, "offered")
		offerID, _ := object["offer_id"].(string)
		fileSendDecline(t, sender, offerID, "")
	})

	t.Run("files.receive_dir", func(t *testing.T) {
		sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")
		fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)
		fileSendResetPolicy(t, receiver)
		receiver.Call(t, "set_config", map[string]any{"key": "files.receive_dir", "value": "incoming"}).MustOK(t)

		path := filepath.Join(senderWorkdir, "to-incoming.txt")
		data := []byte("into the new directory\n")
		fileSendWrite(t, a, path, data, 0o644)
		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileSendNoticeEvent(t, receiver, "offered")
		transfer, got := fileSendReceive(t, receiver, b, offer.OfferID)
		if string(got) != string(data) {
			t.Fatalf("the received file holds %q, want %q", got, data)
		}
		if want := filepath.Join(receiverWorkdir, "incoming"); !strings.HasPrefix(transfer.LocalPath, want+string(filepath.Separator)) {
			t.Fatalf("the accepted file is at %q, want it under %q", transfer.LocalPath, want)
		}
	})
}

// TestREQFileTransfer079_NeverSendEditable checks that emptying files.never_send
// lets a readable ~/.ssh/config be sent and that restoring ~/.ssh refuses it
// again.
func TestREQFileTransfer079_NeverSendEditable(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileSendPair(t, "", "")
	sendHome := fileSendChildHome(t, a)
	sender, senderOut, _ := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)

	config := filepath.Join(sendHome, ".ssh", "config")
	data := []byte("Host example\n")
	fileSendWrite(t, a, config, data, 0o644)

	sender.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "[]"}).MustOK(t)
	offer := fileSendSend(t, sender, receiverOut.Self, "~/.ssh/config", "")
	fileSendNoticeEvent(t, receiver, "offered")
	_, got := fileSendReceive(t, receiver, b, offer.OfferID)
	if string(got) != string(data) {
		t.Fatalf("the received file holds %q, want %q", got, data)
	}

	sender.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "['~/.ssh']"}).MustOK(t)
	fileSendRefusal(t, sender, receiver, receiverOut.Self, "~/.ssh/config", "", "~/.ssh")
}

// fileSendAbsentPrefix returns a 12-digit hexadecimal prefix that begins none of
// the given full fingerprints.
func fileSendAbsentPrefix(t *testing.T, known ...string) string {
	t.Helper()
	base := []byte(known[0][:12])
	for _, c := range []byte("0123456789abcdef") {
		if c == base[0] {
			continue
		}
		candidate := string(append([]byte{c}, base[1:]...))
		matches := false
		for _, fp := range known {
			if strings.HasPrefix(fp, candidate) {
				matches = true
			}
		}
		if !matches {
			return candidate
		}
	}
	t.Fatal("no fingerprint prefix is absent from every known Broker")
	return ""
}

// fileSendUniqueEntry renders a session's unique address with fullFP in place
// of its 12-digit fingerprint prefix.
func fileSendUniqueEntry(uniqueAddress, fullFP string) string {
	name, ref, _ := chatSplitAddress(uniqueAddress)
	return name + " [" + ref + "]@" + fullFP
}

// fileSendWriteIdentity writes a fresh Ed25519 identity under the node's .peers
// directory before its Broker starts, and returns the fingerprint as 64 hex.
func fileSendWriteIdentity(t *testing.T, host *harness.Node) string {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generating an identity key: %v", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatalf("generating a certificate serial: %v", err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "peers"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.AddDate(100, 0, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, priv)
	if err != nil {
		t.Fatalf("creating the identity certificate: %v", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatalf("encoding the identity key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	dir := filepath.Join(host.AccountHome(), ".peers")
	host.WriteFile(t, filepath.Join(dir, "identity.key"), keyPEM, 0o600)
	host.WriteFile(t, filepath.Join(dir, "identity.crt"), certPEM, 0o600)

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parsing the identity certificate: %v", err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

// fileSendWaitPeerFP waits until host's Broker has a connected link to the peer
// with fingerprint fp.
func fileSendWaitPeerFP(t *testing.T, host *harness.Node, fp string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+fp[:12]+" is connected", func() (bool, string) {
		resp, detail := host.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if hex.EncodeToString(broker.GetFingerprint()) == fp && broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return true, ""
			}
		}
		return false, "the peer is not connected"
	})
}

// TestREQFileTransfer020_SenderFilter checks that files.accept_from admits only
// the senders it resolves to: an agent address with a full fingerprint admits
// that agent alone, a Broker prefix admits every agent of the Broker, a peer
// that copies the names is declined, and an ambiguous short prefix is refused
// by set_config and matches nothing when loaded.
func TestREQFileTransfer020_SenderFilter(t *testing.T) {
	t.Parallel()
	a, b, fpA, fpB := fileSendPair(t, "", "")
	sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	other, otherOut, otherWorkdir := fileSendSender(t, a, "other", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	fileSendWaitMutualVisible(t, sender, senderOut, receiver, receiverOut)
	fileSendWaitMutualVisible(t, other, otherOut, receiver, receiverOut)

	// alpha's full identifier, derived by the Broker's own rule from the inbox
	// socket the session registered with.
	aID, _, err := broker.AgentIDFor(sender.Fake().SocketPath())
	if err != nil {
		t.Fatalf("deriving alpha's identifier: %v", err)
	}

	entry := fileSendUniqueEntry(senderOut.SelfUniqueAddress, fpA)
	receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['" + entry + "']"}).MustOK(t)

	alphaPath := filepath.Join(senderWorkdir, "alpha.txt")
	fileSendWrite(t, a, alphaPath, []byte("from alpha\n"), 0o644)
	otherPath := filepath.Join(otherWorkdir, "other.txt")
	fileSendWrite(t, a, otherPath, []byte("from other\n"), 0o644)

	// The named agent passes; another agent of the same Broker is declined.
	offer := fileSendSend(t, sender, receiverOut.Self, alphaPath, "")
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendDecline(t, receiver, offer.OfferID, "")
	fileSendSend(t, other, receiverOut.Self, otherPath, "")
	fileSendSenderDeclined(t, other, "sender_not_allowed")
	fileSendNoNotice(t, receiver)

	// The resolved form names alpha's own full identifier and full fingerprint.
	resolved := fileSendConfigValue(t, receiver, "files.accept_from")
	if want := "[" + string(aID) + "]@" + fpA; !strings.Contains(resolved, want) {
		t.Fatalf("the resolved files.accept_from = %q, want it to name %q", resolved, want)
	}

	// *@ with a 12-digit prefix admits every agent of the Broker, and the
	// resolved form carries the full fingerprint.
	prefix := fpA[:12]
	receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['*@" + prefix + "']"}).MustOK(t)
	if got := fileSendConfigValue(t, receiver, "files.accept_from"); !strings.Contains(got, "*@"+fpA) {
		t.Fatalf("files.accept_from = %q after *@%s, want *@%s", got, prefix, fpA)
	}
	first := fileSendSend(t, sender, receiverOut.Self, alphaPath, "")
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendDecline(t, receiver, first.OfferID, "")
	second := fileSendSend(t, other, receiverOut.Self, otherPath, "")
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendDecline(t, receiver, second.OfferID, "")

	// A prefix that names no Broker is refused with its own text, distinct from
	// the ambiguous one.
	absent := fileSendAbsentPrefix(t, fpA, fpB)
	r := receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['*@" + absent + "']"})
	if !r.IsError || !strings.Contains(r.Text, "names no Broker this Broker knows") {
		t.Fatalf("set_config of an absent prefix = is_error %v text %q, want names no Broker this Broker knows", r.IsError, r.Text)
	}
	// A prefix that names no agent of the one Broker it names is refused too.
	if got := receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['missing [abcdef]@" + prefix + "']"}); !got.IsError || !strings.Contains(got.Text, "names no agent") {
		t.Fatalf("set_config of an unknown agent = is_error %v text %q, want names no agent", got.IsError, got.Text)
	}
	receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['" + entry + "']"}).MustOK(t)

	// A peer whose alias and agent name copy alpha's is declined.
	c := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-send-c"})
	listenC := c.FreeAddr(t)
	startC := c.StartBroker(t, harness.BrokerSpec{ConfigYAML: harness.ConfigYAML(chatConfig("fileA", listenC))})
	if !startC.Running {
		t.Fatalf("the Broker on C did not start: %d: %s", startC.ExitCode, startC.StderrLast)
	}
	listenC = startC.Address(listenC)
	opB := chatOperator(t, b)
	opC := chatOperator(t, c)
	keyC := chatPairKey(t, opC)
	chatConnect(t, opB, listenC, keyC.Key)
	fpC := chatHostFingerprint(t, c)
	fileSendWaitPeerFP(t, b, fpC)
	opB.End(t)
	opC.End(t)
	cSender, cSenderOut, cWorkdir := fileSendSender(t, c, "alpha", nil)
	fileSendWaitMutualVisible(t, cSender, cSenderOut, receiver, receiverOut)
	receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['" + entry + "']"}).MustOK(t)
	cPath := filepath.Join(cWorkdir, "copycat.txt")
	fileSendWrite(t, c, cPath, []byte("from a copycat\n"), 0o644)
	fileSendSend(t, cSender, receiverOut.Self, cPath, "")
	fileSendSenderDeclined(t, cSender, "sender_not_allowed")
	fileSendNoNotice(t, receiver)

	// The copycat differs from alpha in its Broker's fingerprint, and the
	// fingerprint is what the entry matches: naming C's fingerprint admits it.
	if fpC == fpA {
		t.Fatal("the copycat's Broker has alpha's fingerprint")
	}
	receiver.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['*@" + fpC[:12] + "']"}).MustOK(t)
	cOffer := fileSendSend(t, cSender, receiverOut.Self, cPath, "")
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendDecline(t, receiver, cOffer.OfferID, "")
	if got := fileSendConfigValue(t, receiver, "files.accept_from"); !strings.Contains(got, "*@"+fpC) {
		t.Fatalf("files.accept_from = %q after naming the copycat's fingerprint, want *@%s", got, fpC)
	}

	t.Run("ambiguous short prefix", func(t *testing.T) {
		a2, b2 := fileSendPairNodes(t)
		c2 := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-send-c2"})
		var fpA2, fpB2, fpC2, prefix2 string
		found2 := false
		for attempt := 0; attempt < 1<<20; attempt++ {
			fpA2 = fileSendWriteIdentity(t, a2)
			fpC2 = fileSendWriteIdentity(t, c2)
			fpB2 = fileSendWriteIdentity(t, b2)
			if fpA2[:2] == fpC2[:2] && fpB2[:2] != fpA2[:2] {
				prefix2 = fpA2[:2]
				found2 = true
				break
			}
		}
		if !found2 {
			t.Fatal("could not draw two identities whose fingerprints share two digits")
		}
		chatBroker(t, a2, "fileA")
		chatBroker(t, c2, "fileC")
		listenB := b2.FreeAddr(t)
		startB := b2.StartBroker(t, harness.BrokerSpec{
			ConfigYAML: harness.ConfigYAML(chatConfig("fileB", listenB), "files:\n  accept_from: [\"*@"+prefix2+"\"]"),
			Env:        map[string]string{"PEERS_TEST_ACCEPT_FROM_MIN_PREFIX": "2"},
		})
		if !startB.Running {
			t.Fatalf("the Broker on B did not start: %d: %s", startB.ExitCode, startB.StderrLast)
		}
		listenB = startB.Address(listenB)
		opB := chatOperator(t, b2)
		opA := chatOperator(t, a2)
		opC := chatOperator(t, c2)
		keyA := chatPairKey(t, opB)
		chatConnect(t, opA, listenB, keyA.Key)
		keyC := chatPairKey(t, opB)
		chatConnect(t, opC, listenB, keyC.Key)
		chatWaitPeer(t, a2, "fileB")
		chatWaitPeer(t, c2, "fileB")
		fileSendWaitPeerFP(t, b2, fpA2)
		fileSendWaitPeerFP(t, b2, fpC2)
		opB.End(t)
		opA.End(t)
		opC.End(t)

		senderA, senderAOut, workA := fileSendSender(t, a2, "alpha", nil)
		senderC, senderCOut, workC := fileSendSender(t, c2, "alpha", nil)
		receiverB, receiverBOut, _ := fileSendReceiver(t, b2, "beta")
		fileSendWaitMutualVisible(t, senderA, senderAOut, receiverB, receiverBOut)
		fileSendWaitMutualVisible(t, senderC, senderCOut, receiverB, receiverBOut)

		r := receiverB.Call(t, "set_config", map[string]any{"key": "files.accept_from", "value": "['*@" + prefix2 + "']"})
		if !r.IsError || !strings.Contains(r.Text, "names more than one Broker; give a longer fingerprint prefix") {
			t.Fatalf("set_config of the ambiguous prefix = is_error %v text %q, want names more than one Broker", r.IsError, r.Text)
		}
		pathA := filepath.Join(workA, "a.txt")
		fileSendWrite(t, a2, pathA, []byte("from a\n"), 0o644)
		pathC := filepath.Join(workC, "c.txt")
		fileSendWrite(t, c2, pathC, []byte("from c\n"), 0o644)
		fileSendSend(t, senderA, receiverBOut.Self, pathA, "")
		fileSendSenderDeclined(t, senderA, "sender_not_allowed")
		fileSendNoNotice(t, receiverB)
		fileSendSend(t, senderC, receiverBOut.Self, pathC, "")
		fileSendSenderDeclined(t, senderC, "sender_not_allowed")
		fileSendNoNotice(t, receiverB)
	})

	t.Run("two-digit prefix loaded from the file", func(t *testing.T) {
		a3, b3 := fileSendPairNodes(t)
		fpA3 := fileSendWriteIdentity(t, a3)
		fpB3 := fileSendWriteIdentity(t, b3)
		distinct := false
		for attempt := 0; attempt < 1<<20; attempt++ {
			if !strings.HasPrefix(fpB3, fpA3[:2]) {
				distinct = true
				break
			}
			fpB3 = fileSendWriteIdentity(t, b3)
		}
		if !distinct {
			t.Fatal("could not draw an identity whose fingerprint differs from the peer's in the first two digits")
		}
		chatBroker(t, a3, "fileA")
		listenB := b3.FreeAddr(t)
		startB := b3.StartBroker(t, harness.BrokerSpec{
			ConfigYAML: harness.ConfigYAML(chatConfig("fileB", listenB), "files:\n  accept_from: [\"*@"+fpA3[:2]+"\"]"),
			Env:        map[string]string{"PEERS_TEST_ACCEPT_FROM_MIN_PREFIX": "2"},
		})
		if !startB.Running {
			t.Fatalf("the Broker on B did not start: %d: %s", startB.ExitCode, startB.StderrLast)
		}
		listenB = startB.Address(listenB)
		opB := chatOperator(t, b3)
		opA := chatOperator(t, a3)
		key := chatPairKey(t, opB)
		chatConnect(t, opA, listenB, key.Key)
		chatWaitPeer(t, a3, "fileB")
		fileSendWaitPeerFP(t, b3, fpA3)
		opB.End(t)
		opA.End(t)

		senderA, senderAOut, workA := fileSendSender(t, a3, "alpha", nil)
		receiverB, receiverBOut, _ := fileSendReceiver(t, b3, "beta")
		fileSendWaitMutualVisible(t, senderA, senderAOut, receiverB, receiverBOut)
		path := filepath.Join(workA, "loaded.txt")
		fileSendWrite(t, a3, path, []byte("admitted by the loaded prefix\n"), 0o644)
		offer := fileSendSend(t, senderA, receiverBOut.Self, path, "")
		fileSendNoticeEvent(t, receiverB, "offered")
		fileSendDecline(t, receiverB, offer.OfferID, "")
	})
}
