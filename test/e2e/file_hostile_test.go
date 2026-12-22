//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

// fileHostileNoticeBound bounds waiting for one file-transfer event or notice.
const fileHostileNoticeBound = 30 * time.Second

// The exact warning texts of REQ-file-transfer-059.
const (
	fileHostileReceiverWarning = "Warning: possible security risk: the data did not match the receive token or the offer; the partial file was deleted and the event was recorded in the Broker's audit log."
	fileHostileSenderWarning   = "Warning: the receiver reports that the data did not match (unverified); this host recorded nothing; the receiver's Broker may have recorded it."
)

// fileHostileStartNode starts a host-local node running a Broker with the given
// alias, extra configuration fragments and environment, and returns the node,
// the Broker's listen address and its fingerprint.
func fileHostileStartNode(t *testing.T, name, alias, extra string, env map[string]string) (*harness.Node, string, string) {
	t.Helper()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: name})
	listen := host.FreeAddr(t)
	config := harness.ConfigYAML(chatConfig(alias, listen), extra)
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, Env: env})
	if !start.Running {
		t.Fatalf("the Broker on %s did not start: exit code %d: %s", name, start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	listen = start.Address(listen)
	return host, listen, chatHostFingerprint(t, host)
}

// fileHostilePairPeer starts a fake peer and pairs it with the Broker at
// listen, waiting until the Broker lists the peer as connected and the fake
// peer holds a topic salt.
func fileHostilePairPeer(t *testing.T, host *harness.Node, listen string) (*fakePeer, string) {
	t.Helper()
	op := chatOperator(t, host)
	key := chatPairKey(t, op)
	defer op.End(t)
	f := startFakePeer(t)
	f.Pair(t, listen, key.Key)
	f.WaitLinked(t, harness.EventTimeout)
	f.TopicDigests(t)
	fileSendWaitPeerFP(t, host, f.fingerprint)
	return f, f.fingerprint
}

// fileHostilePublish publishes a member of f in topic and waits until observer
// lists it with f's fingerprint, returning the member's unique address.
func fileHostilePublish(t *testing.T, observer *harness.Session, f *fakePeer, topic, name, ref string) string {
	t.Helper()
	digests := f.SendTopicDigests(t, topic)
	if len(digests.Sent) != 1 {
		t.Fatalf("the fake peer sent %d digests for %s, want 1", len(digests.Sent), topic)
	}
	f.SendRoster(t, digests.Sent[0], fakePeerWireMember{Name: name, Ref: ref, Status: "idle"})
	var addr string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the fake peer member "+name+" becomes visible", func(deadline time.Time) (bool, string) {
		out, state := secListAgentsPoll(t, deadline, observer)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			gotName, _, _ := chatSplitAddress(agent.Address)
			if gotName != name {
				continue
			}
			_, _, fp := chatSplitAddress(agent.UniqueAddress)
			if fp == "" || !strings.HasPrefix(f.fingerprint, fp) {
				continue
			}
			addr = agent.UniqueAddress
			return true, ""
		}
		return false, name + " is not visible with the fake peer's fingerprint"
	})
	return addr
}

// fileHostileTarget returns the name and ref of a session's own unique address.
func fileHostileTarget(t *testing.T, out mcspbListAgentsOut) (string, string) {
	t.Helper()
	address := out.SelfUniqueAddress
	if address == "" {
		address = out.Self
	}
	name, ref, _ := chatSplitAddress(address)
	if name == "" {
		t.Fatalf("the session's address %q names no agent", address)
	}
	return name, ref
}

// mcspbListAgentsOut aliases the mcpserver listing so the helper reads naturally.
type mcspbListAgentsOut = mcpserver.ListAgentsOut

// fileHostileSendFile sends one structured file message from f to a local agent.
func fileHostileSendFile(t *testing.T, f *fakePeer, sender, senderRef, target, targetRef string, spec map[string]any) *fakePeerWire {
	t.Helper()
	return f.FileSend(t, map[string]any{
		"sender":     sender,
		"sender_ref": senderRef,
		"target":     target,
		"target_ref": targetRef,
		"file":       spec,
	})
}

// fileHostileOffer returns a valid inline offer spec with the given id, name,
// size and digest.
func fileHostileOffer(offerID, name string, size int, sha string) map[string]any {
	return map[string]any{
		"kind":          "offer",
		"offer_id":      offerID,
		"path":          "/home/alice/" + name,
		"real_path":     "/srv/data/" + name,
		"name":          name,
		"path_type":     "file",
		"size":          size,
		"sha256":        sha,
		"mode":          0o644,
		"owner":         map[string]any{"uid": 1000, "name": "alice"},
		"modified":      "2026-12-14T01:02:03Z",
		"delivery":      "inline",
		"expires_in_ms": 1800000,
		"media_type":    "text/plain",
	}
}

// fileHostileChannelOffer returns a valid channel offer spec.
func fileHostileChannelOffer(offerID, name string, size int, sha string) map[string]any {
	spec := fileHostileOffer(offerID, name, size, sha)
	spec["delivery"] = "channel"
	spec["key"] = bytes.Repeat([]byte{0x42}, 32)
	return spec
}

// fileHostileWaitNotice reads frames of s until the file-transfer notice with
// the given event and offer id arrives, and returns its JSON object.
func fileHostileWaitNotice(t *testing.T, s *harness.Session, event, offerID string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(fileSendOfferBound)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("the session received no %q notice for offer %q within %s", event, offerID, fileSendOfferBound)
		}
		frame, ok := s.Fake().WaitFrame(remaining)
		if !ok {
			t.Fatalf("the session received no %q notice for offer %q within %s", event, offerID, fileSendOfferBound)
		}
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileSendParseNotice(t, frame.Content)
		gotEvent, _ := object["event"].(string)
		gotID, _ := object["offer_id"].(string)
		if gotEvent == event && (offerID == "" || gotID == offerID) {
			return object
		}
	}
}

// fileHostileWaitAudit waits until host's audit log holds a record of kind for
// the peer with fingerprint peerFP and returns it.
func fileHostileWaitAudit(t *testing.T, host *harness.Node, kind localpb.AuditEventKind, peerFP string) *localpb.AuditEvent {
	t.Helper()
	var found *localpb.AuditEvent
	harness.Eventually(t, harness.EventTimeout, fmt.Sprintf("a %s audit record for peer %s", kind, peerFP), func() (bool, string) {
		events, detail := host.Oracle().Audit(t, time.Time{}, 0)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, event := range events {
			if event.GetEvent() != kind {
				continue
			}
			if peerFP != "" && hex.EncodeToString(event.GetPeer().GetFingerprint()) != peerFP {
				continue
			}
			found = event
			return true, ""
		}
		return false, "no matching record yet"
	})
	return found
}

// fileHostileAuditCount returns how many records of kind name peerFP.
func fileHostileAuditCount(t *testing.T, host *harness.Node, kind localpb.AuditEventKind, peerFP string) int {
	t.Helper()
	events, detail := host.Oracle().Audit(t, time.Time{}, 0)
	if detail != nil {
		t.Fatalf("reading the audit log: %s", detail.GetMessage())
	}
	count := 0
	for _, event := range events {
		if event.GetEvent() == kind && hex.EncodeToString(event.GetPeer().GetFingerprint()) == peerFP {
			count++
		}
	}
	return count
}

// fileHostileAuditNamesMember reports whether detail ends with the fixed
// failed-member token, rather than matching a substring of another member's
// name.
func fileHostileAuditNamesMember(detail, member string) bool {
	return member != "" && strings.HasSuffix(detail, "; "+member)
}

// fileHostileAuditTotal returns the sum of effective counts of records of kind.
func fileHostileAuditTotal(t *testing.T, host *harness.Node, kind localpb.AuditEventKind) uint64 {
	t.Helper()
	events, detail := host.Oracle().Audit(t, time.Time{}, 0)
	if detail != nil {
		t.Fatalf("reading the audit log: %s", detail.GetMessage())
	}
	var total uint64
	for _, event := range events {
		if event.GetEvent() != kind {
			continue
		}
		n := event.GetCount()
		if n == 0 {
			n = 1
		}
		total += n
	}
	return total
}

// fileHostileLocalSendCount returns how many INFO send records BrokerLog holds
// for sends by sender.
func fileHostileLocalSendCount(t *testing.T, host *harness.Node, sender string) int {
	t.Helper()
	count := 0
	for _, line := range strings.Split(string(host.BrokerLog(t)), "\n") {
		var record struct {
			Event  string `json:"event"`
			Sender string `json:"sender"`
		}
		if json.Unmarshal([]byte(line), &record) == nil && record.Event == "send" && record.Sender == sender {
			count++
		}
	}
	return count
}

// fileHostileReqOutcome requires that a file_send command's result is the
// given outcome and returns its code and message.
func fileHostileReqOutcome(t *testing.T, sent *fakePeerWire, delivered bool, code string) {
	t.Helper()
	if sent.Delivered != delivered || sent.Code != code {
		t.Fatalf("file_send result delivered=%v code=%q message=%q, want delivered=%v code=%q",
			sent.Delivered, sent.Code, sent.Message, delivered, code)
	}
}

// fileHostileReceiveDirCount returns the number of entries in a session's
// receiving directory, or zero when the directory does not exist.
func fileHostileReceiveDirCount(t *testing.T, workdir string) int {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(workdir, ".peers-received"))
	if os.IsNotExist(err) {
		return 0
	}
	if err != nil {
		t.Fatalf("listing the receiving directory: %v", err)
	}
	return len(entries)
}

// TestREQFileTransfer003_PeerDecodesA2A checks that the test peer Broker decodes
// every file message as an A2A Message with the shapes of I-22: the offer's
// data and file parts with file name, media type and URL and no content, inline
// content's file part with the content, and accept, decline and result with a
// data part alone.
func TestREQFileTransfer003_PeerDecodesA2A(t *testing.T) {
	t.Parallel()
	t.Run("offer and inline content", func(t *testing.T) {
		host, listen, fpBroker := fileHostileStartNode(t, "file-hostile-003-a", "fileA", "", nil)
		sender, senderOut, senderWorkdir := fileSendSender(t, host, "alpha", nil)
		f, _ := fileHostilePairPeer(t, host, listen)
		memberAddr := fileHostilePublish(t, sender, f, fileSendTopic, "beta", "abcdef")
		senderName, senderRef := fileHostileTarget(t, senderOut)

		data := []byte("hello peer\n")
		path := filepath.Join(senderWorkdir, "hello.txt")
		fileSendWrite(t, host, path, data, 0o644)
		offer := fileSendSend(t, sender, memberAddr, path, "")

		offerMsg := f.WaitFileMessageKind(t, "peers.file.offer", fileHostileNoticeBound)
		if offerMsg.OfferID != offer.OfferID || offerMsg.Role != "user" {
			t.Fatalf("offer event offer_id=%q role=%q, want %q and user", offerMsg.OfferID, offerMsg.Role, offer.OfferID)
		}
		if offerMsg.Sender != "alpha" || offerMsg.Target != "beta" {
			t.Fatalf("offer event sender=%q target=%q, want alpha and beta", offerMsg.Sender, offerMsg.Target)
		}
		if len(offerMsg.Parts) != 2 {
			t.Fatalf("offer has %d parts, want 2: %+v", len(offerMsg.Parts), offerMsg.Parts)
		}
		dataPart := offerMsg.Parts[0]
		if dataPart.Content != "data" || dataPart.Data["type"] != "peers.file.offer" {
			t.Fatalf("offer part 0 = %+v, want a data part of peers.file.offer", dataPart)
		}
		if dataPart.Data["offer_id"] != offer.OfferID || dataPart.Data["name"] != "hello.txt" {
			t.Fatalf("offer data part offer_id=%v name=%v, want %q and hello.txt", dataPart.Data["offer_id"], dataPart.Data["name"], offer.OfferID)
		}
		if dataPart.Data["size"] != float64(len(data)) || dataPart.Data["sha256"] != fileSendSHA256(data) {
			t.Fatalf("offer data part size=%v sha256=%v, want %d and %s", dataPart.Data["size"], dataPart.Data["sha256"], len(data), fileSendSHA256(data))
		}
		if dataPart.Data["path"] != path {
			t.Fatalf("offer data part path=%v, want %q", dataPart.Data["path"], path)
		}
		filePart := offerMsg.Parts[1]
		if filePart.Content != "url" || filePart.Filename != "hello.txt" || filePart.MediaType == "" {
			t.Fatalf("offer file part = %+v, want url with filename hello.txt and a media type", filePart)
		}
		if want := "peers-file://" + fpBroker + "/" + offer.OfferID; filePart.URL != want {
			t.Fatalf("offer file part url = %q, want %q", filePart.URL, want)
		}
		if len(filePart.Raw) != 0 {
			t.Fatalf("offer file part carries %d bytes of content", len(filePart.Raw))
		}

		token := bytes.Repeat([]byte{0x5a}, 32)
		sent := fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, map[string]any{
			"kind": "accept", "offer_id": offer.OfferID, "token": token,
		})
		fileHostileReqOutcome(t, sent, true, "")

		contentMsg := f.WaitFileMessageKind(t, "peers.file.content", fileHostileNoticeBound)
		if contentMsg.OfferID != offer.OfferID || contentMsg.Role != "user" || len(contentMsg.Parts) != 2 {
			t.Fatalf("content event offer_id=%q role=%q parts=%d, want %q, user and 2 parts", contentMsg.OfferID, contentMsg.Role, len(contentMsg.Parts), offer.OfferID)
		}
		contentData := contentMsg.Parts[0]
		if contentData.Content != "data" || contentData.Data["type"] != "peers.file.content" {
			t.Fatalf("content part 0 = %+v, want a data part of peers.file.content", contentData)
		}
		if got, want := contentData.Data["token"], base64.RawURLEncoding.EncodeToString(token); got != want {
			t.Fatalf("content token = %v, want %q", got, want)
		}
		contentFile := contentMsg.Parts[1]
		if contentFile.Content != "raw" || !bytes.Equal(contentFile.Raw, data) {
			t.Fatalf("content file part = %+v, want raw %q", contentFile, data)
		}
		if contentFile.Filename != "hello.txt" || contentFile.MediaType != filePart.MediaType {
			t.Fatalf("content file part filename=%q media_type=%q, want hello.txt and %q", contentFile.Filename, contentFile.MediaType, filePart.MediaType)
		}

		sent = fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, map[string]any{
			"kind": "result", "offer_id": offer.OfferID, "outcome": "completed", "bytes": len(data),
		})
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, sender, "completed", offer.OfferID)
	})

	t.Run("accept, decline and result", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-003-b", "fileB", "", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)
		f, _ := fileHostilePairPeer(t, host, listen)
		fileHostilePublish(t, receiver, f, fileSendTopic, "alpha", "123456")

		// Decline: an offer declined through the session's tool.
		declineID := "11111111-1111-4111-8111-111111111111"
		sent := fileHostileSendFile(t, f, "alpha", "123456", receiverName, receiverRef, fileHostileOffer(declineID, "decline.txt", 5, fileSendSHA256([]byte("hello"))))
		fileHostileReqOutcome(t, sent, true, "")
		if object := fileHostileWaitNotice(t, receiver, "offered", declineID); object["offer_id"] != declineID {
			t.Fatalf("offer notice names %v, want %s", object["offer_id"], declineID)
		}
		fileSendDecline(t, receiver, declineID, "")
		declineMsg := f.WaitFileMessageKind(t, "peers.file.decline", fileHostileNoticeBound)
		if declineMsg.OfferID != declineID || declineMsg.Role != "user" || len(declineMsg.Parts) != 1 {
			t.Fatalf("decline event offer_id=%q role=%q parts=%d, want %q, user and 1 data part", declineMsg.OfferID, declineMsg.Role, len(declineMsg.Parts), declineID)
		}
		if p := declineMsg.Parts[0]; p.Content != "data" || p.Data["type"] != "peers.file.decline" || p.Data["reason"] != "declined" {
			t.Fatalf("decline part = %+v, want a data part of a declined message", p)
		}

		// Accept and result: an offer accepted through the session's tool.
		acceptID := "22222222-2222-4222-8222-222222222222"
		data := []byte("peer inline content\n")
		sent = fileHostileSendFile(t, f, "alpha", "123456", receiverName, receiverRef, fileHostileOffer(acceptID, "peer.txt", len(data), fileSendSHA256(data)))
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, receiver, "offered", acceptID)
		fileSendAccept(t, receiver, acceptID)
		acceptMsg := f.WaitFileMessageKind(t, "peers.file.accept", fileHostileNoticeBound)
		if acceptMsg.OfferID != acceptID || acceptMsg.Role != "user" || len(acceptMsg.Parts) != 1 {
			t.Fatalf("accept event offer_id=%q role=%q parts=%d, want %q, user and 1 data part", acceptMsg.OfferID, acceptMsg.Role, len(acceptMsg.Parts), acceptID)
		}
		acceptPart := acceptMsg.Parts[0]
		if acceptPart.Content != "data" || acceptPart.Data["type"] != "peers.file.accept" {
			t.Fatalf("accept part = %+v, want a data part of peers.file.accept", acceptPart)
		}
		if _, ok := acceptPart.Data["key"]; ok {
			t.Fatalf("inline accept carries key %v", acceptPart.Data["key"])
		}
		tokenText, _ := acceptPart.Data["token"].(string)
		token, err := base64.RawURLEncoding.DecodeString(tokenText)
		if err != nil || len(token) != 32 {
			t.Fatalf("accept token %q is not 32 bytes of base64url: %v", tokenText, err)
		}

		sent = fileHostileSendFile(t, f, "alpha", "123456", receiverName, receiverRef, map[string]any{
			"kind": "content", "offer_id": acceptID, "token": token,
			"raw": data, "name": "peer.txt", "media_type": "text/plain",
		})
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, receiver, "received", acceptID)
		resultMsg := f.WaitFileMessageKind(t, "peers.file.result", fileHostileNoticeBound)
		if resultMsg.OfferID != acceptID || resultMsg.Role != "user" || len(resultMsg.Parts) != 1 {
			t.Fatalf("result event offer_id=%q role=%q parts=%d, want %q, user and 1 data part", resultMsg.OfferID, resultMsg.Role, len(resultMsg.Parts), acceptID)
		}
		resultPart := resultMsg.Parts[0]
		if resultPart.Content != "data" || resultPart.Data["type"] != "peers.file.result" || resultPart.Data["outcome"] != "completed" {
			t.Fatalf("result part = %+v, want a data part of a completed result", resultPart)
		}
		if _, ok := resultPart.Data["reason"]; ok {
			t.Fatalf("completed result carries reason %v", resultPart.Data["reason"])
		}
		if got := resultPart.Data["bytes"]; got != float64(len(data)) {
			t.Fatalf("result bytes = %v, want %d", got, len(data))
		}
		if _, ok := resultPart.Data["security_warning"]; ok {
			t.Fatalf("completed result carries security_warning %v", resultPart.Data["security_warning"])
		}
		entries := host.ReadFile(t, fileSendAwaitCompleted(t, receiver, acceptID).LocalPath)
		if !bytes.Equal(entries, data) {
			t.Fatalf("the received file holds %q, want %q", entries, data)
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 1 {
			t.Fatalf("the receiving directory holds %d entries, want 1", n)
		}
	})
}

// TestREQFileTransfer028_MessageOwnershipAndOfferID checks the peer cases of
// REQ-file-transfer-028: an accept from the offering peer, a second accept,
// the reuse of a pending offer's id, and the reuse of an ended offer's id
// within and after the tombstone retention each Broker applies.
func TestREQFileTransfer028_MessageOwnershipAndOfferID(t *testing.T) {
	t.Parallel()
	t.Run("accept from the offering peer", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-028-offer-accept", "fileB", "", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, host, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)
		f, fpFake := fileHostilePairPeer(t, host, listen)
		fileHostilePublish(t, receiver, f, fileSendTopic, "alpha", "abcdef")

		offerID := "33333333-3333-4333-8333-333333333333"
		sent := fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, fileHostileOffer(offerID, "a.txt", 1, fileSendSHA256([]byte("x"))))
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, receiver, "offered", offerID)

		sent = fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, map[string]any{
			"kind": "accept", "offer_id": offerID, "token": bytes.Repeat([]byte{1}, 32),
		})
		fileHostileReqOutcome(t, sent, false, "invalid_argument")
		fileSendNoNotice(t, receiver)
		event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
		if !strings.Contains(event.GetDetail(), "invalid_argument") {
			t.Fatalf("audit detail %q does not state the refusal reason", event.GetDetail())
		}
	})

	t.Run("second accept", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-028-second-accept", "fileA", "", nil)
		sender, senderOut, senderWorkdir := fileSendSender(t, host, "alpha", nil)
		senderName, senderRef := fileHostileTarget(t, senderOut)
		f, fpFake := fileHostilePairPeer(t, host, listen)
		memberAddr := fileHostilePublish(t, sender, f, fileSendTopic, "beta", "abcdef")

		data := []byte("inline once\n")
		path := filepath.Join(senderWorkdir, "once.txt")
		fileSendWrite(t, host, path, data, 0o644)
		offer := fileSendSend(t, sender, memberAddr, path, "")
		offerMsg := f.WaitFileMessageKind(t, "peers.file.offer", fileHostileNoticeBound)
		if offerMsg.OfferID != offer.OfferID {
			t.Fatalf("offer event names %q, want %q", offerMsg.OfferID, offer.OfferID)
		}

		sent := fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, map[string]any{
			"kind": "accept", "offer_id": offer.OfferID, "token": bytes.Repeat([]byte{2}, 32),
		})
		fileHostileReqOutcome(t, sent, true, "")
		if msg := f.WaitFileMessageKind(t, "peers.file.content", fileHostileNoticeBound); msg.OfferID != offer.OfferID {
			t.Fatalf("content event names %q, want %q", msg.OfferID, offer.OfferID)
		}

		sent = fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, map[string]any{
			"kind": "accept", "offer_id": offer.OfferID, "token": bytes.Repeat([]byte{3}, 32),
		})
		fileHostileReqOutcome(t, sent, false, "invalid_argument")
		event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
		if !strings.Contains(event.GetDetail(), "invalid_argument") {
			t.Fatalf("audit detail %q does not state the refusal reason", event.GetDetail())
		}
		fileSendNoNotice(t, sender)
		if got := f.FileMessageCount("peers.file.content"); got != 1 {
			t.Fatalf("the fake peer received %d inline content messages, want 1", got)
		}
	})

	t.Run("reuse of a pending offer id", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-028-pending-reuse", "fileB", "", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, host, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)
		f, fpFake := fileHostilePairPeer(t, host, listen)
		fileHostilePublish(t, receiver, f, fileSendTopic, "alpha", "abcdef")

		offerID := "44444444-4444-4444-8444-444444444444"
		sent := fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, fileHostileOffer(offerID, "pending.txt", 1, fileSendSHA256([]byte("p"))))
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, receiver, "offered", offerID)

		sent = fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, fileHostileOffer(offerID, "pending-again.txt", 1, fileSendSHA256([]byte("q"))))
		fileHostileReqOutcome(t, sent, false, "invalid_argument")
		fileSendNoNotice(t, receiver)
		event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
		if !fileHostileAuditNamesMember(event.GetDetail(), "offer_id") {
			t.Fatalf("audit detail %q does not name the failed field offer_id", event.GetDetail())
		}
	})

	t.Run("reuse of an ended offer id", func(t *testing.T) {
		// The retention is scaled to 24 seconds, so 20 seconds is 50 minutes of
		// the hour the requirement names and 30 seconds is past it with time to
		// spare.
		host, listen, _ := fileHostileStartNode(t, "file-hostile-028-tombstone", "fileB", "",
			map[string]string{"PEERS_TEST_OFFER_TOMBSTONE_RETENTION": "24s"})
		receiver, receiverOut, _ := fileSendReceiver(t, host, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)
		// The later reuses go to another receiving agent, so the receiving
		// adapter's own rejection of an id it already finished does not shadow
		// the Broker's tombstone retention.
		other, otherOut, _ := fileSendReceiver(t, host, "gamma")
		otherName, otherRef := fileHostileTarget(t, otherOut)
		f, fpFake := fileHostilePairPeer(t, host, listen)
		fileHostilePublish(t, receiver, f, fileSendTopic, "alpha", "abcdef")

		offerID := "55555555-5555-4555-8555-555555555555"
		sent := fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, fileHostileOffer(offerID, "ended.txt", 1, fileSendSHA256([]byte("e"))))
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		fileSendDecline(t, receiver, offerID, "")
		ended := time.Now()
		f.WaitFileMessageKind(t, "peers.file.decline", fileHostileNoticeBound)

		if wait := time.Until(ended.Add(20 * time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		sent = fileHostileSendFile(t, f, "alpha", "abcdef", otherName, otherRef, fileHostileOffer(offerID, "ended.txt", 1, fileSendSHA256([]byte("e"))))
		fileHostileReqOutcome(t, sent, false, "invalid_argument")
		fileSendNoNotice(t, other)
		event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
		if !fileHostileAuditNamesMember(event.GetDetail(), "offer_id") {
			t.Fatalf("audit detail %q does not name the failed field offer_id", event.GetDetail())
		}

		if wait := time.Until(ended.Add(30 * time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		sent = fileHostileSendFile(t, f, "alpha", "abcdef", otherName, otherRef, fileHostileOffer(offerID, "ended.txt", 1, fileSendSHA256([]byte("e"))))
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, other, "offered", offerID)
		if got := fileHostileAuditCount(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake); got != 1 {
			t.Fatalf("the audit log holds %d refusals for the peer, want 1", got)
		}
	})
}

// TestREQFileTransfer059_FailureWarnings checks the receiver's and sender's
// exact warning texts, that a result marked without a security flag still
// yields the sender's warning, and that connection_lost carries none.
func TestREQFileTransfer059_FailureWarnings(t *testing.T) {
	t.Parallel()
	t.Run("receiver warning on a wrong digest", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-059-receiver", "fileB", "", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)
		f, _ := fileHostilePairPeer(t, host, listen)
		fileHostilePublish(t, receiver, f, fileSendTopic, "alpha", "abcdef")

		const offerID = "66666666-6666-4666-8666-666666666666"
		expected := []byte("expected bytes\n")
		actual := []byte("tampered bytes\n")
		sent := fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, fileHostileOffer(offerID, "bad.txt", len(expected), fileSendSHA256(expected)))
		fileHostileReqOutcome(t, sent, true, "")
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)

		acceptMsg := f.WaitFileMessageKind(t, "peers.file.accept", fileHostileNoticeBound)
		tokenText, _ := acceptMsg.Parts[0].Data["token"].(string)
		token, err := base64.RawURLEncoding.DecodeString(tokenText)
		if err != nil {
			t.Fatalf("accept token %q: %v", tokenText, err)
		}
		sent = fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, map[string]any{
			"kind": "content", "offer_id": offerID, "token": token,
			"raw": actual, "name": "bad.txt", "media_type": "text/plain",
		})
		fileHostileReqOutcome(t, sent, true, "")

		resultMsg := f.WaitFileMessageKind(t, "peers.file.result", fileHostileNoticeBound)
		if resultMsg.OfferID != offerID || resultMsg.Parts[0].Data["outcome"] != "failed" ||
			resultMsg.Parts[0].Data["reason"] != "checksum_mismatch" {
			t.Fatalf("result event = %+v, want failed checksum_mismatch", resultMsg)
		}
		if mark, _ := resultMsg.Parts[0].Data["security_warning"].(bool); !mark {
			t.Fatalf("the receiver's checksum_mismatch result carries security_warning %v, want true", resultMsg.Parts[0].Data["security_warning"])
		}
		notice := fileHostileWaitNotice(t, receiver, "failed", offerID)
		if got, _ := notice["warning"].(string); got != fileHostileReceiverWarning {
			t.Fatalf("the receiver's failure notice warning is %q, want %q", got, fileHostileReceiverWarning)
		}
		if got, _ := notice["reason"].(string); got != "checksum_mismatch" {
			t.Fatalf("the receiver's failure reason is %q, want checksum_mismatch", got)
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
		harness.Eventually(t, harness.EventTimeout, "the Broker records file_content_mismatch and no token rejection", func() (bool, string) {
			events, detail := host.Oracle().Audit(t, time.Time{}, 0)
			if detail != nil {
				return false, detail.GetMessage()
			}
			var tokens, mismatches int
			for _, ev := range events {
				switch ev.GetEvent() {
				case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED:
					tokens++
				case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH:
					mismatches++
				}
			}
			if mismatches == 0 || tokens != 0 {
				return false, fmt.Sprintf("content_mismatch=%d token_rejected=%d", mismatches, tokens)
			}
			return true, ""
		})
	})

	t.Run("sender warning and none on connection_lost", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-059-sender", "fileA", "", nil)
		sender, senderOut, senderWorkdir := fileSendSender(t, host, "alpha", nil)
		senderName, senderRef := fileHostileTarget(t, senderOut)
		f, _ := fileHostilePairPeer(t, host, listen)
		memberAddr := fileHostilePublish(t, sender, f, fileSendTopic, "beta", "abcdef")

		run := func(name, offerID, resultReason string, wantWarning string) {
			t.Helper()
			data := []byte("content " + name + "\n")
			path := filepath.Join(senderWorkdir, name+".txt")
			fileSendWrite(t, host, path, data, 0o644)
			offer := fileSendSend(t, sender, memberAddr, path, "")
			offerMsg := f.WaitFileMessageKind(t, "peers.file.offer", fileHostileNoticeBound)
			if offerMsg.OfferID != offer.OfferID {
				t.Fatalf("%s: offer event names %q, want %q", name, offerMsg.OfferID, offer.OfferID)
			}
			sent := fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, map[string]any{
				"kind": "accept", "offer_id": offer.OfferID, "token": bytes.Repeat([]byte{4}, 32),
			})
			fileHostileReqOutcome(t, sent, true, "")
			f.WaitFileMessageKind(t, "peers.file.content", fileHostileNoticeBound)

			// security_warning is left out on purpose.
			resultSpec := map[string]any{
				"kind": "result", "offer_id": offer.OfferID, "outcome": "failed", "reason": resultReason,
			}
			sent = fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, resultSpec)
			fileHostileReqOutcome(t, sent, true, "")
			notice := fileHostileWaitNotice(t, sender, "failed", offer.OfferID)
			if got, _ := notice["reason"].(string); got != resultReason {
				t.Fatalf("%s: the sender's failure reason is %q, want %q", name, got, resultReason)
			}
			got, _ := notice["warning"].(string)
			if got != wantWarning {
				t.Fatalf("%s: the sender's failure notice warning is %q, want %q", name, got, wantWarning)
			}
		}
		run("checksum", "77777777-7777-4777-8777-777777777777", "checksum_mismatch", fileHostileSenderWarning)
		run("token", "99999999-9999-4999-8999-999999999999", "token_rejected", fileHostileSenderWarning)
		run("size", "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "size_mismatch", fileHostileSenderWarning)
		run("lost", "88888888-8888-4888-8888-888888888888", "connection_lost", "")
		for _, kind := range []localpb.AuditEventKind{
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED,
		} {
			if got := fileHostileAuditTotal(t, host, kind); got != 0 {
				t.Fatalf("the audit log holds %d %s records for a failed result, want none", got, kind)
			}
		}
	})
}

// TestREQFileTransfer099_BrokenOffers checks every rule of
// REQ-file-transfer-099 that a test peer Broker can break in an offer: the
// receiving Broker refuses each with invalid_argument, tells the peer, sends
// the local agent no notice, and records file_transfer_refused naming the
// failed field and none of its value.
func TestREQFileTransfer099_BrokenOffers(t *testing.T) {
	t.Parallel()
	host, listen, _ := fileHostileStartNode(t, "file-hostile-099", "fileB", "", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, host, "beta")
	receiverName, receiverRef := fileHostileTarget(t, receiverOut)

	threeMiBControls := strings.Repeat("\x01", 3<<20)
	validSHA := fileSendSHA256([]byte("x"))
	type brokenCase struct {
		name    string
		member  string
		badText string
		make    func(offerID string) map[string]any
	}
	cases := []brokenCase{
		{
			name: "offer id not a UUID", member: "offer_id", badText: "not-a-uuid",
			make: func(string) map[string]any {
				spec := fileHostileOffer("not-a-uuid", "link.txt", 1, validSHA)
				return spec
			},
		},
		{
			name: "empty name", member: "name",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = ""
				spec["path"] = "/home/alice/"
				spec["real_path"] = "/srv/data/"
				spec["file_part"] = map[string]any{"filename": "link.txt"}
				return spec
			},
		},
		{
			name: "dot name", member: "name",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "."
				spec["path"] = "/home/alice/."
				spec["real_path"] = "/srv/data/."
				return spec
			},
		},
		{
			name: "dot dot name", member: "name",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = ".."
				spec["path"] = "/home/alice/.."
				spec["real_path"] = "/srv/data/.."
				return spec
			},
		},
		{
			name: "name with a slash", member: "name", badText: "../conftest.py",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "../conftest.py"
				spec["path"] = "/home/alice/../conftest.py"
				spec["real_path"] = "/srv/data/../conftest.py"
				return spec
			},
		},
		{
			name: "name with a slash in the middle", member: "name", badText: "a/b",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "a/b"
				spec["path"] = "/home/alice/a/b"
				spec["real_path"] = "/srv/data/a/b"
				return spec
			},
		},
		{
			name: "name with backslash", member: "name", badText: `a\b`,
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = `a\b`
				spec["path"] = `/home/alice/a\b`
				spec["real_path"] = `/srv/data/a\b`
				return spec
			},
		},
		{
			name: "name with NUL", member: "name", badText: "a\x00b",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "a\x00b"
				spec["path"] = "/home/alice/a\x00b"
				spec["real_path"] = "/srv/data/a\x00b"
				return spec
			},
		},
		{
			name: "name with control character", member: "name", badText: "a\x01b",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "a\x01b"
				spec["path"] = "/home/alice/a\x01b"
				spec["real_path"] = "/srv/data/a\x01b"
				return spec
			},
		},
		{
			name: "name over 255 bytes", member: "name", badText: strings.Repeat("n", 256),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = strings.Repeat("n", 256)
				spec["path"] = "/home/alice/" + strings.Repeat("n", 256)
				spec["real_path"] = "/srv/data/" + strings.Repeat("n", 256)
				return spec
			},
		},
		{
			name: "name differs from base name of path", member: "name", badText: "other.txt",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "other.txt"
				return spec
			},
		},
		{
			name: "name differs from file part filename", member: "filename", badText: "other.txt",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["file_part"] = map[string]any{"filename": "other.txt"}
				return spec
			},
		},
		{
			name: "path not absolute", member: "path", badText: "link.txt",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["path"] = "link.txt"
				return spec
			},
		},
		{
			name: "real path not absolute", member: "real_path", badText: "link.txt",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["real_path"] = "link.txt"
				return spec
			},
		},
		{
			name: "path over 4096 bytes", member: "path", badText: strings.Repeat("p", 32),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["path"] = "/" + strings.Repeat("p", 4096)
				return spec
			},
		},
		{
			name: "real path over 4096 bytes", member: "real_path", badText: strings.Repeat("p", 32),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["real_path"] = "/" + strings.Repeat("p", 4096)
				return spec
			},
		},
		{
			name: "note over 4096 bytes", member: "note", badText: strings.Repeat("n", 32),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["note"] = strings.Repeat("n", 4097)
				return spec
			},
		},
		{
			name: "owner name over 256 bytes", member: "owner.name", badText: strings.Repeat("o", 32),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["owner"] = map[string]any{"uid": 1, "name": strings.Repeat("o", 257)}
				return spec
			},
		},
		{
			name: "media type without a slash", member: "media_type", badText: "textplain",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["media_type"] = "textplain"
				return spec
			},
		},
		{
			name: "media type over 127 bytes", member: "media_type", badText: strings.Repeat("a", 64),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["media_type"] = "text/" + strings.Repeat("a", 123)
				return spec
			},
		},
		{
			name: "media type of 3 MiB of control characters", member: "media_type", badText: "\x01\x01\x01\x01",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["media_type"] = threeMiBControls
				return spec
			},
		},
		{
			name: "url names another Broker", member: "url", badText: strings.Repeat("0", 64),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["file_part"] = map[string]any{"url": "peers-file://" + strings.Repeat("0", 64) + "/" + id}
				return spec
			},
		},
		{
			name: "url names another offer", member: "url", badText: "00000000-0000-4000-8000-000000000000",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["file_part"] = map[string]any{"url": "peers-file://" + strings.Repeat("0", 64) + "/00000000-0000-4000-8000-000000000000"}
				return spec
			},
		},
		{
			name: "mode over 07777", member: "mode", badText: "4096",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["mode"] = 0o10000
				return spec
			},
		},
		{
			name: "modified not a date and time", member: "modified", badText: "not-a-date",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["modified"] = "not-a-date"
				return spec
			},
		},
		{
			name: "path type not defined", member: "path_type", badText: "directory",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["path_type"] = "directory"
				return spec
			},
		},
		{
			name: "delivery not defined", member: "delivery", badText: "stream",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["delivery"] = "stream"
				return spec
			},
		},
		{
			name: "inline delivery of a channel-size offer", member: "delivery", badText: "750001",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 750001, validSHA)
				spec["delivery"] = "inline"
				return spec
			},
		},
		{
			name: "channel delivery of an inline-size offer", member: "delivery", badText: "channel",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["delivery"] = "channel"
				spec["key"] = bytes.Repeat([]byte{9}, 32)
				return spec
			},
		},
		{
			name: "channel offer without a key", member: "key",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "big.bin", 750001, validSHA)
				spec["delivery"] = "channel"
				return spec
			},
		},
		{
			name: "channel offer with a short key", member: "key",
			make: func(id string) map[string]any {
				spec := fileHostileChannelOffer(id, "big.bin", 750001, validSHA)
				spec["key"] = bytes.Repeat([]byte{9}, 31)
				return spec
			},
		},
		{
			name: "inline offer with a key", member: "key",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["key"] = bytes.Repeat([]byte{9}, 32)
				return spec
			},
		},
		{
			name: "sha256 not hexadecimal", member: "sha256", badText: "not-a-digest",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["sha256"] = "not-a-digest"
				return spec
			},
		},
		{
			name: "size over the limit", member: "size", badText: "9007199254740992",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["size"] = uint64(1 << 53)
				return spec
			},
		},
		{
			name: "path_bytes not the replacement form", member: "path_bytes", badText: base64.StdEncoding.EncodeToString([]byte("valid")),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["path_bytes"] = []byte("valid")
				return spec
			},
		},
		{
			name: "missing owner", member: "owner",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["data"] = map[string]any{"owner": nil}
				return spec
			},
		},
		{
			name: "missing file part", member: "parts",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["omit_file_part"] = true
				return spec
			},
		},
		{
			name: "file part missing its media type", member: "media_type",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["file_part"] = map[string]any{"media_type": ""}
				return spec
			},
		},
		{
			name: "data member with a wrong type", member: "size", badText: "ten",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["data"] = map[string]any{"size": "ten"}
				return spec
			},
		},
	}

	frameBefore := len(receiver.Fake().Frames())
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, fpFake := fileHostilePairPeer(t, host, listen)
			member := fmt.Sprintf("sender%d", i)
			fileHostilePublish(t, receiver, f, fileSendTopic, member, "abcdef")
			id := fmt.Sprintf("99999999-9999-4999-8999-%012d", i)
			spec := tc.make(id)
			if tc.name == "url names another offer" {
				spec["file_part"] = map[string]any{"url": "peers-file://" + fpFake + "/00000000-0000-4000-8000-000000000000"}
			}
			sent := fileHostileSendFile(t, f, member, "abcdef", receiverName, receiverRef, spec)
			fileHostileReqOutcome(t, sent, false, "invalid_argument")
			event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
			detail := event.GetDetail()
			if !fileHostileAuditNamesMember(detail, tc.member) {
				t.Fatalf("audit detail %q does not name the failed field %q", detail, tc.member)
			}
			if tc.badText != "" && strings.Contains(detail, tc.badText) {
				t.Fatalf("audit detail %q holds the failed value %q", detail, tc.badText)
			}
			if hex.EncodeToString(event.GetPeer().GetFingerprint()) != fpFake {
				t.Fatalf("audit record peer is not the test peer")
			}
			if event.GetActor() != "" || event.GetAccount() != "" {
				t.Fatalf("audit record actor=%q account=%q, want both empty for a peer's offer", event.GetActor(), event.GetAccount())
			}
		})
	}
	harness.Consistently(t, fileSendStableWindow, "the receiving session receives no notice of a broken offer", func() (bool, string) {
		if got := len(receiver.Fake().Frames()); got != frameBefore {
			return false, fmt.Sprintf("the session has %d frames, want the %d from before", got, frameBefore)
		}
		return true, ""
	})

	t.Run("e2e-fileagent sender through A's Broker", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-099-sender", "fileA", "", nil)
		observer, _ := fileSendWorker(t, host, "observer", host.Workspace(t, "plain", "", ""), nil)
		f, _ := fileHostilePairPeer(t, host, listen)
		targetAddr := fileHostilePublish(t, observer, f, fileSendTopic, "beta", "abcdef")
		adapter := fileAgentStart(t, host, host.AccountHome(), nil)
		adapter.Register(t, "alpha", "alpha", fileSendTopic)

		validSHA := strings.Repeat("a", 64)
		key32 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, 32))
		key31 := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, 31))
		type senderCase struct {
			name    string
			fields  map[string]any
			encoded bool
		}
		cases := []senderCase{
			{name: "offer id not a UUID", fields: map[string]any{"offer_id": "not-a-uuid"}},
			{name: "empty name", fields: map[string]any{"file_name": ""}},
			{name: "dot name", fields: map[string]any{"file_name": ".", "path": "/home/alice/."}},
			{name: "dot dot name", fields: map[string]any{"file_name": "..", "path": "/home/alice/.."}},
			{name: "name with a slash", fields: map[string]any{"file_name": "../conftest.py", "path": "/home/alice/../conftest.py"}},
			{name: "name with a slash in the middle", fields: map[string]any{"file_name": "a/b", "path": "/home/alice/a/b"}},
			{name: "name with backslash", fields: map[string]any{"file_name": `a\b`, "path": `/home/alice/a\b`}},
			{name: "name with NUL", fields: map[string]any{"file_name": "a\x00b", "path": "/home/alice/a\x00b"}},
			{name: "name with control character", fields: map[string]any{"file_name": "a\x01b", "path": "/home/alice/a\x01b"}},
			{name: "name over 255 bytes", fields: map[string]any{"file_name": strings.Repeat("n", 256), "path": "/home/alice/" + strings.Repeat("n", 256)}},
			{name: "name differs from base name of path", fields: map[string]any{"file_name": "other.txt"}},
			{name: "path not absolute", fields: map[string]any{"file_name": "link.txt", "path": "link.txt"}},
			{name: "real path not absolute", fields: map[string]any{"real_path": "link.txt"}},
			{name: "path over 4096 bytes", fields: map[string]any{"path": "/" + strings.Repeat("p", 4096)}},
			{name: "real path over 4096 bytes", fields: map[string]any{"real_path": "/" + strings.Repeat("p", 4096)}},
			{name: "note over 4096 bytes", fields: map[string]any{"note": strings.Repeat("n", 4097)}},
			{name: "owner name over 256 bytes", fields: map[string]any{"owner_uid": 1, "owner_name": strings.Repeat("o", 257)}},
			{name: "media type without a slash", fields: map[string]any{"media_type": "textplain"}},
			{name: "media type over 127 bytes", fields: map[string]any{"media_type": "text/" + strings.Repeat("a", 123)}},
			{name: "media type of 3 MiB of control characters", fields: map[string]any{"media_type": strings.Repeat("\x01", 3<<20)}, encoded: true},
			{name: "mode over 07777", fields: map[string]any{"mode": 0o10000}},
			{name: "modified not a date and time", fields: map[string]any{"modified": "not-a-date"}},
			{name: "path type not defined", fields: map[string]any{"path_type": "directory"}},
			{name: "delivery not defined", fields: map[string]any{"delivery": "stream"}},
			{name: "inline delivery of a channel-size offer", fields: map[string]any{"size": 750001, "delivery": "inline"}},
			{name: "channel delivery of an inline-size offer", fields: map[string]any{"delivery": "channel", "key_base64": key32}},
			{name: "channel offer without a key", fields: map[string]any{"size": 750001, "delivery": "channel"}},
			{name: "channel offer with a short key", fields: map[string]any{"size": 750001, "delivery": "channel", "key_base64": key31}},
			{name: "inline offer with a key", fields: map[string]any{"key_base64": key32}},
			{name: "sha256 not hexadecimal", fields: map[string]any{"sha256": "not-a-digest"}},
			{name: "size over the limit", fields: map[string]any{"size": uint64(1 << 53)}},
			{name: "path_bytes not the replacement form", fields: map[string]any{"path_bytes": base64.StdEncoding.EncodeToString([]byte("valid"))}},
			{name: "missing owner", fields: map[string]any{"omit_owner": true}},
		}
		for i, tc := range cases {
			fields := tc.fields
			cmd := map[string]any{
				"cmd": "offer", "agent": "alpha", "to": targetAddr, "raw": true,
				"offer_id":  fmt.Sprintf("99999999-9999-4999-8999-%012d", i),
				"file_name": "link.txt", "path": "/home/alice/link.txt",
				"real_path": "/srv/data/link.txt", "path_type": "file", "size": 1,
				"sha256": validSHA, "mode": 0o644, "owner_uid": 1000, "owner_name": "alice",
				"modified": "2026-12-14T01:02:03Z", "delivery": "inline",
				"media_type": "text/plain", "expires_in_ms": 1800000,
			}
			for k, v := range fields {
				cmd[k] = v
			}
			if tc.encoded {
				// The JSON line carries the control characters escaped; the
				// adapter decodes them into the media type value.
				cmd["media_type"] = strings.Repeat("\x01", 3<<20)
			}
			from := adapter.Mark()
			adapter.Send(t, cmd)
			ev := adapter.WaitEvent(t, from, 60*time.Second, "offer_sent "+tc.name, func(ev map[string]any) bool {
				return eventOf(ev) == "offer_sent" && eventString(ev, "offer_id") == cmd["offer_id"].(string)
			})
			if eventBool(ev, "ok") {
				t.Fatalf("%s: the Broker accepted the broken offer: %v", tc.name, ev)
			}
			if code := eventString(ev, "code"); code != "invalid_argument" {
				t.Fatalf("%s: offer_sent code = %q, want invalid_argument: %v", tc.name, code, ev)
			}
		}
		harness.Consistently(t, time.Second, "none of the broken offers reaches the link", func() (bool, string) {
			if n := f.FileMessageCount(""); n != 0 {
				return false, fmt.Sprintf("the peer received %d file messages", n)
			}
			return true, ""
		})
	})

	t.Run("receiving adapter with B's Broker check off", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-099-checkoff", "fileB", "",
			map[string]string{"PEERS_TEST_NO_OFFER_CHECK": "1", "PEERS_TEST_INBOUND_LIMIT_INTERVAL": "1ms"})
		receiver, receiverOut, _ := fileSendReceiver(t, host, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)
		f, _ := fileHostilePairPeer(t, host, listen)
		fileHostilePublish(t, receiver, f, fileSendTopic, "alpha", "abcdef")
		frameBefore := len(receiver.Fake().Frames())
		decodeRefused := map[string]bool{
			"mode over 07777":                     true,
			"size over the limit":                 true,
			"path_bytes not the replacement form": true,
			"missing owner":                       true,
			"missing file part":                   true,
			"file part missing its media type":    true,
			"data member with a wrong type":       true,
		}
		for i, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if tc.member == "filename" || tc.member == "url" {
					t.Skip("the local interface carries neither the file part's filename nor the URL, so this rule is a Broker's check; the receiving adapter checks only the members it receives")
				}
				if decodeRefused[tc.name] {
					t.Skip("the Broker refuses this offer during decode before the receiving adapter sees it")
				}
				id := fmt.Sprintf("88888888-8888-4888-8888-%012d", i)
				if tc.name == "offer id not a UUID" {
					id = "not-a-uuid"
				}
				spec := tc.make(id)
				auditBefore := fileHostileAuditTotal(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED)
				sendsBefore := fileHostileLocalSendCount(t, host, "beta")
				declinesBefore := f.FileMessageCount("peers.file.decline")
				sent := fileHostileSendFile(t, f, "alpha", "abcdef", receiverName, receiverRef, spec)
				if !sent.Delivered {
					t.Fatalf("%s: the Broker refused the offer before the adapter saw it: delivered=%v code=%q message=%q", tc.name, sent.Delivered, sent.Code, sent.Message)
				}
				if tc.name == "offer id not a UUID" {
					harness.Consistently(t, fileSendStableWindow, "the receiving adapter leaves the non-UUID offer unanswered", func() (bool, string) {
						if got := fileHostileAuditTotal(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED); got != auditBefore {
							return false, fmt.Sprintf("the audit log gained a file_transfer_refused record (%d, was %d)", got, auditBefore)
						}
						if got := fileHostileLocalSendCount(t, host, "beta"); got != sendsBefore {
							return false, fmt.Sprintf("the adapter made %d local sends, was %d", got, sendsBefore)
						}
						if got := f.FileMessageCount("peers.file.decline"); got != declinesBefore {
							return false, fmt.Sprintf("the peer received %d declines, was %d", got, declinesBefore)
						}
						return true, ""
					})
					return
				}
				deadline := time.Now().Add(10 * time.Second)
				var decline *fakePeerWire
				for time.Now().Before(deadline) {
					// Poll the event list through WaitFileMessageKind's source
					// without consuming other cases: sequential cases mean any
					// new decline belongs here.
					got, ok := f.tryWaitFileMessageKind("peers.file.decline")
					if ok {
						decline = got
						break
					}
					time.Sleep(20 * time.Millisecond)
				}
				if decline == nil {
					t.Fatalf("the adapter answered no invalid_argument decline")
				}
				if decline.OfferID != id {
					t.Fatalf("decline names offer %q, want %q", decline.OfferID, id)
				}
				if len(decline.Parts) == 0 || decline.Parts[0].Data["reason"] != "invalid_argument" {
					t.Fatalf("decline = %+v, want invalid_argument", decline)
				}
			})
		}
		if got := len(receiver.Fake().Frames()); got != frameBefore {
			t.Fatalf("the receiving session received %d frames, want the %d from before", got, frameBefore)
		}
	})
}

// TestREQFileTransfer100_DroppedMessages checks that the Broker drops each
// decline and result of REQ-file-transfer-100 that a receiving peer sends,
// tells the sender nothing, and records file_transfer_refused for each.
func TestREQFileTransfer100_DroppedMessages(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		member  string
		badText string
		make    func(offerID string) map[string]any
	}{
		{
			name: "decline note over 4096 bytes", member: "note", badText: strings.Repeat("n", 32),
			make: func(id string) map[string]any {
				return map[string]any{"kind": "decline", "offer_id": id, "reason": "declined", "note": strings.Repeat("n", 4097)}
			},
		},
		{
			name: "decline with an undefined reason", member: "reason", badText: "unknown_reason",
			make: func(id string) map[string]any {
				return map[string]any{"kind": "decline", "offer_id": id, "reason": "unknown_reason"}
			},
		},
		{
			name: "receiving peer result source_changed", member: "kind", badText: "source_changed",
			make: func(id string) map[string]any {
				return map[string]any{"kind": "result", "offer_id": id, "outcome": "failed", "reason": "source_changed"}
			},
		},
		{
			name: "result connection_lost marked as security risk", member: "security_warning", badText: "connection_lost",
			make: func(id string) map[string]any {
				return map[string]any{"kind": "result", "offer_id": id, "outcome": "failed", "reason": "connection_lost", "security_warning": true}
			},
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			host, listen, _ := fileHostileStartNode(t, fmt.Sprintf("file-hostile-100-%d", i), "fileA", "", nil)
			sender, senderOut, senderWorkdir := fileSendSender(t, host, "alpha", nil)
			senderName, senderRef := fileHostileTarget(t, senderOut)
			f, fpFake := fileHostilePairPeer(t, host, listen)
			memberAddr := fileHostilePublish(t, sender, f, fileSendTopic, "beta", "abcdef")

			path := filepath.Join(senderWorkdir, "send.txt")
			fileSendWrite(t, host, path, []byte("send me\n"), 0o644)
			offer := fileSendSend(t, sender, memberAddr, path, "")
			fileHostileWaitNotice(t, sender, "offer_sent", offer.OfferID)
			offerMsg := f.WaitFileMessageKind(t, "peers.file.offer", fileHostileNoticeBound)
			if offerMsg.OfferID != offer.OfferID {
				t.Fatalf("offer event names %q, want %q", offerMsg.OfferID, offer.OfferID)
			}

			sent := fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, tc.make(offer.OfferID))
			fileHostileReqOutcome(t, sent, false, "invalid_argument")
			event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
			detail := event.GetDetail()
			if !fileHostileAuditNamesMember(detail, tc.member) {
				t.Fatalf("audit detail %q does not name the failed field %q", detail, tc.member)
			}
			if tc.badText != "" && strings.Contains(detail, tc.badText) {
				t.Fatalf("audit detail %q holds the failed value %q", detail, tc.badText)
			}
			fileSendNoNotice(t, sender)
		})
	}

	t.Run("decline whose offer id is not a UUID", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-100-bad-id", "fileA", "", nil)
		sender, senderOut, _ := fileSendSender(t, host, "alpha", nil)
		senderName, senderRef := fileHostileTarget(t, senderOut)
		f, fpFake := fileHostilePairPeer(t, host, listen)
		fileHostilePublish(t, sender, f, fileSendTopic, "beta", "abcdef")

		frames := len(sender.Fake().Frames())
		sent := fileHostileSendFile(t, f, "beta", "abcdef", senderName, senderRef, map[string]any{
			"kind": "decline", "offer_id": "not-a-uuid", "reason": "declined",
		})
		fileHostileReqOutcome(t, sent, false, "invalid_argument")
		event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
		if !fileHostileAuditNamesMember(event.GetDetail(), "offer_id") {
			t.Fatalf("audit detail %q does not name offer_id", event.GetDetail())
		}
		if strings.Contains(event.GetDetail(), "not-a-uuid") {
			t.Fatalf("audit detail %q holds the malformed id", event.GetDetail())
		}
		harness.Consistently(t, fileSendStableWindow, "the sending session receives no notice of the dropped decline", func() (bool, string) {
			if got := len(sender.Fake().Frames()); got != frames {
				return false, fmt.Sprintf("the session has %d frames, want the %d from before", got, frames)
			}
			return true, ""
		})
	})

	t.Run("receiving adapter ends with token_rejected and its own text", func(t *testing.T) {
		host, _, _ := fileHostileStartNode(t, "file-hostile-100-adapter", "fileA", "", nil)
		sender, _, _ := fileSendSender(t, host, "alpha", nil)
		adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
		const size = 1 << 20
		source := filepath.Join(host.AccountHome(), "abort-text.bin")
		filePathCreateZeros(t, host, source, size)
		from := adapter.Mark()
		offer := filePathSend(t, sender, betaAddress, source)
		adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
		const secret = "receiver-private-diagnostic-100"
		acceptFrom := adapter.Mark()
		adapter.Send(t, map[string]any{
			"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID,
			"plan": "abort_token_text", "options": map[string]any{"detail": secret},
		})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
			return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
		})
		notice := fileHostileWaitNoticeMatch(t, sender, offer.OfferID, 30*time.Second, "token_rejected failure notice", func(obj map[string]any) bool {
			event, _ := obj["event"].(string)
			reason, _ := obj["reason"].(string)
			return event == "failed" && reason == "token_rejected"
		})
		encoded, _ := json.Marshal(notice)
		if strings.Contains(string(encoded), secret) {
			t.Fatalf("the sender's notice carries the receiver's text %q: %s", secret, encoded)
		}
		done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, "abort_token_text", 30*time.Second)
		if eventString(done, "reason") != "token_rejected" {
			t.Fatalf("plan_done = %v, want token_rejected", done)
		}
	})
}

// TestREQFileTransfer101_OfferIDOwnership checks that a peer's offer with the
// id of another peer's pending offer to the same agent is refused, and that
// accept_file with that id accepts the first peer's offer.
func TestREQFileTransfer101_OfferIDOwnership(t *testing.T) {
	t.Parallel()
	t.Run("another peer's offer id", func(t *testing.T) {
		a, b, _, listenB, _, _ := fileHostilePairedHosts(t, "", "", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)

		f, fpC := fileHostilePairPeer(t, b, listenB)
		fileHostilePublish(t, receiver, f, fileSendTopic, "gamma", "fedcba")

		data := []byte("the first peer's file\n")
		path := filepath.Join(senderWorkdir, "first.txt")
		fileSendWrite(t, a, path, data, 0o644)
		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileHostileWaitNotice(t, receiver, "offered", offer.OfferID)

		sent := fileHostileSendFile(t, f, "gamma", "fedcba", receiverName, receiverRef,
			fileHostileOffer(offer.OfferID, "intruder.txt", 4, fileSendSHA256([]byte("evil"))))
		fileHostileReqOutcome(t, sent, false, "invalid_argument")
		event := fileHostileWaitAudit(t, b, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpC)
		if !fileHostileAuditNamesMember(event.GetDetail(), "offer_id") {
			t.Fatalf("audit detail %q does not name offer_id", event.GetDetail())
		}
		fileSendNoNotice(t, receiver)

		fileSendAccept(t, receiver, offer.OfferID)
		fileHostileWaitNotice(t, receiver, "received", offer.OfferID)
		transfer := fileSendAwaitCompleted(t, receiver, offer.OfferID)
		if got := b.ReadFile(t, transfer.LocalPath); !bytes.Equal(got, data) {
			t.Fatalf("the received file holds %q, want the first peer's %q", got, data)
		}
	})

	t.Run("e2e-fileagent start naming another offer", func(t *testing.T) {
		const size = 1 << 20
		host, _, _ := fileHostileStartNode(t, "file-hostile-101-adapter", "fileA", "", nil)
		sender, _, _ := fileSendSender(t, host, "alpha", nil)
		receiverWorkdir := fileSendWorkspace(t, host)
		// Two same-account agents of one Broker copy the file directly, so
		// files.bandwidth does not hold the transfer running. Pause the
		// receiver after its first verified block so the first transfer stays
		// transferring while the wrong-offer start arrives.
		receiver, receiverOut := fileSendWorker(t, host, "beta", receiverWorkdir, map[string]string{
			"PEERS_TEST_FILE_DIRECT_COPY_PAUSE_AFTER": "65536:5000",
		})
		gamma, _ := fileHostileAdapter(t, host, "gamma", "gamma")
		source := filepath.Join(host.AccountHome(), "owned.bin")
		filePathCreateZeros(t, host, source, size)

		offerA := filePathSend(t, sender, receiverOut.SelfUniqueAddress, source)
		fileHostileWaitNotice(t, receiver, "offered", offerA.OfferID)

		from := gamma.Mark()
		offerG := fileHostileOfferFromAdapter(t, gamma, map[string]any{
			"agent": "gamma", "to": receiverOut.SelfUniqueAddress,
			"file_name": "other.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
			"delivery": "channel", "media_type": "application/octet-stream",
			"plan":    "start_other_offer",
			"options": map[string]any{"other_offer_id": offerA.OfferID},
		})
		fileHostileWaitNotice(t, receiver, "offered", offerG)

		fileSendAccept(t, receiver, offerA.OfferID)
		filePathWaitCondition(t, receiver, offerA.OfferID, 30*time.Second, "the first transfer runs", func(transfer mcpserver.TransferOut) bool {
			return transfer.State == "transferring"
		})
		fileSendAccept(t, receiver, offerG)
		done := gamma.WaitPlanDone(t, from, "gamma", offerG, "start_other_offer", 30*time.Second)
		if eventString(done, "reason") != "protocol_error" {
			t.Fatalf("plan_done = %v, want protocol_error", done)
		}
		transfer := fileSendAwaitCompleted(t, receiver, offerA.OfferID)
		if got := host.ReadFile(t, transfer.LocalPath); !bytes.Equal(got, make([]byte, size)) {
			t.Fatalf("the first transfer's file does not hold its %d zero bytes", size)
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 1 {
			t.Fatalf("the receiving directory holds %d entries, want 1", n)
		}
		events, detail := host.Oracle().Audit(t, time.Time{}, 0)
		if detail != nil {
			t.Fatalf("reading the audit log: %s", detail.GetMessage())
		}
		for _, event := range events {
			if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED {
				t.Fatalf("a file_token_rejected record was written for the wrong-offer start: %v", event)
			}
		}
	})
}

// fileHostilePairedHosts starts two host-local nodes with paired Brokers and
// returns them with both listen addresses and fingerprints.
func fileHostilePairedHosts(t *testing.T, extraA, extraB string, envA, envB map[string]string) (a, b *harness.Node, listenA, listenB, fpA, fpB string) {
	t.Helper()
	a, b = fileSendPairNodes(t)
	listenA = a.FreeAddr(t)
	startA := a.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: harness.ConfigYAML(chatConfig("fileA", listenA), extraA),
		Env:        envA,
	})
	if !startA.Running {
		t.Fatalf("the Broker on A did not start: exit code %d: %s", startA.ExitCode, strings.TrimSpace(startA.StderrLast))
	}
	listenA = startA.Address(listenA)
	listenB = b.FreeAddr(t)
	startB := b.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: harness.ConfigYAML(chatConfig("fileB", listenB), extraB),
		Env:        envB,
	})
	if !startB.Running {
		t.Fatalf("the Broker on B did not start: exit code %d: %s", startB.ExitCode, strings.TrimSpace(startB.StderrLast))
	}
	listenB = startB.Address(listenB)
	opA := chatOperator(t, a)
	opB := chatOperator(t, b)
	key := chatPairKey(t, opB)
	chatConnect(t, opA, listenB, key.Key)
	chatWaitPeer(t, a, "fileB")
	chatWaitPeer(t, b, "fileA")
	opA.End(t)
	opB.End(t)
	return a, b, listenA, listenB, chatHostFingerprint(t, a), chatHostFingerprint(t, b)
}

// fileHostileAdapter starts and registers an e2e-fileagent agent on host in
// the shared file topic, returning the adapter and the agent's unique address.
func fileHostileAdapter(t *testing.T, host *harness.Node, key, name string) (*fileAgent, string) {
	t.Helper()
	adapter := fileAgentStart(t, host, host.AccountHome(), nil)
	registered := adapter.Register(t, key, name, fileSendTopic)
	address := eventString(registered, "unique_address")
	if address == "" {
		t.Fatalf("adapter agent %s registered without a unique address", name)
	}
	return adapter, address
}

// fileHostileRemoteAdapter copies the e2e-fileagent binary into a container
// node, starts one adapter there, and registers an agent on host in the shared
// file topic, returning the adapter and the agent's unique address.
func fileHostileRemoteAdapter(t *testing.T, host *harness.Node, key, name string) (*fileAgent, string) {
	t.Helper()
	data, err := os.ReadFile(fileAgentBinary(t))
	if err != nil {
		t.Fatalf("reading the e2e-fileagent binary: %v", err)
	}
	const remotePath = "/tmp/e2e-fileagent"
	host.WriteFile(t, remotePath, data, 0o755)
	chat := host.StartProgram(t, harness.ProgramSpec{
		Path:    remotePath,
		Workdir: host.AccountHome(),
	})
	adapter := &fileAgent{host: host, chat: chat}
	registered := adapter.Register(t, key, name, fileSendTopic)
	address := eventString(registered, "unique_address")
	if address == "" {
		t.Fatalf("remote adapter agent %s registered without a unique address", name)
	}
	return adapter, address
}

// fileHostileWaitNoticeMatch waits for the next file-transfer notice of s that
// matches accept and returns its JSON object.
func fileHostileWaitNoticeMatch(t *testing.T, s *harness.Session, offerID string, bound time.Duration, what string, accept func(map[string]any) bool) map[string]any {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("%s: no matching notice for offer %q within %s", what, offerID, bound)
		}
		frame, ok := s.Fake().WaitFrame(remaining)
		if !ok {
			t.Fatalf("%s: no matching notice for offer %q within %s", what, offerID, bound)
		}
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileSendParseNotice(t, frame.Content)
		gotID, _ := object["offer_id"].(string)
		if offerID != "" && gotID != offerID {
			continue
		}
		if accept(object) {
			return object
		}
	}
}

// fileHostileAdapterEvents returns the decoded events of fa that name
// eventName and offerID.
func fileHostileAdapterEvents(fa *fileAgent, eventName, offerID string) []map[string]any {
	var out []map[string]any
	for _, raw := range fa.chat.Lines() {
		var ev map[string]any
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			continue
		}
		if eventOf(ev) == eventName && eventString(ev, "offer_id") == offerID {
			out = append(out, ev)
		}
	}
	return out
}

// fileHostileOfferFromAdapter sends one offer command from an adapter agent and returns
// the offer id after the offer was accepted by the Broker.
func fileHostileOfferFromAdapter(t *testing.T, fa *fileAgent, fields map[string]any) string {
	t.Helper()
	fields["cmd"] = "offer"
	from := fa.Mark()
	fa.Send(t, fields)
	return fa.WaitOfferSent(t, from, eventString(fields, "agent"), fileAgentBound)
}

// TestREQFileTransfer029_WrongToken checks that a wrong receive token is
// rejected both inline and on a file-transfer connection, leaving no file in
// B's receiving directory and telling both agents token_rejected without a
// retry.
func TestREQFileTransfer029_WrongToken(t *testing.T) {
	t.Parallel()
	t.Run("inline", func(t *testing.T) {
		host, _, _ := fileHostileStartNode(t, "file-hostile-029-inline", "fileA", "", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		data := []byte("wrong token inline\n")
		source := filepath.Join(host.AccountHome(), "wrong-token.txt")
		fileSendWrite(t, host, source, data, 0o644)
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "wrong-token.txt", "size": len(data), "sha256": fileAgentDigest(data),
			"delivery": "inline", "media_type": "text/plain", "source": source,
			"plan": "wrong_token_inline",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)
		notice := fileHostileWaitNoticeMatch(t, receiver, offerID, 30*time.Second, "token_rejected failure notice", func(obj map[string]any) bool {
			event, _ := obj["event"].(string)
			reason, _ := obj["reason"].(string)
			return (event == "failed" || event == "expired") && reason == "token_rejected"
		})
		if got, _ := notice["warning"].(string); got != fileHostileReceiverWarning {
			t.Fatalf("the receiver's warning is %q, want %q", got, fileHostileReceiverWarning)
		}
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "wrong_token_inline", fileAgentBound)
		if eventString(done, "reason") != "token_rejected" {
			t.Fatalf("plan_done = %v, want token_rejected", done)
		}
		if results := fileHostileAdapterEvents(adapter, "result", offerID); len(results) != 1 || eventString(results[0], "reason") != "token_rejected" || !eventBool(results[0], "security_warning") {
			t.Fatalf("result events = %v, want one token_rejected result with security_warning", results)
		}
		harness.Consistently(t, fileSendStableWindow, "the adapter sends inline content once", func() (bool, string) {
			if n := len(fileHostileAdapterEvents(adapter, "content_sent", offerID)); n != 1 {
				return false, fmt.Sprintf("the adapter sent inline content %d times, want 1", n)
			}
			return true, ""
		})
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
		harness.Eventually(t, harness.EventTimeout, "the Broker records file_token_rejected and no content mismatch", func() (bool, string) {
			events, detail := host.Oracle().Audit(t, time.Time{}, 0)
			if detail != nil {
				return false, detail.GetMessage()
			}
			var tokens, mismatches int
			for _, ev := range events {
				switch ev.GetEvent() {
				case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED:
					tokens++
				case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH:
					mismatches++
				}
			}
			if tokens == 0 || mismatches != 0 {
				return false, fmt.Sprintf("token_rejected=%d content_mismatch=%d", tokens, mismatches)
			}
			return true, ""
		})
	})

	t.Run("connection", func(t *testing.T) {
		host, _, _ := fileHostileStartNode(t, "file-hostile-029-connection", "fileA", "", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "wrong-token.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
			"delivery": "channel", "media_type": "application/octet-stream",
			"plan": "wrong_token_connection",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)
		notice := fileHostileWaitNoticeMatch(t, receiver, offerID, 30*time.Second, "token_rejected failure notice", func(obj map[string]any) bool {
			event, _ := obj["event"].(string)
			reason, _ := obj["reason"].(string)
			return (event == "failed" || event == "expired") && reason == "token_rejected"
		})
		if got, _ := notice["warning"].(string); got != fileHostileReceiverWarning {
			t.Fatalf("the receiver's warning is %q, want %q", got, fileHostileReceiverWarning)
		}
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "wrong_token_connection", fileAgentBound)
		if eventString(done, "reason") != "token_rejected" {
			t.Fatalf("plan_done = %v, want token_rejected", done)
		}
		harness.Consistently(t, fileSendStableWindow, "the sender records one token_rejected result with its security warning", func() (bool, string) {
			results := fileHostileAdapterEvents(adapter, "result", offerID)
			if len(results) != 1 || eventString(results[0], "reason") != "token_rejected" || !eventBool(results[0], "security_warning") {
				return false, fmt.Sprintf("result events = %v, want one token_rejected result with security_warning", results)
			}
			return true, ""
		})
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
		harness.Eventually(t, harness.EventTimeout, "the Broker records file_token_rejected and no content mismatch", func() (bool, string) {
			events, detail := host.Oracle().Audit(t, time.Time{}, 0)
			if detail != nil {
				return false, detail.GetMessage()
			}
			var tokens, mismatches int
			for _, ev := range events {
				switch ev.GetEvent() {
				case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED:
					tokens++
				case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH:
					mismatches++
				}
			}
			if tokens == 0 || mismatches != 0 {
				return false, fmt.Sprintf("token_rejected=%d content_mismatch=%d", tokens, mismatches)
			}
			return true, ""
		})
	})
}

// TestREQFileTransfer030_ContentMismatch checks the three sender mismatch cases
// on a file-transfer connection, a sealed Data record that fails its
// authentication check, and a relay that alters the connection's TLS bytes:
// the transfer fails with size_mismatch, checksum_mismatch or connection_lost,
// tells both agents, and leaves B's receiving directory empty.
func TestREQFileTransfer030_ContentMismatch(t *testing.T) {
	t.Parallel()
	cases := []struct {
		plan   string
		size   int64
		reason string
	}{
		{"one_byte_more", 12*65536 - 1, "size_mismatch"},
		{"one_byte_fewer", 12*65536 + 1, "size_mismatch"},
		{"another_digest", 12 * 65536, "checksum_mismatch"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.plan, func(t *testing.T) {
			t.Parallel()
			host, _, _ := fileHostileStartNode(t, "file-hostile-030-"+tc.plan, "fileA", "", nil)
			receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
			adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
			source := filepath.Join(host.AccountHome(), "mismatch.bin")
			filePathCreateZeros(t, host, source, tc.size)
			from := adapter.Mark()
			offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
				"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
				"file_name": "mismatch.bin", "size": tc.size, "sha256": filePathSHA(t, host, source),
				"delivery": "channel", "media_type": "application/octet-stream",
				"path": source, "real_path": source, "source": source,
				"plan": tc.plan,
			})
			fileHostileWaitNotice(t, receiver, "offered", offerID)
			fileSendAccept(t, receiver, offerID)
			notice := fileHostileWaitNoticeMatch(t, receiver, offerID, 30*time.Second, tc.reason+" notice", func(obj map[string]any) bool {
				reason, _ := obj["reason"].(string)
				return reason == tc.reason
			})
			if got, _ := notice["warning"].(string); got != fileHostileReceiverWarning {
				t.Fatalf("the receiver's warning is %q, want %q", got, fileHostileReceiverWarning)
			}
			done := adapter.WaitPlanDone(t, from, "alpha", offerID, tc.plan, 30*time.Second)
			if eventString(done, "reason") != tc.reason {
				t.Fatalf("plan_done = %v, want %s", done, tc.reason)
			}
			if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
				t.Fatalf("the receiving directory holds %d entries, want 0", n)
			}
			harness.Eventually(t, harness.EventTimeout, "the Broker records file_content_mismatch and no token rejection", func() (bool, string) {
				events, detail := host.Oracle().Audit(t, time.Time{}, 0)
				if detail != nil {
					return false, detail.GetMessage()
				}
				var tokens, mismatches int
				for _, ev := range events {
					switch ev.GetEvent() {
					case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED:
						tokens++
					case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH:
						mismatches++
					}
				}
				if mismatches == 0 || tokens != 0 {
					return false, fmt.Sprintf("content_mismatch=%d token_rejected=%d", mismatches, tokens)
				}
				return true, ""
			})
		})
	}
	t.Run("sealed data record fails authentication", func(t *testing.T) {
		t.Parallel()
		const size = 1 << 20
		host, _, _ := fileHostileStartNode(t, "file-hostile-030-sealed", "fileA", "", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "sealed.bin", "size": size, "sha256": fileAgentZeroDigest(size),
			"delivery": "channel", "media_type": "application/octet-stream",
			"plan": "corrupt_sealed_data",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)
		notice := fileHostileWaitNoticeMatch(t, receiver, offerID, 30*time.Second, "checksum_mismatch notice", func(obj map[string]any) bool {
			event, _ := obj["event"].(string)
			reason, _ := obj["reason"].(string)
			return event == "failed" && reason == "checksum_mismatch"
		})
		if got, _ := notice["warning"].(string); got != fileHostileReceiverWarning {
			t.Fatalf("the receiver's warning is %q, want %q", got, fileHostileReceiverWarning)
		}
		result := adapter.WaitEvent(t, from, 30*time.Second, "sender result", func(ev map[string]any) bool {
			return eventOf(ev) == "result" && eventString(ev, "offer_id") == offerID &&
				eventString(ev, "outcome") == "failed" && eventString(ev, "reason") == "checksum_mismatch"
		})
		if !eventBool(result, "security_warning") {
			t.Fatalf("sender result = %v, want security_warning true", result)
		}
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "corrupt_sealed_data", 30*time.Second)
		if eventString(done, "outcome") != "failed" || eventString(done, "reason") != "checksum_mismatch" {
			t.Fatalf("plan_done = %v, want failed checksum_mismatch", done)
		}
		harness.Eventually(t, harness.EventTimeout, "the Broker records file_content_mismatch", func() (bool, string) {
			events, detail := host.Oracle().Audit(t, time.Time{}, 0)
			if detail != nil {
				return false, detail.GetMessage()
			}
			for _, ev := range events {
				if ev.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH {
					return true, ""
				}
			}
			return false, "no file_content_mismatch record yet"
		})
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
	})
	t.Run("relay alters one byte of the file-transfer connection", func(t *testing.T) {
		t.Parallel()
		// This is a connection-level case: the altered TLS byte fails the
		// handshake before any sealed record arrives, and the separate sealed
		// record subtest above checks the record authentication error.
		fileHostileRelayTamper(t)
	})
}

// fileHostileRelayTamper checks that a test relay altering one byte of a
// file-transfer connection makes a real receiving adapter fail connection_lost
// with no file or partial data left, and tells both agents.
func fileHostileRelayTamper(t *testing.T) {
	t.Helper()
	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net"), "relay1"}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	faultyAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  ":17444",
		Address: faultyAddr,
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	filePathStartBrokerWithEntry(t, hostA, "fileA", "", "files:\n  bandwidth: 1048576", harness.RelayEntry{Name: "faulty", Address: faultyAddr, APIKey: relayInfraFaultyKey, Register: true})
	filePathStartBrokerWithEntry(t, hostB, "fileB", "", "files:\n  bandwidth: 1048576", harness.RelayEntry{Name: "faulty", Address: faultyAddr, APIKey: relayInfraFaultyKey, Register: false})
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the faulty relay", func() (bool, string) {
		return faulty.Registered(t, relayInfraRendezvousID(t, faultyAddr, chatHostFingerprint(t, hostA))), "not registered"
	})
	c.BlockPair(t, "hostA", "hostB")
	filePathPairViaRelay(t, hostB, hostA, "fileB", "fileA")

	// The sender is on the dialing side of the pair, which opens the
	// file-transfer connection through the faulty relay. Alter one byte of its
	// later file-transfer connection.
	sender, _ := fileHostileRemoteAdapter(t, hostB, "alpha", "alpha")
	receiverWorkdir := hostA.Workspace(t, "plain", "", "")
	receiver, receiverOut := filePathAgent(t, hostA, "beta", receiverWorkdir, nil)
	faulty.Tamper(t, 10)

	const size = 1 << 20
	source := filepath.Join(hostB.AccountHome(), "tamper.bin")
	filePathCreateZeros(t, hostB, source, size)
	offerID := fileHostileOfferFromAdapter(t, sender, map[string]any{
		"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
		"file_name": "tamper.bin", "size": size, "sha256": filePathSHA(t, hostB, source),
		"delivery": "channel", "media_type": "application/octet-stream",
		"path": source, "real_path": source, "source": source,
		"plan": "channel_honest",
	})
	fileHostileWaitNotice(t, receiver, "offered", offerID)
	failCh := fileHostileWaitReasonAsync(receiver, offerID, "connection_lost", 30*time.Second)
	fileSendAccept(t, receiver, offerID)
	done := sender.WaitPlanDone(t, 0, "alpha", offerID, "channel_honest", 30*time.Second)
	if eventString(done, "reason") != "connection_lost" {
		t.Fatalf("plan_done = %v, want connection_lost", done)
	}
	select {
	case got := <-failCh:
		if got.err != nil {
			t.Fatalf("receiver failure notice: %v", got.err)
		}
		if reason, _ := got.object["reason"].(string); reason != "connection_lost" {
			t.Fatalf("receiver failure reason is %q, want connection_lost", reason)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the receiver received no connection_lost notice within 30s")
	}
	if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
		t.Fatalf("the receiving directory holds %d entries, want 0", n)
	}
}

// TestREQFileTransfer108_BadPiece checks that a piece of one byte or an empty
// piece makes B end the transfer with protocol_error and leaves no file.
func TestREQFileTransfer108_BadPiece(t *testing.T) {
	t.Parallel()
	for _, plan := range []string{"pieces_of_one", "empty_piece"} {
		plan := plan
		t.Run(plan, func(t *testing.T) {
			t.Parallel()
			host, _, _ := fileHostileStartNode(t, "file-hostile-108-"+plan, "fileA", "", nil)
			receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
			adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
			from := adapter.Mark()
			offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
				"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
				"file_name": "pieces.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
				"delivery": "channel", "media_type": "application/octet-stream", "plan": plan,
			})
			fileHostileWaitNotice(t, receiver, "offered", offerID)
			fileSendAccept(t, receiver, offerID)
			fileHostileWaitNoticeMatch(t, receiver, offerID, 30*time.Second, "protocol_error notice", func(obj map[string]any) bool {
				reason, _ := obj["reason"].(string)
				return reason == "protocol_error"
			})
			done := adapter.WaitPlanDone(t, from, "alpha", offerID, plan, 30*time.Second)
			if eventString(done, "reason") != "protocol_error" {
				t.Fatalf("plan_done = %v, want protocol_error", done)
			}
			if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
				t.Fatalf("the receiving directory holds %d entries, want 0", n)
			}
		})
	}
}

// TestREQFileTransfer109_ContentPastSize checks that content past the offered
// size is refused: inline content with invalid_argument by the Broker and on a
// file-transfer connection with size_mismatch, leaving no file either way.
func TestREQFileTransfer109_ContentPastSize(t *testing.T) {
	t.Parallel()
	t.Run("inline", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-109-inline", "fileA", "", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		data := []byte("one byte more\n")
		source := filepath.Join(host.AccountHome(), "past-inline.txt")
		fileSendWrite(t, host, source, data, 0o644)
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "past-inline.txt", "size": len(data), "sha256": fileAgentDigest(data),
			"delivery": "inline", "media_type": "text/plain", "source": source,
			"plan": "inline_plus_one",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "inline_plus_one", fileAgentBound)
		if eventString(done, "outcome") != "failed" || eventString(done, "reason") != "invalid_argument" {
			t.Fatalf("plan_done = %v, want failed invalid_argument", done)
		}
		content := fileHostileAdapterEvents(adapter, "content_sent", offerID)
		if len(content) != 1 {
			t.Fatalf("content_sent events = %d, want 1", len(content))
		}
		if eventBool(content[0], "ok") || eventString(content[0], "code") != "invalid_argument" {
			t.Fatalf("content_sent = %v, want an invalid_argument refusal", content[0])
		}
		harness.Eventually(t, harness.EventTimeout, "the Broker records file_transfer_refused for the inline content", func() (bool, string) {
			events, detail := host.Oracle().Audit(t, time.Time{}, 0)
			if detail != nil {
				return false, detail.GetMessage()
			}
			for _, ev := range events {
				if ev.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED {
					continue
				}
				d := ev.GetDetail()
				if strings.Contains(d, offerID) && strings.Contains(d, "invalid_argument") {
					if !fileHostileAuditNamesMember(d, "raw") {
						t.Fatalf("audit detail %q does not name raw", d)
					}
					return true, ""
				}
			}
			return false, "no matching record yet"
		})
		harness.Eventually(t, 10*time.Second, "B's receiving directory holds nothing after the refused content", func() (bool, string) {
			if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
				return false, fmt.Sprintf("%d entries", n)
			}
			return true, ""
		})
		for _, frame := range receiver.Fake().Frames() {
			if frame.FromName != envelope.FileNoticeSender {
				continue
			}
			_, object := fileSendParseNotice(t, frame.Content)
			if event, _ := object["event"].(string); event == "received" {
				t.Fatalf("B's adapter received the inline content: %v", object)
			}
		}
	})
	t.Run("connection", func(t *testing.T) {
		t.Parallel()
		const size = 4 << 20
		host, _, _ := fileHostileStartNode(t, "file-hostile-109-connection", "fileA", "", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "past.bin", "size": size, "sha256": fileAgentZeroDigest(size),
			"delivery": "channel", "media_type": "application/octet-stream", "plan": "one_past_size",
			"options": map[string]any{"pause_before_extra": true},
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)
		adapter.WaitEvent(t, from, 30*time.Second, "the plan pauses before the extra block", func(ev map[string]any) bool {
			return eventOf(ev) == "plan_paused" && eventString(ev, "offer_id") == offerID
		})
		// The sender waits for the receiver's full-size Ack before sending the
		// extra block, so the part file is a deterministic observation of the
		// partial data rather than a sample.
		dir := filepath.Join(receiverWorkdir, ".peers-received")
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("listing the receiving directory at the pause: %v", err)
		}
		var partSize int64
		var partSeen bool
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".peers-part-") {
				info, err := entry.Info()
				if err != nil {
					t.Fatalf("reading the part file: %v", err)
				}
				partSize = info.Size()
				partSeen = true
			}
		}
		if !partSeen || partSize <= 0 || partSize > size {
			t.Fatalf("at the pause the receiving directory holds part=%v size=%d, want a non-zero part of at most the offered %d", partSeen, partSize, size)
		}
		releaseFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "release", "agent": "alpha", "offer_id": offerID})
		adapter.WaitEvent(t, releaseFrom, fileAgentBound, "plan released", func(ev map[string]any) bool {
			return eventOf(ev) == "plan_released" && eventString(ev, "offer_id") == offerID && eventBool(ev, "ok")
		})
		fileHostileWaitNoticeMatch(t, receiver, offerID, 30*time.Second, "size_mismatch notice", func(obj map[string]any) bool {
			reason, _ := obj["reason"].(string)
			return reason == "size_mismatch"
		})
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "one_past_size", 30*time.Second)
		if eventString(done, "reason") != "size_mismatch" {
			t.Fatalf("plan_done = %v, want size_mismatch", done)
		}
		harness.Eventually(t, 10*time.Second, "the receiving directory is empty after the failure", func() (bool, string) {
			if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
				return false, fmt.Sprintf("%d entries", n)
			}
			return true, ""
		})
	})
}

// TestREQFileTransfer110_BadAcks checks the four receiving-adapter acknowledgement
// faults: A's transfer fails with protocol_error in each case.
func TestREQFileTransfer110_BadAcks(t *testing.T) {
	t.Parallel()
	for _, plan := range []string{"ack_unsent", "ack_regress", "ack_every_piece", "ack_resume0_after_8mib"} {
		plan := plan
		t.Run(plan, func(t *testing.T) {
			t.Parallel()
			extraConfig := ""
			if plan == "ack_unsent" {
				extraConfig = "files:\n  bandwidth: 65536"
			}
			host, _, _ := fileHostileStartNode(t, "file-hostile-110-"+plan, "fileA", extraConfig, nil)
			sender, _, _ := fileSendSender(t, host, "alpha", nil)
			adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
			source := filepath.Join(host.AccountHome(), "acks.bin")
			const size = 32 << 20
			filePathCreateZeros(t, host, source, size)
			from := adapter.Mark()
			offer := filePathSend(t, sender, betaAddress, source)
			adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
			failCh := filePathWaitNoticeAsync(sender, "failed", 90*time.Second)
			acceptFrom := adapter.Mark()
			acceptCmd := map[string]any{
				"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": plan,
			}
			if plan == "ack_unsent" {
				acceptCmd["options"] = map[string]any{"ack_offset": 1 << 20}
			}
			adapter.Send(t, acceptCmd)
			adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
				return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
			})
			var got filePathNoticeArrival
			select {
			case got = <-failCh:
			case <-time.After(90 * time.Second):
				t.Fatalf("%s: the sender received no failure notice within 90s", plan)
			}
			if got.err != nil {
				t.Fatalf("%s: sender failure notice: %v", plan, got.err)
			}
			if reason, _ := got.object["reason"].(string); reason != "protocol_error" {
				t.Fatalf("%s: the sender's failure reason is %q, want protocol_error", plan, reason)
			}
			if id := filePathOfferID(t, got.object); id != offer.OfferID {
				t.Fatalf("%s: failure notice names offer %q, want %q", plan, id, offer.OfferID)
			}
			done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, plan, 30*time.Second)
			if eventString(done, "reason") != "protocol_error" {
				t.Fatalf("%s: plan_done = %v, want protocol_error", plan, done)
			}
		})
	}
}

// TestREQFileTransfer039_RelayedTypeMismatch checks that an established paired
// identity dialing through a relay with the wrong declared connection type is
// closed by the target Broker, which records file_transfer_refused: a
// file-purpose dial that begins with a link Hello, and a link-purpose dial
// that begins with KindDataOpen.
func TestREQFileTransfer039_RelayedTypeMismatch(t *testing.T) {
	t.Parallel()
	p := filePathRelayPairUp(t, "", "", "", "b")
	keyDialer := filePathRelayUser(t, p.relay, "dialer")
	filePathRelayWait(t, p.relay, 3, false)

	idDir := filepath.Join(p.b.AccountHome(), ".peers")
	keyPEM := p.b.ReadFile(t, filepath.Join(idDir, "identity.key"))
	certPEM := p.b.ReadFile(t, filepath.Join(idDir, "identity.crt"))
	certBlock, _ := pem.Decode(certPEM)
	if certBlock == nil {
		t.Fatal("hostB identity.crt is not PEM")
	}
	leaf, err := x509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		t.Fatalf("parsing hostB identity.crt: %v", err)
	}
	sum := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
	if got := hex.EncodeToString(sum[:]); got != p.fpB {
		t.Fatalf("hostB identity.crt fingerprint is %s, want the paired fingerprint %s", got, p.fpB)
	}
	targetID := relayInfraRendezvousID(t, p.relay.Address(), p.fpA)

	cases := []struct {
		name       string
		purpose    string
		firstFrame string
	}{
		{"file purpose begins with link Hello", "file", "hello"},
		{"link purpose begins with KindDataOpen", "link", "data_open"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			mismatchCount := func() (uint64, string) {
				events, detail := p.a.Oracle().Audit(t, time.Time{}, 0)
				if detail != nil {
					return 0, detail.GetMessage()
				}
				var total uint64
				for _, event := range events {
					if event.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED {
						continue
					}
					if hex.EncodeToString(event.GetPeer().GetFingerprint()) != p.fpB {
						continue
					}
					if event.GetDetail() != "connection_type_mismatch" {
						continue
					}
					n := event.GetCount()
					if n == 0 {
						n = 1
					}
					total += n
				}
				return total, ""
			}
			before, state := mismatchCount()
			if state != "" {
				t.Fatalf("reading the audit log: %s", state)
			}
			dialAt := time.Now()
			p.c.RelayDialerStart(t, "hostB", harness.RelayDialerSpec{
				Relay:      p.relay.Address(),
				APIKey:     keyDialer,
				ID:         targetID,
				Mode:       "hello",
				Timeout:    20 * time.Second,
				KeyPEM:     keyPEM,
				CertPEM:    certPEM,
				Purpose:    tc.purpose,
				FirstFrame: tc.firstFrame,
				OfferID:    "39393939-3939-4393-8393-393939393939",
			})
			var status harness.RelayDialerStatus
			harness.Eventually(t, 25*time.Second, "the test dialer finishes", func() (bool, string) {
				status = p.c.RelayDialerStatus(t, "hostB")
				return status.Done, "dialer not done"
			})
			if elapsed := time.Since(dialAt); elapsed >= 10*time.Second {
				t.Fatalf("the dialer finished after %s, want the target to close the connection well before the 20s timeout: %q", elapsed, status.Error)
			}
			if status.Reject != "" {
				t.Fatalf("the target answered Reject %q, want a close", status.Reject)
			}
			if !strings.Contains(status.Error, "connection closed after first frame") {
				t.Fatalf("dialer result error = %q, want the target to close the connection", status.Error)
			}
			p.c.RelayDialerStop(t, "hostB")

			harness.Eventually(t, harness.EventTimeout, "the target records file_transfer_refused", func() (bool, string) {
				got, state := mismatchCount()
				if state != "" {
					return false, state
				}
				if got <= before {
					return false, fmt.Sprintf("mismatch records %d, want more than the baseline %d", got, before)
				}
				return true, ""
			})
		})
	}
}

// TestREQFileTransfer117_DialerNeverOpens checks that a peer Broker that is the
// dialer of its pair never opens a file-transfer connection: B's adapter's
// request is answered peer_unreachable between link.dial_timeout plus 10 and
// plus 15 seconds after it was made, and B's adapter requests again.
func TestREQFileTransfer117_DialerNeverOpens(t *testing.T) {
	t.Parallel()
	host, listen, _ := fileHostileStartNode(t, "file-hostile-117", "fileB", "", nil)
	adapter, betaAddr := fileHostileAdapter(t, host, "beta", "beta")
	betaName, betaRef, _ := chatSplitAddress(betaAddr)
	observer, _ := fileSendWorker(t, host, "observer", host.Workspace(t, "plain", "", ""), nil)
	f, _ := fileHostilePairPeer(t, host, listen)
	fileHostilePublish(t, observer, f, fileSendTopic, "alpha", "abcdef")

	const offerID = "11711711-7117-4117-8117-117117117117"
	from := adapter.Mark()
	sent := fileHostileSendFile(t, f, "alpha", "abcdef", betaName, betaRef,
		fileHostileChannelOffer(offerID, "never.bin", 1<<20, fileAgentDigest([]byte("x"))))
	fileHostileReqOutcome(t, sent, true, "")
	adapter.WaitOffer(t, from, "beta", offerID, fileAgentBound)
	acceptFrom := adapter.Mark()
	adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offerID, "plan": "no_start"})
	adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
		return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
	})
	// Wait for a second request after an unreachable answer.
	deadline := time.Now().Add(50 * time.Second)
	var requested, ended []int64
	var endError string
	for {
		requested, ended = nil, nil
		endError = ""
		for _, raw := range adapter.chat.Lines()[from:] {
			var ev map[string]any
			if json.Unmarshal([]byte(raw), &ev) != nil || eventString(ev, "offer_id") != offerID {
				continue
			}
			switch eventOf(ev) {
			case "stream_requested":
				requested = append(requested, int64(eventNumber(ev, "at_ms")))
			case "stream_ended":
				ended = append(ended, int64(eventNumber(ev, "at_ms")))
				if endError == "" {
					endError = eventString(ev, "stream_error")
				}
			}
		}
		if len(requested) >= 2 && len(ended) >= 1 {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("requests = %v ends = %v error %q, want a second request after an unreachable answer within 50s", requested, ended, endError)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !strings.Contains(endError, "peer_unreachable") {
		t.Fatalf("the first request's stream_error is %q, want peer_unreachable", endError)
	}
	low := harness.FastDialTimeout + 10*time.Second
	high := harness.FastDialTimeout + 15*time.Second
	if d := time.Duration(ended[0]-requested[0]) * time.Millisecond; d < low || d > high {
		t.Fatalf("the request was answered after %s, want between %s and %s", d, low, high)
	}
	if requested[1] < ended[0] {
		t.Fatalf("the second request at %d ms came before the first answer at %d ms", requested[1], ended[0])
	}
}

// fileHostileWaitReasonAsync waits for the next file-transfer notice of s
// whose event is failed, expired or cancelled and whose reason is reason,
// naming offerID, and sends its arrival on the returned channel.
func fileHostileWaitReasonAsync(s *harness.Session, offerID, reason string, bound time.Duration) chan filePathNoticeArrival {
	ch := make(chan filePathNoticeArrival, 1)
	go func() {
		deadline := time.Now().Add(bound)
		for {
			left := time.Until(deadline)
			if left <= 0 {
				ch <- filePathNoticeArrival{err: fmt.Errorf("no %q failure notice within %s", reason, bound)}
				return
			}
			frame, ok := s.Fake().WaitFrame(left)
			if !ok {
				ch <- filePathNoticeArrival{err: fmt.Errorf("no %q failure notice within %s", reason, bound)}
				return
			}
			at := time.Now()
			if frame.FromName != envelope.FileNoticeSender {
				continue
			}
			object, err := filePathParseNotice(frame.Content)
			if err != nil {
				ch <- filePathNoticeArrival{at: at, err: err}
				return
			}
			event, _ := object["event"].(string)
			if event != "failed" && event != "expired" && event != "cancelled" {
				continue
			}
			id, _ := object["offer_id"].(string)
			if offerID != "" && id != offerID {
				continue
			}
			gotReason, _ := object["reason"].(string)
			if gotReason != reason {
				continue
			}
			ch <- filePathNoticeArrival{object: object, at: at}
			return
		}
	}()
	return ch
}

// TestREQFileTransfer106_ReceiverNoConnection checks that a receiving adapter
// that accepts and opens no connection, or answers no connection's start, makes
// A fail expired 60 to 70 seconds after the accept.
func TestREQFileTransfer106_ReceiverNoConnection(t *testing.T) {
	t.Parallel()
	for _, plan := range []string{"no_open", "no_start"} {
		plan := plan
		t.Run(plan, func(t *testing.T) {
			t.Parallel()
			host, _, _ := fileHostileStartNode(t, "file-hostile-106-"+plan, "fileA", "files:\n  resume_window: 1m\n  stall_timeout: 10m", nil)
			sender, _, _ := fileSendSender(t, host, "alpha", nil)
			adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
			source := filepath.Join(host.AccountHome(), "expire.bin")
			filePathCreateZeros(t, host, source, 1<<20)
			from := adapter.Mark()
			offer := filePathSend(t, sender, betaAddress, source)
			adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
			failCh := fileHostileWaitReasonAsync(sender, offer.OfferID, "expired", 90*time.Second)
			acceptAt := time.Now()
			acceptFrom := adapter.Mark()
			adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": plan})
			adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
				return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
			})
			var got filePathNoticeArrival
			select {
			case got = <-failCh:
			case <-time.After(90 * time.Second):
				t.Fatalf("%s: the sender received no expired notice within 90s", plan)
			}
			if got.err != nil {
				t.Fatalf("%s: sender failure notice: %v", plan, got.err)
			}
			if id := filePathOfferID(t, got.object); id != offer.OfferID {
				t.Fatalf("%s: notice names offer %q, want %q", plan, id, offer.OfferID)
			}
			if elapsed := got.at.Sub(acceptAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
				t.Fatalf("%s: the sender failed %s after the accept, want between 60 and 70 seconds", plan, elapsed)
			}
		})
	}
}

// TestREQFileTransfer107_StartNotAnswered checks that A closes each connection
// on which the receiving adapter takes Start and answers nothing 30 to 35
// seconds after starting it, and then opens another.
func TestREQFileTransfer107_StartNotAnswered(t *testing.T) {
	t.Parallel()
	host, _, _ := fileHostileStartNode(t, "file-hostile-107", "fileA", "", nil)
	sender, _, _ := fileSendSender(t, host, "alpha", nil)
	adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
	source := filepath.Join(host.AccountHome(), "nostart.bin")
	filePathCreateZeros(t, host, source, 1<<20)
	from := adapter.Mark()
	offer := filePathSend(t, sender, betaAddress, source)
	adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
	adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": "no_start"})

	// Wait for two connections to be started and closed.
	adapter.WaitEvent(t, from, 90*time.Second, "two closed connections", func(map[string]any) bool {
		count := 0
		for _, ev := range fileHostileAdapterEvents(adapter, "stream_ended", offer.OfferID) {
			if eventString(ev, "plan") == "no_start" {
				count++
			}
		}
		return count >= 2
	})
	var starts, ends []int64
	seenEnd := map[int]bool{}
	for _, ev := range adapter.chat.Lines() {
		var parsed map[string]any
		if json.Unmarshal([]byte(ev), &parsed) != nil {
			continue
		}
		if eventString(parsed, "offer_id") != offer.OfferID || eventString(parsed, "plan") != "no_start" {
			continue
		}
		switch eventOf(parsed) {
		case "start_received":
			starts = append(starts, int64(eventNumber(parsed, "at_ms")))
		case "stream_ended":
			ends = append(ends, int64(eventNumber(parsed, "at_ms")))
			seenEnd[len(ends)] = true
		}
	}
	if len(starts) < 2 || len(ends) < 2 {
		t.Fatalf("starts = %d ends = %d, want at least 2 each", len(starts), len(ends))
	}
	// A's ReadyTimeout starts when A sends Start, before the adapter records
	// start_received, and both adapter timestamps are truncated to
	// milliseconds, so the interval may fall slightly under 30 seconds by the
	// delivery delay of Start.
	const startDeliverySlack = 250 * time.Millisecond
	low, high := 30*time.Second-startDeliverySlack, 35*time.Second
	for i := 0; i < 2; i++ {
		d := time.Duration(ends[i]-starts[i]) * time.Millisecond
		if d < low || d > high {
			t.Fatalf("connection %d was closed after %s, want between %s and %s", i+1, d, low, high)
		}
	}
	sender.Call(t, "cancel_transfer", map[string]any{"offer_id": offer.OfferID}).MustOK(t)
}

// TestREQFileTransfer033_TokenExpiry checks that a receive token expires
// resume_window after the accept when the sending adapter sends nothing, and
// that token-less connections do not delay the expiry.
func TestREQFileTransfer033_TokenExpiry(t *testing.T) {
	t.Parallel()
	t.Run("nothing_after_accept", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-033-nothing", "fileA", "files:\n  resume_window: 1m\n  stall_timeout: 10m", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		const size = 1 << 20
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "never.bin", "size": size, "sha256": fileAgentZeroDigest(size),
			"delivery": "channel", "media_type": "application/octet-stream",
			"plan": "nothing_after_accept",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		failCh := fileHostileWaitReasonAsync(receiver, offerID, "expired", 90*time.Second)
		acceptAt := time.Now()
		fileSendAccept(t, receiver, offerID)
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "nothing_after_accept", 90*time.Second)
		if eventString(done, "outcome") != "expired" || eventString(done, "reason") != "expired" {
			t.Fatalf("plan_done = %v, want expired", done)
		}
		if elapsed := time.UnixMilli(int64(eventNumber(done, "at_unix_ms"))).Sub(acceptAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
			t.Fatalf("the sender expired %s after the accept, want between 60 and 70 seconds", elapsed)
		}
		openFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "open_transfer", "agent": "alpha", "offer_id": offerID, "peer": receiverOut.SelfUniqueAddress})
		opened := adapter.WaitEvent(t, openFrom, fileAgentBound, "open_transfer after expiry", func(ev map[string]any) bool {
			return eventOf(ev) == "open_transfer_result" && eventString(ev, "offer_id") == offerID
		})
		if eventBool(opened, "ok") || eventString(opened, "code") != "refused" {
			t.Fatalf("after expiry the Broker accepted a Transfer open: %v", opened)
		}
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("receiver failure notice: %v", got.err)
			}
			if elapsed := got.at.Sub(acceptAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
				t.Fatalf("the transfer expired %s after the accept, want between 60 and 70 seconds", elapsed)
			}
		case <-time.After(90 * time.Second):
			t.Fatal("the receiver received no expired notice within 90s")
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
	})

	t.Run("token_less_connections", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-033-tokenless", "fileA", "files:\n  resume_window: 1m\n  stall_timeout: 10m", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "tokenless.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
			"delivery": "channel", "media_type": "application/octet-stream",
			"plan": "connection_every_20s_no_token",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		failCh := fileHostileWaitReasonAsync(receiver, offerID, "expired", 90*time.Second)
		acceptAt := time.Now()
		fileSendAccept(t, receiver, offerID)
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "connection_every_20s_no_token", 90*time.Second)
		if eventString(done, "outcome") != "expired" || eventString(done, "reason") != "expired" {
			t.Fatalf("plan_done = %v, want expired", done)
		}
		if elapsed := time.UnixMilli(int64(eventNumber(done, "at_unix_ms"))).Sub(acceptAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
			t.Fatalf("the sender expired %s after the accept, want between 60 and 70 seconds", elapsed)
		}
		openFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "open_transfer", "agent": "alpha", "offer_id": offerID, "peer": receiverOut.SelfUniqueAddress})
		opened := adapter.WaitEvent(t, openFrom, fileAgentBound, "open_transfer after expiry", func(ev map[string]any) bool {
			return eventOf(ev) == "open_transfer_result" && eventString(ev, "offer_id") == offerID
		})
		if eventBool(opened, "ok") || eventString(opened, "code") != "refused" {
			t.Fatalf("after expiry the Broker accepted a Transfer open: %v", opened)
		}
		if connections := int(eventNumber(done, "connections")); connections < 1 {
			t.Fatalf("plan_done recorded %d token-less connections, want at least 1", connections)
		}
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("receiver failure notice: %v", got.err)
			}
			if elapsed := got.at.Sub(acceptAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
				t.Fatalf("the transfer expired %s after the accept, want between 60 and 70 seconds", elapsed)
			}
		case <-time.After(90 * time.Second):
			t.Fatal("the receiver received no expired notice within 90s")
		}
		for _, ev := range fileHostileAdapterEvents(adapter, "stream_opened", offerID) {
			if eventString(ev, "stream_path") == "" {
				t.Fatalf("stream_opened event = %v", ev)
			}
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
	})
}

// TestREQFileTransfer103_StallTimeout checks that a transfer with an open
// connection on which no verified progress happens fails connection_lost 60 to
// 70 seconds after the last verified byte, in both roles.
func TestREQFileTransfer103_StallTimeout(t *testing.T) {
	t.Parallel()
	t.Run("sender stalls", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-103-send", "fileA", "files:\n  stall_timeout: 1m\n  resume_window: 10m", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		const size = 2 << 20
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "stall.bin", "size": size, "sha256": fileAgentZeroDigest(size),
			"delivery": "channel", "media_type": "application/octet-stream",
			"plan": "stall_1mib",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		failCh := fileHostileWaitReasonAsync(receiver, offerID, "connection_lost", 90*time.Second)
		fileSendAccept(t, receiver, offerID)
		// stream_opened precedes the data, so it is at or before the last
		// verified byte that starts the receiver's stall timer.
		opened := adapter.WaitEvent(t, from, fileAgentBound, "the sender opens the file-transfer connection", func(ev map[string]any) bool {
			return eventOf(ev) == "stream_opened" && eventString(ev, "offer_id") == offerID
		})
		openedAt := time.UnixMilli(int64(eventNumber(opened, "at_unix_ms")))
		harness.Eventually(t, 15*time.Second, "the receiver writes a non-zero part file before the stall", func() (bool, string) {
			entries, err := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received"))
			if err != nil {
				return false, err.Error()
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), ".peers-part-") {
					info, err := entry.Info()
					if err != nil {
						return false, err.Error()
					}
					if info.Size() > 0 && info.Size() <= size {
						return true, ""
					}
					return false, fmt.Sprintf("part file size %d, want 1..%d", info.Size(), size)
				}
			}
			return false, fmt.Sprintf("%d entries, no part file", len(entries))
		})
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "stall_1mib", 90*time.Second)
		if eventString(done, "reason") != "connection_lost" {
			t.Fatalf("plan_done = %v, want connection_lost", done)
		}
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("receiver failure notice: %v", got.err)
			}
			if elapsed := got.at.Sub(openedAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
				t.Fatalf("the receiver failed %s after the last verified byte, want between 60 and 70 seconds", elapsed)
			}
		case <-time.After(90 * time.Second):
			t.Fatal("the receiver received no connection_lost notice within 90s")
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
	})

	t.Run("receiver stops acknowledging", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-103-recv", "fileA", "files:\n  stall_timeout: 1m\n  resume_window: 10m", nil)
		sender, _, _ := fileSendSender(t, host, "alpha", nil)
		adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
		source := filepath.Join(host.AccountHome(), "noack.bin")
		filePathCreateZeros(t, host, source, 4<<20)
		from := adapter.Mark()
		offer := filePathSend(t, sender, betaAddress, source)
		adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
		failCh := fileHostileWaitReasonAsync(sender, offer.OfferID, "connection_lost", 90*time.Second)
		acceptAt := time.Now()
		acceptFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": "stop_ack"})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
			return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
		})
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("sender failure notice: %v", got.err)
			}
			if elapsed := got.at.Sub(acceptAt); elapsed < 60*time.Second || elapsed > 70*time.Second {
				t.Fatalf("the sender failed %s after the accept, want between 60 and 70 seconds", elapsed)
			}
		case <-time.After(90 * time.Second):
			t.Fatal("the sender received no connection_lost notice within 90s")
		}
		done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, "stop_ack", 10*time.Second)
		if eventString(done, "reason") != "connection_lost" {
			t.Fatalf("plan_done = %v, want connection_lost", done)
		}
	})
}

// TestREQFileTransfer105_TotalBound checks that a 6400 KiB transfer moving at
// 8 KiB per second fails connection_lost between 160 and 170 seconds after the
// accept, in both roles.
func TestREQFileTransfer105_TotalBound(t *testing.T) {
	t.Parallel()
	const size = 6400 * 1024
	t.Run("sender at 8 KiB per second", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-105-send", "fileA", "files:\n  resume_window: 1m\n  stall_timeout: 10m", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
		adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
		from := adapter.Mark()
		offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
			"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
			"file_name": "slow.bin", "size": size, "sha256": fileAgentZeroDigest(size),
			"delivery": "channel", "media_type": "application/octet-stream",
			"plan": "rate_8kib",
		})
		fileHostileWaitNotice(t, receiver, "offered", offerID)
		failCh := fileHostileWaitReasonAsync(receiver, offerID, "connection_lost", 200*time.Second)
		acceptAt := time.Now()
		fileSendAccept(t, receiver, offerID)
		done := adapter.WaitPlanDone(t, from, "alpha", offerID, "rate_8kib", 200*time.Second)
		if eventString(done, "reason") != "connection_lost" {
			t.Fatalf("plan_done = %v, want connection_lost", done)
		}
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("receiver failure notice: %v", got.err)
			}
			if elapsed := got.at.Sub(acceptAt); elapsed < 160*time.Second || elapsed > 170*time.Second {
				t.Fatalf("the receiver failed %s after the accept, want between 160 and 170 seconds", elapsed)
			}
		case <-time.After(200 * time.Second):
			t.Fatal("the receiver received no connection_lost notice within 200s")
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
	})

	t.Run("receiver at 8 KiB per second", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-105-recv", "fileA", "files:\n  resume_window: 1m\n  stall_timeout: 10m", nil)
		sender, _, _ := fileSendSender(t, host, "alpha", nil)
		adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
		source := filepath.Join(host.AccountHome(), "slow.bin")
		filePathCreateZeros(t, host, source, size)
		from := adapter.Mark()
		offer := filePathSend(t, sender, betaAddress, source)
		adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
		failCh := fileHostileWaitReasonAsync(sender, offer.OfferID, "connection_lost", 200*time.Second)
		acceptAt := time.Now()
		acceptFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": "slow_8kib"})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
			return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
		})
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("sender failure notice: %v", got.err)
			}
			if elapsed := got.at.Sub(acceptAt); elapsed < 160*time.Second || elapsed > 170*time.Second {
				t.Fatalf("the sender failed %s after the accept, want between 160 and 170 seconds", elapsed)
			}
		case <-time.After(200 * time.Second):
			t.Fatal("the sender received no connection_lost notice within 200s")
		}
		done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, "slow_8kib", 10*time.Second)
		if eventString(done, "reason") != "connection_lost" {
			t.Fatalf("plan_done = %v, want connection_lost", done)
		}
	})
}

// TestREQFileTransfer119_AckInterval checks that a sending adapter that sends a
// 2 MiB file in 64 KiB pieces every 8 seconds sees an acknowledgement within
// 11 seconds of each piece's arrival, and a last acknowledgement covering
// 2 MiB.
func TestREQFileTransfer119_AckInterval(t *testing.T) {
	t.Parallel()
	const size = 2 << 20
	host, _, _ := fileHostileStartNode(t, "file-hostile-119", "fileA", "", nil)
	receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
	adapter, _ := fileHostileAdapter(t, host, "alpha", "alpha")
	source := filepath.Join(host.AccountHome(), "acks-paced.bin")
	filePathCreateZeros(t, host, source, size)
	from := adapter.Mark()
	offerID := fileHostileOfferFromAdapter(t, adapter, map[string]any{
		"agent": "alpha", "to": receiverOut.SelfUniqueAddress,
		"file_name": "acks-paced.bin", "size": size, "sha256": filePathSHA(t, host, source),
		"delivery": "channel", "media_type": "application/octet-stream",
		"path": source, "real_path": source, "source": source,
		"plan": "pieces_64k_every_8s",
	})
	fileHostileWaitNotice(t, receiver, "offered", offerID)
	fileSendAccept(t, receiver, offerID)
	done := adapter.WaitPlanDone(t, from, "alpha", offerID, "pieces_64k_every_8s", 320*time.Second)
	if eventString(done, "outcome") != "completed" {
		t.Fatalf("plan_done = %v, want completed", done)
	}
	type timed struct {
		atMs int64
		off  uint64
	}
	var pieces, acks []timed
	for _, raw := range adapter.chat.Lines() {
		var ev map[string]any
		if json.Unmarshal([]byte(raw), &ev) != nil || eventString(ev, "offer_id") != offerID {
			continue
		}
		entry := timed{atMs: int64(eventNumber(ev, "at_ms")), off: uint64(eventNumber(ev, "offset"))}
		switch eventOf(ev) {
		case "piece_sent":
			pieces = append(pieces, entry)
		case "ack":
			acks = append(acks, entry)
		}
	}
	if len(pieces) != 32 {
		t.Fatalf("the adapter sent %d pieces, want 32", len(pieces))
	}
	for _, piece := range pieces {
		next := int64(-1)
		for _, ack := range acks {
			if ack.atMs >= piece.atMs {
				next = ack.atMs
				break
			}
		}
		if next < 0 {
			t.Fatalf("no acknowledgement followed the piece at offset %d (time %d)", piece.off, piece.atMs)
		}
		if gap := time.Duration(next-piece.atMs) * time.Millisecond; gap > 11*time.Second {
			t.Fatalf("the acknowledgement after piece offset %d arrived after %s, want within 11s", piece.off, gap)
		}
	}
	var lastAck uint64
	for _, ack := range acks {
		if ack.off > lastAck {
			lastAck = ack.off
		}
	}
	if lastAck != size {
		t.Fatalf("the last acknowledgement covers %d bytes, want %d", lastAck, size)
	}
	if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 1 {
		t.Fatalf("the receiving directory holds %d entries, want 1", n)
	}
}

// fileHostileIdlePlan checks that an idle_after_start connection is closed
// between 120 and 130 seconds after its last record on both agents.
func fileHostileIdlePlan(t *testing.T, senderAgent *fileAgent, senderKey string, receiverAgent *fileAgent, receiverKey, senderOfferID string, senderFrom, receiverFrom int, bound time.Duration) {
	t.Helper()
	// Wait for both plans to finish: each side's local Broker closed its own
	// side of the connection, so each side must end with connection_lost.
	senderDone := senderAgent.WaitPlanDone(t, senderFrom, senderKey, senderOfferID, "idle_after_start", bound)
	receiverDone := receiverAgent.WaitPlanDone(t, receiverFrom, receiverKey, senderOfferID, "idle_after_start", bound)
	for _, sideDone := range []struct {
		name string
		done map[string]any
	}{{"sender", senderDone}, {"receiver", receiverDone}} {
		if eventString(sideDone.done, "outcome") != "failed" || eventString(sideDone.done, "reason") != "connection_lost" {
			t.Fatalf("%s plan_done = %v, want failed connection_lost", sideDone.name, sideDone.done)
		}
	}
	for _, side := range []struct {
		name string
		fa   *fileAgent
		key  string
		from int
	}{
		{"sender", senderAgent, senderKey, senderFrom},
		{"receiver", receiverAgent, receiverKey, receiverFrom},
	} {
		// stream_opened is emitted before Start and Ready, at or before the
		// Broker's last-record time, so forwarding latency cannot make a
		// correct 120-second close appear early.
		var opened, ended int64 = -1, -1
		for _, raw := range side.fa.chat.Lines()[side.from:] {
			var ev map[string]any
			if json.Unmarshal([]byte(raw), &ev) != nil {
				continue
			}
			if eventString(ev, "agent") != side.key || eventString(ev, "offer_id") != senderOfferID {
				continue
			}
			at := int64(eventNumber(ev, "at_ms"))
			switch eventOf(ev) {
			case "stream_opened":
				if opened < 0 {
					opened = at
				}
			case "stream_ended":
				if ended < 0 {
					ended = at
				}
			}
		}
		if opened < 0 || ended < 0 {
			t.Fatalf("%s: stream_opened=%d stream_ended=%d missing", side.name, opened, ended)
		}
		d := time.Duration(ended-opened) * time.Millisecond
		if d < 120*time.Second || d > 130*time.Second {
			t.Fatalf("%s: the connection closed %s after opening, want between 120 and 130 seconds", side.name, d)
		}
	}
}

// TestREQFileTransfer118_IdleClose checks that a Broker closes a file-transfer
// connection over which nothing passed for 120 seconds, direct, relayed and
// local, 120 to 130 seconds after the last record.
func TestREQFileTransfer118_IdleClose(t *testing.T) {
	t.Parallel()
	const config = "files:\n  stall_timeout: 10m\n  resume_window: 10m"
	t.Run("direct", func(t *testing.T) {
		t.Parallel()
		a, b, _, _, _, _ := fileHostilePairedHosts(t, config, config, nil, nil)
		sender, _ := fileHostileAdapter(t, a, "alpha", "alpha")
		receiver, receiverAddr := fileHostileAdapter(t, b, "beta", "beta")
		senderFrom := sender.Mark()
		receiverFrom := receiver.Mark()
		offerFrom := sender.Mark()
		sender.Send(t, map[string]any{
			"cmd": "offer", "agent": "alpha", "to": receiverAddr,
			"file_name": "idle.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
			"delivery": "channel", "media_type": "application/octet-stream", "plan": "idle_after_start",
		})
		offerID := sender.WaitOfferSent(t, offerFrom, "alpha", fileAgentBound)
		receiver.WaitOffer(t, receiverFrom, "beta", offerID, fileAgentBound)
		acceptFrom := receiver.Mark()
		receiver.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offerID, "plan": "idle_after_start"})
		receiver.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool { return eventOf(ev) == "accept_sent" && eventBool(ev, "ok") })
		fileHostileIdlePlan(t, sender, "alpha", receiver, "beta", offerID, senderFrom, receiverFrom, 160*time.Second)
	})

	t.Run("local", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-118-local", "fileLocal", config, nil)
		adapter := fileAgentStart(t, host, host.AccountHome(), nil)
		adapter.Register(t, "alpha", "alpha", fileSendTopic)
		beta := adapter.Register(t, "beta", "beta", fileSendTopic)
		betaAddr := eventString(beta, "unique_address")
		from := adapter.Mark()
		adapter.Send(t, map[string]any{
			"cmd": "offer", "agent": "alpha", "to": betaAddr,
			"file_name": "idle.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
			"delivery": "channel", "media_type": "application/octet-stream", "plan": "idle_after_start",
		})
		offerID := adapter.WaitOfferSent(t, from, "alpha", fileAgentBound)
		adapter.WaitOffer(t, from, "beta", offerID, fileAgentBound)
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offerID, "plan": "idle_after_start"})
		fileHostileIdlePlan(t, adapter, "alpha", adapter, "beta", offerID, from, from, 160*time.Second)
	})

	t.Run("relayed", func(t *testing.T) {
		t.Parallel()
		p := filePathRelayPairUp(t, "", config, config, "b")
		sender, _ := fileHostileRemoteAdapter(t, p.a, "alpha", "alpha")
		receiver, receiverAddr := fileHostileRemoteAdapter(t, p.b, "beta", "beta")
		receiverFrom := receiver.Mark()
		offerFrom := sender.Mark()
		sender.Send(t, map[string]any{
			"cmd": "offer", "agent": "alpha", "to": receiverAddr,
			"file_name": "idle.bin", "size": 1 << 20, "sha256": fileAgentDigest([]byte("x")),
			"delivery": "channel", "media_type": "application/octet-stream", "plan": "idle_after_start",
		})
		offerID := sender.WaitOfferSent(t, offerFrom, "alpha", fileAgentBound)
		receiver.WaitOffer(t, receiverFrom, "beta", offerID, fileAgentBound)
		acceptFrom := receiver.Mark()
		receiver.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offerID, "plan": "idle_after_start"})
		receiver.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool { return eventOf(ev) == "accept_sent" && eventBool(ev, "ok") })
		fileHostileIdlePlan(t, sender, "alpha", receiver, "beta", offerID, offerFrom, receiverFrom, 160*time.Second)
	})
}

// TestREQFileTransfer111_ReceiveDrops checks that a receiving adapter that
// drops connections after 1 MiB acknowledged or 30 MiB unacknowledged makes A
// fail connection_lost: instead of an 18th connection, and after sending at
// most 128 MiB.
func TestREQFileTransfer111_ReceiveDrops(t *testing.T) {
	t.Parallel()
	const size = 32 << 20
	t.Run("acknowledged 1 MiB per connection", func(t *testing.T) {
		t.Parallel()
		host, _, _ := fileHostileStartNode(t, "file-hostile-111-ack", "fileA", "", nil)
		sender, _, _ := fileSendSender(t, host, "alpha", nil)
		adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
		source := filepath.Join(host.AccountHome(), "drops-ack.bin")
		filePathCreateZeros(t, host, source, size)
		from := adapter.Mark()
		offer := filePathSend(t, sender, betaAddress, source)
		adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
		failCh := fileHostileWaitReasonAsync(sender, offer.OfferID, "connection_lost", 480*time.Second)
		acceptFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": "drop_after_ack_1mib"})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
			return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
		})
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("sender failure notice: %v", got.err)
			}
			if gotReason, _ := got.object["reason"].(string); gotReason != "connection_lost" {
				t.Fatalf("sender failure reason is %q, want connection_lost", gotReason)
			}
		case <-time.After(480 * time.Second):
			t.Fatal("the sender received no connection_lost notice within 480s")
		}
		done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, "drop_after_ack_1mib", 30*time.Second)
		if eventString(done, "reason") != "connection_lost" {
			t.Fatalf("plan_done = %v, want connection_lost", done)
		}
		if got := int(eventNumber(done, "connections")); got != 17 {
			t.Fatalf("the receiver opened %d connections, want 17 before the 18th is refused", got)
		}
	})

	t.Run("unacknowledged 30 MiB per connection", func(t *testing.T) {
		t.Parallel()
		p := filePathLocalUp(t, "", "")
		sender, _, _ := fileSendSender(t, p.a, "alpha", nil)
		adapter := fileAgentStart(t, p.b, p.b.AccountHome(), nil)
		beta := adapter.Register(t, "beta", "beta", fileSendTopic)
		betaAddress := eventString(beta, "unique_address")
		source := filepath.Join(p.a.AccountHome(), "drops-unacked.bin")
		filePathCreateZeros(t, p.a, source, size)
		before := filePathOpenProductConns(t, p.proxyA, p.listenB)
		if len(before) != 1 {
			t.Fatalf("the pair holds %d open connections before the transfer, want the one link", len(before))
		}
		linkID := before[0].ID
		from := adapter.Mark()
		offer := filePathSend(t, sender, betaAddress, source)
		adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
		failCh := fileHostileWaitReasonAsync(sender, offer.OfferID, "connection_lost", 180*time.Second)
		acceptFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": "drop_after_unacked_30mib"})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
			return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
		})
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("sender failure notice: %v", got.err)
			}
			if gotReason, _ := got.object["reason"].(string); gotReason != "connection_lost" {
				t.Fatalf("sender failure reason is %q, want connection_lost", gotReason)
			}
		case <-time.After(180 * time.Second):
			t.Fatal("the sender received no connection_lost notice within 180s")
		}
		done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, "drop_after_unacked_30mib", 30*time.Second)
		if eventString(done, "reason") != "connection_lost" {
			t.Fatalf("plan_done = %v, want connection_lost", done)
		}
		received := uint64(eventNumber(done, "received_bytes"))
		if received == 0 || received > 128<<20 {
			t.Fatalf("the receiver took %d bytes in all, want between 1 and 128 MiB", received)
		}
		var wire int64
		for _, conn := range filePathProductConns(t, p.proxyA, p.listenB) {
			if conn.ID == linkID {
				continue
			}
			wire += conn.BytesUp
		}
		if wire <= 0 || wire > 128<<20+512<<10 {
			t.Fatalf("the sender put %d wire bytes on the file-transfer connections, want at most 128 MiB plus framing overhead", wire)
		}
	})
}

// TestREQFileTransfer011_SourceChanged checks that a file changed before the
// accept, or a channel file changed after the transfer started, fails both
// agents with source_changed, leaves no file, and sends none of the changed
// bytes to the test receiving adapter that records every byte it opens.
func TestREQFileTransfer011_SourceChanged(t *testing.T) {
	t.Parallel()
	t.Run("appended before the accept", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileSendPair(t, "", "")
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")
		path := filepath.Join(senderWorkdir, "changed.txt")
		fileSendWrite(t, a, path, []byte("original\n"), 0o644)
		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileHostileWaitNotice(t, receiver, "offered", offer.OfferID)

		res := a.Exec(t, []string{"sh", "-c", `printf x >> "$1"`, "sh", path}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("appending to the source: exit %d: %s", res.ExitCode, res.Stderr)
		}
		senderCh := fileHostileWaitReasonAsync(sender, offer.OfferID, "source_changed", 30*time.Second)
		receiverCh := fileHostileWaitReasonAsync(receiver, offer.OfferID, "source_changed", 30*time.Second)
		fileSendAccept(t, receiver, offer.OfferID)
		for _, side := range []struct {
			name string
			ch   chan filePathNoticeArrival
		}{{"sender", senderCh}, {"receiver", receiverCh}} {
			select {
			case got := <-side.ch:
				if got.err != nil {
					t.Fatalf("%s: %v", side.name, got.err)
				}
			case <-time.After(30 * time.Second):
				t.Fatalf("%s received no source_changed notice within 30s", side.name)
			}
		}
		if n := fileHostileReceiveDirCount(t, receiverWorkdir); n != 0 {
			t.Fatalf("the receiving directory holds %d entries, want 0", n)
		}
	})

	t.Run("channel file changed after the transfer started", func(t *testing.T) {
		t.Parallel()
		const size = 8 << 20
		host, _, _ := fileHostileStartNode(t, "file-hostile-011-channel", "fileA", "files:\n  bandwidth: 1048576", nil)
		sender, _, _ := fileSendSender(t, host, "alpha", nil)
		adapter, betaAddress := fileHostileAdapter(t, host, "beta", "beta")
		source := filepath.Join(host.AccountHome(), "source-changed.bin")
		filePathCreateZeros(t, host, source, size)
		from := adapter.Mark()
		offer := filePathSend(t, sender, betaAddress, source)
		adapter.WaitOffer(t, from, "beta", offer.OfferID, fileAgentBound)
		failCh := fileHostileWaitReasonAsync(sender, offer.OfferID, "source_changed", 60*time.Second)
		acceptFrom := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offer.OfferID, "plan": "record"})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "accept_sent", func(ev map[string]any) bool {
			return eventOf(ev) == "accept_sent" && eventBool(ev, "ok")
		})
		adapter.WaitEvent(t, acceptFrom, fileAgentBound, "the receiving adapter is ready", func(ev map[string]any) bool {
			return eventOf(ev) == "ready" && eventString(ev, "offer_id") == offer.OfferID
		})
		res := host.Exec(t, []string{"sh", "-c", `printf x >> "$1"`, "sh", source}, nil)
		if res.ExitCode != 0 {
			t.Fatalf("appending to the source: exit %d: %s", res.ExitCode, res.Stderr)
		}
		select {
		case got := <-failCh:
			if got.err != nil {
				t.Fatalf("sender failure notice: %v", got.err)
			}
		case <-time.After(60 * time.Second):
			t.Fatal("the sender received no source_changed notice within 60s")
		}
		done := adapter.WaitPlanDone(t, from, "beta", offer.OfferID, "record", 30*time.Second)
		if eventString(done, "reason") != "source_changed" {
			t.Fatalf("plan_done = %v, want source_changed", done)
		}
		received := int(eventNumber(done, "received_bytes"))
		if received > size {
			t.Fatalf("the receiver recorded %d bytes, over the %d-byte source", received, size)
		}
		if got := eventString(done, "received_sha256"); got != fileAgentZeroDigest(received) {
			t.Fatalf("the recorded bytes have SHA-256 %s, want the original prefix's %s (none of the appended byte)", got, fileAgentZeroDigest(received))
		}
	})
}

// TestREQFileTransfer067_SecurityEventMerge checks the audit merge and report
// rate rules of REQ-file-transfer-067.
func TestREQFileTransfer067_SecurityEventMerge(t *testing.T) {
	t.Parallel()
	host, listen, _ := fileHostileStartNode(t, "file-hostile-067", "fileB", "",
		map[string]string{"PEERS_TEST_INBOUND_LIMIT_INTERVAL": "1ms"})
	observer, _ := fileSendWorker(t, host, "observer", host.Workspace(t, "plain", "", ""), nil)
	adapter := fileAgentStart(t, host, host.AccountHome(), nil)
	betaReg := adapter.Register(t, "beta", "beta", fileSendTopic)
	betaAddr := eventString(betaReg, "unique_address")
	betaID := eventString(betaReg, "agent_id")
	betaName, betaRef, _ := chatSplitAddress(betaAddr)
	fC, fpC := fileHostilePairPeer(t, host, listen)
	fD, fpD := fileHostilePairPeer(t, host, listen)
	fileHostilePublish(t, observer, fC, fileSendTopic, "c", "abcdef")
	fileHostilePublish(t, observer, fD, fileSendTopic, "d", "abcdef")

	// 30 reports on one connection: the first 10 are accepted, the rest are
	// refused as quota, and the audit log holds one record whose count is the
	// accepted reports.
	sendReport := func(detail string) map[string]any {
		t.Helper()
		mark := adapter.Mark()
		adapter.Send(t, map[string]any{
			"cmd": "report_event", "agent": "beta", "kind": "file_write_refused",
			"detail": detail,
		})
		return adapter.WaitEvent(t, mark, 10*time.Second, "event_reported", func(ev map[string]any) bool {
			return eventOf(ev) == "event_reported" && eventString(ev, "kind") == "file_write_refused"
		})
	}
	const reports = 30
	accepted := 0
	refused := 0
	for i := 0; i < reports; i++ {
		ev := sendReport(fmt.Sprintf("refused-%d", i))
		if eventBool(ev, "ok") {
			accepted++
			continue
		}
		if eventString(ev, "code") != "quota_exceeded" {
			t.Fatalf("report %d refused with code %q, want quota_exceeded", i, eventString(ev, "code"))
		}
		refused++
	}
	if accepted != 10 || refused != 20 {
		t.Fatalf("accepted %d reports and refused %d, want 10 accepted and 20 refused", accepted, refused)
	}
	audit := func() []*localpb.AuditEvent {
		events, detail := host.Oracle().Audit(t, time.Time{}, 0)
		if detail != nil {
			t.Fatalf("reading the audit log: %s", detail.GetMessage())
		}
		return events
	}
	effective := func(ev *localpb.AuditEvent) uint64 {
		if n := ev.GetCount(); n > 0 {
			return n
		}
		return 1
	}
	checkAudit := func(want uint64, what string) {
		t.Helper()
		harness.Eventually(t, harness.EventTimeout, what, func() (bool, string) {
			var records []*localpb.AuditEvent
			for _, ev := range audit() {
				if ev.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED {
					records = append(records, ev)
				}
			}
			if len(records) != 1 {
				return false, fmt.Sprintf("%d file_write_refused records", len(records))
			}
			if got := effective(records[0]); got != want {
				return false, fmt.Sprintf("the record counts %d, want %d accepted reports", got, want)
			}
			return true, ""
		})
	}
	checkAudit(uint64(accepted), "one file_write_refused record whose count is the accepted reports")
	// One token returns after 10 seconds; the next report is accepted then.
	burstDone := time.Now()
	deadline := burstDone.Add(15 * time.Second)
	var recoveredAt time.Time
	for {
		ev := sendReport("refused-recovery")
		if eventBool(ev, "ok") {
			accepted++
			recoveredAt = time.Now()
			break
		}
		if eventString(ev, "code") != "quota_exceeded" {
			t.Fatalf("recovery report refused with code %q, want quota_exceeded", eventString(ev, "code"))
		}
		if !time.Now().Before(deadline) {
			t.Fatal("the report connection regained no quota within 15s")
		}
		time.Sleep(500 * time.Millisecond)
	}
	if waited := recoveredAt.Sub(burstDone); waited < 9*time.Second || waited > 13*time.Second {
		t.Fatalf("the report connection recovered after %s, want about 10 seconds", waited)
	}
	checkAudit(uint64(accepted), "the recovered report joins the same file_write_refused record")

	// Each local connection takes 10 reports at once and regains one every 10
	// seconds, so the content-mismatch reports use separate adapter connections
	// of the same account, each naming beta's agent id.
	type reportWorker struct {
		fa      *fileAgent
		key     string
		reports int
	}
	var workers []*reportWorker
	for i := 0; i < 11; i++ {
		key := fmt.Sprintf("worker%d", i)
		fa := fileAgentStart(t, host, host.AccountHome(), nil)
		fa.Register(t, key, key)
		workers = append(workers, &reportWorker{fa: fa, key: key})
	}
	nextWorker := 0
	report := func(kind, offerID string) {
		t.Helper()
		var w *reportWorker
		for len(workers) > 0 {
			if nextWorker >= len(workers) {
				nextWorker = 0
			}
			if workers[nextWorker].reports < 10 {
				w = workers[nextWorker]
				nextWorker++
				break
			}
			nextWorker++
		}
		if w == nil {
			t.Fatalf("no report connection has quota left for %s", offerID)
		}
		w.reports++
		mark := w.fa.Mark()
		w.fa.Send(t, map[string]any{
			"cmd": "report_event", "agent": w.key, "kind": kind,
			"offer_id": offerID, "report_agent_id": betaID,
		})
		ev := w.fa.WaitEvent(t, mark, 10*time.Second, "event_reported "+kind, func(ev map[string]any) bool {
			return eventOf(ev) == "event_reported" && eventString(ev, "kind") == kind
		})
		if !eventBool(ev, "ok") {
			t.Fatalf("report %s for %s failed: %v", kind, offerID, ev)
		}
	}

	// C causes one content mismatch for beta and D causes 100: one record for C
	// and one for D with count 100.
	reportMismatch := func(f *fakePeer, sender, ref, fpFake, offerID string) {
		t.Helper()
		mark := adapter.Mark()
		sent := fileHostileSendFile(t, f, sender, ref, betaName, betaRef,
			fileHostileOffer(offerID, "size.txt", 1, fileSendSHA256([]byte("x"))))
		fileHostileReqOutcome(t, sent, true, "")
		adapter.WaitEvent(t, mark, fileAgentBound, "offer "+offerID, func(ev map[string]any) bool {
			return eventOf(ev) == "offer" && eventString(ev, "offer_id") == offerID && eventString(ev, "agent") == "beta"
		})
		acceptMark := adapter.Mark()
		adapter.Send(t, map[string]any{"cmd": "accept", "agent": "beta", "offer_id": offerID, "plan": "no_open"})
		adapter.WaitEvent(t, acceptMark, fileAgentBound, "accept_sent "+offerID, func(ev map[string]any) bool {
			return eventOf(ev) == "accept_sent" && eventString(ev, "offer_id") == offerID && eventBool(ev, "ok")
		})
		report("file_content_mismatch", offerID)
		// The sending peer ends the accepted offer, releasing the open-offer cap
		// for the next one.
		ended := fileHostileSendFile(t, f, sender, ref, betaName, betaRef, map[string]any{
			"kind": "result", "offer_id": offerID, "outcome": "failed", "reason": "connection_lost",
		})
		fileHostileReqOutcome(t, ended, true, "")
	}
	reportMismatch(fC, "c", "abcdef", fpC, "67676767-6767-4767-8767-000000000001")
	for i := 0; i < 100; i++ {
		reportMismatch(fD, "d", "abcdef", fpD, fmt.Sprintf("67676767-6767-4767-8767-%012d", i+2))
	}
	harness.Eventually(t, harness.EventTimeout, "one record for C and one for D with count 100", func() (bool, string) {
		byFP := map[string]*localpb.AuditEvent{}
		for _, ev := range audit() {
			if ev.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH {
				continue
			}
			fp := hex.EncodeToString(ev.GetPeer().GetFingerprint())
			if _, dup := byFP[fp]; dup {
				return false, "more than one record for peer " + fp
			}
			byFP[fp] = ev
		}
		if len(byFP) != 2 {
			return false, fmt.Sprintf("%d peers with content_mismatch records, want 2", len(byFP))
		}
		c, okC := byFP[fpC]
		d, okD := byFP[fpD]
		if !okC || !okD {
			return false, fmt.Sprintf("records name peers %v, want C=%s and D=%s", byFP, fpC, fpD)
		}
		if got := effective(c); got != 1 {
			return false, fmt.Sprintf("C's count is %d, want 1", got)
		}
		if got := effective(d); got != 100 {
			return false, fmt.Sprintf("D's count is %d, want 100", got)
		}
		return true, ""
	})

	// Fill the Broker's ordinary merge windows with connection_rejected events
	// from distinct loopback sources: D's file_transfer_refused events are still
	// recorded naming D.
	for i := 0; i < 260; i++ {
		source := fmt.Sprintf("127.1.%d.%d", i/250, i%250+1)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		reason, err := node.ProbeHelloFrom(ctx, listen, source)
		cancel()
		if err != nil {
			t.Fatalf("connection from %s: %v", source, err)
		}
		if reason.String() != "REJECT_REASON_NOT_A_PEER" {
			t.Fatalf("connection from %s got reject %v, want REJECT_REASON_NOT_A_PEER", source, reason)
		}
	}
	sent := fileHostileSendFile(t, fD, "d", "abcdef", betaName, betaRef, func() map[string]any {
		spec := fileHostileOffer("67676767-6767-4767-8767-999999999999", "link.txt", 1, fileSendSHA256([]byte("x")))
		spec["name"] = "../conftest.py"
		return spec
	}())
	fileHostileReqOutcome(t, sent, false, "invalid_argument")
	found := false
	for _, ev := range audit() {
		if ev.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED {
			continue
		}
		if hex.EncodeToString(ev.GetPeer().GetFingerprint()) == fpD {
			found = true
		}
	}
	if !found {
		t.Fatal("the audit log does not hold D's file_transfer_refused record after its merge windows were filled")
	}
}
