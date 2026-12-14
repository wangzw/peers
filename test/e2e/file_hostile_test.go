//go:build e2e

package e2e

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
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
		if contentMsg.OfferID != offer.OfferID || len(contentMsg.Parts) != 2 {
			t.Fatalf("content event offer_id=%q parts=%d, want %q and 2 parts", contentMsg.OfferID, len(contentMsg.Parts), offer.OfferID)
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
		if declineMsg.OfferID != declineID || len(declineMsg.Parts) != 1 {
			t.Fatalf("decline event offer_id=%q parts=%d, want %q and 1 data part", declineMsg.OfferID, len(declineMsg.Parts), declineID)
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
		if acceptMsg.OfferID != acceptID || len(acceptMsg.Parts) != 1 {
			t.Fatalf("accept event offer_id=%q parts=%d, want %q and 1 data part", acceptMsg.OfferID, len(acceptMsg.Parts), acceptID)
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
		if resultMsg.OfferID != acceptID || len(resultMsg.Parts) != 1 {
			t.Fatalf("result event offer_id=%q parts=%d, want %q and 1 data part", resultMsg.OfferID, len(resultMsg.Parts), acceptID)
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
		if !strings.Contains(event.GetDetail(), "offer_id") {
			t.Fatalf("audit detail %q does not name the failed field offer_id", event.GetDetail())
		}
	})

	t.Run("reuse of an ended offer id", func(t *testing.T) {
		// The retention is scaled to 12 seconds, so 10 seconds is 50 minutes of
		// the hour the requirement names and 14 seconds is past it.
		host, listen, _ := fileHostileStartNode(t, "file-hostile-028-tombstone", "fileB", "",
			map[string]string{"PEERS_TEST_OFFER_TOMBSTONE_RETENTION": "12s"})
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

		if wait := time.Until(ended.Add(10 * time.Second)); wait > 0 {
			time.Sleep(wait)
		}
		sent = fileHostileSendFile(t, f, "alpha", "abcdef", otherName, otherRef, fileHostileOffer(offerID, "ended.txt", 1, fileSendSHA256([]byte("e"))))
		fileHostileReqOutcome(t, sent, false, "invalid_argument")
		fileSendNoNotice(t, other)
		event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
		if !strings.Contains(event.GetDetail(), "offer_id") {
			t.Fatalf("audit detail %q does not name the failed field offer_id", event.GetDetail())
		}

		if wait := time.Until(ended.Add(14 * time.Second)); wait > 0 {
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
	})

	t.Run("sender warning and none on connection_lost", func(t *testing.T) {
		host, listen, _ := fileHostileStartNode(t, "file-hostile-059-sender", "fileA", "", nil)
		sender, senderOut, senderWorkdir := fileSendSender(t, host, "alpha", nil)
		senderName, senderRef := fileHostileTarget(t, senderOut)
		f, _ := fileHostilePairPeer(t, host, listen)
		memberAddr := fileHostilePublish(t, sender, f, fileSendTopic, "beta", "abcdef")

		run := func(name, offerID, resultID, resultReason string, wantWarning string) {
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

			resultSpec := map[string]any{
				"kind": "result", "offer_id": offer.OfferID, "outcome": "failed", "reason": resultReason,
			}
			if resultID == "unmarked" {
				// security_warning is left out on purpose.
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
		run("checksum", "77777777-7777-4777-8777-777777777777", "unmarked", "checksum_mismatch", fileHostileSenderWarning)
		run("lost", "88888888-8888-4888-8888-888888888888", "unmarked", "connection_lost", "")
	})
}

// TestREQFileTransfer099_BrokenOffers checks every rule of
// REQ-file-transfer-099 that a test peer Broker can break in an offer: the
// receiving Broker refuses each with invalid_argument, tells the peer, sends
// the local agent no notice, and records file_transfer_refused naming the
// failed field and none of its value.
func TestREQFileTransfer099_BrokenOffers(t *testing.T) {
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
				return spec
			},
		},
		{
			name: "dot name", member: "name",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "."
				return spec
			},
		},
		{
			name: "dot dot name", member: "name",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = ".."
				return spec
			},
		},
		{
			name: "name with a slash", member: "name", badText: "../conftest.py",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "../conftest.py"
				return spec
			},
		},
		{
			name: "name with a slash in the middle", member: "name", badText: "a/b",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "a/b"
				return spec
			},
		},
		{
			name: "name with backslash", member: "name", badText: `a\b`,
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = `a\b`
				return spec
			},
		},
		{
			name: "name with NUL", member: "name", badText: "a\x00b",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "a\x00b"
				return spec
			},
		},
		{
			name: "name with control character", member: "name", badText: "a\x01b",
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = "a\x01b"
				return spec
			},
		},
		{
			name: "name over 255 bytes", member: "name", badText: strings.Repeat("n", 256),
			make: func(id string) map[string]any {
				spec := fileHostileOffer(id, "link.txt", 1, validSHA)
				spec["name"] = strings.Repeat("n", 256)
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
			sent := fileHostileSendFile(t, f, member, "abcdef", receiverName, receiverRef, spec)
			fileHostileReqOutcome(t, sent, false, "invalid_argument")
			event := fileHostileWaitAudit(t, host, localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED, fpFake)
			detail := event.GetDetail()
			if !strings.Contains(detail, tc.member) {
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
}

// TestREQFileTransfer100_DroppedMessages checks that the Broker drops each
// decline and result of REQ-file-transfer-100 that a receiving peer sends,
// tells the sender nothing, and records file_transfer_refused for each.
func TestREQFileTransfer100_DroppedMessages(t *testing.T) {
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
			if !strings.Contains(detail, tc.member) {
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
		if !strings.Contains(event.GetDetail(), "offer_id") {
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
}

// TestREQFileTransfer101_OfferIDOwnership checks that a peer's offer with the
// id of another peer's pending offer to the same agent is refused, and that
// accept_file with that id accepts the first peer's offer.
func TestREQFileTransfer101_OfferIDOwnership(t *testing.T) {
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
		if !strings.Contains(event.GetDetail(), "offer_id") {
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
