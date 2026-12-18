//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// fileLimitsPair starts two host-local nodes, starts their Brokers with the
// given configuration fragments and environments, pairs them, and returns the
// nodes and both Broker fingerprints.
func fileLimitsPair(t *testing.T, extraA, extraB string, envA, envB map[string]string) (a, b *harness.Node, fpA, fpB string) {
	t.Helper()
	a, b = fileSendPairNodes(t)
	fileLimitsBrokerEnv(t, a, "fileA", extraA, envA)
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
	return a, b, chatHostFingerprint(t, a), chatHostFingerprint(t, b)
}

// chatBrokerEnv starts a Broker on host with an explicit alias, a listen
// address, extra configuration and an environment.
func fileLimitsBrokerEnv(t *testing.T, host *harness.Node, alias, extra string, env map[string]string) (harness.BrokerStart, string) {
	t.Helper()
	listen := host.FreeAddr(t)
	parts := []string{chatConfig(alias, listen)}
	if extra != "" {
		parts = append(parts, extra)
	}
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: harness.ConfigYAML(parts...), Env: env})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return start, start.Address(listen)
}

// fileLimitsWorker starts a registered session that joined the shared file
// topic.
func fileLimitsWorker(t *testing.T, host *harness.Node, name, workdir string, env map[string]string) (*harness.Session, mcpserver.ListAgentsOut) {
	t.Helper()
	return fileSendWorker(t, host, name, workdir, env)
}

// fileLimitsWorkspace creates a plain workspace for a session's working
// directory.
func fileLimitsWorkspace(t *testing.T, host *harness.Node) string {
	t.Helper()
	return fileSendWorkspace(t, host)
}

// fileLimitsWrite writes data at path on host.
func fileLimitsWrite(t *testing.T, host *harness.Node, path string, data []byte, mode uint32) {
	t.Helper()
	fileSendWrite(t, host, path, data, mode)
}

// fileLimitsWaitEvent waits for the next file-transfer notice whose event is
// want, skipping events named in skip, and returns its fixed line and object.
func fileLimitsWaitEvent(t *testing.T, s *harness.Session, want string, bound time.Duration, skip ...string) (string, map[string]any) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("session %s received no %q notice within %s", sName(s), want, bound)
		}
		frame := s.WaitFrame(t, remaining)
		if frame.FromName != envelope.FileNoticeSender {
			t.Fatalf("session %s received a message from %q, want %q", sName(s), frame.FromName, envelope.FileNoticeSender)
		}
		fixed, object := fileSendParseNotice(t, frame.Content)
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
			t.Fatalf("session %s received a %q notice, want %q: %v", sName(s), event, want, object)
		}
	}
}

// fileLimitsWaitExpiryNotice waits for the sending agent's notice that its
// offer expired. The notice may be an expired event or a declined event whose
// reason is expired.
func fileLimitsWaitExpiryNotice(t *testing.T, s *harness.Session, bound time.Duration) map[string]any {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("session %s received no expiry notice within %s", sName(s), bound)
		}
		frame, ok := s.Fake().WaitFrame(remaining)
		if !ok {
			t.Fatalf("session %s received no expiry notice within %s", sName(s), bound)
		}
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileSendParseNotice(t, frame.Content)
		switch event, _ := object["event"].(string); event {
		case "offer_sent":
			continue
		case "expired", "declined":
			if got := fileLimitsReason(object); got != "expired" {
				t.Fatalf("session %s's expiry notice reason is %q, want expired: %v", sName(s), got, object)
			}
			return object
		default:
			t.Fatalf("session %s received a %q notice, want expired or declined: %v", sName(s), event, object)
		}
	}
}

// fileLimitsWaitOffer waits until session receives an offer notice whose
// offer_id is offerID, skipping earlier notices, and returns the notice.
func fileLimitsWaitOffer(t *testing.T, s *harness.Session, offerID string, bound time.Duration) map[string]any {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("session %s received no offer notice for %s within %s", sName(s), offerID, bound)
		}
		frame := s.WaitFrame(t, remaining)
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileSendParseNotice(t, frame.Content)
		if event, _ := object["event"].(string); event != "offered" {
			continue
		}
		if got, _ := object["offer_id"].(string); got == offerID {
			return object
		}
	}
}

// fileLimitsReason returns the reason member of a notice object.
func fileLimitsReason(object map[string]any) string {
	reason, _ := object["reason"].(string)
	return reason
}

// fileLimitsAwaitTransfer waits until session's transfer list holds offerID in
// state want and returns its entry.
func fileLimitsAwaitTransfer(t *testing.T, s *harness.Session, offerID, want string) mcpserver.TransferOut {
	t.Helper()
	var found mcpserver.TransferOut
	harness.EventuallyPoll(t, harness.EventTimeout, "transfer "+offerID+" reaches "+want, func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListTransfersOut](t, deadline, s, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		transfer, ok := fileSendFindTransfer(out, offerID)
		if !ok {
			return false, "the transfer is not listed"
		}
		if transfer.State != want {
			return false, "the transfer is " + transfer.State
		}
		found = transfer
		return true, ""
	})
	return found
}

// fileLimitsAuditEvents returns every audit event the Broker records.
func fileLimitsAuditEvents(t *testing.T, host *harness.Node) []*localpb.AuditEvent {
	t.Helper()
	events, detail := host.Oracle().Audit(t, time.Time{}, 0)
	if detail != nil {
		t.Fatalf("reading the audit log: %s", detail.GetMessage())
	}
	return events
}

// fileLimitsAuditEffectiveCount returns an audit record's count, reading an
// unset count as one.
func fileLimitsAuditEffectiveCount(event *localpb.AuditEvent) uint64 {
	if n := event.GetCount(); n != 0 {
		return n
	}
	return 1
}

// fileLimitsSecurityCount returns the file security event count and whether it
// covers every account.
func fileLimitsSecurityCount(t *testing.T, host *harness.Node) (uint64, bool) {
	t.Helper()
	resp, detail := host.Oracle().Status(t)
	if detail != nil {
		t.Fatalf("reading the Broker status: %s", detail.GetMessage())
	}
	events := resp.GetFileSecurityEvents()
	if events == nil {
		t.Fatalf("the Broker status carries no file security events")
	}
	return events.GetCount(), events.GetAllAccounts()
}

// fileLimitsCheckUnchanged requires that neither host gained an audit record
// and the file security count stayed at before.
func fileLimitsCheckUnchanged(t *testing.T, hosts []*harness.Node, beforeAudit map[*harness.Node]int, beforeCount map[*harness.Node]uint64) {
	t.Helper()
	for _, host := range hosts {
		events := fileLimitsAuditEvents(t, host)
		if got := len(events); got != beforeAudit[host] {
			var added []string
			for _, event := range events[beforeAudit[host]:] {
				added = append(added, ctAuditKindName(event.GetEvent())+":"+event.GetDetail())
			}
			alias := ""
			if resp, detail := host.Oracle().Status(t); detail == nil {
				alias = resp.GetAlias()
			}
			t.Fatalf("the audit log of Broker %q gained %d records %v, want none", alias, got-beforeAudit[host], added)
		}
		if got, all := fileLimitsSecurityCount(t, host); got != beforeCount[host] || !all {
			t.Fatalf("the file security count changed to %d (all_accounts %v), want %d", got, all, beforeCount[host])
		}
	}
}

// fileLimitsSnapshot records the audit record count and file security count of
// each host.
func fileLimitsSnapshot(t *testing.T, hosts ...*harness.Node) (map[*harness.Node]int, map[*harness.Node]uint64) {
	t.Helper()
	audit := make(map[*harness.Node]int)
	counts := make(map[*harness.Node]uint64)
	for _, host := range hosts {
		audit[host] = len(fileLimitsAuditEvents(t, host))
		count, all := fileLimitsSecurityCount(t, host)
		if !all {
			t.Fatalf("the file security count does not cover all accounts")
		}
		counts[host] = count
	}
	return audit, counts
}

// fileLimitsLogLines returns the decoded JSON records of host's Broker run log
// whose event is event.
func fileLimitsLogLines(t *testing.T, host *harness.Node, event string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(string(host.BrokerLog(t)), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		if record["event"] == event {
			records = append(records, record)
		}
	}
	return records
}

// fileLimitsReceiveDir returns the default receiving directory under workdir.
func fileLimitsReceiveDir(workdir string) string {
	return filepath.Join(workdir, ".peers-received")
}

// TestREQFileTransfer014_PolicyAppliedAndFailingSafe checks that the adapter
// reads the file policy each time it is used and fails safe when the Broker
// cannot answer it.
func TestREQFileTransfer014_PolicyAppliedAndFailingSafe(t *testing.T) {
	t.Parallel()

	t.Run("never send added while the adapters run", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")

		sensitive := filepath.Join(senderWorkdir, "sensitive")
		path := filepath.Join(sensitive, "secret.txt")
		fileLimitsWrite(t, a, path, []byte("secret\n"), 0o600)

		sender.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "['" + sensitive + "']"}).MustOK(t)
		r := sender.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": path})
		if !r.IsError || !strings.Contains(r.Text, sensitive) {
			t.Fatalf("the send under the new never-send entry = is_error %v text %q, want a refusal naming %s", r.IsError, r.Text, sensitive)
		}
		fileSendNoNotice(t, receiver)
	})

	t.Run("policy unavailable", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, map[string]string{"PEERS_TEST_FILE_POLICY_FAIL": "1"})
		sender, senderOut, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		unlucky, unluckyOut, unluckyWorkdir := fileSendReceiver(t, b, "beta")

		path := filepath.Join(senderWorkdir, "policy.txt")
		fileLimitsWrite(t, a, path, []byte("policy\n"), 0o644)
		probe := filepath.Join(unluckyWorkdir, "probe.txt")
		fileLimitsWrite(t, b, probe, []byte("probe\n"), 0o644)

		r := unlucky.Call(t, "send_file", map[string]any{"to": senderOut.Self, "path": probe})
		if !r.IsError || !strings.HasPrefix(r.Text, "send_file failed: file policy unavailable") {
			t.Fatalf("send_file with the policy unavailable = is_error %v text %q, want file policy unavailable", r.IsError, r.Text)
		}

		offer := fileSendSend(t, sender, unluckyOut.Self, path, "")
		fixed, object := fileLimitsWaitEvent(t, unlucky, "declined", fileSendOfferBound)
		if reason := fileLimitsReason(object); reason != "policy_unavailable" {
			t.Fatalf("the receiving agent's decline reason is %q, want policy_unavailable", reason)
		}
		if !strings.Contains(fixed, "file policy declined") {
			t.Fatalf("the receiving agent's notice line is %q, want it to name the file policy decline", fixed)
		}
		fileLimitsWaitEvent(t, sender, "offer_sent", fileSendOfferBound)
		_, senderObject := fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound)
		if reason := fileLimitsReason(senderObject); reason != "policy_unavailable" {
			t.Fatalf("the sender's decline reason is %q, want policy_unavailable", reason)
		}
		if got, _ := senderObject["offer_id"].(string); got != offer.OfferID {
			t.Fatalf("the sender's notice names offer %q, want %q", got, offer.OfferID)
		}
	})
}

// TestREQFileTransfer032_ResendCompletedOutcome checks that inline content
// resent after completion receives the completed result again with one file
// and no audit record.
func TestREQFileTransfer032_ResendCompletedOutcome(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
	sender, _, senderWorkdir := fileSendSender(t, a, "alpha", map[string]string{"PEERS_TEST_FILE_RESEND_INLINE": "1"})
	receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")

	path := filepath.Join(senderWorkdir, "one-record.txt")
	data := []byte("resend content\n")
	fileLimitsWrite(t, a, path, data, 0o644)

	auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

	offer := fileSendSend(t, sender, receiverOut.Self, path, "")
	fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
	accepted := fileSendAccept(t, receiver, offer.OfferID)
	if accepted.Directory == "" {
		t.Fatal("accept_file returned an empty receiving directory")
	}
	fileLimitsWaitEvent(t, receiver, "received", fileSendOfferBound)
	fileLimitsWaitEvent(t, sender, "completed", fileSendOfferBound, "offer_sent", "accepted")
	fileLimitsAwaitTransfer(t, receiver, offer.OfferID, "completed")

	// The hook sends the content message again under its original message id;
	// Broker A logs both sends of that id and answers the second with the
	// stored delivered outcome.
	var resendID string
	harness.Eventually(t, 5*time.Second, "Broker A logs the hook's resend under the content message id", func() (bool, string) {
		byID := map[string][]map[string]any{}
		for _, line := range fileLimitsLogLines(t, a, "send") {
			if sender, _ := line["sender"].(string); sender != "alpha" {
				continue
			}
			id, _ := line["message_id"].(string)
			if id != "" {
				byID[id] = append(byID[id], line)
			}
		}
		for id, lines := range byID {
			if len(lines) < 2 {
				continue
			}
			if len(lines) != 2 {
				return false, fmt.Sprintf("message id %s has %d send log lines, want 2", id, len(lines))
			}
			for _, line := range lines {
				if result, _ := line["result"].(string); result != "delivered" {
					return false, fmt.Sprintf("message id %s has send result %q, want delivered", id, result)
				}
			}
			resendID = id
			return true, ""
		}
		return false, "no message id has two delivered send log lines"
	})
	if resendID == "" {
		t.Fatal("the hook's resend was not observed in Broker A's run log")
	}

	// Inspect every receiver notice from the start so an early second notice
	// cannot be missed, and then require a quiet window after the observed
	// resend.
	var receiverEvents []string
	for _, frame := range receiver.Fake().Frames() {
		if frame.FromName != envelope.FileNoticeSender {
			continue
		}
		_, object := fileSendParseNotice(t, frame.Content)
		event, _ := object["event"].(string)
		receiverEvents = append(receiverEvents, event)
	}
	if len(receiverEvents) != 2 || receiverEvents[0] != "offered" || receiverEvents[1] != "received" {
		t.Fatalf("the receiver's notices are %v, want offered and received only", receiverEvents)
	}
	framesBefore := len(receiver.Fake().Frames())
	harness.Consistently(t, 500*time.Millisecond, "the receiver gets no second notice and holds one file after the resend", func() (bool, string) {
		if frames := len(receiver.Fake().Frames()); frames != framesBefore {
			return false, "the receiver got another notice"
		}
		entries, err := os.ReadDir(fileLimitsReceiveDir(receiverWorkdir))
		if err != nil {
			return false, err.Error()
		}
		if len(entries) != 1 {
			return false, "the receiving directory holds " + strings.Join(fileLimitsEntryNames(entries), ", ")
		}
		return true, ""
	})

	fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
}

// entryNames returns the names of directory entries.
func fileLimitsEntryNames(entries []os.DirEntry) []string {
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

// TestREQFileTransfer060_ReceiveQuota checks that the receiving side declines
// an offer that would exceed the receiving directory's quota and accepts it
// once room is freed.
func TestREQFileTransfer060_ReceiveQuota(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileLimitsPair(t, "", "files:\n  receive_quota_mib: 10\n", nil, nil)
	sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")

	receiveDir := fileLimitsReceiveDir(receiverWorkdir)
	if err := os.MkdirAll(receiveDir, 0o700); err != nil {
		t.Fatalf("creating the receiving directory: %v", err)
	}
	occupied := make([]byte, 8<<20)
	for i := range occupied {
		occupied[i] = byte(i)
	}
	existing := filepath.Join(receiveDir, "existing.bin")
	if err := os.WriteFile(existing, occupied, 0o600); err != nil {
		t.Fatalf("writing the existing file: %v", err)
	}

	path := filepath.Join(senderWorkdir, "three-mib.bin")
	data := make([]byte, 3<<20)
	for i := range data {
		data[i] = byte(i >> 8)
	}
	fileLimitsWrite(t, a, path, data, 0o644)

	first := fileSendSend(t, sender, receiverOut.Self, path, "")
	_, receiverObject := fileLimitsWaitEvent(t, receiver, "declined", fileSendOfferBound)
	if got := fileLimitsReason(receiverObject); got != "quota" {
		t.Fatalf("the receiver's decline reason is %q, want quota", got)
	}
	fileLimitsWaitEvent(t, sender, "offer_sent", fileSendOfferBound)
	_, senderObject := fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound)
	if got := fileLimitsReason(senderObject); got != "quota" {
		t.Fatalf("the sender's decline reason is %q, want quota", got)
	}
	if got, _ := senderObject["offer_id"].(string); got != first.OfferID {
		t.Fatalf("the sender's decline names offer %q, want %q", got, first.OfferID)
	}

	if err := os.Remove(existing); err != nil {
		t.Fatalf("removing the existing file: %v", err)
	}
	second := fileSendSend(t, sender, receiverOut.Self, path, "")
	fileLimitsWaitOffer(t, receiver, second.OfferID, fileSendOfferBound)
	accepted := fileSendAccept(t, receiver, second.OfferID)
	if accepted.Directory == "" {
		t.Fatal("accept_file returned an empty receiving directory")
	}
	fileLimitsWaitEvent(t, receiver, "received", fileSendOfferBound)
	fileLimitsWaitEvent(t, sender, "completed", fileSendOfferBound, "offer_sent", "accepted")
	entry := fileLimitsAwaitTransfer(t, receiver, second.OfferID, "completed")
	got, err := os.ReadFile(entry.LocalPath)
	if err != nil {
		t.Fatalf("reading the received file %s: %v", entry.LocalPath, err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("the received file does not hold the offered content")
	}

	t.Run("accept checks quota", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "files:\n  receive_quota_mib: 10\n", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, b, "beta")
		path := filepath.Join(senderWorkdir, "accept-quota.bin")
		fileLimitsWrite(t, a, path, data, 0o644)

		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
		receiveDir := fileLimitsReceiveDir(receiverWorkdir)
		if err := os.MkdirAll(receiveDir, 0o700); err != nil {
			t.Fatalf("creating the receiving directory: %v", err)
		}
		occupying := filepath.Join(receiveDir, "occupying.bin")
		if err := os.WriteFile(occupying, occupied, 0o600); err != nil {
			t.Fatalf("writing the occupying file: %v", err)
		}
		refused := receiver.Call(t, "accept_file", map[string]any{"offer_id": offer.OfferID})
		if !refused.IsError {
			t.Fatalf("accept_file over the receive quota succeeded: %s", refused.Text)
		}
		refused.MustCode(t, "quota_exceeded")
		if !strings.Contains(refused.Text, "files.receive_quota_mib") {
			t.Fatalf("the accept refusal %q does not name files.receive_quota_mib", refused.Text)
		}
		if got := fileLimitsAwaitTransfer(t, receiver, offer.OfferID, "offered"); got.OfferID != offer.OfferID {
			t.Fatalf("after the refused accept the transfer is %+v, want offered", got)
		}
		if err := os.Remove(occupying); err != nil {
			t.Fatalf("removing the occupying file: %v", err)
		}
		accepted := fileSendAccept(t, receiver, offer.OfferID)
		if accepted.Directory == "" {
			t.Fatal("accept_file after freeing room returned an empty receiving directory")
		}
		fileLimitsWaitEvent(t, receiver, "received", fileSendOfferBound)
		fileLimitsWaitEvent(t, sender, "completed", fileSendOfferBound, "offer_sent", "accepted")
	})
}

// TestREQFileTransfer085_NoSpaceFailure checks that a transfer whose receiver
// runs out of space fails with no_space on both sides and leaves no file.
func TestREQFileTransfer085_NoSpaceFailure(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
	sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, b)
	receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_NO_SPACE_AFTER": "5242880"})

	const size = 10 << 20
	path := filepath.Join(senderWorkdir, "ten-mib.bin")
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i)
	}
	fileLimitsWrite(t, a, path, data, 0o644)

	offer := fileSendSend(t, sender, receiverOut.Self, path, "")
	fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
	fileSendAccept(t, receiver, offer.OfferID)

	_, receiverObject := fileLimitsWaitEvent(t, receiver, "failed", fileSendOfferBound)
	if got := fileLimitsReason(receiverObject); got != "no_space" {
		t.Fatalf("the receiver's failure reason is %q, want no_space", got)
	}
	_, senderObject := fileLimitsWaitEvent(t, sender, "failed", fileSendOfferBound, "offer_sent", "accepted")
	if got := fileLimitsReason(senderObject); got != "no_space" {
		t.Fatalf("the sender's failure reason is %q, want no_space", got)
	}

	entries, err := os.ReadDir(fileLimitsReceiveDir(receiverWorkdir))
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("listing the receiving directory: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("the receiving directory holds %v, want no file of the transfer", fileLimitsEntryNames(entries))
	}
}

// fileLimitsCheckRunLogAddress checks that address is name with a six-digit
// disambiguator at the Broker fingerprint fp the design names.
func fileLimitsCheckRunLogAddress(t *testing.T, field, address, name, fp string) {
	t.Helper()
	prefix := name + " ["
	suffix := "]@" + fp
	if !strings.HasPrefix(address, prefix) || !strings.HasSuffix(address, suffix) {
		t.Fatalf("the run log %s is %q, want %s [<6 hex>]@%s", field, address, name, fp)
	}
	ref := address[len(prefix) : len(address)-len(suffix)]
	if len(ref) != 6 {
		t.Fatalf("the run log %s ref is %q, want six hexadecimal digits", field, ref)
	}
	for _, c := range ref {
		if c >= '0' && c <= '9' || c >= 'a' && c <= 'f' {
			continue
		}
		t.Fatalf("the run log %s ref is %q, want six hexadecimal digits", field, ref)
	}
}

// TestREQFileTransfer069_RunLogTransferLines checks that the Broker's run log
// records one line per completed and per failed transfer with the listed
// fields and without names, paths or content.
func TestREQFileTransfer069_RunLogTransferLines(t *testing.T) {
	t.Parallel()
	a, b, fpA, fpB := fileLimitsPair(t, "", "", nil, nil)
	sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, b)
	receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_NO_SPACE_AFTER": "5242880"})

	inlineName := "named069-inline.txt"
	inlinePath := filepath.Join(senderWorkdir, inlineName)
	inlineContent := []byte("content069-inline-marker\n")
	fileLimitsWrite(t, a, inlinePath, inlineContent, 0o644)
	done := fileSendSend(t, sender, receiverOut.Self, inlinePath, "")
	fileLimitsWaitOffer(t, receiver, done.OfferID, fileSendOfferBound)
	fileSendAccept(t, receiver, done.OfferID)
	fileLimitsWaitEvent(t, receiver, "received", fileSendOfferBound)
	fileLimitsWaitEvent(t, sender, "completed", fileSendOfferBound, "offer_sent", "accepted")
	fileLimitsAwaitTransfer(t, receiver, done.OfferID, "completed")

	failedName := "named069-fail.bin"
	failedPath := filepath.Join(senderWorkdir, failedName)
	const failedSize = 10 << 20
	failData := make([]byte, failedSize)
	copy(failData, []byte("content069-fail-marker"))
	for i := len("content069-fail-marker"); i < len(failData); i++ {
		failData[i] = 'b'
	}
	fileLimitsWrite(t, a, failedPath, failData, 0o644)
	failed := fileSendSend(t, sender, receiverOut.Self, failedPath, "")
	fileLimitsWaitOffer(t, receiver, failed.OfferID, fileSendOfferBound)
	fileSendAccept(t, receiver, failed.OfferID)
	_, receiverFailed := fileLimitsWaitEvent(t, receiver, "failed", fileSendOfferBound)
	if got := fileLimitsReason(receiverFailed); got != "no_space" {
		t.Fatalf("the receiver's failure reason is %q, want no_space", got)
	}
	_, senderFailed := fileLimitsWaitEvent(t, sender, "failed", fileSendOfferBound, "offer_sent", "accepted")
	if got := fileLimitsReason(senderFailed); got != "no_space" {
		t.Fatalf("the sender's failure reason is %q, want no_space", got)
	}

	type expectation struct {
		id       string
		delivery string
		size     int64
		outcome  string
		reason   string
	}
	expectations := []expectation{
		{done.OfferID, "inline", int64(len(inlineContent)), "completed", ""},
		{failed.OfferID, "channel", failedSize, "failed", "no_space"},
	}
	sides := []struct {
		host     *harness.Node
		senderFP string
		targetFP string
	}{
		{a, fpA[:12], fpB},
		{b, fpA, fpB[:12]},
	}
	for _, side := range sides {
		host := side.host
		var lines []map[string]any
		harness.Eventually(t, harness.EventTimeout, "the run log holds both transfer lines", func() (bool, string) {
			lines = fileLimitsLogLines(t, host, "file_transfer_finished")
			for _, want := range expectations {
				found := false
				for _, line := range lines {
					if line["offer_id"] == want.id {
						found = true
						break
					}
				}
				if !found {
					return false, "missing " + want.id
				}
			}
			return true, ""
		})
		if len(lines) != 2 {
			t.Fatalf("the run log holds %d file_transfer_finished lines, want 2: %v", len(lines), lines)
		}
		for _, want := range expectations {
			var line map[string]any
			count := 0
			for _, candidate := range lines {
				if candidate["offer_id"] == want.id {
					line = candidate
					count++
				}
			}
			if count != 1 {
				t.Fatalf("the run log holds %d lines for offer %s, want 1", count, want.id)
			}
			for _, member := range []string{"offer_id", "sender", "target", "delivery", "size", "path", "outcome", "reason", "bytes", "duration_ms"} {
				if _, ok := line[member]; !ok {
					t.Fatalf("the run log line %v has no %s member", line, member)
				}
			}
			sender, _ := line["sender"].(string)
			target, _ := line["target"].(string)
			fileLimitsCheckRunLogAddress(t, "sender", sender, "alpha", side.senderFP)
			fileLimitsCheckRunLogAddress(t, "target", target, "beta", side.targetFP)
			if line["delivery"] != want.delivery {
				t.Fatalf("the run log delivery is %v, want %s", line["delivery"], want.delivery)
			}
			if size, ok := line["size"].(float64); !ok || int64(size) != want.size {
				t.Fatalf("the run log size is %v, want %d", line["size"], want.size)
			}
			if line["path"] != "direct" {
				t.Fatalf("the run log path is %v, want direct", line["path"])
			}
			if line["outcome"] != want.outcome || line["reason"] != want.reason {
				t.Fatalf("the run log outcome/reason is %v/%v, want %s/%s", line["outcome"], line["reason"], want.outcome, want.reason)
			}
			bytes, ok := line["bytes"].(float64)
			if !ok || bytes < 0 || int64(bytes) > want.size {
				t.Fatalf("the run log bytes is %v, want between 0 and %d", line["bytes"], want.size)
			}
			if want.outcome == "completed" && int64(bytes) != want.size {
				t.Fatalf("the completed transfer's run log bytes is %v, want its full size %d", bytes, want.size)
			}
			if duration, ok := line["duration_ms"].(float64); !ok || duration <= 0 {
				t.Fatalf("the run log duration_ms is %v, want a positive number", line["duration_ms"])
			}
		}

		logText := string(host.BrokerLog(t))
		for _, forbidden := range []string{
			inlineName, failedName, inlinePath, failedPath,
			receiverWorkdir, ".peers-received",
			string(inlineContent[:len(inlineContent)-1]),
			"content069-fail-marker",
		} {
			if strings.Contains(logText, forbidden) {
				t.Fatalf("the run log holds %q", forbidden)
			}
		}
	}
}

// TestREQFileTransfer092_OfferTableTotalCap checks that the Broker's total cap
// on open offers refuses offers beyond it and counts a local offer once.
func TestREQFileTransfer092_OfferTableTotalCap(t *testing.T) {
	t.Parallel()

	t.Run("incoming offers through the Broker", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, map[string]string{"PEERS_TEST_OFFER_TOTAL_CAP": "4"})
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")

		path := filepath.Join(senderWorkdir, "cap.txt")
		fileLimitsWrite(t, a, path, []byte("cap\n"), 0o644)
		for i := 0; i < 4; i++ {
			offer := fileSendSend(t, sender, receiverOut.Self, path, "")
			fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
		}
		fileSendSend(t, sender, receiverOut.Self, path, "")
		_, object := fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound, "offer_sent")
		if got := fileLimitsReason(object); got != "busy" {
			t.Fatalf("the fifth offer's decline reason is %q, want busy", got)
		}
		fileSendNoNotice(t, receiver)
	})

	t.Run("local offers count once", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, map[string]string{"PEERS_TEST_OFFER_TOTAL_CAP": "4"})
		aliasSender, _, aliasWorkdir := fileSendSender(t, a, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, b)
		sender, senderOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, nil)
		targetWorkdir := fileLimitsWorkspace(t, b)
		target, targetOut := fileLimitsWorker(t, b, "gamma", targetWorkdir, nil)

		path := filepath.Join(receiverWorkdir, "local-cap.txt")
		fileLimitsWrite(t, b, path, []byte("local cap\n"), 0o644)
		for i := 0; i < 4; i++ {
			offer := fileSendSend(t, sender, targetOut.Self, path, "")
			fileLimitsWaitOffer(t, target, offer.OfferID, fileSendOfferBound)
		}
		fileSendSend(t, sender, targetOut.Self, path, "")
		_, object := fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound, "offer_sent")
		if got := fileLimitsReason(object); got != "busy" {
			t.Fatalf("the fifth local offer's decline reason is %q, want busy", got)
		}
		fileSendNoNotice(t, target)

		// A further offer through the same Broker is refused too.
		aliasPath := filepath.Join(aliasWorkdir, "remote-cap.txt")
		fileLimitsWrite(t, a, aliasPath, []byte("remote cap\n"), 0o644)
		_ = senderOut
		fileSendSend(t, aliasSender, senderOut.Self, aliasPath, "")
		_, remoteObject := fileLimitsWaitEvent(t, aliasSender, "declined", fileSendOfferBound, "offer_sent")
		if got := fileLimitsReason(remoteObject); got != "busy" {
			t.Fatalf("an offer from another peer's decline reason is %q, want busy", got)
		}
		fileSendNoNotice(t, sender)
	})
}

// TestREQFileTransfer093_LimitIsolation checks that an offer cap for one
// sending Broker does not refuse an offer from another peer.
func TestREQFileTransfer093_LimitIsolation(t *testing.T) {
	t.Parallel()
	a := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-a"})
	b := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-b"})
	c := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-c"})
	chatBroker(t, a, "fileA")
	_, listenB := chatBroker(t, b, "fileB")
	chatBroker(t, c, "fileC")

	opA := chatOperator(t, a)
	opB := chatOperator(t, b)
	opC := chatOperator(t, c)
	keyA := chatPairKey(t, opB)
	chatConnect(t, opA, listenB, keyA.Key)
	keyC := chatPairKey(t, opB)
	chatConnect(t, opC, listenB, keyC.Key)
	chatWaitPeer(t, a, "fileB")
	chatWaitPeer(t, b, "fileA")
	chatWaitPeer(t, c, "fileB")
	chatWaitPeer(t, b, "fileC")
	opA.End(t)
	opB.End(t)
	opC.End(t)

	sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
	other, _, otherWorkdir := fileSendSender(t, c, "gamma", nil)

	path := filepath.Join(senderWorkdir, "cap-093.txt")
	fileLimitsWrite(t, a, path, []byte("cap 093\n"), 0o644)
	for i := 0; i < 8; i++ {
		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
	}
	fileSendSend(t, sender, receiverOut.Self, path, "")
	_, object := fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound, "offer_sent")
	if got := fileLimitsReason(object); got != "busy" {
		t.Fatalf("the ninth offer's decline reason is %q, want busy", got)
	}
	fileSendNoNotice(t, receiver)

	otherPath := filepath.Join(otherWorkdir, "other-093.txt")
	fileLimitsWrite(t, c, otherPath, []byte("other 093\n"), 0o644)
	otherOffer := fileSendSend(t, other, receiverOut.Self, otherPath, "")
	fileLimitsWaitOffer(t, receiver, otherOffer.OfferID, fileSendOfferBound)
}

// TestREQFileTransfer045_PartialDataCleanup checks that a new adapter in the
// same working directory deletes the partial data of a killed adapter when it
// opens the receiving directory.
func TestREQFileTransfer045_PartialDataCleanup(t *testing.T) {
	t.Parallel()
	slow := "files:\n  bandwidth: 262144\n"
	a, b, _, _ := fileLimitsPair(t, slow, slow, nil, nil)
	sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, b)
	receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, nil)

	path := filepath.Join(senderWorkdir, "slow.bin")
	data := make([]byte, 4<<20)
	for i := range data {
		data[i] = byte(i)
	}
	fileLimitsWrite(t, a, path, data, 0o644)

	offer := fileSendSend(t, sender, receiverOut.Self, path, "")
	fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
	fileSendAccept(t, receiver, offer.OfferID)
	receiveDir := fileLimitsReceiveDir(receiverWorkdir)
	var partial string
	harness.Eventually(t, harness.EventTimeout, "a part file appears in the receiving directory", func() (bool, string) {
		entries, err := os.ReadDir(receiveDir)
		if err != nil {
			return false, err.Error()
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), ".peers-part-") {
				partial = filepath.Join(receiveDir, entry.Name())
				return true, ""
			}
		}
		return false, "no part file yet"
	})

	receiver.StopMCP(t, syscall.SIGKILL)
	if _, err := os.Stat(partial); err != nil {
		t.Fatalf("the partial data disappeared without the next adapter: %v", err)
	}

	replacement, replacementOut := fileLimitsWorker(t, b, "beta2", receiverWorkdir, nil)
	small := filepath.Join(senderWorkdir, "next.txt")
	fileLimitsWrite(t, a, small, []byte("next transfer\n"), 0o644)
	next := fileSendSend(t, sender, replacementOut.Self, small, "")
	fileLimitsWaitOffer(t, replacement, next.OfferID, fileSendOfferBound)

	if _, err := os.Stat(partial); !os.IsNotExist(err) {
		t.Fatalf("the partial data %s is still there after the next adapter opened the directory: %v", partial, err)
	}
	fileSendDecline(t, replacement, next.OfferID, "")
}

// TestREQFileTransfer065_NonSecurityEventsUnrecorded checks that declines,
// expiry, source_changed, a lost connection and refusals for quota or free
// space add no audit record and leave the security event count unchanged.
func TestREQFileTransfer065_NonSecurityEventsUnrecorded(t *testing.T) {
	t.Parallel()

	t.Run("decline", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		path := filepath.Join(senderWorkdir, "declined.txt")
		fileLimitsWrite(t, a, path, []byte("declined\n"), 0o644)
		auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
		fileSendDecline(t, receiver, offer.OfferID, "")
		fileLimitsWaitEvent(t, sender, "offer_sent", fileSendOfferBound)
		fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound)

		fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
	})

	t.Run("expiry", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "files:\n  offer_lifetime: 1s\n", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		path := filepath.Join(senderWorkdir, "expiring.txt")
		fileLimitsWrite(t, a, path, []byte("expiring\n"), 0o644)
		auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
		fileLimitsWaitEvent(t, receiver, "expired", 5*time.Second)
		fileLimitsWaitExpiryNotice(t, sender, 5*time.Second)

		fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
	})

	t.Run("source changed", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		path := filepath.Join(senderWorkdir, "changing.bin")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o644)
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
		auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		if err := os.Truncate(path, 0); err != nil {
			t.Fatalf("changing the source file: %v", err)
		}
		_, object := fileLimitsWaitEvent(t, sender, "failed", fileSendOfferBound)
		if got := fileLimitsReason(object); got != "source_changed" {
			t.Fatalf("the failed transfer's reason is %q, want source_changed", got)
		}
		if got, _ := object["offer_id"].(string); got != offer.OfferID {
			t.Fatalf("the failure notice names offer %q, want %q", got, offer.OfferID)
		}
		fileSendNoNotice(t, receiver)

		fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
	})

	t.Run("lost connection", func(t *testing.T) {
		t.Parallel()
		slow := "files:\n  resume_window: 500ms\n  bandwidth: 262144\n"
		a, b, _, _ := fileLimitsPair(t, slow, slow, nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, b)
		receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, nil)

		path := filepath.Join(senderWorkdir, "lost.bin")
		data := make([]byte, 4<<20)
		for i := range data {
			data[i] = byte(i)
		}
		fileLimitsWrite(t, a, path, data, 0o644)
		auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
		fileSendAccept(t, receiver, offer.OfferID)
		fileLimitsWaitEvent(t, sender, "offer_sent", fileSendOfferBound)
		fileLimitsWaitEvent(t, sender, "accepted", fileSendOfferBound)
		fileLimitsAwaitTransfer(t, receiver, offer.OfferID, "transferring")
		receiver.StopMCP(t, syscall.SIGKILL)

		_, object := fileLimitsWaitEvent(t, sender, "failed", 12*time.Second)
		if got := fileLimitsReason(object); got != "connection_lost" {
			t.Fatalf("the failed transfer's reason is %q, want connection_lost", got)
		}
		if got, _ := object["offer_id"].(string); got != offer.OfferID {
			t.Fatalf("the failure notice names offer %q, want %q", got, offer.OfferID)
		}

		fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
	})

	t.Run("quota", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "files:\n  receive_quota_mib: 1\n", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		path := filepath.Join(senderWorkdir, "too-big.bin")
		data := make([]byte, 2<<20)
		for i := range data {
			data[i] = byte(i)
		}
		fileLimitsWrite(t, a, path, data, 0o644)
		auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

		fileSendSend(t, sender, receiverOut.Self, path, "")
		_, receiverObject := fileLimitsWaitEvent(t, receiver, "declined", fileSendOfferBound)
		if got := fileLimitsReason(receiverObject); got != "quota" {
			t.Fatalf("the receiver's decline reason is %q, want quota", got)
		}
		fileLimitsWaitEvent(t, sender, "offer_sent", fileSendOfferBound)
		_, senderObject := fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound)
		if got := fileLimitsReason(senderObject); got != "quota" {
			t.Fatalf("the sender's decline reason is %q, want quota", got)
		}

		fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
	})

	t.Run("no space", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, b)
		receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_NO_SPACE_AFTER": "5242880"})
		path := filepath.Join(senderWorkdir, "no-space.bin")
		data := make([]byte, 10<<20)
		for i := range data {
			data[i] = byte(i)
		}
		fileLimitsWrite(t, a, path, data, 0o644)
		auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
		fileSendAccept(t, receiver, offer.OfferID)
		_, receiverFailed := fileLimitsWaitEvent(t, receiver, "failed", fileSendOfferBound)
		if got := fileLimitsReason(receiverFailed); got != "no_space" {
			t.Fatalf("the receiver's failure reason is %q, want no_space", got)
		}
		_, senderFailed := fileLimitsWaitEvent(t, sender, "failed", fileSendOfferBound, "offer_sent", "accepted")
		if got := fileLimitsReason(senderFailed); got != "no_space" {
			t.Fatalf("the sender's failure reason is %q, want no_space", got)
		}

		fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
	})

	t.Run("free space refusal", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "files:\n  min_free_mib: 16\n", nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, b)
		receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_AVAILABLE_BYTES": "67108864"})
		path := filepath.Join(senderWorkdir, "free-space.bin")
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatalf("creating the sparse file: %v", err)
		}
		if err := f.Truncate(50 << 20); err != nil {
			_ = f.Close()
			t.Fatalf("sizing the sparse file: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("closing the sparse file: %v", err)
		}
		auditBefore, countBefore := fileLimitsSnapshot(t, a, b)

		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		_, receiverObject := fileLimitsWaitEvent(t, receiver, "declined", fileSendOfferBound)
		if got := fileLimitsReason(receiverObject); got != "no_space" {
			t.Fatalf("the receiver's decline reason is %q, want no_space", got)
		}
		if got, _ := receiverObject["offer_id"].(string); got != offer.OfferID {
			t.Fatalf("the receiver's decline names offer %q, want %q", got, offer.OfferID)
		}
		fileLimitsWaitEvent(t, sender, "offer_sent", fileSendOfferBound)
		_, senderObject := fileLimitsWaitEvent(t, sender, "declined", fileSendOfferBound)
		if got := fileLimitsReason(senderObject); got != "no_space" {
			t.Fatalf("the sender's decline reason is %q, want no_space", got)
		}

		fileLimitsCheckUnchanged(t, []*harness.Node{a, b}, auditBefore, countBefore)
	})
}

// TestREQFileTransfer025_OfferLifetime checks that an offer expires at the
// earlier of its own lifetime and the receiving side's files.offer_lifetime.
func TestREQFileTransfer025_OfferLifetime(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		extraA   string
		extraB   string
		wantOwnA bool
	}{
		{"receiver lifetime", "", "files:\n  offer_lifetime: 1m\n", false},
		{"sender lifetime", "files:\n  offer_lifetime: 1m\n", "files:\n  offer_lifetime: 30m\n", true},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, b, _, _ := fileLimitsPair(t, tc.extraA, tc.extraB, nil, nil)
			sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
			receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")

			path := filepath.Join(senderWorkdir, "lifetime.txt")
			fileLimitsWrite(t, a, path, []byte("lifetime\n"), 0o644)
			offerSentAt := time.Now()
			offer := fileSendSend(t, sender, receiverOut.Self, path, "")

			offered := fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
			arrival := time.Now()
			expiresText, _ := offered["expires"].(string)
			expiresAt, err := time.Parse(time.RFC3339, expiresText)
			if err != nil {
				t.Fatalf("the offer notice gives expires %q: %v", expiresText, err)
			}
			// RFC 3339 truncates the notice's expires to whole seconds, and the
			// arrival is recorded after the notice reaches the test, so allow
			// both truncation and delivery latency around the one-minute bound.
			if since := expiresAt.Sub(arrival); since < 58*time.Second || since > 62*time.Second {
				t.Fatalf("the offer expires %s after its arrival, want about 1 minute", since)
			}

			_, expiredObject := fileLimitsWaitEvent(t, receiver, "expired", 70*time.Second)
			expiredAt := time.Now()
			if got, _ := expiredObject["offer_id"].(string); got != offer.OfferID {
				t.Fatalf("the receiver's expired notice names offer %q, want %q", got, offer.OfferID)
			}
			if !tc.wantOwnA && expiredAt.Before(expiresAt) {
				t.Fatalf("the offer expired at %s, before its truncated expiry %s", expiredAt, expiresAt)
			}
			if elapsed := expiredAt.Sub(offerSentAt); elapsed < 60*time.Second {
				t.Fatalf("the offer expired %s after it was sent, before its 1 minute lifetime", elapsed)
			}
			if elapsed := expiredAt.Sub(arrival); elapsed > 70*time.Second {
				t.Fatalf("the offer expired after %s, want within 70s", elapsed)
			}

			senderObject := fileLimitsWaitExpiryNotice(t, sender, 10*time.Second)
			if got, _ := senderObject["offer_id"].(string); got != offer.OfferID {
				t.Fatalf("the sender's expiry notice names offer %q, want %q", got, offer.OfferID)
			}
			if elapsed := time.Since(arrival); elapsed > 70*time.Second {
				t.Fatalf("the sender learned of the expiry after %s, want within 70s", elapsed)
			}

			r := receiver.Call(t, "accept_file", map[string]any{"offer_id": offer.OfferID})
			if !r.IsError {
				t.Fatalf("accept_file after expiry succeeded: %s", r.Text)
			}
		})
	}
}

// TestREQFileTransfer026_ReceiverGoneAndResume checks how the sender learns of
// a receiving session that ends and of a receiving adapter that is killed.
func TestREQFileTransfer026_ReceiverGoneAndResume(t *testing.T) {
	t.Parallel()

	t.Run("receiver session ends", func(t *testing.T) {
		t.Parallel()
		slow := "files:\n  bandwidth: 262144\n"
		a, b, _, _ := fileLimitsPair(t, slow, slow, nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, b)
		receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, nil)

		pending := filepath.Join(senderWorkdir, "pending-end.txt")
		fileLimitsWrite(t, a, pending, []byte("pending\n"), 0o644)
		pendingOffer := fileSendSend(t, sender, receiverOut.Self, pending, "")
		fileLimitsWaitOffer(t, receiver, pendingOffer.OfferID, fileSendOfferBound)

		size := filepath.Join(senderWorkdir, "slow-end.bin")
		data := make([]byte, 4<<20)
		for i := range data {
			data[i] = byte(i)
		}
		fileLimitsWrite(t, a, size, data, 0o644)
		slowOffer := fileSendSend(t, sender, receiverOut.Self, size, "")
		fileLimitsWaitOffer(t, receiver, slowOffer.OfferID, fileSendOfferBound)
		fileSendAccept(t, receiver, slowOffer.OfferID)
		fileLimitsWaitEvent(t, sender, "accepted", fileSendOfferBound, "offer_sent")
		fileLimitsAwaitTransfer(t, receiver, slowOffer.OfferID, "transferring")

		start := time.Now()
		receiver.End(t)
		seenOffer, seenTransfer := false, false
		deadline := start.Add(2 * time.Second)
		for !seenOffer || !seenTransfer {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				t.Fatalf("the sender got no receiver_gone/cancelled within 2s: offer %v, transfer %v", seenOffer, seenTransfer)
			}
			frame := sender.WaitFrame(t, remaining)
			if frame.FromName != envelope.FileNoticeSender {
				t.Fatalf("the sender received a message from %q, want %q", frame.FromName, envelope.FileNoticeSender)
			}
			_, object := fileSendParseNotice(t, frame.Content)
			event, _ := object["event"].(string)
			offerID, _ := object["offer_id"].(string)
			reason := fileLimitsReason(object)
			switch {
			case offerID == pendingOffer.OfferID && event == "declined" && reason == "receiver_gone":
				seenOffer = true
			case offerID == slowOffer.OfferID && event == "cancelled" && reason == "cancelled":
				seenTransfer = true
			default:
				t.Fatalf("the sender received an unexpected notice: %v", object)
			}
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("the sender learned of the ended session after %s, want within 2s", elapsed)
		}
	})

	t.Run("receiver adapter killed", func(t *testing.T) {
		t.Parallel()
		const resumeWindow = 500 * time.Millisecond
		short := "files:\n  offer_lifetime: 5s\n  resume_window: 500ms\n  bandwidth: 262144\n"
		a, b, _, _ := fileLimitsPair(t, short, short, nil, nil)
		sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, b)
		receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, nil)

		pending := filepath.Join(senderWorkdir, "pending.txt")
		fileLimitsWrite(t, a, pending, []byte("pending\n"), 0o644)
		offerAt := time.Now()
		pendingOffer := fileSendSend(t, sender, receiverOut.Self, pending, "")
		fileLimitsWaitOffer(t, receiver, pendingOffer.OfferID, fileSendOfferBound)

		size := filepath.Join(senderWorkdir, "slow-026.bin")
		data := make([]byte, 4<<20)
		for i := range data {
			data[i] = byte(i)
		}
		fileLimitsWrite(t, a, size, data, 0o644)
		slowOffer := fileSendSend(t, sender, receiverOut.Self, size, "")
		fileLimitsWaitOffer(t, receiver, slowOffer.OfferID, fileSendOfferBound)
		acceptStartedAt := time.Now()
		fileSendAccept(t, receiver, slowOffer.OfferID)
		fileLimitsWaitEvent(t, sender, "accepted", fileSendOfferBound, "offer_sent")
		fileLimitsAwaitTransfer(t, sender, slowOffer.OfferID, "transferring")
		killAt := time.Now()
		receiver.StopMCP(t, syscall.SIGKILL)
		// Read the sender's bytes before waiting for the failure notice. An Ack
		// arriving before this read only moves the timer's progress anchor
		// later, so acceptStartedAt remains a valid lower anchor.
		if listed := fileSendList(t, sender); true {
			entry, ok := fileSendFindTransfer(listed, slowOffer.OfferID)
			if !ok || entry.Bytes < 0 || entry.Bytes > 4<<20 {
				t.Fatalf("the sender's transfer is %+v (found %v) after the kill, want bytes in range", entry, ok)
			}
		}

		deadline := time.Now().Add(12 * time.Second)
		seenOffer, seenTransfer := false, false
		var pendingAt, transferAt time.Time
		for !seenOffer || !seenTransfer {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				t.Fatalf("the sender got no expiry and failure notices: expired %v, failed %v", seenOffer, seenTransfer)
			}
			frame := sender.WaitFrame(t, remaining)
			if frame.FromName != envelope.FileNoticeSender {
				continue
			}
			_, object := fileSendParseNotice(t, frame.Content)
			event, _ := object["event"].(string)
			offerID, _ := object["offer_id"].(string)
			reason := fileLimitsReason(object)
			switch {
			case offerID == pendingOffer.OfferID && event == "expired" && reason == "expired":
				seenOffer = true
				pendingAt = time.Now()
			case offerID == slowOffer.OfferID && event == "failed" && reason == "connection_lost":
				seenTransfer = true
				transferAt = time.Now()
			case event == "offer_sent" || event == "accepted":
				continue
			default:
				t.Fatalf("the sender received an unexpected notice: %v", object)
			}
		}
		if elapsed := pendingAt.Sub(offerAt); elapsed < 5*time.Second || elapsed > 10*time.Second {
			t.Fatalf("the offer failed %s after it was sent, want no earlier than its 5s expiry", elapsed)
		}
		// Before any byte is acknowledged the resume window is counted from
		// the accept (REQ-file-transfer-044); acceptStartedAt is no later than
		// that anchor, so the failure cannot come sooner than the window after
		// it.
		// With no acknowledged progress, the resume window is counted from the
		// accept (REQ-file-transfer-044). acceptStartedAt is no later than that
		// anchor, so the failure cannot come earlier than the window after it;
		// if the kill preceded the window's possible expiry, the failure also
		// follows the kill.
		if elapsed := transferAt.Sub(acceptStartedAt); elapsed < resumeWindow {
			t.Fatalf("the transfer failed %s after the accept began, want no earlier than the %s resume window", elapsed, resumeWindow)
		}
		if killAt.Sub(acceptStartedAt) < resumeWindow && transferAt.Before(killAt) {
			t.Fatalf("the transfer failed at %s, before the receiving adapter was killed at %s", transferAt, killAt)
		}
		if elapsed := transferAt.Sub(killAt); elapsed > resumeWindow+3*time.Second {
			t.Fatalf("the transfer failed %s after the receiving adapter was killed, want within %s", elapsed, resumeWindow+3*time.Second)
		}
	})
}

// TestREQFileTransfer096_ToolTimeLimits checks that every file tool returns
// within its time limit while a 4 GiB file is hashed and another transfer runs.
func TestREQFileTransfer096_ToolTimeLimits(t *testing.T) {
	t.Parallel()
	slow := "files:\n  bandwidth: 524288\n"
	a, b, _, _ := fileLimitsPair(t, slow, slow, nil, nil)
	sender, _, senderWorkdir := fileSendSender(t, a, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")

	// Start the other transfer first so it runs throughout the timed calls.
	slowPath := filepath.Join(senderWorkdir, "running.bin")
	slowData := make([]byte, 3<<20)
	for i := range slowData {
		slowData[i] = byte(i)
	}
	fileLimitsWrite(t, a, slowPath, slowData, 0o644)
	running := fileSendSend(t, sender, receiverOut.Self, slowPath, "")
	fileLimitsWaitOffer(t, receiver, running.OfferID, fileSendOfferBound)
	fileSendAccept(t, receiver, running.OfferID)
	fileLimitsAwaitTransfer(t, receiver, running.OfferID, "transferring")

	bigPath := filepath.Join(senderWorkdir, "four-gib.bin")
	f, err := os.OpenFile(bigPath, os.O_CREATE|os.O_WRONLY, 0o644)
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
	declinePath := filepath.Join(senderWorkdir, "decline.txt")
	fileLimitsWrite(t, a, declinePath, []byte("decline\n"), 0o644)
	acceptPath := filepath.Join(senderWorkdir, "accept.txt")
	fileLimitsWrite(t, a, acceptPath, []byte("accept\n"), 0o644)

	timed := func(tool string, bound time.Duration, call func() harness.Result) harness.Result {
		start := time.Now()
		r := call()
		elapsed := time.Since(start)
		if elapsed > bound {
			t.Fatalf("%s returned after %s, want within %s", tool, elapsed, bound)
		}
		return r
	}

	bigResult := timed("send_file", 30*time.Second, func() harness.Result {
		return sender.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": bigPath})
	})
	bigResult.MustOK(t)
	bigOffer, err := harness.Decode[mcpserver.SendFileOut](string(bigResult.Structured))
	if err != nil {
		t.Fatalf("decoding send_file of the 4 GiB file: %v", err)
	}
	if bigOffer.State != "hashing" || bigOffer.Size != 4<<30 {
		t.Fatalf("send_file of the 4 GiB file returned %+v, want hashing and 4 GiB", bigOffer)
	}

	declineResult := timed("send_file", 30*time.Second, func() harness.Result {
		return sender.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": declinePath})
	})
	declineResult.MustOK(t)
	declineOffer, err := harness.Decode[mcpserver.SendFileOut](string(declineResult.Structured))
	if err != nil {
		t.Fatalf("decoding send_file for decline: %v", err)
	}
	fileLimitsWaitOffer(t, receiver, declineOffer.OfferID, fileSendOfferBound)

	acceptResult := timed("send_file", 30*time.Second, func() harness.Result {
		return sender.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": acceptPath})
	})
	acceptResult.MustOK(t)
	acceptOffer, err := harness.Decode[mcpserver.SendFileOut](string(acceptResult.Structured))
	if err != nil {
		t.Fatalf("decoding send_file for accept: %v", err)
	}
	fileLimitsWaitOffer(t, receiver, acceptOffer.OfferID, fileSendOfferBound)

	accepted := timed("accept_file", 30*time.Second, func() harness.Result {
		return receiver.Call(t, "accept_file", map[string]any{"offer_id": acceptOffer.OfferID})
	})
	accepted.MustOK(t)
	declined := timed("decline_file", 30*time.Second, func() harness.Result {
		return receiver.Call(t, "decline_file", map[string]any{"offer_id": declineOffer.OfferID})
	})
	declined.MustOK(t)

	listed := timed("list_transfers", 10*time.Second, func() harness.Result {
		return sender.Call(t, "list_transfers", nil)
	})
	listed.MustOK(t)
	listing, err := harness.Decode[mcpserver.ListTransfersOut](string(listed.Structured))
	if err != nil {
		t.Fatalf("decoding list_transfers: %v", err)
	}
	if got, ok := fileSendFindTransfer(listing, bigOffer.OfferID); !ok || got.State != "hashing" {
		t.Fatalf("the 4 GiB transfer is %+v (found %v), want hashing during the timed calls", got, ok)
	}
	if got, ok := fileSendFindTransfer(listing, running.OfferID); !ok || (got.State != "transferring" && got.State != "accepted") {
		t.Fatalf("the running transfer is %+v (found %v), want still running during the timed calls", got, ok)
	}

	cancelled := timed("cancel_transfer", 30*time.Second, func() harness.Result {
		return sender.Call(t, "cancel_transfer", map[string]any{"offer_id": running.OfferID})
	})
	cancelled.MustOK(t)
	sender.Call(t, "cancel_transfer", map[string]any{"offer_id": bigOffer.OfferID}).MustOK(t)
}

// TestREQFileTransfer097_FinishedRetentionAndLimit checks the retention of a
// finished transfer and the bound of 100 finished transfers listed.
func TestREQFileTransfer097_FinishedRetentionAndLimit(t *testing.T) {
	t.Parallel()

	t.Run("finished retention", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		env := map[string]string{"PEERS_TEST_FILE_FINISHED_RETENTION": "6s"}
		senderWorkdir := fileLimitsWorkspace(t, a)
		sender, senderOut := fileLimitsWorker(t, a, "alpha", senderWorkdir, env)
		receiverWorkdir := fileLimitsWorkspace(t, b)
		receiver, receiverOut := fileLimitsWorker(t, b, "beta", receiverWorkdir, env)
		_ = senderOut
		path := filepath.Join(senderWorkdir, "retention.txt")
		fileLimitsWrite(t, a, path, []byte("retention\n"), 0o644)

		const retention = 6 * time.Second
		offer := fileSendSend(t, sender, receiverOut.Self, path, "")
		fileLimitsWaitOffer(t, receiver, offer.OfferID, fileSendOfferBound)
		acceptStartedAt := time.Now()
		fileSendAccept(t, receiver, offer.OfferID)
		receiveDir := fileLimitsReceiveDir(receiverWorkdir)
		// Wait until the published file appears in the receiving directory.
		// The last moment the directory held no published file is no later
		// than the receiver's actual completion, which is when the engine ends
		// the transfer and starts its retention period. acceptStartedAt is the
		// conservative fallback if the file already appeared before the first
		// read.
		publishedBefore := acceptStartedAt
		publishDeadline := time.Now().Add(fileSendOfferBound)
		for {
			published := false
			entries, err := os.ReadDir(receiveDir)
			if err == nil {
				for _, entry := range entries {
					if !strings.HasPrefix(entry.Name(), ".peers-part-") {
						published = true
						break
					}
				}
			}
			if published {
				break
			}
			publishedBefore = time.Now()
			if !publishedBefore.Before(publishDeadline) {
				t.Fatal("the received file was not published")
			}
		}
		fileLimitsWaitEvent(t, receiver, "received", fileSendOfferBound)
		fileLimitsWaitEvent(t, sender, "completed", fileSendOfferBound, "offer_sent", "accepted")

		// Still listed just before the 6s retention ends, measured from a time
		// no later than the published file and the receiver's completion.
		if wait := time.Until(publishedBefore.Add(retention - 150*time.Millisecond)); wait > 0 {
			time.Sleep(wait)
		}
		out := fileSendList(t, receiver)
		entry, found := fileSendFindTransfer(out, offer.OfferID)
		if !found || entry.State != "completed" {
			t.Fatalf("the finished transfer is %+v (found %v) just below 6s, want it listed until its 6s retention ends", entry, found)
		}

		harness.EventuallyPoll(t, harness.EventTimeout, "the finished transfer leaves the list", func(deadline time.Time) (bool, string) {
			list, state := pollDecode[mcpserver.ListTransfersOut](t, deadline, receiver, "list_transfers", nil)
			if state != "" {
				return false, state
			}
			if _, ok := fileSendFindTransfer(list, offer.OfferID); ok {
				return false, "the transfer is still listed"
			}
			return true, ""
		})
		if elapsed := time.Since(publishedBefore); elapsed < retention {
			t.Fatalf("the transfer left the list after %s, want no earlier than its 6s retention", elapsed)
		}
	})

	t.Run("101 finished transfers", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-097"})
		chatBroker(t, host, "local")
		sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
		path := filepath.Join(senderWorkdir, "many.txt")
		fileLimitsWrite(t, host, path, []byte("many\n"), 0o644)

		// Each local sender-target bucket holds 10 file messages, and a
		// completed inline transfer uses two (the offer and its content), so
		// 21 receivers allow 105 finished completed transfers.
		const receivers = 21
		type receiver struct {
			session *harness.Session
			out     mcpserver.ListAgentsOut
		}
		rs := make([]receiver, 0, receivers)
		for i := 0; i < receivers; i++ {
			workdir := fileLimitsWorkspace(t, host)
			s, out := fileLimitsWorker(t, host, fmt.Sprintf("beta%02d", i), workdir, nil)
			rs = append(rs, receiver{session: s, out: out})
		}

		ids := make([]string, 0, 101)
		for i := 0; i < 101; i++ {
			r := rs[i/5]
			offer := fileSendSend(t, sender, r.out.Self, path, "")
			ids = append(ids, offer.OfferID)
			fileLimitsWaitOffer(t, r.session, offer.OfferID, fileSendOfferBound)
			fileSendAccept(t, r.session, offer.OfferID)
			_, received := fileLimitsWaitEvent(t, r.session, "received", fileSendOfferBound)
			if got, _ := received["offer_id"].(string); got != offer.OfferID {
				t.Fatalf("cycle %d received notice names offer %q, want %q", i, got, offer.OfferID)
			}
			_, completed := fileLimitsWaitEvent(t, sender, "completed", fileSendOfferBound, "offer_sent", "accepted")
			if got, _ := completed["offer_id"].(string); got != offer.OfferID {
				t.Fatalf("cycle %d completed notice names offer %q, want %q", i, got, offer.OfferID)
			}
		}

		outgoing := fileSendList(t, sender)
		if len(outgoing.Outgoing) != 100 {
			t.Fatalf("the sender lists %d outgoing transfers, want 100", len(outgoing.Outgoing))
		}
		if _, found := fileSendFindTransfer(outgoing, ids[0]); found {
			t.Fatalf("the oldest finished transfer %s is still listed", ids[0])
		}
		if _, found := fileSendFindTransfer(outgoing, ids[100]); !found {
			t.Fatalf("the newest finished transfer %s is not listed", ids[100])
		}
	})
}

// fileLimitsFA drives one e2e-fileagent process on a host-local node.
type fileLimitsFA struct {
	t     *testing.T
	agent *fileAgent
}

// fileLimitsStartFileAgent starts e2e-fileagent on host.
func fileLimitsStartFileAgent(t *testing.T, host *harness.Node, workdir string) *fileLimitsFA {
	t.Helper()
	return &fileLimitsFA{t: t, agent: fileAgentStart(t, host, workdir, nil)}
}

// waitWhere waits for matching event.
func (fa *fileLimitsFA) waitWhere(what string, bound time.Duration, match func(map[string]any) bool) map[string]any {
	fa.t.Helper()
	return fa.agent.WaitEvent(fa.t, 0, bound, what, match)
}

// waitEvent waits for event from agent and, when offerID is non-empty, for that
// offer.
func (fa *fileLimitsFA) waitEvent(event, agent, offerID string, bound time.Duration) map[string]any {
	fa.t.Helper()
	return fa.waitWhere(event, bound, func(object map[string]any) bool {
		if got, _ := object["event"].(string); got != event {
			return false
		}
		if agent != "" {
			if got, _ := object["agent"].(string); got != agent {
				return false
			}
		}
		if offerID != "" {
			if got, _ := object["offer_id"].(string); got != offerID {
				return false
			}
		}
		return true
	})
}

// register registers an agent with the given topics.
func (fa *fileLimitsFA) register(agent, name string, topics ...string) map[string]any {
	fa.t.Helper()
	return fa.agent.Register(fa.t, agent, name, topics...)
}

// offer sends one offer built from fields.
func (fa *fileLimitsFA) offer(agent string, fields map[string]any) map[string]any {
	fa.t.Helper()
	command := map[string]any{"cmd": "offer", "agent": agent}
	for key, value := range fields {
		command[key] = value
	}
	offerID, _ := fields["offer_id"].(string)
	from := fa.agent.Mark()
	fa.agent.Send(fa.t, command)
	return fa.agent.WaitEvent(fa.t, from, fileSendOfferBound, "offer_sent for "+agent, func(object map[string]any) bool {
		if eventOf(object) != "offer_sent" || eventAgent(object) != agent {
			return false
		}
		return offerID == "" || eventString(object, "offer_id") == offerID
	})
}

// offerBatch sends count offers from agent built from fields.
func (fa *fileLimitsFA) offerBatch(agent string, fields map[string]any, count int) map[string]any {
	fa.t.Helper()
	command := map[string]any{"cmd": "offer_batch", "agent": agent, "count": count}
	for key, value := range fields {
		command[key] = value
	}
	from := fa.agent.Mark()
	fa.agent.Send(fa.t, command)
	return fa.agent.WaitEvent(fa.t, from, fileSendOfferBound, "offers_sent for "+agent, func(object map[string]any) bool {
		return eventOf(object) == "offers_sent" && eventAgent(object) == agent
	})
}

// accept accepts an offer with a plan.
func (fa *fileLimitsFA) accept(agent, offerID, plan string, options map[string]any) map[string]any {
	fa.t.Helper()
	command := map[string]any{"cmd": "accept", "agent": agent, "offer_id": offerID}
	if plan != "" {
		command["plan"] = plan
	}
	if options != nil {
		command["options"] = options
	}
	from := fa.agent.Mark()
	fa.agent.Send(fa.t, command)
	return fa.agent.WaitEvent(fa.t, from, fileSendOfferBound, "accept_sent for "+agent, func(object map[string]any) bool {
		return eventOf(object) == "accept_sent" && eventAgent(object) == agent && eventString(object, "offer_id") == offerID
	})
}

// fileLimitsPartAllocated returns the path and allocated bytes of the part file
// in dir, waiting until one exists.
func fileLimitsPartAllocated(t *testing.T, dir string) (string, uint64) {
	t.Helper()
	var path string
	var allocated uint64
	harness.Eventually(t, harness.EventTimeout, "a part file appears in "+dir, func() (bool, string) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return false, err.Error()
		}
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), ".peers-part-") {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				return false, err.Error()
			}
			st, ok := info.Sys().(*syscall.Stat_t)
			if !ok {
				return false, "stat is not a syscall.Stat_t"
			}
			path = filepath.Join(dir, entry.Name())
			allocated = uint64(st.Blocks) * 512
			return true, ""
		}
		return false, "no part file yet"
	})
	return path, allocated
}

// TestREQFileTransfer061_NoSpaceOfferChecks checks the free-space check on
// offer arrival and accept, with the available bytes injected.
func TestREQFileTransfer061_NoSpaceOfferChecks(t *testing.T) {
	t.Parallel()

	t.Run("64 MiB available", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-061-a"})
		chatBroker(t, host, "fileA", "files:\n  min_free_mib: 16\n")
		receiverWorkdir := fileLimitsWorkspace(t, host)
		receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_AVAILABLE_BYTES": "67108864"})
		fa := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
		fa.register("alpha", "alpha", fileSendTopic)

		declined := map[string]any{
			"to": receiverOut.Self, "file_name": "fifty.bin",
			"size": int64(50 << 20), "sha256": strings.Repeat("0", 64),
		}
		sent := fa.offer("alpha", declined)
		if ok, _ := sent["ok"].(bool); !ok {
			t.Fatalf("the 50 MiB offer did not pass the Broker: %v", sent)
		}
		offerID, _ := sent["offer_id"].(string)
		_, notice := fileLimitsWaitNotice(t, receiver, "declined", offerID)
		if got := fileLimitsReason(notice); got != "no_space" {
			t.Fatalf("the receiver's decline reason is %q, want no_space", got)
		}
		reply := fa.waitEvent("declined", "alpha", offerID, fileSendOfferBound)
		if got, _ := reply["reason"].(string); got != "no_space" {
			t.Fatalf("the test sender's decline reason is %q, want no_space", got)
		}

		acceptedFields := map[string]any{
			"to": receiverOut.Self, "file_name": "forty.bin",
			"size": int64(40 << 20), "sha256": strings.Repeat("0", 64),
			"plan": "nothing_after_accept",
		}
		acceptedSent := fa.offer("alpha", acceptedFields)
		if ok, _ := acceptedSent["ok"].(bool); !ok {
			t.Fatalf("the 40 MiB offer did not pass the Broker: %v", acceptedSent)
		}
		acceptedID, _ := acceptedSent["offer_id"].(string)
		fileLimitsWaitNotice(t, receiver, "offered", acceptedID)
		fileSendAccept(t, receiver, acceptedID)
		accepted := fa.waitEvent("accepted", "alpha", acceptedID, fileSendOfferBound)
		if ok, _ := accepted["ok"].(bool); !ok {
			t.Fatalf("the 40 MiB offer was not accepted: %v", accepted)
		}
	})

	t.Run("256 MiB available", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-061-b"})
		chatBroker(t, host, "fileA", "files:\n  min_free_mib: 16\n")
		receiverWorkdir := fileLimitsWorkspace(t, host)
		receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_AVAILABLE_BYTES": "268435456"})
		fa := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
		fa.register("alpha", "alpha", fileSendTopic)

		bigSent := fa.offer("alpha", map[string]any{
			"to": receiverOut.Self, "file_name": "two-hundred.bin",
			"size": int64(200 << 20), "sha256": strings.Repeat("0", 64),
			"plan": "nothing_after_accept",
		})
		if ok, _ := bigSent["ok"].(bool); !ok {
			t.Fatalf("the 200 MiB offer did not pass the Broker: %v", bigSent)
		}
		bigID, _ := bigSent["offer_id"].(string)
		fileLimitsWaitNotice(t, receiver, "offered", bigID)
		fileSendAccept(t, receiver, bigID)
		fa.waitEvent("accepted", "alpha", bigID, fileSendOfferBound)

		nextSent := fa.offer("alpha", map[string]any{
			"to": receiverOut.Self, "file_name": "fifty-again.bin",
			"size": int64(50 << 20), "sha256": strings.Repeat("0", 64),
		})
		if ok, _ := nextSent["ok"].(bool); !ok {
			t.Fatalf("the second offer did not pass the Broker: %v", nextSent)
		}
		nextID, _ := nextSent["offer_id"].(string)
		_, notice := fileLimitsWaitNotice(t, receiver, "declined", nextID)
		if got := fileLimitsReason(notice); got != "no_space" {
			t.Fatalf("the receiver's decline reason is %q, want no_space", got)
		}
		reply := fa.waitEvent("declined", "alpha", nextID, fileSendOfferBound)
		if got, _ := reply["reason"].(string); got != "no_space" {
			t.Fatalf("the second offer's decline reason is %q, want no_space", got)
		}
	})
}

// fileLimitsWaitNotice waits for a file-transfer notice with event and
// offerID and returns its fixed line and JSON object.
func fileLimitsWaitNotice(t *testing.T, s *harness.Session, event, offerID string) (string, map[string]any) {
	t.Helper()
	_, fixed, object := fileLimitsWaitNoticeFrame(t, s, event, offerID)
	return fixed, object
}

// TestREQFileTransfer084_AllocationBound checks that a part file grows only as
// verified content arrives and at most 64 MiB beyond it.
func TestREQFileTransfer084_AllocationBound(t *testing.T) {
	t.Parallel()

	t.Run("accepted without content", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-084-a"})
		chatBroker(t, host, "fileA", "files:\n  min_free_mib: 16\n")
		receiverWorkdir := fileLimitsWorkspace(t, host)
		receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_AVAILABLE_BYTES": "536870912"})
		fa := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
		fa.register("alpha", "alpha", fileSendTopic)

		sent := fa.offer("alpha", map[string]any{
			"to": receiverOut.Self, "file_name": "four-hundred.bin",
			"size": int64(400 << 20), "sha256": strings.Repeat("0", 64),
			"plan": "nothing_after_accept",
		})
		if ok, _ := sent["ok"].(bool); !ok {
			t.Fatalf("the 400 MiB offer did not pass the Broker: %v", sent)
		}
		offerID, _ := sent["offer_id"].(string)
		fileLimitsWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)
		fa.waitEvent("accepted", "alpha", offerID, fileSendOfferBound)

		receiveDir := fileLimitsReceiveDir(receiverWorkdir)
		_, allocated := fileLimitsPartAllocated(t, receiveDir)
		if allocated > 64<<20 {
			t.Fatalf("the part file holds %d allocated bytes after accepting with no content, want at most 64 MiB", allocated)
		}

		nextSent := fa.offer("alpha", map[string]any{
			"to": receiverOut.Self, "file_name": "one-hundred.bin",
			"size": int64(100 << 20), "sha256": strings.Repeat("0", 64),
		})
		if ok, _ := nextSent["ok"].(bool); !ok {
			t.Fatalf("the second offer did not pass the Broker: %v", nextSent)
		}
		nextID, _ := nextSent["offer_id"].(string)
		_, notice := fileLimitsWaitNotice(t, receiver, "declined", nextID)
		if got := fileLimitsReason(notice); got != "no_space" {
			t.Fatalf("the second offer's decline reason is %q, want no_space", got)
		}
		reply := fa.waitEvent("declined", "alpha", nextID, fileSendOfferBound)
		if got, _ := reply["reason"].(string); got != "no_space" {
			t.Fatalf("the test sender's decline reason is %q, want no_space", got)
		}
	})

	t.Run("after 100 MiB sent", func(t *testing.T) {
		t.Parallel()
		host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-084-b"})
		chatBroker(t, host, "fileA", "files:\n  min_free_mib: 16\n")
		receiverWorkdir := fileLimitsWorkspace(t, host)
		receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{"PEERS_TEST_FILE_AVAILABLE_BYTES": "536870912"})
		fa := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
		fa.register("alpha", "alpha", fileSendTopic)

		sent := fa.offer("alpha", map[string]any{
			"to": receiverOut.Self, "file_name": "four-hundred-honest.bin",
			"size": int64(400 << 20), "plan": "channel_honest",
		})
		if ok, _ := sent["ok"].(bool); !ok {
			t.Fatalf("the 400 MiB channel offer did not pass the Broker: %v", sent)
		}
		offerID, _ := sent["offer_id"].(string)
		fileLimitsWaitNotice(t, receiver, "offered", offerID)
		fileSendAccept(t, receiver, offerID)
		fa.waitEvent("accepted", "alpha", offerID, fileSendOfferBound)

		receiveDir := fileLimitsReceiveDir(receiverWorkdir)
		fileLimitsPartAllocated(t, receiveDir)
		fa.waitWhere("100 MiB sent", 3*time.Minute, func(object map[string]any) bool {
			if event, _ := object["event"].(string); event != "piece_sent" {
				return false
			}
			if got, _ := object["offer_id"].(string); got != offerID {
				return false
			}
			offset, _ := object["offset"].(float64)
			bytes, _ := object["bytes"].(float64)
			return offset+bytes >= float64(100<<20)
		})
		_, allocated := fileLimitsPartAllocated(t, receiveDir)
		if allocated > 164<<20 {
			t.Fatalf("the part file holds %d allocated bytes after 100 MiB was sent, want at most 164 MiB", allocated)
		}
	})
}

// TestREQFileTransfer064_AuditFileSecurityEvents checks that each file security
// event is recorded in the Broker's audit log.
func TestREQFileTransfer064_AuditFileSecurityEvents(t *testing.T) {
	t.Parallel()
	host, listen, _ := fileHostileStartNode(t, "file-limits-064", "fileB", "", nil)
	receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
	receiverName, receiverRef := fileHostileTarget(t, receiverOut)
	fa := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
	fa.register("alpha", "alpha", fileSendTopic)

	tokenData := []byte("token mismatch content\n")
	tokenSent := fa.offer("alpha", map[string]any{
		"to": receiverOut.Self, "file_name": "token.txt",
		"size": len(tokenData), "sha256": fileSendSHA256(tokenData),
		"data": string(tokenData), "media_type": "text/plain",
		"plan": "wrong_token_inline",
	})
	tokenID, _ := tokenSent["offer_id"].(string)
	if ok, _ := tokenSent["ok"].(bool); !ok {
		t.Fatalf("the wrong-token offer did not pass the Broker: %v", tokenSent)
	}
	fileLimitsWaitNotice(t, receiver, "offered", tokenID)
	fileSendAccept(t, receiver, tokenID)
	_, tokenNotice := fileLimitsWaitNotice(t, receiver, "failed", tokenID)
	if got := fileLimitsReason(tokenNotice); got != "token_rejected" {
		t.Fatalf("the token failure reason is %q, want token_rejected", got)
	}

	digestData := []byte("wrong digest content\n")
	digestSent := fa.offer("alpha", map[string]any{
		"to": receiverOut.Self, "file_name": "digest.txt",
		"size": len(digestData), "sha256": fileSendSHA256(digestData),
		"data": string(digestData), "media_type": "text/plain",
		"plan": "inline_bad_digest",
	})
	digestID, _ := digestSent["offer_id"].(string)
	if ok, _ := digestSent["ok"].(bool); !ok {
		t.Fatalf("the wrong-digest offer did not pass the Broker: %v", digestSent)
	}
	fileLimitsWaitNotice(t, receiver, "offered", digestID)
	fileSendAccept(t, receiver, digestID)
	_, digestNotice := fileLimitsWaitNotice(t, receiver, "failed", digestID)
	if got := fileLimitsReason(digestNotice); got != "checksum_mismatch" {
		t.Fatalf("the digest failure reason is %q, want checksum_mismatch", got)
	}

	// file_send_refused: a local agent's send under a never-send entry.
	secretDir := filepath.Join(receiverWorkdir, "secret")
	secretPath := filepath.Join(secretDir, "secret.txt")
	fileLimitsWrite(t, host, secretPath, []byte("secret\n"), 0o600)
	receiver.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "['" + secretDir + "']"}).MustOK(t)
	if res := receiver.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": secretPath}); !res.IsError {
		t.Fatalf("the send under never_send succeeded: %s", res.Text)
	}

	// file_write_refused: an offer to a no-write receiving directory.
	senderWorkspace := fileLimitsWorkspace(t, host)
	sender, senderOut := fileLimitsWorker(t, host, "gamma", senderWorkspace, nil)
	okPath := filepath.Join(senderWorkspace, "ok.txt")
	fileLimitsWrite(t, host, okPath, []byte("ok\n"), 0o644)
	receiver.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "[]"}).MustOK(t)
	receiver.Call(t, "set_config", map[string]any{"key": "files.no_write_dirs", "value": "['" + receiverWorkdir + "']"}).MustOK(t)
	writeOffer := fileSendSend(t, sender, receiverOut.Self, okPath, "")
	_, writeNotice := fileLimitsWaitNotice(t, receiver, "declined", writeOffer.OfferID)
	if got := fileLimitsReason(writeNotice); got != "write_refused" {
		t.Fatalf("the write refusal reason is %q, want write_refused", got)
	}
	_ = senderOut

	// file_transfer_refused: a test peer's offer breaking the offer check.
	f, fpFake := fileHostilePairPeer(t, host, listen)
	fileHostilePublish(t, receiver, f, fileSendTopic, "peer-sender", "abcdef")
	badID := "22222222-2222-4222-8222-222222222222"
	spec := fileHostileOffer(badID, "link.txt", 1, fileSendSHA256([]byte("x")))
	spec["name"] = "../conftest.py"
	sent := fileHostileSendFile(t, f, "peer-sender", "abcdef", receiverName, receiverRef, spec)
	fileHostileReqOutcome(t, sent, false, "invalid_argument")

	wanted := []localpb.AuditEventKind{
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
		localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED,
	}
	harness.Eventually(t, harness.EventTimeout, "the audit log holds each file security event once", func() (bool, string) {
		events := fileLimitsAuditEvents(t, host)
		records := map[localpb.AuditEventKind]int{}
		effective := map[localpb.AuditEventKind]uint64{}
		for _, event := range events {
			records[event.GetEvent()]++
			effective[event.GetEvent()] += fileLimitsAuditEffectiveCount(event)
		}
		for _, kind := range wanted {
			if records[kind] != 1 || effective[kind] != 1 {
				return false, fmt.Sprintf("%s has %d records with effective count %d, want 1 record of count 1", ctAuditKindName(kind), records[kind], effective[kind])
			}
		}
		return true, ""
	})
	_ = fpFake
	_ = receiverWorkdir
}

// TestREQFileTransfer094_AuditRecordMembers checks each file security record's
// members, that it names the local agent in its own target member, and that a
// peer's controlled strings never reach the audit log.
func TestREQFileTransfer094_AuditRecordMembers(t *testing.T) {
	t.Parallel()
	host, listen, _ := fileHostileStartNode(t, "file-limits-094", "fileB", "", nil)
	receiver, receiverOut, receiverWorkdir := fileSendReceiver(t, host, "beta")
	receiverName, receiverRef := fileHostileTarget(t, receiverOut)
	username := fileSendAccountName(t)
	fa := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
	fa.register("alpha", "alpha", fileSendTopic)

	// token_rejected and content_mismatch from test-adapter senders.
	tokenData := []byte("token-mismatch-content-094\n")
	tokenSent := fa.offer("alpha", map[string]any{
		"to": receiverOut.Self, "file_name": "token.txt",
		"size": len(tokenData), "sha256": fileSendSHA256(tokenData),
		"data": string(tokenData), "media_type": "text/plain",
		"plan": "wrong_token_inline",
	})
	tokenID, _ := tokenSent["offer_id"].(string)
	if ok, _ := tokenSent["ok"].(bool); !ok {
		t.Fatalf("the wrong-token offer did not pass the Broker: %v", tokenSent)
	}
	fileLimitsWaitNotice(t, receiver, "offered", tokenID)
	fileSendAccept(t, receiver, tokenID)
	fileLimitsWaitNotice(t, receiver, "failed", tokenID)

	digestData := []byte("wrong-digest-content-094\n")
	digestSent := fa.offer("alpha", map[string]any{
		"to": receiverOut.Self, "file_name": "digest.txt",
		"size": len(digestData), "sha256": fileSendSHA256(digestData),
		"data": string(digestData), "media_type": "text/plain",
		"plan": "inline_bad_digest",
	})
	digestID, _ := digestSent["offer_id"].(string)
	if ok, _ := digestSent["ok"].(bool); !ok {
		t.Fatalf("the wrong-digest offer did not pass the Broker: %v", digestSent)
	}
	fileLimitsWaitNotice(t, receiver, "offered", digestID)
	fileSendAccept(t, receiver, digestID)
	fileLimitsWaitNotice(t, receiver, "failed", digestID)

	// file_send_refused: local resolved path.
	secretDir := filepath.Join(receiverWorkdir, "secret")
	secretPath := filepath.Join(secretDir, "secret.txt")
	fileLimitsWrite(t, host, secretPath, []byte("secret-content-094\n"), 0o600)
	resolvedSecret, err := filepath.EvalSymlinks(secretPath)
	if err != nil {
		t.Fatalf("resolving the secret path: %v", err)
	}
	receiver.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "['" + secretDir + "']"}).MustOK(t)
	if res := receiver.Call(t, "send_file", map[string]any{"to": receiverOut.Self, "path": secretPath}); !res.IsError {
		t.Fatalf("the send under never_send succeeded: %s", res.Text)
	}

	// file_write_refused: local resolved receiving directory.
	senderWorkspace := fileLimitsWorkspace(t, host)
	sender, _ := fileLimitsWorker(t, host, "gamma", senderWorkspace, nil)
	okPath := filepath.Join(senderWorkspace, "ok.txt")
	fileLimitsWrite(t, host, okPath, []byte("ok-content-094\n"), 0o644)
	receiver.Call(t, "set_config", map[string]any{"key": "files.never_send", "value": "[]"}).MustOK(t)
	receiver.Call(t, "set_config", map[string]any{"key": "files.no_write_dirs", "value": "['" + receiverWorkdir + "']"}).MustOK(t)
	writeOffer := fileSendSend(t, sender, receiverOut.Self, okPath, "")
	fileLimitsWaitNotice(t, receiver, "declined", writeOffer.OfferID)
	resolvedWorkdir, err := filepath.EvalSymlinks(receiverWorkdir)
	if err != nil {
		t.Fatalf("resolving the receiving workdir: %v", err)
	}
	resolvedReceive := filepath.Join(resolvedWorkdir, ".peers-received")

	// file_transfer_refused: a peer's offer with an invalid name.
	f, fpFake := fileHostilePairPeer(t, host, listen)
	fileHostilePublish(t, receiver, f, fileSendTopic, "peer-sender", "abcdef")
	badName := "../conftest.py"
	badID := "33333333-3333-4333-8333-333333333333"
	spec := fileHostileOffer(badID, "link.txt", 1, fileSendSHA256([]byte("x")))
	spec["name"] = badName
	sent := fileHostileSendFile(t, f, "peer-sender", "abcdef", receiverName, receiverRef, spec)
	fileHostileReqOutcome(t, sent, false, "invalid_argument")

	// A second peer sends an offer with an invalid name and an invalid offer id.
	f2, fpFake2 := fileHostilePairPeer(t, host, listen)
	fileHostilePublish(t, receiver, f2, fileSendTopic, "peer-sender-2", "123456")
	invalidID := "not-a-uuid-094"
	spec2 := fileHostileOffer(invalidID, "link.txt", 1, fileSendSHA256([]byte("y")))
	spec2["name"] = badName
	sent2 := fileHostileSendFile(t, f2, "peer-sender-2", "123456", receiverName, receiverRef, spec2)
	fileHostileReqOutcome(t, sent2, false, "invalid_argument")

	targetAddr := receiverOut.SelfUniqueAddress
	var events []*localpb.AuditEvent
	harness.Eventually(t, harness.EventTimeout, "the audit log holds all file security records", func() (bool, string) {
		events = fileLimitsAuditEvents(t, host)
		want := map[localpb.AuditEventKind]int{
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED:   1,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH: 1,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED:     1,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED:    1,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED: 2,
		}
		got := map[localpb.AuditEventKind]int{}
		for _, event := range events {
			got[event.GetEvent()]++
		}
		for kind, count := range want {
			if got[kind] != count {
				return false, fmt.Sprintf("%s has %d records, want %d", ctAuditKindName(kind), got[kind], count)
			}
		}
		return true, ""
	})

	for _, event := range events {
		switch event.GetEvent() {
		case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED:
			if n := fileLimitsAuditEffectiveCount(event); n != 1 {
				t.Fatalf("%s record has count %d, want 1", ctAuditKindName(event.GetEvent()), n)
			}
		}
	}
	byKind := map[localpb.AuditEventKind][]*localpb.AuditEvent{}
	for _, event := range events {
		byKind[event.GetEvent()] = append(byKind[event.GetEvent()], event)
	}
	checkTarget := func(event *localpb.AuditEvent) {
		t.Helper()
		target := event.GetTarget()
		if target == nil {
			t.Fatalf("%s record has no target: %+v", ctAuditKindName(event.GetEvent()), event)
		}
		if target.GetAddress() != targetAddr {
			t.Fatalf("%s target address = %q, want %q", ctAuditKindName(event.GetEvent()), target.GetAddress(), targetAddr)
		}
		if target.GetAccount() != username {
			t.Fatalf("%s target account = %q, want %q", ctAuditKindName(event.GetEvent()), target.GetAccount(), username)
		}
	}

	tokenEvent := byKind[localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED][0]
	checkTarget(tokenEvent)
	if tokenEvent.GetActor() != "" || tokenEvent.GetAccount() != "" || tokenEvent.GetPeer() != nil {
		t.Fatalf("token_rejected record has actor %q account %q peer %v, want both empty and no peer", tokenEvent.GetActor(), tokenEvent.GetAccount(), tokenEvent.GetPeer())
	}
	if !strings.Contains(tokenEvent.GetDetail(), "token_rejected") || !strings.Contains(tokenEvent.GetDetail(), tokenID) {
		t.Fatalf("token_rejected detail = %q, want reason and offer %s", tokenEvent.GetDetail(), tokenID)
	}

	digestEvent := byKind[localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH][0]
	checkTarget(digestEvent)
	if digestEvent.GetActor() != "" || digestEvent.GetAccount() != "" || digestEvent.GetPeer() != nil {
		t.Fatalf("content_mismatch record has actor %q account %q peer %v, want both empty and no peer", digestEvent.GetActor(), digestEvent.GetAccount(), digestEvent.GetPeer())
	}
	if !strings.Contains(digestEvent.GetDetail(), "content_mismatch") || !strings.Contains(digestEvent.GetDetail(), digestID) {
		t.Fatalf("content_mismatch detail = %q, want reason and offer %s", digestEvent.GetDetail(), digestID)
	}

	sendEvent := byKind[localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED][0]
	checkTarget(sendEvent)
	if sendEvent.GetActor() != targetAddr || sendEvent.GetAccount() != username || sendEvent.GetPeer() != nil {
		t.Fatalf("send_refused record has actor %q account %q peer %v", sendEvent.GetActor(), sendEvent.GetAccount(), sendEvent.GetPeer())
	}
	if sendEvent.GetDetail() != resolvedSecret {
		t.Fatalf("send_refused detail = %q, want the resolved local path %q", sendEvent.GetDetail(), resolvedSecret)
	}

	writeEvent := byKind[localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED][0]
	checkTarget(writeEvent)
	if writeEvent.GetActor() != targetAddr || writeEvent.GetAccount() != username || writeEvent.GetPeer() != nil {
		t.Fatalf("write_refused record has actor %q account %q peer %v", writeEvent.GetActor(), writeEvent.GetAccount(), writeEvent.GetPeer())
	}
	if writeEvent.GetDetail() != resolvedReceive {
		t.Fatalf("write_refused detail = %q, want the resolved local path %q", writeEvent.GetDetail(), resolvedReceive)
	}

	// The peer's file_transfer_refused records leave actor and account empty,
	// name the local agent in target, and hold neither the offered name nor
	// the malformed id.
	checkPeerFailure := func(event *localpb.AuditEvent, fp, badOfferID, offerText, failedField string) {
		t.Helper()
		checkTarget(event)
		if event.GetActor() != "" || event.GetAccount() != "" {
			t.Fatalf("peer refusal record has actor %q account %q, want both empty", event.GetActor(), event.GetAccount())
		}
		if event.GetPeer() == nil || fileLimitsHex(event.GetPeer().GetFingerprint()) != fp {
			t.Fatalf("peer refusal record names peer %v, want %s", event.GetPeer(), fp)
		}
		detail := event.GetDetail()
		if !strings.Contains(detail, "invalid_argument") {
			t.Fatalf("peer refusal detail %q does not state the reason invalid_argument", detail)
		}
		if !strings.Contains(detail, offerText) {
			t.Fatalf("peer refusal detail %q does not hold %q", detail, offerText)
		}
		if !fileHostileAuditNamesMember(detail, failedField) {
			t.Fatalf("peer refusal detail %q does not name the failed field %s", detail, failedField)
		}
		for _, forbidden := range []string{
			badName, "/home/alice/link.txt", "/srv/data/link.txt", "link.txt",
		} {
			if strings.Contains(detail, forbidden) {
				t.Fatalf("peer refusal detail %q holds the peer's value %q", detail, forbidden)
			}
		}
		if badOfferID != "" && strings.Contains(detail, badOfferID) {
			t.Fatalf("peer refusal detail %q holds the malformed offer id", detail)
		}
	}
	peerRecords := byKind[localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED]
	var firstPeer, secondPeer *localpb.AuditEvent
	for _, event := range peerRecords {
		if event.GetPeer() == nil {
			continue
		}
		switch fileLimitsHex(event.GetPeer().GetFingerprint()) {
		case fpFake:
			firstPeer = event
		case fpFake2:
			secondPeer = event
		}
	}
	if firstPeer == nil || secondPeer == nil {
		t.Fatalf("the audit log lacks a refusal record for each peer: first %v second %v", firstPeer, secondPeer)
	}
	checkPeerFailure(firstPeer, fpFake, "", badID, "name")
	checkPeerFailure(secondPeer, fpFake2, invalidID, "malformed offer id", "offer_id")

	for _, event := range events {
		detail := event.GetDetail()
		for _, forbidden := range []string{
			string(tokenData), string(digestData), "token-mismatch-content-094", "wrong-digest-content-094",
			"secret-content-094", "ok-content-094", "token.txt", "digest.txt",
			"link.txt", "/home/alice/link.txt", "/srv/data/link.txt",
		} {
			if strings.Contains(detail, forbidden) {
				t.Fatalf("%s detail %q holds %q", ctAuditKindName(event.GetEvent()), detail, forbidden)
			}
		}
		if event.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED &&
			event.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED &&
			strings.Contains(detail, resolvedSecret) {
			t.Fatalf("%s detail %q holds the sender's local path", ctAuditKindName(event.GetEvent()), detail)
		}
	}
}

// ctHex formats a fingerprint as hexadecimal lowercase.
func fileLimitsHex(fp []byte) string {
	const digits = "0123456789abcdef"
	out := make([]byte, 0, len(fp)*2)
	for _, b := range fp {
		out = append(out, digits[b>>4], digits[b&0x0f])
	}
	return string(out)
}

// fileLimitsWaitVisible waits until observer lists an agent named name in topic
// and returns its address.
func fileLimitsWaitVisible(t *testing.T, observer *harness.Session, topic, name string) string {
	t.Helper()
	var address string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "agent "+name+" is visible to the observer", func(deadline time.Time) (bool, string) {
		out, state := pollDecode[mcpserver.ListAgentsOut](t, deadline, observer, "list_agents", map[string]any{"topic": topic})
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			gotName, _, _ := chatSplitAddress(agent.Address)
			if gotName == name {
				address = agent.Address
				return true, ""
			}
		}
		return false, name + " is not listed"
	})
	return address
}

// fileLimitsSmallOffer returns offer fields to target with a one-byte file.
func fileLimitsSmallOffer(to string) map[string]any {
	return map[string]any{
		"to": to, "file_name": "f.bin", "size": 1,
		"sha256": strings.Repeat("0", 64),
	}
}

// TestREQFileTransfer027_OpenOfferCapsPerAgent checks the caps on one agent's
// open offers in each direction and across peers.
func TestREQFileTransfer027_OpenOfferCapsPerAgent(t *testing.T) {
	t.Parallel()

	t.Run("65th pending outgoing offer", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		faA := fileLimitsStartFileAgent(t, a, fileLimitsWorkspace(t, a))
		faB := fileLimitsStartFileAgent(t, b, fileLimitsWorkspace(t, b))
		faA.register("alpha", "alpha", fileSendTopic)
		observer, _ := fileLimitsWorker(t, a, "observer", fileLimitsWorkspace(t, a), nil)
		targets := make([]string, 0, 9)
		for i := 0; i < 9; i++ {
			name := fmt.Sprintf("t%d", i)
			faB.register(fmt.Sprintf("t%d", i), name, fileSendTopic)
			targets = append(targets, fileLimitsWaitVisible(t, observer, fileSendTopic, name))
		}
		for i := 0; i < 8; i++ {
			event := faA.offerBatch("alpha", fileLimitsSmallOffer(targets[i]), 8)
			if ok, _ := event["ok"].(bool); !ok {
				t.Fatalf("batch %d did not send all 8 offers: %v", i, event)
			}
		}
		sent := faA.offer("alpha", fileLimitsSmallOffer(targets[8]))
		if ok, _ := sent["ok"].(bool); ok {
			t.Fatalf("the 65th pending offer was sent: %v", sent)
		}
		if code, _ := sent["code"].(string); code != "busy" {
			t.Fatalf("the 65th offer failure code is %q, want busy: %v", code, sent)
		}
	})

	t.Run("60 pending and 4 accepted outgoing offers", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		faA := fileLimitsStartFileAgent(t, a, fileLimitsWorkspace(t, a))
		faB := fileLimitsStartFileAgent(t, b, fileLimitsWorkspace(t, b))
		faA.register("alpha", "alpha", fileSendTopic)
		observer, _ := fileLimitsWorker(t, a, "observer", fileLimitsWorkspace(t, a), nil)
		targets := make([]string, 0, 9)
		for i := 0; i < 9; i++ {
			name := fmt.Sprintf("t%d", i)
			faB.register(fmt.Sprintf("t%d", i), name, fileSendTopic)
			targets = append(targets, fileLimitsWaitVisible(t, observer, fileSendTopic, name))
		}
		accepted := map[string]any{
			"to": targets[0], "file_name": "channel.bin",
			"size": int64(1 << 20), "sha256": strings.Repeat("0", 64),
			"plan": "nothing_after_accept",
		}
		for i := 0; i < 4; i++ {
			sent := faA.offer("alpha", accepted)
			if ok, _ := sent["ok"].(bool); !ok {
				t.Fatalf("accepted offer %d was not sent: %v", i, sent)
			}
			offerID, _ := sent["offer_id"].(string)
			faB.waitEvent("offer", "t0", offerID, fileSendOfferBound)
			accept := faB.accept("t0", offerID, "no_open", nil)
			if ok, _ := accept["ok"].(bool); !ok {
				t.Fatalf("accept of offer %d failed: %v", i, accept)
			}
			if ok, _ := faA.waitEvent("accepted", "alpha", offerID, fileSendOfferBound)["ok"].(bool); !ok {
				t.Fatalf("the sender did not see offer %d accepted", i)
			}
		}
		pendingBatch := faA.offerBatch("alpha", fileLimitsSmallOffer(targets[0]), 4)
		if ok, _ := pendingBatch["ok"].(bool); !ok {
			t.Fatalf("the 4 pending offers to t0 were not sent: %v", pendingBatch)
		}
		for i := 1; i < 8; i++ {
			event := faA.offerBatch("alpha", fileLimitsSmallOffer(targets[i]), 8)
			if ok, _ := event["ok"].(bool); !ok {
				t.Fatalf("the 8 pending offers to t%d were not sent: %v", i, event)
			}
		}
		sent := faA.offer("alpha", fileLimitsSmallOffer(targets[8]))
		if ok, _ := sent["ok"].(bool); ok {
			t.Fatalf("the 65th offer was sent: %v", sent)
		}
		if code, _ := sent["code"].(string); code != "busy" {
			t.Fatalf("the 65th offer failure code is %q, want busy: %v", code, sent)
		}
	})

	t.Run("65th incoming offer from nine peers", func(t *testing.T) {
		t.Parallel()
		a, b, _, listenB, _, _ := fileHostilePairedHosts(t, "", "", nil, nil)
		_ = a
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		receiverName, receiverRef := fileHostileTarget(t, receiverOut)
		validSHA := fileSendSHA256([]byte("x"))
		for i := 0; i < 8; i++ {
			f, _ := fileHostilePairPeer(t, b, listenB)
			member := fmt.Sprintf("sender%d", i)
			ref := fmt.Sprintf("%06x", 0x100000+i)
			fileHostilePublish(t, receiver, f, fileSendTopic, member, ref)
			for j := 0; j < 8; j++ {
				id := fmt.Sprintf("41000000-0000-4000-8000-%012d", i*100+j)
				sent := fileHostileSendFile(t, f, member, ref, receiverName, receiverRef,
					fileHostileOffer(id, "offer.txt", 1, validSHA))
				if !sent.Delivered {
					t.Fatalf("peer %d offer %d was not delivered: %+v", i, j, sent)
				}
			}
		}
		// The receiver has 64 open incoming offers from eight peers; a ninth
		// peer's offer is refused busy to its sending agent.
		observerA, _ := fileLimitsWorker(t, a, "observer", fileLimitsWorkspace(t, a), nil)
		faA := fileLimitsStartFileAgent(t, a, fileLimitsWorkspace(t, a))
		faA.register("alpha", "alpha", fileSendTopic)
		betaAddr := fileLimitsWaitVisible(t, observerA, fileSendTopic, "beta")
		sent := faA.offer("alpha", fileLimitsSmallOffer(betaAddr))
		if ok, _ := sent["ok"].(bool); ok {
			t.Fatalf("the ninth peer's offer was sent: %v", sent)
		}
		if code, _ := sent["code"].(string); code != "busy" {
			t.Fatalf("the ninth peer's offer failure code is %q, want busy: %v", code, sent)
		}
	})
}

// TestREQFileTransfer090_IncomingCapPerSendingBroker checks the cap of eight
// open incoming offers from one sending Broker to one local agent.
func TestREQFileTransfer090_IncomingCapPerSendingBroker(t *testing.T) {
	t.Parallel()

	t.Run("nine pending offers", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		observer, _ := fileLimitsWorker(t, a, "observer", fileLimitsWorkspace(t, a), nil)
		faA := fileLimitsStartFileAgent(t, a, fileLimitsWorkspace(t, a))
		faA.register("alpha", "alpha", fileSendTopic)
		target := fileLimitsWaitVisible(t, observer, fileSendTopic, "beta")
		_ = receiverOut
		for i := 0; i < 8; i++ {
			sent := faA.offer("alpha", fileLimitsSmallOffer(target))
			if ok, _ := sent["ok"].(bool); !ok {
				t.Fatalf("offer %d was not sent: %v", i, sent)
			}
			offerID, _ := sent["offer_id"].(string)
			fileLimitsWaitNotice(t, receiver, "offered", offerID)
		}
		sent := faA.offer("alpha", fileLimitsSmallOffer(target))
		if ok, _ := sent["ok"].(bool); ok {
			t.Fatalf("the ninth offer was sent: %v", sent)
		}
		if code, _ := sent["code"].(string); code != "busy" {
			t.Fatalf("the ninth offer failure code is %q, want busy: %v", code, sent)
		}
		fileSendNoNotice(t, receiver)
	})

	t.Run("eight accepted offers that send nothing", func(t *testing.T) {
		t.Parallel()
		a, b, _, _ := fileLimitsPair(t, "", "", nil, nil)
		receiver, receiverOut, _ := fileSendReceiver(t, b, "beta")
		observer, _ := fileLimitsWorker(t, a, "observer", fileLimitsWorkspace(t, a), nil)
		faA := fileLimitsStartFileAgent(t, a, fileLimitsWorkspace(t, a))
		faA.register("alpha", "alpha", fileSendTopic)
		target := fileLimitsWaitVisible(t, observer, fileSendTopic, "beta")
		_ = receiverOut
		channelOffer := map[string]any{
			"to": target, "file_name": "channel.bin",
			"size": int64(1 << 20), "sha256": strings.Repeat("0", 64),
			"plan": "nothing_after_accept",
		}
		for i := 0; i < 8; i++ {
			sent := faA.offer("alpha", channelOffer)
			if ok, _ := sent["ok"].(bool); !ok {
				t.Fatalf("offer %d was not sent: %v", i, sent)
			}
			offerID, _ := sent["offer_id"].(string)
			fileLimitsWaitNotice(t, receiver, "offered", offerID)
			fileSendAccept(t, receiver, offerID)
			if ok, _ := faA.waitEvent("accepted", "alpha", offerID, fileSendOfferBound)["ok"].(bool); !ok {
				t.Fatalf("offer %d was not accepted", i)
			}
		}
		sent := faA.offer("alpha", fileLimitsSmallOffer(target))
		if ok, _ := sent["ok"].(bool); ok {
			t.Fatalf("the ninth offer was sent: %v", sent)
		}
		if code, _ := sent["code"].(string); code != "busy" {
			t.Fatalf("the ninth offer failure code is %q, want busy: %v", code, sent)
		}
	})
}

// TestREQFileTransfer091_PeerIncomingCap checks the cap of 256 open incoming
// offers from one peer Broker. A fake peer sends the offers, so no local
// sending-Broker cap can stand in for B's incoming per-peer cap; the refusal
// message names that cap.
func TestREQFileTransfer091_PeerIncomingCap(t *testing.T) {
	t.Parallel()
	host, listen, _ := fileHostileStartNode(t, "file-limits-091", "fileB", "", nil)
	observer, _ := fileLimitsWorker(t, host, "observer", fileLimitsWorkspace(t, host), nil)
	faB := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
	type target struct{ name, ref string }
	targets := make([]target, 0, 33)
	for i := 0; i < 33; i++ {
		name := fmt.Sprintf("beta%d", i)
		reg := faB.register(name, name, fileSendTopic)
		unique, _ := reg["unique_address"].(string)
		gotName, ref, _ := chatSplitAddress(unique)
		if gotName != name || ref == "" {
			t.Fatalf("beta %d registered as %q, want %s [ref]", i, unique, name)
		}
		targets = append(targets, target{name: name, ref: ref})
	}
	f, _ := fileHostilePairPeer(t, host, listen)
	fileHostilePublish(t, observer, f, fileSendTopic, "peer-sender", "abcdef")
	validSHA := fileSendSHA256([]byte("x"))
	nextID := 0
	sendOffer := func(to target) *fakePeerWire {
		id := fmt.Sprintf("46000000-0000-4000-8000-%012d", nextID)
		nextID++
		return fileHostileSendFile(t, f, "peer-sender", "abcdef", to.name, to.ref,
			fileHostileOffer(id, "offer.txt", 1, validSHA))
	}
	for i := 0; i < 32; i++ {
		for j := 0; j < 8; j++ {
			if sent := sendOffer(targets[i]); !sent.Delivered {
				t.Fatalf("offer %d to %s was not delivered: %+v", j, targets[i].name, sent)
			}
		}
	}
	sent := sendOffer(targets[32])
	if sent.Delivered {
		t.Fatalf("the 257th offer was delivered: %+v", sent)
	}
	if sent.Code != "busy" {
		t.Fatalf("the 257th offer failure code is %q, want busy: %+v", sent.Code, sent)
	}
	if !strings.Contains(sent.Message, "too many open file offers from your Broker") {
		t.Fatalf("the 257th offer refusal %q does not name the incoming per-peer cap", sent.Message)
	}
}

// TestREQFileTransfer112_OutgoingCapPerPeer checks the cap of 256 open
// outgoing offers from one Broker to one peer Broker.
func TestREQFileTransfer112_OutgoingCapPerPeer(t *testing.T) {
	t.Parallel()
	a, b, _, _ := fileLimitsPair(t, "", "", nil, map[string]string{"PEERS_TEST_NO_INCOMING_OFFER_CAPS": "1"})
	faA := fileLimitsStartFileAgent(t, a, fileLimitsWorkspace(t, a))
	faB := fileLimitsStartFileAgent(t, b, fileLimitsWorkspace(t, b))
	observer, _ := fileLimitsWorker(t, a, "observer", fileLimitsWorkspace(t, a), nil)
	for i := 0; i < 8; i++ {
		faA.register(fmt.Sprintf("alpha%d", i), fmt.Sprintf("alpha%d", i), fileSendTopic)
	}
	targets := make([]string, 0, 33)
	for i := 0; i < 33; i++ {
		name := fmt.Sprintf("beta%d", i)
		faB.register(fmt.Sprintf("beta%d", i), name, fileSendTopic)
		targets = append(targets, fileLimitsWaitVisible(t, observer, fileSendTopic, name))
	}
	for sender := 0; sender < 8; sender++ {
		for slot := 0; slot < 4; slot++ {
			to := targets[sender*4+slot]
			event := faA.offerBatch(fmt.Sprintf("alpha%d", sender), fileLimitsSmallOffer(to), 8)
			if ok, _ := event["ok"].(bool); !ok {
				t.Fatalf("sender %d batch to %s was refused: %v", sender, to, event)
			}
		}
	}
	const refusedOfferID = "47000000-0000-4000-8000-000000000001"
	const refusedMessageID = "47000000-0000-4000-8000-000000000002"
	fields := fileLimitsSmallOffer(targets[32])
	fields["offer_id"] = refusedOfferID
	fields["message_id"] = refusedMessageID
	sent := faA.offer("alpha0", fields)
	if ok, _ := sent["ok"].(bool); ok {
		t.Fatalf("the 257th offer was sent: %v", sent)
	}
	if code, _ := sent["code"].(string); code != "busy" {
		t.Fatalf("the 257th offer failure code is %q, want busy: %v", code, sent)
	}
	if msg, _ := sent["message"].(string); !strings.Contains(msg, "too many open file offers to Broker") {
		t.Fatalf("the 257th offer refusal %q does not name the outgoing per-peer cap", msg)
	}
	harness.Eventually(t, harness.EventTimeout, "Broker A refuses the 257th offer under the outgoing per-peer cap", func() (bool, string) {
		for _, line := range fileLimitsLogLines(t, a, "send") {
			if line["message_id"] != refusedMessageID {
				continue
			}
			if result, _ := line["result"].(string); result != "busy" {
				return false, "Broker A logged send result " + result + ", want busy"
			}
			return true, ""
		}
		return false, "Broker A logged no send for " + refusedMessageID
	})
	if strings.Contains(string(b.BrokerLog(t)), refusedMessageID) {
		t.Fatal("Broker B's log holds the 257th offer message id, want it refused by Broker A before the link")
	}
}

// TestREQFileTransfer114_LocalMessageLimit checks the per-pair file message
// limit between two agents of one Broker.
func TestREQFileTransfer114_LocalMessageLimit(t *testing.T) {
	t.Parallel()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-limits-114"})
	chatBroker(t, host, "local")
	fa := fileLimitsStartFileAgent(t, host, fileLimitsWorkspace(t, host))
	fa.register("alpha", "alpha", fileSendTopic)
	betaReg := fa.register("beta", "beta", fileSendTopic)
	fa.register("third", "third", fileSendTopic)
	betaAddr, _ := betaReg["address"].(string)
	if betaAddr == "" {
		t.Fatalf("beta registered with no address: %v", betaReg)
	}
	event := fa.offerBatch("alpha", fileLimitsSmallOffer(betaAddr), 10)
	if ok, _ := event["ok"].(bool); !ok {
		t.Fatalf("the 10 offers within the limit were refused: %v", event)
	}
	sent := fa.offer("alpha", fileLimitsSmallOffer(betaAddr))
	if ok, _ := sent["ok"].(bool); ok {
		t.Fatalf("the 11th offer was sent: %v", sent)
	}
	if code, _ := sent["code"].(string); code != "quota_exceeded" {
		t.Fatalf("the 11th offer failure code is %q, want quota_exceeded: %v", code, sent)
	}
	third := fa.offer("third", fileLimitsSmallOffer(betaAddr))
	if ok, _ := third["ok"].(bool); !ok {
		t.Fatalf("the third agent's offer was refused: %v", third)
	}
	_ = fileLimitsWaitVisible
}

// fileLimitsWaitNoticeFrame waits for a file-transfer notice with event and
// offerID and returns its raw content, fixed line and JSON object.
func fileLimitsWaitNoticeFrame(t *testing.T, s *harness.Session, event, offerID string) (string, string, map[string]any) {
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
		fixed, object := fileSendParseNotice(t, frame.Content)
		gotEvent, _ := object["event"].(string)
		gotID, _ := object["offer_id"].(string)
		if gotEvent == event && (offerID == "" || gotID == offerID) {
			return frame.Content, fixed, object
		}
	}
}

// TestREQFileTransfer102_NoticeAndListBounds checks that an offer at every
// member's limit stays within the notice frame bound and that a long listing
// stays within the listing bound with shortened strings marked.
func TestREQFileTransfer102_NoticeAndListBounds(t *testing.T) {
	t.Parallel()
	host, listen, _ := fileHostileStartNode(t, "file-limits-102", "fileB", "", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, host, "beta")
	receiverName, receiverRef := fileHostileTarget(t, receiverOut)

	const peers = 17
	peerFPs := make([]*fakePeer, peers)
	peerAddrs := make([]string, peers)
	peerNames := make([]string, peers)
	peerRefs := make([]string, peers)
	for i := 0; i < peers; i++ {
		f, _ := fileHostilePairPeer(t, host, listen)
		name := fmt.Sprintf("p%d", i)
		ref := fmt.Sprintf("%06x", 0x500000+i)
		addr := fileHostilePublish(t, receiver, f, fileSendTopic, name, ref)
		peerFPs[i] = f
		peerAddrs[i] = addr
		peerNames[i] = name
		peerRefs[i] = ref
	}

	maxName := strings.Repeat("a", 255)
	maxMedia := strings.Repeat("m", 63) + "/" + strings.Repeat("n", 63)
	maxOwner := strings.Repeat("\x04", 256)
	maxNote := strings.Repeat("\x03", 2048) + strings.Repeat("\n", 2048)
	maxPath := "/" + strings.Repeat("\x01\n", 1919) + "\x01" + "/" + maxName
	maxRealPath := "/" + strings.Repeat("\x02\n", 1919) + "\x02" + "/" + maxName
	validSHA := fileSendSHA256([]byte("x"))
	specFor := func(id string) map[string]any {
		spec := fileHostileOffer(id, maxName, 1, validSHA)
		spec["path"] = maxPath
		spec["real_path"] = maxRealPath
		spec["media_type"] = maxMedia
		spec["owner"] = map[string]any{"uid": 1000, "name": maxOwner}
		spec["note"] = maxNote
		return spec
	}
	rawNotice := func(content string, object map[string]any, offerID string) string {
		t.Helper()
		body := chatEnvelopeBody(t, content)
		if size := envelope.FrameSize(envelope.FileNoticeSender, body); size > envelope.MaxFrameBytes {
			t.Fatalf("the offer notice for %s frames to %d bytes, want at most %d", offerID, size, envelope.MaxFrameBytes)
		}
		if got := strings.Count(body, "\n"); got != 1 {
			t.Fatalf("the offer notice for %s has %d newlines, want one", offerID, got)
		}
		for _, char := range []string{"\x01", "\x02", "\x03", "\x04"} {
			if strings.Contains(body, char) {
				t.Fatalf("the offer notice for %s carries unescaped control %q", offerID, char)
			}
		}
		for _, escaped := range []string{`\u0001`, `\u0002`, `\u0003`, `\u0004`, `\u000a`} {
			if !strings.Contains(body, escaped) {
				t.Fatalf("the offer notice for %s does not escape %s", offerID, escaped)
			}
		}
		source, _ := object["source"].(map[string]any)
		if source == nil {
			t.Fatalf("the offer notice for %s has no source object", offerID)
		}
		checkField := func(key, got, want string) {
			if got == want {
				return
			}
			if !strings.HasSuffix(got, " [truncated]") {
				t.Fatalf("the offer notice source %s is %d bytes, want the original %d bytes or a marked prefix: %.80q", key, len(got), len(want), got)
			}
			prefix := strings.TrimSuffix(got, " [truncated]")
			if !strings.HasPrefix(want, prefix) {
				t.Fatalf("the offer notice source %s is not a prefix of the offer value", key)
			}
		}
		for key, want := range map[string]string{
			"given_path": maxPath, "real_path": maxRealPath, "name": maxName,
			"media_type": maxMedia, "note": maxNote,
		} {
			got, _ := source[key].(string)
			checkField(key, got, want)
		}
		owner, _ := source["owner"].(map[string]any)
		ownerGot, _ := owner["name"].(string)
		checkField("owner.name", ownerGot, maxOwner)
		if !strings.Contains(body, " [truncated]") {
			t.Fatalf("the offer notice for %s truncates no field and marks none", offerID)
		}
		return body
	}

	// The first finished offer checks the notice's line and byte bounds and
	// carries every field.
	firstID := "42000000-0000-4000-8000-000000000001"
	if sent := fileHostileSendFile(t, peerFPs[0], peerNames[0], peerRefs[0], receiverName, receiverRef, specFor(firstID)); !sent.Delivered {
		t.Fatalf("the first offer was not delivered: %+v", sent)
	}
	content, _, object := fileLimitsWaitNoticeFrame(t, receiver, "offered", firstID)
	rawNotice(content, object, firstID)
	peerByIndex := make([]string, peers)
	if peer, _ := object["peer"].(string); peer != "" {
		peerByIndex[0] = peer
	}
	decline := receiver.Call(t, "decline_file", map[string]any{"offer_id": firstID})
	if decline.IsError {
		t.Fatalf("declining the first offer: %s", decline.Text)
	}

	// Send the remaining 99 finished offers: one more from peer 0, two from
	// each of peers 1 to 7, ten from each of peers 8 to 13, and eight from
	// each of peers 14 to 16. Per-peer totals then leave room for 8 pending
	// offers from each of peers 0 to 7.
	type finishedTask struct {
		peer int
		id   string
	}
	finished := make([]finishedTask, 0, 99)
	nextID := 2
	addFinished := func(peer, count int) {
		for i := 0; i < count; i++ {
			id := fmt.Sprintf("42000000-0000-4000-8000-%012d", nextID)
			nextID++
			finished = append(finished, finishedTask{peer: peer, id: id})
		}
	}
	addFinished(0, 1)
	for p := 1; p < 8; p++ {
		addFinished(p, 2)
	}
	for p := 8; p < 14; p++ {
		addFinished(p, 10)
	}
	for p := 14; p < 17; p++ {
		addFinished(p, 8)
	}
	for _, task := range finished {
		if sent := fileHostileSendFile(t, peerFPs[task.peer], peerNames[task.peer], peerRefs[task.peer], receiverName, receiverRef, specFor(task.id)); !sent.Delivered {
			t.Fatalf("offer %s from peer %d was not delivered: %+v", task.id, task.peer, sent)
		}
		content, _, object := fileLimitsWaitNoticeFrame(t, receiver, "offered", task.id)
		rawNotice(content, object, task.id)
		if peer, _ := object["peer"].(string); peerByIndex[task.peer] == "" {
			peerByIndex[task.peer] = peer
		}
		r := receiver.Call(t, "decline_file", map[string]any{"offer_id": task.id})
		if r.IsError {
			t.Fatalf("declining offer %s: %s", task.id, r.Text)
		}
	}

	// 64 pending offers, eight from each of peers 0 to 7.
	pendingIDs := make([]string, 0, 64)
	for p := 0; p < 8; p++ {
		for i := 0; i < 8; i++ {
			id := fmt.Sprintf("42000000-0000-4000-8000-%012d", nextID)
			nextID++
			if sent := fileHostileSendFile(t, peerFPs[p], peerNames[p], peerRefs[p], receiverName, receiverRef, specFor(id)); !sent.Delivered {
				t.Fatalf("pending offer %s from peer %d was not delivered: %+v", id, p, sent)
			}
			content, _, object := fileLimitsWaitNoticeFrame(t, receiver, "offered", id)
			rawNotice(content, object, id)
			if peer, _ := object["peer"].(string); peerByIndex[p] == "" {
				peerByIndex[p] = peer
			}
			pendingIDs = append(pendingIDs, id)
		}
	}

	r := receiver.Call(t, "list_transfers", nil)
	r.MustOK(t)
	if len(r.Structured) > envelope.MaxFrameBytes {
		t.Fatalf("the list_transfers result is %d bytes, want at most %d", len(r.Structured), envelope.MaxFrameBytes)
	}
	if len(r.Text) > envelope.MaxFrameBytes {
		t.Fatalf("the list_transfers text is %d bytes, want at most %d", len(r.Text), envelope.MaxFrameBytes)
	}
	out, err := harness.Decode[mcpserver.ListTransfersOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_transfers: %v", err)
	}
	if out.Truncated {
		t.Fatalf("list_transfers reports truncation for a %d-byte result below the %d-byte bound", len(r.Structured), envelope.MaxFrameBytes)
	}
	if len(out.Incoming) != 164 {
		t.Fatalf("list_transfers has %d incoming entries, want 164", len(out.Incoming))
	}
	pending := 0
	declined := 0
	for _, entry := range out.Incoming {
		switch entry.State {
		case "offered":
			pending++
		case "declined":
			declined++
		}
		name := string(entry.Name)
		if name != maxName {
			t.Fatalf("listing entry %s name is %d bytes, want the original %d bytes with truncated=false", entry.OfferID, len(name), len(maxName))
		}
		peer := string(entry.Peer)
		matched := false
		for p, addr := range peerAddrs {
			if peer == addr || peer == peerByIndex[p] {
				matched = true
				break
			}
		}
		if !matched {
			t.Fatalf("listing entry %s peer %q is not the sender address with truncated=false", entry.OfferID, peer)
		}
		reason := string(entry.Reason)
		wantReason := ""
		if entry.State == "declined" {
			wantReason = "declined"
		}
		if reason != wantReason {
			t.Fatalf("listing entry %s reason is %q, want %q with truncated=false", entry.OfferID, reason, wantReason)
		}
	}
	if pending != 64 || declined != 100 {
		t.Fatalf("list_transfers has %d offered and %d declined entries, want 64 and 100", pending, declined)
	}
	_ = pendingIDs
}
