//go:build e2e

package e2e

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/pkg/peers/localpb"
	"github.com/wangzw/peers/test/e2e/harness"
)

// fileDirectHost starts one host-local user Broker with the extra file
// configuration.
func fileDirectHost(t *testing.T, extra string) *harness.Node {
	t.Helper()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-direct"})
	start := host.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: harness.ConfigYAML(harness.FastTimers, "broker:\n  alias: solo\n  listen: \"\"\n"+extra),
	})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
	return host
}

func fileDirectLogLine(t *testing.T, host *harness.Node, offerID string) map[string]any {
	t.Helper()
	var found map[string]any
	harness.Eventually(t, harness.EventTimeout, "the run log holds the transfer line", func() (bool, string) {
		for _, line := range fileLimitsLogLines(t, host, "file_transfer_finished") {
			if line["offer_id"] == offerID {
				found = line
				return true, ""
			}
		}
		return false, "no line for offer " + offerID
	})
	return found
}

func fileDirectNoSecurityEvent(t *testing.T, host *harness.Node, offerID string) {
	t.Helper()
	for _, event := range fileLimitsAuditEvents(t, host) {
		switch event.GetEvent() {
		case localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED:
			t.Fatalf("the audit log holds security event %v for offer %s, want none", event.GetEvent(), offerID)
		}
	}
}

// TestREQFileTransfer036_SameBrokerDirectCopy checks that two agents of one
// Broker copy a channel file directly under a files.bandwidth far below the
// file size, record the run log path local, and never put content in the
// Broker's run log.
func TestREQFileTransfer036_SameBrokerDirectCopy(t *testing.T) {
	t.Parallel()
	host := fileDirectHost(t, "files:\n  bandwidth: 1024\n")
	sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
	receiver, receiverOut, _ := fileSendReceiver(t, host, "beta")

	data := fileRecvPattern(5 << 20)
	const marker = "DIRECT-COPY-SAME-UID-BROKER-CONTENT-MARKER-036"
	copy(data, marker)
	path := fileRecvWrite(t, host, senderWorkdir, "direct-copy.bin", data, 0o644)

	started := time.Now()
	offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
	if offer.Delivery != "channel" {
		t.Fatalf("the 5 MiB offer uses delivery %q, want channel", offer.Delivery)
	}
	fileSendNoticeEvent(t, receiver, "offered")
	transfer, got := fileSendReceive(t, receiver, host, offer.OfferID)
	elapsed := time.Since(started)
	if !bytes.Equal(got, data) {
		t.Fatalf("the received file holds %d bytes with another digest, want %d bytes intact", len(got), len(data))
	}
	if transfer.Bytes != int64(len(data)) {
		t.Errorf("the transfer reports %d bytes, want %d", transfer.Bytes, len(data))
	}
	// At files.bandwidth 1024 a 5 MiB transfer through a Broker meter would
	// take over an hour; direct copy finishes in seconds.
	if elapsed > 30*time.Second {
		t.Fatalf("the direct copy took %s with files.bandwidth 1024, want under 30s", elapsed)
	}
	line := fileDirectLogLine(t, host, offer.OfferID)
	if line["path"] != "local" || line["delivery"] != "channel" || line["outcome"] != "completed" || line["reason"] != "" {
		t.Fatalf("the run log line = %v, want local channel completed with no reason", line)
	}
	if got, _ := line["bytes"].(float64); int64(got) != int64(len(data)) {
		t.Errorf("the run log bytes = %v, want %d", line["bytes"], len(data))
	}
	log := string(host.BrokerLog(t))
	if strings.Contains(log, marker) {
		t.Fatal("the Broker run log carries the file content marker")
	}
	fileDirectNoSecurityEvent(t, host, offer.OfferID)
}

// TestREQFileTransfer036_DirectCopySourceChanged checks that a source changed
// during a direct copy fails both sides with source_changed, records no
// security event, and leaves no partial file.
func TestREQFileTransfer036_DirectCopySourceChanged(t *testing.T) {
	t.Parallel()
	host := fileDirectHost(t, "files:\n  bandwidth: 1048576\n")
	sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, host)
	receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
		"PEERS_TEST_FILE_DIRECT_COPY_CHANGE_AFTER": "65536",
	})
	data := fileRecvPattern(5 << 20)
	path := fileRecvWrite(t, host, senderWorkdir, "changed.bin", data, 0o644)

	offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendAccept(t, receiver, offer.OfferID)
	_, receiverFailed := fileLimitsWaitEvent(t, receiver, "failed", 30*time.Second)
	if got := fileLimitsReason(receiverFailed); got != "source_changed" {
		t.Fatalf("the receiver failure reason = %q, want source_changed: %v", got, receiverFailed)
	}
	_, senderFailed := fileLimitsWaitEvent(t, sender, "failed", 30*time.Second, "offer_sent", "accepted")
	if got := fileLimitsReason(senderFailed); got != "source_changed" {
		t.Fatalf("the sender failure reason = %q, want source_changed: %v", got, senderFailed)
	}
	fileRecvRequireEmpty(t, filepath.Join(receiverWorkdir, ".peers-received"))
	line := fileDirectLogLine(t, host, offer.OfferID)
	if line["path"] != "local" || line["outcome"] != "failed" || line["reason"] != "source_changed" {
		t.Fatalf("the run log line = %v, want local failed source_changed", line)
	}
	fileDirectNoSecurityEvent(t, host, offer.OfferID)
}

// TestREQFileTransfer036_DirectCopyChecksumMismatch checks that a direct copy
// whose final digest differs ends with checksum_mismatch, records the
// file_content_mismatch event, and leaves no partial file.
func TestREQFileTransfer036_DirectCopyChecksumMismatch(t *testing.T) {
	t.Parallel()
	host := fileDirectHost(t, "files:\n  bandwidth: 1048576\n")
	sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, host)
	receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
		"PEERS_TEST_FILE_DIRECT_COPY_HASH_MISMATCH": "1",
	})
	data := fileRecvPattern(5 << 20)
	path := fileRecvWrite(t, host, senderWorkdir, "mismatch.bin", data, 0o644)

	offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendAccept(t, receiver, offer.OfferID)
	_, receiverFailed := fileLimitsWaitEvent(t, receiver, "failed", 30*time.Second)
	if got := fileLimitsReason(receiverFailed); got != "checksum_mismatch" {
		t.Fatalf("the receiver failure reason = %q, want checksum_mismatch: %v", got, receiverFailed)
	}
	if warning, _ := receiverFailed["warning"].(string); warning == "" {
		t.Errorf("the receiver failure carries no security warning: %v", receiverFailed)
	}
	_, senderFailed := fileLimitsWaitEvent(t, sender, "failed", 30*time.Second, "offer_sent", "accepted")
	if got := fileLimitsReason(senderFailed); got != "checksum_mismatch" {
		t.Fatalf("the sender failure reason = %q, want checksum_mismatch: %v", got, senderFailed)
	}
	fileRecvRequireEmpty(t, filepath.Join(receiverWorkdir, ".peers-received"))
	line := fileDirectLogLine(t, host, offer.OfferID)
	if line["path"] != "local" || line["outcome"] != "failed" || line["reason"] != "checksum_mismatch" {
		t.Fatalf("the run log line = %v, want local failed checksum_mismatch", line)
	}
	var mismatch bool
	for _, event := range fileLimitsAuditEvents(t, host) {
		if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_CONTENT_MISMATCH {
			mismatch = true
		}
	}
	if !mismatch {
		t.Fatal("the audit log holds no file_content_mismatch event")
	}
}
