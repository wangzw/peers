//go:build e2e

package e2e

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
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
	return fileDirectHostEnv(t, extra, nil)
}

// fileDirectHostEnv is fileDirectHost with extra Broker environment.
func fileDirectHostEnv(t *testing.T, extra string, env map[string]string) *harness.Node {
	t.Helper()
	host := harness.NewLocalHost(t, harness.LocalOptions{Name: "file-direct"})
	start := host.StartBroker(t, harness.BrokerSpec{
		ConfigYAML: harness.ConfigYAML(harness.FastTimers, "broker:\n  alias: solo\n  listen: \"\"\n"+extra),
		Env:        env,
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
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TOKEN_REJECTED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_SEND_REFUSED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_WRITE_REFUSED,
			localpb.AuditEventKind_AUDIT_EVENT_KIND_FILE_TRANSFER_REFUSED:
			t.Fatalf("the audit log holds security event %v for offer %s, want none", event.GetEvent(), offerID)
		}
	}
}

// fileDirectBrokerHoldsNoFile checks that the Broker process holds no open
// descriptor of the source or the receiving directory while the transfer runs.
func fileDirectBrokerHoldsNoFile(t *testing.T, pid int, forbidden []string) {
	t.Helper()
	fdDir := filepath.Join("/proc", strconv.Itoa(pid), "fd")
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		t.Fatalf("listing the Broker's descriptors in %s: %v", fdDir, err)
	}
	for _, entry := range entries {
		target, err := os.Readlink(filepath.Join(fdDir, entry.Name()))
		if err != nil {
			continue
		}
		for _, path := range forbidden {
			if target == path || strings.HasPrefix(target, path+string(os.PathSeparator)) {
				t.Fatalf("the Broker holds descriptor %s -> %s during the direct copy", entry.Name(), target)
			}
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
	receiverWorkdir := fileLimitsWorkspace(t, host)
	directMarker := filepath.Join(receiverWorkdir, "direct-copy-done")
	receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
		"PEERS_TEST_FILE_DIRECT_COPY_DONE_MARKER": directMarker,
		"PEERS_TEST_FILE_DIRECT_COPY_PAUSE_AFTER": "65536:1000",
	})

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
	accepted := fileSendAccept(t, receiver, offer.OfferID)
	if accepted.Directory == "" {
		t.Fatal("accept_file returned an empty receiving directory")
	}
	fileLimitsAwaitTransfer(t, sender, offer.OfferID, "transferring")
	fileLimitsAwaitTransfer(t, receiver, offer.OfferID, "transferring")
	pid := host.BrokerPID(t)
	receiveDir := filepath.Join(receiverWorkdir, ".peers-received")
	for i := 0; i < 5; i++ {
		fileDirectBrokerHoldsNoFile(t, pid, []string{path, receiveDir})
		time.Sleep(100 * time.Millisecond)
	}
	fileSendNoticeEvent(t, receiver, "received")
	transfer := fileSendAwaitCompleted(t, receiver, offer.OfferID)
	if transfer.LocalPath == "" {
		t.Fatalf("the completed transfer names no local path: %+v", transfer)
	}
	got := host.ReadFile(t, transfer.LocalPath)
	elapsed := time.Since(started)
	if !bytes.Equal(got, data) {
		t.Fatalf("the received file holds %d bytes with another digest, want %d bytes intact", len(got), len(data))
	}
	if transfer.Bytes != int64(len(data)) {
		t.Errorf("the transfer reports %d bytes, want %d", transfer.Bytes, len(data))
	}
	if direct, err := os.ReadFile(directMarker); err != nil || string(direct) != "direct" {
		t.Fatalf("the direct-copy marker = %q, %v; want the direct path to have run", direct, err)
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

// TestREQFileTransfer026_DirectCopyReceiverGone checks that ending the
// receiving session during a direct copy makes the sender learn cancelled
// within two seconds and records the transfer as cancelled.
func TestREQFileTransfer026_DirectCopyReceiverGone(t *testing.T) {
	t.Parallel()
	host := fileDirectHost(t, "files:\n  bandwidth: 1048576\n")
	sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, host)
	receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
		"PEERS_TEST_FILE_DIRECT_COPY_PAUSE_AFTER": "65536:15000",
	})
	data := fileRecvPattern(5 << 20)
	path := fileRecvWrite(t, host, senderWorkdir, "receiver-gone.bin", data, 0o644)

	offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
	if offer.Delivery != "channel" {
		t.Fatalf("the 5 MiB offer uses delivery %q, want channel", offer.Delivery)
	}
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendAccept(t, receiver, offer.OfferID)
	fileLimitsWaitEvent(t, sender, "offer_sent", 10*time.Second)
	fileLimitsWaitEvent(t, sender, "accepted", 10*time.Second)
	fileLimitsAwaitTransfer(t, sender, offer.OfferID, "transferring")
	fileLimitsAwaitTransfer(t, receiver, offer.OfferID, "transferring")

	started := time.Now()
	receiver.End(t)
	_, cancelled := fileLimitsWaitEvent(t, sender, "cancelled", 2*time.Second)
	if got := fileLimitsReason(cancelled); got != "cancelled" {
		t.Fatalf("the sender's cancellation reason = %q, want cancelled: %v", got, cancelled)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("the sender learned the receiver ended after %s, want within 2s", elapsed)
	}
	line := fileDirectLogLine(t, host, offer.OfferID)
	if line["path"] != "local" || line["outcome"] != "cancelled" || line["reason"] != "cancelled" {
		t.Fatalf("the run log line = %v, want local cancelled cancelled", line)
	}
	fileRecvRequireEmpty(t, filepath.Join(receiverWorkdir, ".peers-received"))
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

// TestREQFileTransfer036_SameBrokerDirectTransport checks that two agents of
// one user Broker whose transfer does not use the same-uid direct copy take
// the direct-transport socketpair under a low files.bandwidth, record the run
// log path local, and leave the Broker forwarding no record and holding no
// content.
func TestREQFileTransfer036_SameBrokerDirectTransport(t *testing.T) {
	t.Parallel()
	recordMarker := filepath.Join(t.TempDir(), "broker-record-marker")
	host := fileDirectHostEnv(t, "files:\n  bandwidth: 1024\n", map[string]string{
		"PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT": "1",
		"PEERS_TEST_FILE_BROKER_RECORD_MARKER":   recordMarker,
	})
	sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, host)
	directMarker := filepath.Join(receiverWorkdir, "direct-transport-done")
	receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
		"PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER": directMarker,
	})
	data := fileRecvPattern(5 << 20)
	const marker = "DIRECT-TRANSPORT-SAME-UID-BROKER-CONTENT-MARKER-036"
	copy(data, marker)
	path := fileRecvWrite(t, host, senderWorkdir, "direct-transport.bin", data, 0o644)
	started := time.Now()
	offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
	if offer.Delivery != "channel" {
		t.Fatalf("the offer delivery = %q, want channel", offer.Delivery)
	}
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendAccept(t, receiver, offer.OfferID)
	transfer := fileSendAwaitCompleted(t, receiver, offer.OfferID)
	got := host.ReadFile(t, transfer.LocalPath)
	elapsed := time.Since(started)
	if !bytes.Equal(got, data) {
		t.Fatalf("the received file differs from the %d-byte source", len(data))
	}
	if elapsed > 30*time.Second {
		t.Fatalf("the direct transport took %s with files.bandwidth 1024, want under 30s", elapsed)
	}
	if direct, err := os.ReadFile(directMarker); err != nil || string(direct) != "direct" {
		t.Fatalf("the direct-transport marker = %q, %v; want the direct path to have run", direct, err)
	}
	if _, err := os.Stat(recordMarker); !os.IsNotExist(err) {
		t.Fatalf("the Broker forwarded a record of a direct-transport transfer (marker stat error %v)", err)
	}
	line := fileDirectLogLine(t, host, offer.OfferID)
	if line["path"] != "local" || line["delivery"] != "channel" || line["outcome"] != "completed" || line["reason"] != "" {
		t.Fatalf("the run log line = %v, want local channel completed with no reason", line)
	}
	if got, _ := line["bytes"].(float64); int64(got) != int64(len(data)) {
		t.Errorf("the run log bytes = %v, want %d", line["bytes"], len(data))
	}
	if strings.Contains(string(host.BrokerLog(t)), marker) {
		t.Fatal("the Broker run log carries the file content marker")
	}
	fileDirectNoSecurityEvent(t, host, offer.OfferID)
}

// TestREQFileTransfer036_DirectTransportOldCapabilityFallback checks that an
// adapter without the direct-transport capability takes the sealed local
// splice, with the Broker forwarding records and the run log path local.
func TestREQFileTransfer036_DirectTransportOldCapabilityFallback(t *testing.T) {
	t.Parallel()
	recordMarker := filepath.Join(t.TempDir(), "broker-record-marker")
	host := fileDirectHostEnv(t, "files:\n  bandwidth: 1048576\n", map[string]string{
		"PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT": "1",
		"PEERS_TEST_FILE_BROKER_RECORD_MARKER":   recordMarker,
	})
	sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, host)
	receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
		"PEERS_TEST_FILE_NO_DIRECT_TRANSPORT": "1",
	})
	data := fileRecvPattern(1 << 20)
	path := fileRecvWrite(t, host, senderWorkdir, "old-capability.bin", data, 0o644)
	offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendAccept(t, receiver, offer.OfferID)
	transfer := fileSendAwaitCompleted(t, receiver, offer.OfferID)
	if got := host.ReadFile(t, transfer.LocalPath); !bytes.Equal(got, data) {
		t.Fatalf("the fallback file differs from the %d-byte source", len(data))
	}
	if _, err := os.Stat(recordMarker); err != nil {
		t.Fatalf("the Broker record marker = %v, want the sealed splice to have forwarded a record", err)
	}
	line := fileDirectLogLine(t, host, offer.OfferID)
	if line["path"] != "local" || line["outcome"] != "completed" || line["delivery"] != "channel" {
		t.Fatalf("the run log line = %v, want local channel completed", line)
	}
	fileDirectNoSecurityEvent(t, host, offer.OfferID)
}

// TestREQFileTransfer063_DirectTransportThroughput measures a same-Broker
// transfer over the direct socketpair and over the Broker's sealed splice at
// the same size, logs both rates, and checks that the Broker carries no record
// only for the direct path.
func TestREQFileTransfer063_DirectTransportThroughput(t *testing.T) {
	t.Parallel()
	const size = 16 << 20
	run := func(t *testing.T, direct bool) {
		t.Helper()
		recordMarker := filepath.Join(t.TempDir(), "record-marker")
		env := map[string]string{"PEERS_TEST_FILE_BROKER_RECORD_MARKER": recordMarker}
		if direct {
			env["PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT"] = "1"
		} else {
			env["PEERS_TEST_FILE_FORCE_SEALED"] = "1"
		}
		host := fileDirectHostEnv(t, "files:\n  bandwidth: 16777216\n", env)
		sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, host)
		marker := filepath.Join(receiverWorkdir, "direct-transport-done")
		receiverEnv := map[string]string{}
		if direct {
			receiverEnv["PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER"] = marker
		}
		receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, receiverEnv)
		data := fileRecvPattern(size)
		path := fileRecvWrite(t, host, senderWorkdir, "throughput.bin", data, 0o644)
		offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
		fileSendNoticeEvent(t, receiver, "offered")
		fileSendAccept(t, receiver, offer.OfferID)
		started := time.Now()
		transfer := fileSendAwaitCompleted(t, receiver, offer.OfferID)
		elapsed := time.Since(started)
		if got := host.ReadFile(t, transfer.LocalPath); !bytes.Equal(got, data) {
			t.Fatalf("the received file differs from the %d-byte source", len(data))
		}
		rate := float64(size) / (1 << 20) / elapsed.Seconds()
		mode := "sealed splice"
		if direct {
			mode = "direct transport"
		}
		t.Logf("%s: %d MiB in %s (%.1f MiB/s)", mode, size>>20, elapsed, rate)
		if elapsed > 60*time.Second {
			t.Fatalf("%s took %s for %d MiB", mode, elapsed, size>>20)
		}
		_, markerErr := os.Stat(recordMarker)
		if direct {
			if _, err := os.ReadFile(marker); err != nil {
				t.Fatalf("the direct-transport marker was not written: %v", err)
			}
			if !os.IsNotExist(markerErr) {
				t.Fatalf("the Broker forwarded a record of a direct transfer (marker stat error %v)", markerErr)
			}
		} else if markerErr != nil {
			t.Fatalf("the sealed splice's Broker record marker = %v, want a forwarded record", markerErr)
		}
	}
	t.Run("direct transport", func(t *testing.T) { run(t, true) })
	t.Run("sealed splice", func(t *testing.T) { run(t, false) })
	t.Run("direct transport at a bandwidth change", func(t *testing.T) {
		const changedSize = 64 << 20
		recordMarker := filepath.Join(t.TempDir(), "record-marker")
		host := fileDirectHostEnv(t, "files:\n  bandwidth: 1048576\n", map[string]string{
			"PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT": "1",
			"PEERS_TEST_FILE_BROKER_RECORD_MARKER":   recordMarker,
		})
		sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
		receiverWorkdir := fileLimitsWorkspace(t, host)
		done := filepath.Join(receiverWorkdir, "direct-transport-bandwidth-done")
		receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
			"PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER": done,
		})
		data := fileRecvPattern(changedSize)
		path := fileRecvWrite(t, host, senderWorkdir, "bandwidth-change.bin", data, 0o600)
		offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
		fileSendNoticeEvent(t, receiver, "offered")
		fileSendAccept(t, receiver, offer.OfferID)
		sender.Call(t, "set_config", map[string]any{"key": "files.bandwidth", "value": "1024"}).MustOK(t)
		started := time.Now()
		transfer := fileSendAwaitCompleted(t, receiver, offer.OfferID)
		elapsed := time.Since(started)
		if got := host.ReadFile(t, transfer.LocalPath); !bytes.Equal(got, data) {
			t.Fatalf("the received file differs from the %d-byte source", len(data))
		}
		if elapsed > 30*time.Second {
			t.Fatalf("the direct transport took %s after lowering files.bandwidth to 1024, want under 30s", elapsed)
		}
		if marker, err := os.ReadFile(done); err != nil || string(marker) != "direct" {
			t.Fatalf("the direct-transport marker = %q, %v; want the direct path to have run", marker, err)
		}
		if _, err := os.Stat(recordMarker); !os.IsNotExist(err) {
			t.Fatalf("the Broker forwarded a record of a direct-transport transfer during a bandwidth change (marker stat error %v)", err)
		}
	})
}

// TestREQFileTransfer026_DirectTransportReceiverGone checks that ending the
// receiving session during a direct-transport transfer makes the sender learn
// cancelled within two seconds and leaves no partial file.
func TestREQFileTransfer026_DirectTransportReceiverGone(t *testing.T) {
	t.Parallel()
	host := fileDirectHostEnv(t, "files:\n  bandwidth: 1048576\n", map[string]string{
		"PEERS_TEST_FILE_FORCE_DIRECT_TRANSPORT": "1",
	})
	sender, _, senderWorkdir := fileSendSender(t, host, "alpha", nil)
	receiverWorkdir := fileLimitsWorkspace(t, host)
	receiver, receiverOut := fileLimitsWorker(t, host, "beta", receiverWorkdir, map[string]string{
		"PEERS_TEST_FILE_DIRECT_TRANSPORT_PAUSE_AFTER": "65536:15000",
	})
	data := fileRecvPattern(5 << 20)
	path := fileRecvWrite(t, host, senderWorkdir, "direct-transport-gone.bin", data, 0o644)

	offer := fileSendSend(t, sender, receiverOut.SelfUniqueAddress, path, "")
	if offer.Delivery != "channel" {
		t.Fatalf("the 5 MiB offer uses delivery %q, want channel", offer.Delivery)
	}
	fileSendNoticeEvent(t, receiver, "offered")
	fileSendAccept(t, receiver, offer.OfferID)
	fileLimitsWaitEvent(t, sender, "offer_sent", 10*time.Second)
	fileLimitsWaitEvent(t, sender, "accepted", 10*time.Second)
	fileLimitsAwaitTransfer(t, sender, offer.OfferID, "transferring")
	fileLimitsAwaitTransfer(t, receiver, offer.OfferID, "transferring")

	started := time.Now()
	receiver.End(t)
	_, cancelled := fileLimitsWaitEvent(t, sender, "cancelled", 2*time.Second)
	if got := fileLimitsReason(cancelled); got != "cancelled" {
		t.Fatalf("the sender's cancellation reason = %q, want cancelled: %v", got, cancelled)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("the sender learned the receiver ended after %s, want within 2s", elapsed)
	}
	line := fileDirectLogLine(t, host, offer.OfferID)
	if line["path"] != "local" || line["outcome"] != "cancelled" || line["reason"] != "cancelled" {
		t.Fatalf("the run log line = %v, want local cancelled cancelled", line)
	}
	fileRecvRequireEmpty(t, filepath.Join(receiverWorkdir, ".peers-received"))
	fileDirectNoSecurityEvent(t, host, offer.OfferID)
}
