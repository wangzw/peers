//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

const fileDirectTransportMarker = "DIRECT-TRANSPORT-CONTENT-MARKER-036"
const fileDirectRecordMarker = "/run/peers/direct-record-marker"

func fileDirectTransportSource(t *testing.T, account, path string, size int) []byte {
	t.Helper()
	fileSendShellAs(t, account, `yes '`+fileDirectTransportMarker+`' | head -c `+strconv.Itoa(size)+` > "`+path+`"`)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the source %s: %v", path, err)
	}
	if len(data) != size {
		t.Fatalf("source %s holds %d bytes, want %d", path, len(data), size)
	}
	return data
}

func fileDirectTransportDoneMarker(t *testing.T, account, name string) string {
	t.Helper()
	return filepath.Join(syscontainer.AccountHome(t, account), name)
}

func fileDirectTransportRecordMarkerExists() bool {
	_, err := os.Stat(fileDirectRecordMarker)
	return err == nil
}

func fileDirectTransportRunLog(t *testing.T, broker *syscontainer.Proc) []map[string]any {
	t.Helper()
	broker.Stop(t)
	var lines []map[string]any
	for _, line := range strings.Split(broker.Stderr.String(), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			continue
		}
		if record["event"] == "file_transfer_finished" {
			lines = append(lines, record)
		}
	}
	return lines
}

func fileDirectTransportLogLine(t *testing.T, lines []map[string]any, offerID string) map[string]any {
	t.Helper()
	for _, line := range lines {
		if line["offer_id"] == offerID {
			return line
		}
	}
	t.Fatalf("the Broker run log holds no file_transfer_finished line for %s: %+v", offerID, lines)
	return nil
}

// TestREQFileTransfer036_SystemBrokerDirectTransport checks direct transport
// between agents of different accounts on one system Broker: a channel
// transfer under a low files.bandwidth completes at full speed with the Broker
// forwarding no record and the run log giving the local path, a dropped direct
// socket resumes from the verified offset, a refused handoff token or offer is
// audited and falls back to the sealed splice, and an adapter without the
// capability falls back too.
func TestREQFileTransfer036_SystemBrokerDirectTransport(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	broker := syscontainer.StartSystemBrokerEnv(t,
		"broker:\n  alias: sys\nfiles:\n  bandwidth: 1024\n  min_free_mib: 0\n",
		[]string{"PEERS_TEST_FILE_BROKER_RECORD_MARKER=" + fileDirectRecordMarker})
	if fileDirectTransportRecordMarkerExists() {
		t.Fatalf("%s exists before any transfer", fileDirectRecordMarker)
	}
	const size = 1 << 20
	runLogSizes := map[string]int{}

	t.Run("direct transport under low bandwidth", func(t *testing.T) {
		const topic = "e2e/direct-transport"
		done := fileDirectTransportDoneMarker(t, "other", "direct-transport-done-1")
		sender, receiver, senderWorkdir, receiverWorkdir, _, receiverAddr := fileDirectSystemPrepare(
			t, "peer", "alpha", "other", "beta", topic, nil,
			[]string{"PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER=" + done})
		source := filepath.Join(senderWorkdir, "direct-transport.bin")
		data := fileDirectTransportSource(t, "peer", source, size)
		started := time.Now()
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		runLogSizes[offerID] = size
		object := fileDirectSystemReceive(t, receiver, offerID)
		local, _ := object["local"].(map[string]any)
		receivedPath, _ := local["path"].(string)
		if receivedPath == "" {
			t.Fatalf("the received notice names no path: %v", object)
		}
		got, err := os.ReadFile(receivedPath)
		if err != nil {
			t.Fatalf("reading the received file: %v", err)
		}
		if !bytes.Equal(got, data) {
			t.Fatalf("the received file holds %d bytes with different content, want %d", len(got), len(data))
		}
		runLogSizes[offerID] = size
		dirInfo, err := os.Stat(receiverWorkdir)
		if err != nil {
			t.Fatalf("stat receiver workdir: %v", err)
		}
		fileInfo, err := os.Stat(receivedPath)
		if err != nil {
			t.Fatalf("stat received file: %v", err)
		}
		dirStat, ok := dirInfo.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatal("receiver workdir has no owner information")
		}
		fileStat, ok := fileInfo.Sys().(*syscall.Stat_t)
		if !ok {
			t.Fatal("received file has no owner information")
		}
		if fileStat.Uid != dirStat.Uid {
			t.Fatalf("received file owner uid = %d, want the receiving account uid %d", fileStat.Uid, dirStat.Uid)
		}
		fileDirectSystemTransfer(t, sender, offerID, "completed", "")
		if elapsed := time.Since(started); elapsed > 30*time.Second {
			t.Fatalf("the direct transport took %s with files.bandwidth 1024, want under 30s", elapsed)
		}
		if marker, err := os.ReadFile(done); err != nil || string(marker) != "direct" {
			t.Fatalf("direct transport done marker = %q, %v; want the direct path to have run", marker, err)
		}
		if entries, _ := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received")); len(entries) != 1 {
			t.Fatalf("the receiving directory holds %d entries, want one published file", len(entries))
		}
		if fileDirectTransportRecordMarkerExists() {
			t.Fatalf("the Broker forwarded a record of a direct-transport transfer (%s exists)", fileDirectRecordMarker)
		}
		for _, ev := range sysAuditEvents(t) {
			if ev.Event == "file_transfer_refused" && strings.Contains(ev.Detail, offerID) {
				t.Fatalf("the direct transfer recorded a refusal: %+v", ev)
			}
		}
	})

	t.Run("direct socket drop resumes", func(t *testing.T) {
		const topic = "e2e/direct-transport-resume"
		done := fileDirectTransportDoneMarker(t, "other", "direct-transport-done-2")
		sender, receiver, senderWorkdir, _, _, receiverAddr := fileDirectSystemPrepare(
			t, "peer", "gamma", "other", "delta", topic, nil,
			[]string{
				"PEERS_TEST_FILE_DIRECT_TRANSPORT_DONE_MARKER=" + done,
				"PEERS_TEST_FILE_DIRECT_TRANSPORT_DROP_AFTER=65536",
			})
		source := filepath.Join(senderWorkdir, "resume.bin")
		data := fileDirectTransportSource(t, "peer", source, 4<<20)
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		runLogSizes[offerID] = 4 << 20
		object := fileDirectSystemReceive(t, receiver, offerID)
		local, _ := object["local"].(map[string]any)
		receivedPath, _ := local["path"].(string)
		got, err := os.ReadFile(receivedPath)
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("the resumed file differs: %v", err)
		}
		fileDirectSystemTransfer(t, sender, offerID, "completed", "")
		if marker, err := os.ReadFile(done); err != nil || string(marker) != "direct" {
			t.Fatalf("direct transport done marker = %q, %v", marker, err)
		}
		if fileDirectTransportRecordMarkerExists() {
			t.Fatal("a direct-transport resume forwarded a record through the Broker")
		}
	})

	t.Run("refused handoff token falls back and is audited", func(t *testing.T) {
		const topic = "e2e/direct-transport-wrong-token"
		sender, receiver, senderWorkdir, _, _, receiverAddr := fileDirectSystemPrepare(
			t, "peer", "epsilon", "other", "zeta", topic,
			[]string{"PEERS_TEST_FILE_HANDOFF_WRONG_TOKEN=1"}, nil)
		source := filepath.Join(senderWorkdir, "wrong-token.bin")
		data := fileDirectTransportSource(t, "peer", source, size)
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		runLogSizes[offerID] = size
		object := fileDirectSystemReceive(t, receiver, offerID)
		local, _ := object["local"].(map[string]any)
		got, err := os.ReadFile(local["path"].(string))
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("the fallback file differs: %v", err)
		}
		fileDirectSystemTransfer(t, sender, offerID, "completed", "")
		var found bool
		for _, ev := range sysAuditEvents(t) {
			if ev.Event == "file_transfer_refused" && strings.Contains(ev.Detail, offerID) && strings.Contains(ev.Detail, "handoff") {
				found = true
			}
		}
		if !found {
			t.Fatalf("the audit log holds no handoff refusal for %s", offerID)
		}
		if !fileDirectTransportRecordMarkerExists() {
			t.Fatal("the fallback splice forwarded no record through the Broker")
		}
	})

	t.Run("refused handoff offer falls back and is audited", func(t *testing.T) {
		const topic = "e2e/direct-transport-wrong-offer"
		sender, receiver, senderWorkdir, _, _, receiverAddr := fileDirectSystemPrepare(
			t, "peer", "iota", "other", "kappa", topic,
			[]string{"PEERS_TEST_FILE_HANDOFF_WRONG_OFFER=1"}, nil)
		source := filepath.Join(senderWorkdir, "wrong-offer.bin")
		data := fileDirectTransportSource(t, "peer", source, size)
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		runLogSizes[offerID] = size
		object := fileDirectSystemReceive(t, receiver, offerID)
		local, _ := object["local"].(map[string]any)
		got, err := os.ReadFile(local["path"].(string))
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("the fallback file differs: %v", err)
		}
		fileDirectSystemTransfer(t, sender, offerID, "completed", "")
		var found bool
		for _, ev := range sysAuditEvents(t) {
			if ev.Event == "file_transfer_refused" && strings.Contains(ev.Detail, offerID) && strings.Contains(ev.Detail, "handoff") {
				found = true
			}
		}
		if !found {
			t.Fatalf("the audit log holds no handoff refusal for %s", offerID)
		}
	})

	t.Run("old capability takes the sealed splice", func(t *testing.T) {
		const topic = "e2e/direct-transport-old"
		sender, receiver, senderWorkdir, _, _, receiverAddr := fileDirectSystemPrepare(
			t, "peer", "lambda", "other", "mu", topic,
			nil, []string{"PEERS_TEST_FILE_NO_DIRECT_TRANSPORT=1"})
		source := filepath.Join(senderWorkdir, "old-capability.bin")
		data := fileDirectTransportSource(t, "peer", source, size)
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		object := fileDirectSystemReceive(t, receiver, offerID)
		local, _ := object["local"].(map[string]any)
		got, err := os.ReadFile(local["path"].(string))
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("the old-capability transfer differs: %v", err)
		}
		fileDirectSystemTransfer(t, sender, offerID, "completed", "")
	})

	lines := fileDirectTransportRunLog(t, broker)
	logs := broker.Stderr.String()
	if strings.Contains(logs, fileDirectTransportMarker) {
		t.Fatal("the Broker run log carries the file content marker")
	}
	completed := 0
	for _, line := range lines {
		if line["outcome"] == "completed" && line["path"] == "local" && line["delivery"] == "channel" {
			completed++
		}
	}
	if completed < 5 {
		t.Fatalf("the run log holds %d completed local channel lines, want at least 5: %+v", completed, lines)
	}
	for offerID, wantBytes := range runLogSizes {
		line := fileDirectTransportLogLine(t, lines, offerID)
		if got, _ := line["bytes"].(float64); int64(got) != int64(wantBytes) {
			t.Errorf("run log line for %s bytes = %v, want %d", offerID, line["bytes"], wantBytes)
		}
		if line["path"] != "local" || line["delivery"] != "channel" || line["outcome"] != "completed" {
			t.Errorf("run log line for %s = %v, want local channel completed", offerID, line)
		}
	}
}

// TestREQFileTransfer036_SystemBrokerDirectTransportCancel checks that
// cancelling a direct-transport transfer between accounts ends both agents
// cancelled, records the local cancelled outcome, and leaves no partial file.
func TestREQFileTransfer036_SystemBrokerDirectTransportCancel(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	broker := syscontainer.StartSystemBrokerEnv(t,
		"broker:\n  alias: sys\nfiles:\n  bandwidth: 1024\n  min_free_mib: 0\n  resume_window: 30s\n  stall_timeout: 30s\n", nil)
	const topic = "e2e/direct-transport-cancel"
	sender, receiver, senderWorkdir, receiverWorkdir, _, receiverAddr := fileDirectSystemPrepare(
		t, "peer", "nu", "other", "xi", topic, nil,
		[]string{"PEERS_TEST_FILE_DIRECT_TRANSPORT_PAUSE_AFTER=65536:3000"})
	source := filepath.Join(senderWorkdir, "cancel.bin")
	fileDirectTransportSource(t, "peer", source, 5<<20)
	if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
		t.Fatalf("send_file failed: %s", text)
	}
	offerID := fileSendSystemOffer(t, receiver)
	if text, isError := receiver.Call(t, "accept_file", map[string]any{"offer_id": offerID}); isError {
		t.Fatalf("accept_file failed: %s", text)
	}
	fileDirectSystemTransfer(t, sender, offerID, "transferring", "")
	fileDirectSystemTransfer(t, receiver, offerID, "transferring", "")
	time.Sleep(200 * time.Millisecond)
	if text, isError := sender.Call(t, "cancel_transfer", map[string]any{"offer_id": offerID}); isError {
		t.Fatalf("cancel_transfer failed: %s", text)
	}
	fileDirectSystemTransfer(t, sender, offerID, "cancelled", "cancelled")
	fileDirectSystemTransfer(t, receiver, offerID, "cancelled", "cancelled")
	if entries, err := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received")); err != nil || len(entries) != 0 {
		t.Fatalf("the receiving directory holds %v after cancellation, want nothing (err %v)", entries, err)
	}
	lines := fileDirectTransportRunLog(t, broker)
	line := fileDirectTransportLogLine(t, lines, offerID)
	if line["path"] != "local" || line["outcome"] != "cancelled" || line["reason"] != "cancelled" {
		t.Fatalf("the run log line = %v, want local cancelled cancelled", line)
	}
}

// TestREQFileTransfer036_SystemBrokerDirectTransportStall checks that a
// direct-transport transfer that stops making progress ends through the
// adapter's resume window on both sides and leaves no partial file.
func TestREQFileTransfer036_SystemBrokerDirectTransportStall(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	broker := syscontainer.StartSystemBrokerEnv(t,
		"broker:\n  alias: sys\nfiles:\n  min_free_mib: 0\n  resume_window: 3s\n  stall_timeout: 3s\n", nil)
	const topic = "e2e/direct-transport-stall"
	sender, receiver, senderWorkdir, receiverWorkdir, _, receiverAddr := fileDirectSystemPrepare(
		t, "peer", "omicron", "other", "pi", topic, nil,
		[]string{"PEERS_TEST_FILE_DIRECT_TRANSPORT_PAUSE_AFTER=65536:5000"})
	source := filepath.Join(senderWorkdir, "stall.bin")
	fileDirectTransportSource(t, "peer", source, 5<<20)
	if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
		t.Fatalf("send_file failed: %s", text)
	}
	offerID := fileSendSystemOffer(t, receiver)
	if text, isError := receiver.Call(t, "accept_file", map[string]any{"offer_id": offerID}); isError {
		t.Fatalf("accept_file failed: %s", text)
	}
	fileDirectSystemTransfer(t, sender, offerID, "transferring", "")
	fileDirectSystemTransfer(t, receiver, offerID, "transferring", "")
	waitDirectTransportTerminal(t, sender, offerID)
	waitDirectTransportTerminal(t, receiver, offerID)
	if entries, err := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received")); err != nil || len(entries) != 0 {
		t.Fatalf("the receiving directory holds %v after the stall, want nothing (err %v)", entries, err)
	}
	lines := fileDirectTransportRunLog(t, broker)
	line := fileDirectTransportLogLine(t, lines, offerID)
	if line["path"] != "local" || line["outcome"] != "failed" {
		t.Fatalf("the run log line = %v, want local failed", line)
	}
}

func waitDirectTransportTerminal(t *testing.T, session *syscontainer.Session, offerID string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "transfer "+offerID+" ends", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListTransfersOut](t, deadline, session, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		for _, list := range [][]mcpserver.TransferOut{out.Outgoing, out.Incoming} {
			for _, transfer := range list {
				if transfer.OfferID != offerID {
					continue
				}
				switch transfer.State {
				case "failed", "expired":
					return true, ""
				default:
					return false, "state " + transfer.State
				}
			}
		}
		return false, "the transfer is not listed"
	})
}
