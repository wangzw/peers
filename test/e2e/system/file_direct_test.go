//go:build e2e

package e2e

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// fileDirectSystemPrepare starts sender and receiver sessions on a system
// Broker, joins them to topic and returns their addresses and workspaces.
func fileDirectSystemPrepare(t *testing.T, senderAccount, senderName, receiverAccount, receiverName, topic string, senderEnv, receiverEnv []string) (sender, receiver *syscontainer.Session, senderWorkdir, receiverWorkdir, senderAddr, receiverAddr string) {
	t.Helper()
	senderWorkdir = filepath.Join(syscontainer.AccountHome(t, senderAccount), "direct-src-"+senderName)
	receiverWorkdir = filepath.Join(syscontainer.AccountHome(t, receiverAccount), "direct-recv-"+receiverName)
	fileSendShellAs(t, senderAccount, `mkdir -p "`+senderWorkdir+`"`)
	fileSendShellAs(t, receiverAccount, `mkdir -p "`+receiverWorkdir+`"`)
	var senderOpts, receiverOpts []syscontainer.SessionOption
	senderOpts = append(senderOpts, syscontainer.WithWorkdir(senderWorkdir))
	if len(senderEnv) > 0 {
		senderOpts = append(senderOpts, syscontainer.WithEnv(senderEnv...))
	}
	receiverOpts = append(receiverOpts, syscontainer.WithWorkdir(receiverWorkdir))
	if len(receiverEnv) > 0 {
		receiverOpts = append(receiverOpts, syscontainer.WithEnv(receiverEnv...))
	}
	sender = syscontainer.NewSession(t, senderAccount, senderName, senderOpts...)
	receiver = syscontainer.NewSession(t, receiverAccount, receiverName, receiverOpts...)
	e2eSysWaitRegistered(t, sender)
	e2eSysWaitRegistered(t, receiver)
	e2eSysJoinTopic(t, sender, topic)
	e2eSysJoinTopic(t, receiver, topic)
	senderAddr = e2eSysSelfAddress(t, sender)
	receiverAddr = e2eSysSelfAddress(t, receiver)
	e2eSysWaitVisible(t, sender, topic, receiverAddr)
	e2eSysWaitVisible(t, receiver, topic, senderAddr)
	return sender, receiver, senderWorkdir, receiverWorkdir, senderAddr, receiverAddr
}

func fileDirectSystemTransfer(t *testing.T, session *syscontainer.Session, offerID, wantState, wantReason string) mcpserver.TransferOut {
	t.Helper()
	var found mcpserver.TransferOut
	harness.EventuallyPoll(t, harness.EventTimeout, "transfer "+offerID+" reaches "+wantState, func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListTransfersOut](t, deadline, session, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		for _, list := range [][]mcpserver.TransferOut{out.Outgoing, out.Incoming} {
			for _, transfer := range list {
				if transfer.OfferID != offerID {
					continue
				}
				if transfer.State != wantState || string(transfer.Reason) != wantReason {
					return false, "state " + transfer.State + " reason " + string(transfer.Reason)
				}
				found = transfer
				return true, ""
			}
		}
		return false, "the transfer is not listed"
	})
	return found
}

func fileDirectSystemReceive(t *testing.T, receiver *syscontainer.Session, offerID string) map[string]any {
	t.Helper()
	if text, isError := receiver.Call(t, "accept_file", map[string]any{"offer_id": offerID}); isError {
		t.Fatalf("accept_file failed: %s", text)
	}
	return fileRecvSystemNotice(t, receiver, "received")
}

func fileDirectSystemZeroFile(t *testing.T, object map[string]any, size int) {
	t.Helper()
	local, _ := object["local"].(map[string]any)
	path, _ := local["path"].(string)
	if path == "" {
		t.Fatalf("the received notice names no local path: %v", object)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the received file %s: %v", path, err)
	}
	if len(data) != size || bytes.Count(data, []byte{0}) != size {
		t.Fatalf("the received file holds %d bytes, want %d zero bytes", len(data), size)
	}
}

// TestREQFileTransfer036_SystemBrokerDirectCopy checks direct copy between two
// accounts of one system Broker: two agents of one account copy directly even
// under a low files.bandwidth, two agents of different accounts fall back to
// the sealed local splice path, and the direct-copy checksum hook runs only on
// the direct path.
func TestREQFileTransfer036_SystemBrokerDirectCopy(t *testing.T) {
	if !syscontainer.InContainer() {
		t.Parallel()
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\nfiles:\n  bandwidth: 1024\n  min_free_mib: 0\n")

	const size = 1 << 20
	t.Run("same account direct copy under low bandwidth", func(t *testing.T) {
		const topic = "e2e/direct-same"
		sender, receiver, senderWorkdir, receiverWorkdir, _, receiverAddr := fileDirectSystemPrepare(t, "peer", "alpha", "peer", "beta", topic, nil, nil)
		source := filepath.Join(senderWorkdir, "direct.bin")
		fileSendShellAs(t, "peer", `dd if=/dev/zero of="`+source+`" bs=1024 count=1024 status=none`)
		started := time.Now()
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		object := fileDirectSystemReceive(t, receiver, offerID)
		fileDirectSystemZeroFile(t, object, size)
		fileDirectSystemTransfer(t, sender, offerID, "completed", "")
		if elapsed := time.Since(started); elapsed > 60*time.Second {
			t.Fatalf("the same-account direct copy took %s with files.bandwidth 1024", elapsed)
		}
		if entries, _ := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received")); len(entries) != 1 {
			t.Fatalf("the receiving directory holds %d entries, want one published file", len(entries))
		}
	})

	t.Run("same account direct copy checksum mismatch", func(t *testing.T) {
		const topic = "e2e/direct-corrupt"
		sender, receiver, senderWorkdir, receiverWorkdir, _, receiverAddr := fileDirectSystemPrepare(t, "peer", "gamma", "peer", "delta", topic, nil,
			[]string{"PEERS_TEST_FILE_DIRECT_COPY_HASH_MISMATCH=1"})
		source := filepath.Join(senderWorkdir, "corrupt.bin")
		fileSendShellAs(t, "peer", `dd if=/dev/zero of="`+source+`" bs=1024 count=1024 status=none`)
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		if text, isError := receiver.Call(t, "accept_file", map[string]any{"offer_id": offerID}); isError {
			t.Fatalf("accept_file failed: %s", text)
		}
		failed := fileRecvSystemNotice(t, receiver, "failed")
		if reason, _ := failed["reason"].(string); reason != "checksum_mismatch" {
			t.Fatalf("the direct receiver's failure reason = %q, want checksum_mismatch: %v", reason, failed)
		}
		fileDirectSystemTransfer(t, sender, offerID, "failed", "checksum_mismatch")
		if entries, _ := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received")); len(entries) != 0 {
			t.Fatalf("the receiving directory holds %v after the mismatch, want nothing", entries)
		}
	})

	t.Run("different account sealed fallback", func(t *testing.T) {
		const topic = "e2e/direct-cross"
		sender, receiver, senderWorkdir, receiverWorkdir, _, receiverAddr := fileDirectSystemPrepare(t, "peer", "epsilon", "other", "zeta", topic, nil,
			[]string{"PEERS_TEST_FILE_DIRECT_COPY_HASH_MISMATCH=1"})
		source := filepath.Join(senderWorkdir, "sealed.bin")
		fileSendShellAs(t, "peer", `dd if=/dev/zero of="`+source+`" bs=1024 count=1024 status=none`)
		if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": source}); isError {
			t.Fatalf("send_file failed: %s", text)
		}
		offerID := fileSendSystemOffer(t, receiver)
		object := fileDirectSystemReceive(t, receiver, offerID)
		fileDirectSystemZeroFile(t, object, size)
		fileDirectSystemTransfer(t, sender, offerID, "completed", "")
		if entries, _ := os.ReadDir(filepath.Join(receiverWorkdir, ".peers-received")); len(entries) != 1 {
			t.Fatalf("the receiving directory holds %d entries, want one published file", len(entries))
		}
	})
}
