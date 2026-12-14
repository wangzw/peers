//go:build e2e

package e2e

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// fileRecvSystemNotice waits for the next file-transfer notice on a system
// session, requires its event to be want, and returns its decoded object.
func fileRecvSystemNotice(t *testing.T, session *syscontainer.Session, want string) map[string]any {
	t.Helper()
	frame, ok := session.Fake.WaitFrame(harness.EventTimeout)
	if !ok {
		t.Fatalf("session %s received no %q notice", session.Account, want)
	}
	if frame.FromName != envelope.FileNoticeSender {
		t.Fatalf("session %s received a message from %q, want %q", session.Account, frame.FromName, envelope.FileNoticeSender)
	}
	body := frame.Content
	if i := strings.Index(body, ">\n"); i >= 0 {
		body = body[i+2:]
	}
	body = strings.TrimSuffix(body, "\n</cross-session-message>")
	i := strings.Index(body, "\n{")
	if i < 0 {
		t.Fatalf("the notice has no JSON object: %.160q", body)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(body[i+1:]), &object); err != nil {
		t.Fatalf("decoding the notice: %v; body %.200q", err, body)
	}
	if event, _ := object["event"].(string); event != want {
		t.Fatalf("the notice event is %q, want %q; object %v", event, want, object)
	}
	return object
}

// fileRecvSystemWaitDeclined waits until the session's outgoing transfer with
// offerID is declined with reason, and returns its listing entry.
func fileRecvSystemWaitDeclined(t *testing.T, session *syscontainer.Session, offerID, reason string) mcpserver.TransferOut {
	t.Helper()
	var found mcpserver.TransferOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the outgoing transfer is declined with "+reason, func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListTransfersOut](t, deadline, session, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		for _, transfer := range out.Outgoing {
			if transfer.OfferID == offerID {
				if transfer.State != "declined" || string(transfer.Reason) != reason {
					return false, "the transfer is " + transfer.State + " (" + string(transfer.Reason) + ")"
				}
				found = transfer
				return true, ""
			}
		}
		return false, "the transfer is not listed"
	})
	return found
}

// fileRecvSystemPrepare starts the system Broker, an offering session of
// senderAccount and a receiving session of receiverAccount in receiverWorkdir,
// joins both to one topic and returns them with their display addresses.
func fileRecvSystemPrepare(t *testing.T, senderAccount, senderName, receiverAccount, receiverName, receiverWorkdir, topic string) (sender, receiver *syscontainer.Session, senderAddr, receiverAddr string) {
	t.Helper()
	sender = syscontainer.NewSession(t, senderAccount, senderName)
	var receiverOpts []syscontainer.SessionOption
	if receiverWorkdir != "" {
		receiverOpts = append(receiverOpts, syscontainer.WithWorkdir(receiverWorkdir))
	}
	receiver = syscontainer.NewSession(t, receiverAccount, receiverName, receiverOpts...)
	e2eSysWaitRegistered(t, sender)
	e2eSysWaitRegistered(t, receiver)
	e2eSysJoinTopic(t, sender, topic)
	e2eSysJoinTopic(t, receiver, topic)
	senderAddr = e2eSysSelfAddress(t, sender)
	receiverAddr = e2eSysSelfAddress(t, receiver)
	e2eSysWaitVisible(t, sender, topic, receiverAddr)
	e2eSysWaitVisible(t, receiver, topic, senderAddr)
	return sender, receiver, senderAddr, receiverAddr
}

// TestREQFileTransfer048_OtherAccountReceivingDirectory checks that a receiving
// directory owned by another account, created inside a sticky shared directory
// that is the receiver's working directory, is refused: an arriving offer is
// declined with write_refused and accept_file of an earlier offer fails naming
// the cause.
func TestREQFileTransfer048_OtherAccountReceivingDirectory(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	// The image provides /shared as a root-owned sticky directory both ordinary
	// accounts can write, so the other account can create its own receiving
	// directory inside the receiver's working directory.
	shared := "/shared"

	const topic = "e2e/files"
	sender, receiver, _, receiverAddr := fileRecvSystemPrepare(t, "other", "alpha", "peer", "beta", shared, topic)

	fileSendShellAs(t, "other", `printf 'first offer\n' > "$HOME/first.txt"`)
	firstPath := filepath.Join(syscontainer.AccountHome(t, "other"), "first.txt")
	if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": firstPath}); isError {
		t.Fatalf("the first send_file failed: %s", text)
	}
	firstOffer := fileSendSystemOffer(t, receiver)

	// The other account creates the receiving directory in the sticky shared
	// directory, so it is owned by other rather than by the receiving account.
	fileSendShellAs(t, "other", `mkdir -p "`+shared+`/.peers-received" && chmod 755 "`+shared+`/.peers-received"`)

	text, isError := receiver.Call(t, "accept_file", map[string]any{"offer_id": firstOffer})
	if !isError || !strings.Contains(text, "it is not owned by this account") {
		t.Fatalf("accept_file of the earlier offer = is_error %v text %q, want a refusal naming the ownership cause", isError, text)
	}

	fileSendShellAs(t, "other", `printf 'second offer\n' > "$HOME/second.txt"`)
	secondPath := filepath.Join(syscontainer.AccountHome(t, "other"), "second.txt")
	if callText, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": secondPath}); isError {
		t.Fatalf("the second send_file failed: %s", callText)
	}
	declined := fileRecvSystemNotice(t, receiver, "declined")
	if declined["reason"] != "write_refused" {
		t.Fatalf("the receiving side's notice reason is %v, want write_refused", declined["reason"])
	}
	offerID, _ := declined["offer_id"].(string)
	fileRecvSystemWaitDeclined(t, sender, offerID, "write_refused")
}

// TestREQFileTransfer116_Tmpfs checks that a receiving directory on a tmpfs
// mount is refused: an arriving offer is declined with write_refused and
// accept_file of an offer that arrived before the change fails naming the file
// system.
func TestREQFileTransfer116_Tmpfs(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")
	permGrantAdmins(t, "0660")

	const tmpBase = "/dev/shm/peers-file-recv"
	fileSendShellAs(t, "peer", `mkdir -p "`+tmpBase+`"`)

	const topic = "e2e/files"
	sender, receiver, _, receiverAddr := fileRecvSystemPrepare(t, "adminmember", "alpha", "peer", "beta", syscontainer.AccountHome(t, "peer"), topic)

	fileSendShellAs(t, "adminmember", `printf 'first offer\n' > "$HOME/first.txt"`)
	firstPath := filepath.Join(syscontainer.AccountHome(t, "adminmember"), "first.txt")
	if text, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": firstPath}); isError {
		t.Fatalf("the first send_file failed: %s", text)
	}
	firstOffer := fileSendSystemOffer(t, receiver)

	text, isError := sender.Call(t, "set_config", map[string]any{"key": "files.receive_dir", "value": tmpBase + "/incoming"})
	if isError {
		t.Fatalf("set_config files.receive_dir as adminmember failed: %s", text)
	}

	text, isError = receiver.Call(t, "accept_file", map[string]any{"offer_id": firstOffer})
	if !isError || !strings.Contains(text, "memory-backed file system") {
		t.Fatalf("accept_file of the earlier offer = is_error %v text %q, want a refusal naming the memory-backed file system", isError, text)
	}

	fileSendShellAs(t, "adminmember", `printf 'second offer\n' > "$HOME/second.txt"`)
	secondPath := filepath.Join(syscontainer.AccountHome(t, "adminmember"), "second.txt")
	if callText, isError := sender.Call(t, "send_file", map[string]any{"to": receiverAddr, "path": secondPath}); isError {
		t.Fatalf("the second send_file failed: %s", callText)
	}
	declined := fileRecvSystemNotice(t, receiver, "declined")
	if declined["reason"] != "write_refused" {
		t.Fatalf("the receiving side's notice reason is %v, want write_refused", declined["reason"])
	}
	offerID, _ := declined["offer_id"].(string)
	fileRecvSystemWaitDeclined(t, sender, offerID, "write_refused")
}
