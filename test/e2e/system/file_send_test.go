//go:build e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/peers/envelope"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/syscontainer"
)

// fileSendShellAs runs a shell script as the account, so a file the test needs
// is created by that account rather than by root.
func fileSendShellAs(t *testing.T, account, script string) {
	t.Helper()
	cmd := syscontainer.Command(account, nil, "sh", "-c", script)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("running %q as %s: %v: %s", script, account, err, stderr.String())
	}
}

// TestREQFileTransfer009_RootNeverSend checks that an adapter that runs as root
// applies a leading ~/ never-send entry under every account's home directory in
// the host's account database.
func TestREQFileTransfer009_RootNeverSend(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-file-transfer-009"))
		return
	}

	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n")

	// The image's ordinary account creates its own key; root creates the one
	// under its own home.
	ordinarySecret := filepath.Join(syscontainer.AccountHome(t, "peer"), ".ssh", "id_ed25519")
	fileSendShellAs(t, "peer",
		`mkdir -p "$HOME/.ssh" && printf 'PRIVATE KEY\n' > "$HOME/.ssh/id_ed25519" && chmod 600 "$HOME/.ssh/id_ed25519"`)
	rootSecret := "/root/.ssh/id_ed25519"
	if err := os.MkdirAll("/root/.ssh", 0o700); err != nil {
		t.Fatalf("creating /root/.ssh: %v", err)
	}
	if err := os.WriteFile(rootSecret, []byte("PRIVATE KEY\n"), 0o600); err != nil {
		t.Fatalf("writing %s: %v", rootSecret, err)
	}

	adapter := syscontainer.NewSession(t, "root", "root-adapter")
	e2eSysWaitRegistered(t, adapter)

	for _, path := range []string{ordinarySecret, rootSecret} {
		text, isError := adapter.Call(t, "send_file", map[string]any{"to": "nobody@sys", "path": path})
		if !isError {
			t.Fatalf("the root adapter sent %s, want a refusal naming ~/.ssh", path)
		}
		if !strings.Contains(text, "~/.ssh") {
			t.Fatalf("the refusal for %s is %q, want it to name ~/.ssh", path, text)
		}
	}
}

// fileSendBrokerFingerprint reads the fingerprint of the identity the system
// Broker generated at its first start.
func fileSendBrokerFingerprint(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile("/var/lib/peers/identity.crt")
	if err != nil {
		t.Fatalf("reading the system Broker's identity: %v", err)
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		t.Fatalf("the system Broker's identity is not a certificate: %q", data[:min(len(data), 32)])
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing the system Broker's certificate: %v", err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

// fileSendCodexThreadID finds a canonical UUID thread id whose Codex agent
// identifier, derived by the Broker's own rule, begins with ref.
func fileSendCodexThreadID(t *testing.T, uid uint32, ref string) string {
	t.Helper()
	const maxCandidates = 1 << 28
	deadline := time.Now().Add(3 * time.Minute)
	for c := uint64(0); c < maxCandidates; c++ {
		threadID := fmt.Sprintf("00000000-0000-4000-8000-%012x", c)
		if strings.HasPrefix(string(broker.AgentIDForStable(uid, "codex:"+threadID)), ref) {
			return threadID
		}
		if c%1_000_000 == 0 && time.Now().After(deadline) {
			t.Fatalf("no thread id gives an identifier beginning with %q within 3 minutes", ref)
		}
	}
	t.Fatalf("no thread id among %d candidates gives an identifier beginning with %q", maxCandidates, ref)
	return ""
}

// fileSendUniqueAddress returns a session's unique address.
func fileSendUniqueAddress(t *testing.T, session *syscontainer.Session) string {
	t.Helper()
	var unique string
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "session "+session.Account+" to report its unique address", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListAgentsOut](t, deadline, session, "list_agents", nil)
		if state != "" {
			return false, state
		}
		if out.SelfUniqueAddress == "" {
			return false, "self_unique_address is empty"
		}
		unique = out.SelfUniqueAddress
		return true, ""
	})
	return unique
}

// fileSendDisambiguator returns the ref of a unique address of the form
// "name [ref]@fingerprint".
func fileSendDisambiguator(t *testing.T, unique string) string {
	t.Helper()
	open := strings.LastIndex(unique, " [")
	if open < 0 {
		t.Fatalf("the unique address %q carries no disambiguator", unique)
	}
	close := strings.Index(unique[open:], "]")
	if close < 0 {
		t.Fatalf("the unique address %q carries no disambiguator", unique)
	}
	return unique[open+2 : open+close]
}

// fileSendAgentName returns the name part of an agent address.
func fileSendAgentName(address string) string {
	if i := strings.LastIndexByte(address, '@'); i >= 0 {
		address = address[:i]
	}
	if i := strings.LastIndexByte(address, '['); i >= 0 && strings.HasSuffix(address, "]") {
		address = address[:i]
	}
	return strings.TrimSpace(address)
}

// fileSendWaitGone waits until session's Broker no longer lists an agent named
// name.
func fileSendWaitGone(t *testing.T, session *syscontainer.Session, name string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "agent "+name+" is gone", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListAgentsOut](t, deadline, session, "list_agents", nil)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if fileSendAgentName(agent.Address) == name {
				return false, name + " is still listed"
			}
		}
		return true, ""
	})
}

// fileSendSystemOffer waits for the next file-transfer offer notice and returns
// its offer id.
func fileSendSystemOffer(t *testing.T, session *syscontainer.Session) string {
	t.Helper()
	frame, ok := session.Fake.WaitFrame(harness.EventTimeout)
	if !ok {
		t.Fatalf("session %s received no offer notice", session.Account)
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
		t.Fatalf("the offer notice has no JSON object: %.160q", body)
	}
	var object map[string]any
	if err := json.Unmarshal([]byte(body[i+1:]), &object); err != nil {
		t.Fatalf("decoding the offer notice: %v", err)
	}
	if event, _ := object["event"].(string); event != "offered" {
		t.Fatalf("the notice event is %q, want offered", event)
	}
	offerID, _ := object["offer_id"].(string)
	return offerID
}

// fileSendAwaitDeclined waits for an outgoing transfer to end declined and
// returns it.
func fileSendAwaitDeclined(t *testing.T, session *syscontainer.Session) mcpserver.TransferOut {
	t.Helper()
	var found mcpserver.TransferOut
	harness.EventuallyPoll(t, harness.EventTimeout, "the copycat's offer is declined", func(deadline time.Time) (bool, string) {
		out, state := sysPollDecode[mcpserver.ListTransfersOut](t, deadline, session, "list_transfers", nil)
		if state != "" {
			return false, state
		}
		for _, transfer := range out.Outgoing {
			if transfer.State == "declined" {
				found = transfer
				return true, ""
			}
		}
		return false, "no outgoing transfer is declined"
	})
	return found
}

// TestREQFileTransfer020_SenderFilterCrossAccount checks that accept_from names
// an agent by its full identifier, not its name and disambiguator: the entry
// admits the agent it names, and declines an agent of another account that
// registers under the same name with an identifier beginning with the same
// disambiguator.
func TestREQFileTransfer020_SenderFilterCrossAccount(t *testing.T) {
	if !syscontainer.InContainer() {
		syscontainer.Run(t, syscontainer.Plain, syscontainer.AsRoot("REQ-broker-config-118"))
		return
	}

	// The Broker generates its identity on its first start; read that identity.
	syscontainer.StartSystemBroker(t, "broker:\n  alias: sys\n").Stop(t)
	brokerFP := fileSendBrokerFingerprint(t)

	const topic = "e2e/files"
	a := syscontainer.NewSession(t, "peer", "alpha")
	aSocket := a.Fake.SocketPath()
	aID, _, err := broker.AgentIDFor(aSocket)
	if err != nil {
		t.Fatalf("deriving alpha's identifier: %v", err)
	}
	config := "broker:\n  alias: sys\nfiles:\n  accept_from: [\"alpha [" + string(aID) + "]@" + brokerFP + "\"]\n"
	syscontainer.StartSystemBroker(t, config)
	e2eSysWaitRegistered(t, a)
	e2eSysJoinTopic(t, a, topic)
	aSelf := e2eSysSelfAddress(t, a)
	ref := fileSendDisambiguator(t, fileSendUniqueAddress(t, a))

	b := syscontainer.NewSession(t, "other", "beta")
	e2eSysWaitRegistered(t, b)
	e2eSysJoinTopic(t, b, topic)
	e2eSysWaitVisible(t, b, topic, aSelf)

	// Positive control: the loaded entry admits alpha, so a policy that refuses
	// every sender would fail this case.
	peerHome := syscontainer.AccountHome(t, "peer")
	fileSendShellAs(t, "peer", `printf 'from alpha\n' > "$HOME/alpha-offer.txt"`)
	bSelf := e2eSysSelfAddress(t, b)
	if text, isError := a.Call(t, "send_file", map[string]any{"to": bSelf, "path": filepath.Join(peerHome, "alpha-offer.txt")}); isError {
		t.Fatalf("alpha's offer under its own entry failed: %s", text)
	}
	if text, isError := b.Call(t, "decline_file", map[string]any{"offer_id": fileSendSystemOffer(t, b)}); isError {
		t.Fatalf("declining alpha's offer: %s", text)
	}

	// alpha's session ends, and the name becomes available to another account.
	if err := a.MCP.Close(); err != nil {
		t.Fatalf("ending alpha's session: %v", err)
	}
	fileSendWaitGone(t, b, "alpha")

	// A Codex agent of another account takes the name with a thread id whose
	// full identifier begins with alpha's disambiguator. The account creates
	// its own working directory, codex home and offered file.
	uidOther := syscontainer.AccountUID(t, "other")
	homeOther := syscontainer.AccountHome(t, "other")
	workdir := filepath.Join(homeOther, "alpha")
	codexHome := filepath.Join(homeOther, ".codex")
	fileSendShellAs(t, "other",
		`mkdir -p "$HOME/alpha" "$HOME/.codex" && printf 'from a copycat account\n' > "$HOME/alpha/copycat.txt"`)
	threadID := fileSendCodexThreadID(t, uidOther, ref)
	codex := syscontainer.NewSession(t, "other", "codex",
		syscontainer.WithWorkdir(workdir),
		syscontainer.WithMCPServer(syscontainer.PeersBinary(), "mcp", "--agent-type", "codex"),
		syscontainer.WithMeta(map[string]any{"threadId": threadID}),
		syscontainer.WithEnv("CODEX_HOME="+codexHome),
	)
	e2eSysWaitRegistered(t, codex)
	e2eSysJoinTopic(t, codex, topic)

	// The copycat's displayed disambiguator repeats alpha's, but its full
	// identifier differs, and the Broker matches the full identifier.
	codexRef := fileSendDisambiguator(t, fileSendUniqueAddress(t, codex))
	if !strings.HasPrefix(codexRef, ref) {
		t.Fatalf("the copycat's disambiguator %q does not begin with alpha's %q", codexRef, ref)
	}
	if text, isError := codex.Call(t, "send_file", map[string]any{"to": bSelf, "path": filepath.Join(workdir, "copycat.txt")}); isError {
		t.Fatalf("the copycat's send_file failed at the source check: %s", text)
	}

	// The sender's own view reports the decline and its reason; then the
	// receiver's silence is checked.
	declined := fileSendAwaitDeclined(t, codex)
	if declined.Reason != "sender_not_allowed" {
		t.Fatalf("the copycat's transfer reason is %q, want sender_not_allowed", declined.Reason)
	}
	if frame, ok := b.Fake.WaitFrame(1500 * time.Millisecond); ok {
		t.Fatalf("the receiver got %q from %q, want no offer notice", frame.Content, frame.FromName)
	}
}
