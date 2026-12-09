//go:build e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestRelayAdmission checks that a relay user's valid key buys no admission: a
// non-peer that joins A through the relay is rejected as not a peer, A stores
// nothing, and A's audit names the dialer's certificate fingerprint.
func TestRelayAdmission(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay.AddUser(t, "alice")
	keyA, _ := relay.IssueKey(t, "alice")
	relay.AddUser(t, "mallory")
	keyM, _ := relay.IssueKey(t, "mallory")

	hostA := c.Node("hostA")
	admStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyA, Register: true},
	))
	admWaitRegistered(t, relay, 1)

	id := admRelayID(t, hostA, relay.Address())
	since := time.Now()
	c.RelayDialerStart(t, "hostB", harness.RelayDialerSpec{
		Relay:  relay.Address(),
		APIKey: keyM,
		ID:     id,
		Mode:   "hello",
	})
	defer c.RelayDialerStop(t, "hostB")

	var status harness.RelayDialerStatus
	harness.Eventually(t, harness.EventTimeout, "the relay dialer finishes", func() (bool, string) {
		status = c.RelayDialerStatus(t, "hostB")
		if status.Error != "" {
			return false, status.Error
		}
		return status.Done, "not done"
	})
	if status.Reject != linkpb.RejectReason_REJECT_REASON_NOT_A_PEER.String() {
		t.Fatalf("the admission was rejected with %q, want %q", status.Reject, linkpb.RejectReason_REJECT_REASON_NOT_A_PEER)
	}
	if !admIsFingerprint(status.Fingerprint) {
		t.Fatalf("the dialer reported fingerprint %q, want 64 lowercase hex digits", status.Fingerprint)
	}
	peer := admDecodeFingerprint(t, status.Fingerprint)

	harness.Eventually(t, harness.EventTimeout, "A audits the rejected connection", func() (bool, string) {
		events, detail := hostA.Oracle().Audit(t, since, 0)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, event := range events {
			if event.GetEvent() != localpb.AuditEventKind_AUDIT_EVENT_KIND_CONNECTION_REJECTED {
				continue
			}
			if bytes.Equal(event.GetPeer().GetFingerprint(), peer) {
				return true, ""
			}
		}
		return false, "no connection_rejected event names the dialer"
	})

	if admLists(t, hostA, status.Fingerprint) {
		t.Fatalf("A lists the rejected relayed dialer %s", status.Fingerprint)
	}
}

func admStartBroker(t *testing.T, host *harness.Node, config string, relays ...string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func admWaitRegistered(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the relay", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= want, fmt.Sprintf("%d registrations", status.Registrations)
	})
}

// admRelayID returns the rendezvous id host derives at relay.
func admRelayID(t *testing.T, host *harness.Node, relayAddr string) string {
	t.Helper()
	var fp [32]byte
	copy(fp[:], admDecodeFingerprint(t, admIdentityFingerprint(t, host)))
	id, err := relayaddr.ID(relayAddr, fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id at %s: %v", relayAddr, err)
	}
	return id
}

func admIdentityFingerprint(t *testing.T, host *harness.Node) string {
	t.Helper()
	path := filepath.Join(host.AccountHome(), ".peers", "identity.crt")
	data := host.ReadFile(t, path)
	block, _ := pem.Decode(data)
	if block == nil {
		t.Fatalf("%s is not a PEM certificate", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parsing %s: %v", path, err)
	}
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

func admDecodeFingerprint(t *testing.T, text string) []byte {
	t.Helper()
	out, err := hex.DecodeString(text)
	if err != nil || len(out) != 32 {
		t.Fatalf("fingerprint %q is not 32 bytes of hex: %v", text, err)
	}
	return out
}

func admIsFingerprint(text string) bool {
	if len(text) != 64 {
		return false
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func admLists(t *testing.T, host *harness.Node, fingerprint string) bool {
	t.Helper()
	resp, detail := host.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if hex.EncodeToString(broker.GetFingerprint()) == fingerprint {
			return true
		}
	}
	return false
}
