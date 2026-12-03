//go:build e2e

package e2e

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"net"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/link/linkpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/ctl"
	"github.com/wangzw/peers/test/e2e/harness"
)

// admPerSourceLimit is the link server's unauthenticated-connection limit for
// one source.
const admPerSourceLimit = 8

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
	admWaitKeys(t, relay, 2)

	hostA := c.Node("hostA")
	admStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r", Address: relay.Address(), APIKey: keyA, Register: true},
	)))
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

// TestRelaySourcesPerRelay checks that a Broker counts connections through each
// relay as one source separate from every direct source: pairings and a direct
// re-establishment succeed while a dialer holds more connections through R1
// than the per-source limit, and a pairing through R1 succeeds while one direct
// source is over the same limit. A Broker that paired may pair again after both
// sides removed the pairing.
func TestRelaySourcesPerRelay(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(4, 2))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC", "hostD"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay1 := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay2 := c.StartRelayNode(t, "relay2", harness.RelayNodeSpec{})

	relay1.AddUser(t, "bob")
	keyB1, _ := relay1.IssueKey(t, "bob")
	relay1.AddUser(t, "mallory")
	keyM, _ := relay1.IssueKey(t, "mallory")
	relay1.AddUser(t, "dave")
	keyD, _ := relay1.IssueKey(t, "dave")
	relay2.AddUser(t, "bob")
	keyB2, _ := relay2.IssueKey(t, "bob")
	relay2.AddUser(t, "carol")
	keyC, _ := relay2.IssueKey(t, "carol")
	admWaitKeys(t, relay1, 3)
	admWaitKeys(t, relay2, 2)

	hostA, hostB, hostC, hostD := c.Node("hostA"), c.Node("hostB"), c.Node("hostC"), c.Node("hostD")
	admStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers))
	// hostB logs at debug level so the test reads the per-source eviction record.
	admStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers, "log:\n  level: debug\n", harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: keyB1, Register: true},
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyB2, Register: true},
	)))
	admStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r2", Address: relay2.Address(), APIKey: keyC, Register: false},
	)))
	admStartBroker(t, hostD, harness.ConfigYAML(harness.FastTimers, harness.RelayEntriesYAML(
		harness.RelayEntry{Name: "r1", Address: relay1.Address(), APIKey: keyD, Register: false},
	)))
	admWaitRegistered(t, relay1, 1)
	admWaitRegistered(t, relay2, 1)

	opA := admOperator(t, hostA)
	defer opA.End(t)
	opB := admOperator(t, hostB)
	defer opB.End(t)
	opC := admOperator(t, hostC)
	defer opC.End(t)
	opD := admOperator(t, hostD)
	defer opD.End(t)

	// A and B pair directly, so A can re-establish that link by itself.
	key := admCreateKey(t, opB)
	opA.Call(t, "connect_broker", map[string]any{"address": admDirectAddress(c, "hostB"), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostA, "hostB.peer")
	admWaitConnected(t, hostB, "hostA.peer")

	// A dialer on relay1 holds more joined connections through R1 than B's
	// per-source limit. B logs a source_limit eviction naming R1 as the source,
	// which is the evidence that the relay source went over its limit.
	relaySource := "relay://" + relay1.Address()
	// The dialer runs on the relay's own node, where the test CA is not in the
	// system roots, so it pins the relay's certificate.
	c.RelayDialerStart(t, "relay1", harness.RelayDialerSpec{
		Relay:       relay1.Address(),
		APIKey:      keyM,
		Fingerprint: relay1.Fingerprint(),
		ID:          admRelayID(t, hostB, relay1.Address()),
		Mode:        "hold",
		Hold:        admPerSourceLimit + 4,
	})
	defer c.RelayDialerStop(t, "relay1")
	relayLimits := admSourceLimitCount(t, hostB, relaySource)
	admWaitSourceLimitAtLeast(t, c, "relay1", hostB, relaySource, relayLimits+1)

	// Read the eviction count as the pairings start; they must add at least one
	// more while they run, which is what shows the relay source stayed over its
	// limit during them.
	duringPairings := admSourceLimitCount(t, hostB, relaySource)

	// A re-establishes its direct link while the relay source is over its limit.
	c.Cut(t, "hostA", "hostB")
	c.Restore(t)
	admWaitConnected(t, hostA, "hostB.peer")
	admWaitConnected(t, hostB, "hostA.peer")

	// A Broker pairs with B through R2, whose source is separate from R1.
	key = admCreateKey(t, opB)
	opC.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, relay2.Address()), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostC, "hostB.peer")
	admWaitConnected(t, hostB, "hostC.peer")

	// A Broker pairs with B from a direct source.
	key = admCreateKey(t, opB)
	opD.Call(t, "connect_broker", map[string]any{"address": admDirectAddress(c, "hostB"), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostD, "hostB.peer")
	admWaitConnected(t, hostB, "hostD.peer")

	// The relay source stayed over its limit during the pairings: further
	// evictions arrived after the count read before them.
	admWaitSourceLimitAtLeast(t, c, "relay1", hostB, relaySource, duringPairings+1)

	// One direct source now floods B's listener past the same limit, while a
	// Broker pairs through R1, the separate relay source. The flood keeps a
	// source on 127.0.0.2 (one source beyond loopback's first address).
	c.RelayDialerStop(t, "relay1")
	c.StartFlood(t, "hostB", ctl.FloodStartRequest{
		Addr:      "127.0.0.1:17443",
		Sources:   1,
		PerSource: admPerSourceLimit + 4,
	})
	defer c.StopFlood(t, "hostB")
	harness.Eventually(t, harness.EventTimeout, "the direct source passes the per-source limit", func() (bool, string) {
		stats := c.FloodStats(t, "hostB")
		if stats.MaxOpen <= int64(admPerSourceLimit) {
			return false, fmt.Sprintf("the flood held at most %d connections open", stats.MaxOpen)
		}
		if admSourceLimitCount(t, hostB, "127.0.0.2") == 0 {
			return false, "no source_limit eviction for the direct source"
		}
		return true, ""
	})

	// D was paired directly; removing the pairing on both sides makes the next
	// pairing fresh, and it succeeds through R1.
	bFingerprint := admIdentityFingerprint(t, hostB)
	dFingerprint := admIdentityFingerprint(t, hostD)
	admDisconnect(t, opD, hostD, bFingerprint)
	admDisconnect(t, opB, hostB, dFingerprint)
	admWaitUnlisted(t, hostD, bFingerprint)
	admWaitUnlisted(t, hostB, dFingerprint)

	key = admCreateKey(t, opB)
	opD.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, relay1.Address()), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostD, "hostB.peer")
	admWaitConnected(t, hostB, "hostD.peer")

	// A Broker that already paired pairs again once both sides removed the
	// pairing.
	admDisconnect(t, opD, hostD, bFingerprint)
	admDisconnect(t, opB, hostB, dFingerprint)
	admWaitUnlisted(t, hostD, bFingerprint)
	admWaitUnlisted(t, hostB, dFingerprint)

	key = admCreateKey(t, opB)
	opD.Call(t, "connect_broker", map[string]any{"address": admAddressAt(t, key, relay1.Address()), "key": key.Key}).MustOK(t)
	admWaitConnected(t, hostD, "hostB.peer")
	admWaitConnected(t, hostB, "hostD.peer")
}

func admStartBroker(t *testing.T, host *harness.Node, config string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func admOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func admCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func admAddressAt(t *testing.T, key mcpserver.CreatePairingKeyOut, relayAddr string) string {
	t.Helper()
	want := "relay://" + relayAddr + "/"
	for _, address := range key.Addresses {
		if strings.Contains(address, want) {
			return address
		}
	}
	t.Fatalf("the pairing key shows no address at %s: %v", relayAddr, key.Addresses)
	return ""
}

func admDirectAddress(c *harness.Cluster, host string) string {
	return net.JoinHostPort(c.Addr(host, "net"), "17443")
}

func admWaitKeys(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts its issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys >= want, fmt.Sprintf("%d keys", status.Keys)
	})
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

func admWaitConnected(t *testing.T, host *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" is connected", func() (bool, string) {
		resp, detail := host.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == alias && broker.GetStatus() == localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
				return true, ""
			}
		}
		return false, "the peer is not connected"
	})
}

// admSourceLimitCount counts the source_limit eviction records in the Broker
// log whose source starts with source.
func admSourceLimitCount(t *testing.T, host *harness.Node, source string) int {
	t.Helper()
	needle := []byte(`"source":"` + source)
	cause := []byte(`"cause":"source_limit"`)
	n := 0
	for _, line := range bytes.Split(host.BrokerLog(t), []byte("\n")) {
		if bytes.Contains(line, needle) && bytes.Contains(line, cause) {
			n++
		}
	}
	return n
}

// admWaitSourceLimitAtLeast waits until the Broker log holds at least want
// source_limit evictions whose source starts with source.
func admWaitSourceLimitAtLeast(t *testing.T, c *harness.Cluster, dialerNode string, host *harness.Node, source string, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the source "+source+" passes the per-source limit", func() (bool, string) {
		got := admSourceLimitCount(t, host, source)
		status := c.RelayDialerStatus(t, dialerNode)
		return got >= want, fmt.Sprintf("%d source_limit evictions for this source, want %d; dialer open=%d; evicted sources: %v", got, want, status.Open, admSourceLimitSources(t, host))
	})
}

// admSourceLimitSources returns the distinct sources of the source_limit
// eviction records in the Broker log, sorted.
func admSourceLimitSources(t *testing.T, host *harness.Node) []string {
	t.Helper()
	cause := []byte(`"cause":"source_limit"`)
	prefix := []byte(`"source":"`)
	seen := map[string]bool{}
	for _, line := range bytes.Split(host.BrokerLog(t), []byte("\n")) {
		at := bytes.Index(line, prefix)
		if at < 0 || !bytes.Contains(line, cause) {
			continue
		}
		rest := line[at+len(prefix):]
		end := bytes.IndexByte(rest, '"')
		if end < 0 {
			continue
		}
		seen[string(rest[:end])] = true
	}
	out := make([]string, 0, len(seen))
	for source := range seen {
		out = append(out, source)
	}
	sort.Strings(out)
	return out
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

func admDisconnect(t *testing.T, session *harness.Session, host *harness.Node, fingerprint string) {
	t.Helper()
	alias := ""
	resp, detail := host.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if hex.EncodeToString(broker.GetFingerprint()) == fingerprint {
			alias = broker.GetAlias()
			break
		}
	}
	if alias == "" {
		t.Fatalf("the Broker does not list the peer %s", fingerprint)
	}
	session.Call(t, "disconnect_broker", map[string]any{"broker": alias}).MustOK(t)
}

func admWaitUnlisted(t *testing.T, host *harness.Node, fingerprint string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker drops the peer", func() (bool, string) {
		if admLists(t, host, fingerprint) {
			return false, "the peer is still listed"
		}
		return true, ""
	})
}
