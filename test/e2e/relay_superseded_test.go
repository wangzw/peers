//go:build e2e

package e2e

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/test/e2e/harness"
)

const (
	relaySupersededRelayName = "r"
	relaySupersededUserA     = "alice"
	relaySupersededUserB     = "bob"
	relaySupersededMessage   = "the relayed link survived the supersession"
)

// relaySupersededTimers keeps the keepalive short but its timeout a few
// seconds: the same values drive the gRPC server on the accepting side, where a
// sub-second timeout drops a healthy relayed link whenever one ping round trip
// takes longer under load. The timeout must stay below the interval. Two
// rounds are enough for the stalled registration leg to miss a Pong and
// register again, which supersedes the earlier registration.
const relaySupersededTimers = `link:
  keepalive_interval: 5s
  keepalive_timeout: 3s
`

// relaySupersededStableWindow spans two keepalive rounds, so a link the
// supersession dropped and then restored shows a link_down event in the window.
const relaySupersededStableWindow = 10 * time.Second

// TestRelaySupersededKeepsLinks checks that a relayed link stays up and carries
// a message when the relay supersedes the registration it was joined under.
func TestRelaySupersededKeepsLinks(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	// A short heartbeat makes the Broker treat a stalled registration stream as
	// lost (three heartbeat intervals) inside the event timeout, so it registers
	// again and the relay supersedes the earlier registration.
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{
		ConfigYAML: "relay:\n  heartbeat_interval: 5s\n",
	})
	ca := c.CA(t)
	for _, node := range []string{"hostA", "hostB"} {
		c.TrustCA(t, node, ca.CertPEM())
	}
	relay.AddUser(t, relaySupersededUserA)
	relay.AddUser(t, relaySupersededUserB)
	keyA, _ := relay.IssueKey(t, relaySupersededUserA)
	keyB, _ := relay.IssueKey(t, relaySupersededUserB)
	relaySupersededWaitKeys(t, relay)

	hostA := c.Node("hostA")
	hostB := c.Node("hostB")
	entryA := relay.Entry(relaySupersededRelayName, keyA, true)
	entryB := relay.Entry(relaySupersededRelayName, keyB, false)
	relaySupersededStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers, relaySupersededTimers), harness.RelayEntriesYAML(entryA))
	relaySupersededStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(entryB))

	alice := hostA.StartSession(t, harness.SessionSpec{Name: "alice", StartMCP: true, Workdir: hostA.Workspace(t, "plain", "", "")})
	defer alice.End(t)
	bob := hostB.StartSession(t, harness.SessionSpec{Name: "bob", StartMCP: true, Workdir: hostB.Workspace(t, "plain", "", "")})
	defer bob.End(t)
	harness.WaitRegistered(t, alice, harness.EventTimeout)
	harness.WaitRegistered(t, bob, harness.EventTimeout)
	pairJoin(t, alice, "relayed-supersession")
	pairJoin(t, bob, "relayed-supersession")

	relaySupersededWaitState(t, alice, "registered")
	// A holds only its registration stream to the relay before the pairing; an
	// idle pooled request connection may share the relay address, so the stream
	// is selected by its dial purpose rather than by counting connections.
	registration := relaySupersededRegistrationConn(t, c, "hostA", relay.Address())
	c.BlockPair(t, "hostA", "hostB")

	key := relaySupersededCreateKey(t, alice)
	address := relaySupersededRelayAddress(t, key)
	r := bob.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	r.MustOK(t)
	relaySupersededWaitPeer(t, hostA, "hostB.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR)
	relaySupersededWaitPeer(t, hostB, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER)

	bFingerprint := relaySupersededPeerFingerprint(t, hostA, "hostB.peer")
	aFingerprint := relaySupersededPeerFingerprint(t, hostB, "hostA.peer")

	since := time.Now()
	// Stall, never reset, the registration connection: the relay keeps the old
	// registration while A abandons the leg and registers over a new connection.
	c.StallConn(t, "hostA", registration)
	relaySupersededWaitSuperseded(t, relay)

	relaySupersededWaitState(t, alice, "registered")
	harness.Consistently(t, relaySupersededStableWindow, "both Brokers keep the relayed link up after the supersession", func() (bool, string) {
		if state, ok := relaySupersededPeerConnected(t, hostA, "hostB.peer"); !ok {
			return false, "hostA: " + state
		}
		if state, ok := relaySupersededPeerConnected(t, hostB, "hostA.peer"); !ok {
			return false, "hostB: " + state
		}
		return true, ""
	})

	harness.EventuallyPoll(t, harness.EventTimeout, "alice sees bob@hostB.peer after the supersession", func(deadline time.Time) (bool, string) {
		out, state := pairListAgentsPoll(t, deadline, alice)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.Address == "bob@hostB.peer" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("agents: %v", out.Agents)
	})

	r = alice.Call(t, "send_message", map[string]any{"to": "bob@hostB.peer", "message": relaySupersededMessage})
	r.MustOK(t)
	frame := bob.WaitFrame(t, harness.EventTimeout)
	if !senderFieldHas(t, frame.FromName, "alice@hostA.peer") {
		t.Fatalf("the message is signed %q, want alice@hostA.peer and a fingerprint", frame.FromName)
	}
	if !strings.Contains(frame.Content, relaySupersededMessage) {
		t.Fatalf("the delivered content is %q, want it to carry %q", frame.Content, relaySupersededMessage)
	}

	relaySupersededWaitPeer(t, hostA, "hostB.peer", localpb.PeerRole_PEER_ROLE_ACCEPTOR)
	relaySupersededWaitPeer(t, hostB, "hostA.peer", localpb.PeerRole_PEER_ROLE_DIALER)
	relaySupersededAssertNoLinkDown(t, hostA, bFingerprint, since)
	relaySupersededAssertNoLinkDown(t, hostB, aFingerprint, since)
	relaySupersededWaitState(t, alice, "registered")
}

// relaySupersededWaitKeys waits until the running relay has adopted the two
// issued keys, so the Brokers' first registration is not refused.
func relaySupersededWaitKeys(t *testing.T, relay *harness.RelayNode) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts both issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "the relay has no status record"
		}
		return status.Keys >= 2, fmt.Sprintf("the relay knows %d keys", status.Keys)
	})
}

func relaySupersededStartBroker(t *testing.T, node *harness.Node, config string, relays ...string) {
	t.Helper()
	start := node.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

// relaySupersededRegistrationConn returns the one open registration-stream
// connection from node to the relay, as the dial proxy records its purpose.
func relaySupersededRegistrationConn(t *testing.T, c *harness.Cluster, node, remote string) harness.TCPConn {
	t.Helper()
	var conn harness.TCPConn
	harness.Eventually(t, harness.EventTimeout, "exactly one registration stream from "+node+" to the relay", func() (bool, string) {
		var streams []harness.DialConn
		for _, dc := range c.DialProxy(t, node).Conns(remote, false) {
			if dc.Purpose == "relay-stream" && dc.State == "open" {
				streams = append(streams, dc)
			}
		}
		if len(streams) != 1 {
			return false, fmt.Sprintf("%d open relay-stream connections", len(streams))
		}
		conn = harness.TCPConn{Local: streams[0].Local, Remote: streams[0].Remote}
		return true, ""
	})
	return conn
}

func relaySupersededCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func relaySupersededRelayAddress(t *testing.T, key mcpserver.CreatePairingKeyOut) string {
	t.Helper()
	for _, address := range key.Addresses {
		if strings.Contains(address, "relay://") {
			return address
		}
	}
	t.Fatalf("the pairing key shows no relay address: %v", key.Addresses)
	return ""
}

func relaySupersededWaitState(t *testing.T, session *harness.Session, want string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.EventTimeout, "the relay state is "+want, func(deadline time.Time) (bool, string) {
		r, err := session.PollCall(t, deadline, "list_brokers", nil)
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		out, err := harness.Decode[relaySupersededBrokerList](string(r.Structured))
		if err != nil {
			return false, "decoding list_brokers: " + err.Error()
		}
		for _, relay := range out.Relays {
			if relay.Name != relaySupersededRelayName {
				continue
			}
			if relay.State != want {
				return false, fmt.Sprintf("state is %q (%s), want %q", relay.State, relay.Detail, want)
			}
			return true, ""
		}
		return false, "the relay is not listed"
	})
}

func relaySupersededWaitPeer(t *testing.T, node *harness.Node, alias string, role localpb.PeerRole) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the local interface reports "+alias+" connected", func() (bool, string) {
		state, ok := relaySupersededPeerConnected(t, node, alias)
		if !ok {
			return false, state
		}
		resp, detail := node.Oracle().ListBrokers(t)
		if detail != nil {
			return false, detail.GetMessage()
		}
		for _, broker := range resp.GetBrokers() {
			if broker.GetAlias() == alias && broker.GetRole() != role {
				return false, fmt.Sprintf("role is %v, want %v", broker.GetRole(), role)
			}
		}
		return true, ""
	})
}

func relaySupersededPeerConnected(t *testing.T, node *harness.Node, alias string) (string, bool) {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		return detail.GetMessage(), false
	}
	for _, broker := range resp.GetBrokers() {
		if broker.GetAlias() != alias {
			continue
		}
		if broker.GetStatus() != localpb.BrokerStatus_BROKER_STATUS_CONNECTED {
			return "status is not CONNECTED", false
		}
		return "", true
	}
	return "the peer is not listed", false
}

func relaySupersededPeerFingerprint(t *testing.T, node *harness.Node, alias string) []byte {
	t.Helper()
	resp, detail := node.Oracle().ListBrokers(t)
	if detail != nil {
		t.Fatalf("listing Brokers: %s", detail.GetMessage())
	}
	for _, broker := range resp.GetBrokers() {
		if broker.GetAlias() == alias {
			return broker.GetFingerprint()
		}
	}
	t.Fatalf("%s is not listed", alias)
	return nil
}

func relaySupersededWaitSuperseded(t *testing.T, relay *harness.RelayNode) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay logs the earlier registration as superseded", func() (bool, string) {
		records, _ := relay.ConnLog(t)
		for _, record := range records {
			if record.Kind == "registration" && record.User == relaySupersededUserA && record.CloseReason == "superseded" {
				return true, ""
			}
		}
		return false, fmt.Sprintf("no superseded registration in %d records", len(records))
	})
}

func relaySupersededAssertNoLinkDown(t *testing.T, node *harness.Node, peer []byte, since time.Time) {
	t.Helper()
	events, detail := node.Oracle().Audit(t, since, 0)
	if detail != nil {
		t.Fatalf("reading the audit: %s", detail.GetMessage())
	}
	for _, event := range events {
		if event.GetEvent() == localpb.AuditEventKind_AUDIT_EVENT_KIND_LINK_DOWN && bytes.Equal(event.GetPeer().GetFingerprint(), peer) {
			t.Fatalf("the audit records a link_down for the peer at %s: %s", event.GetTime().AsTime(), event.GetDetail())
		}
	}
}

type relaySupersededBrokerList struct {
	Brokers []mcpserver.BrokerOut      `json:"brokers"`
	Relays  []relaySupersededRelayItem `json:"relays"`
}

type relaySupersededRelayItem struct {
	Name    string `json:"name"`
	Address string `json:"address"`
	State   string `json:"state"`
	Detail  string `json:"detail"`
}
