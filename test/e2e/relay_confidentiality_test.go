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
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/broker/localpb"
	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/testkit/fakesession"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
	"github.com/wangzw/peers/test/e2e/node"
)

const (
	rdcRelayName = "readrelay"
	rdcTopic     = "relay-read-topic"
	rdcMessage   = "relay-read-body-marker"
	// rdcRelinkBound covers the dialer's longest reconnect wait, one dial and
	// handshake through the relay, and the project-wide three-second margin.
	rdcRelinkBound = harness.FastReconnectMax + harness.FastDialTimeout + 3*time.Second
	// rdcTamperedWindow spans several reconnect attempts while every one of them
	// is corrupted.
	rdcTamperedWindow = 3 * time.Second
	// rdcRecordLimit is the per-direction recording bound. A connection that
	// carries this many bytes in a direction may have been recorded only up to
	// the bound, so the test fails rather than scan a truncated prefix.
	rdcRecordLimit = 1 << 20
)

// TestRelayCannotRead checks that a relay carrying a pairing and a message
// exchange cannot read the message body, the agent names, the topic name or the
// pairing key, while the recordings at the dialers are shown to hold the relayed
// traffic itself.
func TestRelayCannotRead(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(2, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	relay := c.StartRelayNode(t, "relay1", harness.RelayNodeSpec{})
	relay.AddUser(t, "ralice")
	keyA, _ := relay.IssueKey(t, "ralice")
	relay.AddUser(t, "rbob")
	keyB, _ := relay.IssueKey(t, "rbob")
	rdcWaitKeys(t, relay, 2)

	// Record before the Brokers start: hostA's registration connection must be
	// recorded from its first byte.
	proxies := map[string]*harness.DialProxy{}
	for _, name := range []string{"hostA", "hostB"} {
		proxy := c.DialProxy(t, name)
		proxy.Record(relay.Address(), rdcRecordLimit)
		proxies[name] = proxy
	}

	hostA, hostB := c.Node("hostA"), c.Node("hostB")
	rdcStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rdcRelayName, Address: relay.Address(), APIKey: keyA, Register: true},
	))
	rdcStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rdcRelayName, Address: relay.Address(), APIKey: keyB, Register: false},
	))
	rdcWaitRegistered(t, relay, 1)

	opA := rdcOperator(t, hostA)
	defer opA.End(t)
	opB := rdcOperator(t, hostB)
	defer opB.End(t)

	// Neither Broker may reach the other directly, so the whole exchange is
	// relayed.
	undo := c.BlockPair(t, "hostA", "hostB")
	defer undo()
	key := rdcCreateKey(t, opA)
	address := rdcAddressAt(t, key, relay.Address())
	r := opB.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	r.MustOK(t)
	rdcWaitConnected(t, hostA, "hostB.peer")
	rdcWaitConnected(t, hostB, "hostA.peer")

	alpha := rdcSession(t, hostA, "rdalpha")
	defer alpha.End(t)
	bravo := rdcSession(t, hostB, "rdbravo")
	defer bravo.End(t)
	rdcWaitRegisteredSession(t, alpha, "rdalpha")
	rdcWaitRegisteredSession(t, bravo, "rdbravo")
	rdcJoinTopic(t, alpha, rdcTopic)
	rdcJoinTopic(t, bravo, rdcTopic)
	rdcWaitSharedTopic(t, alpha, "rdbravo", rdcTopic)

	r = alpha.Call(t, "send_message", map[string]any{"to": "rdbravo@hostB.peer", "message": rdcMessage})
	r.MustOK(t)
	frame := bravo.WaitFrame(t, harness.EventTimeout)
	if !strings.Contains(frame.Content, rdcMessage) {
		t.Fatalf("the delivered content %q does not carry %q", frame.Content, rdcMessage)
	}
	if !senderFieldHas(t, frame.FromName, "rdalpha@hostA.peer") {
		t.Fatalf("the message is signed %q, want rdalpha@hostA.peer and a fingerprint", frame.FromName)
	}

	recordings := map[string][]harness.DialConn{}
	for _, name := range []string{"hostA", "hostB"} {
		conns := proxies[name].Conns(relay.Address(), true)
		var up, down int64
		for _, conn := range conns {
			up += conn.BytesUp
			down += conn.BytesDown
		}
		if up == 0 || down == 0 {
			t.Fatalf("%s's recording of the relay carries %d bytes up and %d down, want bytes in both directions", name, up, down)
		}
		recordings[name] = conns
	}

	markers := []struct{ name, value string }{
		{"the message body", rdcMessage},
		{"an agent name", "rdalpha"},
		{"the other agent name", "rdbravo"},
		{"the topic name", rdcTopic},
		{"the pairing key", key.Key},
	}
	needles := make([][]byte, len(markers))
	for i, marker := range markers {
		needles[i] = []byte(marker.value)
	}

	// Record what the gateway exchanges with the relay, which carries the relay
	// control plane in plaintext, and check no marker appears in it.
	gw := relay.Gateway()
	if gw == nil {
		t.Fatal("the relay runs without a test gateway, so the gateway-to-relay hop cannot be recorded")
	}
	upstreamNeedles := []string{"/v2/"}
	for _, marker := range markers {
		upstreamNeedles = append(upstreamNeedles, marker.value)
	}
	upstreamBytes, upstreamTruncated, upstreamFound := gw.UpstreamWebSocketScan(t, upstreamNeedles)
	if upstreamTruncated {
		t.Fatalf("the gateway-to-relay recording dropped bytes at its limit, so a scan over it may miss a marker")
	}
	if upstreamBytes < int64(len(rdcMessage)) {
		t.Fatalf("the gateway exchanged %d bytes with the relay, below the %d-byte message, so the gateway-to-relay hop was not recorded", upstreamBytes, len(rdcMessage))
	}
	if !upstreamFound[0] {
		t.Fatal("the gateway-to-relay recording holds no plaintext control-plane marker")
	}
	for i, marker := range markers {
		if upstreamFound[i+1] {
			t.Fatalf("the gateway-to-relay recording holds %s %q", marker.name, marker.value)
		}
	}

	// Read the gateway's log and check no marker appears in it either.
	gatewayLog := gw.Log(t)
	if len(gatewayLog) == 0 {
		t.Fatal("the gateway kept no log, so the gateway's log cannot be checked")
	}
	if !bytes.Contains(gatewayLog, []byte("/v2/")) {
		t.Fatal("the gateway log holds no control-plane request line, so the gateway's log was not recorded")
	}
	for _, marker := range markers {
		if bytes.Contains(gatewayLog, []byte(marker.value)) {
			t.Fatalf("the gateway's log holds %s %q", marker.name, marker.value)
		}
	}

	for _, name := range []string{"hostA", "hostB"} {
		proxy := proxies[name]
		for _, conn := range recordings[name] {
			if conn.Outcome != "connected" {
				continue
			}
			for i, found := range proxy.Scan(conn.ID, needles) {
				if found {
					t.Fatalf("%s's recording of the relay holds %s %q", name, markers[i].name, markers[i].value)
				}
			}
			for _, direction := range []string{"up", "down"} {
				if records := proxy.TLSRecords(conn.ID, direction); len(records) == 0 {
					t.Fatalf("%s's recording of connection %s holds no TLS record going %s", name, conn.ID, direction)
				}
			}
		}
	}

	// Re-read the recordings: a connection that carried the recording bound in a
	// direction may hold only a prefix of that direction.
	for _, name := range []string{"hostA", "hostB"} {
		for _, conn := range proxies[name].Conns(relay.Address(), true) {
			if conn.Outcome != "connected" {
				continue
			}
			if conn.BytesUp >= rdcRecordLimit || conn.BytesDown >= rdcRecordLimit {
				t.Fatalf("%s's recording of connection %s to the relay carried %d bytes up and %d down, at or over the %d-byte recording bound, so it may be truncated", name, conn.ID, conn.BytesUp, conn.BytesDown, rdcRecordLimit)
			}
		}
	}

	logData := relay.Log(t)
	for _, marker := range markers {
		if bytes.Contains(logData, []byte(marker.value)) {
			t.Fatalf("the relay's log holds %s %q", marker.name, marker.value)
		}
	}
}

// TestRelayCannotAlter checks that a relay that flips a byte of the stream
// after joining two Brokers cannot deliver altered content: the tampered
// re-establishment of an established link never connects, and a pairing through
// the tampered relay fails with neither side storing the other.
func TestRelayCannotAlter(t *testing.T) {
	t.Parallel()

	c := harness.Up(t, harness.TopoRelay(3, 1))
	ca := c.CA(t)
	for _, name := range []string{"hostA", "hostB", "hostC"} {
		c.TrustCA(t, name, ca.CertPEM())
	}
	leaf, err := ca.Issue(node.LeafOptions{Hosts: []string{c.Addr("relay1", "net"), "relay1"}})
	if err != nil {
		t.Fatalf("issuing the faulty relay certificate: %v", err)
	}
	faultyAddr := net.JoinHostPort(c.Addr("relay1", "net"), "17444")
	faulty := c.StartFaultyRelay(t, "relay1", harness.FaultyRelaySpec{
		Listen:  ":17444",
		Address: faultyAddr,
		CertPEM: leaf.CertPEM,
		KeyPEM:  leaf.KeyPEM,
	})
	if faulty.Addr() != faultyAddr && faulty.Addr() != "0.0.0.0:17444" && faulty.Addr() != "[::]:17444" {
		t.Fatalf("the faulty relay listens at %q, want %q", faulty.Addr(), faultyAddr)
	}

	hostA, hostB, hostC := c.Node("hostA"), c.Node("hostB"), c.Node("hostC")
	rdcStartBroker(t, hostA, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rdcRelayName, Address: faultyAddr, APIKey: relayKeyOf("a"), Register: true},
	))
	rdcStartBroker(t, hostB, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rdcRelayName, Address: faultyAddr, APIKey: relayKeyOf("b"), Register: false},
	))
	rdcStartBroker(t, hostC, harness.ConfigYAML(harness.FastTimers), harness.RelayEntriesYAML(
		harness.RelayEntry{Name: rdcRelayName, Address: faultyAddr, APIKey: relayKeyOf("c"), Register: false},
	))
	aFingerprint := rdcIdentityFingerprint(t, hostA)
	var fp [32]byte
	copy(fp[:], rdcDecodeFingerprint(t, aFingerprint))
	aID, err := relayaddr.ID(faultyAddr, fp)
	if err != nil {
		t.Fatalf("deriving A's rendezvous id at the faulty relay: %v", err)
	}
	rdcWaitFaultyRegistered(t, faulty, aID)

	opA := rdcOperator(t, hostA)
	defer opA.End(t)
	opB := rdcOperator(t, hostB)
	defer opB.End(t)
	opC := rdcOperator(t, hostC)
	defer opC.End(t)

	undo := c.BlockPair(t, "hostA", "hostB")
	defer undo()
	key := rdcCreateKey(t, opA)
	address := rdcAddressAt(t, key, faultyAddr)
	r := opB.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
	r.MustOK(t)
	rdcWaitConnected(t, hostA, "hostB.peer")
	rdcWaitConnected(t, hostB, "hostA.peer")

	alpha := rdcSession(t, hostA, "rdalpha")
	defer alpha.End(t)
	bravo := rdcSession(t, hostB, "rdbravo")
	defer bravo.End(t)
	rdcWaitRegisteredSession(t, alpha, "rdalpha")
	rdcWaitRegisteredSession(t, bravo, "rdbravo")
	// Remote agents are visible only through a shared topic, and the roster
	// crosses the relayed link, so both sides must share one before the link is
	// disturbed.
	rdcJoinTopic(t, alpha, rdcTopic)
	rdcJoinTopic(t, bravo, rdcTopic)
	rdcWaitSharedTopic(t, alpha, "rdbravo", rdcTopic)

	t.Run("REQ-relay-002 an established link under a tampered relay", func(t *testing.T) {
		defer faulty.Tamper(t, -1)
		faulty.Tamper(t, 10)

		dials := rdcDialLegs(t, faulty)
		conn := rdcOneRelayConn(t, c, "hostB", faultyAddr)
		// Hold hostA's side of the old link at its dial proxy: the relay's
		// teardown is queued there and reaches hostA only when the test releases
		// it. The dialer redials within a few hundred milliseconds of the reset,
		// so without the hold the Consistently window races the teardown and can
		// see the old link still connected.
		release := c.StallConn(t, "hostA", rdcRelayDataConn(t, c, "hostA", faultyAddr))
		c.ResetConn(t, "hostB", conn)
		harness.Eventually(t, rdcRelinkBound, "the dialer to reach the tampered relay again", func() (bool, string) {
			return rdcDialLegs(t, faulty) > dials, fmt.Sprintf("%d dial legs", rdcDialLegs(t, faulty))
		})
		// Release the held teardown and wait for both ends to report the old
		// link down before the window below. That window is about the tampered
		// re-establishment, not about how long the old link's teardown takes to
		// reach hostA.
		release()
		harness.Eventually(t, rdcRelinkBound, "both ends to report the old link down", func() (bool, string) {
			if state, ok := rdcPeerConnected(t, hostA, "hostB.peer"); ok {
				return false, "hostA still reports the old link connected: " + state
			}
			if state, ok := rdcPeerConnected(t, hostB, "hostA.peer"); ok {
				return false, "hostB still reports the old link connected: " + state
			}
			return true, ""
		})

		// The corrupted handshake never completes, so the link stays down and no
		// message can reach either side while the relay alters its bytes.
		harness.Consistently(t, rdcTamperedWindow, "the tampered re-establishment stays unconnected", func() (bool, string) {
			if state, ok := rdcPeerConnected(t, hostA, "hostB.peer"); ok {
				return false, "hostA reports the link connected: " + state
			}
			if state, ok := rdcPeerConnected(t, hostB, "hostA.peer"); ok {
				return false, "hostB reports the link connected: " + state
			}
			return true, ""
		})

		faulty.Tamper(t, -1)
		harness.Eventually(t, rdcRelinkBound, "the link re-establishes once the relay stops altering bytes", func() (bool, string) {
			if state, ok := rdcPeerConnected(t, hostA, "hostB.peer"); !ok {
				return false, "hostA: " + state
			}
			if state, ok := rdcPeerConnected(t, hostB, "hostA.peer"); !ok {
				return false, "hostB: " + state
			}
			return true, ""
		})
		rdcWaitAgent(t, alpha, "rdbravo", "hostB.peer")

		const intact = "relay-alter-intact-marker"
		r := alpha.Call(t, "send_message", map[string]any{"to": "rdbravo@hostB.peer", "message": intact})
		r.MustOK(t)
		frame := bravo.WaitFrame(t, harness.EventTimeout)
		if !strings.Contains(frame.Content, intact) {
			t.Fatalf("the delivered content %q does not carry the intact marker %q", frame.Content, intact)
		}
	})

	// A flip this far into the dialer-to-target stream lands after the
	// end-to-end TLS handshake and the peers handshake, inside a later
	// application message. The link comes up; the message carrying the flipped
	// byte and every message after it are lost, and neither side receives
	// altered content.
	t.Run("REQ-relay-002 a message under a tampered relay", func(t *testing.T) {
		defer faulty.Tamper(t, -1)
		const tamperOffset = 256 << 10
		faulty.Tamper(t, tamperOffset)

		dials := rdcDialLegs(t, faulty)
		conn := rdcOneRelayConn(t, c, "hostB", faultyAddr)
		c.ResetConn(t, "hostB", conn)
		harness.Eventually(t, rdcRelinkBound, "the dialer to reach the tampered relay again", func() (bool, string) {
			return rdcDialLegs(t, faulty) > dials, fmt.Sprintf("%d dial legs", rdcDialLegs(t, faulty))
		})
		harness.Eventually(t, rdcRelinkBound, "the link to come up before the flip is reached", func() (bool, string) {
			if state, ok := rdcPeerConnected(t, hostA, "hostB.peer"); !ok {
				return false, "hostA: " + state
			}
			if state, ok := rdcPeerConnected(t, hostB, "hostA.peer"); !ok {
				return false, "hostB: " + state
			}
			return true, ""
		})
		rdcWaitAgent(t, bravo, "rdalpha", "hostA.peer")

		// Send from the dialer more than the tampered offset, so the flipped
		// byte falls inside one of these messages. The receiving Broker admits a
		// burst of ten messages per peer, so four large messages carry the bytes.
		// A send may fail once the tampering is reached, which is itself an
		// outcome of the tampering; the assertions below judge it.
		var bodies []string
		sent := 0
		for i := 0; sent <= tamperOffset; i++ {
			body := fmt.Sprintf("alter-%03d-%s", i, strings.Repeat("m", 70000))
			r := bravo.Call(t, "send_message", map[string]any{"to": "rdalpha@hostA.peer", "message": body})
			if r.IsError {
				t.Logf("the dialer's send stopped after %d bytes: %s", sent, r.Text)
				break
			}
			bodies = append(bodies, body)
			sent += len(body)
		}

		// The altered TLS record fails the receiver's integrity check, so the
		// relayed connection closes and the Broker redials. This break carries
		// REQ-relay-002 on the real flow: the altered record never reaches either
		// side as content, so the delivery comparison below cannot fire here and
		// TestAlteredDeliveriesReported exercises the report itself.
		harness.Eventually(t, rdcRelinkBound, "the tampered link to break", func() (bool, string) {
			return rdcDialLegs(t, faulty) > dials+1, fmt.Sprintf("%d dial legs", rdcDialLegs(t, faulty))
		})

		// Every delivered message is one the dialer sent, byte for byte: the
		// flipped byte reached neither side as altered content.
		intact := map[string]bool{}
		for _, body := range bodies {
			intact[body] = true
		}
		for _, body := range alteredDeliveries(alpha.Fake().Frames(), intact) {
			t.Errorf("the receiver got an altered message whose body is %.80q", body)
		}
	})

	t.Run("REQ-relay-002 a pairing under a tampered relay", func(t *testing.T) {
		defer faulty.Tamper(t, -1)
		faulty.Tamper(t, 10)

		key := rdcCreateKey(t, opA)
		address := rdcAddressAt(t, key, faultyAddr)
		r := opC.Call(t, "connect_broker", map[string]any{"address": address, "key": key.Key})
		if !r.IsError {
			t.Fatalf("the pairing through the tampered relay succeeded: %s", r.Text)
		}

		cFingerprint := rdcIdentityFingerprint(t, hostC)
		if rdcLists(t, hostA, cFingerprint) {
			t.Fatalf("A lists C after a pairing the relay altered")
		}
		if rdcLists(t, hostC, aFingerprint) {
			t.Fatalf("C lists A after a pairing the relay altered")
		}
	})
}

// alteredDeliveries returns the bodies of the delivered "alter-" messages that
// the dialer did not send, or that carry no readable envelope, so a caller can
// require none was delivered altered.
func alteredDeliveries(frames []fakesession.Frame, sent map[string]bool) []string {
	var altered []string
	for _, frame := range frames {
		if !strings.Contains(frame.Content, "alter-") {
			continue
		}
		body, ok := envelopeBody(frame.Content)
		if !ok || !sent[body] {
			altered = append(altered, body)
		}
	}
	return altered
}

// envelopeBody returns the message body of a delivered envelope.
func envelopeBody(content string) (string, bool) {
	openEnd := strings.Index(content, ">\n")
	if openEnd < 0 {
		return "", false
	}
	body := content[openEnd+2:]
	const closing = "\n</cross-session-message>"
	if !strings.HasSuffix(body, closing) {
		return "", false
	}
	return strings.TrimSuffix(body, closing), true
}

// TestAlteredDeliveriesReported checks that the delivery comparison reports a
// frame whose body differs from every body the dialer sent, so REQ-relay-002's
// content check can fail when an altered message is delivered.
func TestAlteredDeliveriesReported(t *testing.T) {
	sent := map[string]bool{"alter-000-sent": true}
	frames := []fakesession.Frame{
		{Content: "<cross-session-message from=\"hostB\">\nalter-000-sent\n</cross-session-message>"},
		{Content: "<cross-session-message from=\"hostB\">\nalter-000-tampered\n</cross-session-message>"},
	}
	altered := alteredDeliveries(frames, sent)
	if len(altered) != 1 || altered[0] != "alter-000-tampered" {
		t.Fatalf("alteredDeliveries = %q, want the tampered body", altered)
	}
}

func rdcStartBroker(t *testing.T, host *harness.Node, config string, relays ...string) {
	t.Helper()
	start := host.StartBroker(t, harness.BrokerSpec{ConfigYAML: config, RelaysYAML: strings.Join(relays, "")})
	if !start.Running {
		t.Fatalf("the Broker did not start: exit code %d: %s", start.ExitCode, strings.TrimSpace(start.StderrLast))
	}
}

func rdcOperator(t *testing.T, host *harness.Node) *harness.Session {
	t.Helper()
	s := host.StartSession(t, harness.SessionSpec{Name: "operator", StartMCP: true, NoSocketEnv: true})
	harness.WaitConnected(t, s, harness.EventTimeout)
	return s
}

func rdcSession(t *testing.T, host *harness.Node, name string) *harness.Session {
	t.Helper()
	return host.StartSession(t, harness.SessionSpec{Name: name, StartMCP: true})
}

func rdcCreateKey(t *testing.T, session *harness.Session) mcpserver.CreatePairingKeyOut {
	t.Helper()
	r := session.Call(t, "create_pairing_key", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	return out
}

func rdcAddressAt(t *testing.T, key mcpserver.CreatePairingKeyOut, relayAddr string) string {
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

func rdcWaitKeys(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the relay adopts its issued keys", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Keys >= want, fmt.Sprintf("%d keys", status.Keys)
	})
}

func rdcWaitRegistered(t *testing.T, relay *harness.RelayNode, want int) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the relay", func() (bool, string) {
		status, ok := relay.Status(t)
		if !ok {
			return false, "no status record"
		}
		return status.Registrations >= want, fmt.Sprintf("%d registrations", status.Registrations)
	})
}

func rdcWaitFaultyRegistered(t *testing.T, faulty *harness.FaultyRelay, id string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the Broker registers at the faulty relay", func() (bool, string) {
		return faulty.Registered(t, id), "not registered"
	})
}

func rdcWaitConnected(t *testing.T, host *harness.Node, alias string) {
	t.Helper()
	harness.Eventually(t, harness.EventTimeout, "the link to "+alias+" is connected", func() (bool, string) {
		state, ok := rdcPeerConnected(t, host, alias)
		return ok, state
	})
}

func rdcPeerConnected(t *testing.T, host *harness.Node, alias string) (string, bool) {
	t.Helper()
	resp, detail := host.Oracle().ListBrokers(t)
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

func rdcWaitRegisteredSession(t *testing.T, session *harness.Session, name string) {
	t.Helper()
	harness.WaitRegistered(t, session, harness.ListAgentsWaitBound)
	out := rdcListAgents(t, session)
	if !strings.HasPrefix(out.Self, name+"@") {
		t.Fatalf("the session's own address is %q, want %s@…", out.Self, name)
	}
}

func rdcJoinTopic(t *testing.T, session *harness.Session, topic string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.TopicCallWaitBound, "joining the topic "+topic, func(deadline time.Time) (bool, string) {
		r, err := session.PollCallWithin(t, deadline, harness.TopicCallPollBound, "join_topic", map[string]any{"name": topic})
		if err != nil {
			return false, err.Error()
		}
		if r.IsError {
			return false, r.Text
		}
		return true, ""
	})
}

// rdcWaitAgent waits until the session sees the agent at name@alias.
func rdcWaitAgent(t *testing.T, session *harness.Session, name, alias string) {
	t.Helper()
	want := name + "@" + alias
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the agent "+want+" is listed", func(deadline time.Time) (bool, string) {
		out, state := rdcListAgentsPoll(t, deadline, session)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			if agent.Address == want {
				return true, ""
			}
		}
		return false, "the agent is not listed"
	})
}

func rdcWaitSharedTopic(t *testing.T, session *harness.Session, peerName, topic string) {
	t.Helper()
	harness.EventuallyPoll(t, harness.ListAgentsWaitBound, "the peer shares the topic "+topic, func(deadline time.Time) (bool, string) {
		out, state := rdcListAgentsPoll(t, deadline, session)
		if state != "" {
			return false, state
		}
		for _, agent := range out.Agents {
			name, _ := rdcSplitAddress(agent.Address)
			if name != peerName {
				continue
			}
			for _, shared := range agent.SharedTopics {
				if shared == topic {
					return true, ""
				}
			}
			return false, fmt.Sprintf("shared topics are %v", agent.SharedTopics)
		}
		return false, "the peer is not listed"
	})
}

func rdcListAgents(t *testing.T, session *harness.Session) mcpserver.ListAgentsOut {
	t.Helper()
	r := session.Call(t, "list_agents", nil)
	r.MustOK(t)
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		t.Fatalf("decoding list_agents: %v", err)
	}
	return out
}

func rdcListAgentsPoll(t *testing.T, deadline time.Time, session *harness.Session) (mcpserver.ListAgentsOut, string) {
	t.Helper()
	r, err := session.PollCall(t, deadline, "list_agents", nil)
	if err != nil {
		return mcpserver.ListAgentsOut{}, err.Error()
	}
	if r.IsError {
		return mcpserver.ListAgentsOut{}, r.Text
	}
	out, err := harness.Decode[mcpserver.ListAgentsOut](string(r.Structured))
	if err != nil {
		return mcpserver.ListAgentsOut{}, "decoding list_agents: " + err.Error()
	}
	return out, ""
}

func rdcSplitAddress(address string) (name, alias string) {
	at := strings.LastIndexByte(address, '@')
	if at < 0 {
		return address, ""
	}
	return address[:at], address[at+1:]
}

// rdcRelayDataConn returns the one open relay data connection from host to
// addr, as the endpoints the host's dial proxy reports for it.
func rdcRelayDataConn(t *testing.T, c *harness.Cluster, host, addr string) harness.TCPConn {
	t.Helper()
	var out harness.TCPConn
	harness.Eventually(t, harness.EventTimeout, "exactly one relay data connection from "+host, func() (bool, string) {
		var open []harness.DialConn
		for _, conn := range c.DialProxy(t, host).Conns(addr, false) {
			if conn.Purpose == "relay-data" && conn.State == "open" {
				open = append(open, conn)
			}
		}
		if len(open) != 1 {
			return false, fmt.Sprintf("%d open relay data connections", len(open))
		}
		out = harness.TCPConn{Local: open[0].Local, Remote: open[0].Remote}
		return true, ""
	})
	return out
}

// rdcOneRelayConn returns the one established connection from host to addr.
func rdcOneRelayConn(t *testing.T, c *harness.Cluster, host, addr string) harness.TCPConn {
	t.Helper()
	var conn harness.TCPConn
	harness.Eventually(t, harness.EventTimeout, "exactly one connection from "+host+" to the relay", func() (bool, string) {
		conns := c.Conns(t, host, addr)
		if len(conns) != 1 {
			return false, fmt.Sprintf("%d established connections", len(conns))
		}
		conn = conns[0]
		return true, ""
	})
	return conn
}

func rdcDialLegs(t *testing.T, faulty *harness.FaultyRelay) int {
	t.Helper()
	count := 0
	for _, leg := range faulty.Legs(t) {
		if leg.Kind == "dials" {
			count++
		}
	}
	return count
}

func rdcIdentityFingerprint(t *testing.T, host *harness.Node) string {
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

func rdcDecodeFingerprint(t *testing.T, text string) []byte {
	t.Helper()
	out, err := hex.DecodeString(text)
	if err != nil || len(out) != 32 {
		t.Fatalf("fingerprint %q is not 32 bytes of hex: %v", text, err)
	}
	return out
}

func rdcLists(t *testing.T, host *harness.Node, fingerprint string) bool {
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
