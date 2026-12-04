//go:build e2e

package relayreg

import (
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay008_InvalidKeyForwardsNothing checks that a Broker with an invalid
// key gets no registration, that its dial through the relay names the rejected
// key, and that the relay forwards nothing.
func TestREQRelay008_InvalidKeyForwardsNothing(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	hostA, hostB := rc.broker(t, "hostA"), rc.broker(t, "hostB")
	waitRelayState(t, hostA, "home", "registered", "")

	setRelayEntry(t, hostB, harness.RelayEntry{
		Name: "home", Address: rn.Address(), APIKey: "prk_invalid_key_85", Register: true,
	})
	waitRelayState(t, hostB, "home", "registration failed", "relay rejected the API key")

	opA := rc.peer(t, "hostA", "auth8opa")
	opB := rc.peer(t, "hostB", "auth8opb")
	keyResult := opA.sess.Call(t, "create_pairing_key", map[string]any{})
	keyResult.MustOK(t)
	pairKey, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(keyResult.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	shown := relayAddressIn(t, pairKey.Addresses, rn.Address())
	failed := opB.sess.Call(t, "connect_broker", map[string]any{"address": shown, "key": pairKey.Key})
	if !failed.IsError {
		t.Fatalf("the dial with the invalid key succeeded: %s", failed.Text)
	}
	code, _, ok := harness.ToolError(failed.Text)
	if !ok || code != "relay_failed" {
		t.Errorf("the pairing failure has code %q, want relay_failed: %s", code, failed.Text)
	}
	if !strings.Contains(failed.Text, "relay rejected the API key") {
		t.Errorf("the pairing failure does not name the rejected key: %s", failed.Text)
	}

	// The relay forwarded nothing.
	records, _ := rn.ConnLog(t)
	for _, record := range records {
		if record.Kind == "relayed" {
			t.Errorf("the relay logged a relayed connection: %v", record.Fields)
		}
	}
	if status, ok := rn.Status(t); !ok || status.RelayedConnections != 0 {
		t.Errorf("the status record counts %d relayed connections, want 0", status.RelayedConnections)
	}
}

// TestREQRelay009_RegistrationUnderAnotherIdentity checks that a registration
// under a rendezvous id that belongs to another identity is refused, and that a
// dial naming that id still reaches the real Broker.
func TestREQRelay009_RegistrationUnderAnotherIdentity(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		UserEntries: map[string][]relayUserEntry{
			"hostA": {{Relay: "relay1", User: "alice", Name: "home", Register: true}},
		},
	})
	rn := rc.relay(t, "relay1")
	hostA := rc.broker(t, "hostA")
	key := rc.key(t, "relay1", "alice")
	waitRelayState(t, hostA, "home", "registered", "")
	id, err := relayaddr.ID(rn.Address(), brokerFingerprint(t, hostA))
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}

	rc.c.RelayClientIdentity(t, "hostA", "forged")
	leg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "forged", Addr: rn.Address(), Fingerprint: rn.Fingerprint(),
		Kind: "register", APIKey: key, ClaimedID: id, Bound: harness.EventTimeout,
	})
	if leg.Answer.Kind != "refused" || leg.Answer.Reason != relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION.String() {
		t.Fatalf("the forged registration answered %q (%s), want a BAD_REGISTRATION refusal",
			leg.Answer.Kind, leg.Answer.Reason)
	}

	probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: id, Timeout: harness.EventTimeout,
	})
	if probe.Answer != "joined" {
		t.Errorf("a dial naming %s answered %q, want joined", id, probe.Answer)
	}
	waitRelayState(t, hostA, "home", "registered", "")
}

// TestREQRelay025_HandshakeAndIdleTimeouts checks that a silent connection is
// closed after the handshake timeout and that a silent relayed pair is closed
// after the idle timeout.
func TestREQRelay025_HandshakeAndIdleTimeouts(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		RelayConfig: map[string]string{"relay1": `relay:
  handshake_timeout: 2s
  idle_timeout: 3s
`},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")

	rc.c.OpenConn(t, "hostA", rn.Address())
	openedAt := time.Now()
	// The connection is kept for a while first, so a relay that closed it on
	// accept would fail. The deadline for the close counts from the moment the
	// connection was opened and stays well below the handshake timeout's 10s
	// default.
	established := func() int { return len(rc.c.Conns(t, "hostA", rn.Address())) }
	harness.Consistently(t, time.Second, "the silent connection to stay open during the handshake wait", func() (bool, string) {
		n := established()
		return n == 1, fmt.Sprintf("%d established connections", n)
	})
	bound := time.Until(openedAt.Add(5 * time.Second))
	if bound <= 0 {
		t.Fatalf("the silent connection was still open 5s after it was opened")
	}
	harness.Eventually(t, bound, "the silent connection to close", func() (bool, string) {
		n := established()
		return n == 0, fmt.Sprintf("%d established connections", n)
	})

	fpText := rc.c.RelayClientIdentity(t, "hostA", "idle25")
	fpBytes, err := hex.DecodeString(fpText)
	if err != nil || len(fpBytes) != 32 {
		t.Fatalf("the identity fingerprint %q is not 32 hex bytes: %v", fpText, err)
	}
	var fp [32]byte
	copy(fp[:], fpBytes)
	identityID, err := relayaddr.ID(rn.Address(), fp)
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	registered := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "idle25", Addr: rn.Address(), Fingerprint: rn.Fingerprint(),
		Kind: "register", APIKey: key, AutoAccept: true, Bound: harness.EventTimeout,
	})
	if registered.Answer.Kind != "registered" {
		t.Fatalf("the registration answered %q (%s), want registered", registered.Answer.Kind, registered.Answer.Reason)
	}
	joined := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Fingerprint: rn.Fingerprint(), Kind: "dial", APIKey: key,
		DialID: identityID, Bound: harness.EventTimeout,
	})
	if joined.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", joined.Answer.Kind, joined.Answer.Reason)
	}
	waitCloseReason(t, rn, "relayed", "idle_timeout")
	harness.Eventually(t, harness.EventTimeout, "the dial leg to close", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", joined.Leg)
		return events.Closed, "the leg is open"
	})
}
