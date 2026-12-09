//go:build e2e

package relayreg

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/mcpserver"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/test/e2e/harness"
)

// TestREQRelay008_InvalidKeyForwardsNothing checks that a relay joins nothing
// for a client with an invalid relay API key and for a data connection with no
// relay token or one already used, and that it forwards nothing.
//
// The Broker's rendering of the key refusal ("relay rejected the API key", the
// text REQ-relay-016 states) belongs to the Broker's client and is proven by the
// Broker-side scenarios; this relay-side scenario proves the relay refuses and
// forwards nothing.
func TestREQRelay008_InvalidKeyForwardsNothing(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	idTarget := rcRendezvousID(t, rc.c, "hostA", "invalidTarget", rn.Address())
	target := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "invalidTarget", Addr: rn.Address(), Kind: "register", APIKey: key,
		AutoAccept: true, Bound: harness.EventTimeout,
	})
	if target.Answer.Kind != "registered" {
		t.Fatalf("the target's registration answered %q (%s), want registered", target.Answer.Kind, target.Answer.Reason)
	}

	// A dialer with an invalid key is refused and joined to nothing.
	badDial := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: unissuedKey, DialID: idTarget,
		NoData: true, Bound: harness.EventTimeout,
	})
	if badDial.Answer.Kind != "refused" || badDial.Answer.Reason != "key_unknown" {
		t.Errorf("a dial with an invalid key answered %q (%s), want refused key_unknown",
			badDial.Answer.Kind, badDial.Answer.Reason)
	}

	// A registration with an invalid key is refused and gains no registration.
	idBadReg := rcRendezvousID(t, rc.c, "hostA", "invalidReg", rn.Address())
	badReg := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "invalidReg", Addr: rn.Address(), Kind: "register", APIKey: unissuedKey,
		Bound: harness.EventTimeout,
	})
	if badReg.Answer.Kind != "refused" || badReg.Answer.Reason != "key_unknown" {
		t.Errorf("a registration with an invalid key answered %q (%s), want refused key_unknown",
			badReg.Answer.Kind, badReg.Answer.Reason)
	}
	assertNoRegistration(t, rc.c, "hostA", rn, key, idBadReg)

	// The relay forwarded nothing for the refused attempts.
	if status, ok := rn.Status(t); !ok || status.RelayedConnections != 0 {
		t.Errorf("the status record counts %d relayed connections, want 0", status.RelayedConnections)
	}
	records, _ := rn.ConnLog(t)
	for _, record := range records {
		if record.Kind == "relayed" {
			t.Errorf("the relay logged a relayed connection: %v", record.Fields)
		}
	}

	// A data connection that presents no relay token or one already used joins
	// nothing. The expired case needs a token the target has not accepted yet,
	// which the scripted client's synchronous dial does not offer; the data-plane
	// scenario of REQ-relay-074 proves it.
	dial := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key, DialID: idTarget,
		NoData: true, Bound: harness.EventTimeout,
	})
	if dial.Answer.Kind != "dialed" || dial.Answer.Token == "" {
		t.Fatalf("the dial answered %q (%s) with token %q, want dialed with a token",
			dial.Answer.Kind, dial.Answer.Reason, dial.Answer.Token)
	}
	endpoint := relayWebSocketEndpoint(t, dial.Answer.Endpoints)

	none := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "connect", APIKey: key, EndpointURL: endpoint,
		Bound: harness.EventTimeout,
	})
	if none.Answer.Kind != "refused" || none.Answer.Reason != "token_invalid" {
		t.Errorf("a data connection with no token answered %q (%s), want refused token_invalid",
			none.Answer.Kind, none.Answer.Reason)
	}

	first := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "connect", APIKey: key, EndpointURL: endpoint,
		Token: dial.Answer.Token, Bound: harness.EventTimeout,
	})
	if first.Answer.Kind != "joined" {
		t.Fatalf("the first data connection answered %q (%s), want joined", first.Answer.Kind, first.Answer.Reason)
	}
	second := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "connect", APIKey: key, EndpointURL: endpoint,
		Token: dial.Answer.Token, Bound: harness.EventTimeout,
	})
	if second.Answer.Kind != "refused" || second.Answer.Reason != "token_used" {
		t.Errorf("a reused token answered %q (%s), want refused token_used",
			second.Answer.Kind, second.Answer.Reason)
	}

	// A Broker dialing through the relay with an invalid key reports the relay's
	// rejection in the text REQ-relay-008's acceptance quotes.
	setRelayEntry(t, rc.broker(t, "hostA"), rn.Entry("home", key, true))
	waitRelayState(t, rc.broker(t, "hostA"), "home", "registered", "")
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", unissuedKey, false))
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registration off", "dialing through this relay has stopped: relay rejected the API key")
	targetPeer := rc.peer(t, "hostA", "keytext008target")
	dialerPeer := rc.peer(t, "hostB", "keytext008dialer")
	pairing := targetPeer.sess.Call(t, "create_pairing_key", map[string]any{})
	pairing.MustOK(t)
	out, err := harness.Decode[mcpserver.CreatePairingKeyOut](string(pairing.Structured))
	if err != nil {
		t.Fatalf("decoding create_pairing_key: %v", err)
	}
	address := relayAddressIn(t, out.Addresses, rn.Address())
	refused := dialerPeer.sess.Call(t, "connect_broker", map[string]any{"address": address, "key": out.Key})
	if !refused.IsError {
		t.Fatalf("a Broker with an invalid relay key paired through the relay: %s", refused.Text)
	}
	if !strings.Contains(refused.Text, "relay rejected the API key") {
		t.Errorf("the pairing failure %q does not state that the relay rejected the API key", refused.Text)
	}
}

// relayWebSocketEndpoint returns the URL of the WebSocket endpoint a dial answer
// offered.
func relayWebSocketEndpoint(t testing.TB, endpoints []relayproto.Endpoint) string {
	t.Helper()
	for _, endpoint := range endpoints {
		if endpoint.Protocol == "websocket" {
			return endpoint.URL
		}
	}
	t.Fatalf("the dial answer offered no WebSocket endpoint: %+v", endpoints)
	return ""
}

// TestREQRelay009_RegistrationUnderAnotherIdentity checks that a registration
// under a rendezvous id that belongs to another identity is refused, and that a
// dial naming that id reaches the identity it belongs to.
func TestREQRelay009_RegistrationUnderAnotherIdentity(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")

	idA := rcRendezvousID(t, rc.c, "hostA", "idA", rn.Address())
	a := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "idA", Addr: rn.Address(), Kind: "register", APIKey: key,
		AutoAccept: true, Bound: harness.EventTimeout,
	})
	if a.Answer.Kind != "registered" {
		t.Fatalf("identity A's registration answered %q (%s), want registered", a.Answer.Kind, a.Answer.Reason)
	}

	// Identity B tries to register under A's rendezvous id.
	rc.c.RelayClientIdentity(t, "hostA", "idB")
	forged := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "idB", Addr: rn.Address(), Kind: "register", APIKey: key,
		ClaimedID: idA, Bound: harness.EventTimeout,
	})
	if forged.Answer.Kind != "refused" || forged.Answer.Reason != "bad_registration" {
		t.Fatalf("the forged registration answered %q (%s), want a bad_registration refusal",
			forged.Answer.Kind, forged.Answer.Reason)
	}

	// A dial naming A's id reaches A, which received the dial notification.
	probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: idA, Timeout: harness.EventTimeout,
	})
	if probe.Answer != "ok" {
		t.Errorf("a dial naming %s answered %q, want ok", idA, probe.Answer)
	}
	waitDialTag(t, rc.c, "hostA", a.Leg, 1)
}

// TestREQRelay025_HandshakeAndIdleTimeouts checks that a silent connection is
// closed after the handshake timeout and that a silent relayed pair is closed
// after the idle timeout, also while WebSocket pings flow on it.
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

	// The silent connection is opened against the relay's own loopback listen
	// address: the test gateway in front of the relay does not pass a close on
	// to its downstream connection, so the close is observed where the relay
	// itself accepts the connection.
	status, ok := rn.Status(t)
	if !ok {
		t.Fatalf("the relay has no status record")
	}
	rc.c.OpenConn(t, rn.Node(), status.Listen)
	openedAt := time.Now()
	// The connection is kept for a while first, so a relay that closed it on
	// accept would fail. The deadline for the close counts from the moment the
	// connection was opened and stays well below the handshake timeout's 10s
	// default.
	established := func() int { return len(rc.c.Conns(t, rn.Node(), status.Listen)) }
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

	identityID := rcRendezvousID(t, rc.c, "hostA", "idle25", rn.Address())
	registered := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "idle25", Addr: rn.Address(),
		Kind: "register", APIKey: key, AutoAccept: true, Bound: harness.EventTimeout,
	})
	if registered.Answer.Kind != "registered" {
		t.Fatalf("the registration answered %q (%s), want registered", registered.Answer.Kind, registered.Answer.Reason)
	}
	joined := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Addr: rn.Address(), Kind: "dial", APIKey: key,
		DialID: identityID, Bound: harness.EventTimeout,
	})
	if joined.Answer.Kind != "joined" {
		t.Fatalf("the dial answered %q (%s), want joined", joined.Answer.Kind, joined.Answer.Reason)
	}
	// The idle window is counted from the moment the dial joined; the wait for
	// the accept leg below must not move that anchor.
	joinedAt := time.Now()
	// The node holds a pending dial event out of the registration's events until
	// autoAccept records its outcome, so a read right after the dial joins can
	// see no dial event at all. Wait for the dial event to carry either an
	// accept leg or an accept error.
	var acceptLeg, acceptErr string
	harness.Eventually(t, harness.EventTimeout, "the AutoAccept registration to answer the dial", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", registered.Leg)
		var dials int
		for _, event := range events.Events {
			if event.Kind != "dial" {
				continue
			}
			dials++
			if event.AcceptLeg != "" {
				acceptLeg = event.AcceptLeg
				return true, ""
			}
			if event.AcceptErr != "" {
				acceptErr = event.AcceptErr
				return true, ""
			}
		}
		return false, fmt.Sprintf("%d events, %d dial events", len(events.Events), dials)
	})
	if acceptLeg == "" {
		t.Fatalf("the AutoAccept registration opened no accept leg: %q", acceptErr)
	}
	// Client pings flow on the relayed connection while it carries no payload
	// byte and the relay answers them. They arrive late in the idle window, so a
	// relay that let a ping reset the idle timer would keep the connection open
	// past the bound below. The wait is against the dial's join, so the accept
	// leg's own open time does not push the ping past the close.
	if wait := time.Until(joinedAt.Add(2500 * time.Millisecond)); wait > 0 {
		time.Sleep(wait)
	}
	rc.c.RelayClientPing(t, "hostA", joined.Leg, 300*time.Millisecond, 2)
	// A pong recorded just after the ping call returns is still valid. The idle
	// window bounds the wait, because the relay closes the connection when it
	// ends.
	harness.Eventually(t, time.Until(joinedAt.Add(3*time.Second)), "the relay to answer a ping while the connection carried no payload byte", func() (bool, string) {
		pongs := rc.c.RelayClientPongs(t, "hostA", joined.Leg)
		return pongs >= 1, fmt.Sprintf("%d pongs", pongs)
	})
	idleBound := time.Until(joinedAt.Add(4 * time.Second))
	if idleBound <= 0 {
		t.Fatalf("the pings used the whole idle window")
	}
	harness.Eventually(t, idleBound, "the relayed connection to close with idle_timeout", func() (bool, string) {
		records, _ := rn.ConnLog(t)
		for _, record := range records {
			if record.Kind == "relayed" && record.CloseReason == "idle_timeout" {
				return true, ""
			}
		}
		return false, "no idle_timeout close yet"
	})
	harness.Eventually(t, harness.EventTimeout, "the dial leg to close", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", joined.Leg)
		return events.Closed, "the leg is open"
	})
	harness.Eventually(t, harness.EventTimeout, "the accept leg to close", func() (bool, string) {
		events := rc.c.RelayClientEvents(t, "hostA", acceptLeg)
		return events.Closed, "the leg is open"
	})
}

// TestREQRelay025_RegistrationTimeout checks that a registration that sends no
// keepalive ends after the registration timeout, and that a dial to its
// rendezvous id is refused as not registered.
func TestREQRelay025_RegistrationTimeout(t *testing.T) {
	rc := startRelayCluster(t, relayClusterSpec{
		Brokers: 2,
		Relays:  1,
		Users:   map[string][]string{"relay1": {"alice"}},
		RelayConfig: map[string]string{"relay1": `relay:
  heartbeat_interval: 5s
  registration_timeout: 10s
`},
	})
	rn := rc.relay(t, "relay1")
	key := rc.key(t, "relay1", "alice")
	id := rcRendezvousID(t, rc.c, "hostA", "regtimeout", rn.Address())

	quiet := rc.c.RelayClientOpen(t, "hostA", harness.RelayClientLegSpec{
		Identity: "regtimeout", Addr: rn.Address(),
		Kind: "register", APIKey: key, Bound: harness.EventTimeout,
	})
	if quiet.Answer.Kind != "registered" {
		t.Fatalf("the quiet registration answered %q (%s), want registered", quiet.Answer.Kind, quiet.Answer.Reason)
	}
	harness.Eventually(t, harness.EventTimeout, "the quiet registration to end", func() (bool, string) {
		return rc.c.RelayClientEvents(t, "hostA", quiet.Leg).Closed, "the registration is open"
	})
	probe := rc.c.ProbeRelay(t, "hostA", harness.RelayProbe{
		Addr: rn.Address(), APIKey: key, DialID: id, Timeout: harness.EventTimeout,
	})
	if probe.Answer != "target_not_registered" {
		t.Errorf("a dial naming the timed-out registration answered %q, want target_not_registered", probe.Answer)
	}

	// A Broker dialing the rendezvous id reports the text REQ-relay-025's
	// acceptance quotes.
	setRelayEntry(t, rc.broker(t, "hostB"), rn.Entry("home", key, false))
	waitRelayState(t, rc.broker(t, "hostB"), "home", "registration off", "")
	dialer := rc.peer(t, "hostB", "regtimeouttext")
	address := relayaddr.Format(rn.Address(), id)
	res := dialer.sess.Call(t, "connect_broker", map[string]any{"address": address, "key": "definitely-not-the-key"})
	if !res.IsError {
		t.Fatalf("a pairing with a timed-out target succeeded: %s", res.Text)
	}
	if !strings.Contains(res.Text, "target not registered at the relay") {
		t.Errorf("the pairing failure %q does not state that the target is not registered at the relay", res.Text)
	}
}
