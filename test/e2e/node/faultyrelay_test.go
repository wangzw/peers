package node

import (
	"crypto/tls"
	"io"
	"net"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
)

func startTestFaultyRelay(t *testing.T) *FaultyRelay {
	t.Helper()
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node: NewSelfSignedCert: %v", err)
	}
	relay, err := StartFaultyRelay(FaultyRelaySpec{
		Listen:  "127.0.0.1:0",
		Cert:    cert,
		LogPath: filepath.Join(t.TempDir(), "faultyrelay.log"),
	})
	if err != nil {
		t.Fatalf("node: StartFaultyRelay: %v", err)
	}
	t.Cleanup(func() { _ = relay.Close() })
	return relay
}

func faultyDialTLS(t *testing.T, addr string) *tls.Conn {
	t.Helper()
	conn, err := faultyDialTLSErr(addr)
	if err != nil {
		t.Fatalf("node: dialing the faulty relay: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func faultyDialTLSErr(addr string) (*tls.Conn, error) {
	return tls.Dial("tcp", addr, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		InsecureSkipVerify: true, // The faulty relay presents an untrusted certificate.
		NextProtos:         []string{relaypb.ALPN},
	})
}

func registerHello(key, id string) *relaypb.ClientHello {
	return &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          key,
		Request:         &relaypb.ClientHello_Register{Register: &relaypb.Register{RendezvousId: id}},
	}
}

func dialHello(key, id string) *relaypb.ClientHello {
	return &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          key,
		Request:         &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: id}},
	}
}

func acceptHello(key string, joinID []byte) *relaypb.ClientHello {
	return &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          key,
		Request:         &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: joinID}},
	}
}

func sendClientHello(t *testing.T, conn *tls.Conn, hello *relaypb.ClientHello) {
	t.Helper()
	if err := relaypb.WriteFrame(conn, hello); err != nil {
		t.Fatalf("node: writing a ClientHello: %v", err)
	}
}

func readServerMessage(t *testing.T, conn *tls.Conn) *relaypb.ServerMessage {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	var message relaypb.ServerMessage
	if err := relaypb.ReadFrame(conn, &message); err != nil {
		t.Fatalf("node: reading a ServerMessage: %v", err)
	}
	return &message
}

func expectServerClosed(t *testing.T, conn *tls.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	var message relaypb.ServerMessage
	if err := relaypb.ReadFrame(conn, &message); err == nil {
		t.Fatalf("node: read %v, want the leg closed", &message)
	}
}

func expectConnClosed(t *testing.T, conn *tls.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	var buffer [1]byte
	if _, err := conn.Read(buffer[:]); err == nil {
		t.Fatal("node: read succeeded, want the connection closed")
	}
}

func readBytes(t *testing.T, conn *tls.Conn, n int) []byte {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	buffer := make([]byte, n)
	if _, err := io.ReadFull(conn, buffer); err != nil {
		t.Fatalf("node: reading %d bytes: %v", n, err)
	}
	return buffer
}

func startRegistration(t *testing.T, relay *FaultyRelay, key, id string) *tls.Conn {
	t.Helper()
	conn := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, conn, registerHello(key, id))
	if message := readServerMessage(t, conn); message.GetRegistered() == nil {
		t.Fatalf("node: registration answered %v, want Registered", message)
	}
	return conn
}

// startJoin opens a dial leg and completes the join through reg. It returns the
// dial and accept legs once both received Joined.
func startJoin(t *testing.T, relay *FaultyRelay, reg *tls.Conn, key, dialID string) (*tls.Conn, *tls.Conn) {
	t.Helper()
	dial := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, dial, dialHello(key, dialID))

	offer := readServerMessage(t, reg)
	joinID := offer.GetJoinOffer().GetJoinId()
	if len(joinID) != 16 {
		t.Fatalf("node: JoinOffer carries %d bytes, want 16", len(joinID))
	}

	accept := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, accept, acceptHello(key, joinID))
	if message := readServerMessage(t, accept); message.GetJoined() == nil {
		t.Fatalf("node: accept leg answered %v, want Joined", message)
	}
	if message := readServerMessage(t, dial); message.GetJoined() == nil {
		t.Fatalf("node: dial leg answered %v, want Joined", message)
	}
	return dial, accept
}

func waitForLegs(t *testing.T, relay *FaultyRelay, ok func([]FaultyRelayLeg) bool) []FaultyRelayLeg {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		legs := relay.Legs()
		if ok(legs) {
			return legs
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: faulty relay legs = %+v, want a matching set", legs)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestFaultyRelayRegistrationAndKeepalive checks that a Register is answered
// Registered, a Ping Pong, and the leg reported as registered.
func TestFaultyRelayRegistrationAndKeepalive(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key-register", "self")

	if !relay.Registered("self") {
		t.Fatal("node: Registered(self) = false after a registration")
	}
	if err := relaypb.WriteFrame(reg, &relaypb.ClientMessage{
		Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}},
	}); err != nil {
		t.Fatalf("node: writing a Ping: %v", err)
	}
	if message := readServerMessage(t, reg); message.GetPong() == nil {
		t.Fatalf("node: keepalive answered %v, want Pong", message)
	}

	legs := waitForLegs(t, relay, func(legs []FaultyRelayLeg) bool {
		return len(legs) == 1 && legs[0].Answer != ""
	})
	if legs[0].Kind != "register" || legs[0].APIKey != "key-register" || legs[0].RendezvousID != "self" {
		t.Fatalf("node: leg = %+v, want the register leg", legs[0])
	}
	if legs[0].Answer != "registered" {
		t.Fatalf("node: answer = %q, want registered", legs[0].Answer)
	}
}

// TestFaultyRelayRefuseRejectsUnknownKind checks that a refusal rule for a leg
// kind the relay does not have is an error rather than a rule nothing matches.
func TestFaultyRelayRefuseRejectsUnknownKind(t *testing.T) {
	relay := startTestFaultyRelay(t)
	if err := relay.Refuse("respond", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 0); err == nil {
		t.Fatal("node: Refuse accepted an unknown leg kind")
	}
	if _, err := relay.Control(FaultyRelayControl{Op: "refuse", Kind: "respond", Reason: int32(relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT)}); err == nil {
		t.Fatal("node: the refuse control accepted an unknown leg kind")
	}
}

// TestFaultyRelayRefusesDialButNotRegister checks that a refusal rule for dial
// legs leaves registration working and refuses two consecutive dials.
func TestFaultyRelayRefusesDialButNotRegister(t *testing.T) {
	relay := startTestFaultyRelay(t)
	if err := relay.Refuse("dial", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 5*time.Second); err != nil {
		t.Fatalf("node: Refuse(dial): %v", err)
	}

	startRegistration(t, relay, "key-target", "target")

	for i := 0; i < 2; i++ {
		dial := faultyDialTLS(t, relay.Addr())
		sendClientHello(t, dial, dialHello("key-dial", "target"))
		refused := readServerMessage(t, dial).GetRefused()
		if refused == nil || refused.GetReason() != relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT {
			t.Fatalf("node: dial %d answered %v, want USER_LIMIT", i, refused)
		}
		expectServerClosed(t, dial)
	}
}

// TestFaultyRelayTamperAcrossWrites checks that the tamper offset counts from
// the first byte of a joined stream even when the chosen byte arrives in a
// later read.
func TestFaultyRelayTamperAcrossWrites(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key-target", "target")
	relay.Tamper(4)

	dial, accept := startJoin(t, relay, reg, "key-dial", "target")
	if _, err := dial.Write([]byte{0, 1, 2}); err != nil {
		t.Fatalf("node: writing the first block: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if _, err := dial.Write([]byte{3, 4, 5, 6}); err != nil {
		t.Fatalf("node: writing the second block: %v", err)
	}
	want := []byte{0, 1, 2, 3, 4 ^ 0xff, 5, 6}
	if got := readBytes(t, accept, len(want)); !slices.Equal(got, want) {
		t.Fatalf("node: tampered payload = %v, want %v", got, want)
	}
}

// TestFaultyRelayWaitingDialSeesDialerClose checks that a dial leg waiting for
// its join notices the dialer closing, records the leg closed, removes the
// join, and answers a later Accept of that join with JOIN_EXPIRED.
func TestFaultyRelayWaitingDialSeesDialerClose(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key-target", "target")

	dial := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, dial, dialHello("key-dial", "target"))
	offer := readServerMessage(t, reg)
	joinID := offer.GetJoinOffer().GetJoinId()
	if len(joinID) != 16 {
		t.Fatalf("node: JoinOffer carries %d bytes, want 16", len(joinID))
	}
	_ = dial.Close()

	waitForLegs(t, relay, func(legs []FaultyRelayLeg) bool {
		for _, leg := range legs {
			if leg.Kind == "dial" && leg.Answer == "closed" {
				return true
			}
		}
		return false
	})

	accept := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, accept, acceptHello("key-target", joinID))
	refused := readServerMessage(t, accept).GetRefused()
	if refused == nil || refused.GetReason() != relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED {
		t.Fatalf("node: accept of the abandoned join answered %v, want JOIN_EXPIRED", refused)
	}
	expectServerClosed(t, accept)
}

// TestFaultyRelayALPNAndTLSVersion checks that the faulty relay negotiates the
// relay ALPN protocol and rejects a TLS 1.2 handshake.
func TestFaultyRelayALPNAndTLSVersion(t *testing.T) {
	relay := startTestFaultyRelay(t)

	conn := faultyDialTLS(t, relay.Addr())
	if got := conn.ConnectionState().NegotiatedProtocol; got != relaypb.ALPN {
		t.Fatalf("node: negotiated ALPN %q, want %q", got, relaypb.ALPN)
	}

	low, err := tls.Dial("tcp", relay.Addr(), &tls.Config{
		MinVersion:         tls.VersionTLS12,
		MaxVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // The faulty relay presents an untrusted certificate.
	})
	if err == nil {
		_ = low.Close()
		t.Fatal("node: a TLS 1.2 handshake succeeded, want it refused")
	}
}

// TestFaultyRelayJoinCopiesBytes checks that a dial joined to its own id's
// registration receives Joined on both legs and copies bytes both ways.
func TestFaultyRelayJoinCopiesBytes(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key-target", "target")
	dial, accept := startJoin(t, relay, reg, "key-dial", "target")

	toTarget := []byte("from-dialer")
	if _, err := dial.Write(toTarget); err != nil {
		t.Fatalf("node: writing from the dial leg: %v", err)
	}
	if got := readBytes(t, accept, len(toTarget)); !slices.Equal(got, toTarget) {
		t.Fatalf("node: accept leg read %q, want %q", got, toTarget)
	}

	toDialer := []byte("from-target")
	if _, err := accept.Write(toDialer); err != nil {
		t.Fatalf("node: writing from the accept leg: %v", err)
	}
	if got := readBytes(t, dial, len(toDialer)); !slices.Equal(got, toDialer) {
		t.Fatalf("node: dial leg read %q, want %q", got, toDialer)
	}
}

// TestFaultyRelayJoinDeliversBytesAfterDialerClose checks that a dialer that
// writes a block right after Joined and then closes still has that block
// copied to the accept leg, even when the accept side records the leg only
// after the dialer is gone.
func TestFaultyRelayJoinDeliversBytesAfterDialerClose(t *testing.T) {
	reached := make(chan struct{})
	release := make(chan struct{})
	var reachedOnce, releaseOnce sync.Once
	setAcceptJoinedHook(func() {
		reachedOnce.Do(func() { close(reached) })
		<-release
	})

	relay := startTestFaultyRelay(t)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		setAcceptJoinedHook(nil)
	})
	reg := startRegistration(t, relay, "key-target", "target")

	dial := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, dial, dialHello("key-dial", "target"))
	offer := readServerMessage(t, reg)
	joinID := offer.GetJoinOffer().GetJoinId()
	if len(joinID) != 16 {
		t.Fatalf("node: JoinOffer carries %d bytes, want 16", len(joinID))
	}

	accept := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, accept, acceptHello("key-target", joinID))
	if message := readServerMessage(t, accept); message.GetJoined() == nil {
		t.Fatalf("node: accept leg answered %v, want Joined", message)
	}
	if message := readServerMessage(t, dial); message.GetJoined() == nil {
		t.Fatalf("node: dial leg answered %v, want Joined", message)
	}

	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("node: serveAccept did not reach the hook after Joined")
	}

	payload := []byte("a block the dialer sends while the accept side is stopped")
	if _, err := dial.Write(payload); err != nil {
		t.Fatalf("node: writing from the dial leg: %v", err)
	}
	_ = dial.Close()

	// A dial leg recorded closed while the accept side is still held is the
	// dial side reading join.accept before serveAccept records it, which drops
	// the join and the buffered bytes. The fixed dial side waits for join.done
	// instead and records nothing until the accept side is released.
	deadline := time.Now().Add(time.Second)
	for !dialLegClosed(relay) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	releaseOnce.Do(func() { close(release) })

	if got := readBytes(t, accept, len(payload)); !slices.Equal(got, payload) {
		t.Fatalf("node: accept leg read %q, want %q", got, payload)
	}
}

func dialLegClosed(relay *FaultyRelay) bool {
	for _, leg := range relay.Legs() {
		if leg.Kind == "dial" && leg.Answer == "closed" {
			return true
		}
	}
	return false
}

// TestFaultyRelayJoinToMapsTheDialedID checks that JoinTo offers a dial of one
// id to another id's registration, that removing the rule restores the
// unregistered answer, and that bytes copy both ways.
func TestFaultyRelayJoinToMapsTheDialedID(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key-target", "target")
	relay.JoinTo("alias", "target")

	dial, accept := startJoin(t, relay, reg, "key-dial", "alias")
	if _, err := dial.Write([]byte("hi")); err != nil {
		t.Fatalf("node: writing from the dial leg: %v", err)
	}
	if got := readBytes(t, accept, 2); string(got) != "hi" {
		t.Fatalf("node: accept leg read %q, want hi", got)
	}
	if _, err := accept.Write([]byte("yo")); err != nil {
		t.Fatalf("node: writing from the accept leg: %v", err)
	}
	if got := readBytes(t, dial, 2); string(got) != "yo" {
		t.Fatalf("node: dial leg read %q, want yo", got)
	}

	relay.JoinTo("alias", "")
	unmapped := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, unmapped, dialHello("key-dial", "alias"))
	refused := readServerMessage(t, unmapped).GetRefused()
	if refused == nil || refused.GetReason() != relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED {
		t.Fatalf("node: dial after removing the rule answered %v, want TARGET_NOT_REGISTERED", refused)
	}
	expectServerClosed(t, unmapped)
}

// TestFaultyRelayTamperFlipsOneByte checks that Tamper flips exactly the
// chosen byte of the dialer-to-target direction, leaves the other direction
// untouched, and that a negative offset restores copying.
func TestFaultyRelayTamperFlipsOneByte(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key-target", "target")
	relay.Tamper(2)

	dial, accept := startJoin(t, relay, reg, "key-dial", "target")
	payload := []byte{0, 1, 2, 3, 4}
	if _, err := dial.Write(payload); err != nil {
		t.Fatalf("node: writing from the dial leg: %v", err)
	}
	want := []byte{0, 1, 2 ^ 0xff, 3, 4}
	if got := readBytes(t, accept, len(payload)); !slices.Equal(got, want) {
		t.Fatalf("node: tampered payload = %v, want %v", got, want)
	}

	back := []byte{10, 11, 12, 13}
	if _, err := accept.Write(back); err != nil {
		t.Fatalf("node: writing from the accept leg: %v", err)
	}
	if got := readBytes(t, dial, len(back)); !slices.Equal(got, back) {
		t.Fatalf("node: target-to-dialer payload = %v, want it unaltered %v", got, back)
	}

	relay.Tamper(-1)
	dial, accept = startJoin(t, relay, reg, "key-dial", "target")
	plain := []byte{20, 21, 22}
	if _, err := dial.Write(plain); err != nil {
		t.Fatalf("node: writing from the second dial leg: %v", err)
	}
	if got := readBytes(t, accept, len(plain)); !slices.Equal(got, plain) {
		t.Fatalf("node: payload after turning tampering off = %v, want %v", got, plain)
	}
}

// TestFaultyRelayRefusesEachKind checks that a refusal rule answers a register,
// dial and accept leg with its reason and retry wait, and that removing the
// rule restores the ordinary answers.
func TestFaultyRelayRefusesEachKind(t *testing.T) {
	relay := startTestFaultyRelay(t)

	tests := []struct {
		kind   string
		reason relaypb.RefuseReason
		retry  time.Duration
		hello  *relaypb.ClientHello
	}{
		{"register", relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED, 0, registerHello("key", "id")},
		{"dial", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 30 * time.Second, dialHello("key", "id")},
		{"accept", relaypb.RefuseReason_REFUSE_REASON_BAD_REQUEST, 0, acceptHello("key", make([]byte, 16))},
	}
	for _, tc := range tests {
		t.Run(tc.kind, func(t *testing.T) {
			if err := relay.Refuse(tc.kind, tc.reason, tc.retry); err != nil {
				t.Fatalf("node: Refuse(%s): %v", tc.kind, err)
			}

			conn := faultyDialTLS(t, relay.Addr())
			sendClientHello(t, conn, tc.hello)
			refused := readServerMessage(t, conn).GetRefused()
			if refused == nil {
				t.Fatalf("node: %s leg was not refused", tc.kind)
			}
			if refused.GetReason() != tc.reason {
				t.Fatalf("node: reason = %v, want %v", refused.GetReason(), tc.reason)
			}
			if got := time.Duration(refused.GetRetryAfterMs()) * time.Millisecond; got != tc.retry {
				t.Fatalf("node: retry after = %s, want %s", got, tc.retry)
			}
			expectServerClosed(t, conn)

			if err := relay.Refuse(tc.kind, relaypb.RefuseReason_REFUSE_REASON_UNSPECIFIED, 0); err != nil {
				t.Fatalf("node: removing the refusal rule for %s: %v", tc.kind, err)
			}
		})
	}

	// Removing the rule restores the ordinary answer.
	reg := startRegistration(t, relay, "key", "registered")
	if reg == nil {
		t.Fatal("node: registration after removing the refusal rule failed")
	}
}

// TestFaultyRelaySupersede checks that Supersede sends Superseded on the
// current registration leg, closes it, and reports false with no registration.
func TestFaultyRelaySupersede(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key", "id")

	if !relay.Supersede("id") {
		t.Fatal("node: Supersede(id) = false, want true")
	}
	if message := readServerMessage(t, reg); message.GetSuperseded() == nil {
		t.Fatalf("node: superseded leg answered %v, want Superseded", message)
	}
	expectServerClosed(t, reg)

	if relay.Registered("id") {
		t.Fatal("node: Registered(id) = true after Supersede")
	}
	if relay.Supersede("id") {
		t.Fatal("node: Supersede(id) = true for an id with no registration")
	}
}

// TestFaultyRelaySecondRegisterReplacesFirst checks that a second Register for
// one id becomes the current leg, closes the first without a message, and keeps
// serving the new leg.
func TestFaultyRelaySecondRegisterReplacesFirst(t *testing.T) {
	relay := startTestFaultyRelay(t)
	first := startRegistration(t, relay, "key", "id")
	second := startRegistration(t, relay, "key", "id")

	// A second registration closes the first leg without a message.
	expectServerClosed(t, first)

	if !relay.Registered("id") {
		t.Fatal("node: Registered(id) = false after the second registration")
	}
	if err := relaypb.WriteFrame(second, &relaypb.ClientMessage{
		Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}},
	}); err != nil {
		t.Fatalf("node: writing a Ping on the second registration: %v", err)
	}
	if message := readServerMessage(t, second); message.GetPong() == nil {
		t.Fatalf("node: the second registration answered %v, want Pong", message)
	}
}

// TestFaultyRelayCloseAtAccept checks that CloseAtAccept fails a client's TLS
// handshake and records the leg as closed at accept, and that turning it off
// restores normal answers.
func TestFaultyRelayCloseAtAccept(t *testing.T) {
	relay := startTestFaultyRelay(t)
	relay.CloseAtAccept(true)

	conn, err := faultyDialTLSErr(relay.Addr())
	if err == nil {
		_ = conn.Close()
		t.Fatal("node: the TLS handshake succeeded, want the connection closed at accept")
	}

	legs := waitForLegs(t, relay, func(legs []FaultyRelayLeg) bool {
		return len(legs) == 1 && legs[0].Answer != ""
	})
	if legs[0].Kind != "none" || legs[0].Answer != "closed at accept" {
		t.Fatalf("node: leg = %+v, want kind none and answer closed at accept", legs[0])
	}

	relay.CloseAtAccept(false)
	startRegistration(t, relay, "key", "id")
}

// TestFaultyRelayTargetNotRegisteredAndJoinExpired checks the two default
// refusals: a dial of an unregistered id and an accept with no pending join.
func TestFaultyRelayTargetNotRegisteredAndJoinExpired(t *testing.T) {
	relay := startTestFaultyRelay(t)

	dial := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, dial, dialHello("key", "missing"))
	refused := readServerMessage(t, dial).GetRefused()
	if refused == nil || refused.GetReason() != relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED {
		t.Fatalf("node: dial of a missing id answered %v, want TARGET_NOT_REGISTERED", refused)
	}
	expectServerClosed(t, dial)

	accept := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, accept, acceptHello("key", make([]byte, 16)))
	refused = readServerMessage(t, accept).GetRefused()
	if refused == nil || refused.GetReason() != relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED {
		t.Fatalf("node: accept of an unknown join answered %v, want JOIN_EXPIRED", refused)
	}
	expectServerClosed(t, accept)
}

// TestFaultyRelayLegs checks that Legs lists the accepted connections in
// arrival order with nondecreasing times, their kind, key, id and answer, and a
// handshake-only connection as kind none.
func TestFaultyRelayLegs(t *testing.T) {
	relay := startTestFaultyRelay(t)

	raw, err := net.Dial("tcp", relay.Addr())
	if err != nil {
		t.Fatalf("node: opening a handshake-only connection: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	waitForLegs(t, relay, func(legs []FaultyRelayLeg) bool { return len(legs) == 1 })

	startRegistration(t, relay, "key-one", "id-one")
	dial := faultyDialTLS(t, relay.Addr())
	sendClientHello(t, dial, dialHello("key-two", "missing"))
	if refused := readServerMessage(t, dial).GetRefused(); refused == nil || refused.GetReason() != relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED {
		t.Fatalf("node: dial of a missing id answered %v, want TARGET_NOT_REGISTERED", refused)
	}
	expectServerClosed(t, dial)

	legs := waitForLegs(t, relay, func(legs []FaultyRelayLeg) bool {
		return len(legs) == 3 && legs[2].Answer != ""
	})
	if legs[0].Kind != "none" {
		t.Fatalf("node: the handshake-only leg is %+v, want kind none", legs[0])
	}
	if legs[1].Kind != "register" || legs[1].APIKey != "key-one" || legs[1].RendezvousID != "id-one" {
		t.Fatalf("node: register leg = %+v", legs[1])
	}
	if legs[2].Kind != "dial" || legs[2].APIKey != "key-two" || legs[2].RendezvousID != "missing" {
		t.Fatalf("node: dial leg = %+v", legs[2])
	}
	if want := relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED.String(); legs[2].Answer != want {
		t.Fatalf("node: dial answer = %q, want %q", legs[2].Answer, want)
	}
	for i := 1; i < len(legs); i++ {
		if legs[i].At.Before(legs[i-1].At) {
			t.Fatalf("node: leg %d accepted at %s, before leg %d at %s", i, legs[i].At, i-1, legs[i-1].At)
		}
	}
}

// TestFaultyRelayStopEndsConnections checks that Close closes the registration
// leg and both legs of a relayed connection, and is idempotent.
func TestFaultyRelayStopEndsConnections(t *testing.T) {
	relay := startTestFaultyRelay(t)
	reg := startRegistration(t, relay, "key", "id")
	dial, accept := startJoin(t, relay, reg, "key", "id")

	if err := relay.Close(); err != nil {
		t.Fatalf("node: Close: %v", err)
	}
	expectConnClosed(t, reg)
	expectConnClosed(t, dial)
	expectConnClosed(t, accept)

	if err := relay.Close(); err != nil {
		t.Fatalf("node: the second Close: %v", err)
	}
}
