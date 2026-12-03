package node

import (
	"crypto/ed25519"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/internal/relayaddr"
)

// relayClientStandIn is a relay that answers one registration and keeps the
// leg open, or reads the registration and never answers.
type relayClientStandIn struct {
	addr        string
	fingerprint string
	verified    chan error

	mu    sync.Mutex
	conns []net.Conn
}

func startRelayClientStandIn(t *testing.T, silent bool) *relayClientStandIn {
	t.Helper()
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node: NewSelfSignedCert: %v", err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{relaypb.ALPN},
	})
	if err != nil {
		t.Fatalf("node: listening for the relay client stand-in: %v", err)
	}
	standIn := &relayClientStandIn{
		addr:        listener.Addr().String(),
		fingerprint: SPKIFingerprint(cert.Leaf),
		verified:    make(chan error, 4),
	}
	t.Cleanup(func() {
		_ = listener.Close()
		standIn.mu.Lock()
		for _, conn := range standIn.conns {
			_ = conn.Close()
		}
		standIn.mu.Unlock()
	})
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			standIn.mu.Lock()
			standIn.conns = append(standIn.conns, conn)
			standIn.mu.Unlock()
			go standIn.serve(conn, silent)
		}
	}()
	return standIn
}

func (s *relayClientStandIn) serve(raw net.Conn, silent bool) {
	conn, ok := raw.(*tls.Conn)
	if !ok {
		_ = raw.Close()
		return
	}
	defer func() { _ = conn.Close() }()
	if err := conn.Handshake(); err != nil {
		return
	}
	hello := &relaypb.ClientHello{}
	if err := relaypb.ReadFrame(conn, hello); err != nil {
		return
	}
	if silent {
		_, _ = io.Copy(io.Discard, conn)
		return
	}
	if register := hello.GetRegister(); register != nil {
		select {
		case s.verified <- relayClientVerifyRegistration(conn, register):
		default:
		}
	}
	registered := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Registered{Registered: &relaypb.Registered{}}}
	if err := relaypb.WriteFrame(conn, registered); err != nil {
		return
	}
	for {
		message := &relaypb.ClientMessage{}
		if err := relaypb.ReadFrame(conn, message); err != nil {
			return
		}
		if message.GetPing() != nil {
			pong := &relaypb.ServerMessage{Message: &relaypb.ServerMessage_Pong{Pong: &relaypb.Pong{}}}
			if err := relaypb.WriteFrame(conn, pong); err != nil {
				return
			}
		}
	}
}

func relayClientVerifyRegistration(conn *tls.Conn, register *relaypb.Register) error {
	pub := ed25519.PublicKey(register.GetPublicKey())
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("public key is %d bytes, want %d", len(pub), ed25519.PublicKeySize)
	}
	state := conn.ConnectionState()
	exported, err := state.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
	if err != nil {
		return fmt.Errorf("exporting the keying material: %w", err)
	}
	statement := relaypb.RegistrationStatement(exported, register.GetRelayAddress(), register.GetRendezvousId())
	if !ed25519.Verify(pub, statement, register.GetSignature()) {
		return errors.New("the registration statement does not verify")
	}
	fp, _, err := relayClientFingerprint(pub)
	if err != nil {
		return err
	}
	derived, err := relayaddr.ID(register.GetRelayAddress(), fp)
	if err != nil {
		return err
	}
	if derived != register.GetRendezvousId() {
		return fmt.Errorf("rendezvous id %q does not match the derived id %q", register.GetRendezvousId(), derived)
	}
	return nil
}

func relayClientRendezvousID(t *testing.T, fingerprint, relayAddr string) string {
	t.Helper()
	raw, err := hex.DecodeString(fingerprint)
	if err != nil {
		t.Fatalf("node: decoding the identity fingerprint: %v", err)
	}
	var fp [32]byte
	copy(fp[:], raw)
	canonical, err := relayaddr.Canonical(relayAddr)
	if err != nil {
		t.Fatalf("node: canonicalizing the relay address: %v", err)
	}
	id, err := relayaddr.ID(canonical, fp)
	if err != nil {
		t.Fatalf("node: deriving the rendezvous id: %v", err)
	}
	return id
}

func waitRelayClientAcceptLeg(t *testing.T, agent *Agent, leg string) RelayClientEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err := agent.RelayClientEvents(leg)
		if err != nil {
			t.Fatalf("node: reading the registration leg's events: %v", err)
		}
		for _, event := range events.Events {
			if event.Kind != "join_offer" {
				continue
			}
			if event.AcceptErr != "" {
				t.Fatalf("node: auto-accept failed: %s", event.AcceptErr)
			}
			if event.AcceptLeg != "" {
				return event
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: no join offer was accepted: %+v", events)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitRelayClientCounts(t *testing.T, agent *Agent, first, second string) (RelayClientStats, RelayClientStats) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		firstStats, err := agent.RelayClientStats(first)
		if err != nil {
			t.Fatalf("node: reading the first leg's stats: %v", err)
		}
		secondStats, err := agent.RelayClientStats(second)
		if err != nil {
			t.Fatalf("node: reading the second leg's stats: %v", err)
		}
		if firstStats.BytesWritten == secondStats.BytesRead && secondStats.BytesWritten == firstStats.BytesRead {
			return firstStats, secondStats
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: pump counts did not match: %s wrote %d read %d, %s wrote %d read %d",
				first, firstStats.BytesWritten, firstStats.BytesRead,
				second, secondStats.BytesWritten, secondStats.BytesRead)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayClientRegistrationVerifiesTheStatement checks that a registration is
// answered Registered and carries a statement the relay verifies with the
// identity's public key.
func TestRelayClientRegistrationVerifiesTheStatement(t *testing.T) {
	agent := newRelayAgent(t)
	standIn := startRelayClientStandIn(t, false)

	if _, err := agent.RelayClientIdentity("scripted"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:     "scripted",
		Addr:         standIn.addr,
		Fingerprint:  standIn.fingerprint,
		Kind:         "register",
		APIKey:       "prk_test",
		PingInterval: 50 * time.Millisecond,
		Bound:        5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	if result.Fingerprint != standIn.fingerprint {
		t.Errorf("node: presented fingerprint = %q, want %q", result.Fingerprint, standIn.fingerprint)
	}
	select {
	case err := <-standIn.verified:
		if err != nil {
			t.Fatalf("node: the stand-in rejected the registration: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("node: the stand-in verified no registration")
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err := agent.RelayClientEvents(result.Leg)
		if err != nil {
			t.Fatalf("node: reading the leg's events: %v", err)
		}
		if relayClientHasEvent(events.Events, "pong") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: no Pong event arrived: %+v", events)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := agent.RelayClientClose(result.Leg); err != nil {
		t.Fatalf("node: closing the leg: %v", err)
	}
}

func relayClientHasEvent(events []RelayClientEvent, kind string) bool {
	for _, event := range events {
		if event.Kind == kind {
			return true
		}
	}
	return false
}

// TestRelayClientClaimedIDIsSentAsGiven checks that a registration with a
// claimed id sends that id unchanged.
func TestRelayClientClaimedIDIsSentAsGiven(t *testing.T) {
	relay := startTestFaultyRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("claimed"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	claimed := strings.Repeat("q", relayaddr.IDLength)

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:  "claimed",
		Addr:      relay.Addr(),
		Kind:      "register",
		APIKey:    "key",
		ClaimedID: claimed,
		Bound:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	legs := relay.Legs()
	if len(legs) != 1 {
		t.Fatalf("node: the relay accepted %d legs, want 1", len(legs))
	}
	if legs[0].RendezvousID != claimed {
		t.Errorf("node: relay saw rendezvous id %q, want %q", legs[0].RendezvousID, claimed)
	}
}

// TestRelayClientRefusedReportsReasonAndRetry checks that a refusal reports its
// reason and retry_after_ms.
func TestRelayClientRefusedReportsReasonAndRetry(t *testing.T) {
	relay := startTestFaultyRelay(t)
	if err := relay.Refuse("register", relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 30*time.Second); err != nil {
		t.Fatalf("node: setting the refusal: %v", err)
	}
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("limited"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "limited",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   "key",
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "refused" {
		t.Fatalf("node: answer = %+v, want refused", result.Answer)
	}
	if want := relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT.String(); result.Answer.Reason != want {
		t.Errorf("node: reason = %q, want %q", result.Answer.Reason, want)
	}
	if result.Answer.RetryAfter != 30*time.Second {
		t.Errorf("node: retry after = %s, want 30s", result.Answer.RetryAfter)
	}
}

// TestRelayClientAutoAcceptJoinsAndPumps checks that an automatically answered
// JoinOffer joins a pair and that bytes pumped on each leg arrive on the other.
func TestRelayClientAutoAcceptJoinsAndPumps(t *testing.T) {
	relay := startTestFaultyRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("target")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())

	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:   "target",
		Addr:       relay.Addr(),
		Kind:       "register",
		APIKey:     "key",
		AutoAccept: true,
		Bound:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if registration.Answer.Kind != "registered" {
		t.Fatalf("node: registration answer = %+v, want registered", registration.Answer)
	}

	dial, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   relay.Addr(),
		Kind:   "dial",
		APIKey: "key",
		DialID: targetID,
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if dial.Answer.Kind != "joined" {
		t.Fatalf("node: dial answer = %+v, want joined", dial.Answer)
	}
	offer := waitRelayClientAcceptLeg(t, agent, registration.Leg)

	if err := agent.RelayClientPump(dial.Leg, 50*time.Millisecond); err != nil {
		t.Fatalf("node: pumping the dial leg: %v", err)
	}
	if err := agent.RelayClientPump(offer.AcceptLeg, 50*time.Millisecond); err != nil {
		t.Fatalf("node: pumping the accept leg: %v", err)
	}
	dialStats, acceptStats := waitRelayClientCounts(t, agent, dial.Leg, offer.AcceptLeg)
	if dialStats.BytesWritten == 0 || acceptStats.BytesWritten == 0 {
		t.Fatalf("node: a pump wrote nothing: dial wrote %d, accept wrote %d", dialStats.BytesWritten, acceptStats.BytesWritten)
	}
}

// TestRelayClientSupersededAndCloseAreEvents checks that Superseded and the
// closing of the leg appear in its events with their times.
func TestRelayClientSupersededAndCloseAreEvents(t *testing.T) {
	relay := startTestFaultyRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("first")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	id := relayClientRendezvousID(t, fingerprint, relay.Addr())

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "first",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   "key",
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	if !relay.Supersede(id) {
		t.Fatal("node: the relay had no registration to supersede")
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err := agent.RelayClientEvents(result.Leg)
		if err != nil {
			t.Fatalf("node: reading the leg's events: %v", err)
		}
		var superseded bool
		for _, event := range events.Events {
			if event.Kind == "superseded" && !event.At.IsZero() {
				superseded = true
			}
		}
		if superseded && events.Closed && !events.ClosedAt.IsZero() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: no superseded and closing events: %+v", events)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayClientUnansweredRegistrationReportsNone checks that a relay that
// accepts the connection and never answers yields "none" within the bound.
func TestRelayClientUnansweredRegistrationReportsNone(t *testing.T) {
	agent := newRelayAgent(t)
	standIn := startRelayClientStandIn(t, true)
	if _, err := agent.RelayClientIdentity("silent"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "silent",
		Addr:     standIn.addr,
		Kind:     "register",
		APIKey:   "key",
		Bound:    300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "none" {
		t.Fatalf("node: answer = %+v, want none", result.Answer)
	}
	if result.Answer.At.IsZero() {
		t.Error("node: the none answer carries no time")
	}
}

// TestRelayClientDialIsBoundedAndReportsNone checks that a dial to an address
// that never answers is cut at the bound and reported as none.
func TestRelayClientDialIsBoundedAndReportsNone(t *testing.T) {
	agent := newRelayAgent(t)
	started := time.Now()
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  "192.0.2.1:9",
		Kind:  "none",
		Bound: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening a leg to an unreachable address: %v", err)
	}
	if result.Answer.Kind != "none" {
		t.Fatalf("node: answer = %+v, want none", result.Answer)
	}
	if elapsed := time.Since(started); elapsed > 4*time.Second {
		t.Errorf("node: the dial returned after %s, want a bounded none", elapsed)
	}
}

// TestRelayClientTLSHandshakeFailureReportsNone checks that a failed TLS
// handshake is reported as none, separately from a relay that never answers.
func TestRelayClientTLSHandshakeFailureReportsNone(t *testing.T) {
	agent := newRelayAgent(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("node: listening for the handshake failure: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		_, _ = conn.Write([]byte("this is not a TLS record"))
		_ = conn.Close()
	}()

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  listener.Addr().String(),
		Kind:  "none",
		Bound: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening a leg to a broken TLS peer: %v", err)
	}
	if result.Answer.Kind != "none" {
		t.Fatalf("node: answer = %+v, want none, a TLS failure is not an answer", result.Answer)
	}
}
