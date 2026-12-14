package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/pkg/relay/relayaddr"
	"github.com/wangzw/peers/pkg/relay/relayproto"
	"github.com/wangzw/peers/pkg/relay/relayws"
)

// relayClientTestAPIKey is a well-formed relay API key the faulty relay
// accepts.
var relayClientTestAPIKey = relayproto.APIKeyPrefix + strings.Repeat("a", 52)

// startRelayClientTestRelay starts a faulty relay over HTTPS.
func startRelayClientTestRelay(t *testing.T) *FaultyRelay {
	t.Helper()
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node: NewSelfSignedCert: %v", err)
	}
	return startFaultyRelayWith(t, FaultyRelaySpec{Cert: cert})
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

func waitRelayClientEvent(t *testing.T, agent *Agent, leg, kind string, timeout time.Duration) RelayClientEvent {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		events, err := agent.RelayClientEvents(leg)
		if err != nil {
			t.Fatalf("node: reading the leg's events: %v", err)
		}
		for _, event := range events.Events {
			if event.Kind == kind {
				return event
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: no %q event arrived: %+v", kind, events)
		}
		time.Sleep(10 * time.Millisecond)
	}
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
			if event.Kind != "dial" {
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
			t.Fatalf("node: no dial event was accepted: %+v", events)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitRelayClientClosed(t *testing.T, agent *Agent, leg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err := agent.RelayClientEvents(leg)
		if err != nil {
			t.Fatalf("node: reading the leg's events: %v", err)
		}
		if events.Closed && !events.ClosedAt.IsZero() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: the leg did not close: %+v", events)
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

// TestRelayClientIdentityFingerprints checks that a named identity keeps its
// fingerprint and that another name has another.
func TestRelayClientIdentityFingerprints(t *testing.T) {
	agent := newRelayAgent(t)
	first, err := agent.RelayClientIdentity("one")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	if len(first) != 64 {
		t.Fatalf("node: fingerprint %q is %d characters, want 64", first, len(first))
	}
	if raw, err := hex.DecodeString(first); err != nil || len(raw) != 32 {
		t.Fatalf("node: fingerprint %q is not 32 hexadecimal bytes", first)
	}
	again, err := agent.RelayClientIdentity("one")
	if err != nil {
		t.Fatalf("node: reading the identity again: %v", err)
	}
	if again != first {
		t.Errorf("node: the same identity reported %q then %q", first, again)
	}
	other, err := agent.RelayClientIdentity("two")
	if err != nil {
		t.Fatalf("node: creating the second identity: %v", err)
	}
	if other == first {
		t.Errorf("node: two identities share the fingerprint %q", first)
	}
}

// relayClientStandInCheck records what a registration stand-in verified.
type relayClientStandInCheck struct {
	pub        ed25519.PublicKey
	address    string
	rendezvous string
	err        error
}

// relayClientStandIn answers the nonce and registration endpoints and verifies
// the registration statement with the identity's public key.
type relayClientStandIn struct {
	addr   string
	nonce  []byte
	checks chan relayClientStandInCheck
}

func startRelayClientStandIn(t *testing.T) *relayClientStandIn {
	t.Helper()
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node: NewSelfSignedCert: %v", err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("node: listening for the registration stand-in: %v", err)
	}
	nonce := make([]byte, 32)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatalf("node: generating the nonce: %v", err)
	}
	standIn := &relayClientStandIn{addr: listener.Addr().String(), nonce: nonce, checks: make(chan relayClientStandInCheck, 4)}
	mux := http.NewServeMux()
	mux.HandleFunc(relayproto.PathNonces, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(relayproto.NonceResponse{
			Nonce:       base64.RawURLEncoding.EncodeToString(standIn.nonce),
			ExpiresInMS: int64((30 * time.Second) / time.Millisecond),
		})
	})
	mux.HandleFunc(relayproto.PathRegistrations, standIn.serveRegistration)
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return standIn
}

func (s *relayClientStandIn) serveRegistration(w http.ResponseWriter, r *http.Request) {
	var req relayproto.RegistrationRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	check := relayClientStandInCheck{address: req.Address, rendezvous: req.RendezvousID}
	pub, err := base64.RawURLEncoding.DecodeString(req.PublicKey)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		check.err = fmt.Errorf("public key %q is not 32 base64url bytes", req.PublicKey)
	} else {
		check.pub = ed25519.PublicKey(pub)
	}
	nonce, err := base64.RawURLEncoding.DecodeString(req.Nonce)
	if err != nil {
		check.err = fmt.Errorf("nonce %q is not base64url: %w", req.Nonce, err)
	}
	signature, err := base64.RawURLEncoding.DecodeString(req.Signature)
	if err != nil {
		check.err = fmt.Errorf("signature %q is not base64url: %w", req.Signature, err)
	}
	if check.err == nil {
		if string(nonce) != string(s.nonce) {
			check.err = fmt.Errorf("the registration used a nonce the stand-in did not issue")
		} else if statement := relayproto.RegistrationStatement(nonce, req.Address, req.RendezvousID); !ed25519.Verify(check.pub, statement, signature) {
			check.err = fmt.Errorf("the registration statement does not verify with the public key")
		} else if derived, err := relayaddr.ID(req.Address, relayproto.Fingerprint(check.pub)); err != nil {
			check.err = err
		} else if derived != req.RendezvousID {
			check.err = fmt.Errorf("rendezvous id %q is not the derived id %q", req.RendezvousID, derived)
		}
	}
	s.checks <- check

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	registered := relayproto.Registered{
		RegistrationID:        relayClientTestID(),
		RendezvousID:          req.RendezvousID,
		Address:               req.Address,
		HeartbeatIntervalMS:   int64((15 * time.Second) / time.Millisecond),
		RegistrationTimeoutMS: 45000,
	}
	payload, _ := json.Marshal(registered)
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", relayproto.EventRegistered, payload)
	_ = http.NewResponseController(w).Flush()
	<-r.Context().Done()
}

func relayClientTestID() string {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// TestRelayClientRegistrationSignsStatement checks that a registration carries
// a statement the relay verifies with the identity's public key, a nonce the
// relay issued, and the canonical address and derived rendezvous id, and that
// the identity's fingerprint is the one it reported.
func TestRelayClientRegistrationSignsStatement(t *testing.T) {
	standIn := startRelayClientStandIn(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("signer")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "signer",
		Addr:     standIn.addr,
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	select {
	case check := <-standIn.checks:
		if check.err != nil {
			t.Fatalf("node: the stand-in rejected the registration: %v", check.err)
		}
		fp := relayproto.Fingerprint(check.pub)
		if got := hex.EncodeToString(fp[:]); got != fingerprint {
			t.Errorf("node: identity fingerprint = %q, want the fingerprint of the registered key %q", fingerprint, got)
		}
		if check.address != standIn.addr {
			t.Errorf("node: registered address = %q, want the canonical address %q", check.address, standIn.addr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("node: the stand-in verified no registration")
	}
	if err := agent.RelayClientClose(result.Leg); err != nil {
		t.Fatalf("node: closing the leg: %v", err)
	}
}

// TestRelayClientClaimedIDIsSentAsGiven checks that a registration with a
// claimed id sends that id unchanged.
func TestRelayClientClaimedIDIsSentAsGiven(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("claimed"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	claimed := strings.Repeat("q", relayaddr.IDLength)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:  "claimed",
		Addr:      relay.Addr(),
		Kind:      "register",
		APIKey:    relayClientTestAPIKey,
		ClaimedID: claimed,
		Bound:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	var seen string
	for _, leg := range relay.Legs() {
		if leg.Kind == "registrations" {
			seen = leg.RendezvousID
		}
	}
	if seen != claimed {
		t.Errorf("node: relay saw rendezvous id %q, want the claimed %q", seen, claimed)
	}
}

// TestRelayClientEventHeartbeat checks that the registration stream's
// heartbeats are recorded.
func TestRelayClientEventHeartbeat(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("heartbeat"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "heartbeat",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	event := waitRelayClientEvent(t, agent, result.Leg, "heartbeat", 20*time.Second)
	if event.At.IsZero() {
		t.Error("node: the heartbeat carries no time")
	}
}

// TestRelayClientEventSuperseded checks that a superseded registration records
// the event and its closure.
func TestRelayClientEventSuperseded(t *testing.T) {
	relay := startRelayClientTestRelay(t)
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
		APIKey:   relayClientTestAPIKey,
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
	waitRelayClientEvent(t, agent, result.Leg, "superseded", 5*time.Second)
	waitRelayClientClosed(t, agent, result.Leg)
}

// TestRelayClientEventKeyInvalid checks that a registration whose key is
// invalidated records the key_invalid code and its closure.
func TestRelayClientEventKeyInvalid(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("revoked"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "revoked",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	if !relay.InvalidateKey(relayClientTestAPIKey, relayproto.CodeKeyRevoked) {
		t.Fatal("node: the relay never saw the key")
	}
	event := waitRelayClientEvent(t, agent, result.Leg, "key_invalid", 5*time.Second)
	if event.Code != string(relayproto.CodeKeyRevoked) {
		t.Errorf("node: key_invalid code = %q, want %q", event.Code, relayproto.CodeKeyRevoked)
	}
	waitRelayClientClosed(t, agent, result.Leg)
}

// TestRelayClientKeepalive checks that a registered leg sends keepalives at the
// interval it was given.
func TestRelayClientKeepalive(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("kept"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:  "kept",
		Addr:      relay.Addr(),
		Kind:      "register",
		APIKey:    relayClientTestAPIKey,
		Keepalive: 40 * time.Millisecond,
		Bound:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		var kept int
		for _, leg := range relay.Legs() {
			if leg.Kind == "keepalive" && leg.Answer == "204" {
				kept++
			}
		}
		if kept > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: no keepalive reached the relay: %+v", relay.Legs())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayClientAutoAcceptJoinsAndPumps checks that an automatically answered
// dial event joins a pair, carries its ids, and forwards bytes both ways.
func TestRelayClientAutoAcceptJoinsAndPumps(t *testing.T) {
	relay := startRelayClientTestRelay(t)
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
		APIKey:     relayClientTestAPIKey,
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
		APIKey: relayClientTestAPIKey,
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
	if offer.DialID == "" || offer.DialerTag == "" {
		t.Errorf("node: dial event = %+v, want a dial id and a dialer tag", offer)
	}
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

// TestRelayClientAutoAcceptReportsOnlyJoinedDial checks that an auto-accepted
// dial event is reported only once its accept leg holds: while the accept leg
// is still connecting, the registration lists no dial event, and the event
// that follows carries the accept leg's error.
func TestRelayClientAutoAcceptReportsOnlyJoinedDial(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("held")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())

	// A listener that accepts connections and never answers holds each data
	// connection at its handshake until the leg's bound.
	hang, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("node: listening on the hanging endpoint: %v", err)
	}
	t.Cleanup(func() { _ = hang.Close() })
	hung := make(chan net.Conn, 4)
	go func() {
		for {
			conn, err := hang.Accept()
			if err != nil {
				return
			}
			hung <- conn
		}
	}()
	relay.Endpoints([]FaultyEndpoint{{Protocol: relayproto.ProtocolWebSocket, URL: "wss://" + hang.Addr().String() + relayproto.PathConnect}})

	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:   "held",
		Addr:       relay.Addr(),
		Kind:       "register",
		APIKey:     relayClientTestAPIKey,
		AutoAccept: true,
		Bound:      3 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if registration.Answer.Kind != "registered" {
		t.Fatalf("node: registration answer = %+v, want registered", registration.Answer)
	}
	go func() {
		_, _ = agent.RelayClientOpen(RelayClientOpenSpec{
			Addr:   relay.Addr(),
			Kind:   "dial",
			APIKey: relayClientTestAPIKey,
			DialID: targetID,
			Bound:  3 * time.Second,
		})
	}()

	// Both data connections reach the hanging endpoint only after the relay
	// sent the dial event and the automatic accept leg answered it.
	for i := 0; i < 2; i++ {
		select {
		case conn := <-hung:
			t.Cleanup(func() { _ = conn.Close() })
		case <-time.After(5 * time.Second):
			t.Fatalf("node: %d data connections reached the hanging endpoint, want 2", i)
		}
	}

	// The accept leg cannot join against the hanging endpoint, so the event
	// must stay out of the registration's events.
	for i := 0; i < 20; i++ {
		events, err := agent.RelayClientEvents(registration.Leg)
		if err != nil {
			t.Fatalf("node: reading the registration leg's events: %v", err)
		}
		for _, event := range events.Events {
			if event.Kind == "dial" {
				t.Fatalf("node: a dial event was reported before its accept leg held: %+v", event)
			}
		}
		time.Sleep(5 * time.Millisecond)
	}

	event := waitRelayClientEvent(t, agent, registration.Leg, "dial", 5*time.Second)
	if event.AcceptErr == "" {
		t.Fatalf("node: dial event = %+v, want the accept leg's error", event)
	}
}

// TestRelayClientAcceptJoins checks that the accept kind answers a dial by its
// id and joins the pair.
func TestRelayClientAcceptJoins(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("explicit")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "explicit",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if registration.Answer.Kind != "registered" {
		t.Fatalf("node: registration answer = %+v, want registered", registration.Answer)
	}

	type openResult struct {
		result RelayClientOpenResult
		err    error
	}
	dialed := make(chan openResult, 1)
	go func() {
		result, err := agent.RelayClientOpen(RelayClientOpenSpec{
			Addr:   relay.Addr(),
			Kind:   "dial",
			APIKey: relayClientTestAPIKey,
			DialID: targetID,
			Bound:  5 * time.Second,
		})
		dialed <- openResult{result: result, err: err}
	}()
	event := waitRelayClientEvent(t, agent, registration.Leg, "dial", 5*time.Second)
	accept, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:     relay.Addr(),
		Kind:     "accept",
		APIKey:   relayClientTestAPIKey,
		AcceptID: event.DialID,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the accept leg: %v", err)
	}
	if accept.Answer.Kind != "joined" {
		t.Fatalf("node: accept answer = %+v, want joined", accept.Answer)
	}
	select {
	case dial := <-dialed:
		if dial.err != nil {
			t.Fatalf("node: opening the dial leg: %v", dial.err)
		}
		if dial.result.Answer.Kind != "joined" {
			t.Fatalf("node: dial answer = %+v, want joined", dial.result.Answer)
		}
		if err := agent.RelayClientPump(dial.result.Leg, 40*time.Millisecond); err != nil {
			t.Fatalf("node: pumping the dial leg: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("node: the dial leg did not join")
	}
	if err := agent.RelayClientPump(accept.Leg, 40*time.Millisecond); err != nil {
		t.Fatalf("node: pumping the accept leg: %v", err)
	}
}

// TestRelayClientRefusedReportsFields checks that an error answer to a request
// reports its code, retry wait, limit and status.
func TestRelayClientRefusedReportsFields(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	if err := relay.Refuse("registrations", FaultyRefusal{
		Code:       string(relayproto.CodeUserLimit),
		Limit:      string(relayproto.LimitRegistrations),
		RetryAfter: 30 * time.Second,
	}); err != nil {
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
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "refused" {
		t.Fatalf("node: answer = %+v, want refused", result.Answer)
	}
	if result.Answer.Reason != string(relayproto.CodeUserLimit) {
		t.Errorf("node: reason = %q, want %q", result.Answer.Reason, relayproto.CodeUserLimit)
	}
	if result.Answer.RetryAfter != 30*time.Second {
		t.Errorf("node: retry after = %s, want 30s", result.Answer.RetryAfter)
	}
	if result.Answer.Limit != string(relayproto.LimitRegistrations) {
		t.Errorf("node: limit = %q, want %q", result.Answer.Limit, relayproto.LimitRegistrations)
	}
	if want := relayproto.CodeUserLimit.Status(); result.Answer.Status != want {
		t.Errorf("node: status = %d, want %d", result.Answer.Status, want)
	}
}

// TestRelayClientRefusedReportsSupported checks that a refusal's supported
// protocol versions reach the answer.
func TestRelayClientRefusedReportsSupported(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	if err := relay.Refuse("registrations", FaultyRefusal{
		Code:      string(relayproto.CodeUnsupportedVersion),
		Supported: []int{2, 3},
	}); err != nil {
		t.Fatalf("node: setting the refusal: %v", err)
	}
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("version"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "version",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "refused" {
		t.Fatalf("node: answer = %+v, want refused", result.Answer)
	}
	if want := []int{2, 3}; !slices.Equal(result.Answer.Supported, want) {
		t.Errorf("node: supported = %v, want the answer's %v", result.Answer.Supported, want)
	}
}

// TestRelayClientRefusedReportsDetailAndClose checks that a refusal's detail
// reaches the answer and that the answer states the connection closes after it.
func TestRelayClientRefusedReportsDetailAndClose(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	if err := relay.Refuse("registrations", FaultyRefusal{
		Code:   string(relayproto.CodeBadRegistration),
		Detail: relayproto.DetailSignature,
	}); err != nil {
		t.Fatalf("node: setting the refusal: %v", err)
	}
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("detail"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "detail",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "refused" {
		t.Fatalf("node: answer = %+v, want refused", result.Answer)
	}
	if result.Answer.Detail != relayproto.DetailSignature {
		t.Errorf("node: detail = %q, want the refusal's detail %q", result.Answer.Detail, relayproto.DetailSignature)
	}
	if !result.Answer.Close {
		t.Error("node: the answer does not state that the connection closes after it")
	}
}

// TestRelayClientUpgradeRefused checks that an error answer to the data
// connection's upgrade is reported as refused with its status.
func TestRelayClientUpgradeRefused(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	if err := relay.Refuse("connect", FaultyRefusal{Code: string(relayproto.CodeTokenInvalid)}); err != nil {
		t.Fatalf("node: setting the refusal: %v", err)
	}
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("upgrade")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:   "upgrade",
		Addr:       relay.Addr(),
		Kind:       "register",
		APIKey:     relayClientTestAPIKey,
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
		APIKey: relayClientTestAPIKey,
		DialID: targetID,
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if dial.Answer.Kind != "refused" {
		t.Fatalf("node: answer = %+v, want refused", dial.Answer)
	}
	if dial.Answer.Reason != string(relayproto.CodeTokenInvalid) {
		t.Errorf("node: reason = %q, want %q", dial.Answer.Reason, relayproto.CodeTokenInvalid)
	}
	if want := relayproto.CodeTokenInvalid.Status(); dial.Answer.Status != want {
		t.Errorf("node: status = %d, want %d", dial.Answer.Status, want)
	}
}

// TestRelayClientRequestAnswered checks that the request kind sends the request
// it is given, raw included, and reports the status of the answer.
func TestRelayClientRequestAnswered(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)

	answered, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  relay.Addr(),
		Kind:  "request",
		Bound: 5 * time.Second,
		Request: &RelayClientRequest{
			Method: http.MethodGet,
			Path:   relayproto.PathInfo,
		},
	})
	if err != nil {
		t.Fatalf("node: sending the info request: %v", err)
	}
	if answered.Answer.Kind != "answered" {
		t.Fatalf("node: answer = %+v, want answered", answered.Answer)
	}
	if answered.Answer.Status != http.StatusOK {
		t.Errorf("node: status = %d, want %d", answered.Answer.Status, http.StatusOK)
	}

	raw := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n", relayproto.PathInfo, relay.Addr())
	rawAnswer, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  relay.Addr(),
		Kind:  "request",
		Bound: 5 * time.Second,
		Request: &RelayClientRequest{
			Raw: []byte(raw),
		},
	})
	if err != nil {
		t.Fatalf("node: sending the raw request: %v", err)
	}
	if rawAnswer.Answer.Kind != "answered" {
		t.Fatalf("node: raw answer = %+v, want answered", rawAnswer.Answer)
	}
	if rawAnswer.Answer.Status != http.StatusOK {
		t.Errorf("node: raw status = %d, want %d", rawAnswer.Answer.Status, http.StatusOK)
	}

	refused, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  relay.Addr(),
		Kind:  "request",
		Bound: 5 * time.Second,
		Request: &RelayClientRequest{
			Method: http.MethodGet,
			Path:   relayproto.PathMe,
		},
	})
	if err != nil {
		t.Fatalf("node: sending the me request: %v", err)
	}
	if refused.Answer.Kind != "refused" {
		t.Fatalf("node: answer = %+v, want refused", refused.Answer)
	}
	if refused.Answer.Reason != string(relayproto.CodeKeyMissing) {
		t.Errorf("node: reason = %q, want %q", refused.Answer.Reason, relayproto.CodeKeyMissing)
	}
}

// TestRelayClientNone checks the leg that sends nothing: the relay closing it
// is reported as closed, and the bound expiring as none.
func TestRelayClientNone(t *testing.T) {
	t.Run("closed at accept", func(t *testing.T) {
		relay := startRelayClientTestRelay(t)
		relay.CloseAtAccept(true)
		agent := newRelayAgent(t)
		result, err := agent.RelayClientOpen(RelayClientOpenSpec{
			Addr:  relay.Addr(),
			Kind:  "none",
			Bound: 2 * time.Second,
		})
		if err != nil {
			t.Fatalf("node: opening the leg: %v", err)
		}
		if result.Answer.Kind != "closed" {
			t.Fatalf("node: answer = %+v, want closed", result.Answer)
		}
	})
	t.Run("bound", func(t *testing.T) {
		relay := startRelayClientTestRelay(t)
		agent := newRelayAgent(t)
		started := time.Now()
		result, err := agent.RelayClientOpen(RelayClientOpenSpec{
			Addr:  relay.Addr(),
			Kind:  "none",
			Bound: 300 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("node: opening the leg: %v", err)
		}
		if result.Answer.Kind != "none" {
			t.Fatalf("node: answer = %+v, want none", result.Answer)
		}
		if result.Answer.At.IsZero() {
			t.Error("node: the none answer carries no time")
		}
		if elapsed := time.Since(started); elapsed < 250*time.Millisecond || elapsed > 3*time.Second {
			t.Errorf("node: the none answer came after %s, want about the bound", elapsed)
		}
	})
}

// relayClientStandInOptions switches the behaviours of the data stand-in.
type relayClientStandInOptions struct {
	// Ping sends one Ping to the client as soon as the connection is complete.
	Ping bool
	// CloseAfter closes the connection with CloseCode after that many frames;
	// zero keeps it open.
	CloseAfter int
	// CloseCode is the code of that close; zero uses 1008.
	CloseCode uint16
}

// relayClientDataStandIn answers a dial and a WebSocket data connection, so the
// test can read the frames the client sends on it.
type relayClientDataStandIn struct {
	addr   string
	frames chan relayws.Frame
	mu     sync.Mutex
	auths  []string
	conn   *relayws.Conn
}

func startRelayClientDataStandIn(t *testing.T, ping bool) *relayClientDataStandIn {
	t.Helper()
	return startRelayClientDataStandInWith(t, relayClientStandInOptions{Ping: ping})
}

func startRelayClientDataStandInWith(t *testing.T, options relayClientStandInOptions) *relayClientDataStandIn {
	t.Helper()
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node: NewSelfSignedCert: %v", err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("node: listening for the data stand-in: %v", err)
	}
	addr := listener.Addr().String()
	standIn := &relayClientDataStandIn{addr: addr, frames: make(chan relayws.Frame, 64)}
	token := relayproto.TokenPrefix + strings.Repeat("A", 78)
	dialID := relayClientTestID()
	mux := http.NewServeMux()
	mux.HandleFunc(relayproto.PathDials, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(relayproto.DialResponse{
			DialID:      dialID,
			Token:       token,
			ExpiresInMS: int64((15 * time.Second) / time.Millisecond),
			Endpoints:   []relayproto.Endpoint{{Protocol: relayproto.ProtocolWebSocket, URL: "wss://" + addr + relayproto.PathConnect}},
			Address:     addr,
		})
	})
	mux.HandleFunc(relayproto.PathConnect, func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		if auth == "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeTokenInvalid}})
			return
		}
		standIn.mu.Lock()
		standIn.auths = append(standIn.auths, auth)
		standIn.mu.Unlock()
		conn, err := relayws.Accept(w, r, relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
		if err != nil {
			http.Error(w, "handshake", http.StatusBadRequest)
			return
		}
		if err := conn.Complete(); err != nil {
			return
		}
		standIn.mu.Lock()
		standIn.conn = conn
		standIn.mu.Unlock()
		if options.Ping {
			_ = conn.WritePing([]byte("probe"))
		}
		buf := make([]byte, relayws.MaxMessage)
		received := 0
		for {
			frame, err := conn.NextFrame(buf)
			if err != nil {
				_ = conn.Close()
				return
			}
			standIn.frames <- frame
			received++
			if frame.Kind == relayws.FramePing {
				_ = conn.WritePong(buf[:frame.N])
			}
			if frame.Kind == relayws.FrameClose {
				_ = conn.Close()
				return
			}
			if options.CloseAfter > 0 && received >= options.CloseAfter {
				code := options.CloseCode
				if code == 0 {
					code = uint16(relayproto.CloseMessageTooBig)
				}
				_ = conn.WriteClose(code, "")
				_ = conn.Close()
				return
			}
		}
	})
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return standIn
}

func (s *relayClientDataStandIn) waitFrame(t *testing.T, kind relayws.FrameKind) relayws.Frame {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case frame := <-s.frames:
			if frame.Kind == kind {
				return frame
			}
		case <-deadline:
			t.Fatalf("node: no frame of kind %d reached the stand-in", kind)
		}
	}
}

// nextFrame returns the next frame the stand-in read, of any kind.
func (s *relayClientDataStandIn) nextFrame(t *testing.T) relayws.Frame {
	t.Helper()
	select {
	case frame := <-s.frames:
		return frame
	case <-time.After(3 * time.Second):
		t.Fatal("node: no frame reached the stand-in")
		return relayws.Frame{}
	}
}

// lastAuth returns the Authorization header of the latest data connection.
func (s *relayClientDataStandIn) lastAuth() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.auths) == 0 {
		return ""
	}
	return s.auths[len(s.auths)-1]
}

// sendPing writes one Ping on the latest data connection.
func (s *relayClientDataStandIn) sendPing(t *testing.T, payload []byte) {
	t.Helper()
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	if conn == nil {
		t.Fatal("node: the data stand-in holds no connection")
	}
	if err := conn.WritePing(payload); err != nil {
		t.Fatalf("node: writing a Ping from the stand-in: %v", err)
	}
}

// sawFrame reports whether a frame of the wanted kind reached the stand-in
// within window, discarding every frame it read on the way.
func (s *relayClientDataStandIn) sawFrame(t *testing.T, kind relayws.FrameKind, window time.Duration) bool {
	t.Helper()
	deadline := time.After(window)
	for {
		select {
		case frame := <-s.frames:
			if frame.Kind == kind {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

// TestRelayClientCloseSendsNormalClosure checks that closing a joined leg sends
// close 1000.
func TestRelayClientCloseSendsNormalClosure(t *testing.T) {
	standIn := startRelayClientDataStandIn(t, false)
	agent := newRelayAgent(t)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("a", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if result.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", result.Answer)
	}
	if err := agent.RelayClientClose(result.Leg); err != nil {
		t.Fatalf("node: closing the leg: %v", err)
	}
	frame := standIn.waitFrame(t, relayws.FrameClose)
	if frame.Code != uint16(relayproto.CloseNormal) {
		t.Errorf("node: close code = %d, want %d", frame.Code, relayproto.CloseNormal)
	}
}

// relayClientStallingStandIn answers a dial and a WebSocket data connection. It
// reads nothing until resume is closed, so the client's writes fill the socket
// and block; after that it reads without waiting and writes one binary message.
type relayClientStallingStandIn struct {
	addr        string
	resume      chan struct{}
	releaseOnce sync.Once
	read        atomic.Int64
	closed      chan struct{}
}

// release lets the stand-in read without waiting from now on. It is safe to
// call more than once.
func (s *relayClientStallingStandIn) release() {
	s.releaseOnce.Do(func() { close(s.resume) })
}

func startRelayClientStallingStandIn(t *testing.T) *relayClientStallingStandIn {
	t.Helper()
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node: NewSelfSignedCert: %v", err)
	}
	// A small receive buffer on the listening socket, which the accepted
	// sockets inherit, only shortens the fill: the test writes until a write is
	// held back, whatever buffer sizes the machine gives it, so it does not
	// depend on this.
	listenConfig := net.ListenConfig{Control: func(_, _ string, rc syscall.RawConn) error {
		var serr error
		if err := rc.Control(func(fd uintptr) {
			serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, 4<<10)
		}); err != nil {
			return err
		}
		return serr
	}}
	raw, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("node: listening for the stalling stand-in: %v", err)
	}
	listener := tls.NewListener(raw, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	standIn := &relayClientStallingStandIn{
		addr:   listener.Addr().String(),
		resume: make(chan struct{}),
		closed: make(chan struct{}),
	}
	t.Cleanup(standIn.release)
	addr := standIn.addr
	token := relayproto.TokenPrefix + strings.Repeat("A", 78)
	dialID := relayClientTestID()
	mux := http.NewServeMux()
	mux.HandleFunc(relayproto.PathDials, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(relayproto.DialResponse{
			DialID:      dialID,
			Token:       token,
			ExpiresInMS: int64((15 * time.Second) / time.Millisecond),
			Endpoints:   []relayproto.Endpoint{{Protocol: relayproto.ProtocolWebSocket, URL: "wss://" + addr + relayproto.PathConnect}},
			Address:     addr,
		})
	})
	mux.HandleFunc(relayproto.PathConnect, func(w http.ResponseWriter, r *http.Request) {
		conn, err := relayws.Accept(w, r, relayws.ServerOptions{Subprotocol: relayproto.Subprotocol})
		if err != nil {
			http.Error(w, "handshake", http.StatusBadRequest)
			return
		}
		if err := conn.Complete(); err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		defer close(standIn.closed)
		<-standIn.resume
		if err := conn.WriteBinary([]byte("after-resume")); err != nil {
			return
		}
		buf := make([]byte, relayws.MaxMessage)
		for {
			frame, err := conn.NextFrame(buf)
			if err != nil {
				return
			}
			switch frame.Kind {
			case relayws.FrameBinary:
				standIn.read.Add(1)
			case relayws.FramePing:
				_ = conn.WritePong(buf[:frame.N])
			case relayws.FrameClose:
				_ = conn.WriteClose(frame.Code, "")
				return
			}
		}
	})
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return standIn
}

// TestRelayClientPumpReturnsWithinItsDurationWhileWriteBlocked checks that a
// pump returns within a second past its duration while the peer holds its
// writes back, and that the leg still reads and writes afterwards.
func TestRelayClientPumpReturnsWithinItsDurationWhileWriteBlocked(t *testing.T) {
	standIn := startRelayClientStallingStandIn(t)
	agent := newRelayAgent(t)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr: standIn.addr,
		Kind: "dial",
		// A small send buffer only shortens the fill; the test does not depend
		// on it.
		DataSendBuffer: 4 << 10,
		APIKey:         relayClientTestAPIKey,
		DialID:         strings.Repeat("a", relayaddr.IDLength),
		Bound:          5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if result.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", result.Answer)
	}

	const (
		duration = 100 * time.Millisecond
		// pumpMargin is the most a pump may spend past its duration before it
		// leaves the write in the background.
		pumpMargin = 500 * time.Millisecond
		// fillDuration must exceed the time to fill any socket buffer while the
		// peer reads nothing, so a write is still held back at its end.
		fillDuration = time.Second
	)

	// While the peer reads nothing the client writes until the socket holds a
	// write back; a pump that ends with a write in flight proves it and leaves
	// that write held.
	held, err := agent.RelayClientPumpObserved(result.Leg, fillDuration)
	if err != nil {
		t.Fatalf("node: filling the socket buffers: %v", err)
	}
	if !held {
		t.Fatalf("node: a %s fill pump ended with no write in flight while the peer read nothing; the peer did not hold the writes back", fillDuration)
	}

	// The held write is still in flight, so a single connection serializes the
	// measured pump's write behind it; the pump must return within its margin
	// rather than wait for the peer to read.
	type observed struct {
		held bool
		err  error
	}
	started := time.Now()
	pumped := make(chan observed, 1)
	go func() {
		h, e := agent.RelayClientPumpObserved(result.Leg, duration)
		pumped <- observed{held: h, err: e}
	}()
	var result2 observed
	select {
	case result2 = <-pumped:
	case <-time.After(1100 * time.Millisecond):
		// Let the blocked write return before failing, so the test does not hang.
		standIn.release()
		<-pumped
		t.Fatalf("node: a %s pump had not returned after 1.1 s while the peer held its writes back", duration)
	}
	elapsed := time.Since(started)
	if result2.err != nil {
		t.Fatalf("node: pumping the dial leg: %v", result2.err)
	}
	if !result2.held {
		t.Fatalf("node: a %s pump returned after %s with no write in flight; the peer did not hold its writes back", duration, elapsed)
	}
	if elapsed > 1100*time.Millisecond {
		t.Fatalf("node: a %s pump returned after %s, want within 1.1 s", duration, elapsed)
	}
	if elapsed < duration+pumpMargin {
		t.Fatalf("node: a %s pump returned after %s, before its %s margin; the peer did not hold its writes back", duration, elapsed, pumpMargin)
	}
	stats, err := agent.RelayClientStats(result.Leg)
	if err != nil {
		t.Fatalf("node: reading the leg's stats: %v", err)
	}
	writtenAtReturn := stats.BytesWritten
	t.Logf("pump returned after %s; the peer read %d messages; the leg wrote %d bytes",
		elapsed, standIn.read.Load(), writtenAtReturn)

	// The write in flight when the duration ended finishes in the leg's
	// background. Let it through and wait until the leg's stats count it.
	standIn.release()
	waitRelayClientCondition(t, "the background write to finish", 5*time.Second, func() (bool, string) {
		stats, err := agent.RelayClientStats(result.Leg)
		if err != nil {
			return false, err.Error()
		}
		if stats.BytesWritten <= writtenAtReturn {
			return false, fmt.Sprintf("the leg wrote %d bytes, want more than %d", stats.BytesWritten, writtenAtReturn)
		}
		return true, ""
	})
	// Take the baseline only once the peer has read every frame the leg had
	// written, so the checks after the second pump cannot see the first pump's
	// buffered frames.
	var before, framesBefore int64
	waitRelayClientCondition(t, "the peer to read every frame the leg wrote", 5*time.Second, func() (bool, string) {
		stats, err := agent.RelayClientStats(result.Leg)
		if err != nil {
			return false, err.Error()
		}
		if stats.BytesWritten%relayClientChunk != 0 {
			return false, fmt.Sprintf("the leg wrote %d bytes, not a multiple of %d", stats.BytesWritten, relayClientChunk)
		}
		frames := stats.BytesWritten / relayClientChunk
		if read := standIn.read.Load(); read < frames {
			return false, fmt.Sprintf("the peer read %d of %d messages", read, frames)
		}
		before, framesBefore = stats.BytesWritten, frames
		return true, ""
	})
	if err := agent.RelayClientPump(result.Leg, 50*time.Millisecond); err != nil {
		t.Fatalf("node: pumping the dial leg after the blocked write: %v", err)
	}
	waitRelayClientCondition(t, "the second pump's bytes to be counted", 5*time.Second, func() (bool, string) {
		stats, err := agent.RelayClientStats(result.Leg)
		if err != nil {
			return false, err.Error()
		}
		if stats.BytesWritten <= before {
			return false, fmt.Sprintf("the leg wrote %d bytes, want more than %d", stats.BytesWritten, before)
		}
		return true, ""
	})
	waitRelayClientCondition(t, "the second pump's messages to reach the peer", 5*time.Second, func() (bool, string) {
		if read := standIn.read.Load(); read <= framesBefore {
			return false, fmt.Sprintf("the peer read %d messages, want more than %d", read, framesBefore)
		}
		return true, ""
	})
	waitRelayClientCondition(t, "the leg to read the peer's message", 5*time.Second, func() (bool, string) {
		stats, err := agent.RelayClientStats(result.Leg)
		if err != nil {
			return false, err.Error()
		}
		if stats.BytesRead == 0 {
			return false, "the leg read no bytes"
		}
		return true, ""
	})

	if err := agent.RelayClientClose(result.Leg); err != nil {
		t.Fatalf("node: closing the leg: %v", err)
	}
	select {
	case <-standIn.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("node: the peer's data connection did not close")
	}
}

// waitRelayClientCondition polls cond until it holds or bound expires.
func waitRelayClientCondition(t *testing.T, what string, bound time.Duration, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(bound)
	for {
		ok, state := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: timed out waiting for %s: %s", what, state)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayClientAnswersPings checks that a joined leg answers Pings with
// Pongs.
func TestRelayClientAnswersPings(t *testing.T) {
	standIn := startRelayClientDataStandIn(t, true)
	agent := newRelayAgent(t)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("a", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if result.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", result.Answer)
	}
	standIn.waitFrame(t, relayws.FramePong)
}

// TestRelayClientDialsThroughAgentDialPath checks that the scripted client
// dials through the agent's dial path, which the dial proxy records.
func TestRelayClientDialsThroughAgentDialPath(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	socket := socktest.Path(t, "dial.sock")
	proxy, err := StartDialProxy(socket)
	if err != nil {
		t.Fatalf("node: StartDialProxy: %v", err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	tb := NewTB("relay-client-dial", t.TempDir())
	agent := NewAgent(tb, BaseEnv{Home: t.TempDir(), Extra: map[string]string{DialProxyEnv: socket}}, "", t.TempDir())
	t.Cleanup(func() { _ = agent.Close() })
	if rule := proxy.AddRule(DialRule{Targets: []string{relay.Addr()}, Action: "refuse"}); rule == "" {
		t.Fatal("node: AddRule refused the refuse action")
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  relay.Addr(),
		Kind:  "none",
		Bound: time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the leg: %v", err)
	}
	if result.Answer.Kind == "registered" || result.Answer.Kind == "joined" {
		t.Fatalf("node: answer = %+v, want the refused dial reported as closed or none", result.Answer)
	}
	var sawAgent bool
	for _, conn := range proxy.Conns(relay.Addr(), true, true) {
		if conn.Origin == "agent" {
			sawAgent = true
		}
	}
	if !sawAgent {
		t.Fatalf("node: the dial proxy recorded no agent attempt to %s", relay.Addr())
	}
}

// TestRelayClientPumpWithoutJoinedDataConnection checks that pumping a leg that
// never joined a data connection is an error, not a silent success.
func TestRelayClientPumpWithoutJoinedDataConnection(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("pump"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "pump",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	if err := agent.RelayClientPump(result.Leg, 50*time.Millisecond); err == nil {
		t.Fatalf("node: RelayClientPump on a registration leg with no joined data connection returned no error")
	}
}

// TestRelayClientRequestAnswerCarriesHeadersAndBody checks that a request leg
// reports the answer's headers and body and can keep the connection open after
// the answer.
func TestRelayClientRequestAnswerCarriesHeadersAndBody(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Answer", "kept")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"versions":[2]}`))
	}))
	t.Cleanup(server.Close)
	addr := strings.TrimPrefix(server.URL, "https://")
	agent := newRelayAgent(t)

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  addr,
		Kind:  "request",
		Bound: 5 * time.Second,
		Request: &RelayClientRequest{
			Method:   http.MethodGet,
			Path:     "/v2/info",
			Header:   map[string]string{"Origin": "https://example.test"},
			KeepOpen: true,
		},
	})
	if err != nil {
		t.Fatalf("node: opening the request leg: %v", err)
	}
	if result.Answer.Kind != "answered" || result.Answer.Status != http.StatusOK {
		t.Fatalf("node: answer = %+v, want answered 200", result.Answer)
	}
	if got := result.Answer.Header["X-Answer"]; len(got) != 1 || got[0] != "kept" {
		t.Errorf("node: answer header X-Answer = %v, want [kept]", got)
	}
	if string(result.Answer.Body) != `{"versions":[2]}` {
		t.Errorf("node: answer body = %q, want the JSON the server wrote", result.Answer.Body)
	}
	if events, err := agent.RelayClientEvents(result.Leg); err != nil {
		t.Fatalf("node: reading the leg's events: %v", err)
	} else if events.Closed {
		t.Error("node: the leg closed although the request kept it open")
	}
	if err := agent.RelayClientClose(result.Leg); err != nil {
		t.Fatalf("node: closing the leg: %v", err)
	}
	waitRelayClientClosed(t, agent, result.Leg)
}

// TestRelayClientALPN checks that a leg offers the protocols it is given.
func TestRelayClientALPN(t *testing.T) {
	standIn := startRelayClientDataStandIn(t, false)
	agent := newRelayAgent(t)

	mismatch, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  standIn.addr,
		Kind:  "none",
		ALPN:  []string{"h2"},
		Bound: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the mismatched leg: %v", err)
	}
	if mismatch.Answer.Kind != "closed" {
		t.Errorf("node: a leg offering only h2 answered %+v, want closed", mismatch.Answer)
	}

	matched, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  standIn.addr,
		Kind:  "none",
		ALPN:  []string{"http/1.1"},
		Bound: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("node: opening the matched leg: %v", err)
	}
	if matched.Answer.Kind != "none" {
		t.Errorf("node: a leg offering http/1.1 answered %+v, want none at its bound", matched.Answer)
	}
}

// TestRelayClientNonce checks that a nonce leg reports the nonce it obtained.
func TestRelayClientNonce(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   relay.Addr(),
		Kind:   "nonce",
		APIKey: relayClientTestAPIKey,
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: obtaining a nonce: %v", err)
	}
	if result.Answer.Kind != "answered" || result.Answer.Status != http.StatusCreated {
		t.Fatalf("node: answer = %+v, want answered 201", result.Answer)
	}
	raw, err := base64.RawURLEncoding.DecodeString(result.Answer.Nonce)
	if err != nil || len(raw) != 32 {
		t.Fatalf("node: nonce = %q, want 32 base64url bytes: %v", result.Answer.Nonce, err)
	}
	secrets, err := agent.RelayClientSecrets(result.Leg)
	if err != nil {
		t.Fatalf("node: reading the leg's secrets: %v", err)
	}
	if len(secrets.Nonces) != 1 || secrets.Nonces[0] != result.Answer.Nonce {
		t.Errorf("node: secrets nonces = %v, want the reported nonce %q", secrets.Nonces, result.Answer.Nonce)
	}
}

// TestRelayClientRegisterWithGivenKeyAndNonce checks that a registration sends
// the public key and nonce it is given and records the request it sent.
func TestRelayClientRegisterWithGivenKeyAndNonce(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("given"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	key := make([]byte, ed25519.PublicKeySize)
	nonce := base64.RawURLEncoding.EncodeToString([]byte(strings.Repeat("n", 32)))
	claimed := strings.Repeat("g", relayaddr.IDLength)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:           "given",
		Addr:               relay.Addr(),
		Kind:               "register",
		APIKey:             relayClientTestAPIKey,
		ClaimedID:          claimed,
		PublicKey:          key,
		Nonce:              nonce,
		RecordRegistration: true,
		Bound:              5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	body, err := agent.RelayClientRegistration(result.Leg)
	if err != nil {
		t.Fatalf("node: reading the recorded registration: %v", err)
	}
	var request relayproto.RegistrationRequest
	if err := json.Unmarshal(body, &request); err != nil {
		t.Fatalf("node: decoding the recorded registration %q: %v", body, err)
	}
	if want := base64.RawURLEncoding.EncodeToString(key); request.PublicKey != want {
		t.Errorf("node: recorded public key = %q, want the given key %q", request.PublicKey, want)
	}
	if request.Nonce != nonce {
		t.Errorf("node: recorded nonce = %q, want the given nonce %q", request.Nonce, nonce)
	}
	if request.RendezvousID != claimed {
		t.Errorf("node: recorded rendezvous id = %q, want the claimed %q", request.RendezvousID, claimed)
	}
}

// TestRelayClientReplayRegistration checks that a recorded registration request
// is replayed at another relay as given.
func TestRelayClientReplayRegistration(t *testing.T) {
	first := startRelayClientTestRelay(t)
	second := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("replayed"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	claimed := strings.Repeat("r", relayaddr.IDLength)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:           "replayed",
		Addr:               first.Addr(),
		Kind:               "register",
		APIKey:             relayClientTestAPIKey,
		ClaimedID:          claimed,
		RecordRegistration: true,
		Bound:              5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	body, err := agent.RelayClientRegistration(result.Leg)
	if err != nil {
		t.Fatalf("node: reading the recorded registration: %v", err)
	}
	replayed, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   second.Addr(),
		Kind:   "replay",
		APIKey: relayClientTestAPIKey,
		Replay: body,
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: replaying the registration: %v", err)
	}
	if replayed.Answer.Kind != "registered" {
		t.Fatalf("node: replay answer = %+v, want registered", replayed.Answer)
	}
	if !second.Registered(claimed) {
		t.Errorf("node: the second relay holds no registration for %q", claimed)
	}
}

// TestRelayClientDecline checks that a decline leg answers a dial with the
// reason it states.
func TestRelayClientDecline(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("declined")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "declined",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	type openResult struct {
		result RelayClientOpenResult
		err    error
	}
	dialed := make(chan openResult, 1)
	go func() {
		result, err := agent.RelayClientOpen(RelayClientOpenSpec{
			Addr:   relay.Addr(),
			Kind:   "dial",
			APIKey: relayClientTestAPIKey,
			DialID: targetID,
			Bound:  10 * time.Second,
		})
		dialed <- openResult{result: result, err: err}
	}()
	event := waitRelayClientEvent(t, agent, registration.Leg, "dial", 5*time.Second)
	declined, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:          relay.Addr(),
		Kind:          "decline",
		APIKey:        relayClientTestAPIKey,
		AcceptID:      event.DialID,
		DeclineReason: string(relayproto.DeclineBusy),
		Bound:         5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: declining the dial: %v", err)
	}
	if declined.Answer.Kind != "answered" || declined.Answer.Status != http.StatusNoContent {
		t.Fatalf("node: decline answer = %+v, want answered 204", declined.Answer)
	}
	select {
	case dial := <-dialed:
		if dial.err != nil {
			t.Fatalf("node: opening the dial leg: %v", dial.err)
		}
		if dial.result.Answer.Kind != "refused" || dial.result.Answer.Cause != relayproto.CauseDeclined {
			t.Fatalf("node: dial answer = %+v, want refused with cause declined", dial.result.Answer)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("node: the dial leg did not answer the decline")
	}
}

// TestRelayClientDialWithoutDataAndConnect checks that a dial can stop at its
// token answer and that a separate connect leg joins with that token.
func TestRelayClientDialWithoutDataAndConnect(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("nodata")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:   "nodata",
		Addr:       relay.Addr(),
		Kind:       "register",
		APIKey:     relayClientTestAPIKey,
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
		APIKey: relayClientTestAPIKey,
		DialID: targetID,
		NoData: true,
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if dial.Answer.Kind != "dialed" {
		t.Fatalf("node: dial answer = %+v, want dialed", dial.Answer)
	}
	if dial.Answer.Token == "" || dial.Answer.DialID == "" || len(dial.Answer.Endpoints) == 0 {
		t.Fatalf("node: dial answer = %+v, want a token, a dial id and endpoints", dial.Answer)
	}
	secrets, err := agent.RelayClientSecrets(dial.Leg)
	if err != nil {
		t.Fatalf("node: reading the dial leg's secrets: %v", err)
	}
	if len(secrets.Tokens) != 1 || secrets.Tokens[0] != dial.Answer.Token {
		t.Errorf("node: dial secrets = %v, want the token %q", secrets.Tokens, dial.Answer.Token)
	}
	var endpoint string
	for _, candidate := range dial.Answer.Endpoints {
		if candidate.Protocol == relayproto.ProtocolWebSocket {
			endpoint = candidate.URL
		}
	}
	if endpoint == "" {
		t.Fatalf("node: the dial answer offers no WebSocket endpoint: %v", dial.Answer.Endpoints)
	}
	missing, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:        relay.Addr(),
		Kind:        "connect",
		EndpointURL: endpoint,
		Bound:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the tokenless connect leg: %v", err)
	}
	if missing.Answer.Kind != "refused" || missing.Answer.Reason != string(relayproto.CodeTokenInvalid) {
		t.Errorf("node: a connect leg without a token answered %+v, want refused token_invalid", missing.Answer)
	}
	joined, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:        relay.Addr(),
		Kind:        "connect",
		EndpointURL: endpoint,
		Token:       dial.Answer.Token,
		Bound:       5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the connect leg: %v", err)
	}
	if joined.Answer.Kind != "joined" {
		t.Fatalf("node: connect answer = %+v, want joined", joined.Answer)
	}
	if err := agent.RelayClientPump(joined.Leg, 30*time.Millisecond); err != nil {
		t.Fatalf("node: pumping the connect leg: %v", err)
	}
}

// TestRelayClientKeepaliveStops checks that a registered leg starts no
// keepalive after its interval becomes zero, and that at most the keepalive
// already running is answered after that.
func TestRelayClientKeepaliveStops(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("stopped"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:  "stopped",
		Addr:      relay.Addr(),
		Kind:      "register",
		APIKey:    relayClientTestAPIKey,
		Keepalive: 30 * time.Millisecond,
		Bound:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	keepalives := func() int {
		count := 0
		for _, leg := range relay.Legs() {
			if leg.Kind == "keepalive" && leg.Answer == "204" {
				count++
			}
		}
		return count
	}
	deadline := time.Now().Add(5 * time.Second)
	for keepalives() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("node: no keepalive reached the relay: %+v", relay.Legs())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := agent.RelayClientSetKeepalive(result.Leg, 0); err != nil {
		t.Fatalf("node: stopping the keepalives: %v", err)
	}
	stopped, err := agent.RelayClientStats(result.Leg)
	if err != nil {
		t.Fatalf("node: reading the leg's stats: %v", err)
	}
	before := keepalives()
	time.Sleep(200 * time.Millisecond)
	after, err := agent.RelayClientStats(result.Leg)
	if err != nil {
		t.Fatalf("node: reading the leg's stats: %v", err)
	}
	if started := after.KeepalivesStarted - stopped.KeepalivesStarted; started != 0 {
		t.Errorf("node: %d keepalives were started after they were stopped", started)
	}
	if got := keepalives(); got > before+1 {
		t.Errorf("node: keepalives kept arriving after they were stopped: %d then %d", before, got)
	}
}

// TestRelayClientKeepaliveReportsStats checks that a registered leg counts the
// keepalives the relay answered and reports the latest status.
func TestRelayClientKeepaliveReportsStats(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("counted"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:  "counted",
		Addr:      relay.Addr(),
		Kind:      "register",
		APIKey:    relayClientTestAPIKey,
		Keepalive: 20 * time.Millisecond,
		Bound:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		stats, err := agent.RelayClientStats(result.Leg)
		if err != nil {
			t.Fatalf("node: reading the leg's stats: %v", err)
		}
		if stats.Keepalives >= 2 && stats.LastKeepaliveStatus == http.StatusNoContent {
			if stats.KeepalivesStarted < stats.Keepalives {
				t.Fatalf("node: started %d keepalives but %d were answered", stats.KeepalivesStarted, stats.Keepalives)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: keepalive stats = %+v, want answered keepalives with status %d", stats, http.StatusNoContent)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayClientDataOperationsNeedDataConnection checks that the data-plane
// operations report an error on a leg without a data connection, and that a
// write after the relay closed the data connection reports one too.
func TestRelayClientDataOperationsNeedDataConnection(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("nodata"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "nodata",
		Addr:     relay.Addr(),
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	if registration.Answer.Kind != "registered" {
		t.Fatalf("node: registration answer = %+v, want registered", registration.Answer)
	}
	leg := registration.Leg
	if err := agent.RelayClientWrite(leg, []byte("x")); err == nil {
		t.Error("node: writing on a leg without a data connection reported no error")
	}
	if err := agent.RelayClientFlood(leg, 1, 20*time.Millisecond); err == nil {
		t.Error("node: flooding on a leg without a data connection reported no error")
	}
	if err := agent.RelayClientPing(leg, 0, 1); err == nil {
		t.Error("node: pinging on a leg without a data connection reported no error")
	}
	if err := agent.RelayClientFragment(leg, [][]byte{[]byte("ab")}); err == nil {
		t.Error("node: fragmenting on a leg without a data connection reported no error")
	}
	if err := agent.RelayClientFragmentsEndless(leg, 20*time.Millisecond); err == nil {
		t.Error("node: sending endless fragments on a leg without a data connection reported no error")
	}

	standIn := startRelayClientDataStandInWith(t, relayClientStandInOptions{CloseAfter: 1})
	dial, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("a", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if dial.Answer.Kind != "joined" {
		t.Fatalf("node: dial answer = %+v, want joined", dial.Answer)
	}
	if err := agent.RelayClientWrite(dial.Leg, []byte("x")); err != nil {
		t.Fatalf("node: writing on the joined leg: %v", err)
	}
	waitRelayClientClosed(t, agent, dial.Leg)
	if err := agent.RelayClientWrite(dial.Leg, []byte("y")); err == nil {
		t.Error("node: writing after the relay closed the data connection reported no error")
	}
}

// TestRelayClientDialBodyReadErrorIsClosed checks that a dial whose success
// answer breaks off after its headers is reported as closed.
func TestRelayClientDialBodyReadErrorIsClosed(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npartial")
		_ = conn.Close()
	}))
	t.Cleanup(server.Close)
	addr := strings.TrimPrefix(server.URL, "https://")
	agent := newRelayAgent(t)

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("a", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if result.Answer.Kind != "closed" {
		t.Errorf("node: answer = %+v, want closed when the answer body breaks off", result.Answer)
	}
}

// TestRelayClientRejectsMalformedOpen checks that an open that cannot work
// fails the test instead of reporting an answer with status zero.
func TestRelayClientRejectsMalformedOpen(t *testing.T) {
	cases := []struct {
		name string
		spec RelayClientOpenSpec
	}{
		{"empty replay", RelayClientOpenSpec{Addr: "127.0.0.1:1", Kind: "replay", Bound: time.Second}},
		{"invalid endpoint", RelayClientOpenSpec{Addr: "127.0.0.1:1", Kind: "connect", EndpointURL: "://bad", Bound: time.Second}},
		{"accept without a dial id", RelayClientOpenSpec{Addr: "127.0.0.1:1", Kind: "accept", Bound: time.Second}},
		{"decline without a dial id", RelayClientOpenSpec{Addr: "127.0.0.1:1", Kind: "decline", Bound: time.Second}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			agent := newRelayAgent(t)
			result, err := agent.RelayClientOpen(tc.spec)
			if err == nil {
				t.Fatalf("node: opening %+v reported no error, answer %+v", tc.spec, result.Answer)
			}
		})
	}
}

// TestRelayClientKeepOpenSeesClose checks that a request leg kept open after
// its answer reports the connection's closure.
func TestRelayClientKeepOpenSeesClose(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
		_ = conn.Close()
	}))
	t.Cleanup(server.Close)
	addr := strings.TrimPrefix(server.URL, "https://")
	agent := newRelayAgent(t)

	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:  addr,
		Kind:  "request",
		Bound: 5 * time.Second,
		Request: &RelayClientRequest{
			Method:   http.MethodGet,
			Path:     "/v2/info",
			KeepOpen: true,
		},
	})
	if err != nil {
		t.Fatalf("node: opening the request leg: %v", err)
	}
	if result.Answer.Kind != "answered" || result.Answer.Status != http.StatusOK {
		t.Fatalf("node: answer = %+v, want answered 200", result.Answer)
	}
	waitRelayClientClosed(t, agent, result.Leg)
}

// TestRelayClientFragmentsEndlessPausesPongs checks that the automatic Pong is
// paused while a hand-written fragmented message is being written, so the two
// writers never interleave, and resumes afterwards.
func TestRelayClientFragmentsEndlessPausesPongs(t *testing.T) {
	standIn := startRelayClientDataStandInWith(t, relayClientStandInOptions{CloseAfter: 1 << 30})
	agent := newRelayAgent(t)
	opened, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("c", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if opened.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", opened.Answer)
	}

	done := make(chan error, 1)
	go func() { done <- agent.RelayClientFragmentsEndless(opened.Leg, 500*time.Millisecond) }()
	time.Sleep(100 * time.Millisecond)
	standIn.sendPing(t, []byte("probe"))
	if standIn.sawFrame(t, relayws.FramePong, 200*time.Millisecond) {
		t.Error("node: a Pong answer interleaved with the endless fragments")
	}
	if err := <-done; err != nil {
		t.Fatalf("node: sending endless fragments: %v", err)
	}
	standIn.sendPing(t, []byte("probe"))
	if !standIn.sawFrame(t, relayws.FramePong, 3*time.Second) {
		t.Error("node: a Pong answer did not resume after the endless fragments")
	}
}

// TestRelayClientSendTransfersSetBytes checks that a send moves exactly the
// bytes it is given in messages of the size it is given.
func TestRelayClientSendTransfersSetBytes(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("sender")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:   "sender",
		Addr:       relay.Addr(),
		Kind:       "register",
		APIKey:     relayClientTestAPIKey,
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
		APIKey: relayClientTestAPIKey,
		DialID: targetID,
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if dial.Answer.Kind != "joined" {
		t.Fatalf("node: dial answer = %+v, want joined", dial.Answer)
	}
	written, err := agent.RelayClientSend(dial.Leg, 100, 7)
	if err != nil {
		t.Fatalf("node: sending bytes: %v", err)
	}
	if written != 100 {
		t.Errorf("node: send wrote %d bytes, want 100", written)
	}
	stats, err := agent.RelayClientStats(dial.Leg)
	if err != nil {
		t.Fatalf("node: reading the leg's stats: %v", err)
	}
	if stats.BytesWritten != 100 {
		t.Errorf("node: stats wrote %d bytes, want 100", stats.BytesWritten)
	}
	if err := agent.RelayClientFlood(dial.Leg, 1, 50*time.Millisecond); err != nil {
		t.Fatalf("node: flooding the leg: %v", err)
	}
	after, err := agent.RelayClientStats(dial.Leg)
	if err != nil {
		t.Fatalf("node: reading the leg's stats: %v", err)
	}
	if after.BytesWritten <= stats.BytesWritten {
		t.Errorf("node: a flood wrote no byte: %d then %d", stats.BytesWritten, after.BytesWritten)
	}
}

// TestRelayClientDataFrames checks the data-plane frame operations: an empty
// binary message, Pings counted by their Pongs, a message in two fragments, and
// a close reported after endless fragments.
func TestRelayClientDataFrames(t *testing.T) {
	standIn := startRelayClientDataStandInWith(t, relayClientStandInOptions{CloseAfter: 1 << 30})
	agent := newRelayAgent(t)
	opened, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("a", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if opened.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", opened.Answer)
	}
	if auth := standIn.lastAuth(); !strings.HasPrefix(auth, "Bearer "+relayproto.TokenPrefix) {
		t.Errorf("node: the data connection presented %q, want the dial's token", auth)
	}
	if err := agent.RelayClientWrite(opened.Leg, nil); err != nil {
		t.Fatalf("node: writing an empty message: %v", err)
	}
	if frame := standIn.nextFrame(t); frame.Kind != relayws.FrameBinary || frame.N != 0 {
		t.Fatalf("node: the stand-in read %+v, want an empty binary frame", frame)
	}

	if err := agent.RelayClientPing(opened.Leg, 10*time.Millisecond, 5); err != nil {
		t.Fatalf("node: sending Pings: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		pongs, err := agent.RelayClientPongs(opened.Leg)
		if err != nil {
			t.Fatalf("node: reading the Pong count: %v", err)
		}
		if pongs >= 5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: %d Pongs answered 5 Pings", pongs)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := agent.RelayClientFragment(opened.Leg, [][]byte{[]byte("ab"), []byte("cd")}); err != nil {
		t.Fatalf("node: sending a fragmented message: %v", err)
	}
	first := standIn.waitFrame(t, relayws.FrameBinary)
	second := standIn.waitFrame(t, relayws.FrameContinuation)
	if first.Kind != relayws.FrameBinary || first.Fin || first.N != 2 {
		t.Errorf("node: the first fragment = %+v, want a non-final binary frame of 2 bytes", first)
	}
	if second.Kind != relayws.FrameContinuation || !second.Fin || second.N != 2 {
		t.Errorf("node: the second fragment = %+v, want a final continuation of 2 bytes", second)
	}
	if err := agent.RelayClientPump(opened.Leg, 10*time.Millisecond); err != nil {
		t.Fatalf("node: pumping after the fragments: %v", err)
	}
}

// TestRelayClientRegistrationAfterFragments checks that a relay still answers a
// new registration after a relayed pair carried fragments.
func TestRelayClientRegistrationAfterFragments(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("after")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "after", Addr: relay.Addr(), Kind: "register",
		APIKey: relayClientTestAPIKey, AutoAccept: true, Bound: 5 * time.Second,
	})
	if err != nil || registration.Answer.Kind != "registered" {
		t.Fatalf("node: registration answer = %+v, err %v, want registered", registration.Answer, err)
	}
	dial, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr: relay.Addr(), Kind: "dial", APIKey: relayClientTestAPIKey, DialID: targetID, Bound: 5 * time.Second,
	})
	if err != nil || dial.Answer.Kind != "joined" {
		t.Fatalf("node: dial answer = %+v, err %v, want joined", dial.Answer, err)
	}
	if err := agent.RelayClientFragment(dial.Leg, [][]byte{[]byte("ab"), []byte("cd")}); err != nil {
		t.Fatalf("node: fragmenting: %v", err)
	}
	if err := agent.RelayClientFragmentsEndless(dial.Leg, 20*time.Millisecond); err != nil {
		t.Fatalf("node: sending endless fragments: %v", err)
	}
	after, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "after", Addr: relay.Addr(), Kind: "register",
		APIKey: relayClientTestAPIKey, ClaimedID: strings.Repeat("z", relayaddr.IDLength), Bound: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the later registration: %v", err)
	}
	if after.Answer.Kind != "registered" {
		t.Fatalf("node: the later registration answered %+v, want registered", after.Answer)
	}
}

// TestRelayClientEndlessFragmentsReportClose checks that empty continuation
// frames that never end the message end with the relay's close, which the leg
// reports.
func TestRelayClientEndlessFragmentsReportClose(t *testing.T) {
	standIn := startRelayClientDataStandInWith(t, relayClientStandInOptions{CloseAfter: 3, CloseCode: uint16(relayproto.CloseMessageTooBig)})
	agent := newRelayAgent(t)
	opened, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("b", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	if opened.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", opened.Answer)
	}
	if err := agent.RelayClientFragmentsEndless(opened.Leg, 3*time.Second); err != nil {
		t.Fatalf("node: sending endless fragments: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err := agent.RelayClientEvents(opened.Leg)
		if err != nil {
			t.Fatalf("node: reading the leg's events: %v", err)
		}
		if events.Closed && events.CloseCode == uint16(relayproto.CloseMessageTooBig) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: the leg reported closed %v with code %d, want closed with %d", events.Closed, events.CloseCode, relayproto.CloseMessageTooBig)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestRelayClientRegisteredAnswerCarriesHeaderAndBody checks that the registered
// answer keeps the registration response's headers and the body of the
// registered event, which names the registration id.
func TestRelayClientRegisteredAnswerCarriesHeaderAndBody(t *testing.T) {
	standIn := startRelayClientStandIn(t)
	agent := newRelayAgent(t)
	if _, err := agent.RelayClientIdentity("registered"); err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity: "registered",
		Addr:     standIn.addr,
		Kind:     "register",
		APIKey:   relayClientTestAPIKey,
		Bound:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	defer func() { _ = agent.RelayClientClose(result.Leg) }()
	if result.Answer.Kind != "registered" {
		t.Fatalf("node: answer = %+v, want registered", result.Answer)
	}
	if len(result.Answer.Header) == 0 {
		t.Error("node: the registered answer carries no header")
	}
	if len(result.Answer.Body) == 0 {
		t.Fatal("node: the registered answer carries no body")
	}
	event, err := relayproto.DecodeEvent(relayproto.EventRegistered, result.Answer.Body)
	if err != nil {
		t.Fatalf("node: decoding the registered answer body: %v", err)
	}
	registered, ok := event.(relayproto.Registered)
	if !ok {
		t.Fatalf("node: the registered answer body decoded to %T, want relayproto.Registered", event)
	}
	if registered.RegistrationID == "" {
		t.Error("node: the registered answer body names no registration id")
	}
}

// TestRelayClientJoinedAnswerCarriesHeader checks that the joined answer keeps
// the WebSocket upgrade response's headers.
func TestRelayClientJoinedAnswerCarriesHeader(t *testing.T) {
	standIn := startRelayClientDataStandIn(t, false)
	agent := newRelayAgent(t)
	result, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("a", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	defer func() { _ = agent.RelayClientClose(result.Leg) }()
	if result.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", result.Answer)
	}
	if len(result.Answer.Header) == 0 {
		t.Error("node: the joined answer carries no header")
	}
}

// TestRelayClientClosedLegOperationsReturnNil checks that a flood, pings or
// fragments on a leg the relay closed return nil, since the relay closing the
// leg ends the operation rather than failing it.
func TestRelayClientClosedLegOperationsReturnNil(t *testing.T) {
	cases := []struct {
		name string
		run  func(*Agent, string) error
	}{
		{"flood", func(a *Agent, leg string) error { return a.RelayClientFlood(leg, 1, time.Second) }},
		{"ping", func(a *Agent, leg string) error { return a.RelayClientPing(leg, time.Millisecond, 100) }},
		{"fragment", func(a *Agent, leg string) error {
			return a.RelayClientFragment(leg, [][]byte{[]byte("a"), []byte("b")})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The stand-in closes the connection after the first frame; send one and
			// wait for the client to observe the close, so the operation below runs
			// on a leg the relay closed.
			standIn := startRelayClientDataStandInWith(t, relayClientStandInOptions{CloseAfter: 1})
			agent := newRelayAgent(t)
			opened, err := agent.RelayClientOpen(RelayClientOpenSpec{
				Addr:   standIn.addr,
				Kind:   "dial",
				APIKey: relayClientTestAPIKey,
				DialID: strings.Repeat("z", relayaddr.IDLength),
				Bound:  5 * time.Second,
			})
			if err != nil {
				t.Fatalf("node: opening the dial leg: %v", err)
			}
			if opened.Answer.Kind != "joined" {
				t.Fatalf("node: answer = %+v, want joined", opened.Answer)
			}
			if err := agent.RelayClientWrite(opened.Leg, []byte("x")); err != nil {
				t.Fatalf("node: triggering the close: %v", err)
			}
			deadline := time.Now().Add(5 * time.Second)
			for {
				events, err := agent.RelayClientEvents(opened.Leg)
				if err != nil {
					t.Fatalf("node: reading the leg's events: %v", err)
				}
				if events.Closed {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("node: the leg did not report the close")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err := tc.run(agent, opened.Leg); err != nil {
				t.Fatalf("node: %s on a leg the relay closed returned %v", tc.name, err)
			}
		})
	}
}

// TestRelayClientFloodReportsWriteFailureOnOpenLeg checks that a flood whose
// write fails while the leg is still open reports the failure, rather than
// treating every write error as a peer close.
func TestRelayClientFloodReportsWriteFailureOnOpenLeg(t *testing.T) {
	standIn := startRelayClientDataStandInWith(t, relayClientStandInOptions{CloseAfter: 1 << 30})
	agent := newRelayAgent(t)
	opened, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Addr:   standIn.addr,
		Kind:   "dial",
		APIKey: relayClientTestAPIKey,
		DialID: strings.Repeat("a", relayaddr.IDLength),
		Bound:  5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the dial leg: %v", err)
	}
	defer func() { _ = agent.RelayClientClose(opened.Leg) }()
	if opened.Answer.Kind != "joined" {
		t.Fatalf("node: answer = %+v, want joined", opened.Answer)
	}
	ws := agent.relayClientLeg(opened.Leg).dataConn()
	if ws == nil {
		t.Fatal("node: the joined leg holds no data connection")
	}
	// A write deadline already past fails the next write while the read side
	// stays open, so the leg is not closed when the flood stops.
	if err := ws.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("node: setting the write deadline: %v", err)
	}
	if err := agent.RelayClientFlood(opened.Leg, 1, 2*time.Second); err == nil {
		t.Fatal("node: a flood whose writes failed on an open leg reported no error")
	}
}

// TestRelayClientDialPurpose checks that a dial's declared connection type
// reaches the target's recorded dial notification, that an omitted type is
// refused as invalid without notifying the target, and that a dial declaring
// no type sends "link".
func TestRelayClientDialPurpose(t *testing.T) {
	relay := startRelayClientTestRelay(t)
	agent := newRelayAgent(t)
	fingerprint, err := agent.RelayClientIdentity("purpose-target")
	if err != nil {
		t.Fatalf("node: creating the identity: %v", err)
	}
	targetID := relayClientRendezvousID(t, fingerprint, relay.Addr())
	registration, err := agent.RelayClientOpen(RelayClientOpenSpec{
		Identity:   "purpose-target",
		Addr:       relay.Addr(),
		Kind:       "register",
		APIKey:     relayClientTestAPIKey,
		AutoAccept: true,
		Bound:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("node: opening the registration leg: %v", err)
	}
	defer func() { _ = agent.RelayClientClose(registration.Leg) }()

	for _, test := range []struct {
		name    string
		purpose string
		want    string
	}{
		{"a declared file connection", string(relayproto.PurposeFile), "file"},
		{"no declared type", "", "link"},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := len(relayClientDialEvents(t, agent, registration.Leg))
			dial, err := agent.RelayClientOpen(RelayClientOpenSpec{
				Addr:    relay.Addr(),
				Kind:    "dial",
				APIKey:  relayClientTestAPIKey,
				DialID:  targetID,
				Purpose: test.purpose,
				Bound:   5 * time.Second,
			})
			if err != nil {
				t.Fatalf("node: opening the dial leg: %v", err)
			}
			defer func() { _ = agent.RelayClientClose(dial.Leg) }()
			if dial.Answer.Kind != "joined" {
				t.Fatalf("node: dial answer = %+v, want joined", dial.Answer)
			}
			event := waitRelayClientDialID(t, agent, registration.Leg, dial.Answer.DialID)
			if event.Purpose != test.want {
				t.Fatalf("node: the target's recorded dial names purpose %q, want %q", event.Purpose, test.want)
			}
			if got := len(relayClientDialEvents(t, agent, registration.Leg)); got != before+1 {
				t.Fatalf("node: the target recorded %d dial events, want %d", got, before+1)
			}
		})
	}

	t.Run("a request without a type leaves purpose out", func(t *testing.T) {
		addr, bodies := startRelayClientDialStandIn(t)
		for _, test := range []struct {
			name     string
			spec     RelayClientOpenSpec
			wantType string
			wantHave bool
		}{
			{"declared file", RelayClientOpenSpec{Purpose: string(relayproto.PurposeFile)}, "file", true},
			{"omitted", RelayClientOpenSpec{NoPurpose: true}, "", false},
		} {
			test.spec.Addr = addr
			test.spec.Kind = "dial"
			test.spec.APIKey = relayClientTestAPIKey
			test.spec.DialID = strings.Repeat("q", relayaddr.IDLength)
			test.spec.Bound = 5 * time.Second
			dial, err := agent.RelayClientOpen(test.spec)
			if err != nil {
				t.Fatalf("node: opening the %s dial leg: %v", test.name, err)
			}
			if dial.Answer.Kind != "refused" || dial.Answer.Reason != string(relayproto.CodeBadRequest) {
				t.Fatalf("node: the %s dial answered %+v, want refused bad_request", test.name, dial.Answer)
			}
			var body map[string]json.RawMessage
			select {
			case body = <-bodies:
			case <-time.After(5 * time.Second):
				t.Fatalf("node: the stand-in recorded no %s dial request", test.name)
			}
			raw, ok := body["purpose"]
			if ok != test.wantHave {
				t.Fatalf("node: the %s dial body has purpose %t, want %t: %s", test.name, ok, test.wantHave, body)
			}
			if ok && string(raw) != `"`+test.wantType+`"` {
				t.Fatalf("node: the %s dial declares purpose %s, want %q", test.name, raw, test.wantType)
			}
		}
	})
}

// startRelayClientDialStandIn starts a TLS stand-in that records each dial
// request body and refuses it as bad_request.
func startRelayClientDialStandIn(t *testing.T) (string, chan map[string]json.RawMessage) {
	t.Helper()
	cert, err := NewSelfSignedCert()
	if err != nil {
		t.Fatalf("node: NewSelfSignedCert: %v", err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	if err != nil {
		t.Fatalf("node: listening for the dial stand-in: %v", err)
	}
	bodies := make(chan map[string]json.RawMessage, 4)
	mux := http.NewServeMux()
	mux.HandleFunc(relayproto.PathDials, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		bodies <- body
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(relayproto.ErrorBody{Error: relayproto.ErrorObject{Code: relayproto.CodeBadRequest}})
	})
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return listener.Addr().String(), bodies
}

// waitRelayClientDialID waits for the dial event a registration leg recorded
// for dialID.
func waitRelayClientDialID(t *testing.T, agent *Agent, leg, dialID string) RelayClientEvent {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, event := range relayClientDialEvents(t, agent, leg) {
			if event.DialID == dialID {
				return event
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("node: the target recorded no dial event for %s", dialID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// relayClientDialEvents returns the dial events a registration leg recorded.
func relayClientDialEvents(t *testing.T, agent *Agent, leg string) []RelayClientEvent {
	t.Helper()
	events, err := agent.RelayClientEvents(leg)
	if err != nil {
		t.Fatalf("node: reading the registration leg's events: %v", err)
	}
	var dials []RelayClientEvent
	for _, event := range events.Events {
		if event.Kind == "dial" {
			dials = append(dials, event)
		}
	}
	return dials
}
