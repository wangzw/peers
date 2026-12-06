package node

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/testkit/socktest"
	"github.com/wangzw/peers/relayaddr"
	"github.com/wangzw/peers/relayproto"
	"github.com/wangzw/peers/relayws"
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

// relayClientDataStandIn answers a dial and a WebSocket data connection, so the
// test can read the frames the client sends on it.
type relayClientDataStandIn struct {
	addr   string
	frames chan relayws.Frame
}

func startRelayClientDataStandIn(t *testing.T, ping bool) *relayClientDataStandIn {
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
	standIn := &relayClientDataStandIn{addr: addr, frames: make(chan relayws.Frame, 16)}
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
		if ping {
			_ = conn.WritePing([]byte("probe"))
		}
		buf := make([]byte, relayws.MaxMessage)
		for {
			frame, err := conn.NextFrame(buf)
			if err != nil {
				_ = conn.Close()
				return
			}
			standIn.frames <- frame
			if frame.Kind == relayws.FrameClose {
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
