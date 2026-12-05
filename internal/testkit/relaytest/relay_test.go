package relaytest

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/peers/internal/relay/relaypb"
	"github.com/wangzw/peers/relayaddr"
)

// dialTLS opens a TLS connection to the relay, verifying its certificate for
// serverName against the relay's CA.
func dialTLS(t *testing.T, r *Relay, serverName string) *tls.Conn {
	t.Helper()
	raw, err := net.Dial("tcp", r.Addr())
	if err != nil {
		t.Fatalf("dialing the relay: %v", err)
	}
	conn := tls.Client(raw, &tls.Config{
		RootCAs:    r.RootCAs(),
		ServerName: serverName,
		MinVersion: tls.VersionTLS13,
		NextProtos: []string{relaypb.ALPN},
	})
	if err := conn.Handshake(); err != nil {
		_ = raw.Close()
		t.Fatalf("TLS handshake with the relay: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// sendHello writes one ClientHello to conn.
func sendHello(t *testing.T, conn *tls.Conn, hello *relaypb.ClientHello) {
	t.Helper()
	if err := relaypb.WriteFrame(conn, hello); err != nil {
		t.Fatalf("sending the ClientHello: %v", err)
	}
}

// readServer reads one ServerMessage from conn.
func readServer(conn *tls.Conn) (*relaypb.ServerMessage, error) {
	message := new(relaypb.ServerMessage)
	if err := relaypb.ReadFrame(conn, message); err != nil {
		return nil, err
	}
	return message, nil
}

// recvServer reads one ServerMessage and fails t when the read fails.
func recvServer(t *testing.T, conn *tls.Conn) *relaypb.ServerMessage {
	t.Helper()
	message, err := readServer(conn)
	if err != nil {
		t.Fatalf("reading from the relay: %v", err)
	}
	return message
}

// expectNoAnswer checks that the relay sends nothing within a short wait.
func expectNoAnswer(t *testing.T, conn *tls.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond)); err != nil {
		t.Fatalf("setting a read deadline: %v", err)
	}
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	if message, err := readServer(conn); err == nil {
		t.Fatalf("the relay answered %v, want nothing", message)
	}
}

// sendPing writes one Ping to conn.
func sendPing(t *testing.T, conn *tls.Conn) {
	t.Helper()
	ping := &relaypb.ClientMessage{Message: &relaypb.ClientMessage_Ping{Ping: &relaypb.Ping{}}}
	if err := relaypb.WriteFrame(conn, ping); err != nil {
		t.Fatalf("sending a Ping: %v", err)
	}
}

// registrationHello builds a valid Register ClientHello for the identity.
func registrationHello(t *testing.T, conn *tls.Conn, id *Identity, relayAddr, apiKey string) *relaypb.ClientHello {
	t.Helper()
	rendezvousID, err := relayaddr.ID(relayAddr, id.Fingerprint())
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	state := conn.ConnectionState()
	exported, err := state.ExportKeyingMaterial(relaypb.ExporterLabel, nil, relaypb.ExporterLength)
	if err != nil {
		t.Fatalf("exporting keying material: %v", err)
	}
	statement := relaypb.RegistrationStatement(exported, relayAddr, rendezvousID)
	return &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          apiKey,
		Request: &relaypb.ClientHello_Register{Register: &relaypb.Register{
			PublicKey:    id.PublicKey(),
			RelayAddress: relayAddr,
			RendezvousId: rendezvousID,
			Signature:    id.Sign(statement),
		}},
	}
}

// registerClient registers id at the relay and returns the registered leg.
func registerClient(t *testing.T, r *Relay, id *Identity) *tls.Conn {
	t.Helper()
	conn := dialTLS(t, r, "127.0.0.1")
	sendHello(t, conn, registrationHello(t, conn, id, r.Addr(), "key"))
	if answer := recvServer(t, conn); answer.GetRegistered() == nil {
		t.Fatalf("registration answer = %v, want Registered", answer)
	}
	return conn
}

// TestRelayCertificateAndAddress checks that the address is canonical, that
// RootCAs verifies the relay's certificate and that Fingerprint is the leaf's
// SubjectPublicKeyInfo digest.
func TestRelayCertificateAndAddress(t *testing.T) {
	r := New(t, Options{})
	canonical, err := relayaddr.Canonical(r.Addr())
	if err != nil || canonical != r.Addr() {
		t.Fatalf("Addr() = %q, not canonical (%v)", r.Addr(), err)
	}
	raw, err := net.Dial("tcp", r.Addr())
	if err != nil {
		t.Fatalf("dialing the relay: %v", err)
	}
	conn := tls.Client(raw, &tls.Config{
		RootCAs:    r.RootCAs(),
		ServerName: "127.0.0.1",
		MinVersion: tls.VersionTLS13,
	})
	defer func() { _ = conn.Close() }()
	if err := conn.Handshake(); err != nil {
		t.Fatalf("TLS handshake: %v", err)
	}
	leaf := conn.ConnectionState().PeerCertificates[0]
	digest := sha256.Sum256(leaf.RawSubjectPublicKeyInfo)
	if want := hex.EncodeToString(digest[:]); r.Fingerprint() != want {
		t.Fatalf("Fingerprint() = %q, want %q", r.Fingerprint(), want)
	}
	if got := r.Fingerprint(); len(got) != 64 || strings.ToLower(got) != got {
		t.Fatalf("Fingerprint() = %q, want 64 lowercase hexadecimal digits", got)
	}
}

// TestOptionsSelfSigned checks that the SelfSigned option presents a leaf that
// is self-issued, signed by its own key and names its hosts.
func TestOptionsSelfSigned(t *testing.T) {
	r := New(t, Options{Hosts: []string{"relay.test"}, SelfSigned: true})
	raw, err := net.Dial("tcp", r.Addr())
	if err != nil {
		t.Fatalf("dialing the relay: %v", err)
	}
	defer func() { _ = raw.Close() }()
	conn := tls.Client(raw, &tls.Config{
		InsecureSkipVerify: true, // this test inspects the leaf itself
		ServerName:         "relay.test",
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{relaypb.ALPN},
	})
	if err := conn.Handshake(); err != nil {
		t.Fatalf("TLS handshake: %v", err)
	}
	st := conn.ConnectionState()
	if len(st.PeerCertificates) == 0 {
		t.Fatal("the relay presented no certificate")
	}
	leaf := st.PeerCertificates[0]
	if !bytes.Equal(leaf.RawSubject, leaf.RawIssuer) {
		t.Error("the leaf is not self-issued")
	}
	if err := leaf.CheckSignature(leaf.SignatureAlgorithm, leaf.RawTBSCertificate, leaf.Signature); err != nil {
		t.Errorf("the leaf's signature does not verify with its own key: %v", err)
	}
	if err := leaf.VerifyHostname("relay.test"); err != nil {
		t.Errorf("the leaf does not name relay.test: %v", err)
	}
}

// TestOptionsHosts checks that the certificate covers a configured DNS name.
func TestOptionsHosts(t *testing.T) {
	r := New(t, Options{Hosts: []string{"relay.test"}})
	conn := dialTLS(t, r, "relay.test")
	sendHello(t, conn, &relaypb.ClientHello{ProtocolVersion: relaypb.ProtocolVersion})
}

// TestRegisterAndPing checks that a registration verifies, is recorded, and is
// kept alive by Pong answers.
func TestRegisterAndPing(t *testing.T) {
	r := New(t, Options{})
	id := NewIdentity(t)
	conn := registerClient(t, r, id)

	rendezvousID, err := relayaddr.ID(r.Addr(), id.Fingerprint())
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if !r.Registered(rendezvousID) {
		t.Fatalf("Registered(%q) = false, want true", rendezvousID)
	}
	legs := r.WaitLegs(t, 1)
	want := LegRecord{Kind: KindRegister, APIKey: "key", RendezvousID: rendezvousID}
	if legs[0] != want {
		t.Fatalf("record = %+v, want %+v", legs[0], want)
	}
	sendPing(t, conn)
	if answer := recvServer(t, conn); answer.GetPong() == nil {
		t.Fatalf("Ping answer = %v, want Pong", answer)
	}
}

// TestSetPong checks that SetPong(false) makes the relay ignore a Ping until it
// is set true again.
func TestSetPong(t *testing.T) {
	r := New(t, Options{})
	conn := registerClient(t, r, NewIdentity(t))
	sendPing(t, conn)
	if answer := recvServer(t, conn); answer.GetPong() == nil {
		t.Fatalf("Ping answer = %v, want Pong", answer)
	}

	r.SetPong(false)
	muted := registerClient(t, r, NewIdentity(t))
	sendPing(t, muted)
	expectNoAnswer(t, muted)

	r.SetPong(true)
	loud := registerClient(t, r, NewIdentity(t))
	sendPing(t, loud)
	if answer := recvServer(t, loud); answer.GetPong() == nil {
		t.Fatalf("Ping answer after SetPong(true) = %v, want Pong", answer)
	}
}

// TestProtocolVersionRefused checks that a version other than the protocol's
// is refused with PROTOCOL_VERSION.
func TestProtocolVersionRefused(t *testing.T) {
	r := New(t, Options{})
	conn := dialTLS(t, r, "127.0.0.1")
	sendHello(t, conn, &relaypb.ClientHello{ProtocolVersion: relaypb.ProtocolVersion + 1, ApiKey: "key"})
	answer := recvServer(t, conn)
	if got := answer.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_PROTOCOL_VERSION {
		t.Fatalf("refusal reason = %v, want PROTOCOL_VERSION", got)
	}
}

// TestKeys checks that the Keys option and SetKeys decide which keys the relay
// accepts.
func TestKeys(t *testing.T) {
	r := New(t, Options{Keys: []string{"good"}})
	id := NewIdentity(t)
	conn := dialTLS(t, r, "127.0.0.1")
	sendHello(t, conn, registrationHello(t, conn, id, r.Addr(), "bad"))
	answer := recvServer(t, conn)
	if got := answer.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_KEY_REJECTED {
		t.Fatalf("refusal reason = %v, want KEY_REJECTED", got)
	}

	r.SetKeys("good", "bad")
	accepted := dialTLS(t, r, "127.0.0.1")
	sendHello(t, accepted, registrationHello(t, accepted, id, r.Addr(), "bad"))
	if answer := recvServer(t, accepted); answer.GetRegistered() == nil {
		t.Fatalf("registration answer after SetKeys = %v, want Registered", answer)
	}
}

// TestBadRegistration checks that a mismatched id, a bad signature and a
// malformed key are refused with BAD_REGISTRATION.
func TestBadRegistration(t *testing.T) {
	r := New(t, Options{})
	cases := []struct {
		name   string
		change func(*relaypb.Register)
	}{
		{name: "wrong id", change: func(reg *relaypb.Register) {
			reg.RendezvousId = strings.Repeat("a", relayaddr.IDLength)
		}},
		{name: "wrong signature", change: func(reg *relaypb.Register) {
			reg.Signature[0] ^= 0xff
		}},
		{name: "short key", change: func(reg *relaypb.Register) {
			reg.PublicKey = []byte{1, 2, 3}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := NewIdentity(t)
			conn := dialTLS(t, r, "127.0.0.1")
			hello := registrationHello(t, conn, id, r.Addr(), "key")
			tc.change(hello.GetRegister())
			sendHello(t, conn, hello)
			answer := recvServer(t, conn)
			if got := answer.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_BAD_REGISTRATION {
				t.Fatalf("refusal reason = %v, want BAD_REGISTRATION", got)
			}
		})
	}
}

// TestReregistrationSupersedes checks that a second registration under the same
// id supersedes the first leg.
func TestReregistrationSupersedes(t *testing.T) {
	r := New(t, Options{})
	id := NewIdentity(t)
	first := registerClient(t, r, id)
	registerClient(t, r, id)

	if answer := recvServer(t, first); answer.GetSuperseded() == nil {
		t.Fatalf("old leg answer = %v, want Superseded", answer)
	}
	if _, err := readServer(first); err == nil {
		t.Fatal("the superseded leg stayed open")
	}
	rendezvousID, err := relayaddr.ID(r.Addr(), id.Fingerprint())
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if !r.Registered(rendezvousID) {
		t.Fatalf("Registered(%q) = false after the supersession", rendezvousID)
	}
}

// TestDialAndAcceptJoin checks a full join: a JoinOffer reaches the target, the
// accept leg joins, both legs receive Joined and bytes pass both ways.
func TestDialAndAcceptJoin(t *testing.T) {
	r := New(t, Options{})
	id := NewIdentity(t)
	target := registerClient(t, r, id)
	rendezvousID, err := relayaddr.ID(r.Addr(), id.Fingerprint())
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}

	dialer := dialTLS(t, r, "127.0.0.1")
	sendHello(t, dialer, &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          "key",
		Request:         &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: rendezvousID}},
	})
	offer := recvServer(t, target).GetJoinOffer()
	if len(offer.GetJoinId()) != 16 {
		t.Fatalf("join id is %d bytes, want 16", len(offer.GetJoinId()))
	}

	accept := dialTLS(t, r, "127.0.0.1")
	sendHello(t, accept, &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          "key",
		Request:         &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: offer.GetJoinId()}},
	})
	if answer := recvServer(t, dialer); answer.GetJoined() == nil {
		t.Fatalf("dial leg answer = %v, want Joined", answer)
	}
	if answer := recvServer(t, accept); answer.GetJoined() == nil {
		t.Fatalf("accept leg answer = %v, want Joined", answer)
	}

	if err := dialer.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting the dial leg deadline: %v", err)
	}
	if err := accept.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("setting the accept leg deadline: %v", err)
	}
	if _, err := dialer.Write([]byte("from the dialer")); err != nil {
		t.Fatalf("writing on the dial leg: %v", err)
	}
	got := make([]byte, len("from the dialer"))
	if _, err := io.ReadFull(accept, got); err != nil {
		t.Fatalf("reading the dialer's bytes on the accept leg: %v", err)
	}
	if string(got) != "from the dialer" {
		t.Fatalf("accept leg read %q, want %q", got, "from the dialer")
	}
	if _, err := accept.Write([]byte("from the target")); err != nil {
		t.Fatalf("writing on the accept leg: %v", err)
	}
	back := make([]byte, len("from the target"))
	if _, err := io.ReadFull(dialer, back); err != nil {
		t.Fatalf("reading the target's bytes on the dial leg: %v", err)
	}
	if string(back) != "from the target" {
		t.Fatalf("dial leg read %q, want %q", back, "from the target")
	}

	want := []LegRecord{
		{Kind: KindRegister, APIKey: "key", RendezvousID: rendezvousID},
		{Kind: KindDial, APIKey: "key", RendezvousID: rendezvousID},
		{Kind: KindAccept, APIKey: "key", RendezvousID: rendezvousID},
	}
	legs := r.WaitLegs(t, 3)
	for i := range want {
		if legs[i] != want[i] {
			t.Fatalf("record %d = %+v, want %+v", i, legs[i], want[i])
		}
	}
}

// TestDialTargetNotRegistered checks the TARGET_NOT_REGISTERED refusal.
func TestDialTargetNotRegistered(t *testing.T) {
	r := New(t, Options{})
	conn := dialTLS(t, r, "127.0.0.1")
	sendHello(t, conn, &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          "key",
		Request:         &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: strings.Repeat("a", relayaddr.IDLength)}},
	})
	answer := recvServer(t, conn)
	if got := answer.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_TARGET_NOT_REGISTERED {
		t.Fatalf("refusal reason = %v, want TARGET_NOT_REGISTERED", got)
	}
}

// TestAcceptJoinExpired checks the JOIN_EXPIRED refusal for an unknown join id.
func TestAcceptJoinExpired(t *testing.T) {
	r := New(t, Options{})
	conn := dialTLS(t, r, "127.0.0.1")
	sendHello(t, conn, &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          "key",
		Request:         &relaypb.ClientHello_Accept{Accept: &relaypb.Accept{JoinId: make([]byte, 16)}},
	})
	answer := recvServer(t, conn)
	if got := answer.GetRefused().GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_JOIN_EXPIRED {
		t.Fatalf("refusal reason = %v, want JOIN_EXPIRED", got)
	}
}

// TestRefuseNext checks that a queued refusal answers the next leg of its kind
// and only that leg.
func TestRefuseNext(t *testing.T) {
	r := New(t, Options{})
	r.RefuseNext(KindRegister, relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT, 1500*time.Millisecond)
	id := NewIdentity(t)
	conn := dialTLS(t, r, "127.0.0.1")
	sendHello(t, conn, registrationHello(t, conn, id, r.Addr(), "key"))
	refused := recvServer(t, conn).GetRefused()
	if got := refused.GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_USER_LIMIT {
		t.Fatalf("refusal reason = %v, want USER_LIMIT", got)
	}
	if got := refused.GetRetryAfterMs(); got != 1500 {
		t.Fatalf("retry_after_ms = %d, want 1500", got)
	}
	registerClient(t, r, id)

	r.RefuseNext(KindDial, relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE, 0)
	other := dialTLS(t, r, "127.0.0.1")
	sendHello(t, other, &relaypb.ClientHello{
		ProtocolVersion: relaypb.ProtocolVersion,
		ApiKey:          "key",
		Request:         &relaypb.ClientHello_Dial{Dial: &relaypb.Dial{RendezvousId: strings.Repeat("a", relayaddr.IDLength)}},
	})
	unavailable := recvServer(t, other).GetRefused()
	if got := unavailable.GetReason(); got != relaypb.RefuseReason_REFUSE_REASON_UNAVAILABLE {
		t.Fatalf("refusal reason = %v, want UNAVAILABLE", got)
	}
	if got := unavailable.GetRetryAfterMs(); got != 0 {
		t.Fatalf("retry_after_ms = %d, want 0", got)
	}
}

// TestStallNext checks that a stalled kind reads the ClientHello and sends
// nothing, and that the following leg is answered.
func TestStallNext(t *testing.T) {
	r := New(t, Options{})
	r.StallNext(KindRegister)
	id := NewIdentity(t)
	conn := dialTLS(t, r, "127.0.0.1")
	sendHello(t, conn, registrationHello(t, conn, id, r.Addr(), "key"))
	expectNoAnswer(t, conn)
	registerClient(t, r, id)
}

// TestSupersede checks the Supersede control.
func TestSupersede(t *testing.T) {
	r := New(t, Options{})
	id := NewIdentity(t)
	conn := registerClient(t, r, id)
	rendezvousID, err := relayaddr.ID(r.Addr(), id.Fingerprint())
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if !r.Supersede(rendezvousID) {
		t.Fatalf("Supersede(%q) = false, want true", rendezvousID)
	}
	if answer := recvServer(t, conn); answer.GetSuperseded() == nil {
		t.Fatalf("answer = %v, want Superseded", answer)
	}
	if r.Registered(rendezvousID) {
		t.Fatalf("Registered(%q) = true after Supersede", rendezvousID)
	}
	if r.Supersede(rendezvousID) {
		t.Fatalf("Supersede(%q) = true with no registration", rendezvousID)
	}
}

// TestDropRegistrations checks that DropRegistrations closes every registration
// leg without a message.
func TestDropRegistrations(t *testing.T) {
	r := New(t, Options{})
	firstID := NewIdentity(t)
	secondID := NewIdentity(t)
	first := registerClient(t, r, firstID)
	second := registerClient(t, r, secondID)
	r.DropRegistrations()
	for i, conn := range []*tls.Conn{first, second} {
		if _, err := readServer(conn); err == nil {
			t.Fatalf("registration leg %d stayed open", i)
		}
	}
	for _, id := range []*Identity{firstID, secondID} {
		rendezvousID, err := relayaddr.ID(r.Addr(), id.Fingerprint())
		if err != nil {
			t.Fatalf("deriving the rendezvous id: %v", err)
		}
		if r.Registered(rendezvousID) {
			t.Fatalf("Registered(%q) = true after DropRegistrations", rendezvousID)
		}
	}
}

// TestManualMode checks that Manual delivers each leg to Next with its
// ClientHello, lets the test verify and answer it, and closes it on Close.
func TestManualMode(t *testing.T) {
	r := New(t, Options{Manual: true})
	id := NewIdentity(t)
	conn := dialTLS(t, r, "127.0.0.1")
	hello := registrationHello(t, conn, id, r.Addr(), "key")
	sendHello(t, conn, hello)

	leg := r.Next(t)
	rendezvousID, err := relayaddr.ID(r.Addr(), id.Fingerprint())
	if err != nil {
		t.Fatalf("deriving the rendezvous id: %v", err)
	}
	if got := leg.Hello().GetRegister().GetRendezvousId(); got != rendezvousID {
		t.Fatalf("Hello register id = %q, want %q", got, rendezvousID)
	}
	if err := leg.VerifyRegistration(); err != nil {
		t.Fatalf("VerifyRegistration() = %v, want nil", err)
	}
	if err := leg.Send(registeredMessage()); err != nil {
		t.Fatalf("sending Registered: %v", err)
	}
	if answer := recvServer(t, conn); answer.GetRegistered() == nil {
		t.Fatalf("answer = %v, want Registered", answer)
	}
	sendPing(t, conn)
	if message := leg.Recv(t); message.GetPing() == nil {
		t.Fatalf("client message = %v, want Ping", message)
	}
	if leg.Conn() == nil {
		t.Fatal("Conn() = nil")
	}
	leg.Close()
	if _, err := readServer(conn); err == nil {
		t.Fatal("the leg stayed open after Close")
	}

	badID := NewIdentity(t)
	bad := dialTLS(t, r, "127.0.0.1")
	badHello := registrationHello(t, bad, badID, r.Addr(), "key")
	badHello.GetRegister().Signature[0] ^= 0xff
	sendHello(t, bad, badHello)
	badLeg := r.Next(t)
	if err := badLeg.VerifyRegistration(); err == nil {
		t.Fatal("VerifyRegistration() = nil for a bad signature, want an error")
	}
	badLeg.Close()
}

// TestHandshakeFailureRecorded checks that a connection whose TLS handshake
// fails is recorded as KindNone with no key.
func TestHandshakeFailureRecorded(t *testing.T) {
	r := New(t, Options{})
	raw, err := net.Dial("tcp", r.Addr())
	if err != nil {
		t.Fatalf("dialing the relay: %v", err)
	}
	conn := tls.Client(raw, &tls.Config{
		RootCAs:    r.RootCAs(),
		ServerName: "127.0.0.1",
		MaxVersion: tls.VersionTLS12,
	})
	if err := conn.Handshake(); err == nil {
		t.Fatal("a TLS 1.2 handshake succeeded, want the relay to refuse it")
	}
	_ = conn.Close()
	legs := r.WaitLegs(t, 1)
	if legs[0] != (LegRecord{}) {
		t.Fatalf("record = %+v, want KindNone with no key", legs[0])
	}
}

// TestClose checks that Close stops the listener, is idempotent and leaves the
// records in place.
func TestClose(t *testing.T) {
	r := New(t, Options{})
	r.Close()
	if conn, err := net.Dial("tcp", r.Addr()); err == nil {
		_ = conn.Close()
		t.Fatal("dialing the relay after Close succeeded")
	}
	r.Close()
	if legs := r.Legs(); len(legs) != 0 {
		t.Fatalf("Legs() = %v after Close, want none", legs)
	}
}
